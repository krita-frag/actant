"""服务协议 v1：HTTP/JSON + SSE。

这是 L2 服务层的传输形态，只做「协议 ↔ Runtime 调用」的映射，不引入新的
执行语义。端点为：

- ``POST /v1/workflows``：按 :class:`DefinitionRef` 提交 flow；可选
  ``idempotency_key``（同键重试返回首次的 ``workflow_id``，不重复执行）；
- ``GET  /v1/workflows``：列出工作流；``expand=summary`` 时附带每个 id 的
  状态摘要（``get_workflow_state_summary``，不含任务结果），供面板类客户端
  免去逐 id 询问；
- ``GET  /v1/workflows/{id}``：查询执行状态；
- ``GET  /v1/workflows/{id}/result``：读取持久化返回值；
- ``POST /v1/workflows/{id}/cancel``：取消工作流；
- ``POST /v1/workflows/{id}/signal``：递交等待点信号；
- ``GET  /v1/workflows/{id}/journal``：读取稳定 journal；``raw=1`` 读取底层
  事件历史（``get_workflow_history``：``sequence`` / PascalCase
  ``kind``，事实源审计出口）；
- ``GET  /v1/workflows/{id}/pending``：尚未开始的节点与阻塞原因
  （``Runtime.pending_nodes``：上游依赖 / 放置延后）；
- ``GET  /v1/workflows/{id}/events``：SSE 订阅 journal 增量；
- ``GET  /v1/nodes``：集群视图（本节点快照 + 在线 peer 列表）；
- ``PATCH /v1/nodes/self``：更新本节点运行状态（draining），返回更新后快照；
- ``GET  /v1/health``：本节点健康 / 就绪快照（``Runtime.health``）；
- ``GET  /v1/deferred``：本节点放置 / 配额延后任务（``Runtime.deferred_tasks``）；
- ``GET  /v1/why?task_id=<id>``：单任务最近一次延后原因（``Runtime.why_pending``）；
- ``GET  /v1/bundle?workflows=<n>&events=<n>``：有界诊断包（health / store /
  peers / deferred / metrics / 工作流摘要与 journal 尾部）；
- ``GET  /v1/definitions``：列出宿主已登记定义的 :class:`DefinitionRef`
  （供提交方远端构造引用，无需本地导入 flow 代码）。

鉴权（可选）：``ServiceServer(auth_key=...)`` 启用 HMAC 请求签名
（``X-Act-Timestamp`` / ``X-Act-Nonce`` / ``X-Act-Signature``，覆盖
method/path?query/body-hash），时间窗 + nonce 防重放；未设置则无鉴权。
见 :mod:`act_ext_service.auth`。

载荷编码：提交参数用 ``cloudpickle`` + base64（不透明字节，与核心一致）；
状态/结果/事件中的 ``bytes`` 编码为 ``{"$bytes": "<base64>"}``，JSON 无法
表达的 Python 对象编码为 ``{"$pickle": "<base64>"}``。

.. warning::
   协议 v1 **默认无鉴权**（设置 ``auth_key`` 后启用 HMAC 请求签名），且会
   ``cloudpickle.loads`` 客户端提交的载荷（等价于执行任意代码）。默认配置
   只允许在可信网络内暴露；启用签名后该攻击面收敛为持密钥者，租户隔离与
   审计仍属于第 3 层。
"""

from __future__ import annotations

import base64
import http.client
import ipaddress
import json
import logging
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any, NoReturn, cast
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse

import cloudpickle

from act_ext_service.auth import (
    AuthError,
    AuthRejected,
    AuthSigner,
    AuthVerifier,
)
from act_ext_service.contracts import is_terminal, task_row
from act_ext_service.definitions import (
    DefinitionError,
    DefinitionHashMismatchError,
    DefinitionNotFoundError,
    DefinitionRef,
    DefinitionResolver,
    DefinitionVersionMismatchError,
)
from actant.actant import metrics_text
from actant.exceptions import (
    ActantTimeoutError,
    AlreadyExistsError,
    InternalError,
    InvalidStateError,
    NetworkError,
    NotFoundError,
    SerializationError,
    raise_for_kind,
)

if TYPE_CHECKING:
    from actant import FlowHandle, Runtime

__all__ = ["PROTOCOL_VERSION", "ServiceClient", "ServiceServer"]

_logger = logging.getLogger("act_ext_service")

PROTOCOL_VERSION = "v1"

_PREFIX = f"/{PROTOCOL_VERSION}"
_SSE_HEARTBEAT_S = 5.0

#: 诊断包 schema 与有界默认值（与 CLI 的 `--limit` / `--events` 默认保持一致）。
BUNDLE_SCHEMA_VERSION = 1
BUNDLE_DEFAULT_WORKFLOWS = 20
BUNDLE_MAX_WORKFLOWS = 200
BUNDLE_DEFAULT_EVENTS = 50
BUNDLE_MAX_EVENTS = 1000
_MAX_BODY_BYTES = 64 * 1024 * 1024
#: 幂等提交账本容量上限。键由客户端提供，必须有界；超限逐出最旧键。
_MAX_IDEMPOTENCY_ENTRIES = 10_000


def _is_loopback(host: str) -> bool:
    """判断监听地址是否仅本机可达。"""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


_DEFINITION_ERRORS: dict[str, type[DefinitionError]] = {
    "definition_not_found": DefinitionNotFoundError,
    "definition_version_mismatch": DefinitionVersionMismatchError,
    "definition_hash_mismatch": DefinitionHashMismatchError,
}


def _local_tasks(runtime: Runtime) -> list[dict[str, Any]]:
    """本节点在途任务快照（不含终态），附本节点记录的延后原因。

    Peer 没有跨节点任务读面：远端只能从心跳看到 slot 占用，任务级明细仅
    本节点可见。``reason`` / ``waited_ms`` 与 :meth:`Runtime.deferred_tasks`
    同源；未延后的任务为 ``None``。
    """
    deferred = {
        str(item.get("task_id")): item
        for item in runtime.deferred_tasks()
        if isinstance(item, dict)
    }
    tasks: list[dict[str, Any]] = []
    for task_id in runtime.list_tasks():
        handle = runtime.get_task(task_id)
        if handle is None:
            continue
        state = handle.run_state()
        wait = deferred.get(task_id)
        tasks.append(
            {
                "task_id": task_id,
                "workflow_id": handle.workflow_id,
                "state": state.type,
                "name": state.name,
                "attempt": state.attempt,
                "reason": wait.get("reason") if wait is not None else None,
                "waited_ms": wait.get("waited_ms") if wait is not None else None,
            }
        )
    return sorted(tasks, key=lambda item: item["task_id"])


def _self_node_snapshot(runtime: Runtime) -> dict[str, Any]:
    """本节点快照：身份 + 健康/容量视图 + 在途任务。

    只组装公共 API 可读字段；``labels`` / ``quotas`` 当前没有运行时读面，
    不在此处从配置私读，避免同一事实两个来源。
    """
    health = runtime.health()
    return cast(
        "dict[str, Any]",
        _jsonable(
            {
                "node_id": runtime.node_id,
                "peer_id": runtime.peer_id,
                "name": runtime.name,
                "role": runtime.role,
                "worker_state": health.get("worker_state"),
                "ready": bool(health.get("ready")),
                "draining": bool(health.get("draining")),
                "peer_count": health.get("peer_count", 0),
                "max_concurrent_tasks": runtime.max_concurrent_tasks,
                "listen_addresses": runtime.listen_addresses(),
                "store": health.get("store"),
                "store_error": health.get("store_error"),
                "tasks": _local_tasks(runtime),
            }
        ),
    )


class _HTTPError(Exception):
    """协议层直接回写的 HTTP 错误。"""

    def __init__(self, status: int, kind: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.kind = kind


@dataclass(frozen=True)
class _ServiceContext:
    runtime: Runtime
    resolver: DefinitionResolver
    poll_interval_s: float
    stop_event: threading.Event
    auth: AuthVerifier | None
    # 幂等提交账本：``idempotency_key -> workflow_id``。提交方请求超时后重试
    # 时返回同一个工作流，而不是再开一个。容量有界，超过后逐出最旧键（逐出
    # 后同键重试会重新提交，与「从未见过该键」等价）。
    submit_ledger: OrderedDict[str, str] = field(default_factory=OrderedDict)
    submit_lock: threading.Lock = field(default_factory=threading.Lock)


class _ServiceHTTPServer(ThreadingHTTPServer):
    """携带服务上下文的 HTTP 服务器。"""

    daemon_threads = True
    block_on_close = False
    context: _ServiceContext


class _RequestHandler(BaseHTTPRequestHandler):
    """把 HTTP 请求转成 Runtime 调用。"""

    server_version = "ActantService/1"
    protocol_version = "HTTP/1.1"

    # 读超时（秒）：客户端声明大 Content-Length 后不发完，会让
    # ThreadingHTTPServer 的 daemon 线程无限期阻塞在 rfile.read 上。
    # 空闲 keep-alive 连接同样在超时后关闭，由客户端重连。
    timeout = 30

    _streaming = False

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_POST(self) -> None:
        self._dispatch("POST")

    def do_PATCH(self) -> None:
        self._dispatch("PATCH")

    def log_message(self, format: str, *args: Any) -> None:
        _logger.debug("service %s - %s", self.address_string(), format % args)

    # ------------------------------------------------------------------
    # 路由与错误边界
    # ------------------------------------------------------------------

    def _dispatch(self, method: str) -> None:
        self._streaming = False
        try:
            parsed = urlparse(self.path)
            parts = [unquote(part) for part in parsed.path.strip("/").split("/") if part]
            query = parse_qs(parsed.query)
            auth = self._context().auth
            if auth is not None and not auth.has_credentials(self.headers):
                # 未携带凭据的请求不得触发请求体分配（Content-Length 可达
                # 64 MiB）。关闭连接，避免未读 body 被当作下一个请求解析。
                self.close_connection = True
                raise _HTTPError(401, "auth_failed", "missing auth headers")
            body = self._read_raw_body()
            if auth is not None:
                try:
                    auth.verify(method, self.path, self.headers, body)
                except AuthRejected as exc:
                    raise _HTTPError(exc.status, exc.kind, exc.message) from exc
            payload: dict[str, Any] = json.loads(body) if body else {}
            if not isinstance(payload, dict):
                # 合法 JSON 但不是 object（如 `[1,2]` / `5`）是客户端协议错误：
                # 必须在路由前 400 拒绝，否则首个 `.get()` 抛 AttributeError
                # 被兜底分类为 500 internal，污染服务端错误日志。
                raise _HTTPError(400, "bad_request", "request body must be a JSON object")
            self._route(method, parts, query, payload)
        except _HTTPError as exc:
            self._safe_send_json(
                exc.status, {"error": {"kind": exc.kind, "message": str(exc)}}
            )
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            # TimeoutError 来自 handler socket 超时（停滞客户端的写阻塞），
            # 与断连同语义：关连接退出，不穿透到 socketserver 的裸 traceback。
            self.close_connection = True
        except Exception as exc:  # 边界处统一转为协议错误
            status, kind = _status_for(exc)
            if status >= 500:
                _logger.exception("service: unhandled error for %s %s", method, self.path)
            else:
                _logger.debug("service: %s %s -> %s: %s", method, self.path, kind, exc)
            self._safe_send_json(
                status, {"error": {"kind": kind, "message": str(exc)}}
            )

    def _route(
        self,
        method: str,
        parts: list[str],
        query: dict[str, list[str]],
        payload: dict[str, Any],
    ) -> None:
        if parts[:2] == [PROTOCOL_VERSION, "definitions"]:
            if method == "GET":
                self._handle_definitions()
                return
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        if parts[:2] == [PROTOCOL_VERSION, "nodes"]:
            if len(parts) == 2:
                if method == "GET":
                    self._handle_nodes()
                    return
                raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")
            if len(parts) == 3 and parts[2] == "self":
                if method == "PATCH":
                    self._handle_update_self(payload)
                    return
                raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")
            raise _HTTPError(404, "not_found", f"unknown endpoint {self.path!r}")

        if parts[:2] == [PROTOCOL_VERSION, "health"]:
            if method == "GET":
                self._handle_health()
                return
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        if parts[:2] == [PROTOCOL_VERSION, "deferred"]:
            if method == "GET":
                self._handle_deferred()
                return
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        if parts[:2] == [PROTOCOL_VERSION, "why"]:
            if method == "GET":
                self._handle_why(query)
                return
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        if parts[:2] == [PROTOCOL_VERSION, "tasks"]:
            if len(parts) == 3 and method == "GET":
                self._handle_task(parts[2], query)
                return
            if len(parts) != 3:
                raise _HTTPError(404, "not_found", f"unknown endpoint {self.path!r}")
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        if parts[:2] == [PROTOCOL_VERSION, "bundle"]:
            if method == "GET":
                self._handle_bundle(query)
                return
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        if parts[:2] != [PROTOCOL_VERSION, "workflows"]:
            raise _HTTPError(404, "not_found", f"unknown endpoint {self.path!r}")

        if len(parts) == 2:
            if method == "GET":
                self._handle_list(query)
                return
            if method == "POST":
                self._handle_submit(payload)
                return
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        workflow_id = parts[2]
        if len(parts) == 3:
            if method == "GET":
                self._handle_state(workflow_id)
                return
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")

        action = parts[3]
        if action == "result" and method == "GET":
            self._handle_result(workflow_id)
        elif action == "cancel" and method == "POST":
            self._handle_cancel(workflow_id)
        elif action == "signal" and method == "POST":
            self._handle_signal(workflow_id, payload)
        elif action == "journal" and method == "GET":
            self._handle_journal(workflow_id, query)
        elif action == "pending" and method == "GET":
            self._handle_pending(workflow_id)
        elif action == "events" and method == "GET":
            self._handle_events(workflow_id, query)
        elif action in {"result", "cancel", "signal", "journal", "events", "pending"}:
            raise _HTTPError(405, "method_not_allowed", f"{method} not allowed")
        else:
            raise _HTTPError(404, "not_found", f"unknown workflow action {action!r}")

    # ------------------------------------------------------------------
    # 端点实现
    # ------------------------------------------------------------------

    def _handle_definitions(self) -> None:
        refs = self._context().resolver.references()
        self._send_json(200, {"definitions": [ref.to_dict() for ref in refs]})

    def _handle_list(self, query: dict[str, list[str]]) -> None:
        runtime = self._context().runtime
        workflow_ids = runtime.list_workflows(
            include_archived=_query_flag(query, "include_archived")
        )
        body: dict[str, Any] = {"workflow_ids": workflow_ids}
        if _query_value(query, "expand") == "summary":
            summaries: dict[str, Any] = {}
            for workflow_id in workflow_ids:
                summary = runtime.get_workflow_state_summary(workflow_id)
                if summary is not None:
                    summaries[workflow_id] = _jsonable(summary)
            body["summaries"] = summaries
        self._send_json(200, body)

    def _handle_submit(self, payload: dict[str, Any]) -> None:
        body = payload
        raw_ref = body.get("definition")
        if not isinstance(raw_ref, dict):
            raise ValueError("field 'definition' must be an object")
        ref = DefinitionRef.from_dict(raw_ref)
        raw_payload = body.get("payload")
        if not isinstance(raw_payload, str):
            raise ValueError("field 'payload' must be a base64 string")
        args, kwargs = _decode_invocation(raw_payload)
        timeout_ms = body.get("timeout_ms")
        if timeout_ms is not None and (
            not isinstance(timeout_ms, int) or isinstance(timeout_ms, bool)
        ):
            raise ValueError("field 'timeout_ms' must be an integer")
        failure_strategy = body.get("failure_strategy")
        if failure_strategy is not None and not isinstance(failure_strategy, str):
            raise ValueError("field 'failure_strategy' must be a string")
        idempotency_key = body.get("idempotency_key")
        if idempotency_key is not None and (
            not isinstance(idempotency_key, str) or not idempotency_key
        ):
            raise ValueError("field 'idempotency_key' must be a non-empty string")

        context = self._context()
        context.resolver.resolve(ref)

        def start() -> str:
            handle: FlowHandle = context.runtime.start_flow(
                ref.name,
                *args,
                version=ref.version,
                timeout_ms=timeout_ms,
                failure_strategy=failure_strategy,
                provider=context.resolver.provider,
                **kwargs,
            )
            return handle.workflow_id

        if idempotency_key is None:
            self._send_json(200, {"workflow_id": start()})
            return

        # 幂等提交：同键并发/重试只创建一次。持锁覆盖「查询 + 创建 + 记账」，
        # 否则两个并发重试仍会各建一个工作流。创建失败不记账，重试可再试。
        # 响应在锁外发送：慢客户端写 socket 不应阻塞其它键的提交。
        replayed = False
        with context.submit_lock:
            existing = context.submit_ledger.get(idempotency_key)
            if existing is not None:
                workflow_id = existing
                replayed = True
            else:
                workflow_id = start()
                while len(context.submit_ledger) >= _MAX_IDEMPOTENCY_ENTRIES:
                    context.submit_ledger.popitem(last=False)
                context.submit_ledger[idempotency_key] = workflow_id
        reply: dict[str, Any] = {"workflow_id": workflow_id}
        if replayed:
            reply["idempotent_replay"] = True
        self._send_json(200, reply)

    def _handle_state(self, workflow_id: str) -> None:
        state = self._context().runtime.get_workflow_state(workflow_id)
        self._send_json(200, {"state": _jsonable(state)})

    def _handle_result(self, workflow_id: str) -> None:
        result = self._context().runtime.get_workflow_result(workflow_id)
        self._send_json(200, {"result": _jsonable(result)})

    def _handle_nodes(self) -> None:
        runtime = self._context().runtime
        self._send_json(
            200,
            {
                "self": _self_node_snapshot(runtime),
                "peers": _jsonable(runtime.peers()),
            },
        )

    def _handle_health(self) -> None:
        self._send_json(
            200, {"health": _jsonable(self._context().runtime.health())}
        )

    def _handle_deferred(self) -> None:
        self._send_json(
            200,
            {"deferred": _jsonable(self._context().runtime.deferred_tasks())},
        )

    def _handle_why(self, query: dict[str, list[str]]) -> None:
        task_id = _query_value(query, "task_id")
        if not task_id:
            raise ValueError("query parameter 'task_id' is required")
        reason = self._context().runtime.why_pending(task_id)
        self._send_json(200, {"task_id": task_id, "reason": reason})

    def _handle_task(self, task_id: str, query: dict[str, list[str]]) -> None:
        """按 task_id 单点查询；可选 ``workflow`` 限定范围，否则扫描最近 ``limit`` 个。"""
        if not task_id:
            raise ValueError("task_id must not be empty")
        runtime = self._context().runtime
        workflow_id = _query_value(query, "workflow")
        limit = _query_int(query, "limit", default=100, minimum=1, maximum=1000)
        candidates = (
            [workflow_id]
            if workflow_id
            else runtime.list_workflows(include_archived=True)[:limit]
        )
        for candidate in candidates:
            state = runtime.get_workflow_state(candidate)
            tasks = state.get("tasks") if isinstance(state, dict) else None
            if isinstance(tasks, Mapping) and task_id in tasks:
                self._send_json(
                    200,
                    {
                        "workflow_id": candidate,
                        "task": task_row(task_id, tasks[task_id]),
                    },
                )
                return
        self._send_json(200, {"workflow_id": None, "task": None})

    def _handle_bundle(self, query: dict[str, list[str]]) -> None:
        """生成有界诊断包；只读快照，不触发重放或任务执行。"""
        workflows_limit = _query_int(
            query, "workflows", default=BUNDLE_DEFAULT_WORKFLOWS,
            minimum=1, maximum=BUNDLE_MAX_WORKFLOWS,
        )
        events_limit = _query_int(
            query, "events", default=BUNDLE_DEFAULT_EVENTS,
            minimum=0, maximum=BUNDLE_MAX_EVENTS,
        )
        runtime = self._context().runtime
        workflow_ids = runtime.list_workflows(include_archived=True)
        selected = workflow_ids[:workflows_limit]
        workflows: list[dict[str, Any]] = []
        for workflow_id in selected:
            try:
                # 只读「尾部 + 1」判定截断标志：整包对最多 workflows_limit 个
                # 工作流各读一次，全量读会让诊断请求自身制造内存/时延尖峰。
                if events_limit:
                    events = runtime.get_workflow_journal(
                        workflow_id, limit=events_limit + 1
                    )
                    truncated = len(events) > events_limit
                    tail = events[-events_limit:]
                else:
                    events = runtime.get_workflow_journal(workflow_id, limit=1)
                    truncated = len(events) > 0
                    tail = []
                workflows.append(
                    {
                        "workflow_id": workflow_id,
                        "summary": _jsonable(
                            runtime.get_workflow_state_summary(workflow_id)
                        ),
                        "journal_tail": [_jsonable(event) for event in tail],
                        "journal_truncated": truncated,
                    }
                )
            except Exception as exc:  # 单个工作流不可读不应让整包失败
                workflows.append(
                    {"workflow_id": workflow_id, "error": str(exc)}
                )
        stats = runtime.storage_stats()
        bundle = {
            "schema_version": BUNDLE_SCHEMA_VERSION,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "manifest": {
                "node_id": runtime.node_id,
                "workflow_count": len(workflow_ids),
                "workflows_included": len(workflows),
                "event_limit_per_workflow": events_limit,
                "truncated": len(workflow_ids) > len(selected),
                "limitations": [
                    "process stderr logs are not captured",
                    "content-addressed blobs are not included",
                ],
            },
            "health": _jsonable(runtime.health()),
            "store": {
                "map_size": stats.map_size,
                "used_bytes": stats.used_bytes,
                "file_bytes": stats.file_bytes,
                "entries": stats.entries,
                "readers": stats.readers,
                "max_readers": stats.max_readers,
                "utilization_ratio": stats.utilization_ratio,
            },
            "peers": _jsonable(runtime.peers()),
            "deferred": _jsonable(runtime.deferred_tasks()),
            "metrics": metrics_text(),
            "workflows": workflows,
        }
        self._send_json(200, {"bundle": _redact_secrets(bundle)})

    def _handle_update_self(self, payload: dict[str, Any]) -> None:
        draining = payload.get("draining")
        if not isinstance(draining, bool):
            raise ValueError("field 'draining' must be a boolean")
        runtime = self._context().runtime
        runtime.update_node_state(draining=draining)
        self._send_json(200, {"node": _self_node_snapshot(runtime)})

    def _handle_cancel(self, workflow_id: str) -> None:
        self._context().runtime.cancel_workflow(workflow_id)
        self._send_json(200, {"cancelled": True})

    def _handle_signal(self, workflow_id: str, payload: dict[str, Any]) -> None:
        body = payload
        key = body.get("key")
        if not isinstance(key, str) or not key:
            raise ValueError("field 'key' must be a non-empty string")
        raw_payload = body.get("payload", "")
        if not isinstance(raw_payload, str):
            raise ValueError("field 'payload' must be a base64 string")
        delivered = self._context().runtime.signal_wait_point(
            workflow_id, key, _decode_bytes(raw_payload)
        )
        if delivered is None:
            self._send_json(200, {"delivered": False, "payload": None})
        else:
            self._send_json(
                200, {"delivered": True, "payload": _encode_bytes(delivered)}
            )

    def _handle_journal(self, workflow_id: str, query: dict[str, list[str]]) -> None:
        raw = _query_flag(query, "raw")
        after = _after_cursor(query)
        limit = _query_limit(query)
        runtime = self._context().runtime
        # 与 pending / events 同口径：先确认工作流存在。journal 对不存在的工作流
        # 返回空页会让客户端无法区分「新工作流还没有事件」和「根本不存在」。
        if runtime.get_workflow_state_summary(workflow_id) is None:
            raise _HTTPError(404, "not_found", f"workflow {workflow_id!r} not found")
        if raw:
            events = runtime.get_workflow_history(workflow_id, after=after)
            self._send_json(
                200,
                {
                    "events": [_jsonable(e) for e in events],
                    "raw": True,
                    "next_cursor": _cursor_string(events[-1], "sequence")
                    if events
                    else _format_cursor(after),
                },
            )
        else:
            # limit 只取最近 n 条（列表/诊断面的读放大防护）；游标分页与
            # limit 互斥使用——带游标的增量消费不截尾。
            events = runtime.get_workflow_journal(
                workflow_id, after=after, limit=None if after else limit
            )
            self._send_json(
                200,
                {
                    "events": [_jsonable(event) for event in events],
                    "next_cursor": _cursor_string(events[-1], "seq")
                    if events
                    else _format_cursor(after),
                },
            )

    def _handle_pending(self, workflow_id: str) -> None:
        rows = self._context().runtime.pending_nodes(workflow_id)
        if rows is None:
            raise _HTTPError(404, "not_found", f"workflow {workflow_id!r} not found")
        self._send_json(200, {"pending": _jsonable(rows)})

    def _handle_events(
        self, workflow_id: str, query: dict[str, list[str]]
    ) -> None:
        context = self._context()
        if context.runtime.get_workflow_state_summary(workflow_id) is None:
            raise _HTTPError(404, "not_found", f"workflow {workflow_id!r} not found")
        after_seq = _after_seq(query, self.headers.get("Last-Event-ID"))

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        self._streaming = True
        self.close_connection = True

        last_seq = after_seq
        # 精确游标：seq 单独不够（同一 wall_time 下 logical 区分先后）。首轮
        # 无游标时全量读一次并按 after_seq 过滤；之后只取增量。
        cursor: tuple[int, int, int] | None = None
        last_write = time.monotonic()
        try:
            while not context.stop_event.is_set():
                events = context.runtime.get_workflow_journal(
                    workflow_id, after=cursor
                )
                last_seq, emitted, cursor = self._emit_events(events, last_seq, cursor)
                if emitted:
                    last_write = time.monotonic()

                # 终态判定用 summary（避免每 200ms 克隆全部任务结果的全量
                # 快照——Runtime 文档明示的反模式）；终态确认后按游标再读一次，
                # 承载与终态同批写入的收尾事件。
                state = context.runtime.get_workflow_state_summary(workflow_id)
                if state is None or is_terminal(state.get("state")):
                    last_seq, emitted, cursor = self._emit_events(
                        context.runtime.get_workflow_journal(
                            workflow_id, after=cursor
                        ),
                        last_seq,
                        cursor,
                    )
                    if emitted:
                        last_write = time.monotonic()
                        continue
                    terminal_state = None if state is None else state.get("state")
                    data = json.dumps({"state": terminal_state}, ensure_ascii=False)
                    self.wfile.write(f"event: end\ndata: {data}\n\n".encode())
                    self.wfile.flush()
                    return

                if time.monotonic() - last_write >= _SSE_HEARTBEAT_S:
                    self.wfile.write(b": keep-alive\n\n")
                    self.wfile.flush()
                    last_write = time.monotonic()
                time.sleep(context.poll_interval_s)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            _logger.debug("service: client disconnected from events for %s", workflow_id)

    def _emit_events(
        self,
        events: list[dict[str, Any]],
        last_seq: int,
        cursor: tuple[int, int, int] | None,
    ) -> tuple[int, bool, tuple[int, int, int] | None]:
        emitted = False
        for event in events:
            seq = _event_seq(event)
            if seq <= last_seq:
                continue
            last_seq = seq
            cursor = _journal_cursor(event, cursor)
            data = json.dumps(_jsonable(event), ensure_ascii=False, separators=(",", ":"))
            self.wfile.write(f"id: {seq}\ndata: {data}\n\n".encode())
            emitted = True
        if emitted:
            self.wfile.flush()
        # 游标跟随本批扫描到的最后一条事件推进——与是否实际下发无关。被
        # `last_seq` 跳过的重连重复项也必须推过游标：否则 head 处重连的订阅者
        # 每个轮询周期都从头全量重读 journal（读放大 O(journal)×轮询频率）。
        if events:
            cursor = _journal_cursor(events[-1], cursor)
        return last_seq, emitted, cursor

    # ------------------------------------------------------------------
    # 请求/响应辅助
    # ------------------------------------------------------------------

    def _context(self) -> _ServiceContext:
        return cast("_ServiceHTTPServer", self.server).context

    def _read_raw_body(self) -> bytes:
        """读原始请求体（签名覆盖原始字节）；GET 无 Content-Length 即空体。"""
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            return b""
        try:
            length = int(raw_length)
        except ValueError as exc:
            raise ValueError(f"invalid Content-Length {raw_length!r}") from exc
        if length <= 0:
            return b""
        if length > _MAX_BODY_BYTES:
            raise _HTTPError(413, "payload_too_large", "request body too large")
        data = self.rfile.read(length)
        if len(data) != length:
            raise _HTTPError(400, "bad_request", "incomplete request body")
        return data

    def _send_json(self, status: int, body: Mapping[str, Any]) -> None:
        data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        self.wfile.flush()

    def _safe_send_json(self, status: int, body: Mapping[str, Any]) -> None:
        if self._streaming:
            self.close_connection = True
            return
        try:
            self._send_json(status, body)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True


class ServiceServer:
    """在已启动的 Runtime 上暴露服务协议 v1。"""

    name = "act-service"

    def __init__(
        self,
        runtime: Runtime,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        resolver: DefinitionResolver | None = None,
        poll_interval_ms: int = 200,
        allow_insecure: bool = False,
        auth_key: str | None = None,
        auth_window_s: int = 300,
    ) -> None:
        """
        Args:
            runtime: 已启动的 Runtime；服务不接管其生命周期。
            host: 监听地址。默认仅本机；非 loopback 地址需要
                ``allow_insecure=True`` 显式确认。
            port: 监听端口；``0`` 表示由内核分配。
            resolver: 定义解析器；默认使用目标 Runtime 的 ``definition_provider``
                （默认进程级 ``FLOW_REGISTRY``），使 service 校验与 host 重放
                共用同一作用域。
            poll_interval_ms: SSE 轮询和事件检查间隔。
            allow_insecure: 允许监听非 loopback 地址。协议会
                ``cloudpickle.loads`` 客户端载荷，只应在可信网络内开启。
            auth_key: HMAC 鉴权密钥（``generate_auth_key()`` 生成的 hex）。
                设置后所有请求须带 ``X-Act-*`` 签名头，否则 401；未设置
                （默认）则无鉴权。
            auth_window_s: 签名时间窗秒数（覆盖 NTP 偏移；nonce 缓存 TTL
                取其 2 倍）。

        Raises:
            ValueError: ``poll_interval_ms`` 非正、``auth_key`` 非 hex，
                或非 loopback 监听未显式确认。
        """
        if poll_interval_ms <= 0:
            raise ValueError("poll_interval_ms must be positive")
        loopback = _is_loopback(host)
        if not loopback and not allow_insecure and auth_key is None:
            raise ValueError(
                "ServiceServer 无鉴权且会反序列化客户端载荷；"
                "非 loopback 监听需显式 allow_insecure=True 或设置 auth_key"
            )
        if not loopback and auth_key is None:
            _logger.warning(
                "service: 监听非 loopback 地址 %s；协议 v1 无鉴权，"
                "必须置于可信反向代理或网络隔离之后",
                host,
            )
        self._context = _ServiceContext(
            runtime=runtime,
            resolver=(
                DefinitionResolver(runtime.definition_provider)
                if resolver is None
                else resolver
            ),
            poll_interval_s=poll_interval_ms / 1000.0,
            stop_event=threading.Event(),
            auth=(AuthVerifier(auth_key, window_s=auth_window_s) if auth_key else None),
        )
        self._httpd = _ServiceHTTPServer((host, port), _RequestHandler)
        self._httpd.context = self._context
        self._thread: threading.Thread | None = None

    @property
    def address(self) -> tuple[str, int]:
        """实际监听地址（端口为 0 时返回内核分配的端口）。"""
        return cast("tuple[str, int]", self._httpd.server_address)

    @property
    def base_url(self) -> str:
        """客户端可用的基础 URL。"""
        host, port = self.address
        return f"http://{host}:{port}"

    @property
    def running(self) -> bool:
        """服务线程是否已启动。"""
        return self._thread is not None

    def install(self, runtime: Any) -> None:
        """作为 ``Runtime.install`` 扩展启动服务。

        Raises:
            ValueError: 传入的 Runtime 不是构造时的目标。
        """
        if runtime is not self._context.runtime:
            raise ValueError("ServiceServer.install: runtime mismatch")
        self.start()

    def close(self) -> None:
        """``Runtime.stop()`` 时的扩展收尾：等价于 :meth:`stop`。"""
        self.stop()

    def start(self) -> None:
        """在后台线程开始服务。

        Raises:
            InvalidStateError: 重复启动。
        """
        if self._thread is not None:
            raise InvalidStateError("ServiceServer is already started")
        thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="actant-service",
            daemon=True,
        )
        self._thread = thread
        thread.start()

    def stop(self) -> None:
        """停止服务；可重复调用。"""
        if self._thread is None:
            return
        self._context.stop_event.set()
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5.0)
        self._thread = None

    def __enter__(self) -> ServiceServer:
        self.start()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.stop()


class ServiceClient:
    """调用服务协议 v1 的客户端（无第三方依赖）。"""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 30.0,
        auth_key: str | None = None,
    ) -> None:
        if not base_url:
            raise ValueError("base_url must not be empty")
        self._base = base_url.rstrip("/")
        self._timeout_s = timeout_s
        self._signer = AuthSigner(auth_key) if auth_key else None

    def submit(
        self,
        definition: DefinitionRef,
        *args: Any,
        timeout_ms: int | None = None,
        failure_strategy: str | None = None,
        idempotency_key: str | None = None,
        **kwargs: Any,
    ) -> str:
        """提交一次 flow 调用，返回 ``workflow_id``。

        ``idempotency_key`` 非空时，服务端对同键提交只创建一次工作流：请求超时
        后的重试返回首次的 ``workflow_id``，不会重复执行。
        """
        body: dict[str, Any] = {
            "definition": definition.to_dict(),
            "payload": _encode_invocation(args, kwargs),
        }
        if timeout_ms is not None:
            body["timeout_ms"] = timeout_ms
        if failure_strategy is not None:
            body["failure_strategy"] = failure_strategy
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        response = self._request("POST", f"{_PREFIX}/workflows", body)
        workflow_id = response.get("workflow_id")
        if not isinstance(workflow_id, str) or not workflow_id:
            raise InternalError("service response missed 'workflow_id'")
        return workflow_id

    def list_workflows(self, *, include_archived: bool = False) -> list[str]:
        """列出工作流 id。"""
        path = f"{_PREFIX}/workflows"
        if include_archived:
            path += "?include_archived=1"
        response = self._request("GET", path)
        workflow_ids = response.get("workflow_ids")
        if not isinstance(workflow_ids, list) or not all(
            isinstance(item, str) for item in workflow_ids
        ):
            raise InternalError("service response has invalid 'workflow_ids'")
        return cast("list[str]", workflow_ids)

    def definitions(self) -> list[DefinitionRef]:
        """列出宿主已登记定义的引用（提交方无需本地导入 flow 代码）。"""
        response = self._request("GET", "/v1/definitions")
        raw_definitions = response.get("definitions")
        if not isinstance(raw_definitions, list):
            raise InternalError("service response has invalid 'definitions'")
        return [DefinitionRef.from_dict(item) for item in raw_definitions]

    def resubmit(self, workflow_id: str) -> str:
        """按原 invocation 克隆并重跑工作流，返回新 ``workflow_id``。"""
        return self.resubmit_with_definition(workflow_id)[0]

    def resubmit_with_definition(
        self, workflow_id: str
    ) -> tuple[str, DefinitionRef]:
        """按原 invocation 重跑，返回 ``(新 workflow_id, 解析后的定义引用)``。

        入参来自 journal 首条 ``submitted`` 事件的 ``invocation.args``；定义
        按宿主当前登记的同名同版本引用解析。无 invocation 抛
        ``NotFoundError``，定义缺失抛 ``DefinitionNotFoundError``，参数不可
        还原抛 ``SerializationError``。
        """
        invocation: Mapping[str, Any] | None = None
        for event in self.journal(workflow_id):
            if event.get("kind") == "submitted" and isinstance(
                event.get("invocation"), Mapping
            ):
                candidate = event["invocation"]
                if isinstance(candidate.get("name"), str) and isinstance(
                    candidate.get("version"), int
                ):
                    invocation = candidate
                break
        if invocation is None:
            raise NotFoundError(f"workflow {workflow_id!r} has no invocation record")
        try:
            loaded = cloudpickle.loads(invocation.get("args"))
        except Exception as e:  # 反序列化边界：入参字节不可还原
            raise SerializationError(
                f"failed to decode invocation args: {e}"
            ) from e
        if not (
            isinstance(loaded, tuple)
            and len(loaded) == 2
            and isinstance(loaded[0], tuple)
            and isinstance(loaded[1], dict)
        ):
            raise SerializationError(
                "invocation args payload has unexpected shape"
            )
        positional, keywords = loaded
        ref = next(
            (
                item
                for item in self.definitions()
                if item.name == invocation["name"]
                and item.version == invocation["version"]
            ),
            None,
        )
        if ref is None:
            raise DefinitionNotFoundError(
                f"host has not registered {invocation['name']!r}"
                f"@{invocation['version']}"
            )
        return self.submit(ref, *positional, **keywords), ref


    def list_workflows_summaries(
        self, *, include_archived: bool = False
    ) -> tuple[list[str], dict[str, dict[str, Any]]]:
        """列出工作流 id 与各自的状态摘要（单请求，供面板轮询）。"""
        path = f"{_PREFIX}/workflows?expand=summary"
        if include_archived:
            path += "&include_archived=1"
        response = self._request("GET", path)
        workflow_ids = response.get("workflow_ids")
        summaries = response.get("summaries")
        if not isinstance(workflow_ids, list) or not all(
            isinstance(item, str) for item in workflow_ids
        ):
            raise InternalError("service response has invalid 'workflow_ids'")
        if not isinstance(summaries, dict):
            raise InternalError(
                "service response has invalid 'summaries' — "
                "面板轮询需要 act-service >= 0.3.0"
            )
        return cast("list[str]", workflow_ids), summaries

    def state(self, workflow_id: str) -> dict[str, Any] | None:
        """查询工作流状态；不存在时返回 ``None``。"""
        response = self._request(
            "GET", f"{_PREFIX}/workflows/{_path_id(workflow_id)}"
        )
        state = _from_jsonable(response.get("state"))
        if state is None:
            return None
        if not isinstance(state, dict):
            raise InternalError("service response has invalid 'state'")
        return cast("dict[str, Any]", state)

    def task(
        self,
        task_id: str,
        *,
        workflow_id: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any] | None:
        """按 task_id 单点查询；不存在时返回 ``None``。

        ``workflow_id`` 省略时由服务端扫描最近 ``limit`` 个工作流，避免客户端
        逐工作流发起请求。
        """
        params: dict[str, Any] = {"limit": int(limit)}
        if workflow_id:
            params["workflow"] = workflow_id
        path = f"{_PREFIX}/tasks/{_path_id(task_id)}?{urlencode(params)}"
        response = self._request("GET", path)
        task = _from_jsonable(response.get("task"))
        if task is None:
            return None
        if not isinstance(task, dict):
            raise InternalError("service response has invalid 'task'")
        row = dict(task)
        row["workflow_id"] = response.get("workflow_id")
        return cast("dict[str, Any]", row)

    def result(self, workflow_id: str) -> Any:
        """读取工作流持久化返回值。"""
        response = self._request(
            "GET", f"{_PREFIX}/workflows/{_path_id(workflow_id)}/result"
        )
        return _from_jsonable(response.get("result"))

    def nodes(self) -> dict[str, Any]:
        """读取集群视图：``{"self": {...}, "peers": [...]}``。

        本节点快照含身份、worker 状态、draining、容量、监听地址与本节点在途
        任务；``peers`` 为心跳新鲜的在线成员（不含本节点，无任务级明细）。
        """
        response = self._request("GET", f"{_PREFIX}/nodes")
        self_node = _from_jsonable(response.get("self"))
        peers = _from_jsonable(response.get("peers"))
        if not isinstance(self_node, dict) or not isinstance(peers, list):
            raise InternalError("service response has invalid 'self'/'peers'")
        return {"self": self_node, "peers": peers}

    def health(self) -> dict[str, Any]:
        """读取本节点健康 / 就绪快照（``Runtime.health``）。"""
        response = self._request("GET", f"{_PREFIX}/health")
        health = _from_jsonable(response.get("health"))
        if not isinstance(health, dict):
            raise InternalError("service response has invalid 'health'")
        return cast("dict[str, Any]", health)

    def deferred(self) -> list[dict[str, Any]]:
        """读取本节点放置 / 配额延后的任务快照。"""
        response = self._request("GET", f"{_PREFIX}/deferred")
        rows = _from_jsonable(response.get("deferred"))
        if not isinstance(rows, list) or not all(isinstance(item, dict) for item in rows):
            raise InternalError("service response has invalid 'deferred'")
        return cast("list[dict[str, Any]]", rows)

    def why(self, task_id: str) -> str | None:
        """读取单任务最近一次延后原因；无记录时返回 ``None``。"""
        if not task_id:
            raise ValueError("task_id must not be empty")
        response = self._request(
            "GET", f"{_PREFIX}/why?task_id={quote(task_id, safe='')}"
        )
        reason = response.get("reason")
        if reason is not None and not isinstance(reason, str):
            raise InternalError("service response has invalid 'reason'")
        return reason

    def bundle(
        self,
        *,
        workflows: int = BUNDLE_DEFAULT_WORKFLOWS,
        events: int = BUNDLE_DEFAULT_EVENTS,
    ) -> dict[str, Any]:
        """获取有界诊断包（health / store / peers / deferred / metrics / workflows）。"""
        if workflows <= 0 or events < 0:
            raise ValueError("workflows must be > 0 and events must be >= 0")
        response = self._request(
            "GET", f"{_PREFIX}/bundle?workflows={workflows}&events={events}"
        )
        bundle = _from_jsonable(response.get("bundle"))
        if not isinstance(bundle, dict):
            raise InternalError("service response has invalid 'bundle'")
        return cast("dict[str, Any]", bundle)

    def set_draining(self, draining: bool) -> dict[str, Any]:
        """排空（``True``）或恢复（``False``）本节点，返回更新后的本节点快照。"""
        response = self._request(
            "PATCH", f"{_PREFIX}/nodes/self", {"draining": draining}
        )
        node = _from_jsonable(response.get("node"))
        if not isinstance(node, dict):
            raise InternalError("service response has invalid 'node'")
        return cast("dict[str, Any]", node)

    def cancel(self, workflow_id: str) -> None:
        """取消工作流。"""
        self._request(
            "POST", f"{_PREFIX}/workflows/{_path_id(workflow_id)}/cancel", {}
        )

    def signal(
        self, workflow_id: str, key: str, payload: bytes = b""
    ) -> bytes | None:
        """递交等待点信号。

        Returns:
            被唤醒等待点记录的 payload；``None`` 表示信号已入缓冲。
        """
        response = self._request(
            "POST",
            f"{_PREFIX}/workflows/{_path_id(workflow_id)}/signal",
            {"key": key, "payload": _encode_bytes(payload)},
        )
        delivered = response.get("delivered")
        if not isinstance(delivered, bool):
            raise InternalError("service response has invalid 'delivered'")
        if not delivered:
            return None
        raw = response.get("payload")
        if not isinstance(raw, str):
            raise InternalError("service response has invalid 'payload'")
        return _decode_bytes(raw)

    def journal(
        self,
        workflow_id: str,
        *,
        raw: bool = False,
        after: tuple[int, int, int] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """读取工作流稳定 journal；``raw=True`` 读取底层事件历史。

        ``after`` 是精确游标 ``(seq, timestamp_ns, logical)``，取自上一批最后
        一条事件的对应字段（``raw=True`` 时首项为 ``sequence``）；只返回其后的
        增量。``limit`` 只取最近 n 条（与 ``after`` 互斥使用，服务端带游标的
        增量消费不截尾），供列表/诊断面避免全量读放大。工作流被裁剪到游标
        之后时，应重新读取状态建立基线。
        """
        path = f"{_PREFIX}/workflows/{_path_id(workflow_id)}/journal"
        params: list[str] = []
        if raw:
            params.append("raw=1")
        if after is not None:
            params.append(f"after={after[0]}:{after[1]}:{after[2]}")
        if after is None and limit is not None:
            params.append(f"limit={limit}")
        if params:
            path += "?" + "&".join(params)
        response = self._request("GET", path)
        return _decode_events(response.get("events"))

    def pending(self, workflow_id: str) -> list[dict[str, Any]]:
        """列出尚未开始的节点与阻塞原因（工作流不存在抛 ``NotFoundError``）。"""
        response = self._request(
            "GET", f"{_PREFIX}/workflows/{_path_id(workflow_id)}/pending"
        )
        rows = _from_jsonable(response.get("pending"))
        if not isinstance(rows, list) or not all(isinstance(item, dict) for item in rows):
            raise InternalError("service response has invalid 'pending'")
        return cast("list[dict[str, Any]]", rows)

    def subscribe(
        self,
        workflow_id: str,
        *,
        after_seq: int = 0,
        stop_event: threading.Event | None = None,
    ) -> Iterator[dict[str, Any]]:
        """订阅 journal 增量，工作流终态后迭代结束。

        ``stop_event`` 置位后迭代尽快返回。事件流是 ``Connection: close``
        语义（服务端每订阅一条独立连接），读超时取 ``ServiceClient`` 的请求
        超时（``timeout_s``）；退出延迟的实际上界是服务端 keep-alive 周期
        （5s）：空闲流的 keep-alive 字节会唤醒读循环并检查 stop_event。没有
        该轮询检查时纯阻塞读永不返回，消费线程随流永久泄漏。
        """
        parsed = urllib.parse.urlsplit(self._base)
        host = parsed.hostname
        if not host:
            raise ValueError(f"invalid service base URL {self._base!r}")
        path = (
            f"{_PREFIX}/workflows/{_path_id(workflow_id)}/events"
            f"?after_seq={after_seq}"
        )
        headers = {"Accept": "text/event-stream"}
        if self._signer is not None:
            headers.update(self._signer.headers("GET", path, b""))
        conn = http.client.HTTPConnection(host, parsed.port, timeout=self._timeout_s)
        try:
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            if response.status == 401:
                raise _auth_error_from_body(response.read())
            if response.status != 200:
                raw = response.read()
                kind = "internal"
                message = f"service subscribe failed with HTTP {response.status}"
                try:
                    error = json.loads(raw).get("error")
                    if isinstance(error, dict):
                        kind = str(error.get("kind") or kind)
                        message = str(error.get("message") or message)
                except ValueError:
                    pass
                _raise_service_error(kind, message)
            # read1 直接透传单次底层读取（不凑满 n），超时与行缓冲语义：
            # 已到达的半行保留在内部缓冲不丢失；空闲流靠超时轮询 stop_event
            # 退出（否则 keep-alive 持续重置 socket 计时，阻塞读永不超时）。
            event_type = "message"
            data_lines: list[str] = []
            buffer = b""
            while True:
                if stop_event is not None and stop_event.is_set():
                    return
                try:
                    chunk = response.read1(65536)
                except TimeoutError:
                    continue  # 超时轮询 stop_event（keep-alive 到达也会唤醒）
                except OSError as exc:
                    if stop_event is not None and stop_event.is_set():
                        return
                    raise NetworkError(
                        f"service subscribe read failed: {exc}"
                    ) from exc
                if not chunk:
                    return
                buffer += chunk
                while b"\n" in buffer:
                    raw_line, buffer = buffer.split(b"\n", 1)
                    line = raw_line.decode("utf-8").rstrip("\r")
                    if not line:
                        if data_lines:
                            event = _decode_sse_event(event_type, data_lines)
                            if event is not None:
                                yield event
                        event_type = "message"
                        data_lines = []
                    elif line.startswith(":"):
                        continue
                    elif line.startswith("event:"):
                        event_type = line[len("event:") :].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[len("data:") :].lstrip())
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # HTTP 辅助
    # ------------------------------------------------------------------

    def _request(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None = None,
        *,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json; charset=utf-8"
        if self._signer is not None:
            headers.update(self._signer.headers(method, path, data or b""))
        request = urllib.request.Request(
            self._base + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(
                request, timeout=self._timeout_s if timeout_s is None else timeout_s
            ) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            self._raise_http_error(exc)
        except urllib.error.URLError as exc:
            raise NetworkError(f"service request to {path} failed: {exc.reason}") from exc

        try:
            parsed = json.loads(raw)
        except ValueError as exc:
            raise InternalError(f"service response is not JSON: {raw[:200]!r}") from exc
        if not isinstance(parsed, dict):
            raise InternalError("service response must be a JSON object")
        return parsed

    def _raise_http_error(self, exc: urllib.error.HTTPError) -> NoReturn:
        raw = exc.read()
        kind = "internal"
        message = f"service request failed with HTTP {exc.code}"
        if exc.code == 401:
            raise _auth_error_from_body(raw) from None
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            error = parsed.get("error")
            if isinstance(error, dict):
                raw_kind = error.get("kind")
                raw_message = error.get("message")
                if isinstance(raw_kind, str):
                    kind = raw_kind
                if isinstance(raw_message, str):
                    message = raw_message
        _raise_service_error(kind, message)


def _auth_error_from_body(raw: bytes) -> AuthError:
    """把 401 响应体还原为 ``AuthError``（请求与 SSE 两条路径共用）。"""
    message = "unauthorized"
    try:
        error = json.loads(raw).get("error")
        if isinstance(error, dict) and isinstance(error.get("message"), str):
            message = str(error["message"])
    except ValueError:
        pass
    return AuthError(f"鉴权失败：{message}")


def _raise_service_error(kind: str, message: str) -> NoReturn:
    definition_error = _DEFINITION_ERRORS.get(kind)
    if definition_error is not None:
        raise definition_error(message)
    raise_for_kind(kind, message)
    raise InternalError(f"raise_for_kind returned for unknown kind {kind!r}")


def _status_for(exc: Exception) -> tuple[int, str]:
    kind = cast("str", getattr(exc, "kind", "internal"))
    if isinstance(exc, (DefinitionNotFoundError, NotFoundError)):
        return 404, kind
    if isinstance(exc, (DefinitionVersionMismatchError, DefinitionHashMismatchError)):
        return 400, kind
    # 请求体字段校验使用裸 ``ValueError``；kind 必须归一到 ``bad_request``，
    # 否则 ``getattr(exc, "kind", "internal")`` 会把它报成 ``internal``，
    # 客户端拿到「This is likely a bug in Actant」——畸形输入不是服务端 bug。
    if isinstance(exc, (ValueError, TypeError)):
        return 400, "bad_request"
    if isinstance(exc, (AlreadyExistsError, InvalidStateError)):
        return 409, kind
    if isinstance(exc, ActantTimeoutError):
        return 504, kind
    return 500, kind


def _path_id(workflow_id: str) -> str:
    if not workflow_id:
        raise ValueError("workflow_id must not be empty")
    return quote(workflow_id, safe="")


def _query_value(query: dict[str, list[str]], key: str) -> str:
    values = query.get(key)
    return values[0] if values else ""


def _query_int(
    query: dict[str, list[str]],
    key: str,
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    """解析有界整数查询参数；缺省取默认值，越界或非整数直接 400。"""
    raw = _query_value(query, key)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"query parameter '{key}' must be an integer") from exc
    if value < minimum or value > maximum:
        raise ValueError(
            f"query parameter '{key}' must be between {minimum} and {maximum}"
        )
    return value


def _query_flag(query: dict[str, list[str]], key: str) -> bool:
    values = query.get(key)
    if not values:
        return False
    return values[0].lower() in {"1", "true", "yes", "on"}


def _query_limit(query: dict[str, list[str]]) -> int | None:
    """解析 ``limit`` 查询参数；缺省或非法值返回 ``None``（全量语义）。"""
    values = query.get("limit")
    if not values:
        return None
    try:
        limit = int(values[0])
    except ValueError:
        return None
    return limit if limit > 0 else None


def _after_seq(query: dict[str, list[str]], header: str | None) -> int:
    values = query.get("after_seq")
    raw = values[0] if values else header
    if raw is None or raw == "":
        return 0
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"invalid after_seq {raw!r}") from exc
    if value < 0:
        raise ValueError("after_seq must be >= 0")
    return value


def _event_seq(event: Mapping[str, Any]) -> int:
    value = event.get("seq")
    return value if isinstance(value, int) else 0


_U64_MAX = 2**64 - 1
_U32_MAX = 2**32 - 1


def _after_cursor(query: dict[str, list[str]]) -> tuple[int, int, int] | None:
    """解析 ``?after=<seq>:<timestamp_ns>:<logical>``；缺省或空串表示从头读取。

    非法格式或超出 Rust 侧 ``(u64, u64, u32)`` 范围时以 ``400 invalid_cursor``
    拒绝，避免 PyO3 的 ``OverflowError`` 逃逸成 500。
    """
    values = query.get("after")
    if not values or values[0] == "":
        return None
    raw = values[0]
    parts = raw.split(":")
    try:
        if len(parts) != 3:
            raise ValueError
        cursor = (int(parts[0]), int(parts[1]), int(parts[2]))
    except ValueError:
        raise _HTTPError(
            400,
            "invalid_cursor",
            f"invalid cursor {raw!r}: expected <seq>:<timestamp_ns>:<logical>",
        ) from None
    if any(part < 0 for part in cursor):
        raise _HTTPError(
            400, "invalid_cursor", f"invalid cursor {raw!r}: values must be >= 0"
        )
    if cursor[0] > _U64_MAX or cursor[1] > _U64_MAX or cursor[2] > _U32_MAX:
        raise _HTTPError(
            400, "invalid_cursor", f"invalid cursor {raw!r}: value out of range"
        )
    return cursor


def _format_cursor(cursor: tuple[int, int, int] | None) -> str | None:
    """把游标格式化为协议字符串；``None`` 保持 ``None``。"""
    if cursor is None:
        return None
    return f"{cursor[0]}:{cursor[1]}:{cursor[2]}"


def _cursor_string(event: Mapping[str, Any], seq_key: str) -> str | None:
    """从事件取下一轮游标字符串；字段缺失（旧服务端 / 解码异常）时返回 ``None``。"""
    seq = event.get(seq_key)
    timestamp_ns = event.get("timestamp_ns")
    logical = event.get("logical")
    if (
        isinstance(seq, int)
        and isinstance(timestamp_ns, int)
        and isinstance(logical, int)
    ):
        return f"{seq}:{timestamp_ns}:{logical}"
    return None


def _journal_cursor(
    event: Mapping[str, Any],
    fallback: tuple[int, int, int] | None,
) -> tuple[int, int, int] | None:
    """从 journal 事件取精确游标 ``(seq, timestamp_ns, logical)``。

    缺字段（旧服务端 / 解码异常）时保留上一游标，避免把"未知"当成"从头"。
    """
    seq = event.get("seq")
    timestamp_ns = event.get("timestamp_ns")
    logical = event.get("logical")
    if (
        isinstance(seq, int)
        and isinstance(timestamp_ns, int)
        and isinstance(logical, int)
    ):
        return (seq, timestamp_ns, logical)
    return fallback


def _encode_invocation(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
    try:
        raw = cloudpickle.dumps((args, kwargs))
    except Exception as exc:  # 序列化边界
        raise SerializationError(f"failed to serialize flow arguments: {exc}") from exc
    return _encode_bytes(raw)


def _decode_invocation(payload: str) -> tuple[tuple[Any, ...], dict[str, Any]]:
    raw = _decode_bytes(payload)
    try:
        value = cloudpickle.loads(raw)
    except Exception as exc:  # 反序列化边界
        raise SerializationError(f"failed to deserialize flow arguments: {exc}") from exc
    if (
        not isinstance(value, tuple)
        or len(value) != 2
        or not isinstance(value[0], tuple)
        or not isinstance(value[1], dict)
    ):
        raise ValueError("payload must encode (args, kwargs)")
    return value[0], cast("dict[str, Any]", value[1])


def _encode_bytes(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _decode_bytes(data: str) -> bytes:
    try:
        return base64.b64decode(data.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError) as exc:
        raise ValueError("invalid base64 payload") from exc


_SECRET_KEY_MARKERS = ("password", "secret", "token", "auth_key", "signing_key")


def _redact_secrets(value: Any) -> Any:
    """递归替换敏感键的值；诊断包不携带凭据。"""
    if isinstance(value, Mapping):
        redacted: dict[str, Any] = {}
        for key, item in value.items():
            key_str = str(key)
            if any(marker in key_str.lower() for marker in _SECRET_KEY_MARKERS):
                redacted[key_str] = "[redacted]"
            else:
                redacted[key_str] = _redact_secrets(item)
        return redacted
    if isinstance(value, (list, tuple)):
        return [_redact_secrets(item) for item in value]
    return value


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$bytes": _encode_bytes(bytes(value))}
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    try:
        return {"$pickle": _encode_bytes(cloudpickle.dumps(value))}
    except Exception as exc:  # 序列化边界
        raise SerializationError(f"failed to serialize protocol value: {exc}") from exc


def _from_jsonable(value: Any) -> Any:
    if isinstance(value, Mapping):
        if set(value) == {"$bytes"}:
            raw = value["$bytes"]
            if not isinstance(raw, str):
                raise InternalError("invalid $bytes payload")
            return _decode_bytes(raw)
        if set(value) == {"$pickle"}:
            raw = value["$pickle"]
            if not isinstance(raw, str):
                raise InternalError("invalid $pickle payload")
            try:
                return cloudpickle.loads(_decode_bytes(raw))
            except Exception as exc:  # 反序列化边界
                raise SerializationError(
                    f"failed to deserialize protocol value: {exc}"
                ) from exc
        return {key: _from_jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_from_jsonable(item) for item in value]
    return value


def _decode_events(raw_events: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_events, list):
        raise InternalError("service response has invalid 'events'")
    events: list[dict[str, Any]] = []
    for item in raw_events:
        event = _from_jsonable(item)
        if not isinstance(event, dict):
            raise InternalError("service response has invalid journal event")
        events.append(cast("dict[str, Any]", event))
    return events


def _decode_sse_event(event_type: str, data_lines: list[str]) -> dict[str, Any] | None:
    if event_type == "end":
        return None
    try:
        payload = json.loads("\n".join(data_lines))
    except ValueError as exc:
        raise InternalError(f"invalid SSE payload: {exc}") from exc
    event = _from_jsonable(payload)
    if not isinstance(event, dict):
        raise InternalError("SSE event must be a JSON object")
    return cast("dict[str, Any]", event)
