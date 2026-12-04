"""``actant-service``：基于服务协议 v1 的在线命令行。

核心包 ``actant`` 只保留离线命令；需要连接已启动服务节点的读写命令
（``health`` / ``inspect`` / ``journal`` / ``pending`` / ``deferred`` /
``why`` / ``cancel`` / ``signal`` / ``drain`` / ``submit`` / ``resubmit`` /
``bundle`` / ``tui``）由本模块提供，通过 console script ``actant-service``
调用。

输出契约与 ``actant`` 共用：读取命令支持 ``--json``，输出
``{schema_version, kind, ok, data, error}``，并使用同一组稳定退出码。共享的
输出与连接辅助函数从 :mod:`actant.cli` 导入，避免两个命令行各自维护一套。

.. note::
    本模块是 ``actant`` 的调用方：核心包不在导入时依赖本扩展；只有
    ``actant worker --service-host`` 与 ``actant doctor`` 的服务探针会在运行
    时延迟导入 ``act_ext_service``。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from act_ext_service import contracts
from act_ext_service.definitions import DefinitionNotFoundError
from act_ext_service.protocol import (
    BUNDLE_DEFAULT_EVENTS,
    BUNDLE_DEFAULT_WORKFLOWS,
    BUNDLE_MAX_EVENTS,
    BUNDLE_MAX_WORKFLOWS,
)
from actant.cli import (
    ENV_SERVICE_AUTH_KEY,
    EXIT_CONFIRM_REQUIRED,
    EXIT_ERROR,
    EXIT_NOT_FOUND,
    EXIT_OK,
    EXIT_USAGE,
    _add_output_args,
    _add_service_args,
    _CliError,
    _emit_error,
    _emit_json,
    _json_mode,
    _json_safe,
    _open_service_client,
    _resolve_auth_key,
    _resolve_service_url,
    _service_failure,
)
from actant.exceptions import NotFoundError, SerializationError

__all__ = ["main"]

# --- 有界输出默认值 ---
DEFAULT_LIST_LIMIT = 100

# --- 超时 / 轮询 ---
DEFAULT_FOLLOW_TIMEOUT_S = 15.0
FOLLOW_POLL_INTERVAL_S = 0.5
TUI_DEFAULT_REFRESH_S = 2.0

# --- 时间换算 ---
NS_PER_SECOND = 1_000_000_000
DURATION_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600}


def _run_service_command(
    args: argparse.Namespace,
    kind: str,
    action: Callable[[Any], int],
) -> int:
    """执行需要 act-service 的命令，统一转换连接 / 鉴权 / 未找到错误。"""
    try:
        return action(_open_service_client(args))
    except _CliError as e:
        return _emit_error(
            args, kind, e.code, e.message, hint=e.hint, exit_code=e.exit_code
        )
    except Exception as exc:  # CLI 边界：协议异常统一转为结构化错误并以非零退出
        code, exit_code = _service_failure(exc)
        return _emit_error(args, kind, code, str(exc), exit_code=exit_code)


def _positive_limit(args: argparse.Namespace) -> int:
    """读取并校验 ``--limit``。"""
    limit = int(getattr(args, "limit", DEFAULT_LIST_LIMIT))
    if limit <= 0:
        raise _CliError("invalid_limit", "--limit must be >= 1", exit_code=EXIT_USAGE)
    return limit


def _parse_cursor(raw: str | None) -> tuple[int, int, int] | None:
    """解析 ``<seq>:<timestamp_ns>:<logical>`` 游标。"""
    if not raw:
        return None
    parts = str(raw).split(":")
    if len(parts) != 3:
        raise _CliError(
            "invalid_cursor",
            f"invalid cursor {raw!r}: expected <seq>:<timestamp_ns>:<logical>",
            exit_code=EXIT_USAGE,
        )
    try:
        cursor = (int(parts[0]), int(parts[1]), int(parts[2]))
    except ValueError as e:
        raise _CliError(
            "invalid_cursor",
            f"invalid cursor {raw!r}: expected integers",
            exit_code=EXIT_USAGE,
        ) from e
    if any(value < 0 for value in cursor):
        raise _CliError(
            "invalid_cursor",
            f"invalid cursor {raw!r}: values must be >= 0",
            exit_code=EXIT_USAGE,
        )
    return cursor


def _event_cursor(event: Mapping[str, Any]) -> tuple[int, int, int] | None:
    """从 journal / history 事件提取下一轮游标；字段缺失时返回 ``None``。"""
    seq = event.get("seq")
    if not isinstance(seq, int):
        seq = event.get("sequence")
    timestamp_ns = event.get("timestamp_ns")
    logical = event.get("logical")
    if isinstance(seq, int) and isinstance(timestamp_ns, int) and isinstance(logical, int):
        return (seq, timestamp_ns, logical)
    return None


def _print_event(event: Mapping[str, Any], *, as_json: bool) -> None:
    """输出单条 journal 事件（NDJSON 或人类可读摘要）。"""
    if as_json:
        print(json.dumps(_json_safe(event), ensure_ascii=False))
        return
    seq = event.get("seq", event.get("sequence", "?"))
    kind = event.get("kind", "")
    task_id = event.get("task_id") or ""
    print(f"{seq} {kind} {task_id}".rstrip())


def _print_row(row: Any) -> None:
    """输出 pending / deferred 的一行人类可读摘要。"""
    if not isinstance(row, Mapping):
        print(row)
        return
    parts = [str(row.get("task_id") or row.get("id") or "?")]
    for key in ("name", "state", "reason", "waited_ms", "workflow_id"):
        value = row.get(key)
        if value is not None:
            parts.append(f"{key}={value}")
    print(" ".join(parts))


def _workflow_summary(state: Mapping[str, Any], limit: int) -> dict[str, Any]:
    """把完整工作流状态压成有界摘要（任务行受 ``limit`` 约束）。"""
    raw_tasks = state.get("tasks")
    tasks: Mapping[str, Any] = raw_tasks if isinstance(raw_tasks, Mapping) else {}
    task_ids = sorted(str(task_id) for task_id in tasks)
    shown = task_ids[:limit]
    data: dict[str, Any] = {
        "workflow_id": state.get("workflow_id"),
        "state": state.get("state"),
        "failure_strategy": state.get("failure_strategy"),
        "error": state.get("error"),
        "succeeded_count": state.get("succeeded_count"),
        "total_count": state.get("total_count"),
        "task_count": len(task_ids),
        "tasks": [contracts.task_row(task_id, tasks[task_id]) for task_id in shown],
        "truncated": len(task_ids) > limit,
    }
    return data


def cmd_health(args: argparse.Namespace) -> int:
    """查询服务节点健康快照。"""
    kind = "actant.health"

    def action(client: Any) -> int:
        health = client.health()
        if _json_mode(args):
            _emit_json(kind, health)
            return EXIT_OK
        for key in (
            "node_id",
            "worker_state",
            "ready",
            "draining",
            "peer_count",
            "lifecycle_dropped",
        ):
            if key in health:
                print(f"{key}: {health[key]}")
        store = health.get("store")
        if store is not None:
            print(f"store: {json.dumps(_json_safe(store), ensure_ascii=False)}")
        if health.get("store_error"):
            print(f"store_error: {health['store_error']}", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_list(args: argparse.Namespace) -> int:
    """列出工作流与状态摘要（单请求，有界输出）。"""
    kind = "actant.list"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        workflow_ids, summaries = client.list_workflows_summaries(
            include_archived=bool(getattr(args, "archived", False))
        )
        selected = workflow_ids[:limit]
        rows: list[dict[str, Any]] = []
        for workflow_id in selected:
            summary = summaries.get(workflow_id)
            if isinstance(summary, Mapping):
                view = contracts.workflow_view(summary)
                row: dict[str, Any] = {
                    "workflow_id": workflow_id,
                    "state": view["state"],
                    "failure_strategy": view["failure_strategy"],
                    "succeeded_count": view["succeeded_count"],
                    "total_count": view["total_count"],
                    "started_at_ms": view["started_at_ms"],
                    "error": view["error"] or None,
                }
            else:
                row = {
                    "workflow_id": workflow_id,
                    "error": "state summary unavailable",
                }
            rows.append(row)
        truncated = len(workflow_ids) > limit
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflows": rows,
                    "count": len(rows),
                    "total": len(workflow_ids),
                    "truncated": truncated,
                },
            )
        else:
            for row in rows:
                succeeded = row.get("succeeded_count")
                total = row.get("total_count")
                progress = (
                    f"{succeeded}/{total}"
                    if isinstance(succeeded, int) and isinstance(total, int)
                    else "?"
                )
                line = (
                    f"{row['workflow_id']} state={row.get('state') or '?'} "
                    f"progress={progress}"
                )
                if row.get("error"):
                    line += f" error={row['error']}"
                print(line)
        if truncated:
            print(f"warning: truncated to {limit} workflows", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _result_text(value: Any) -> str:
    """CLI 文本模式的结果预览；大字节串只输出长度与头部 hex。"""
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        head = raw[:64].hex()
        return f"<{len(raw)} bytes> {head}{'…' if len(raw) > 64 else ''}"
    text = repr(value)
    if len(text) > 4000:
        text = text[:4000] + " …（已截断）"
    return text


def cmd_result(args: argparse.Namespace) -> int:
    """读取工作流持久化返回值。"""
    kind = "actant.result"

    def action(client: Any) -> int:
        value = client.result(args.workflow_id)
        if _json_mode(args):
            _emit_json(kind, {"workflow_id": args.workflow_id, "result": value})
        else:
            print(_result_text(value))
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_definitions(args: argparse.Namespace) -> int:
    """列出宿主已登记的 flow 定义。"""
    kind = "actant.definitions"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        refs = client.definitions()
        selected = refs[:limit]
        rows = [_definition_payload(ref) for ref in selected]
        truncated = len(refs) > limit
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {"definitions": rows, "count": len(rows), "truncated": truncated},
            )
        else:
            for row in rows:
                print(f"{row['name']}@{row['version']} {str(row.get('hash') or '')[:12]}")
        if truncated:
            print(f"warning: truncated to {limit} definitions", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_wait_points(args: argparse.Namespace) -> int:
    """从工作流 journal 提取等待点与活跃状态。"""
    kind = "actant.wait-points"

    def action(client: Any) -> int:
        events = client.journal(args.workflow_id)
        points = contracts.discover_wait_points(events)
        if getattr(args, "active_only", False):
            points = [item for item in points if item["active"]]
        rows = [
            {"key": item["key"], "active": item["active"] == "1"} for item in points
        ]
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflow_id": args.workflow_id,
                    "wait_points": rows,
                    "count": len(rows),
                },
            )
        else:
            for row in rows:
                print(f"{row['key']} {'active' if row['active'] else 'resolved'}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_inspect_node(args: argparse.Namespace) -> int:
    """查询本节点与在线 peer 的视图。"""
    kind = "actant.inspect.node"

    def action(client: Any) -> int:
        nodes = client.nodes()
        if _json_mode(args):
            _emit_json(kind, nodes)
            return EXIT_OK
        self_node = nodes.get("self") or {}
        for key in (
            "node_id",
            "peer_id",
            "name",
            "role",
            "worker_state",
            "ready",
            "draining",
            "peer_count",
            "max_concurrent_tasks",
        ):
            if key in self_node:
                print(f"{key}: {self_node[key]}")
        local_tasks = self_node.get("tasks") or []
        print(f"tasks: {len(local_tasks)}")
        peers = nodes.get("peers") or []
        print(f"peers: {len(peers)}")
        for peer in peers:
            if isinstance(peer, Mapping):
                ident = peer.get("peer_id") or peer.get("node_id") or "?"
                print(
                    f"  {ident} role={peer.get('role', '-')} "
                    f"state={peer.get('worker_state', '-')}"
                )
            else:
                print(f"  {peer}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_inspect_workflow(args: argparse.Namespace) -> int:
    """查询工作流状态与有界任务列表（不输出结果字节）。"""
    kind = "actant.inspect.workflow"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        state = client.state(args.workflow_id)
        if state is None:
            raise _CliError(
                "workflow_not_found",
                f"workflow {args.workflow_id!r} not found",
                exit_code=EXIT_NOT_FOUND,
            )
        data = _workflow_summary(state, limit)
        if _json_mode(args):
            _emit_json(kind, data)
            return EXIT_OK
        for key in (
            "workflow_id",
            "state",
            "failure_strategy",
            "succeeded_count",
            "total_count",
            "task_count",
        ):
            if key in data:
                print(f"{key}: {data[key]}")
        if data.get("error"):
            print(f"error: {data['error']}")
        for row in data["tasks"]:
            line = (
                f"  {row['task_id']} state={row['state']} "
                f"attempt={row['attempt']} retries={row['retry_count']}"
            )
            if row.get("error"):
                line += f" error={row['error']}"
            if row.get("has_result"):
                line += f" result_bytes={row['result_bytes']}"
            print(line)
        if data["truncated"]:
            print(f"warning: truncated to {limit} tasks", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_inspect_task(args: argparse.Namespace) -> int:
    """按 task_id 查询任务；未提供 ``--workflow`` 时扫描最近工作流。"""
    kind = "actant.inspect.task"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        task_id = args.task_id
        workflow_id = getattr(args, "workflow", None)
        data = client.task(task_id, workflow_id=workflow_id, limit=limit)
        if data is None:
            raise _CliError(
                "task_not_found",
                f"task {task_id!r} not found",
                exit_code=EXIT_NOT_FOUND,
            )
        if _json_mode(args):
            _emit_json(kind, data)
            return EXIT_OK
        for key in (
            "task_id",
            "workflow_id",
            "state",
            "attempt",
            "retry_count",
            "has_result",
            "result_bytes",
        ):
            if key in data:
                print(f"{key}: {data[key]}")
        if data.get("error"):
            print(f"error: {data['error']}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_journal(args: argparse.Namespace) -> int:
    """读取 journal / history；``--follow`` 按超时轮询增量。"""
    kind = "actant.journal"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        cursor = _parse_cursor(getattr(args, "after", None))
        workflow_id = args.workflow_id
        raw = bool(getattr(args, "raw", False))
        as_json = bool(getattr(args, "ndjson", False))

        if getattr(args, "follow", False):
            if _json_mode(args):
                raise _CliError(
                    "invalid_output",
                    "--follow supports text or --ndjson, not --json",
                    exit_code=EXIT_USAGE,
                )
            timeout = float(getattr(args, "follow_timeout", DEFAULT_FOLLOW_TIMEOUT_S))
            if timeout <= 0:
                raise _CliError(
                    "invalid_timeout",
                    "--follow-timeout must be > 0",
                    exit_code=EXIT_USAGE,
                )
            deadline = time.monotonic() + timeout
            emitted = 0
            while emitted < limit and time.monotonic() < deadline:
                events = client.journal(workflow_id, raw=raw, after=cursor)
                for event in events:
                    if emitted >= limit:
                        break
                    _print_event(event, as_json=as_json)
                    emitted += 1
                    cursor = _event_cursor(event) or cursor
                time.sleep(FOLLOW_POLL_INTERVAL_S)
            return EXIT_OK

        events = client.journal(workflow_id, raw=raw, after=cursor)
        truncated = len(events) > limit
        events = events[:limit]
        if as_json:
            for event in events:
                _print_event(event, as_json=True)
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflow_id": workflow_id,
                    "events": events,
                    "count": len(events),
                    "truncated": truncated,
                },
            )
        else:
            for event in events:
                _print_event(event, as_json=False)
        if truncated:
            print(f"warning: truncated to {limit} events", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_pending(args: argparse.Namespace) -> int:
    """列出尚未开始的节点与阻塞原因。"""
    kind = "actant.pending"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        rows = client.pending(args.workflow_id)
        truncated = len(rows) > limit
        rows = rows[:limit]
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflow_id": args.workflow_id,
                    "pending": rows,
                    "count": len(rows),
                    "truncated": truncated,
                },
            )
        else:
            for row in rows:
                _print_row(row)
        if truncated:
            print(f"warning: truncated to {limit} rows", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_deferred(args: argparse.Namespace) -> int:
    """列出本节点处于放置 / 配额延后的任务。"""
    kind = "actant.deferred"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        rows = client.deferred()
        truncated = len(rows) > limit
        rows = rows[:limit]
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {"deferred": rows, "count": len(rows), "truncated": truncated},
            )
        else:
            for row in rows:
                _print_row(row)
        if truncated:
            print(f"warning: truncated to {limit} rows", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_why(args: argparse.Namespace) -> int:
    """查询单任务的延后原因。"""
    kind = "actant.why"

    def action(client: Any) -> int:
        reason = client.why(args.task_id)
        if _json_mode(args):
            _emit_json(kind, {"task_id": args.task_id, "reason": reason})
        elif reason:
            print(reason)
        else:
            print("no defer reason recorded")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_cancel(args: argparse.Namespace) -> int:
    """取消工作流；破坏性写操作要求显式 ``--yes``。"""
    kind = "actant.cancel"
    workflow_id = args.workflow_id
    if not getattr(args, "yes", False):
        return _emit_error(
            args,
            kind,
            "confirmation_required",
            f"cancelling workflow {workflow_id!r} requires --yes",
            hint="re-run with --yes to confirm",
            exit_code=EXIT_CONFIRM_REQUIRED,
        )

    def action(client: Any) -> int:
        client.cancel(workflow_id)
        data = {"workflow_id": workflow_id, "requested": True}
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(f"cancel requested: {workflow_id}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _signal_payload(args: argparse.Namespace) -> bytes:
    """信号 payload：文件原始字节优先，其次明文/``base64:`` 文本。"""
    payload_file = getattr(args, "payload_file", None)
    if payload_file:
        try:
            return Path(str(payload_file)).read_bytes()
        except OSError as e:
            raise _CliError(
                "payload_unreadable",
                f"failed to read payload file {payload_file!r}: {e}",
                exit_code=EXIT_ERROR,
            ) from e
    raw = getattr(args, "payload", None)
    if raw is None:
        return b""
    text = str(raw)
    try:
        return contracts.decode_signal_payload(text)
    except ValueError as e:
        raise _CliError(
            "invalid_payload",
            f"invalid base64 payload: {e}",
            exit_code=EXIT_USAGE,
        ) from e


def cmd_signal(args: argparse.Namespace) -> int:
    """向工作流等待点递交信号。"""
    kind = "actant.signal"

    def action(client: Any) -> int:
        payload = _signal_payload(args)
        echo = client.signal(args.workflow_id, args.key, payload)
        delivered = echo is not None
        data = {
            "workflow_id": args.workflow_id,
            "key": args.key,
            "payload_bytes": len(payload),
            "delivered": delivered,
            "echo_bytes": len(echo) if delivered else 0,
        }
        if _json_mode(args):
            _emit_json(kind, data)
        elif delivered:
            print(f"delivered: {args.key} (echo {len(echo)} bytes)")
        else:
            print(f"buffered: {args.key} (workflow has no active wait point)")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_drain(args: argparse.Namespace) -> int:
    """排空或恢复本节点；写操作要求显式 ``--yes``。"""
    kind = "actant.drain"
    draining = not bool(getattr(args, "resume", False))
    action_name = "drain" if draining else "resume"
    if not getattr(args, "yes", False):
        return _emit_error(
            args,
            kind,
            "confirmation_required",
            f"{action_name} requires --yes",
            hint=f"re-run with --yes to confirm {action_name}",
            exit_code=EXIT_CONFIRM_REQUIRED,
        )

    def action(client: Any) -> int:
        node = client.set_draining(draining)
        state = node.get("draining")
        if not isinstance(state, bool):
            state = draining
        data = {"node_id": node.get("node_id"), "draining": state}
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(f"node {data['node_id'] or '?'}: draining={state}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _definition_payload(ref: Any) -> dict[str, Any]:
    """定义引用的稳定 JSON 形状。"""
    return {
        "name": getattr(ref, "name", None),
        "version": getattr(ref, "version", None),
        "hash": getattr(ref, "hash", None),
    }


def _resolve_definition(refs: Any, spec: str) -> Any:
    """按 ``<name>`` 或 ``<name>@<version>`` 解析宿主已登记定义。

    同名多版本且未指定版本时拒绝，避免脚本静默提交到非预期定义。
    """
    try:
        name, version = contracts.parse_definition_spec(spec)
    except ValueError as e:
        raise _CliError(
            "invalid_definition",
            str(e),
            hint="use <name> or <name>@<version>",
            exit_code=EXIT_USAGE,
        ) from e
    candidates = [
        ref
        for ref in refs
        if getattr(ref, "name", None) == name
        and (version is None or getattr(ref, "version", None) == version)
    ]
    if not candidates:
        raise _CliError(
            "definition_not_found",
            f"definition {spec!r} is not registered by the host",
            hint="run `actant-service submit <name>@<version>` after the host registers it",
            exit_code=EXIT_NOT_FOUND,
        )
    if len(candidates) > 1:
        versions = sorted(str(getattr(ref, "version", "?")) for ref in candidates)
        raise _CliError(
            "definition_ambiguous",
            f"definition {name!r} has multiple versions: {', '.join(versions)}",
            hint="specify <name>@<version>",
            exit_code=EXIT_USAGE,
        )
    return candidates[0]


def _submit_arguments(args: argparse.Namespace) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """解析 ``--args`` / ``--args-file``：数组=位置参、对象=关键字参、标量=单参。"""
    arguments_file = getattr(args, "arguments_file", None)
    raw_arguments = getattr(args, "arguments", None)
    if arguments_file:
        if str(arguments_file) == "-":
            text = sys.stdin.read()
        else:
            try:
                text = Path(str(arguments_file)).read_text(encoding="utf-8")
            except OSError as e:
                raise _CliError(
                    "arguments_unreadable",
                    f"failed to read arguments file {arguments_file!r}: {e}",
                    exit_code=EXIT_ERROR,
                ) from e
    elif raw_arguments is not None:
        text = str(raw_arguments)
    else:
        return (), {}
    if not text.strip():
        return (), {}
    try:
        return contracts.parse_submit_args(text)
    except ValueError as e:
        raise _CliError(
            "invalid_arguments",
            f"arguments are not valid JSON: {e}",
            exit_code=EXIT_USAGE,
        ) from e


def cmd_submit(args: argparse.Namespace) -> int:
    """按宿主已登记定义提交工作流。"""
    kind = "actant.submit"

    def action(client: Any) -> int:
        ref = _resolve_definition(client.definitions(), args.definition)
        positional, keywords = _submit_arguments(args)
        timeout_ms = getattr(args, "timeout_ms", None)
        if timeout_ms is not None and timeout_ms <= 0:
            raise _CliError(
                "invalid_timeout",
                "--timeout-ms must be >= 1",
                exit_code=EXIT_USAGE,
            )
        failure_strategy = getattr(args, "failure_strategy", None)
        if timeout_ms is not None and "timeout_ms" in keywords:
            raise _CliError(
                "invalid_arguments",
                "keyword argument 'timeout_ms' conflicts with --timeout-ms",
                exit_code=EXIT_USAGE,
            )
        if failure_strategy is not None and "failure_strategy" in keywords:
            raise _CliError(
                "invalid_arguments",
                "keyword argument 'failure_strategy' conflicts with --failure-strategy",
                exit_code=EXIT_USAGE,
            )
        submit_kwargs = dict(keywords)
        if timeout_ms is not None:
            submit_kwargs["timeout_ms"] = timeout_ms
        if failure_strategy is not None:
            submit_kwargs["failure_strategy"] = failure_strategy
        workflow_id = client.submit(ref, *positional, **submit_kwargs)
        data = {
            "workflow_id": workflow_id,
            "definition": _definition_payload(ref),
            "positional_args": len(positional),
            "keyword_args": sorted(keywords),
        }
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(
                f"submitted: {workflow_id} "
                f"({data['definition']['name']}@{data['definition']['version']})"
            )
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_resubmit(args: argparse.Namespace) -> int:
    """按原 invocation 克隆并重跑工作流。"""
    kind = "actant.resubmit"

    def action(client: Any) -> int:
        workflow_id = args.workflow_id
        try:
            new_workflow_id, ref = client.resubmit_with_definition(workflow_id)
        except NotFoundError as e:
            raise _CliError(
                "invocation_not_found",
                str(e),
                exit_code=EXIT_NOT_FOUND,
            ) from e
        except DefinitionNotFoundError as e:
            raise _CliError(
                "definition_not_found",
                str(e),
                exit_code=EXIT_NOT_FOUND,
            ) from e
        except SerializationError as e:
            raise _CliError(
                "invocation_decode_failed",
                str(e),
                exit_code=EXIT_ERROR,
            ) from e
        data = {
            "workflow_id": new_workflow_id,
            "resubmitted_from": workflow_id,
            "definition": _definition_payload(ref),
        }
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(f"resubmitted: {workflow_id} -> {new_workflow_id}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _parse_duration_ns(raw: str) -> int:
    """解析 ``30s`` / ``15m`` / ``2h`` 为纳秒。"""
    text = str(raw).strip().lower()
    units = DURATION_UNIT_SECONDS
    if not text or text[-1] not in units:
        raise _CliError(
            "invalid_duration",
            f"invalid duration {raw!r}: expected <number><s|m|h>",
            exit_code=EXIT_USAGE,
        )
    try:
        value = float(text[:-1])
    except ValueError as e:
        raise _CliError(
            "invalid_duration",
            f"invalid duration {raw!r}: expected a number",
            exit_code=EXIT_USAGE,
        ) from e
    if value <= 0:
        raise _CliError("invalid_duration", "--since must be > 0", exit_code=EXIT_USAGE)
    return int(value * units[text[-1]] * NS_PER_SECOND)


def _filter_bundle_since(bundle: dict[str, Any], since: str) -> None:
    """按 ``--since`` 裁剪每个工作流的 journal 尾部。"""
    cutoff_ns = time.time_ns() - _parse_duration_ns(since)
    workflows = bundle.get("workflows")
    if not isinstance(workflows, list):
        return
    for workflow in workflows:
        if not isinstance(workflow, dict):
            continue
        tail = workflow.get("journal_tail")
        if not isinstance(tail, list):
            continue
        kept = []
        for event in tail:
            if not isinstance(event, Mapping):
                kept.append(event)
                continue
            timestamp_ns = event.get("timestamp_ns")
            if timestamp_ns is None or (
                isinstance(timestamp_ns, int) and timestamp_ns >= cutoff_ns
            ):
                kept.append(event)
        workflow["journal_tail"] = kept


def cmd_bundle(args: argparse.Namespace) -> int:
    """生成有界诊断包（JSON），写入文件或 stdout。"""
    kind = "actant.bundle"

    def action(client: Any) -> int:
        workflows = int(getattr(args, "limit", None) or BUNDLE_DEFAULT_WORKFLOWS)
        events = int(getattr(args, "events", None) or BUNDLE_DEFAULT_EVENTS)
        if workflows <= 0 or workflows > BUNDLE_MAX_WORKFLOWS:
            raise _CliError(
                "invalid_limit",
                f"--limit must be between 1 and {BUNDLE_MAX_WORKFLOWS}",
                exit_code=EXIT_USAGE,
            )
        if events < 0 or events > BUNDLE_MAX_EVENTS:
            raise _CliError(
                "invalid_events",
                f"--events must be between 0 and {BUNDLE_MAX_EVENTS}",
                exit_code=EXIT_USAGE,
            )
        output = str(args.output)
        if output == "-" and _json_mode(args):
            raise _CliError(
                "invalid_output",
                "--output - writes the bundle itself; do not combine with --json",
                exit_code=EXIT_USAGE,
            )
        since = getattr(args, "since", None)
        if since:
            _parse_duration_ns(str(since))
        bundle = client.bundle(workflows=workflows, events=events)
        if since:
            _filter_bundle_since(bundle, str(since))
        text = json.dumps(_json_safe(bundle), ensure_ascii=False, indent=2) + "\n"
        encoded = text.encode("utf-8")
        if output == "-":
            sys.stdout.write(text)
            return EXIT_OK
        try:
            with open(output, "wb") as f:
                f.write(encoded)
        except OSError as e:
            raise _CliError(
                "bundle_write_failed", f"failed to write {output!r}: {e}"
            ) from e
        summary = {
            "path": output,
            "bytes": len(encoded),
            "sha256": hashlib.sha256(encoded).hexdigest(),
            "workflows": len(bundle.get("workflows") or []),
            "events_per_workflow": events,
        }
        if _json_mode(args):
            _emit_json(kind, summary)
        else:
            print(output)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_tui(args: argparse.Namespace) -> int:
    """打开 act-tui 终端控制台（含确认式写操作，不参与 JSON 契约）。"""
    try:
        from act_ext_tui.__main__ import main as tui_main  # type: ignore[import-not-found]
    except ImportError:
        return _emit_error(
            args,
            "actant.tui",
            "tui_unavailable",
            "act-tui is not installed",
            hint="install it with `pip install -e extensions/act-tui`",
            exit_code=EXIT_ERROR,
        )
    try:
        url = _resolve_service_url(args)
        auth_key = _resolve_auth_key(args)
    except _CliError as e:
        return _emit_error(
            args, "actant.tui", e.code, e.message, hint=e.hint, exit_code=e.exit_code
        )
    if auth_key:
        # TUI 本身支持 --auth-key，但密钥不进 argv：经环境变量传递。
        os.environ[ENV_SERVICE_AUTH_KEY] = auth_key
    argv = ["--url", url]
    refresh_s = float(getattr(args, "refresh_s", TUI_DEFAULT_REFRESH_S))
    if refresh_s != TUI_DEFAULT_REFRESH_S:
        argv.extend(["--refresh-s", str(refresh_s)])
    if getattr(args, "archived", False):
        argv.append("--archived")
    return int(tui_main(argv))


def _add_limit_arg(
    p: Any, default: int = DEFAULT_LIST_LIMIT, help_text: str | None = None
) -> None:
    """有界输出：所有列表类读取命令共用。"""
    p.add_argument(
        "--limit",
        type=int,
        default=default,
        help=help_text or f"最多返回的行数 / 事件数（默认 {default}）",
    )


def _build_parser() -> argparse.ArgumentParser:
    """构造服务层 CLI 解析器（测试与文档生成共用）。"""
    parser = argparse.ArgumentParser(
        prog="actant-service",
        description="Actant 服务层 CLI — 通过协议 v1 访问已启动的服务节点",
    )
    sub = parser.add_subparsers(dest="command", metavar="<command>")

    p_health = sub.add_parser(
        "health",
        help="查询服务节点健康快照（ready / worker / store / lifecycle）",
    )
    _add_service_args(p_health)
    _add_output_args(p_health)
    p_health.set_defaults(func=cmd_health)

    p_inspect = sub.add_parser(
        "inspect",
        help="检查节点 / 工作流 / 任务 / 定义 / 返回值",
    )
    inspect_sub = p_inspect.add_subparsers(dest="inspect_command", metavar="<noun>")
    p_inspect_node = inspect_sub.add_parser("node", help="本节点与在线 peer 的视图")
    _add_service_args(p_inspect_node)
    _add_output_args(p_inspect_node)
    p_inspect_node.set_defaults(func=cmd_inspect_node)

    p_inspect_workflows = inspect_sub.add_parser(
        "workflows", help="列出工作流与状态摘要（单请求、有界输出）"
    )
    p_inspect_workflows.add_argument(
        "--archived",
        action="store_true",
        help="包含已归档 / 已淘汰工作流",
    )
    _add_limit_arg(
        p_inspect_workflows,
        help_text=f"最多返回的工作流数（默认 {DEFAULT_LIST_LIMIT}）",
    )
    _add_service_args(p_inspect_workflows)
    _add_output_args(p_inspect_workflows, ndjson=True)
    p_inspect_workflows.set_defaults(func=cmd_list)

    p_inspect_result = inspect_sub.add_parser(
        "result", help="读取工作流持久化返回值（--json 中 bytes 以 $bytes 表示）"
    )
    p_inspect_result.add_argument("workflow_id", help="工作流 ID")
    _add_service_args(p_inspect_result)
    _add_output_args(p_inspect_result)
    p_inspect_result.set_defaults(func=cmd_result)

    p_inspect_definitions = inspect_sub.add_parser(
        "definitions", help="列出宿主已登记的 flow 定义（name / version / hash）"
    )
    _add_limit_arg(
        p_inspect_definitions,
        help_text=f"最多返回的定义数（默认 {DEFAULT_LIST_LIMIT}）",
    )
    _add_service_args(p_inspect_definitions)
    _add_output_args(p_inspect_definitions, ndjson=True)
    p_inspect_definitions.set_defaults(func=cmd_definitions)

    p_inspect_wait_points = inspect_sub.add_parser(
        "wait-points", help="从工作流 journal 提取等待点与活跃状态"
    )
    p_inspect_wait_points.add_argument("workflow_id", help="工作流 ID")
    p_inspect_wait_points.add_argument(
        "--active-only",
        action="store_true",
        help="只输出仍在等待信号的 key",
    )
    _add_service_args(p_inspect_wait_points)
    _add_output_args(p_inspect_wait_points, ndjson=True)
    p_inspect_wait_points.set_defaults(func=cmd_wait_points)

    p_inspect_workflow = inspect_sub.add_parser(
        "workflow", help="工作流状态与有界任务列表（不输出结果字节）"
    )
    p_inspect_workflow.add_argument("workflow_id", help="工作流 ID")
    _add_limit_arg(p_inspect_workflow)
    _add_service_args(p_inspect_workflow)
    _add_output_args(p_inspect_workflow)
    p_inspect_workflow.set_defaults(func=cmd_inspect_workflow)

    p_inspect_task = inspect_sub.add_parser(
        "task", help="按 task_id 查询任务；可用 --workflow 限定扫描范围"
    )
    p_inspect_task.add_argument("task_id", help="任务 ID")
    p_inspect_task.add_argument(
        "--workflow",
        default=None,
        help="工作流 ID（省略时扫描最近 --limit 个工作流）",
    )
    _add_limit_arg(
        p_inspect_task,
        help_text=(
            "省略 --workflow 时最多扫描的工作流数"
            f"（默认 {DEFAULT_LIST_LIMIT}）"
        ),
    )
    _add_service_args(p_inspect_task)
    _add_output_args(p_inspect_task)
    p_inspect_task.set_defaults(func=cmd_inspect_task)

    p_journal = sub.add_parser(
        "journal",
        help="读取工作流 journal / history；支持增量与有界 follow",
    )
    p_journal.add_argument("workflow_id", help="工作流 ID")
    p_journal.add_argument(
        "--raw",
        action="store_true",
        help="读取底层事件历史（get_workflow_history）而不是稳定 journal",
    )
    p_journal.add_argument(
        "--after",
        default=None,
        help="增量游标 <seq>:<timestamp_ns>:<logical>",
    )
    p_journal.add_argument(
        "--follow",
        action="store_true",
        help="轮询增量直到 --follow-timeout 或达到 --limit",
    )
    p_journal.add_argument(
        "--follow-timeout",
        type=float,
        default=DEFAULT_FOLLOW_TIMEOUT_S,
        help=f"--follow 的最长秒数（默认 {DEFAULT_FOLLOW_TIMEOUT_S:g}）",
    )
    _add_limit_arg(p_journal)
    _add_service_args(p_journal)
    _add_output_args(p_journal, ndjson=True)
    p_journal.set_defaults(func=cmd_journal)

    p_pending = sub.add_parser(
        "pending",
        help="列出工作流中尚未开始的节点与阻塞原因",
    )
    p_pending.add_argument("workflow_id", help="工作流 ID")
    _add_limit_arg(p_pending)
    _add_service_args(p_pending)
    _add_output_args(p_pending, ndjson=True)
    p_pending.set_defaults(func=cmd_pending)

    p_deferred = sub.add_parser(
        "deferred",
        help="列出本节点处于放置 / 配额延后的任务",
    )
    _add_limit_arg(p_deferred)
    _add_service_args(p_deferred)
    _add_output_args(p_deferred, ndjson=True)
    p_deferred.set_defaults(func=cmd_deferred)

    p_why = sub.add_parser(
        "why",
        help="查询单任务的放置 / 配额延后原因",
    )
    p_why.add_argument("task_id", help="任务 ID")
    _add_service_args(p_why)
    _add_output_args(p_why)
    p_why.set_defaults(func=cmd_why)

    p_cancel = sub.add_parser(
        "cancel",
        help="取消工作流（破坏性写操作，需 --yes）",
    )
    p_cancel.add_argument("workflow_id", help="工作流 ID")
    p_cancel.add_argument("--yes", action="store_true", help="确认取消")
    _add_service_args(p_cancel)
    _add_output_args(p_cancel)
    p_cancel.set_defaults(func=cmd_cancel)

    p_signal = sub.add_parser(
        "signal",
        help="向工作流等待点递交信号",
    )
    p_signal.add_argument("workflow_id", help="工作流 ID")
    p_signal.add_argument("key", help="等待点 key")
    signal_payload = p_signal.add_mutually_exclusive_group()
    signal_payload.add_argument(
        "--payload",
        default=None,
        help="信号 payload：明文或 base64:… 前缀（默认空）",
    )
    signal_payload.add_argument(
        "--payload-file",
        default=None,
        help="从文件读取二进制 payload",
    )
    _add_service_args(p_signal)
    _add_output_args(p_signal)
    p_signal.set_defaults(func=cmd_signal)

    p_drain = sub.add_parser(
        "drain",
        help="排空或恢复本节点（写操作，需 --yes）",
    )
    p_drain.add_argument(
        "--resume",
        action="store_true",
        help="恢复本节点（默认排空）",
    )
    p_drain.add_argument("--yes", action="store_true", help="确认执行")
    _add_service_args(p_drain)
    _add_output_args(p_drain)
    p_drain.set_defaults(func=cmd_drain)

    p_submit = sub.add_parser(
        "submit",
        help="按宿主已登记定义提交工作流",
    )
    p_submit.add_argument(
        "definition",
        help="定义引用 <name> 或 <name>@<version>",
    )
    submit_args = p_submit.add_mutually_exclusive_group()
    submit_args.add_argument(
        "--args",
        dest="arguments",
        default=None,
        help='JSON 参数：数组=位置参、对象=关键字参、标量=单参（如 \'[1,"x"]\'）',
    )
    submit_args.add_argument(
        "--args-file",
        dest="arguments_file",
        default=None,
        help="从 JSON 文件读取参数（- 读 stdin）",
    )
    p_submit.add_argument(
        "--timeout-ms",
        type=int,
        default=None,
        help="本次工作流超时毫秒（省略用定义 / 引擎默认）",
    )
    p_submit.add_argument(
        "--failure-strategy",
        default=None,
        help="失败策略（省略用定义 / 引擎默认）",
    )
    _add_service_args(p_submit)
    _add_output_args(p_submit)
    p_submit.set_defaults(func=cmd_submit)

    p_resubmit = sub.add_parser(
        "resubmit",
        help="按原 invocation 克隆并重跑工作流",
    )
    p_resubmit.add_argument("workflow_id", help="工作流 ID")
    _add_service_args(p_resubmit)
    _add_output_args(p_resubmit)
    p_resubmit.set_defaults(func=cmd_resubmit)

    p_bundle = sub.add_parser(
        "bundle",
        help="生成有界诊断包（health / metrics / store / workflows / journal）",
    )
    p_bundle.add_argument(
        "--output",
        required=True,
        help="输出文件路径，或 - 写 stdout（- 与 --json 互斥）",
    )
    p_bundle.add_argument(
        "--limit",
        type=int,
        default=BUNDLE_DEFAULT_WORKFLOWS,
        help=f"包含的工作流数（默认 {BUNDLE_DEFAULT_WORKFLOWS}）",
    )
    p_bundle.add_argument(
        "--events",
        type=int,
        default=BUNDLE_DEFAULT_EVENTS,
        help=f"每个工作流保留的 journal 事件数（默认 {BUNDLE_DEFAULT_EVENTS}）",
    )
    p_bundle.add_argument(
        "--since",
        default=None,
        help="只保留最近窗口的 journal 事件，如 15m / 2h",
    )
    _add_service_args(p_bundle)
    _add_output_args(p_bundle)
    p_bundle.set_defaults(func=cmd_bundle)

    p_tui = sub.add_parser(
        "tui",
        help="打开终端控制台（需要 act-tui 扩展；写操作需确认）",
    )
    p_tui.add_argument(
        "--service-url",
        default=None,
        help="服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）",
    )
    p_tui.add_argument(
        "--auth-key-file",
        default=None,
        help="HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE）",
    )
    p_tui.add_argument(
        "--refresh-s",
        type=float,
        default=TUI_DEFAULT_REFRESH_S,
        help=f"列表刷新间隔秒（默认 {TUI_DEFAULT_REFRESH_S:g}）",
    )
    p_tui.add_argument(
        "--archived",
        action="store_true",
        help="启动即包含已归档 / 已淘汰工作流",
    )
    p_tui.set_defaults(func=cmd_tui)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    func = getattr(args, "func", None)
    if func is None:
        command = getattr(args, "command", None)
        if command:
            print(
                f"error: `actant-service {command}` requires a subcommand",
                file=sys.stderr,
            )
        else:
            parser.print_help(sys.stderr)
        return EXIT_USAGE
    return int(func(args))


if __name__ == "__main__":
    sys.exit(main())
