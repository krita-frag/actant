"""服务协议 v1 的 TUI 侧客户端封装。

职责：

- 舰队拉取：列表端点只返回 id，逐 id 并发拉状态与 journal 元数据（flow 名、
  提交时刻），单行失败降级为 ``fetch_error`` 而不拖垮整表；
- 元数据缓存：flow 名与提交时刻在同一会话内不变，按 ``workflow_id`` 缓存；
- journal 泵：单工作流 SSE 订阅线程，断线按 ``after_seq`` 续传重连，终态后
  自然退出。

协议现状的对应妥协（见包 README「Limitations」）：协议未暴露状态摘要端点，
列表轮询拉全量快照；journal 无分页，元数据取整份 journal（每 id 仅一次）。
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import Any, cast

from act_ext_service.definitions import DefinitionRef
from act_ext_service.protocol import ServiceClient

from act_ext_tui.model import TERMINAL_TYPES, JournalLine, WorkflowRow, state_type
from actant.exceptions import ActantError, NotFoundError

__all__ = ["FleetClient", "JournalPump"]


class FleetClient:
    """ServiceClient 的薄封装：批量舰队拉取 + 会话内元数据缓存。

    并发用**分块 daemon 线程**而非线程池：``ThreadPoolExecutor`` 的线程是
    非 daemon，进程退出时要等 in-flight HTTP 超时才结束，TUI 按 ``q`` 后
    会卡最长一个超时周期。
    """

    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 10.0,
        io_workers: int = 8,
        auth_key: str | None = None,
    ) -> None:
        if io_workers < 1:
            raise ValueError("io_workers must be >= 1")
        self._client = ServiceClient(
            base_url, timeout_s=timeout_s, auth_key=auth_key
        )
        self._io_workers = io_workers
        self._meta_lock = threading.Lock()
        self._meta: dict[str, tuple[str, int | None, int | None]] = {}

    # ------------------------------------------------------------------
    # 列表与单工作流读取
    # ------------------------------------------------------------------

    def fetch_fleet(self, *, include_archived: bool = False) -> list[WorkflowRow]:
        """拉取全部工作流的列表行；单行失败降级，不影响其余行。

        状态走 ``expand=summary`` 单请求（每刷新周期 1 次而非逐 id 询问）；
        flow 名与起止时刻仍取自 journal 元数据缓存（每 id 仅一次）。
        """
        workflow_ids, summaries = cast(
            "tuple[list[str], dict[str, dict[str, Any]]]",
            self._client.list_workflows_summaries(include_archived=include_archived),
        )
        rows: list[WorkflowRow] = []
        for workflow_id in workflow_ids:
            name, submitted_ns, last_ns = self._fetch_meta(workflow_id)
            summary = summaries.get(workflow_id)
            if summary is None:
                rows.append(
                    WorkflowRow(
                        id=workflow_id, flow_name=name, submitted_ns=submitted_ns,
                        fetch_error="state unavailable",
                    )
                )
                continue
            rows.append(
                self._row_from_snapshot(workflow_id, summary, name, submitted_ns, last_ns)
            )
        return rows

    def _typed_state(self, workflow_id: str) -> dict[str, Any] | None:
        return cast("dict[str, Any] | None", self._client.state(workflow_id))

    def _typed_journal(self, workflow_id: str) -> list[dict[str, Any]]:
        return cast("list[dict[str, Any]]", self._client.journal(workflow_id))

    def _row_from_snapshot(
        self,
        workflow_id: str,
        state: dict[str, Any],
        name: str,
        submitted_ns: int | None,
        last_ns: int | None,
    ) -> WorkflowRow:
        raw_state = str(state.get("state") or "")
        terminal = state_type(raw_state) in TERMINAL_TYPES
        tasks = state.get("tasks")
        succeeded = state.get("succeeded_count")
        total = state.get("total_count")
        if not isinstance(succeeded, int) and isinstance(tasks, dict):
            succeeded = sum(
                1
                for item in tasks.values()
                if isinstance(item, dict)
                and state_type(item.get("state")) == "completed"
            )
        if not isinstance(total, int) and isinstance(tasks, dict):
            total = len(tasks)
        error = state.get("error")
        return WorkflowRow(
            id=workflow_id,
            state=state_type(raw_state),
            flow_name=name,
            succeeded=succeeded if isinstance(succeeded, int) else None,
            total=total if isinstance(total, int) else None,
            submitted_ns=submitted_ns,
            last_ns=last_ns if terminal else None,
            error=str(error) if error else "",
            terminal=terminal,
        )

    def _fetch_meta(self, workflow_id: str) -> tuple[str, int | None, int | None]:
        """flow 名、首末事件时刻；缓存命中零请求。journal 拉取失败回退占位值。

        首末事件时间供列表行 duration 计算——协议没有更轻的元数据端点，
        整份 journal 每 id 只拉一次（会话内缓存）。
        """
        with self._meta_lock:
            cached = self._meta.get(workflow_id)
        if cached is not None:
            return cached
        name = "—"
        submitted_ns: int | None = None
        last_ns: int | None = None
        try:
            journal = self._typed_journal(workflow_id)
        except ActantError:
            journal = []
        for event in journal:
            ts = event.get("timestamp_ns")
            if isinstance(ts, int):
                if submitted_ns is None:
                    submitted_ns = ts
                last_ns = ts
            if (
                event.get("kind") == "submitted"
                and isinstance(event.get("invocation"), dict)
            ):
                invocation_name = event["invocation"].get("name")
                if isinstance(invocation_name, str) and invocation_name:
                    name = invocation_name
        with self._meta_lock:
            self._meta[workflow_id] = (name, submitted_ns, last_ns)
        return name, submitted_ns, last_ns

    # ------------------------------------------------------------------
    # 详情读取与操作（薄转发）
    # ------------------------------------------------------------------

    def state(self, workflow_id: str) -> dict[str, Any] | None:
        """全量状态快照（含 tasks）。"""
        return self._typed_state(workflow_id)

    def journal_lines(self, workflow_id: str) -> list[JournalLine]:
        """整份 journal 的展示投影；未知工作流返回空列表。"""
        return [JournalLine.from_event(event) for event in self._typed_journal(workflow_id)]

    def journal_raw(self, workflow_id: str) -> list[dict[str, Any]]:
        """规范化 journal 事件字典（等待点提取用）。"""
        return self._typed_journal(workflow_id)

    def journal_history(self, workflow_id: str) -> list[dict[str, Any]]:
        """底层事件历史（``raw`` 审计出口：sequence / PascalCase kind）。"""
        return cast(
            "list[dict[str, Any]]", self._client.journal(workflow_id, raw=True)
        )

    def definitions(self) -> list[DefinitionRef]:
        """宿主已登记定义的引用（远端提交/重跑用）。"""
        return cast("list[DefinitionRef]", self._client.definitions())

    def submit(self, ref: DefinitionRef, *args: Any, **kwargs: Any) -> str:
        """按引用提交 flow，返回 ``workflow_id``。"""
        return cast("str", self._client.submit(ref, *args, **kwargs))

    def resubmit(self, workflow_id: str) -> str:
        """从 invocation 克隆重跑（参数原样复用，定义按宿主登记解析）。

        Raises:
            NotFoundError: 该工作流无 invocation，或宿主未登记同名同版本定义。
            cloudpickle 反序列化错误: 入参字节不可还原。
        """
        import cloudpickle

        invocation: dict[str, Any] | None = None
        for event in self._typed_journal(workflow_id):
            if event.get("kind") == "submitted" and isinstance(
                event.get("invocation"), dict
            ):
                candidate = event["invocation"]
                if isinstance(candidate.get("name"), str) and isinstance(
                    candidate.get("version"), int
                ):
                    invocation = candidate
                break
        if invocation is None:
            raise NotFoundError(f"workflow {workflow_id!r} 没有 invocation 记录")
        args, kwargs = cloudpickle.loads(invocation["args"])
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
            raise NotFoundError(
                f"宿主未登记 {invocation['name']!r}@{invocation['version']}，"
                "无法按原定义重跑"
            )
        return cast("str", self._client.submit(ref, *args, **kwargs))

    def flow_name(self, workflow_id: str) -> str:
        """flow 名（journal 元数据缓存）；未知时为占位 ``—``。"""
        name, _, _ = self._fetch_meta(workflow_id)
        return name

    def result(self, workflow_id: str) -> Any:
        """持久化返回值；注意 ``$pickle`` 载荷会被 ServiceClient 自动反序列化。"""
        return self._client.result(workflow_id)

    def cancel(self, workflow_id: str) -> None:
        """取消工作流。"""
        self._client.cancel(workflow_id)

    def signal(self, workflow_id: str, key: str, payload: bytes = b"") -> bytes | None:
        """递交等待点信号；返回 ``None`` 表示入缓冲，否则为被唤醒等待点
        记录的 payload 回显。
        """
        return cast("bytes | None", self._client.signal(workflow_id, key, payload))


class JournalPump:
    """单工作流 journal 的 SSE 订阅线程。

    事件经 ``on_event`` 回调投递（调用方负责切回 UI 线程）；终态确认或重试
    耗尽后分别回调 ``on_end`` / ``on_lost``。重连用 ``after_seq`` 游标续传，
    不丢事件、不重复投递（``seq`` 单调）。
    """

    def __init__(
        self,
        base_url: str,
        workflow_id: str,
        *,
        on_event: Callable[[JournalLine], None],
        on_end: Callable[[str], None],
        on_lost: Callable[[str], None],
        after_seq: int = 0,
        timeout_s: float = 15.0,
        max_retries: int = 5,
    ) -> None:
        self._client = ServiceClient(base_url, timeout_s=timeout_s)
        self._workflow_id = workflow_id
        self._on_event = on_event
        self._on_end = on_end
        self._on_lost = on_lost
        self._cursor = after_seq
        self._max_retries = max_retries
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        """启动订阅线程；重复调用无效。"""
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name=f"act-tui-sse-{self._workflow_id}", daemon=True
        )
        self._thread.start()

    def close(self) -> None:
        """请求停止；线程在下一个服务端 keep-alive 周期（约 5s）内后台退出。

        ``join`` 不等满周期：线程为 daemon，App 退出不被阻塞，泄漏已从
        「永久」收敛为「至多一个 keep-alive 周期」。
        """
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=2.0)

    # ------------------------------------------------------------------

    def _run(self) -> None:
        retries = 0
        while not self._stop.is_set() and retries <= self._max_retries:
            got_events = False
            try:
                for event in self._client.subscribe(
                    self._workflow_id,
                    after_seq=self._cursor,
                    stop_event=self._stop,
                ):
                    if self._stop.is_set():
                        return
                    line = JournalLine.from_event(event)
                    self._cursor = max(self._cursor, line.seq)
                    got_events = True
                    self._on_event(line)
            except NotFoundError:
                # 工作流已被服务端淘汰：不会再有事件，按终态收尾而非无限重试。
                self._on_end("unknown")
                return
            except (ActantError, OSError):
                pass  # 服务短暂不可用（断流/网关/超时）：按游标续传重试
            if self._stop.is_set():
                return
            final = self._final_state()
            if final is not None:
                self._on_end(final)
                return
            if got_events:
                retries = 0  # 本轮成功：连续断流计数清零，预算只按连续失败计
            else:
                retries += 1
                time.sleep(min(0.5 * 2**retries, 4.0))
        if not self._stop.is_set():
            self._on_lost(f"stream lost after {self._max_retries} retries")

    def _final_state(self) -> str | None:
        """终态 type；未终态或查询失败返回 ``None``（继续重试）。"""
        try:
            state = cast("dict[str, Any] | None", self._client.state(self._workflow_id))
        except (ActantError, OSError):
            return None
        if state is None:
            return "unknown"
        kind = state_type(state.get("state"))
        return kind if kind in TERMINAL_TYPES else None
