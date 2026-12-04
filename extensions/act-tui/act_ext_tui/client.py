"""服务协议 v1 的 TUI 侧客户端封装。

职责：

- 舰队拉取：列表走 ``expand=summary`` 单请求（状态与起点时刻）；flow 名与
  终点时刻取 journal **尾窗**（有界读，每 id 一次缓存），单行失败降级为
  ``fetch_error`` 而不拖垮整表；
- 元数据缓存：flow 名与起止时刻在同一会话内不变，按 ``workflow_id`` 缓存；
- journal 泵：单工作流 SSE 订阅线程，断线按 ``after_seq`` 续传重连，终态后
  自然退出。
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import Any, cast

from act_ext_service.auth import AuthError
from act_ext_service.contracts import workflow_view
from act_ext_service.definitions import DefinitionRef
from act_ext_service.errors import ActantError, NotFoundError
from act_ext_service.protocol import ServiceClient

from act_ext_tui.model import TERMINAL_TYPES, JournalLine, WorkflowRow, state_type

__all__ = ["FleetClient", "JournalPump"]

#: 元数据尾窗：一次有界 journal 读覆盖的名字扫描深度。超窗长历史的 flow 名
#: 降级为占位符（时长仍精确——起点来自 summary，终点是窗内最后一条事件）。
_META_JOURNAL_WINDOW = 500


class FleetClient:
    """ServiceClient 的薄封装：批量舰队拉取 + 会话内元数据缓存。

    ``fetch_fleet`` 先用单次 ``expand=summary`` 拉取状态与起点时刻，再对尚未
    缓存的 workflow 做一次尾窗 journal 读；元数据在同一会话内缓存，稳态刷新
    只有一次请求。
    """

    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 10.0,
        auth_key: str | None = None,
    ) -> None:
        self._client = ServiceClient(
            base_url, timeout_s=timeout_s, auth_key=auth_key
        )
        self._meta_lock = threading.Lock()
        self._meta: dict[str, tuple[str, int | None, int | None]] = {}

    # ------------------------------------------------------------------
    # 列表与单工作流读取
    # ------------------------------------------------------------------

    def fetch_fleet(self, *, include_archived: bool = False) -> list[WorkflowRow]:
        """拉取全部工作流的列表行；单行失败降级，不影响其余行。

        状态走 ``expand=summary`` 单请求（每刷新周期 1 次而非逐 id 询问）；
        起点取 summary 的 ``started_at_ms``，flow 名与终点取 journal 元数据
        尾窗缓存（每 id 仅一次，见 :meth:`_fetch_meta`）。
        """
        workflow_ids, summaries = cast(
            "tuple[list[str], dict[str, dict[str, Any]]]",
            self._client.list_workflows_summaries(include_archived=include_archived),
        )
        rows: list[WorkflowRow] = []
        for workflow_id in workflow_ids:
            summary = summaries.get(workflow_id)
            name, submitted_ns, last_ns = self._fetch_meta(workflow_id, summary)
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

    def _typed_journal(
        self, workflow_id: str, *, limit: int | None = None
    ) -> list[dict[str, Any]]:
        return cast(
            "list[dict[str, Any]]", self._client.journal(workflow_id, limit=limit)
        )

    def _row_from_snapshot(
        self,
        workflow_id: str,
        state: dict[str, Any],
        name: str,
        submitted_ns: int | None,
        last_ns: int | None,
    ) -> WorkflowRow:
        view = workflow_view(state)
        terminal = bool(view["terminal"])
        return WorkflowRow(
            id=workflow_id,
            state=str(view["state_type"]),
            flow_name=name,
            succeeded=view["succeeded_count"],
            total=view["total_count"],
            submitted_ns=submitted_ns,
            last_ns=last_ns if terminal else None,
            error=str(view["error"]),
            terminal=terminal,
        )

    def _fetch_meta(
        self, workflow_id: str, summary: dict[str, Any] | None
    ) -> tuple[str, int | None, int | None]:
        """flow 名、起止时刻；缓存命中零请求。

        起点取 summary 的 ``started_at_ms``（随 ``expand=summary`` 已到手，
        不读 journal）；尚未 Running 的工作流退回 journal 首事件时刻。名字与
        终点取 journal **尾窗**（``_META_JOURNAL_WINDOW`` 有界读）——
        `submitted` 位于头部，超过尾窗的长历史取不到名字，降级为占位符且
        时长仍精确。journal 拉取失败返回占位值且**不写缓存**——瞬时故障
        不能让该会话内的元数据永久缺失。
        """
        with self._meta_lock:
            cached = self._meta.get(workflow_id)
        if cached is not None:
            return cached
        name = "—"
        last_ns: int | None = None
        try:
            journal = self._typed_journal(workflow_id, limit=_META_JOURNAL_WINDOW)
        except ActantError:
            # 瞬时故障不写缓存：否则一次失败会让该会话内 flow 名永久为占位。
            return name, None, None
        for event in journal:
            ts = event.get("timestamp_ns")
            if isinstance(ts, int):
                last_ns = ts
            if (
                event.get("kind") == "submitted"
                and isinstance(event.get("invocation"), dict)
            ):
                invocation_name = event["invocation"].get("name")
                if isinstance(invocation_name, str) and invocation_name:
                    name = invocation_name
        submitted_ns: int | None = None
        if isinstance(summary, dict):
            started_ms = summary.get("started_at_ms")
            if isinstance(started_ms, int) and started_ms >= 0:
                submitted_ns = started_ms * 1_000_000  # epoch ms → ns
        if submitted_ns is None:
            # 尚未 Running 的工作流（summary 无 started_at_ms）退回 journal
            # 首事件时刻：这类工作流历史极短，尾窗即头部。
            for event in journal:
                ts = event.get("timestamp_ns")
                if isinstance(ts, int):
                    submitted_ns = ts
                    break
        with self._meta_lock:
            self._meta[workflow_id] = (name, submitted_ns, last_ns)
        return name, submitted_ns, last_ns

    # ------------------------------------------------------------------
    # 详情读取与操作（薄转发）
    # ------------------------------------------------------------------

    def state(self, workflow_id: str) -> dict[str, Any] | None:
        """全量状态快照（含 tasks）。"""
        return self._typed_state(workflow_id)

    def journal_raw(self, workflow_id: str) -> list[dict[str, Any]]:
        """规范化 journal 事件字典（等待点提取用）。"""
        return self._typed_journal(workflow_id)

    def pending(self, workflow_id: str) -> list[dict[str, Any]]:
        """尚未开始执行的节点与阻塞原因（上游依赖 / 放置延后）。"""
        return cast("list[dict[str, Any]]", self._client.pending(workflow_id))

    def nodes(self) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """集群视图：本节点快照 + 在线 peer 列表。"""
        snapshot = cast("dict[str, Any]", self._client.nodes())
        self_node = cast("dict[str, Any]", snapshot["self"])
        peers = cast("list[dict[str, Any]]", snapshot["peers"])
        return self_node, peers

    def set_draining(self, draining: bool) -> dict[str, Any]:
        """排空/恢复本节点，返回更新后的本节点快照。"""
        return cast("dict[str, Any]", self._client.set_draining(draining))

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
        """从 invocation 克隆重跑（参数原样复用，定义按宿主登记解析）。"""
        return cast("str", self._client.resubmit(workflow_id))

    def flow_name(self, workflow_id: str) -> str:
        """flow 名（journal 元数据缓存）；未知时为占位 ``—``。"""
        name, _, _ = self._fetch_meta(workflow_id, None)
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
        auth_key: str | None = None,
    ) -> None:
        self._client = ServiceClient(
            base_url, timeout_s=timeout_s, auth_key=auth_key
        )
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
            except AuthError:
                # 密钥错误/缺失不是瞬时故障：继续重试只会把明确的配置错误
                # 伪装成"流丢失"。立即收尾，由调用方提示。
                self._on_lost("authentication failed")
                return
            except NotFoundError:
                # 工作流已被服务端淘汰：不会再有事件，按终态收尾而非无限重试。
                self._on_end("unknown")
                return
            except (ActantError, OSError):
                pass  # 服务短暂不可用（断流/网关/超时）：按游标续传重试
            if self._stop.is_set():
                return
            try:
                final = self._final_state()
            except AuthError:
                self._on_lost("authentication failed")
                return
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
        """终态 type；未终态或查询失败返回 ``None``（继续重试）。

        鉴权失败原样上抛：调用方据此停止重试并报告配置错误。
        """
        try:
            state = cast("dict[str, Any] | None", self._client.state(self._workflow_id))
        except AuthError:
            raise
        except (ActantError, OSError):
            return None
        if state is None:
            return "unknown"
        kind = state_type(state.get("state"))
        return kind if kind in TERMINAL_TYPES else None
