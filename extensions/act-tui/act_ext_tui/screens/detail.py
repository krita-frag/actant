"""工作流详情屏：Journal（SSE 实时）/ Tasks / Result / Raw / Timeline 五个 tab。"""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any, ClassVar

from act_ext_service.errors import NotFoundError
from rich.text import Text
from textual.app import ComposeResult
from textual.binding import Binding, BindingType
from textual.containers import Vertical
from textual.screen import Screen
from textual.timer import Timer
from textual.widgets import DataTable, Footer, Input, RichLog, Static, TabbedContent, TabPane

from act_ext_tui._messages import JournalAppended, JournalEnded, JournalLost
from act_ext_tui.app import ActTuiApp, VimKeysMixin
from act_ext_tui.client import JournalPump
from act_ext_tui.model import (
    TERMINAL_TYPES,
    JournalLine,
    TaskRow,
    WorkflowRow,
    _elide_middle,
    discover_wait_points,
    error_headline,
    format_duration,
    payload_preview,
    progress_text,
    state_glyph,
    state_label,
    state_style,
    timeline_positions,
)
from act_ext_tui.screens.modals import CancelConfirmModal, SignalModal, WaitPointsModal

__all__ = ["DetailScreen"]

_PANE_IDS = ("pane-journal", "pane-tasks", "pane-result", "pane-raw", "pane-timeline")

#: tasks 表的事件驱动刷新节流：journal 连续投递时至多每秒重拉一次全量快照。
_TASKS_REFRESH_MIN_INTERVAL_S = 1.0

#: journal 搜索的尾部防抖窗口：连续按键停顿该时长后才重渲结果。
_SEARCH_RENDER_DEBOUNCE_S = 0.15

#: Timeline 行的 label 列宽（渲染文本 + 落点刻度的左对齐基准）。
_LABEL_WIDTH = 52


def _hhmmss(ts_ns: int) -> str:
    """journal 墙钟纳秒 → 本地时区 ``HH:MM:SS``（运维对照本地钟）。"""
    if ts_ns <= 0:
        return "--:--:--"
    return datetime.fromtimestamp(ts_ns / 1_000_000_000).strftime("%H:%M:%S")


class DetailScreen(VimKeysMixin, Screen[None]):
    """单工作流详情；journal 泵线程经自定义消息回 UI 线程增量渲染。"""

    DEFAULT_CSS = """
    .screen-body { height: 1fr; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        Binding("w", "wait_points", "等待点"),
        Binding("e", "export_journal", "导出"),
        Binding("s", "signal_flow", "信号"),
        Binding("d", "cancel_flow", "取消"),
        Binding("r", "reload", "刷新", show=False),
        Binding("1", "tab(1)", "Journal", show=False),
        Binding("2", "tab(2)", "Tasks", show=False),
        Binding("3", "tab(3)", "Result", show=False),
        Binding("4", "tab(4)", "Raw", show=False),
        Binding("5", "tab(5)", "Timeline", show=False),
        Binding("slash", "search_journal", "搜索 journal"),
        Binding("q", "go_back", "返回", show=False),
        Binding("escape", "go_back", "返回", show=False),
          Binding("ctrl+d", "page_down", "下翻", show=False),
        Binding("ctrl+u", "page_up", "上翻", show=False),
        Binding("g", "scroll_top", "置顶", show=False),
        Binding("G", "scroll_bottom", "置底", show=False),
    ]

    def __init__(self, workflow_id: str) -> None:
        super().__init__()
        self.workflow_id = workflow_id
        self._pump: JournalPump | None = None
        self._last_seq = 0
        self._state: dict[str, Any] | None = None
        self._journal: list[JournalLine] = []
        self._flow_name_str = "—"
        self._journal_filter = ""
        self._history_unavailable = False
        self._last_tasks_refresh = 0.0
        self._search_render_timer: Timer | None = None
        self._pending_timer: Timer | None = None
        self._pending: dict[str, dict[str, Any]] = {}

    @property
    def _tui(self) -> ActTuiApp:
        """宿主应用；屏幕只能装配在 ActTuiApp 内。"""
        app = self.app
        if not isinstance(app, ActTuiApp):
            raise RuntimeError("screen must run inside ActTuiApp")
        return app

    # ------------------------------------------------------------------
    # 装配
    # ------------------------------------------------------------------

    def compose(self) -> ComposeResult:
        with Vertical(classes="screen-body"):
            yield Static("", id="detail-header")
            tabs = TabbedContent(initial=_PANE_IDS[0])
            tabs.styles.height = "1fr"  # 同列表屏：内建 auto 需显式撑满
            with tabs:
                with TabPane("Journal", id=_PANE_IDS[0]):
                    yield RichLog(id="journal-log", wrap=True)
                with TabPane("Tasks", id=_PANE_IDS[1]):
                    tasks_table: DataTable[str] = DataTable(cursor_type="row", id="tasks-table")
                    tasks_table.add_columns(
                        "task_id", "state", "attempt", "retry", "error", "why"
                    )
                    yield tasks_table
                with TabPane("Result", id=_PANE_IDS[2]):
                    yield Static("", id="result-view")
                with TabPane("Raw", id=_PANE_IDS[3]):
                    yield Static("", id="raw-view")
                with TabPane("Timeline", id=_PANE_IDS[4]):
                    yield Static("", id="timeline-view")
            yield Input(
                placeholder="journal 子串搜索（⏎ 应用，escape 恢复全量）",
                id="journal-search-input",
            )
            yield Static("", id="detail-search-status")
        yield Footer()

    def on_mount(self) -> None:
        self.run_worker(
            self._initial_load(), group="detail-load", exclusive=True, exit_on_error=False
        )
        # 放置延后不会产生 journal 事件；停住的工作流必须靠轻量轮询才能看到
        # "为什么没跑"。2s 一次 ``/pending``（只读阶段与依赖，不搬结果）。
        # 终态（journal 结束）后停掉，避免终态工作流空转轮询。
        self._pending_timer = self.set_interval(2.0, self._schedule_pending_refresh)

    def on_unmount(self) -> None:
        if self._pump is not None:
            self._pump.close()

    # ------------------------------------------------------------------
    # 初始加载与刷新
    # ------------------------------------------------------------------

    async def _initial_load(self) -> None:
        client = self._tui.client
        try:
            journal_events = await self._tui.run_in_thread(
                lambda: client.journal_raw(self.workflow_id)
            )
            try:
                history_events = await self._tui.run_in_thread(
                    lambda: client.journal_history(self.workflow_id)
                )
                self._history_unavailable = False
            except NotFoundError:
                # 旧版 act-service（< 0.3.0）无 raw 出口：降级为空历史，
                # Journal/状态渲染不受影响。
                history_events = []
                self._history_unavailable = True
            state = await self._tui.run_in_thread(lambda: client.state(self.workflow_id))
            flow_name = await self._tui.run_in_thread(
                lambda: client.flow_name(self.workflow_id)
            )
        except Exception as exc:  # worker 边界：记录并上报
            self.log(f"detail load failed: {exc}")
            self._tui.notify(f"加载失败：{exc}", severity="error")
            return
        lines = [JournalLine.from_event(event) for event in journal_events]
        self._journal = lines
        self._state = state
        self._flow_name_str = flow_name
        self._last_seq = lines[-1].seq if lines else 0
        self._pending = await self._fetch_pending()
        self._render_journal(reset=True)
        self._render_tasks(state)
        self._render_header(stream_ok=True)
        self._render_raw(history_events, state)
        self._render_timeline()
        self._start_pump()

    def _schedule_pending_refresh(self) -> None:
        self.run_worker(
            self._reload_pending(),
            group="pending-refresh",
            exclusive=True,
            exit_on_error=False,
        )

    async def _reload_pending(self) -> None:
        pending = await self._fetch_pending()
        if pending != self._pending:
            self._pending = pending
            self._render_tasks(self._state)

    async def _fetch_pending(self) -> dict[str, dict[str, Any]]:
        """拉取未开始节点；失败保留上一份快照，不打扰用户。"""
        try:
            rows = await self._tui.run_in_thread(
                lambda: self._tui.client.pending(self.workflow_id)
            )
        except NotFoundError:
            return {}
        except Exception as exc:  # 诊断面失败不能影响 journal / 状态主视图
            self.log(f"pending load failed: {exc}")
            return self._pending
        return {
            str(item.get("task_id")): item
            for item in rows
            if isinstance(item, dict)
        }

    def action_export_journal(self) -> None:
        self.run_worker(
            self._export_journal(), group="export", exclusive=True, exit_on_error=False
        )

    async def _export_journal(self) -> None:
        events = await self._tui.run_in_thread(
            lambda: self._tui.client.journal_raw(self.workflow_id)
        )
        # 文件名段清洗：workflow_id 来自服务端响应，含 `/` 或 `..` 会把导出
        # 写出 cwd 之外；同名文件不静默覆盖（改用带序号的名字）。
        slug = "".join(c if c.isalnum() or c in "-_." else "_" for c in self.workflow_id)
        slug = slug.strip(".") or "workflow"
        path = Path.cwd() / f"act-journal-{slug}.json"
        stem, suffix = path.stem, path.suffix
        seq = 1
        while path.exists():
            path = Path.cwd() / f"{stem}-{seq}{suffix}"
            seq += 1
        path.write_text(
            json.dumps(
                {"workflow_id": self.workflow_id, "journal": events},
                ensure_ascii=False,
                indent=2,
                default=_raw_default,
            ),
            encoding="utf-8",
        )
        self._tui.notify(f"journal 已导出：{path}")

    def action_reload(self) -> None:
        self.run_worker(
            self._initial_load(), group="detail-load", exclusive=True, exit_on_error=False
        )

    # ------------------------------------------------------------------
    # 渲染
    # ------------------------------------------------------------------

    @property
    def _header(self) -> Static:
        return self.query_one("#detail-header", Static)

    def _render_header(self, *, stream_ok: bool) -> None:
        stream = "●live" if stream_ok else "○lost"
        row = self._row_projection()
        self._header.update(
            f"{state_glyph(row.state)} {self.workflow_id}  ·  {row.flow_name}  ·  "
            f"[{state_style(row.state)}]{state_label(row.state)}[/{state_style(row.state)}]"
            f"  ·  {progress_text(row.succeeded, row.total)}  ·  {row.duration_text}"
            f"  ·  {stream}\n{error_headline(row.error, width=100)}"
        )

    def _row_projection(self) -> WorkflowRow:
        state = self._state or {}
        raw_state = str(state.get("state") or "")
        state_kind = raw_state.strip().lower() or "unknown"
        terminal = state_kind in TERMINAL_TYPES
        tasks = state.get("tasks")
        succeeded = state.get("succeeded_count")
        if not isinstance(succeeded, int) and isinstance(tasks, dict):
            succeeded = sum(
                1
                for item in tasks.values()
                if isinstance(item, dict)
                and str(item.get("state") or "").lower() == "completed"
            )
        total = state.get("total_count")
        if not isinstance(total, int) and isinstance(tasks, dict):
            total = len(tasks)
        submitted_ns = self._journal[0].ts_ns if self._journal else None
        last_ns = self._journal[-1].ts_ns if self._journal else None
        error = state.get("error")
        return WorkflowRow(
            id=self.workflow_id,
            state=state_kind,
            flow_name=self._flow_name_str,
            succeeded=succeeded if isinstance(succeeded, int) else None,
            total=total if isinstance(total, int) else None,
            submitted_ns=submitted_ns,
            last_ns=last_ns if terminal else None,
            error=str(error) if error else "",
            terminal=terminal,
        )

    def _filtered_journal(self) -> list[JournalLine]:
        needle = self._journal_filter.lower()
        if not needle:
            return self._journal
        return [
            line
            for line in self._journal
            if needle in line.render().lower()
        ]

    def _render_journal(self, *, reset: bool) -> None:
        log = self.query_one("#journal-log", RichLog)
        if reset:
            log.clear()
        for line in self._filtered_journal():
            self._write_journal_line(log, line)

    @staticmethod
    def _write_journal_line(log: RichLog, line: JournalLine) -> None:
        log.write(Text(f"{_hhmmss(line.ts_ns)}  {line.render()}", style=line.style or ""))

    def _render_tasks(self, state: dict[str, Any] | None) -> None:
        table = self.query_one("#tasks-table", DataTable)
        table.clear()
        tasks = (state or {}).get("tasks") or {}
        for task_id, task in sorted(tasks.items()):
            row = TaskRow.from_task(str(task_id), task if isinstance(task, dict) else {})
            table.add_row(
                _elide_middle(row.task_id, 40),
                f"[{state_style(row.state)}]{row.state}[/{state_style(row.state)}]",
                str(row.attempt),
                str(row.retry_count),
                error_headline(row.error, width=36),
                _pending_reason(self._pending.get(str(task_id))),
                key=task_id,
            )
        self._last_tasks_refresh = time.monotonic()

    def _render_timeline(self) -> None:
        """Timeline tab：事件按时间比例横向铺开（label 左对齐 + 落点标记）。

        仅在 Timeline 为当前 tab 时渲染：渲染是 O(过滤后历史长度)，每条
        SSE 事件都全量重渲会让整个会话累计 O(n²)；非激活期间跳过，切换到
        本 tab 时由 `action_tab` 补一次渲染。
        """
        if self.query_one(TabbedContent).active != "pane-timeline":
            return
        view = self.query_one("#timeline-view", Static)
        lines = self._filtered_journal()
        if not lines:
            view.update("（journal 为空或被过滤）")
            return
        width = max(self.size.width - _LABEL_WIDTH - 6, 40)
        rows = timeline_positions(lines, width)
        text = Text()
        for index, (rendered, column) in enumerate(rows):
            prefix = "  " if index else "t0"
            line_text = Text(f"{prefix} {rendered}")
            line_text.pad_right(_LABEL_WIDTH + 4 + column)
            line_text.append("●", style="bold cyan")
            text.append(line_text)
            text.append("\n")
        text.append(f"{' ' * (_LABEL_WIDTH + 2)}t={_hhmmss(lines[0].ts_ns)}")
        text.append(" " * 4)
        text.append(f"t+{format_duration(lines[0].ts_ns, lines[-1].ts_ns)}")
        view.update(text)

    def _render_result(self, value: Any) -> None:
        view = self.query_one("#result-view", Static)
        if value is None:
            view.update("（无持久化返回值）")
            return
        if isinstance(value, (bytes, bytearray)):
            view.update(payload_preview(bytes(value)))
            return
        text = repr(value)
        if len(text) > 4000:
            text = text[:4000] + " …（已截断）"
        view.update(text)

    def _render_raw(
        self, history_events: list[dict[str, Any]], state: dict[str, Any] | None
    ) -> None:
        """Raw tab：``raw`` 审计出口的底层事件历史（sequence / 原始 kind）。"""
        view = self.query_one("#raw-view", Static)
        if self._history_unavailable:
            view.update(
                "（raw 历史不可用：需要 act-service >= 0.3.0；"
                "Journal tab 仍展示规范化 journal）"
            )
            return
        view.update(
            json.dumps(
                {"state": state, "history": history_events},
                ensure_ascii=False,
                indent=2,
                default=_raw_default,
            )
        )

    # ------------------------------------------------------------------
    # journal 泵
    # ------------------------------------------------------------------

    def _start_pump(self) -> None:
        if self._pump is not None:
            self._pump.close()
        self._pump = JournalPump(
            self._tui.base_url,
            self.workflow_id,
            on_event=self._on_pump_event,
            on_end=self._on_pump_end,
            on_lost=self._on_pump_lost,
            after_seq=self._last_seq,
            auth_key=self._tui.auth_key,
        )
        self._pump.start()

    # 泵线程回调：post_message 线程安全，经它把事件交回 UI 线程。
    def _on_pump_event(self, line: JournalLine) -> None:
        self.post_message(JournalAppended([line]))

    def _on_pump_end(self, final: str) -> None:
        self.post_message(JournalEnded(final))

    def _on_pump_lost(self, reason: str) -> None:
        self.post_message(JournalLost(reason))

    def on_journal_appended(self, message: JournalAppended) -> None:
        log = self.query_one("#journal-log", RichLog)
        touch_task = False
        for line in message.lines:
            self._journal.append(line)
            if not self._journal_filter or self._journal_filter.lower() in line.render().lower():
                self._write_journal_line(log, line)
            if line.task_id:
                touch_task = True
        self._render_timeline()
        if touch_task:
            now = time.monotonic()
            if now - self._last_tasks_refresh >= _TASKS_REFRESH_MIN_INTERVAL_S:
                self.run_worker(
                    self._refresh_tasks(),
                    group="tasks-refresh",
                    exclusive=True,
                    exit_on_error=False,
                )

    def on_journal_ended(self, message: JournalEnded) -> None:
        # 工作流已终态，``/pending`` 轮询不可能再有新答案，停掉空转。
        if self._pending_timer is not None:
            self._pending_timer.stop()
            self._pending_timer = None
        self._render_header(stream_ok=True)
        self._tui.notify(
            f"工作流 {self.workflow_id} 已终态：{message.final_state}",
            severity="information",
        )
        self.run_worker(
            self._final_load(), group="final-load", exclusive=True, exit_on_error=False
        )

    def on_journal_lost(self, message: JournalLost) -> None:
        self._render_header(stream_ok=False)
        self._tui.notify(f"journal 流中断：{message.reason}", severity="warning")

    async def _refresh_tasks(self) -> None:
        state = await self._tui.run_in_thread(
            lambda: self._tui.client.state(self.workflow_id)
        )
        if state is not None:
            self._state = state
            self._render_tasks(state)
            self._render_header(stream_ok=True)

    async def _final_load(self) -> None:
        state = await self._tui.run_in_thread(
            lambda: self._tui.client.state(self.workflow_id)
        )
        if state is not None:
            self._state = state
            self._render_tasks(state)
            self._render_header(stream_ok=True)
        try:
            result = await self._tui.run_in_thread(
                lambda: self._tui.client.result(self.workflow_id)
            )
        except Exception as exc:  # 取消/失败等工作流可能没有可读结果，降级为空展示
            self.log(f"result load failed: {exc}")
            self._render_result(None)
            return
        self._render_result(result)

    # ------------------------------------------------------------------
    # 键位动作
    # ------------------------------------------------------------------

    def action_tab(self, index: str) -> None:
        tabs = self.query_one(TabbedContent)
        tabs.active = _PANE_IDS[int(index) - 1]
        if tabs.active == "pane-timeline":
            # 非激活期间 Timeline 被渲染守卫跳过，切入时补一次。
            self._render_timeline()

    def action_search_journal(self) -> None:
        search_input = self.query_one("#journal-search-input", Input)
        search_input.display = True
        search_input.value = self._journal_filter
        search_input.focus()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id != "journal-search-input":
            return
        self._journal_filter = event.value.strip()
        self._hide_journal_search()
        self._render_header(stream_ok=True)

    def on_input_changed(self, event: Input.Changed) -> None:
        if event.input.id != "journal-search-input":
            return
        self._journal_filter = event.value.strip()
        # 尾部防抖：长 journal 的逐键全量过滤是 O(n)/键；停顿
        # _SEARCH_RENDER_DEBOUNCE_S 后才渲染一次。filter 本身即时更新，
        # ⏎ 提交路径（on_input_submitted → _hide_journal_search）仍确定性渲染。
        if self._search_render_timer is not None:
            self._search_render_timer.stop()
        self._search_render_timer = self.set_timer(
            _SEARCH_RENDER_DEBOUNCE_S, self._render_search_results
        )

    def _render_search_results(self) -> None:
        self._search_render_timer = None
        self._render_journal(reset=True)
        self._render_timeline()
        status = self.query_one("#detail-search-status", Static)
        total, shown = len(self._journal), len(self._filtered_journal())
        status.update(
            f"[dim]journal 匹配 {shown}/{total} 行 · ⏎ 应用 · escape 恢复全量[/dim]"
        )

    def _hide_journal_search(self) -> None:
        search_input = self.query_one("#journal-search-input", Input)
        if self._journal_filter:
            search_input.value = self._journal_filter
            search_input.display = True
        else:
            search_input.display = False
        self._render_journal(reset=True)
        self._render_timeline()
        self.query_one("#detail-search-status", Static).update("")

    def on_key(self, event: object) -> None:
        # 搜索框聚焦时 escape 优先清过滤恢复全量（Input 自身不消费该键）。
        search_input = self.query_one("#journal-search-input", Input)
        if (
            getattr(event, "key", None) == "escape"
            and search_input.display
            and search_input.has_focus
        ):
            event.stop()  # type: ignore[attr-defined]
            event.prevent_default()  # type: ignore[attr-defined]
            self._journal_filter = ""
            search_input.value = ""
            self._hide_journal_search()

    def on_resize(self) -> None:
        self._render_timeline()

    def action_go_back(self) -> None:
        self._tui.pop_workflow_detail()

    def action_wait_points(self) -> None:
        self.run_worker(
            self._show_wait_points(), group="waitpoints", exclusive=True, exit_on_error=False
        )

    async def _show_wait_points(self) -> None:
        events = await self._tui.run_in_thread(
            lambda: self._tui.client.journal_raw(self.workflow_id)
        )
        self._tui.push_screen(WaitPointsModal(discover_wait_points(events)))

    def action_signal_flow(self) -> None:
        self.run_worker(
            self._show_signal_modal(), group="signal", exclusive=True, exit_on_error=False
        )

    async def _show_signal_modal(self) -> None:
        events = await self._tui.run_in_thread(
            lambda: self._tui.client.journal_raw(self.workflow_id)
        )
        wait_points = discover_wait_points(events)
        if not wait_points:
            self._tui.notify("journal 中未发现等待点，无从递交信号", severity="warning")
            return
        self._tui.push_screen(
            SignalModal(self.workflow_id, wait_points, self._start_signal_submission)
        )

    def _start_signal_submission(self, key: str, payload: bytes) -> None:
        """SignalModal 的同步回调入口：在此启动递交 worker。"""
        self.run_worker(
            self._submit_signal(key, payload),
            group="signal-submit",
            exclusive=True,
            exit_on_error=False,
        )

    async def _submit_signal(self, key: str, payload: bytes) -> None:
        try:
            delivered = await self._tui.run_in_thread(
                lambda: self._tui.client.signal(self.workflow_id, key, payload)
            )
        except Exception as exc:  # worker 边界：记录并上报
            self.log(f"signal {key!r} to {self.workflow_id} failed: {exc}")
            self._tui.notify(f"信号递交失败：{exc}", severity="error")
            return
        if delivered is None:
            self._tui.notify(f"信号已入缓冲：{key}", severity="information")
        else:
            self._tui.notify(
                f"已唤醒 {key}（对端记录 payload {len(delivered)}B）",
                severity="information",
            )

    def action_cancel_flow(self) -> None:
        self._tui.push_screen(CancelConfirmModal(self.workflow_id), self._handle_cancel_answer)

    def _handle_cancel_answer(self, confirmed: bool | None) -> None:
        if not confirmed:
            return
        self.run_worker(self._do_cancel(), group="cancel", exclusive=True, exit_on_error=False)

    async def _do_cancel(self) -> None:
        try:
            await self._tui.run_in_thread(lambda: self._tui.client.cancel(self.workflow_id))
        except Exception as exc:  # worker 边界：记录并上报
            self.log(f"cancel {self.workflow_id} failed: {exc}")
            self._tui.notify(f"取消失败：{exc}", severity="error")
            return
        self._tui.notify(f"已递交取消：{self.workflow_id}", severity="warning")


    # ------------------------------------------------------------------
    # 滚动（作用于焦点组件：列表表格 / journal 日志）
    # ------------------------------------------------------------------

    def action_page_down(self) -> None:
        if self.focused is not None:
            self.focused.scroll_page_down()

    def action_page_up(self) -> None:
        if self.focused is not None:
            self.focused.scroll_page_up()

    def action_scroll_top(self) -> None:
        if self.focused is not None:
            self.focused.scroll_home()

    def action_scroll_bottom(self) -> None:
        if self.focused is not None:
            self.focused.scroll_end()

def _pending_reason(entry: dict[str, Any] | None) -> str:
    """``pending_nodes`` 一项 → 任务表 ``why`` 列：延后原因优先，其次上游依赖。"""
    if entry is None:
        return "—"
    reason = entry.get("reason")
    if reason:
        waited = entry.get("waited_ms")
        return f"{reason} ({waited}ms)" if isinstance(waited, int) else str(reason)
    deps = entry.get("waiting_on")
    if isinstance(deps, list):
        names = [
            str(item.get("task_id"))
            for item in deps
            if isinstance(item, dict) and item.get("task_id")
        ]
        if names:
            return "waiting on " + ", ".join(names)
    return "—"


def _raw_default(value: Any) -> str:
    """json.dumps 的 bytes 出口：大小 + 头部 hex，不展开原始字节。"""
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        return f"<{len(raw)}B {raw[:16].hex()}{'…' if len(raw) > 16 else ''}>"
    return repr(value)
