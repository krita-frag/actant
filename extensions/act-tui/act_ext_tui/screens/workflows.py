"""工作流列表屏：统计头、锚定刷新、过滤、排序、错误速查、取消。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, ClassVar

from act_ext_service.definitions import DefinitionRef
from textual.app import ComposeResult
from textual.binding import Binding, BindingType
from textual.containers import Vertical
from textual.screen import Screen
from textual.widgets import DataTable, Footer, Input, Static

from act_ext_tui._messages import FleetUpdated
from act_ext_tui.app import ActTuiApp, VimKeysMixin
from act_ext_tui.model import (
    TERMINAL_TYPES,
    WorkflowRow,
    compute_anchor_index,
    error_headline,
    state_label,
    state_severity,
    state_type,
)
from act_ext_tui.screens.modals import CancelConfirmModal, SubmitModal

__all__ = ["SORT_KEYS", "WorkflowsScreen"]

#: ``S`` 循环的排序键与对应比较函数（稳定排序，调用方按序应用）。
SORT_KEYS: dict[str, Callable[[WorkflowRow], Any]] = {
    "severity": lambda row: state_severity(row.state),
    "flow": lambda row: (row.flow_name, row.id),
    "id": lambda row: row.id,
    "duration": lambda row: (row.submitted_ns or 0, row.id),
    "updated": lambda row: (row.last_ns or row.submitted_ns or 0, row.id),
}

_COLUMNS = ("", "id", "flow", "state", "progress", "duration", "error")


class WorkflowsScreen(VimKeysMixin, Screen[None]):
    """列表主屏；自动刷新走线程 worker，结果经消息回 UI 线程重写表格。"""

    DEFAULT_CSS = """
    .screen-body { height: 1fr; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        Binding("w", "watch_selected", "watch"),
        Binding("o", "submit_flow", "提交"),
        Binding("R", "resubmit_selected", "重跑"),
        Binding("d", "cancel_selected", "取消"),
        Binding("x", "jump_to_error", "错误速查"),
        Binding("slash", "start_filter", "过滤"),
        Binding("s", "cycle_sort", "排序"),
        Binding("a", "toggle_archived", "归档"),
        Binding("N", "open_nodes", "节点"),
        Binding("r", "refresh_now", "刷新", show=False),
          Binding("ctrl+d", "page_down", "下翻", show=False),
        Binding("ctrl+u", "page_up", "上翻", show=False),
        Binding("g", "scroll_top", "置顶", show=False),
        Binding("G", "scroll_bottom", "置底", show=False),
    ]

    def __init__(self, *, refresh_s: float, include_archived: bool = False) -> None:
        super().__init__()
        self._refresh_s = refresh_s
        self._include_archived = include_archived
        self._rows: list[WorkflowRow] = []
        self._visible: list[WorkflowRow] = []
        self._row_ids: list[str] = []
        self._filter_text = ""
        self._sort_index = 0
        self._watched: set[str] = set()
        self._refresh_failure_notified = False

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
        table: DataTable[str] = DataTable(
            cursor_type="row", id="fleet-table", zebra_stripes=True
        )
        table.styles.height = "1fr"  # DataTable 内建 auto，需显式撑满剩余空间
        table.add_columns(*_COLUMNS)
        empty = Static("", id="fleet-empty")
        empty.display = False
        with Vertical(classes="screen-body"):
            yield Static("", id="fleet-header")
            yield empty
            yield table
            yield Input(
                placeholder="过滤：id / flow 子串，⏎ 应用，escape 清除",
                id="filter-input",
            )
        yield Footer()

    def on_mount(self) -> None:
        self._filter_input.display = False
        self.set_interval(self._refresh_s, self._schedule_refresh)
        self._schedule_refresh()

    @property
    def _table(self) -> DataTable[str]:
        return self.query_one("#fleet-table", DataTable)

    @property
    def _header(self) -> Static:
        return self.query_one("#fleet-header", Static)

    @property
    def _filter_input(self) -> Input:
        return self.query_one("#filter-input", Input)

    # ------------------------------------------------------------------
    # 数据刷新
    # ------------------------------------------------------------------

    @property
    def selected_id(self) -> str | None:
        """当前光标行的工作流 id；空表为 ``None``。"""
        index = self._table.cursor_row
        if 0 <= index < len(self._row_ids):
            return self._row_ids[index]
        return None

    def _schedule_refresh(self) -> None:
        self.run_worker(self._fetch_fleet(), group="fleet", exclusive=True)

    def action_refresh_now(self) -> None:
        self._schedule_refresh()

    def refresh_now(self) -> None:
        """jumplist 导航回本屏时的刷新入口（与键位 ``r`` 同源）。"""
        self._schedule_refresh()

    async def _fetch_fleet(self) -> None:
        client = self._tui.client
        include_archived = self._include_archived
        try:
            rows = await self._tui.run_in_thread(
                lambda: client.fetch_fleet(include_archived=include_archived)
            )
        except Exception as exc:  # worker 边界：记录并上报，不让线程静默死亡
            # 刷新失败按状态去重：错钥/断连时每 0.5s 一条 error toast 会刷屏，
            # 首次通知后静默（log 保留），恢复时提示一次。
            self.log(f"fleet refresh failed: {exc}")
            if not self._refresh_failure_notified:
                self._refresh_failure_notified = True
                self._tui.notify(f"刷新失败：{exc}", severity="error")
            return
        if self._refresh_failure_notified:
            self._refresh_failure_notified = False
            self._tui.notify("舰队刷新已恢复")
        self.post_message(FleetUpdated(rows))

    def on_fleet_updated(self, message: FleetUpdated) -> None:
        self._rows = message.rows
        self._rewrite_table()
        self._notify_watched_from_rows()
        if self._watched:
            # 默认视图下终态行会消失，行不在本批数据里的 watched id
            # 需单独补查状态（数量小，逐个轻量请求）。
            self.run_worker(
                self._check_watched_hidden(),
                group="watch-check",
                exclusive=True,
                exit_on_error=False,
            )

    # ------------------------------------------------------------------
    # 表格重写（过滤 + 排序 + 锚定）
    # ------------------------------------------------------------------

    def _visible_rows(self) -> list[WorkflowRow]:
        needle = self._filter_text.lower()
        sorter = SORT_KEYS[self.current_sort]
        rows = [
            row
            for row in self._rows
            if not needle or needle in f"{row.id} {row.flow_name}".lower()
        ]
        return sorted(rows, key=sorter)

    @property
    def current_sort(self) -> str:
        return list(SORT_KEYS)[self._sort_index]

    def _rewrite_table(self) -> None:
        old_ids = self._row_ids
        selected = self.selected_id
        self._visible = self._visible_rows()
        self._row_ids = [row.id for row in self._visible]
        table = self._table
        table.clear()
        for row in self._visible:
            table.add_row(*row.cells(), key=row.id)
        if self._row_ids:
            table.move_cursor(row=compute_anchor_index(old_ids, self._row_ids, selected))
        empty = self.query_one("#fleet-empty", Static)
        if self._rows:
            empty.display = False
        else:
            empty.display = True
            empty.styles.height = "1fr"
            empty.update("[dim]无工作流 —— r 刷新 · a 含终态归档 · 确认服务端已启动[/dim]")
        self._render_header()

    def _render_header(self) -> None:
        counts: dict[str, int] = {}
        for row in self._rows:
            counts[row.state] = counts.get(row.state, 0) + 1
        parts = [
            f"{count} {label}"
            for label, count in sorted(counts.items(), key=lambda item: -item[1])
        ]
        filter_part = self._filter_text or "none"
        auth_part = "· ●signed" if self._tui.auth_key else ""
        self._header.update(
            f"{len(self._rows)} wf [{', '.join(parts) or 'empty'}]  "
            f"archived={'on' if self._include_archived else 'off'}\n"
            f"{self._tui.base_url}  ·  sort:{self.current_sort}  ·  "
            f"filter:{filter_part}  ·  {self._refresh_s:.1f}s⟳ {auth_part}"
        )

    # ------------------------------------------------------------------
    # 键位动作
    # ------------------------------------------------------------------

    def action_cycle_sort(self) -> None:
        self._sort_index = (self._sort_index + 1) % len(SORT_KEYS)
        self._rewrite_table()

    def action_toggle_archived(self) -> None:
        self._include_archived = not self._include_archived
        self._schedule_refresh()

    def action_start_filter(self) -> None:
        self._filter_input.display = True
        self._filter_input.focus()

    def on_input_changed(self, event: Input.Changed) -> None:
        # 输入即过滤：即时反馈。
        if event.input is not self._filter_input:
            return
        self._filter_text = event.value.strip()
        self._rewrite_table()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input is not self._filter_input:
            return
        self._filter_text = event.value.strip()
        self._hide_filter()

    def on_key(self, event: object) -> None:
        # 过滤框聚焦时 escape 优先清过滤（Input 自身不消费该键）。
        if (
            getattr(event, "key", None) == "escape"
            and self._filter_input.display
            and self._filter_input.has_focus
        ):
            event.stop()  # type: ignore[attr-defined]
            event.prevent_default()  # type: ignore[attr-defined]
            self._hide_filter()

    def _hide_filter(self) -> None:
        self._filter_input.value = ""
        self._filter_text = ""
        self._filter_input.display = False
        self._rewrite_table()
        self._table.focus()

    def action_open_detail(self) -> None:
        workflow_id = self.selected_id
        if workflow_id is None:
            return
        self._tui.open_workflow_detail(workflow_id)

    def action_open_nodes(self) -> None:
        self._tui.open_nodes()

    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        # enter 由 DataTable 的 select_cursor 绑定消费，从行选中事件进入详情。
        workflow_id = event.row_key.value
        if workflow_id:
            self._tui.open_workflow_detail(workflow_id)

    def action_jump_to_error(self) -> None:
        failed = [row for row in self._visible if row.state == "failed" or row.fetch_error]
        if not failed:
            self._tui.notify("没有失败的工作流", severity="information")
            return
        row = failed[0]
        if row.id in self._row_ids:
            self._table.move_cursor(row=self._row_ids.index(row.id))
        headline = error_headline(row.error or row.fetch_error, width=80)
        self._tui.notify(f"{row.id}: {headline}", severity="error", timeout=8)

    def action_watch_selected(self) -> None:
        """``w``：watch/取消 watch 选中工作流；到终态时通知 + 铃声。"""
        workflow_id = self.selected_id
        if workflow_id is None:
            return
        if workflow_id in self._watched:
            self._watched.discard(workflow_id)
            self._tui.notify(f"已取消 watch：{workflow_id}", severity="information")
        else:
            row = next((row for row in self._visible if row.id == workflow_id), None)
            if row is not None and row.terminal:
                self._tui.notify(
                    f"{workflow_id} 已是终态（{state_label(row.state)}），无需 watch",
                    severity="warning",
                )
                return
            self._watched.add(workflow_id)
            self._tui.notify(f"watch 中：{workflow_id}（到终态将通知）")

    def _notify_watched_from_rows(self) -> None:
        """本批行数据里已到终态的 watched id：一次性通知并解除 watch。"""
        for workflow_id in sorted(self._watched):
            row = next((row for row in self._rows if row.id == workflow_id), None)
            if row is None or not row.terminal:
                continue
            self._watched.discard(workflow_id)
            self._tui.bell()
            self._tui.notify(
                f"watch 完成：{workflow_id} → {state_label(row.state)}",
                severity="warning",
                timeout=10,
            )

    async def _check_watched_hidden(self) -> None:
        """不在本批行数据（终态行已从默认视图消失）的 watched id 补查状态。"""
        for workflow_id in list(self._watched):
            if any(row.id == workflow_id for row in self._rows):
                continue
            try:
                state = await self._tui.run_in_thread(
                    lambda wid=workflow_id: self._tui.client.state(wid)  # type: ignore[misc]
                )
            except Exception as exc:  # worker 边界：记录并跳过本轮
                self.log(f"watch check {workflow_id} failed: {exc}")
                continue
            if state is None or state_type(state.get("state")) in TERMINAL_TYPES:
                self._watched.discard(workflow_id)
                self._tui.bell()
                final = (
                    state_label(state.get("state")) if state else "unknown"
                )
                self._tui.notify(
                    f"watch 完成：{workflow_id} → {final}",
                    severity="warning",
                    timeout=10,
                )

    def action_cancel_selected(self) -> None:
        workflow_id = self.selected_id
        if workflow_id is None:
            return

        def _on_answer(confirmed: bool | None) -> None:
            if not confirmed:
                return
            self.run_worker(
                self._do_cancel(workflow_id),
                group="cancel",
                exclusive=True,
                exit_on_error=False,
            )

        # 闭包捕获确认时刻的目标 id，不依赖模态关闭后光标仍在原行。
        self._tui.push_screen(CancelConfirmModal(workflow_id), _on_answer)

    async def _do_cancel(self, workflow_id: str) -> None:
        try:
            await self._tui.run_in_thread(lambda: self._tui.client.cancel(workflow_id))
        except Exception as exc:  # worker 边界：记录并上报
            self.log(f"cancel {workflow_id} failed: {exc}")
            self._tui.notify(f"取消失败：{exc}", severity="error")
            return
        self._tui.notify(f"已递交取消：{workflow_id}", severity="warning")
        self._schedule_refresh()


    # ------------------------------------------------------------------
    # 提交与重跑（远端定义解析，无需本地导入 flow 代码）
    # ------------------------------------------------------------------

    def action_submit_flow(self) -> None:
        self.run_worker(
            self._open_submit_modal(), group="submit-open", exclusive=True, exit_on_error=False
        )

    async def _open_submit_modal(self) -> None:
        try:
            refs = await self._tui.run_in_thread(lambda: self._tui.client.definitions())
        except Exception as exc:  # worker 边界：记录并上报
            self.log(f"definitions load failed: {exc}")
            self._tui.notify(f"定义列表加载失败：{exc}", severity="error")
            return
        if not refs:
            self._tui.notify("宿主尚未登记任何 flow 定义", severity="warning")
            return

        def _on_submit(
            ref: DefinitionRef, args: tuple[Any, ...], kwargs: dict[str, Any]
        ) -> None:
            self.run_worker(
                self._do_submit(ref, args, kwargs),
                group="submit",
                exclusive=True,
                exit_on_error=False,
            )

        self._tui.push_screen(SubmitModal(refs, _on_submit))

    async def _do_submit(
        self, ref: DefinitionRef, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> None:
        try:
            workflow_id = await self._tui.run_in_thread(
                lambda: self._tui.client.submit(ref, *args, **kwargs)
            )
        except Exception as exc:  # worker 边界：记录并上报
            self.log(f"submit {ref.name}@{ref.version} failed: {exc}")
            self._tui.notify(f"提交失败：{exc}", severity="error")
            return
        self._tui.notify(f"已提交 {ref.name}@{ref.version} → {workflow_id}")
        self._schedule_refresh()

    def action_resubmit_selected(self) -> None:
        workflow_id = self.selected_id
        if workflow_id is None:
            return
        self.run_worker(
            self._do_resubmit(workflow_id), group="resubmit", exclusive=True, exit_on_error=False
        )

    async def _do_resubmit(self, workflow_id: str) -> None:
        try:
            new_id = await self._tui.run_in_thread(
                lambda: self._tui.client.resubmit(workflow_id)
            )
        except Exception as exc:  # worker 边界：记录并上报
            self.log(f"resubmit {workflow_id} failed: {exc}")
            self._tui.notify(f"重跑失败：{exc}", severity="error")
            return
        self._tui.notify(f"已重跑 {workflow_id} → {new_id}")
        self._schedule_refresh()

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
