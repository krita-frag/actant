"""集群节点屏：本节点快照 + 在线 peer，排空/恢复与节点详情。"""

from __future__ import annotations

from typing import Any, ClassVar

from textual.app import ComposeResult
from textual.binding import Binding, BindingType
from textual.containers import Vertical
from textual.screen import Screen
from textual.widgets import DataTable, Footer, Static

from act_ext_tui._messages import NodesUpdated
from act_ext_tui.app import ActTuiApp, VimKeysMixin
from act_ext_tui.model import NodeRow, compute_anchor_index
from act_ext_tui.screens.modals import DrainConfirmModal, NodeDetailModal

__all__ = ["NodesScreen"]


def _cluster_snapshot(peers: Any) -> dict[str, dict[str, Any]]:
    """node_id → 原始 peer dict（非法项忽略）。

    act-tui 是纯协议客户端：快照直接以服务端响应的 peer dict 为事实源，
    不依赖 ``actant`` 本体的进程内视图。
    """
    return {
        str(peer.get("node_id", "")): peer
        for peer in (peers or [])
        if isinstance(peer, dict)
    }


def _node_signature(peer: dict[str, Any]) -> tuple[Any, ...]:
    """节点可见状态签名：只比较会影响路由/展示的字段。

    数值字段缺失/非数值一律归 0——本模块对其余未知字段都做降级，心跳里的
    异常字段不能让整个节点屏刷新崩溃。
    """
    labels = peer.get("labels") or {}
    quotas = peer.get("available_quotas") or {}

    def _int(value: Any) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return 0

    return (
        _int(peer.get("available_slots", 0)),
        _int(peer.get("max_slots", 0)),
        bool(peer.get("draining", False)),
        str(peer.get("role", "")),
        peer.get("endpoint"),
        tuple(sorted(labels.items())),
        tuple(sorted(quotas.items())),
    )


def _cluster_delta(
    new: dict[str, dict[str, Any]],
    old: dict[str, dict[str, Any]],
) -> tuple[int, int, int]:
    """与上一快照的成员变化计数 ``(joined, left, changed)``。"""
    joined = new.keys() - old.keys()
    left = old.keys() - new.keys()
    changed = {
        key
        for key in new.keys() & old.keys()
        if _node_signature(new[key]) != _node_signature(old[key])
    }
    return len(joined), len(left), len(changed)

_COLUMNS = (
    "",
    "node",
    "role",
    "state",
    "capacity",
    "tasks",
    "heartbeat",
    "labels",
    "platform",
    "quotas",
)


class NodesScreen(VimKeysMixin, Screen[None]):
    """集群视图；本节点固定首行，peer 按 node_id 排序。"""

    DEFAULT_CSS = """
    .screen-body { height: 1fr; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        Binding("r", "refresh_now", "刷新", show=False),
        Binding("n", "node_detail", "详情"),
        Binding("d", "toggle_drain", "排空/恢复"),
        Binding("q", "go_back", "返回", show=False),
        Binding("escape", "go_back", "返回", show=False),
        Binding("ctrl+d", "page_down", "下翻", show=False),
        Binding("ctrl+u", "page_up", "上翻", show=False),
        Binding("g", "scroll_top", "置顶", show=False),
        Binding("G", "scroll_bottom", "置底", show=False),
    ]

    def __init__(self) -> None:
        super().__init__()
        self._self_node: dict[str, Any] | None = None
        self._peers: list[dict[str, Any]] = []
        self._cluster_view: dict[str, dict[str, Any]] | None = None
        self._cluster_diff: tuple[int, int, int] | None = None
        self._row_ids: list[str] = []
        self._refresh_failure_notified = False

    @property
    def _tui(self) -> ActTuiApp:
        app = self.app
        if not isinstance(app, ActTuiApp):
            raise RuntimeError("screen must run inside ActTuiApp")
        return app

    # ------------------------------------------------------------------
    # 装配与刷新
    # ------------------------------------------------------------------

    def compose(self) -> ComposeResult:
        table: DataTable[str] = DataTable(
            cursor_type="row", id="nodes-table", zebra_stripes=True
        )
        table.styles.height = "1fr"
        table.add_columns(*_COLUMNS)
        empty = Static("", id="nodes-empty")
        empty.display = False
        with Vertical(classes="screen-body"):
            yield Static("", id="nodes-header")
            yield empty
            yield table
        yield Footer()

    def on_mount(self) -> None:
        table = self.query_one("#nodes-table", DataTable)
        table.focus()
        self.set_interval(self._tui.refresh_s, self._schedule_refresh)
        self._schedule_refresh()

    def _schedule_refresh(self) -> None:
        self.run_worker(self._fetch_nodes(), group="nodes", exclusive=True)

    def action_refresh_now(self) -> None:
        self._schedule_refresh()

    async def _fetch_nodes(self) -> None:
        try:
            self_node, peers = await self._tui.run_in_thread(self._tui.client.nodes)
        except Exception as exc:  # worker 边界：记录并上报，不让线程静默死亡
            self.log(f"nodes refresh failed: {exc}")
            if not self._refresh_failure_notified:
                self._refresh_failure_notified = True
                self._tui.notify(f"集群视图刷新失败：{exc}", severity="error")
            return
        if self._refresh_failure_notified:
            self._refresh_failure_notified = False
            self._tui.notify("集群视图刷新已恢复")
        self.post_message(NodesUpdated(self_node, peers))

    def on_nodes_updated(self, message: NodesUpdated) -> None:
        self._self_node = message.self_node
        self._peers = message.peers
        new_view = _cluster_snapshot(self._peers)
        self._cluster_diff = (
            _cluster_delta(new_view, self._cluster_view)
            if self._cluster_view is not None
            else None
        )
        self._cluster_view = new_view
        self._rewrite_table()

    # ------------------------------------------------------------------
    # 表格重写与选择
    # ------------------------------------------------------------------

    @property
    def _table(self) -> DataTable[str]:
        return self.query_one("#nodes-table", DataTable)

    @property
    def selected_node_id(self) -> str | None:
        index = self._table.cursor_row
        if 0 <= index < len(self._row_ids):
            return self._row_ids[index]
        return None

    def _selected_node(self) -> tuple[dict[str, Any], bool] | None:
        node_id = self.selected_node_id
        if node_id is None:
            return None
        if self._self_node is not None and str(
            self._self_node.get("node_id") or "—"
        ) == node_id:
            return self._self_node, True
        for peer in self._peers:
            if str(peer.get("node_id") or "—") == node_id:
                return peer, False
        return None

    def _rewrite_table(self) -> None:
        old_ids = self._row_ids
        selected = self.selected_node_id
        raw_nodes: list[tuple[dict[str, Any], bool]] = []
        if self._self_node is not None:
            raw_nodes.append((self._self_node, True))
        raw_nodes.extend(
            (peer, False)
            for peer in sorted(
                self._peers, key=lambda item: str(item.get("node_id") or "")
            )
        )
        rows = [NodeRow.from_node(node, is_self=is_self) for node, is_self in raw_nodes]
        self._row_ids = [row.node_id for row in rows]
        table = self._table
        table.clear()
        for row in rows:
            table.add_row(*row.cells(), key=row.node_id)
        if self._row_ids:
            table.move_cursor(
                row=compute_anchor_index(old_ids, self._row_ids, selected)
            )
        empty = self.query_one("#nodes-empty", Static)
        if rows:
            empty.display = False
        else:
            empty.display = True
            empty.styles.height = "1fr"
            empty.update("[dim]无节点数据 —— r 刷新 · 确认服务端已启动[/dim]")
        self._render_header()

    def _render_header(self) -> None:
        self_node = self._self_node or {}
        node_id = str(self_node.get("node_id") or "—")
        state = "unknown"
        if self_node:
            state = "draining" if self_node.get("draining") else "ready"
        tasks = self_node.get("tasks")
        task_count = len(tasks) if isinstance(tasks, list) else 0
        deferred_count = (
            sum(
                1
                for item in tasks
                if isinstance(item, dict) and item.get("reason")
            )
            if isinstance(tasks, list)
            else 0
        )
        view = self._cluster_view or _cluster_snapshot(self._peers)
        delta = ""
        if self._cluster_diff is not None and any(self._cluster_diff):
            joined, left, changed = self._cluster_diff
            delta = f"  ·  Δ+{joined}/-{left}/~{changed}"

        auth_part = "· ●signed" if self._tui.auth_key else ""
        self.query_one("#nodes-header", Static).update(
            f"self {node_id}  ·  {state}  ·  peers online {len(view)}"
            f"  ·  draining {sum(1 for p in view.values() if p.get('draining'))}  ·  "
            f"tasks {task_count}  ·  deferred {deferred_count}  ·  concurrency "
            f"{self_node.get('max_concurrent_tasks', '?')}{delta}\n"
            f"{self._tui.base_url}  ·  {self._tui.refresh_s:.1f}s⟳ {auth_part}"
        )

    # ------------------------------------------------------------------
    # 键位动作
    # ------------------------------------------------------------------

    def action_node_detail(self) -> None:
        selected = self._selected_node()
        if selected is None:
            self._tui.notify("没有可查看的节点", severity="warning")
            return
        node, is_self = selected
        self._tui.push_screen(NodeDetailModal(node, is_self=is_self))

    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        if event.data_table.id == "nodes-table":
            self.action_node_detail()

    def action_toggle_drain(self) -> None:
        selected = self._selected_node()
        if selected is None:
            self._tui.notify("没有可操作的节点", severity="warning")
            return
        node, is_self = selected
        if not is_self:
            self._tui.notify(
                "只能排空/恢复本节点；远端 peer 无控制面", severity="warning"
            )
            return
        node_id = str(node.get("node_id") or "—")
        target = not bool(node.get("draining"))
        self._tui.push_screen(
            DrainConfirmModal(node_id, draining=target),
            lambda confirmed, draining=target: self._handle_drain_answer(
                draining, confirmed
            ),
        )

    def _handle_drain_answer(self, draining: bool, confirmed: bool | None) -> None:
        if not confirmed:
            return
        self.run_worker(
            self._do_drain(draining),
            group="node-drain",
            exclusive=True,
            exit_on_error=False,
        )

    async def _do_drain(self, draining: bool) -> None:
        try:
            self._self_node = await self._tui.run_in_thread(
                lambda: self._tui.client.set_draining(draining)
            )
        except Exception as exc:  # worker 边界：记录并上报
            action = "排空" if draining else "恢复"
            self.log(f"{action}本节点 failed: {exc}")
            self._tui.notify(f"{action}失败：{exc}", severity="error")
            return
        self._rewrite_table()
        self._tui.notify(
            f"本节点已{'排空' if draining else '恢复'}", severity="warning"
        )

    def action_go_back(self) -> None:
        self._tui.pop_nodes()

    # ------------------------------------------------------------------
    # 滚动（作用于焦点组件）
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
