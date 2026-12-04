"""模态屏：帮助、取消确认、等待点面板、信号递交。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, ClassVar

from act_ext_service.definitions import DefinitionRef
from rich.table import Table as RichTable
from textual.app import ComposeResult
from textual.binding import BindingType
from textual.containers import Vertical
from textual.screen import ModalScreen
from textual.widgets import Button, DataTable, Input, Label, Static

from act_ext_tui.app import VimKeysMixin
from act_ext_tui.model import cluster_node_rows, decode_signal_payload, parse_submit_args

__all__ = [
    "CancelConfirmModal",
    "DrainConfirmModal",
    "HelpModal",
    "NodeDetailModal",
    "SignalModal",
    "SubmitModal",
    "WaitPointsModal",
]

_HELP_ROWS: list[tuple[str, str]] = [
    ("j / k / g / G / Ctrl-d / Ctrl-u", "移动 / 置顶底 / 翻页"),
    ("⏎", "进入详情 · 节点屏：节点详情"),
    ("q / escape", "退出 / 返回上一屏"),
    ("/", "过滤列表 · 详情页搜索 journal（escape 恢复全量）"),
    ("s", "循环排序键：severity → flow → id → duration → updated"),
    ("a", "切换 include_archived"),
    ("N", "集群节点屏：本节点 + 在线 peer"),
    ("r", "立即刷新"),
    ("d", "列表/详情：取消工作流 · 节点屏：排空/恢复本节点（需确认）"),
    ("x", "跳到首个 Failed 行并显示错误"),
    ("w", "列表：watch/取消 watch（终态通知+铃声）· 详情：等待点面板"),
    ("e", "导出 journal 到当前目录（详情页）"),
    ("o", "提交工作流：选已登记定义 + JSON 参数（列表页）"),
    ("R", "按原 invocation 重跑选中工作流（列表页）"),
    ("s", "递交等待点信号（详情页，payload 支持明文或 base64: 前缀）"),
    ("1-5", "切换详情 tab：Journal / Tasks / Result / Raw / Timeline"),
    ("Ctrl-o / Ctrl-i", "jumplist 后退 / 前进"),
    ("?", "本帮助"),
]


class HelpModal(ModalScreen[None]):
    """键位帮助层。"""

    DEFAULT_CSS = """
    ModalScreen { background: $background 85%; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        ("escape", "dismiss_modal", "关闭"),
        ("q", "dismiss_modal", "关闭"),
    ]

    def compose(self) -> ComposeResult:
        table = RichTable(show_header=False, box=None, padding=(0, 2))
        for key, description in _HELP_ROWS:
            table.add_row(f"[b]{key}[/b]", description)
        with Vertical(id="help-dialog"):
            yield Static(table, id="help-text")

    def action_dismiss_modal(self) -> None:
        self.dismiss(None)


class CancelConfirmModal(ModalScreen[bool]):
    """取消工作流前的确认模态；``dismiss(True)`` 表示确认。"""

    DEFAULT_CSS = """
    ModalScreen { background: $background 85%; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        ("y", "confirm", "确认取消"),
        ("n", "abort", "再想想"),
        ("escape", "abort", "再想想"),
    ]

    def __init__(self, workflow_id: str) -> None:
        super().__init__()
        self._workflow_id = workflow_id

    def compose(self) -> ComposeResult:
        with Vertical(id="confirm-dialog"):
            yield Static(
                f"取消工作流 [b]{self._workflow_id}[/b]？该操作不可撤销。",
                id="confirm-text",
            )
            with Static(id="confirm-buttons"):
                yield Button("确认取消 (y)", variant="error", id="confirm-yes")
                yield Button("再想想 (n)", variant="default", id="confirm-no")

    def on_button_pressed(self, event: Button.Pressed) -> None:
        self.dismiss(event.button.id == "confirm-yes")

    def action_confirm(self) -> None:
        self.dismiss(True)

    def action_abort(self) -> None:
        self.dismiss(False)


class DrainConfirmModal(ModalScreen[bool]):
    """排空/恢复本节点的确认模态；``dismiss(True)`` 表示确认。"""

    DEFAULT_CSS = """
    ModalScreen { background: $background 85%; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        ("y", "confirm", "确认"),
        ("n", "abort", "再想想"),
        ("escape", "abort", "再想想"),
    ]

    def __init__(self, node_id: str, *, draining: bool) -> None:
        super().__init__()
        self._node_id = node_id
        self._draining = draining

    def compose(self) -> ComposeResult:
        action = "排空" if self._draining else "恢复"
        effect = (
            "排空后停止接纳新任务，在途任务继续完成。"
            if self._draining
            else "恢复后重新参与路由与新任务接纳。"
        )
        with Vertical(id="confirm-dialog"):
            yield Static(
                f"{action}本节点 [b]{self._node_id}[/b]？{effect}",
                id="confirm-text",
            )
            with Static(id="confirm-buttons"):
                yield Button(
                    f"确认{action} (y)", variant="warning", id="drain-yes"
                )
                yield Button("再想想 (n)", variant="default", id="drain-no")

    def on_button_pressed(self, event: Button.Pressed) -> None:
        self.dismiss(event.button.id == "drain-yes")

    def action_confirm(self) -> None:
        self.dismiss(True)

    def action_abort(self) -> None:
        self.dismiss(False)


class NodeDetailModal(ModalScreen[None]):
    """集群节点详情：身份、状态、容量、地址与本节点在途任务。"""

    DEFAULT_CSS = """
    ModalScreen { background: $background 85%; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        ("escape", "close", "关闭"),
        ("q", "close", "关闭"),
    ]

    def __init__(self, node: dict[str, Any], *, is_self: bool) -> None:
        super().__init__()
        self._is_self = is_self
        self._rows = cluster_node_rows(node, is_self=is_self)
        raw_tasks = node.get("tasks")
        self._tasks = (
            [item for item in raw_tasks if isinstance(item, dict)]
            if isinstance(raw_tasks, list)
            else []
        )

    def compose(self) -> ComposeResult:
        table = RichTable(show_header=False, box=None, padding=(0, 2))
        table.add_column("字段", style="bold")
        table.add_column("值")
        for label, value in self._rows:
            table.add_row(label, value)
        title = "本节点" if self._is_self else "Peer"
        node_id = dict(self._rows).get("node_id", "—")
        with Vertical(id="node-dialog"):
            yield Label(f"{title} {node_id}", id="node-title")
            yield Static(table, id="node-text")
            if self._is_self:
                deferred = sum(1 for task in self._tasks if task.get("reason"))
                yield Static(
                    f"在途任务 {len(self._tasks)} · 延后 {deferred}", id="node-tasks-title"
                )
                if self._tasks:
                    task_table = RichTable(show_header=True, box=None, padding=(0, 2))
                    task_table.add_column("task_id")
                    task_table.add_column("state")
                    task_table.add_column("attempt")
                    task_table.add_column("workflow")
                    task_table.add_column("why")
                    for task in self._tasks:
                        attempt = task.get("attempt")
                        reason = task.get("reason")
                        waited = task.get("waited_ms")
                        why = "—"
                        if reason:
                            why = str(reason)
                            if isinstance(waited, int):
                                why = f"{why} (waited {waited}ms)"
                        task_table.add_row(
                            str(task.get("task_id") or "—"),
                            str(task.get("name") or task.get("state") or "—"),
                            str(attempt) if isinstance(attempt, int) else "—",
                            str(task.get("workflow_id") or "—"),
                            why,
                        )
                    yield Static(task_table, id="node-tasks")
                else:
                    yield Static("（无在途任务）", id="node-tasks-empty")
            else:
                yield Static(
                    "远端 peer 无任务级读面（仅容量/slot 视图）",
                    id="node-tasks-empty",
                )
            yield Static("escape 关闭", id="node-hint")

    def action_close(self) -> None:
        self.dismiss(None)


class WaitPointsModal(ModalScreen[None]):
    """等待点面板：列出 journal 中发现的等待点与活跃状态。"""

    DEFAULT_CSS = """
    ModalScreen { background: $background 85%; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        ("escape", "dismiss_modal", "关闭"),
        ("q", "dismiss_modal", "关闭"),
    ]

    def __init__(self, wait_points: list[dict[str, str]]) -> None:
        super().__init__()
        self._wait_points = wait_points

    def compose(self) -> ComposeResult:
        table = RichTable(show_header=True, box=None, padding=(0, 2))
        table.add_column("key")
        table.add_column("状态")
        if not self._wait_points:
            table.add_row("—", "journal 中未发现等待点")
        for item in self._wait_points:
            active = bool(item.get("active"))
            style = "cyan" if active else "dim"
            label = "活跃（等待信号）" if active else "已解除"
            table.add_row(f"[{style}]{item.get('key', '')}[/{style}]", label)
        with Vertical(id="waitpoint-dialog"):
            yield Static(table, id="waitpoint-text")

    def action_dismiss_modal(self) -> None:
        self.dismiss(None)


class SignalModal(VimKeysMixin, ModalScreen[None]):
    """信号递交模态：选等待点 key、填 payload，递交动作经回调交宿主执行。

    只有一个候选 key 时自动选中并直接聚焦 payload 输入（最小敲击路径）；
    信号是闭锁语义，向已解除的 key 递交会入缓冲，因此列表同时展示已解除项。
    """

    DEFAULT_CSS = """
    ModalScreen { background: $background 85%; }
    #signal-dialog { width: 70%; max-width: 90%; height: auto; }
    #signal-keys { height: auto; max-height: 10; margin-bottom: 1; }
    #signal-payload { width: 100%; }
    #signal-hint { color: $text-muted; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        ("escape", "abort", "关闭"),
    ]

    def __init__(
        self,
        workflow_id: str,
        wait_points: list[dict[str, str]],
        on_submit: Callable[[str, bytes], None],
    ) -> None:
        super().__init__()
        self._workflow_id = workflow_id
        self._wait_points = wait_points
        self._on_submit = on_submit
        self._selected_key: str | None = None

    def compose(self) -> ComposeResult:
        table: DataTable[str] = DataTable(
            cursor_type="row", id="signal-keys", zebra_stripes=True
        )
        table.add_columns("key", "状态", "condition")
        for item in self._wait_points:
            active = bool(item.get("active"))
            label = "活跃（等待信号）" if active else "已解除（递交将入缓冲）"
            table.add_row(item.get("key", ""), label, "", key=item.get("key", ""))
        with Vertical(id="signal-dialog"):
            yield Label(f"递交信号 → {self._workflow_id}", id="signal-title")
            yield table
            yield Input(
                placeholder="payload：明文或 base64:…（⏎ 递交）",
                id="signal-payload",
            )
            yield Static("⏎ 递交 · escape 关闭", id="signal-hint")

    def on_mount(self) -> None:
        keys = [item.get("key", "") for item in self._wait_points]
        if len(keys) == 1 and keys[0]:
            self._selected_key = keys[0]
            self.query_one("#signal-payload", Input).focus()
        elif keys:
            self.query_one("#signal-keys", DataTable).focus()

    def _focus_payload_with_key(self, key: str) -> None:
        self._selected_key = key
        payload = self.query_one("#signal-payload", Input)
        payload.placeholder = f"payload → {key}：明文或 base64:…（⏎ 递交）"
        payload.focus()

    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        key = event.row_key.value
        if key:
            self._focus_payload_with_key(key)

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id != "signal-payload":
            return
        if not self._selected_key:
            self.app.notify("先用 ⏎ 选定等待点 key", severity="warning")
            return
        try:
            payload = decode_signal_payload(event.value)
        except ValueError as exc:
            self.app.notify(f"payload 解码失败：{exc}", severity="error")
            return
        self.dismiss(None)
        self._on_submit(self._selected_key, payload)

    def action_abort(self) -> None:
        self.dismiss(None)

class SubmitModal(VimKeysMixin, ModalScreen[None]):
    """远端提交模态：选宿主已登记定义，JSON 参数递交（无需本地导入 flow 代码）。

    参数语义见 :func:`act_ext_tui.model.parse_submit_args`；解析失败就地
    呈报，模态不关闭。递交动作经回调交宿主启动 worker。
    """

    DEFAULT_CSS = """
    ModalScreen { background: $background 85%; }
    #submit-dialog { width: 85%; max-width: 95%; height: auto; }
    #submit-defs { height: auto; max-height: 12; margin-bottom: 1; }
    #submit-args { width: 100%; }
    #submit-hint { color: $text-muted; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        ("escape", "abort", "关闭"),
    ]

    def __init__(
        self,
        refs: list[DefinitionRef],
        on_submit: Callable[[DefinitionRef, tuple[Any, ...], dict[str, Any]], None],
    ) -> None:
        super().__init__()
        self._refs = refs
        self._on_submit = on_submit
        self._selected_ref: DefinitionRef | None = None

    def compose(self) -> ComposeResult:
        table: DataTable[str] = DataTable(
            cursor_type="row", id="submit-defs", zebra_stripes=True
        )
        table.add_columns("name", "version", "hash")
        for ref in self._refs:
            table.add_row(ref.name, str(ref.version), ref.hash[:12], key=ref.name)
        with Vertical(id="submit-dialog"):
            yield Label("提交工作流", id="submit-title")
            yield table
            yield Input(
                placeholder='args：[1, "x"] 位置参 · {"k": 1} 关键字参 · 3 单参 · 空=无参（⏎ 递交）',
                id="submit-args",
            )
            yield Static("⏎ 递交 · escape 关闭", id="submit-hint")

    def on_mount(self) -> None:
        if len(self._refs) == 1:
            self._selected_ref = self._refs[0]
            self.query_one("#submit-args", Input).focus()
        elif self._refs:
            self.query_one("#submit-defs", DataTable).focus()

    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        ref = next((item for item in self._refs if item.name == event.row_key.value), None)
        if ref is None:
            return
        self._selected_ref = ref
        args_input = self.query_one("#submit-args", Input)
        args_input.placeholder = f"args → {ref.name}@{ref.version}：⏎ 递交"
        args_input.focus()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id != "submit-args":
            return
        ref = self._selected_ref
        if ref is None:
            self.app.notify("先用 ⏎ 选定定义", severity="warning")
            return
        try:
            args, kwargs = parse_submit_args(event.value)
        except ValueError as exc:
            self.app.notify(f"参数不是合法 JSON：{exc}", severity="error")
            return
        self.dismiss(None)
        self._on_submit(ref, args, kwargs)

    def action_abort(self) -> None:
        self.dismiss(None)
