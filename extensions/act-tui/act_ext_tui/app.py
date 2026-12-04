"""应用装配：屏幕栈、全局键位、jumplist、客户端生命周期。"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, ClassVar, TypeVar

from textual.app import App
from textual.binding import Binding, BindingType
from textual.command import Provider
from textual.screen import Screen
from textual.widgets import DataTable

from act_ext_tui.client import FleetClient

__all__ = ["ActTuiApp"]

_T = TypeVar("_T")


class VimKeysMixin(Screen[None]):
    """``j``/``k`` 在焦点组件上等价方向键（DataTable 移光标，其余滚动）。

    以 Screen 级绑定下发：App 级字符绑定在模态场景不会被路由，
    Screen 级优先级更明确。
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        Binding("j", "j", "下移", show=False),
        Binding("k", "k", "上移", show=False),
    ]

    def action_j(self) -> None:
        _vim_move(self.focused, down=True)

    def action_k(self) -> None:
        _vim_move(self.focused, down=False)


def _fleet_commands_provider() -> type[Provider]:
    """面板 Provider 工厂；延迟导入避免 app ↔ screens 循环。"""
    from act_ext_tui._commands import FleetCommands

    return FleetCommands


def _vim_move(focused: Any, *, down: bool) -> None:
    """焦点组件的 vim 移动：DataTable 移光标，其余可滚动组件滚动。

    DataTable 光标移动用显式 ``move_cursor``：``action_cursor_down`` 的
    ``cursor_coordinate`` 赋值路径在 pilot 环境下静默无效。
    """
    if isinstance(focused, DataTable):
        if focused.row_count:
            focused.move_cursor(
                row=min(focused.cursor_row + 1, focused.row_count - 1)
                if down
                else max(focused.cursor_row - 1, 0)
            )
    elif focused is not None:
        if down:
            focused.scroll_down()
        else:
            focused.scroll_up()


class _JumpList:
    """buffer 跳转历史（vim jumplist 语义）。

    位置条目为 ``("list", None)`` 或 ``("detail", workflow_id)``；手动导航
    （visit）截断前进历史，Ctrl-o / Ctrl-i 只移动位置不产生新条目。
    """

    def __init__(self) -> None:
        self._entries: list[tuple[str, str | None]] = [("list", None)]
        self._pos = 0

    def visit(self, location: tuple[str, str | None]) -> None:
        if self._entries[self._pos] == location:
            return
        del self._entries[self._pos + 1 :]
        self._entries.append(location)
        self._pos = len(self._entries) - 1

    def back(self) -> tuple[str, str | None] | None:
        if self._pos <= 0:
            return None
        self._pos -= 1
        return self._entries[self._pos]

    def forward(self) -> tuple[str, str | None] | None:
        if self._pos >= len(self._entries) - 1:
            return None
        self._pos += 1
        return self._entries[self._pos]


class ActTuiApp(App[None]):
    """act-tui 主应用。TITLE 用作终端窗口标题（不渲染进画面）。"""

    TITLE = "act-tui"

    COMMANDS: ClassVar[set[type[Provider] | Callable[[], type[Provider]]]] = {
        _fleet_commands_provider
    }

    CSS = """
    #fleet-header, #detail-header, #nodes-header {
        height: auto;
        padding: 0 1;
        background: $surface;
        border-bottom: solid $primary;
    }
    #filter-input { display: none; }
    #journal-search-input { display: none; }
    #help-dialog, #confirm-dialog, #waitpoint-dialog {
        width: 70%;
        max-width: 90%;
        height: auto;
        margin: 2 4;
        padding: 1 2;
        background: $surface;
        border: round $primary;
    }
    #node-dialog {
        width: 85%;
        max-width: 95%;
        height: auto;
        margin: 2 4;
        padding: 1 2;
        background: $surface;
        border: round $primary;
    }
    /* Static 的 auto 宽度对 rich renderable 测量为 0，需显式撑满容器 */
    #help-text, #waitpoint-text, #confirm-text, #node-text,
    #node-tasks, #node-tasks-title, #node-tasks-empty { width: 100%; }
    #node-tasks-title { margin-top: 1; }
    #node-hint { color: $text-muted; }
    #confirm-buttons { height: auto; padding: 1 0; }
    #confirm-buttons Button { margin: 0 1; }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        Binding("q", "quit", "退出"),
        Binding("question_mark", "help", "帮助"),
        Binding("ctrl+o", "jump_back", "后退", show=False),
        Binding("ctrl+i", "jump_forward", "前进", show=False),
    ]

    def __init__(
        self,
        base_url: str,
        *,
        refresh_s: float = 2.0,
        include_archived: bool = False,
        auth_key: str | None = None,
    ) -> None:
        super().__init__()
        if not base_url:
            raise ValueError("base_url must not be empty")
        self.base_url = base_url
        self.refresh_s = refresh_s
        self.include_archived = include_archived
        self.auth_key = auth_key
        self.client = FleetClient(base_url, auth_key=auth_key)
        self.jumplist = _JumpList()

    def get_default_screen(self) -> Screen[None]:
        # 延迟导入打破循环：screens 顶部需要 ActTuiApp 做 isinstance 判型。
        from act_ext_tui.screens.workflows import WorkflowsScreen

        return WorkflowsScreen(
            refresh_s=self.refresh_s, include_archived=self.include_archived
        )

    # ------------------------------------------------------------------
    # 导航
    # ------------------------------------------------------------------

    def open_workflow_detail(self, workflow_id: str) -> None:
        """进入详情屏；jumplist 记录一次手动导航。"""
        from act_ext_tui.screens.detail import DetailScreen

        self.jumplist.visit(("detail", workflow_id))
        self.push_screen(DetailScreen(workflow_id))

    def pop_workflow_detail(self) -> None:
        """返回列表屏；jumplist 记录一次手动导航。"""
        self.jumplist.visit(("list", None))
        self.pop_screen()

    def open_nodes(self) -> None:
        """进入集群节点屏；jumplist 记录一次手动导航。"""
        from act_ext_tui.screens.nodes import NodesScreen

        self.jumplist.visit(("nodes", None))
        self.push_screen(NodesScreen())

    def pop_nodes(self) -> None:
        """从节点屏返回列表；jumplist 记录一次手动导航。"""
        self.jumplist.visit(("list", None))
        self.pop_screen()

    def action_jump_back(self) -> None:
        location = self.jumplist.back()
        if location is not None:
            self._navigate(location)

    def action_jump_forward(self) -> None:
        location = self.jumplist.forward()
        if location is not None:
            self._navigate(location)

    def _navigate(self, location: tuple[str, str | None]) -> None:
        from act_ext_tui.screens.detail import DetailScreen
        from act_ext_tui.screens.nodes import NodesScreen
        from act_ext_tui.screens.workflows import WorkflowsScreen

        kind, workflow_id = location
        current = self.screen
        # 模态（帮助 / 确认 / 提交）不参与 jumplist 导航：先把模态关掉再走，
        # 否则目标屏压在模态之上，模态被卡在栈中要多次返回才能清掉。
        if not isinstance(current, (WorkflowsScreen, DetailScreen, NodesScreen)):
            self.pop_screen()
            current = self.screen
        if kind == "nodes":
            if not isinstance(current, NodesScreen):
                self.push_screen(NodesScreen())
            return
        if kind == "detail" and workflow_id is not None:
            if isinstance(current, DetailScreen):
                if current.workflow_id != workflow_id:
                    self.pop_screen()
                    self.push_screen(DetailScreen(workflow_id))
                return
            self.push_screen(DetailScreen(workflow_id))
            return
        if isinstance(current, (DetailScreen, NodesScreen)):
            self.pop_screen()
        # 列表屏在屏幕栈中保活，光标位置原样保留，只需触发一次数据刷新。
        if isinstance(self.screen, WorkflowsScreen):
            self.screen.refresh_now()

    # ------------------------------------------------------------------
    # 全局动作与线程切换出口
    # ------------------------------------------------------------------

    def action_help(self) -> None:
        from act_ext_tui.screens.modals import HelpModal

        self.push_screen(HelpModal())

    async def run_in_thread(self, func: Callable[[], _T]) -> _T:
        """在默认线程池执行同步调用；屏幕层 worker 统一经它切换线程。"""
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, func)
