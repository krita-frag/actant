"""Ctrl+P 命令面板的命令集：按当前屏上下文收集动作。

`:class:`VimKeysMixin`` 等键位与面板共享同一动作入口（screen 的
``action_*`` 方法），单一事实源；面板提供模糊搜索入口，键位服务 vim 党。
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

from textual.command import DiscoveryHit, Hit, Hits, Provider
from textual.screen import Screen

from act_ext_tui.app import ActTuiApp
from act_ext_tui.screens.detail import DetailScreen
from act_ext_tui.screens.nodes import NodesScreen
from act_ext_tui.screens.workflows import WorkflowsScreen

__all__ = ["FleetCommands"]


@dataclass(frozen=True)
class _Command:
    title: str
    help: str
    runnable: Callable[[], Any]


def _collect_commands(origin: Screen[Any], app: ActTuiApp) -> list[_Command]:
    commands: list[_Command] = [_Command("帮助：键位总览", "呼出键位帮助层", app.action_help)]
    # 合并系统命令（主题切换等内建项）：子类覆盖 COMMANDS 后默认 Provider 不再挂载。
    for system_command in app.get_system_commands(origin):
        if system_command.discover:
            commands.append(
                _Command(
                    f"系统：{system_command.title}",
                    system_command.help,
                    system_command.callback,
                )
            )
    # 上下文取发起面板的 screen（Provider 构造时由框架传入）；palette 打开后
    # app.screen 已是 CommandPalette 自身，不能再用。
    screen = origin
    if isinstance(screen, WorkflowsScreen):
        commands += [
            _Command("列表：切换归档视图（含终态）", "include_archived 切换", screen.action_toggle_archived),
            _Command("列表：循环排序键", "severity → flow → id → duration → updated", screen.action_cycle_sort),
            _Command("列表：提交工作流", "选已登记定义 + JSON 参数", screen.action_submit_flow),
            _Command("列表：集群节点", "本节点快照与在线 peer", screen.action_open_nodes),
            _Command("列表：立即刷新", "重拉舰队状态", screen.refresh_now),
        ]
    elif isinstance(screen, NodesScreen):
        commands += [
            _Command("节点：刷新", "重拉集群视图", screen.action_refresh_now),
            _Command("节点：详情", "选中节点的身份/状态/容量/地址/在途任务", screen.action_node_detail),
            _Command("节点：排空/恢复本节点", "确认后切换 draining", screen.action_toggle_drain),
        ]
    elif isinstance(screen, DetailScreen):
        commands += [
            _Command("详情：等待点面板", "列出 journal 中发现的等待点", screen.action_wait_points),
            _Command("详情：递交信号", "选等待点 key + payload 唤醒", screen.action_signal_flow),
            _Command("详情：取消工作流", "确认后递交取消", screen.action_cancel_flow),
            _Command("详情：导出 journal", "写 JSON 文件到当前目录", screen.action_export_journal),
            _Command("详情：重新加载", "重拉 journal 与状态", screen.action_reload),
            _Command("详情：切到 Journal", "tab 1", lambda: screen.action_tab("1")),
            _Command("详情：切到 Tasks", "tab 2", lambda: screen.action_tab("2")),
            _Command("详情：切到 Result", "tab 3", lambda: screen.action_tab("3")),
            _Command("详情：切到 Raw", "tab 4", lambda: screen.action_tab("4")),
            _Command("详情：切到 Timeline", "时间线视图，tab 5", lambda: screen.action_tab("5")),
            _Command("详情：搜索 journal", "子串过滤 journal 行", screen.action_search_journal),
        ]
    return commands


class FleetCommands(Provider):
    """Ctrl+P 面板 Provider：模糊搜索当前屏可用的动作。"""

    async def discover(self) -> AsyncIterator[DiscoveryHit]:
        app = self.app
        if isinstance(app, ActTuiApp):
            for command in _collect_commands(self.screen, app):
                yield DiscoveryHit(command.title, command.runnable, help=command.help)

    async def search(self, query: str) -> Hits:
        app = self.app
        if not isinstance(app, ActTuiApp):
            return
        matcher = self.matcher(query)
        for command in _collect_commands(self.screen, app):
            score = matcher.match(command.title)
            if score > 0:
                yield Hit(
                    score,
                    matcher.highlight(command.title),
                    command.runnable,
                    help=command.help,
                )
