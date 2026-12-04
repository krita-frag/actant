"""后台线程 → UI 的自定义消息。

Textual 的 ``post_message`` 线程安全，后台 worker/泵线程经它把结果投回
事件循环处理，避免在非 UI 线程触碰组件。
"""

from __future__ import annotations

from typing import Any

from textual.message import Message

from act_ext_tui.model import JournalLine, WorkflowRow

__all__ = [
    "FleetUpdated",
    "JournalAppended",
    "JournalEnded",
    "JournalLost",
    "NodesUpdated",
]


class FleetUpdated(Message):
    """列表刷新 worker 的整批结果。"""

    def __init__(self, rows: list[WorkflowRow]) -> None:
        super().__init__()
        self.rows = rows


class NodesUpdated(Message):
    """集群视图刷新 worker 的结果：本节点快照与在线 peer。"""

    def __init__(
        self, self_node: dict[str, Any], peers: list[dict[str, Any]]
    ) -> None:
        super().__init__()
        self.self_node = self_node
        self.peers = peers


class JournalAppended(Message):
    """journal 泵投递的增量事件。"""

    def __init__(self, lines: list[JournalLine]) -> None:
        super().__init__()
        self.lines = lines


class JournalEnded(Message):
    """工作流到达终态（含被淘汰），``final_state`` 为小写 type。"""

    def __init__(self, final_state: str) -> None:
        super().__init__()
        self.final_state = final_state


class JournalLost(Message):
    """SSE 流在重试耗尽后仍不可用。"""

    def __init__(self, reason: str) -> None:
        super().__init__()
        self.reason = reason
