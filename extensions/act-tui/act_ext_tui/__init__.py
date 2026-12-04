"""act-ext-tui：Actant 终端控制台（vim 风格 TUI 客户端）。

纯 ``act-service`` 协议 v1 消费者：只经 HTTP/SSE 与服务端交互，不依赖
``actant`` 进程内 API。入口见 :mod:`act_ext_tui.__main__`，界面装配见
:class:`act_ext_tui.app.ActTuiApp`。
"""

from __future__ import annotations

from act_ext_tui.app import ActTuiApp

__all__ = ["ActTuiApp", "__version__"]

__version__ = "0.2.0"
