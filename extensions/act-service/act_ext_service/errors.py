"""客户端可见的错误类型。

TUI 等纯协议消费者从这里取错误类型，避免直接依赖核心包的异常模块。
"""

from __future__ import annotations

from actant.exceptions import ActantError, NotFoundError, SerializationError

__all__ = ["ActantError", "NotFoundError", "SerializationError"]
