"""同步/异步入口的唯一适配层。

用户只按声明与上下文使用 API：``async def`` 返回可等待对象，``def`` 返回结果；
同名入口在 async 上下文返回协程、在同步上下文直接返回结果。:func:`context_dual`
只做判定与分派，不创建线程或事件循环；:func:`run_coro_as_sync` 是同步包装复用
异步实现的唯一桥接点。
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import threading
from collections.abc import Awaitable, Callable, Coroutine
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from functools import wraps
from typing import Any, ParamSpec, TypeVar

P = ParamSpec("P")
R = TypeVar("R")

_logger = logging.getLogger("actant.async_dispatch")


def is_async_fn(func: Any) -> bool:
    """函数是否返回协程。

    覆盖原生 ``async def``、``functools.partial`` 包裹的协程函数，以及
    ``__wrapped__`` 链。这是全仓唯一的异步函数判定实现。
    """
    if asyncio.iscoroutinefunction(func):
        return True
    unwrapped = inspect.unwrap(func) if hasattr(func, "__wrapped__") else func
    if unwrapped is not func and asyncio.iscoroutinefunction(unwrapped):
        return True
    if isinstance(func, functools.partial):
        return asyncio.iscoroutinefunction(func.func)
    return False


def in_async_context() -> bool:
    """当前线程是否已有运行中的 asyncio 事件循环。"""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


def context_dual(
    sync_impl: Callable[P, R],
    async_impl: Callable[P, Awaitable[R]],
    *,
    name: str | None = None,
) -> Callable[P, Any]:
    """把同步/异步两份实现装配成按上下文自适应的单一入口。

    - async 上下文：调用 ``async_impl`` 并返回协程（调用方 ``await``）；
    - 同步上下文：调用 ``sync_impl`` 并直接返回结果。

    ``name`` 用于覆盖 ``functools.wraps`` 从实现函数继承的私有名。本函数不创建
    线程或事件循环。
    """

    @wraps(sync_impl)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
        if in_async_context():
            return async_impl(*args, **kwargs)
        return sync_impl(*args, **kwargs)

    if name is not None:
        wrapper.__name__ = name
        wrapper.__qualname__ = name
    return wrapper


def run_coro_as_sync(coro: Coroutine[Any, Any, R]) -> R:
    """在同步上下文中把协程执行到完成，返回结果或抛出协程的异常。

    当前线程没有运行中的 event loop 时，用一次性 loop 直接执行；已有运行中的
    loop 时（如在 async 代码中调用同步入口），嵌套 ``run_until_complete`` 会报错，
    改在专用线程上执行，避免冻结调用方的 loop。
    """
    if in_async_context():
        return _run_coro_in_new_thread(coro)

    loop = asyncio.new_event_loop()
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="actant-flow-body")
    loop.set_default_executor(executor)
    try:
        return loop.run_until_complete(coro)
    finally:
        cancel_pending_loop_tasks(loop)
        loop.run_until_complete(loop.shutdown_default_executor())
        loop.close()


def _run_coro_in_new_thread(coro: Coroutine[Any, Any, R]) -> R:
    """在专用线程的一次性 loop 中执行协程。

    线程默认不继承调用方 contextvars；这里显式捕获调用方上下文并在新线程中
    恢复，保证 ``ContextVar``（如 flow 上下文）与同线程执行语义一致。
    """
    result_box: list[R] = []
    error_box: list[BaseException] = []
    ctx = copy_context()

    def _runner() -> None:
        loop = asyncio.new_event_loop()
        executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="actant-flow-body"
        )
        loop.set_default_executor(executor)
        try:
            result_box.append(ctx.run(loop.run_until_complete, coro))
        except BaseException as exc:
            error_box.append(exc)
        finally:
            cancel_pending_loop_tasks(loop)
            loop.run_until_complete(loop.shutdown_default_executor())
            loop.close()

    thread = threading.Thread(target=_runner, name="actant-async-bridge", daemon=True)
    thread.start()
    thread.join()
    if error_box:
        raise error_box[0]
    return result_box[0]


def cancel_pending_loop_tasks(loop: asyncio.AbstractEventLoop) -> None:
    """取消 loop 中遗留的 pending 任务，避免关闭/复用时产生告警。

    清理失败不改变原协程的结果或异常，故只记 debug 日志。worker 侧复用 loop
    与调用方线程桥接两个场景共用本实现。
    """
    try:
        pending = asyncio.all_tasks(loop)
        for task in pending:
            task.cancel()
        if pending:
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
    except Exception:
        _logger.debug("async_dispatch: pending task cleanup raised", exc_info=True)
