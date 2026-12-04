"""当前线程的活跃 Runtime 上下文。

独立于 ``runtime`` 模块，使低层原语（如 ``tasks.ref``）无需导入整个
``Runtime`` 实现即可解析上下文；``Runtime`` 与 ``context`` 之间不存在
循环依赖。
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from actant.exceptions import InvalidStateError

if TYPE_CHECKING:
    from actant._internal.runtime import Runtime

#: 每线程独立的活跃 Runtime。任务在 worker 子进程执行，不共享本局部；
#: 父进程侧结果回调与生命周期事件发布经 ``use_runtime(rt)`` 显式注入。
_runtime_local = threading.local()


def get_current_runtime() -> Runtime | None:
    """返回当前线程的活跃 Runtime，无则返回 ``None``。

    仅查询 ``threading.local``；子线程需通过 ``use_runtime(rt)`` 显式继承。
    """
    return getattr(_runtime_local, "runtime", None)


def _require_runtime(op: str) -> Runtime:
    """取当前线程绑定的 Runtime；缺失时抛 ``InvalidStateError``。

    ``op`` 为调用点描述（如 ``"task.submit"``），统一拼入错误文案。
    """
    runtime = get_current_runtime()
    if runtime is None:
        raise InvalidStateError(
            f"{op}: no active Runtime; wrap your code in `with actant.Runtime() as rt:`"
        )
    return runtime


def _set_current_runtime(rt: Runtime | None) -> None:
    """把当前线程的活跃 Runtime 绑定为 ``rt``，**不恢复旧值**。

    供异步驱动使用：其 event loop 线程在生命周期内固定服务一个 Runtime，
    绑定一次即可覆盖该线程上的全部协程。需要成对恢复的场景请用
    :func:`use_runtime`。
    """
    _runtime_local.runtime = rt


@contextmanager
def use_runtime(rt: Runtime) -> Iterator[None]:
    """临时切换当前线程的活跃 Runtime，退出时恢复旧值。"""
    prev = getattr(_runtime_local, "runtime", None)
    _runtime_local.runtime = rt
    try:
        yield
    finally:
        _runtime_local.runtime = prev


__all__ = [
    "_require_runtime",
    "_runtime_local",
    "_set_current_runtime",
    "get_current_runtime",
    "use_runtime",
]
