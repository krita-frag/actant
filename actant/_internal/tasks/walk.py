"""参数树遍历：list / tuple / dict 的递归规则只在这里维护。

依赖收集、Ref 物化、worker 解包与异步参数解析共用同一套容器规则；
叶子节点的语义由调用方通过 ``leaf`` 注入。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any


def walk_args(value: Any, leaf: Callable[[Any], Any]) -> Any:
    """同步遍历参数树；叶子交给 ``leaf`` 转换。"""
    if isinstance(value, list):
        return [walk_args(item, leaf) for item in value]
    if isinstance(value, tuple):
        return tuple(walk_args(item, leaf) for item in value)
    if isinstance(value, dict):
        return {key: walk_args(item, leaf) for key, item in value.items()}
    return leaf(value)


async def walk_args_async(
    value: Any,
    leaf: Callable[[Any], Awaitable[Any]],
) -> Any:
    """异步遍历参数树；叶子交给 ``leaf`` 异步转换。"""
    if isinstance(value, list):
        return [await walk_args_async(item, leaf) for item in value]
    if isinstance(value, tuple):
        return tuple([await walk_args_async(item, leaf) for item in value])
    if isinstance(value, dict):
        return {
            key: await walk_args_async(item, leaf) for key, item in value.items()
        }
    return await leaf(value)
