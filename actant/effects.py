"""Effect 解释器：`ask` / `perform` / `perform_batch` / `emit`。

用户在 handler 中通过这些函数请求 capability。``ask`` / ``perform`` /
``perform_batch`` 按当前上下文自适应：同步上下文直接返回结果，async 上下文返回
协程供调用方 ``await``。``emit`` 没有异步形态：无论在哪种上下文都同步执行。

# 设计

- `ask(name, request)`：在 handler 链上逆序调用（后注册=高优先级），第一个返回非 `None` 的决定结果。
- `perform(name, request)`：调用最后注册的 handler（高优先级），结果直接返回。
- `perform_batch(items)`：批量 `perform`，结果顺序与输入一致；单个失败不中断批量，
  失败项以异常实例留在对应位置。
- `emit(name, request)`：所有 handler 顺序执行，无返回值。

Handler 通过 `Runtime.layer(name, kind).chain(handler)` 注册。
"""

from __future__ import annotations

from typing import Any, Literal, NoReturn, cast

from actant._internal.context import _require_runtime
from actant._internal.dispatch import context_dual
from actant._internal.runtime import Runtime
from actant.capabilities import CapabilityMeta, EffectKind
from actant.exceptions import InternalError, InvalidStateError


def _resolve_meta(name: str) -> tuple[Runtime, CapabilityMeta]:
    """从当前 Runtime 解析 capability 元数据。"""
    runtime = _require_runtime(f"effect {name!r}")
    return runtime, runtime.capability_meta(name)


def _resolve_by_kind(name: str, kind: EffectKind, effect_name: str) -> Runtime:
    """解析 capability 元数据并校验 kind，返回其所属 Runtime。

    校验失败抛 ``InvalidStateError``；成功则返回 Runtime 供随后的 effect 分发。
    """
    runtime, meta = _resolve_meta(name)
    if meta.kind != kind:
        raise InvalidStateError(
            f"{effect_name}: capability {name!r} is {meta.kind!r}, not {kind!r}"
        )
    return runtime


def _resolve_and_record(name: str, kind: EffectKind, verb: str) -> Runtime:
    """解析 capability 并记录一次 effect 调用；同步/异步入口共用。"""
    runtime = _resolve_by_kind(name, kind, verb)
    runtime._record_effect(name, verb)
    return runtime


def _ask_sync(name: str, request: Any) -> Any | None:
    """决策型 effect：请求 capability，返回第一个非 `None` 的 handler 结果。

    同步上下文直接返回结果；async 上下文由 :func:`context_dual` 装配的入口
    返回协程，``await`` 后得到同一结果。

    Args:
        name: capability 名称（如自定义的 `"MyRouter"`）。
        request: 请求 payload（类型由 capability 定义）。

    Returns:
        第一个返回非 `None` 的 handler 的结果；若所有 handler 都返回 `None`，返回 `None`。

    Raises:
        InvalidStateError: 当前未在 Runtime 上下文中，或 capability kind 不匹配。
        KeyError: capability 未注册。
    """
    return _resolve_and_record(name, "ask", "ask")._dispatch_ask(name, request)


async def _ask_async(name: str, request: Any) -> Any | None:
    """:func:`_ask_sync` 的异步实现（handler 在 executor 中执行）。"""
    return await _resolve_and_record(name, "ask", "ask")._dispatch_ask_async(name, request)


def _perform_sync(name: str, request: Any) -> Any:
    """副作用型 effect：请求 capability，执行单 handler 并返回结果。

    同步上下文直接返回结果；async 上下文由 :func:`context_dual` 装配的入口
    返回协程，``await`` 后得到同一结果。

    Args:
        name: capability 名称。
        request: 请求 payload。

    Returns:
        handler 的返回值。

    Raises:
        InvalidStateError: 当前未在 Runtime 上下文中，或 capability kind 不匹配。
        KeyError: capability 未注册。
    """
    return _resolve_and_record(name, "perform", "perform")._dispatch_perform(name, request)


async def _perform_async(name: str, request: Any) -> Any:
    """:func:`_perform_sync` 的异步实现。"""
    return await _resolve_and_record(
        name, "perform", "perform"
    )._dispatch_perform_async(name, request)


def _validate_perform_batch(items: Any) -> None:
    """校验 ``perform_batch`` 入参（同步 / 异步后端共用）。"""
    if not isinstance(items, list):
        raise TypeError(
            f"perform_batch: items must be a list, got {type(items).__name__}"
        )
    # 参数校验先于 Runtime 解析：调用方在无上下文环境排查入参错误时，
    # InvalidStateError 会掩盖真正的 TypeError（docstring 承诺的契约）。
    for i, item in enumerate(items):
        if not (isinstance(item, tuple) and len(item) == 2):
            raise TypeError(
                f"perform_batch: items[{i}] must be a (name, request) tuple, "
                f"got {type(item).__name__}"
            )
        if not isinstance(item[0], str):
            raise TypeError(
                f"perform_batch: items[{i}][0] must be a str capability name, "
                f"got {type(item[0]).__name__}"
            )


def _perform_batch_sync(items: list[tuple[str, Any]]) -> list[Any]:
    """批量执行副作用型 effect，返回与输入等长的结果列表。

    同步上下文逐条执行；async 上下文由同一公开入口返回协程（Rust 批量快路径
    或并发逐条分发）。单个 perform 失败不中断批量——失败项在结果列表对应位置
    为异常实例。空列表是合法 no-op，直接返回 ``[]``，不要求活跃 Runtime。

    Args:
        items: ``(capability_name, request)`` 元组列表。

    Returns:
        结果列表，顺序与 ``items`` 一致；失败项为 ``Exception`` 实例。

    Raises:
        InvalidStateError: 当前未在 Runtime 上下文中（非空批次）。
        TypeError: ``items`` 不是 list，或元素不是二元组。
    """
    _validate_perform_batch(items)
    if not items:
        return []
    runtime = _require_runtime("perform_batch")
    runtime._record_effects([(name, "perform") for name, _ in items])
    # 批次内同 capability 复用一份 handler 快照：减少逐项取锁拷贝，并让整批
    # 看到一致的注册视图。
    snapshots: dict[str, Any] = {}
    for name, _ in items:
        if name not in snapshots:
            snapshots[name] = runtime._snapshot(name)
    results: list[Any] = []
    for name, request in items:
        try:
            results.append(
                runtime._dispatch_perform(name, request, handlers=snapshots[name])
            )
        except Exception as exc:
            results.append(exc)
    return results


async def _perform_batch_async(items: list[tuple[str, Any]]) -> list[Any]:
    """异步批量 perform：全内置条目走 Rust 批量路径，否则并发逐条分发。"""
    _validate_perform_batch(items)
    if not items:
        return []
    runtime = _require_runtime("perform_batch")
    runtime._record_effects([(name, "perform") for name, _ in items])
    return cast("list[Any]", await runtime._dispatch_perform_batch_async(items))


#: 公开入口：按当前上下文在同步 / 异步后端之间自适应。
ask = context_dual(_ask_sync, _ask_async, name="ask")
perform = context_dual(_perform_sync, _perform_async, name="perform")
perform_batch = context_dual(
    _perform_batch_sync, _perform_batch_async, name="perform_batch"
)


def emit(
    name: str,
    request: Any,
    *,
    on_error: Literal["log", "raise", "collect"] = "log",
) -> None:
    """反应型 effect：触发所有订阅该 capability 的 handler。

    Args:
        name: capability 名称。
        request: 事件 payload。
        on_error: 错误处理策略。``"log"``（默认）记录 warning 继续执行；
            ``"raise"`` 首个失败立即抛出；``"collect"`` 聚合所有错误后抛出。

    Raises:
        InvalidStateError: 当前未在 Runtime 上下文中，或 capability kind 不匹配。
        KeyError: capability 未注册。
        ValueError: ``on_error`` 不是合法值（动态构造时仍校验）。
    """
    # Literal 仅供静态检查；动态构造（on_error 来自变量）时仍需运行时校验，
    # 以防拼写错误延迟到首个 handler 失败时才暴露。
    if on_error not in ("log", "raise", "collect"):
        raise ValueError(
            f"on_error must be 'log'/'raise'/'collect', got {on_error!r}"
        )
    runtime = _resolve_by_kind(name, "emit", "emit")
    runtime._record_effect(name, "emit")
    runtime._dispatch_emit(name, request, on_error=on_error)


def impossible(detail: str = "unreachable") -> NoReturn:
    """标记不应到达的代码路径。

    用于 handler 中表达"此 effect 必须有 handler 处理，否则是编程错误"。
    """
    raise InternalError(f"impossible: {detail}")


__all__ = [
    "ask",
    "emit",
    "impossible",
    "perform",
    "perform_batch",
]
