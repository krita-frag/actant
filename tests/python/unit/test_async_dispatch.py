"""同步/异步入口适配：判定、上下文识别与双后端分派。"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Callable
from contextvars import ContextVar

import pytest

from actant._internal.async_dispatch import (
    context_dual,
    in_async_context,
    is_async_fn,
    run_coro_as_sync,
)


async def _async_add_one(value: int) -> int:
    return value + 1


def _sync_add_one(value: int) -> int:
    return value + 1


class TestIsAsyncFn:
    def test_async_def(self) -> None:
        assert is_async_fn(_async_add_one)

    def test_sync_def(self) -> None:
        assert not is_async_fn(_sync_add_one)

    def test_partial_async(self) -> None:
        assert is_async_fn(functools.partial(_async_add_one))

    def test_wrapped_async(self) -> None:
        @functools.wraps(_async_add_one)
        def wrapper(*args: object, **kwargs: object) -> object:
            return _async_add_one(*args, **kwargs)  # type: ignore[arg-type]

        assert is_async_fn(wrapper)


class TestInAsyncContext:
    def test_sync_context(self) -> None:
        assert in_async_context() is False

    def test_async_context(self) -> None:
        observed: list[bool] = []

        async def _main() -> None:
            observed.append(in_async_context())

        asyncio.run(_main())
        assert observed == [True]


class TestContextDual:
    def test_sync_context_returns_value(self) -> None:
        both: Callable[..., object] = context_dual(_sync_add_one, _async_add_one)
        assert both(1) == 2

    def test_async_context_returns_coroutine(self) -> None:
        both: Callable[..., object] = context_dual(_sync_add_one, _async_add_one)

        async def _main() -> None:
            pending = both(41)
            assert asyncio.iscoroutine(pending)
            assert await pending == 42  # type: ignore[misc]

        asyncio.run(_main())


class TestRunCoroAsSync:
    def test_runs_coroutine_without_running_loop(self) -> None:
        async def _add_one() -> int:
            return _sync_add_one(41)

        assert run_coro_as_sync(_add_one()) == 42

    def test_propagates_coroutine_error(self) -> None:
        async def _boom() -> None:
            raise ValueError("coroutine failed")

        with pytest.raises(ValueError, match="coroutine failed"):
            run_coro_as_sync(_boom())

    def test_runs_in_dedicated_thread_inside_running_loop(self) -> None:
        async def _inside_loop() -> int:
            async def _value() -> int:
                return 7

            return run_coro_as_sync(_value())

        assert asyncio.run(_inside_loop()) == 7

    def test_propagates_contextvars_into_dedicated_thread(self) -> None:
        marker: ContextVar[str] = ContextVar("bridge_marker", default="")

        async def _inside_loop() -> str:
            token = marker.set("carried")
            try:

                async def _read() -> str:
                    return marker.get()

                return run_coro_as_sync(_read())
            finally:
                marker.reset(token)

        assert asyncio.run(_inside_loop()) == "carried"
