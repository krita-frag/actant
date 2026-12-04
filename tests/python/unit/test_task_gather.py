"""``actant.tasks.gather`` 单元测试（真实 ``Future``，不依赖 Runtime）。"""
from __future__ import annotations

import pytest

from actant._internal.tasks.result import Future
from actant.exceptions import ActantTimeoutError
from actant.tasks import gather

_counter = 0


def _handle() -> Future:
    global _counter
    _counter += 1
    return Future(f"gather-unit-{_counter}")


def _completed(value: object) -> Future:
    handle = _handle()
    handle._set_result(value)
    return handle


def _failed(exc: BaseException) -> Future:
    handle = _handle()
    handle._set_error(exc)
    return handle


def test_gather_requires_at_least_one_handle() -> None:
    with pytest.raises(ValueError, match="requires at least one"):
        gather()


def test_gather_returns_results_in_order() -> None:
    h1 = _completed(1)
    h2 = _completed("two")
    h3 = _completed([3])
    assert gather(h1, h2, h3) == [1, "two", [3]]


def test_gather_raises_first_exception_by_default() -> None:
    h1 = _completed(1)
    h2 = _failed(RuntimeError("boom"))
    h3 = _completed(3)
    with pytest.raises(RuntimeError, match="boom"):
        gather(h1, h2, h3)


def test_gather_return_exceptions_collects_errors() -> None:
    h1 = _completed(1)
    h2 = _failed(RuntimeError("boom"))
    h3 = _completed(3)
    results = gather(h1, h2, h3, return_exceptions=True)
    assert results[0] == 1
    assert isinstance(results[1], RuntimeError)
    assert str(results[1]) == "boom"
    assert results[2] == 3


def test_gather_timeout_propagates() -> None:
    pending = _handle()  # 永不完成。
    # 单句柄走 Future.result 快路径：超时消息带具体 task_id。
    with pytest.raises(ActantTimeoutError, match="did not complete"):
        gather(pending, timeout=0.01)
    assert pending._callbacks == [], "超时后必须注销本轮注册的完成回调"
