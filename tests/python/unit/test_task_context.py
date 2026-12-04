"""``actant._internal.tasks.context`` 单元测试（不依赖 Runtime）。"""
from __future__ import annotations

import threading
import time

import pytest

from actant._internal.tasks.context import TaskContext, _task_context_scope
from actant.exceptions import TaskCancelledError


def test_task_context_initially_not_cancelled() -> None:
    ctx = TaskContext("t1")
    assert not ctx.is_cancelled()
    assert ctx.task_id == "t1"
    assert ctx.workflow_id == ""


def test_task_context_cancel_sets_event() -> None:
    ctx = TaskContext("t2")
    assert ctx._cancel()
    assert ctx.is_cancelled()
    assert not ctx._cancel()  # 幂等


def test_task_context_close_rejects_late_cancel_timer() -> None:
    """任务已终态后到达的取消不得重启 force_after 定时器或执行清理钩子。"""
    ctx = TaskContext("late-cancel")
    calls: list[int] = []
    ctx.on_cancel(lambda: calls.append(1))
    ctx.close()

    assert ctx._cancel(force_after=10) is False
    assert ctx._force_timer is None
    assert calls == []


def test_task_context_raise_if_cancelled() -> None:
    ctx = TaskContext("t3")
    ctx._cancel()
    with pytest.raises(TaskCancelledError):
        ctx.raise_if_cancelled()


def test_task_context_on_cancel_invoked_immediately_if_already_cancelled() -> None:
    ctx = TaskContext("t4")
    called = threading.Event()
    ctx._cancel()
    ctx.on_cancel(lambda: called.set())
    assert called.wait(timeout=0.5)


def test_task_context_on_cancel_is_idempotent_per_callable() -> None:
    """同一 callable 重复注册只应执行一次。"""
    ctx = TaskContext("task-dedup")
    calls: list[int] = []

    def cleanup() -> None:
        calls.append(1)

    ctx.on_cancel(cleanup)
    ctx.on_cancel(cleanup)
    ctx._cancel()

    assert calls == [1]


def test_task_context_on_cancel_invoked_later() -> None:
    ctx = TaskContext("t5")
    called = threading.Event()
    ctx.on_cancel(lambda: called.set())
    assert not called.is_set()
    ctx._cancel()
    assert called.wait(timeout=0.5)


def test_task_context_callback_only_once() -> None:
    ctx = TaskContext("t6")
    count = [0]

    def inc() -> None:
        count[0] += 1

    ctx.on_cancel(inc)
    ctx._cancel()
    ctx._cancel()
    # 给第二次 _invoke_callbacks 一点时间（如果有的话）
    time.sleep(0.05)
    assert count[0] == 1


def test_task_context_force_after_triggers_callback() -> None:
    ctx = TaskContext("t7")
    called = threading.Event()
    ctx.on_cancel(lambda: called.set(), force_after=0.05)
    assert not called.is_set()
    assert called.wait(timeout=0.3)


def test_cancel_holder_with_force_defers_callbacks_to_timer() -> None:
    """Cancel 帧携带宽限时，不立即调用回调，由宽限定时器兜底。

    父进程的 force timer 无法调用执行进程里注册的回调；宽限必须随帧下发，
    由子进程上下文自己计时。
    """
    from actant._internal.tasks.worker import _CancelHolder

    ctx = TaskContext("t8")
    called = threading.Event()
    ctx.on_cancel(lambda: called.set())
    holder = _CancelHolder()
    holder.set_current(threading.Event(), "t8")
    holder.set_context(ctx)

    holder.cancel("t8", 50)
    assert not called.is_set(), "宽限未到不得提前清理"
    assert called.wait(timeout=0.5)
    ctx.close()


def test_cancel_holder_without_force_cleans_up_immediately() -> None:
    from actant._internal.tasks.worker import _CancelHolder

    ctx = TaskContext("t9")
    called = threading.Event()
    ctx.on_cancel(lambda: called.set())
    holder = _CancelHolder()
    holder.set_current(threading.Event(), "t9")
    holder.set_context(ctx)

    holder.cancel("t9", 0)
    assert called.wait(timeout=0.2)
    ctx.close()


def test_task_context_callbacks_are_sequential_and_swallow_exceptions() -> None:
    ctx = TaskContext("t8")
    order: list[int] = []

    def bad() -> None:
        order.append(1)
        raise RuntimeError("oops")

    def good() -> None:
        order.append(2)

    ctx.on_cancel(bad)
    ctx.on_cancel(good)
    ctx._cancel()
    assert order == [1, 2]


def test_task_context_scope_sets_and_restores() -> None:
    from actant._internal.tasks.context import get_task_context

    prev = TaskContext("prev")
    next_ctx = TaskContext("next")
    with _task_context_scope(prev):
        assert get_task_context() is prev
        with _task_context_scope(next_ctx):
            assert get_task_context() is next_ctx
        assert get_task_context() is prev


def test_get_task_context_outside_scope_returns_none() -> None:
    from actant._internal.tasks.context import get_task_context

    assert get_task_context() is None


def test_cancel_after_close_returns_false_without_callbacks() -> None:
    """终态收尾后迟到的取消不得再触发清理钩子。

    `_closed` 判定与 `_cancelled` 置位在同一临界区：与 close() 并发时拆开的
    检查会让取消在终态之后仍执行回调。
    """
    ctx = TaskContext("t-1", "wf-1")
    calls: list[str] = []
    ctx.on_cancel(lambda: calls.append("hook"))
    ctx.close()
    assert ctx._cancel() is False
    assert calls == []
    # close 之后再 force 取消同样被拒。
    assert ctx._cancel(force_after=1.0) is False
    assert calls == []
