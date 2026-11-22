"""``actant._internal.tasks.async_result`` 单元测试（不依赖 Runtime）。"""
from __future__ import annotations

import asyncio
import importlib

import cloudpickle
import pytest

from actant._internal.tasks.async_result import AsyncResult, gather
from actant._internal.tasks.context import TaskContext
from actant.exceptions import ActantError, ActantTimeoutError, TaskCancelledError

_async_result_module = importlib.import_module("actant._internal.tasks.async_result")


class _FakeRustCore:
    def __init__(self, *, broadcast_cancel_fails: bool = False) -> None:
        self.broadcast_cancel_fails = broadcast_cancel_fails
        self.broadcast_cancel_calls: list[tuple[str, str]] = []
        self.cancel_task_calls: list[str] = []
        self.cancel_force_after_ms: list[int] = []
        self.mark_task_cancelled_calls: list[str] = []

    def cancel_task(self, task_id: str, force_after_ms: int = 0) -> None:
        self.cancel_task_calls.append(task_id)
        self.cancel_force_after_ms.append(force_after_ms)

    def broadcast_cancel(self, task_id: str, workflow_id: str) -> None:
        self.broadcast_cancel_calls.append((task_id, workflow_id))
        if self.broadcast_cancel_fails:
            raise RuntimeError("broadcast boom")


class _FakeRuntime:
    """Runtime 的能力替身：取消协议本身的实现不接受替身（见 `_request_cancel`）。

    协议只依赖下列 Runtime 面：预取消标记、Rust core、本地任务表。替身只提供
    这些能力，协议逻辑仍由真实代码执行。
    """

    def __init__(self, *, broadcast_cancel_fails: bool = False) -> None:
        self._rust_core = _FakeRustCore(broadcast_cancel_fails=broadcast_cancel_fails)
        self._tasks: dict[str, AsyncResult] = {}
        self._cancelled: set[str] = set()

    def _mark_task_cancelled(self, task_id: str) -> None:
        self._cancelled.add(task_id)

    def _clear_task_cancelled(self, task_id: str) -> None:
        self._cancelled.discard(task_id)

    def _list_tasks(self) -> list[str]:
        return list(self._tasks.keys())

    def _get_task(self, task_id: str) -> AsyncResult | None:
        return self._tasks.get(task_id)

    def register(self, handle: AsyncResult) -> None:
        self._tasks[handle.task_id] = handle


def test_initial_state() -> None:
    h = AsyncResult("t1")
    assert h.state == "pending"
    assert not h.done()
    assert h.wait(timeout=0) is False


def test_done_and_wait_use_state_when_future_not_set() -> None:
    """终态已写、future 未 set 的窗口内 done()/wait() 仍必须返回 True。"""
    handle = AsyncResult("task-settled-window")
    with handle._lock:
        handle._state = "completed"

    assert handle.done() is True
    assert handle.wait(timeout=0) is True


def test_set_running_transitions_from_pending() -> None:
    h = AsyncResult("t1")
    h._set_running()
    assert h.state == "running"
    assert not h.done()


def test_set_result() -> None:
    h = AsyncResult("t1")
    h._set_result(42)
    assert h.state == "completed"
    assert h.done()
    assert h.result(timeout=0) == 42


def test_result_raises_on_timeout() -> None:
    h = AsyncResult("t1")
    with pytest.raises(ActantTimeoutError):
        h.result(timeout=0.01)


def test_set_error_bytes() -> None:
    h = AsyncResult("t1")
    exc = ValueError("boom")
    h._set_error(cloudpickle.dumps(exc))
    assert h.state == "failed"
    with pytest.raises(ValueError, match="boom"):
        h.result(timeout=0)


def test_set_error_string() -> None:
    h = AsyncResult("t1")
    h._set_error("plain error")
    assert h.state == "failed"
    with pytest.raises(ActantError, match="plain error"):
        h.result(timeout=0)


def test_exception_returns_decoded_error() -> None:
    h = AsyncResult("t1")
    h._set_error(cloudpickle.dumps(ValueError("boom")))
    exc = h.exception(timeout=0)
    assert isinstance(exc, ValueError)
    assert str(exc) == "boom"


def test_undecodable_error_payload_is_not_success() -> None:
    """错误载荷不可解码时 result()/exception() 都必须落为可解释的失败。"""
    h = AsyncResult("t1")
    h._set_error(b"\x80\x05 truncated")
    with pytest.raises(ActantError, match="undecodable"):
        h.result(timeout=0)
    exc = h.exception(timeout=0)
    assert isinstance(exc, ActantError)
    assert "undecodable" in str(exc)


def test_error_payload_that_is_not_an_exception_is_reported_as_failure() -> None:
    h = AsyncResult("t1")
    h._set_error(cloudpickle.dumps("not-an-exception"))
    with pytest.raises(ActantError, match="not an exception"):
        h.result(timeout=0)
    assert isinstance(h.exception(timeout=0), ActantError)


def test_empty_error_payload_is_not_success() -> None:
    """失败状态 + 空载荷不得被读成成功（result 返回 None / exception 返回 None）。"""
    h = AsyncResult("t1")
    h._set_error(b"")
    assert h.state == "failed"
    with pytest.raises(ActantError, match="without an error payload"):
        h.result(timeout=0)
    exc = h.exception(timeout=0)
    assert isinstance(exc, ActantError)
    assert "without an error payload" in str(exc)


def test_gather_return_exceptions_includes_undecodable_failure() -> None:
    """return_exceptions=True 不得因错误载荷不可解码而抛出。"""
    bad = AsyncResult("bad")
    bad._set_error(b"\x80\x05 truncated")
    ok = AsyncResult("ok")
    ok._set_result(7)
    results = gather(bad, ok, timeout=0, return_exceptions=True)
    assert isinstance(results[0], ActantError)
    assert "undecodable" in str(results[0])
    assert results[1] == 7


def test_gather_timeout_does_not_leak_callbacks() -> None:
    """轮询 gather(timeout=...) 不得在长期 parked 的 handle 上累积回调。"""
    slow = AsyncResult("slow")
    for _ in range(5):
        with pytest.raises(ActantTimeoutError):
            gather(slow, timeout=0.001)
    assert slow._callbacks == []

    slow._set_result("done")
    assert gather(slow, timeout=0) == ["done"]


def test_await_cancel_removes_bridge_callback() -> None:
    """取消 await（或 gather 超时）后必须注销桥接回调，避免累积闭包。"""
    loop = asyncio.new_event_loop()
    try:
        handle = AsyncResult("t-bridge")
        future = handle._bridge_to_loop(loop)
        assert len(handle._callbacks) == 1

        future.cancel()
        loop.run_until_complete(asyncio.sleep(0))

        assert future.cancelled()
        assert handle._callbacks == []
    finally:
        loop.close()


def test_cancel_sets_context() -> None:
    ctx = TaskContext("t1")
    h = AsyncResult("t1", context=ctx)
    assert h.cancel() is True
    assert ctx.is_cancelled()


def test_cancel_idempotent() -> None:
    ctx = TaskContext("t1")
    h = AsyncResult("t1", context=ctx)
    assert h.cancel() is True
    assert h.cancel() is True
    assert ctx.is_cancelled()


def test_cancel_notifies_rust_core(monkeypatch: pytest.MonkeyPatch) -> None:
    h = AsyncResult("t1", workflow_id="wf1")
    runtime = _FakeRuntime()

    monkeypatch.setattr(_async_result_module, "get_current_runtime", lambda: runtime)
    assert h.cancel() is True
    assert "t1" in runtime._rust_core.cancel_task_calls
    assert ("t1", "wf1") in runtime._rust_core.broadcast_cancel_calls


def test_cancel_passes_force_after_ms_to_rust_core(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """宽限必须交给执行进程：父进程的定时器调不到子进程注册的清理钩子。"""
    h = AsyncResult("t1", workflow_id="wf1")
    runtime = _FakeRuntime()
    monkeypatch.setattr(_async_result_module, "get_current_runtime", lambda: runtime)

    assert h.cancel(force_after=1.5) is True
    assert runtime._rust_core.cancel_force_after_ms == [1500]


def test_cancel_rust_core_failure_logged_but_continues(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """cancel_task 失败不静默：记录 warning，且本地取消流程继续（尽力而为语义）。"""

    class _FailingCancelCore(_FakeRustCore):
        def cancel_task(self, task_id: str, force_after_ms: int = 0) -> None:
            raise RuntimeError("rust core gone")

    h = AsyncResult("t1", workflow_id="wf1")
    runtime = _FakeRuntime()
    runtime._rust_core = _FailingCancelCore()

    monkeypatch.setattr(_async_result_module, "get_current_runtime", lambda: runtime)
    with caplog.at_level("WARNING", logger="actant.tasks"):
        assert h.cancel() is True
    assert any(
        "cancel_task failed for" in rec.getMessage() for rec in caplog.records
    )


def test_cancel_pre_places_terminal_state_for_queued_task() -> None:
    """排队期取消立即给出占位终态：提交方不必等 Worker 回应。

    这是 ``Runtime.cancel_task`` 一直有的语义；收敛为单一协议后
    ``AsyncResult.cancel()`` 同样具备，两个入口不再有行为差异。
    """
    h = AsyncResult("t1")
    assert h.cancel() is True
    assert h.state == "cancelled"
    assert h.wait(timeout=0) is True
    with pytest.raises(TaskCancelledError):
        h.result(timeout=0)


def test_cancel_completed_returns_false() -> None:
    h = AsyncResult("t1")
    h._set_result(42)
    assert h.cancel() is False


def test_finish_reports_whether_it_wrote() -> None:
    """``_finish`` 的返回值是"是否真正写入终态"，重复终态一并不生效。"""
    h = AsyncResult("t1")
    assert h._set_result(1) is True
    assert h._set_result(2) is False
    assert h.result() == 1


def test_real_outcome_supersedes_pre_cancel_placeholder() -> None:
    """排队期预取消是占位终态，真实结局必须能覆盖它。

    ``Runtime.cancel_task`` 对排队中的任务立即置 ``cancelled``，让提交方不必
    等 worker 回应；但该任务可能已被 worker 取走并跑完。若不允许覆盖，句柄停在
    cancelled 而 Store 里是 Completed——同一任务两个互相矛盾的真相。
    """
    h = AsyncResult("t1")
    assert h._set_cancelled() is True
    assert h.state == "cancelled"
    assert h._set_result(42) is True
    assert h.state == "completed"
    assert h.result() == 42


def test_failed_outcome_supersedes_pre_cancel_placeholder() -> None:
    h = AsyncResult("t1")
    h._set_cancelled()
    assert h._set_error("boom") is True
    assert h.state == "failed"
    with pytest.raises(ActantError):
        h.result()


def test_cancel_does_not_overwrite_real_outcome() -> None:
    """反向不成立：真实取消不得覆盖已到达的成功结局。"""
    h = AsyncResult("t1")
    assert h._set_result(42) is True
    assert h._set_cancelled() is False
    assert h.state == "completed"
    assert h.result() == 42


def test_cancel_broadcast_failure_continues_cascade(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P2P broadcast_cancel 失败不应阻止本地级联取消。"""
    ctx1 = TaskContext("t1", workflow_id="wf1")
    ctx2 = TaskContext("t2", workflow_id="wf1")
    ctx3 = TaskContext("t3", workflow_id="wf2")
    h1 = AsyncResult("t1", workflow_id="wf1", context=ctx1)
    h2 = AsyncResult("t2", workflow_id="wf1", context=ctx2)
    h3 = AsyncResult("t3", workflow_id="wf2", context=ctx3)

    runtime = _FakeRuntime(broadcast_cancel_fails=True)
    runtime.register(h1)
    runtime.register(h2)
    runtime.register(h3)

    monkeypatch.setattr(_async_result_module, "get_current_runtime", lambda: runtime)
    assert h1.cancel(propagate=True) is True

    # broadcast 失败被记录并继续，h2 仍应被级联取消
    assert ctx2.is_cancelled()
    # 不同 workflow 不受影响
    assert not ctx3.is_cancelled()


def test_wait_timeout() -> None:
    h = AsyncResult("t1")
    assert h.wait(timeout=0.01) is False


def test_wait_until_done() -> None:
    h = AsyncResult("t1")

    def _resolve_later() -> None:
        import time

        time.sleep(0.05)
        h._set_result(42)

    import threading

    threading.Thread(target=_resolve_later, daemon=True).start()
    assert h.wait(timeout=1.0) is True
    assert h.result(timeout=0) == 42


def test_repr() -> None:
    h = AsyncResult("t1")
    assert "t1" in repr(h)
    assert "pending" in repr(h)


# ───────────────────────── 并发回归 ─────────────────────────


def test_add_done_callback_not_lost_when_racing_completion() -> None:
    """并发回归：``add_done_callback`` 与 ``_set_result`` 并发时回调不得丢失。

    完成协议在锁内置终态、锁外 set future；若 ``add_done_callback`` 以
    ``is_set()`` 判定完成，窗口内新回调会 append 进已清空的列表而永久丢失。
    此测试循环多轮，每轮多线程经 barrier 同时注册回调与完成任务，
    断言每个回调恰好被调用一次。
    """
    for round_index in range(1000):
        _race_round(round_index)


def _race_round(round_index: int) -> None:
    """单轮竞态：2 个回调注册线程与 1 个完成线程同时起跑，回调各恰好触发一次。"""
    import threading

    adders = 2
    h = AsyncResult(f"race-{round_index}")
    counts = [0] * adders
    counts_lock = threading.Lock()
    barrier = threading.Barrier(adders + 1)

    def _bump(i: int) -> None:
        with counts_lock:
            counts[i] += 1

    def _adder(i: int) -> None:
        barrier.wait()
        h.add_done_callback(lambda _h, i=i: _bump(i))

    def _completer() -> None:
        barrier.wait()
        h._set_result(round_index)

    threads = [
        threading.Thread(target=_adder, args=(i,), daemon=True)
        for i in range(adders)
    ]
    threads.append(threading.Thread(target=_completer, daemon=True))
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)
        assert not t.is_alive(), f"round {round_index}: thread did not finish"

    assert all(c == 1 for c in counts), (
        f"round {round_index}: callback counts {counts} (lost or duplicated)"
    )
    assert h.done()
    assert h.result(timeout=0) == round_index
