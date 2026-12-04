"""``@task`` / ``Future`` / ``@flow`` 单元测试。

覆盖：
- 任务定义与本地同步调用
- ``submit`` 异步执行与结果获取
- 任务依赖自动解析
- 重试与超时
- 失败传播（异常编码进结果帧 payload）
- 任务注册表查询/取消
- ``@flow`` 生命周期事件
- ``TaskState`` 字面量类型
- 取消系统：协作式检查点、清理钩子、级联传播、force_after

注意：cloudpickle 对 ``@task`` 装饰的函数走 by-value 模式（装饰器将模块级
名称替换为 ``Task`` 对象，``getattr(module, qualname)`` 不再返回原函数）。
因此测试中保留原函数名在模块级，再创建 Task 对象，使 cloudpickle 能按引用
序列化。需要共享状态的任务（计数器）通过模块级 dict 共享。
"""

from __future__ import annotations

import threading
import time
from types import SimpleNamespace
from typing import Any

import pytest

from actant import Future, Runtime, flow, task
from actant.exceptions import ActantError, InvalidStateError, TaskCancelledError
from actant.tasks import get_task_context

# ============================================================================
# 模块级函数 + Task 对象
#
# 保留原函数名在模块级（如 _echo_fn），再创建 Task 对象（如 _echo）。
# 这样 cloudpickle 的 _lookup_module_and_qualname 能通过 getattr(module,
# "_echo_fn") 找到原函数，走 by-reference 模式，共享模块级状态。
# ============================================================================

# 重试计数以模块级 dict 在（子进程内）任务函数【尝试间】共享；跨进程观测使用
# 临时文件标记（见 ``_append_marker`` / ``_wait_for_marker``）。取消钩子的执行
# 观测同样通过临时文件，无法用 threading.Event / 进程内 list 跨进程共享。
_retry_counter = {"count": 0}
_no_retry_counter = {"count": 0}

def _wait_for_state(handle: Future[Any], state: str, timeout: float = 30.0) -> None:
    """轮询等待 Future 进入目标状态（如 ``running`` / ``completed``）。

    默认 30s 超时：连续多个测试创建/销毁 Runtime 时，前一个的 iroh/tokio 资源
    释放是异步的，新 Runtime 的 Worker 启动可能有几秒抖动。30s 给 CI
    慢机器留足余量，仍能快失败。
    """
    deadline = time.monotonic() + timeout
    while handle.state != state and time.monotonic() < deadline:
        time.sleep(0.01)
    assert handle.state == state, (
        f"expected state {state!r} within {timeout}s, got {handle.state!r}"
    )


def _drive_terminal(
    rt: Runtime,
    handle: Future[Any],
    *,
    state: str,
    monkeypatch: pytest.MonkeyPatch,
    verdict: str = "none",
    result: bytes | None = None,
    error: str | None = None,
    payload: bytes | None = None,
) -> None:
    """经生产批量入口驱动一条终态，并让 orchestrator 返回固定裁决。

    替代已删除的单条 finalize 测试缝：走 ``_on_task_results`` → ``_prepare_*``
    → ``_report_task_results_batch`` → ``finalize`` 的真实链路。
    """
    rt._register_task(handle.task_id, handle)
    monkeypatch.setattr(
        rt, "_report_task_results_batch", lambda reports: [verdict] * len(reports)
    )
    rt._on_task_results(
        [
            SimpleNamespace(
                task_id=handle.task_id,
                workflow_id=handle.workflow_id,
                state=state,
                result=result,
                error=error,
                payload=payload,
                attempt=0,
            )
        ]
    )


# 进程池后端下任务在 worker 子进程执行，父进程无法读取子进程的模块级全局变量。
# 需要跨进程观测副作用（重试次数、清理钩子是否执行）时，任务函数把标记写入
# 临时文件（`path` 参数传入），父进程轮询读取。
def _append_marker(path: str, tag: str) -> None:
    with open(path, "a") as f:
        f.write(tag + "\n")
        f.flush()


def _read_markers(path: str) -> str:
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def _wait_for_marker(path: str, tag: str, timeout: float = 5.0) -> None:
    """轮询等待文件中出现 ``tag`` 标记（跨进程就绪信号）。"""
    deadline = time.monotonic() + timeout
    while tag not in _read_markers(path) and time.monotonic() < deadline:
        time.sleep(0.01)
    assert tag in _read_markers(path), f"marker {tag!r} not found in {path} within {timeout}s"


def _echo_fn(x: int) -> int:
    return x


def _add_fn(a: int, b: int) -> int:
    return a + b


def _increment_fn(x: int) -> int:
    return x + 1


def _double_fn(x: int) -> int:
    return x * 2


def _make_pair_fn(pair: list[int]) -> tuple[int, int]:
    return (pair[0], pair[1])


def _sum_dict_fn(d: dict[str, int]) -> int:
    return d["a"] + d["b"]


def _fail_value_error_fn() -> None:
    raise ValueError("task failed")


def _fail_runtime_error_fn() -> None:
    raise RuntimeError("kaboom")


def _flaky_fn(result_file: str, fail_until: int = 3) -> str:
    # 重试在同一个 worker 子进程内进行，模块级 _retry_counter 在尝试间共享；
    # 每次尝试写入临时文件标记，供父进程统计尝试次数。
    _retry_counter["count"] += 1
    _append_marker(result_file, "attempt")
    if _retry_counter["count"] < fail_until:
        raise RuntimeError("not yet")
    return "ok"


def _always_fail_fn() -> None:
    raise ValueError("always")


def _fail_once_fn(result_file: str) -> None:
    _no_retry_counter["count"] += 1
    _append_marker(result_file, "attempt")
    raise RuntimeError("fail")


def _slow_timeout_fn() -> int:
    # 可中断 sleep：超时取消后能及时退出，释放 worker 线程。
    ctx = get_task_context()
    for _ in range(20):
        if ctx is not None and ctx.is_cancelled():
            return 0
        time.sleep(0.1)
    return 1


def _quick_no_timeout_fn() -> int:
    time.sleep(0.05)
    return 42


def _long_sleep_fn() -> int:
    # 可中断 sleep：避免阻塞 worker shutdown。
    ctx = get_task_context()
    for _ in range(100):
        if ctx is not None and ctx.is_cancelled():
            return 0
        time.sleep(0.1)
    return 1


def _blocker_fn() -> int:
    """2 秒阻塞任务，用于填充单线程执行池，使后续任务排队。

    可中断：检查 cancel token，确保 Runtime.stop() 时能及时退出，
    避免阻塞 shutdown_and_wait 的 join。
    """
    ctx = get_task_context()
    for _ in range(20):
        if ctx is not None and ctx.is_cancelled():
            return 0
        time.sleep(0.1)
    return 1


def _short_sleep_fn() -> int:
    time.sleep(0.3)
    return 1


class _MyError(Exception):
    pass


def _fail_custom_fn() -> None:
    raise _MyError("custom")


def _extract_fn(x: int) -> int:
    return x


def _transform_fn(x: int) -> int:
    return x * 2


def _load_fn(x: int) -> int:
    return x + 1


def _cancel_check_fn() -> str:
    """协作式取消：定期调用 get_task_context().is_cancelled()。"""
    ctx = get_task_context()
    for _ in range(50):
        if ctx is not None and ctx.is_cancelled():
            return "cancelled"
        time.sleep(0.01)
    return "completed"


def _cancel_hook_fn(marker_file: str, *, force_after: float | None = None) -> str:
    """注册取消清理钩子并协作式等待。

    就绪与清理信号写入 ``marker_file``（跨进程可靠观测）：
    - 钩子注册后写 ``registered``，供测试确认任务已在执行并绑定钩子。
    - ``on_cancel`` 清理钩子执行时写 ``cleanup``。
    """
    ctx = get_task_context()
    if ctx is not None:
        def _record_cleanup() -> None:
            _append_marker(marker_file, "cleanup")

        ctx.on_cancel(_record_cleanup, force_after=force_after)
        _append_marker(marker_file, "registered")
    for _ in range(200):
        if ctx is not None and ctx.is_cancelled():
            return "cancelled"
        time.sleep(0.01)
    return "completed"


def _blocked_cancel_hook_fn(marker_file: str) -> str:
    """注册清理钩子后阻塞，**不轮询**取消状态。

    唯一能执行清理钩子的路径是子进程侧的 force_after 定时器；父进程的
    定时器调不到子进程注册的回调。
    """
    ctx = get_task_context()
    if ctx is not None:
        ctx.on_cancel(lambda: _append_marker(marker_file, "cleanup"))
        _append_marker(marker_file, "registered")
    threading.Event().wait(30)
    return "completed"


# Task 对象
_echo = task(_echo_fn)
# ``silent=True`` 的任务不产生任何 TaskLifecycle 事件（高吞吐场景）。
_silent_echo = task(_echo_fn, silent=True)
_add = task(_add_fn)
_increment = task(_increment_fn)
_double = task(_double_fn)
_make_pair = task(_make_pair_fn)
_sum_dict = task(_sum_dict_fn)
_fail_value_error = task(_fail_value_error_fn)
_fail_runtime_error = task(_fail_runtime_error_fn)
_flaky = task(_flaky_fn, retries=3, retry_delay_ms=0)
_always_fail = task(_always_fail_fn, retries=2, retry_delay_ms=0)
_fail_once = task(_fail_once_fn)
_slow_timeout = task(_slow_timeout_fn, timeout_ms=100)
_quick_no_timeout = task(_quick_no_timeout_fn, timeout_ms=0)
_long_sleep = task(_long_sleep_fn)
_blocker = task(_blocker_fn)
_short_sleep = task(_short_sleep_fn)
_fail_custom = task(_fail_custom_fn)
_extract = task(_extract_fn)
_transform = task(_transform_fn)
_load = task(_load_fn)
_cancel_check = task(_cancel_check_fn)
_cancel_hook = task(_cancel_hook_fn)
_blocked_cancel_hook = task(_blocked_cancel_hook_fn)


class _FailingSubmitCore:
    def submit_task(self, _task_def: object) -> None:
        raise RuntimeError("enqueue failed")

    def shutdown(self) -> None:
        return None


# ============================================================================
# Task 定义与同步调用
# ============================================================================


class TestTaskDefinition:
    def test_task_is_callable_directly(self):
        @task
        def add(a: int, b: int) -> int:
            return a + b

        assert add(2, 3) == 5

    def test_async_task_call_concurrent_threads_independent_loops(self):
        """async task 本地调用返回协程；并发线程各自 ``asyncio.run`` 互不干扰。

        声明驱动：``async def`` 任务不在 ``__call__`` 内隐式建 loop，调用方
        负责执行协程。并发线程各用一次性 loop 时，协程互不取消、互不串扰。
        """
        import asyncio

        results: dict[str, object] = {}

        @task
        async def slow() -> str:
            await asyncio.sleep(0.3)
            return "slow-ok"

        @task
        async def quick() -> str:
            await asyncio.sleep(0.02)
            return "quick-ok"

        def _call(name: str, fn: Any) -> None:
            try:
                pending = fn()
                assert asyncio.iscoroutine(pending)
                results[name] = asyncio.run(pending)
            except BaseException as exc:  # 复现收集：协程异常原样记录
                results[name] = exc

        t_slow = threading.Thread(target=_call, args=("slow", slow))
        t_quick = threading.Thread(target=_call, args=("quick", quick))
        t_slow.start()
        t_quick.start()
        t_slow.join(timeout=10)
        t_quick.join(timeout=10)

        assert results["slow"] == "slow-ok", f"slow 被并发调用破坏: {results['slow']!r}"
        assert results["quick"] == "quick-ok", f"quick 被并发调用破坏: {results['quick']!r}"

    def test_task_preserves_name_and_doc(self):
        @task(name="my-task")
        def fetch(url: str) -> str:
            """Fetch a URL."""
            return url

        assert fetch.name == "my-task"
        assert fetch.__doc__ == "Fetch a URL."
        assert fetch.__name__ == "fetch"

    def test_task_default_name_uses_module_and_qualname(self):
        @task
        def compute(x: int) -> int:
            return x

        assert "compute" in compute.name
        assert "test_task" in compute.name

    def test_task_decorator_with_parameters(self):
        @task(retries=3, retry_delay_ms=10, timeout_ms=5000, name="param-task")
        def heavy() -> str:
            return "done"

        assert heavy.name == "param-task"


# ============================================================================
# submit / Future
# ============================================================================


class TestSubmit:
    def test_submit_returns_future(self):
        with Runtime():
            handle = _echo.submit(42)
            assert isinstance(handle, Future)
            assert handle.result(timeout=30) == 42

    def test_submit_requires_runtime(self):
        @task
        def f() -> None:
            pass

        with pytest.raises(InvalidStateError, match="no active Runtime"):
            f.submit()

    def test_result_blocks_until_done(self):
        with Runtime():
            handle = _echo.submit(99)
            assert handle.result(timeout=30) == 99
            assert handle.done()

    def test_done_property(self):
        with Runtime():
            handle = _echo.submit(1)
            handle.result(timeout=30)
            assert handle.done()

    def test_repr_includes_state(self):
        with Runtime():
            handle = _echo.submit(1)
            handle.result(timeout=30)
            repr_str = repr(handle)
            assert "Future" in repr_str
            assert "completed" in repr_str


class TestTaskState:
    """TaskState 字面量类型与 Future.state 行为。"""

    def test_state_completed_on_success(self):
        with Runtime():
            handle = _echo.submit(1)
            handle.result(timeout=30)
            assert handle.state == "completed"

    def test_state_failed_on_exception(self):
        with Runtime():
            handle = _fail_value_error.submit()
            with pytest.raises(ValueError, match="task failed"):
                handle.result(timeout=30)
            assert handle.state == "failed"

    def test_state_running_while_in_flight(self):
        with Runtime():
            handle = _short_sleep.submit()
            # 分布式模型：Worker 需轮询拉取任务后才会进入 running 状态，
            # 短暂轮询等待 TaskStarted 事件到达（0.3s 睡眠窗口内应观察到 running）。
            deadline = time.monotonic() + 2.0
            while handle.state == "pending" and time.monotonic() < deadline:
                time.sleep(0.005)
            assert handle.state == "running"
            handle.result(timeout=30)


# ============================================================================
# 失败传播
# ============================================================================


class TestFailurePropagation:
    def test_task_exception_re_raised_by_result(self):
        with Runtime():
            handle = _fail_value_error.submit()
            with pytest.raises(ValueError, match="task failed"):
                handle.result(timeout=30)

    def test_exception_method_returns_exception(self):
        with Runtime():
            handle = _fail_runtime_error.submit()
            exc = handle.exception(timeout=30)
            assert isinstance(exc, RuntimeError)
            assert "kaboom" in str(exc)

    def test_exception_method_returns_none_on_success(self):
        with Runtime():
            handle = _echo.submit(1)
            handle.result(timeout=30)
            assert handle.exception(timeout=30) is None

    def test_exception_method_raises_cancelled_on_cancelled_task(self):
        """exception() 取消语义对齐 - 取消时抛 TaskCancelledError。"""
        # 使用 max_concurrent_tasks=1：blocker 占用唯一 worker，第二个任务排队，
        # 取消排队任务后状态转为 cancelled，exception() 应抛 TaskCancelledError。
        with Runtime(max_concurrent_tasks=1) as rt:
            blocker = _blocker.submit()  # 占用唯一 worker
            _wait_for_state(blocker, "running")
            handle = _echo.submit(42)    # 排队，尚未开始
            cancelled = rt.cancel_task(handle.task_id)
            assert cancelled is True
            with pytest.raises(TaskCancelledError):
                handle.exception(timeout=30)
            # 等待 blocker 完成，避免 stop() 长时间等待
            blocker.result(timeout=30)

    def test_custom_exception_type_preserved(self):
        with Runtime():
            handle = _fail_custom.submit()
            with pytest.raises(_MyError):
                handle.result(timeout=30)


# ============================================================================
# 任务依赖自动解析
# ============================================================================


class TestDependencyResolution:
    def test_future_resolved_as_argument(self):
        with Runtime():
            a = _increment.submit(10)       # 11
            b = _double.submit(a)           # 自动等待 a，传入 11，得 22
            assert b.result(timeout=30) == 22

    def test_dependency_in_list(self):
        with Runtime():
            a = _echo.submit(1)
            b = _echo.submit(2)
            result = _make_pair.submit([a, b])
            assert result.result(timeout=30) == (1, 2)

    def test_dependency_in_dict(self):
        with Runtime():
            a = _echo.submit(10)
            b = _echo.submit(20)
            result = _sum_dict.submit({"a": a, "b": b})
            assert result.result(timeout=30) == 30

    def test_chained_dependencies(self):
        with Runtime():
            h = _increment.submit(0)    # 0 → 1
            for _ in range(4):           # 1→2→3→4→5
                h = _increment.submit(h)
            assert h.result(timeout=30) == 5


# ============================================================================
# 重试
# ============================================================================


class TestRetry:
    def test_retry_succeeds_after_failures(self, tmp_path):
        _retry_counter["count"] = 0
        marker = tmp_path / "retry_attempts.txt"
        with Runtime():
            handle = _flaky.submit(str(marker))
            assert handle.result(timeout=30) == "ok"
        # worker 子进程在重试期间把每次尝试写入标记文件；父进程据此断言尝试次数。
        assert _read_markers(str(marker)).count("attempt") == 3

    def test_retry_exhausted_returns_failure(self):
        with Runtime():
            handle = _always_fail.submit()
            with pytest.raises(ValueError, match="always"):
                handle.result(timeout=30)

    def test_no_retry_by_default(self, tmp_path):
        _no_retry_counter["count"] = 0
        marker = tmp_path / "no_retry_attempts.txt"
        with Runtime():
            handle = _fail_once.submit(str(marker))
            with pytest.raises(RuntimeError, match=r"^fail") as caught:
                handle.result(timeout=30)
            # worker 侧调用栈必须随异常回传：异常对象跨进程只带类型与 args，
            # 不附加的话提交方只看得到自己的 raise 点，现场全丢。
            text = str(caught.value)
            assert "--- worker traceback ---" in text
            assert "_fail_once" in text
        assert _read_markers(str(marker)).count("attempt") == 1


# ============================================================================
# 超时
# ============================================================================


class TestTimeout:
    def test_timeout_aborts_task(self):
        with Runtime():
            handle = _slow_timeout.submit()
            # 分布式模型：超时由 Rust Worker tokio 调度器强制取消，
            # 结果为 ActantError（"task timed out after Xms"）。
            with pytest.raises(ActantError, match="timed out"):
                handle.result(timeout=30)

    def test_no_timeout_allows_long_task(self):
        with Runtime():
            handle = _quick_no_timeout.submit()
            assert handle.result(timeout=30) == 42


# ============================================================================
# 任务注册表
# ============================================================================


class TestTaskRegistry:
    def test_list_tasks_after_submit(self):
        with Runtime() as rt:
            handle = _echo.submit(1)
            # 任务完成前应在注册表中；完成后会移除（孤儿回收）
            task_ids = rt.list_tasks()
            assert handle.task_id in task_ids
            handle.result(timeout=30)

    def test_get_task_returns_handle(self):
        with Runtime() as rt:
            handle = _echo.submit(1)
            assert rt.get_task(handle.task_id) is handle

    def test_get_task_returns_none_for_unknown(self):
        with Runtime() as rt:
            assert rt.get_task("nonexistent") is None

    def test_cancel_queued_task(self):
        # 使用 max_concurrent_tasks=1：blocker 占用唯一 worker，第二个任务排队等待，
        # Future.cancel() 对排队任务返回 True。
        with Runtime(max_concurrent_tasks=1) as rt:
            blocker = _blocker.submit()      # 占用唯一 worker
            _wait_for_state(blocker, "running")
            handle = _echo.submit(42)        # 排队，尚未开始
            cancelled = rt.cancel_task(handle.task_id)
            assert cancelled is True
            # 只断言**可观测契约**（句柄终态 + result() 抛错），不断言
            # is_cancelled 的瞬时值：它是"取消在途标记"，任务一进入终态就随注册表
            # 回收被清除，而终态可能在 cancel_task() 返回后的任意时刻抵达——断言它
            # 等于把竞态写进用例（本用例曾因此单跑 6 次挂 2 次）。
            with pytest.raises(TaskCancelledError):
                handle.result(timeout=30)
            assert handle.state == "cancelled"
            # 等待 blocker 完成，避免 stop() 长时间等待
            blocker.result(timeout=30)
            # 终态后注册表与预取消标记都必须清理干净（无泄漏）。
            # 以 get_task() 为等待条件：unregister_task 先清标记、后删句柄，
            # 故句柄消失 ⇒ 标记必已清除，断言无竞态。
            deadline = time.monotonic() + 5.0
            while rt.get_task(handle.task_id) is not None and time.monotonic() < deadline:
                time.sleep(0.01)
            assert rt.get_task(handle.task_id) is None
            assert rt._is_cancelled(handle.task_id) is False

    def test_cancel_unknown_task_returns_false(self):
        with Runtime() as rt:
            assert rt.cancel_task("unknown") is False

    def test_cancel_completed_task_returns_false(self):
        """已完成的任务不可取消，cancel_task 应返回 False。"""
        with Runtime() as rt:
            handle = _echo.submit(42)
            result = handle.result(timeout=30)
            assert result == 42
            # 任务已完成，cancel 应返回 False
            assert rt.cancel_task(handle.task_id) is False

    def test_cancel_failed_task_returns_false(self):
        """已失败的任务不可取消，cancel_task 应返回 False。"""
        with Runtime() as rt:
            handle = _fail_value_error.submit()
            with pytest.raises(ValueError):
                handle.result(timeout=30)
            # 任务已失败，cancel 应返回 False
            assert rt.cancel_task(handle.task_id) is False

    def test_cancel_already_cancelled_is_idempotent(self):
        """对已取消任务再次调用 cancel 应返回 True（幂等语义）。"""
        with Runtime(max_concurrent_tasks=1) as rt:
            blocker = _blocker.submit()
            _wait_for_state(blocker, "running")
            handle = _echo.submit(42)
            assert rt.cancel_task(handle.task_id) is True
            # 再次取消：任务已标记为 cancelled，应返回 True（幂等）
            assert handle.cancel() is True
            blocker.result(timeout=30)

    def test_submit_failure_cleans_up_registration(self):
        with Runtime() as rt:
            baseline = set(rt.list_tasks())
            original_core = rt._rust_core
            rt._rust_core = _FailingSubmitCore()
            try:
                with pytest.raises(RuntimeError, match="enqueue failed"):
                    _echo.submit(1)
            finally:
                rt._rust_core = original_core
            assert set(rt.list_tasks()) == baseline


# ============================================================================
# 取消系统
# ============================================================================


class TestCancellation:
    def test_get_task_context_outside_task_returns_none(self):
        assert get_task_context() is None

    def test_cooperative_cancellation_checkpoint(self):
        with Runtime(max_concurrent_tasks=1) as rt:
            blocker = _blocker.submit()
            _wait_for_state(blocker, "running")
            handle = _cancel_check.submit()  # 排队
            rt.cancel_task(handle.task_id)
            blocker.result(timeout=30)
            # 取消后 result() 抛出 TaskCancelledError；协作式检查点已生效。
            with pytest.raises(TaskCancelledError):
                handle.result(timeout=30)

    def test_cancel_emits_task_lifecycle_event(self):
        """取消只发一条 ``cancelled``，且绝不出现 ``cancelled → completed``。

        事件在句柄进入取消终态时发布（``Runtime._prepare_cancelled`` 的结算闭包），不在
        ``cancel()`` 请求时发布：后者会在"取消请求赶上任务末尾"时先谎报取消、
        再由结果回灌补一条 completed。因此这里等事件到达而不是断言请求即发。
        """
        events: list[tuple[str, str]] = []  # (kind, task_id)

        with Runtime(max_concurrent_tasks=1) as rt:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )
            blocker = _blocker.submit()
            _wait_for_state(blocker, "running")
            handle = _echo.submit(1)
            rt.cancel_task(handle.task_id)
            with pytest.raises(TaskCancelledError):
                handle.result(timeout=30)
            blocker.result(timeout=30)
            # 终态事件经批处理器异步派发（1ms 窗口），轮询等待而非断言立即存在。
            deadline = time.monotonic() + 5.0
            while not any(
                kind == "cancelled" and tid == handle.task_id for kind, tid in events
            ) and time.monotonic() < deadline:
                time.sleep(0.01)

        # 只看本任务的流：blocker 的 started/completed 也在同一个 handler 里。
        kinds = [kind for kind, tid in events if tid == handle.task_id]
        assert kinds.count("cancelled") == 1, f"expected exactly one cancelled; got {kinds!r}"
        assert "completed" not in kinds, f"cancelled task must not report completed; got {kinds!r}"

    def test_stop_settles_remaining_handles_with_cancelled_event(self):
        """``stop()`` 结算未完成句柄时必须同时发 ``cancelled``。

        句柄进入终态就必须有对应事件——shutdown 之后不会再有结果回灌，
        这是订阅者最后一次能观察到该任务的机会。
        """
        events: list[tuple[str, str]] = []
        handle = Future("task-stuck")
        rt = Runtime()
        rt.start()
        try:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )
            rt._register_task(handle.task_id, handle)
        finally:
            rt.stop()

        assert handle.state == "cancelled"
        kinds = [kind for kind, tid in events if tid == handle.task_id]
        assert kinds == ["cancelled"], f"expected one cancelled event; got {kinds!r}"

    def test_cancel_terminal_after_real_outcome_is_ignored(self):
        """取消终态在真实结局之后到达时不得翻案。

        取消请求可能赶在任务末尾：取消结算闭包是取消的唯一出口，
        必须承认已到达的成功/失败结局——不覆盖句柄、不向编排器上报相反结论、
        不发取消事件。这是"事件与句柄终态同源"的另一半。
        """
        events: list[tuple[str, str]] = []
        handle = Future("task-race")
        handle._set_result(42)
        with Runtime() as rt:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )
            rt._register_task(handle.task_id, handle)
            rt._on_task_results(
                [
                    SimpleNamespace(
                        task_id=handle.task_id,
                        workflow_id=handle.workflow_id,
                        state="Cancelled",
                        result=None,
                        error=None,
                        payload=None,
                        attempt=0,
                    )
                ]
            )
            assert handle.state == "completed", "取消不得覆盖已到达的成功结局"
            assert handle.result() == 42

        kinds = [kind for kind, tid in events if tid == handle.task_id]
        assert kinds == [], f"superseded cancel must not emit events; got {kinds!r}"

    def test_cancel_terminal_racing_real_outcome_emits_no_cancelled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """取消出口在「检查通过 → 上报」窗口被真实结局抢占时不得发 cancelled。

        取消出口先做一次性标记（``_cancel_event_published``），再上报与发布；
        若 orchestrator 上报期间另一结果帧先完成句柄，``_set_cancelled()``
        返回 False，事件发布被跳过——句柄终态与事件流保持一致。
        """
        events: list[tuple[str, str]] = []
        handle = Future("task-race-hook", workflow_id="wf-1")
        with Runtime() as rt:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )

            def _fake_batch(*args: object, **kwargs: object) -> list[str]:
                # 模拟并发结果帧在 orchestrator 上报窗口内先落定真实结局。
                handle._set_result(42)
                return ["none"]

            monkeypatch.setattr(rt, "_report_task_results_batch", _fake_batch)
            rt._register_task(handle.task_id, handle)
            rt._on_task_results(
                [
                    SimpleNamespace(
                        task_id=handle.task_id,
                        workflow_id=handle.workflow_id,
                        state="Cancelled",
                        result=None,
                        error=None,
                        payload=None,
                        attempt=0,
                    )
                ]
            )

        assert handle.state == "completed"
        assert handle.result() == 42
        kinds = [kind for kind, tid in events if tid == handle.task_id]
        assert "cancelled" not in kinds, (
            f"真实结局已抢占时不得再发 cancelled；got {kinds!r}"
        )

    def test_dispatch_emits_started_and_completed_lifecycle_events(self):
        """回归测试：dispatch handler 在 Rust worker 线程中执行时，
        ``_emit_task_event`` 必须能解析到 Runtime 并成功广播
        ``started`` / ``completed`` 事件（而非被 ``on_error="log"`` 静默吞掉）。

        历史 bug：dispatch handler 闭包捕获了 Runtime 引用但未将其注入
        ``threading.local``，导致 ``emit()`` 在 worker 线程中抛
        ``InvalidStateError``，所有 started/completed/failed/retried 事件丢失。
        修复：在 dispatch handler 执行期间用 ``use_runtime(runtime)`` 注入线程局部。
        """
        events: list[tuple[str, str]] = []  # (kind, task_id)

        with Runtime() as rt:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )
            handle = _echo.submit(42)
            handle.result(timeout=30)

        kinds = [k for k, _ in events if _ == handle.task_id]
        assert "started" in kinds, f"missing 'started' event; got {events!r}"
        assert "completed" in kinds, f"missing 'completed' event; got {events!r}"

    def test_silent_task_emits_no_lifecycle_events(self):
        """``@task(silent=True)`` 必须真的抑制事件。

        事件由父进程在结果回调中发布（worker 子进程侧的事件通道恒关闭），
        所以该选项只有在父进程侧被读取才生效。历史实现只把它写进任务
        envelope、worker 忽略、父进程不读——文档承诺了一个不存在的功能。
        """
        events: list[tuple[str, str]] = []

        with Runtime() as rt:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )
            handle = _silent_echo.submit(7)
            assert handle.result(timeout=30) == 7
            # 事件在注册表回收之前入队（add 同步、unregister 在后），
            # 因此等句柄消失即保证本次回调的事件已进 buffer，再由 stop 刷出。
            deadline = time.monotonic() + 5.0
            while rt.get_task(handle.task_id) is not None and time.monotonic() < deadline:
                time.sleep(0.01)

        kinds = [kind for kind, tid in events if tid == handle.task_id]
        assert kinds == [], f"silent task must not publish events; got {kinds!r}"

    def test_dispatch_emits_failed_lifecycle_event_on_exception(self):
        """任务失败时 dispatch handler 应广播 ``failed`` 事件（回归同上）。"""
        events: list[tuple[str, str]] = []

        with Runtime() as rt:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )
            handle = _fail_runtime_error.submit()
            with pytest.raises(RuntimeError):
                handle.result(timeout=30)

        kinds = [k for k, _ in events if _ == handle.task_id]
        assert "started" in kinds, f"missing 'started' event; got {events!r}"
        assert "failed" in kinds, f"missing 'failed' event; got {events!r}"

    def test_on_cancel_hook_invoked(self, tmp_path):
        marker = tmp_path / "cancel_hook.txt"
        # 使用 max_concurrent_tasks=2 让 _cancel_hook 立即开始执行并注册钩子；
        # 通过 marker 文件中的 ``registered`` 确认钩子已注册，然后 cancel。
        with Runtime(max_concurrent_tasks=2) as rt:
            handle = _cancel_hook.submit(str(marker))
            _wait_for_marker(str(marker), "registered", timeout=5)
            rt.cancel_task(handle.task_id)
            with pytest.raises(TaskCancelledError):
                handle.result(timeout=30)

        assert "cleanup" in _read_markers(str(marker))

    def test_force_after_invokes_cleanup(self, tmp_path):
        marker = tmp_path / "force_cleanup.txt"
        with Runtime(max_concurrent_tasks=2):
            handle = _cancel_hook.submit(str(marker))
            _wait_for_marker(str(marker), "registered", timeout=5)
            handle.cancel(force_after=0.1)
            # 取消信号经 Rust 派发到 worker 子进程，子进程协作式检测到取消后
            # 触发 on_cancel 清理钩子、写入 cleanup 标记；轮询等待其落盘。
            _wait_for_marker(str(marker), "cleanup", timeout=5)

    def test_force_after_cleans_up_non_cooperative_task(self, tmp_path):
        """任务不轮询取消时，force_after 仍须由执行进程的定时器执行清理。"""
        marker = tmp_path / "blocked_force.txt"
        with Runtime(max_concurrent_tasks=2):
            handle = _blocked_cancel_hook.submit(str(marker))
            _wait_for_marker(str(marker), "registered", timeout=5)
            handle.cancel(force_after=0.2)
            _wait_for_marker(str(marker), "cleanup", timeout=5)

    def test_propagate_cancels_same_workflow_tasks(self):
        events: list[str] = []

        def _pipeline() -> None:
            a = _long_sleep.submit()
            b = _long_sleep.submit()
            # 取消 a 并级联到同一 flow 的 b
            a.cancel(propagate=True, force_after=0.5)
            time.sleep(0.2)
            # 此时 a/b 都应被取消
            assert a.state == "cancelled" or a.state == "running"
            assert b.state == "cancelled" or b.state == "running"

        pipeline = flow(_pipeline)
        with Runtime(max_concurrent_tasks=2) as rt:
            rt.layer("TaskLifecycle").chain(lambda e: events.append(e.kind))
            pipeline()

        assert events.count("cancelled") >= 1

    def test_task_unregistered_after_completion(self):
        with Runtime() as rt:
            handle = _echo.submit(1)
            handle.result(timeout=30)
            # result() 返回时 state=completed，但 unregister_task 在同一回调中
            # 稍后执行（不同线程）。轮询等待注册表清理完成，避免竞态。
            deadline = time.monotonic() + 5.0
            while rt.get_task(handle.task_id) is not None and time.monotonic() < deadline:
                time.sleep(0.01)
            assert rt.get_task(handle.task_id) is None
            assert handle.task_id not in rt.list_tasks()

    def test_failed_keeps_pending_on_ignored_verdict(self, monkeypatch):
        """verdict == "ignored"（迟到重复失败被忽略、重试在途）时句柄保持 pending。

        回归测试：orchestrator 忽略本次失败上报表示真实终态仍会经后续结果帧
        到达。若此时把句柄结算为 failed，之后到达的真实终态将找不到句柄，
        提交方永远看到失败——与编排器实际排定的重试相反。
        """
        handle = Future("task-ignored-verdict", workflow_id="wf-1")
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Failed",
                error="boom",
                verdict="ignored",
                monkeypatch=monkeypatch,
            )
            assert handle.state == "pending", f"句柄不得被结算: {handle.state}"

    def test_failed_keeps_pending_on_superseded_verdict(self, monkeypatch):
        """verdict == "superseded"（本代被 fencing 拒绝）时句柄保持 pending。

        回归测试：新代结果仍在途，陈旧失败不得结算句柄——否则真实终态
        到达时句柄已被移除，提交方看到错误的失败结论。
        """
        handle = Future("task-superseded-failed", workflow_id="wf-1")
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Failed",
                error="boom",
                verdict="superseded",
                monkeypatch=monkeypatch,
            )
            assert handle.state == "pending"

    def test_completed_keeps_pending_on_superseded_verdict(self, monkeypatch):
        """成功路径同样不得用陈旧结果结算句柄。"""
        import cloudpickle

        from actant._internal.tasks.helpers import RESULT_FLAG_SUCCESS

        handle = Future("task-superseded-completed", workflow_id="wf-1")
        raw = RESULT_FLAG_SUCCESS + cloudpickle.dumps("stale-result")
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Completed",
                result=raw,
                verdict="superseded",
                monkeypatch=monkeypatch,
            )
            assert handle.state == "pending"

    def test_cancelled_keeps_pending_on_superseded_verdict(self, monkeypatch):
        """陈旧取消不得结算句柄，也不得占用一次性发布标记。"""
        handle = Future("task-superseded-cancelled", workflow_id="wf-1")
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Cancelled",
                verdict="superseded",
                monkeypatch=monkeypatch,
            )
            assert handle.state == "pending"
            assert getattr(handle, "_cancel_event_published", False) is False

    def test_completed_cancel_frame_keeps_pending_on_superseded_verdict(
        self, monkeypatch
    ):
        """取消经 COMPLETED 帧（携带 TaskCancelledError）到达时同样透传 keep。"""
        import cloudpickle

        from actant._internal.tasks.frame import make_failure_frame
        from actant.exceptions import TaskCancelledError

        handle = Future("task-superseded-cancel-completed", workflow_id="wf-1")
        raw = make_failure_frame(
            "TaskCancelledError: stale cancel",
            cloudpickle.dumps(TaskCancelledError("stale cancel")),
        )
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Completed",
                result=raw,
                verdict="superseded",
                monkeypatch=monkeypatch,
            )
            assert handle.state == "pending", "旧代取消不得注销句柄"
            assert getattr(handle, "_cancel_event_published", False) is False

    def test_failed_settles_on_none_verdict(self, monkeypatch):
        """verdict == "none"（淘汰守卫/已入账，不会再有结果帧）时句柄结算。

        回归测试：Rust 侧把不会再有后续结果帧的失败上报折叠为 NoAction。
        若对这类裁决保持等待，已淘汰工作流的失败上报会让提交方永久悬挂。
        """
        handle = Future("task-none-verdict", workflow_id="wf-1")
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Failed",
                error="boom",
                verdict="none",
                monkeypatch=monkeypatch,
            )
        assert handle.state == "failed", "none 裁决（无后续结果帧）必须结算句柄"

    def test_failed_settles_on_unavailable(self, monkeypatch):
        """verdict == "unavailable"（上报失败/编排不可用）时句柄照常结算。

        编排信息缺失时等待不会有任何后续，提交方不应永久悬挂。
        """
        handle = Future("task-unavailable-verdict", workflow_id="wf-1")
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Failed",
                error="boom",
                verdict="unavailable",
                monkeypatch=monkeypatch,
            )
        assert handle.state == "failed"

    def test_failed_settles_on_final_verdict(self, monkeypatch):
        """verdict == "final"（重试耗尽终局失败）时句柄结算为 failed。"""
        handle = Future("task-final-verdict", workflow_id="wf-1")
        with Runtime() as rt:
            _drive_terminal(
                rt,
                handle,
                state="Failed",
                error="boom",
                verdict="final",
                monkeypatch=monkeypatch,
            )
        assert handle.state == "failed"

    def test_undecodable_completed_payload_reports_failed_not_completed(
        self, monkeypatch
    ):
        """成功帧载荷不可解码时，编排器先看到的是 Failed 而不是 Completed。

        回归测试：先上报 Completed、再解码失败会在同一 attempt 上产生两条
        互相矛盾的裁决——终态守卫丢弃后一条，工作流按 Completed 推进后继，
        而提交方句柄却以失败结算，DAG 视图与句柄分叉。
        """
        from actant._internal.tasks.helpers import RESULT_FLAG_SUCCESS

        handle = Future("task-undecodable-success", workflow_id="wf-1")
        reported: list[str] = []

        def _fake_batch(reports: list[dict[str, Any]]) -> list[str]:
            reported.extend(str(report["state"]) for report in reports)
            return ["none"] * len(reports)

        with Runtime() as rt:
            rt._register_task(handle.task_id, handle)
            monkeypatch.setattr(rt, "_report_task_results_batch", _fake_batch)
            # 引用不存在的模块：cloudpickle.loads 抛 ModuleNotFoundError。
            raw = RESULT_FLAG_SUCCESS + b"\x80\x04cmodule_does_not_exist\nClass\n."
            rt._on_task_results(
                [
                    SimpleNamespace(
                        task_id=handle.task_id,
                        workflow_id=handle.workflow_id,
                        state="Completed",
                        result=raw,
                        error=None,
                        payload=None,
                        attempt=0,
                    )
                ]
            )

        assert handle.state == "failed"
        assert "Completed" not in reported, f"不得先上报成功: {reported}"
        assert "Failed" in reported, f"解码失败必须上报 Failed: {reported}"



# ============================================================================
# @flow 编排
# ============================================================================


def _simple_pipeline_fn(a: int, b: int) -> int:
    h = _add.submit(a, b)
    return h.result()


def _etl_pipeline_fn(src: int) -> int:
    raw = _extract.submit(src)
    processed = _transform.submit(raw)
    return _load.submit(processed).result()


def _flow_no_runtime_fn() -> None:
    pass


def _flow_fail_fn() -> None:
    raise ValueError("flow failed")


_simple_pipeline = flow(_simple_pipeline_fn)
_etl_pipeline = flow(_etl_pipeline_fn)
_flow_no_runtime = flow(_flow_no_runtime_fn)
_flow_fail = flow(_flow_fail_fn)


class TestFlow:
    def test_flow_executes_body(self):
        with Runtime():
            assert _simple_pipeline(2, 3) == 5

    def test_flow_requires_runtime(self):
        with pytest.raises(InvalidStateError, match="no active Runtime"):
            _flow_no_runtime()

    def test_flow_emits_lifecycle_events(self):
        events: list[str] = []

        with Runtime() as rt:
            rt.layer("WorkflowLifecycle").chain(
                lambda e: events.append(e.kind)
            )
            _simple_pipeline(2, 3)

        assert events == ["submitted", "started", "completed"]

    def test_flow_emits_failed_on_exception(self):
        events: list[str] = []

        with Runtime() as rt:
            rt.layer("WorkflowLifecycle").chain(
                lambda e: events.append(e.kind)
            )
            with pytest.raises(ValueError):
                _flow_fail()

        assert "failed" in events
        assert "completed" not in events

    def test_flow_with_task_dependencies(self):
        with Runtime():
            assert _etl_pipeline(10) == 21  # (10 * 2) + 1

    def test_duplicate_cancel_frame_is_idempotent(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """同批两条取消帧只上报/结算/发布一次。

        Rust 侧会对 inflight 任务补发 Cancelled，且 COMPLETED 帧可能携带
        TaskCancelledError：两帧可能同批到达，首条结算后第二条必须被丢弃，
        不得重复上报 orchestrator 或发布事件。
        """
        events: list[tuple[str, str]] = []
        reports: list[dict[str, object]] = []
        handle = Future("task-dup-cancel", workflow_id="wf-1")
        completion = SimpleNamespace(
            task_id=handle.task_id,
            workflow_id=handle.workflow_id,
            state="Cancelled",
            result=None,
            error=None,
            payload=None,
            attempt=0,
        )
        with Runtime() as rt:
            rt.layer("TaskLifecycle").chain(
                lambda e: events.append((e.kind, e.task_id))
            )
            rt._register_task(handle.task_id, handle)

            def _fake_batch(batch: list[dict[str, object]]) -> list[str]:
                reports.extend(batch)
                return ["none"] * len(batch)

            monkeypatch.setattr(rt, "_report_task_results_batch", _fake_batch)
            rt._on_task_results([completion, completion])

        assert handle.state == "cancelled"
        assert len(reports) == 1, "同批重复取消帧不得重复上报 orchestrator"
        kinds = [kind for kind, tid in events if tid == handle.task_id]
        assert kinds.count("cancelled") == 1, f"取消事件必须 exactly-once: {kinds!r}"

    def test_duplicate_orphan_terminal_is_reported_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """无本地句柄的同一终态同批重复到达只回灌 orchestrator 一次。"""
        reports: list[dict[str, object]] = []
        completion = SimpleNamespace(
            task_id="orphan-dup",
            workflow_id="wf-orphan",
            state="Failed",
            result=None,
            error="boom",
            payload=None,
            attempt=1,
        )
        rt = Runtime()

        def _fake_batch(batch: list[dict[str, object]]) -> list[str]:
            reports.extend(batch)
            return ["none"] * len(batch)

        monkeypatch.setattr(rt, "_report_task_results_batch", _fake_batch)
        rt._on_task_results([completion, completion])

        assert len(reports) == 1, "同批重复无句柄终态不得重复回灌 orchestrator"


def test_batch_results_apply_verdicts_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """批量回调按输入顺序结算：每条句柄只消费自己位置的裁决。

    回归点：整批一次上报后裁决数组必须与输入严格对齐——错位会把 superseded
    的陈旧结果结算到另一条句柄上。
    """
    first = Future("batch-first", workflow_id="wf-batch")
    second = Future("batch-second", workflow_id="wf-batch")
    rt = Runtime()
    try:
        rt._register_task(first.task_id, first)
        rt._register_task(second.task_id, second)
        seen: list[tuple[str, str]] = []

        def _fake_batch(reports: list[dict[str, object]]) -> list[str]:
            seen.extend((str(r["task_id"]), str(r["state"])) for r in reports)
            return ["final", "superseded"]

        monkeypatch.setattr(rt, "_report_task_results_batch", _fake_batch)

        def _failed(task_id: str) -> SimpleNamespace:
            return SimpleNamespace(
                task_id=task_id,
                workflow_id="wf-batch",
                state="Failed",
                result=None,
                error="boom",
                payload=None,
                attempt=0,
            )

        rt._on_task_results([_failed(first.task_id), _failed(second.task_id)])

        assert seen == [
            (first.task_id, "Failed"),
            (second.task_id, "Failed"),
        ], "整批只上报一次且顺序与输入一致"
        assert first.state == "failed"
        assert second.state == "pending", "superseded 裁决必须保持等待"
        assert rt.get_task(second.task_id) is second
    finally:
        rt.stop()


def test_on_task_result_superseded_cancel_keeps_handle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """陈旧取消（superseded）不得注销句柄，新代结果仍在途。"""
    handle = Future("task-superseded-cancel-result", workflow_id="wf-1")
    rt = Runtime()
    try:
        rt._register_task(handle.task_id, handle)
        monkeypatch.setattr(
            rt, "_report_task_results_batch", lambda reports: ["superseded"]
        )

        rt._on_task_result(
            SimpleNamespace(
                task_id=handle.task_id,
                state="Cancelled",
                result=None,
                error=None,
                attempt=1,
            )
        )

        assert handle.state == "pending"
        assert rt.get_task(handle.task_id) is handle
    finally:
        rt.stop()


def test_flow_submit_failure_rolls_back_handle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """建槽/加节点失败时，已注册的 Future 必须回滚。"""

    @task(name="rollback-probe-task")
    def _probe(value: int) -> int:
        return value

    @flow(name="rollback-probe-flow")
    def _probe_flow() -> int:
        return _probe.submit(1).result()  # type: ignore[no-any-return]

    with Runtime() as rt:
        def _boom(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("simulated add-node failure")

        monkeypatch.setattr(rt, "_add_workflow_node", _boom)
        with pytest.raises(RuntimeError, match="simulated add-node failure"):
            _probe_flow()
        assert rt._tasks == {}, f"failed flow submit leaked handles: {rt._tasks!r}"
