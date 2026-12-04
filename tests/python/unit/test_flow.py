"""``actant._internal.flow`` 私有辅助函数单元测试（不依赖 Runtime）。"""
from __future__ import annotations

import gc
import importlib
import os
from pathlib import Path

import pytest

from actant._internal.flow import _safe_emit

_flow_module = importlib.import_module("actant._internal.flow")


class _EmitFaker:
    """用于模拟 ``emit`` 调用失败的 callable。"""

    def __init__(self, exc: Exception | None = None) -> None:
        self.exc = exc

    def __call__(self, *args: object, **kwargs: object) -> None:
        if self.exc is not None:
            raise self.exc


def test_safe_emit_on_error_log_swallows(monkeypatch: pytest.MonkeyPatch) -> None:
    # emit 经 _emit_capability_event 从 actant.effects 取用，替身打在真实缝上。
    monkeypatch.setattr("actant.effects.emit", _EmitFaker(RuntimeError("emit boom")))
    result = _safe_emit("wf1", "started", on_error="log")
    assert result is None


def test_host_lock_is_per_data_dir(tmp_path: Path) -> None:
    """host loop 锁按 data_dir 隔离：同目录共享、不同目录互不阻塞。"""

    class _Runtime:
        def __init__(self, data_dir: str) -> None:
            self._data_dir = data_dir

    first = _flow_module._host_lock(_Runtime(str(tmp_path / "a")))
    same = _flow_module._host_lock(_Runtime(str(tmp_path / "a") + "/"))
    other = _flow_module._host_lock(_Runtime(str(tmp_path / "b")))

    assert first is same
    assert first is not other

    # 弱引用缓存：没有调用方持有锁时条目可被回收，不随 data_dir 数量无界增长。
    key = os.path.realpath(str(tmp_path / "c"))
    transient = _flow_module._host_lock(_Runtime(str(tmp_path / "c")))
    assert key in _flow_module._HOST_LOCKS
    del transient
    gc.collect()
    assert key not in _flow_module._HOST_LOCKS


def test_host_once_isolates_poison_workflow(monkeypatch: pytest.MonkeyPatch) -> None:
    """单条工作流的准备失败不得中断整轮，后续工作流仍被驱动。"""
    import cloudpickle

    class _Runtime:
        def list_workflows(self) -> list[str]:
            return ["poison", "ok"]

        def _get_workflow_context_value(self, workflow_id: str, key: str) -> None:
            if workflow_id == "poison" and key == "@continue_args":
                raise RuntimeError("simulated poison carry lookup")
            return None

        def get_workflow_invocation(self, workflow_id: str) -> dict[str, object]:
            if workflow_id == "poison":
                raise RuntimeError("simulated poison invocation")
            return {"name": "ok_flow", "args": cloudpickle.dumps(((), {}))}

    class _Definition:
        func = staticmethod(lambda: None)
        timeout_ms = 0
        failure_strategy = None
        version = 0
        is_async = False
        where_expr = None
        placement_wait_ms = None

    class _Driver:
        def __init__(self) -> None:
            self.spawned: list[str] = []

        def spawn(self, workflow_id: str, run: object) -> bool:
            self.spawned.append(workflow_id)
            return True

    monkeypatch.setattr(
        _flow_module.FLOW_REGISTRY,
        "get",
        lambda name: _Definition() if name == "ok_flow" else None,
    )

    driver = _Driver()
    progressed = _flow_module._host_once(
        _Runtime(), [], timeout_ms=0, driver=driver
    )

    assert progressed is True
    assert driver.spawned == ["ok"]


def test_large_flow_result_async_threshold() -> None:
    assert _flow_module._should_persist_flow_result_async(b"x" * (8 * 1024 * 1024))
    assert not _flow_module._should_persist_flow_result_async(b"x" * 1024)


def test_host_once_reuses_scan_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """第二轮 active 不变时，不得重复读 invocation/carry/continuation。"""
    import cloudpickle

    class _Runtime:
        def __init__(self) -> None:
            self.invocation_reads = 0
            self.context_reads = 0

        def list_workflows(self) -> list[str]:
            return ["wf-a", "wf-b"]

        def get_workflow_invocation(self, workflow_id: str) -> dict[str, object]:
            self.invocation_reads += 1
            return {"name": "cached_flow", "args": cloudpickle.dumps(((1,), {}))}

        def _get_workflow_context_value(self, workflow_id: str, key: str) -> None:
            self.context_reads += 1
            return None

    class _Definition:
        func = staticmethod(lambda value: value)
        timeout_ms = 0
        failure_strategy = None
        where_expr = None
        placement_wait_ms = None
        version = 0
        is_async = False

    class _Driver:
        def spawn(self, workflow_id: str, run: object) -> bool:
            return True

    monkeypatch.setattr(
        _flow_module.FLOW_REGISTRY,
        "get",
        lambda name: _Definition() if name == "cached_flow" else None,
    )

    runtime = _Runtime()
    cache = _flow_module._HostScanCache()
    driver = _Driver()
    _flow_module._host_once(runtime, [], timeout_ms=0, driver=driver, cache=cache)
    first_invocation_reads = runtime.invocation_reads
    first_context_reads = runtime.context_reads
    assert first_invocation_reads == 2
    assert first_context_reads > 0

    _flow_module._host_once(runtime, [], timeout_ms=0, driver=driver, cache=cache)

    assert runtime.invocation_reads == first_invocation_reads
    assert runtime.context_reads == first_context_reads
    assert set(cache.replay) == {"wf-a", "wf-b"}


def test_host_once_does_not_cache_oversized_replay_args(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """超过缓存上限的入参不得跨轮驻留（常驻 host 的内存上界）。"""
    import cloudpickle

    big_args = cloudpickle.dumps(((b"x" * (2 * 1024 * 1024),), {}))

    class _Runtime:
        def __init__(self) -> None:
            self.invocation_reads = 0

        def list_workflows(self) -> list[str]:
            return ["wf-big"]

        def get_workflow_invocation(self, workflow_id: str) -> dict[str, object]:
            self.invocation_reads += 1
            return {"name": "big_flow", "args": big_args}

        def _get_workflow_context_value(self, workflow_id: str, key: str) -> None:
            return None

    class _Definition:
        func = staticmethod(lambda value: value)
        timeout_ms = 0
        failure_strategy = None
        where_expr = None
        placement_wait_ms = None
        version = 0
        is_async = False

    class _Driver:
        def spawn(self, workflow_id: str, run: object) -> bool:
            return True

    monkeypatch.setattr(
        _flow_module.FLOW_REGISTRY,
        "get",
        lambda name: _Definition() if name == "big_flow" else None,
    )

    runtime = _Runtime()
    cache = _flow_module._HostScanCache()
    driver = _Driver()
    _flow_module._host_once(runtime, [], timeout_ms=0, driver=driver, cache=cache)
    assert cache.replay == {}

    _flow_module._host_once(runtime, [], timeout_ms=0, driver=driver, cache=cache)
    assert runtime.invocation_reads == 2, "超限入参每轮重新读取，不驻留缓存"


def test_host_once_decodes_cached_args_fresh_each_round(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """缓存不得复用解码对象：flow 体原地改入参后，下一轮必须拿到原始值。"""
    import cloudpickle

    class _Runtime:
        def list_workflows(self) -> list[str]:
            return ["wf-mut"]

        def get_workflow_invocation(self, workflow_id: str) -> dict[str, object]:
            return {"name": "mut_flow", "args": cloudpickle.dumps((([1],), {}))}

        def _get_workflow_context_value(self, workflow_id: str, key: str) -> None:
            return None

    class _Definition:
        func = staticmethod(lambda value: value)
        timeout_ms = 0
        failure_strategy = None
        where_expr = None
        placement_wait_ms = None
        version = 0
        is_async = False

    captured: list[list[int]] = []

    def _fake_replay(func, workflow_id, args, kwargs, **options) -> None:
        captured.append(list(args[0]))
        args[0].append(99)

    class _Driver:
        def spawn(self, workflow_id: str, run: object) -> bool:
            run()  # type: ignore[operator]
            return True

    monkeypatch.setattr(_flow_module, "_replay_flow", _fake_replay)
    monkeypatch.setattr(
        _flow_module.FLOW_REGISTRY,
        "get",
        lambda name: _Definition() if name == "mut_flow" else None,
    )

    cache = _flow_module._HostScanCache()
    driver = _Driver()
    runtime = _Runtime()
    _flow_module._host_once(runtime, [], timeout_ms=0, driver=driver, cache=cache)
    _flow_module._host_once(runtime, [], timeout_ms=0, driver=driver, cache=cache)

    assert captured == [[1], [1]], "第二轮必须从原始字节重新解码，而非复用被改过的对象"


def test_host_once_isolates_driver_capacity_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """驱动容量不足只跳过当前工作流，不能中断整轮扫描。"""
    import cloudpickle

    from actant.exceptions import InvalidStateError

    class _Runtime:
        def list_workflows(self) -> list[str]:
            return ["full", "ok"]

        def _get_workflow_context_value(self, workflow_id: str, key: str) -> None:
            return None

        def get_workflow_invocation(self, workflow_id: str) -> dict[str, object]:
            return {"name": "ok_flow", "args": cloudpickle.dumps(((), {}))}

    class _Definition:
        func = staticmethod(lambda: None)
        timeout_ms = 0
        failure_strategy = None
        version = 0
        is_async = False
        where_expr = None
        placement_wait_ms = None

    class _Driver:
        def __init__(self) -> None:
            self.spawned: list[str] = []

        def spawn(self, workflow_id: str, run: object) -> bool:
            if workflow_id == "full":
                raise InvalidStateError("driver at capacity")
            self.spawned.append(workflow_id)
            return True

    monkeypatch.setattr(
        _flow_module.FLOW_REGISTRY,
        "get",
        lambda name: _Definition() if name == "ok_flow" else None,
    )

    driver = _Driver()
    progressed = _flow_module._host_once(_Runtime(), [], timeout_ms=0, driver=driver)

    assert progressed is True
    assert driver.spawned == ["ok"]


def test_safe_emit_on_error_raise_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    exc = RuntimeError("emit boom")
    monkeypatch.setattr("actant.effects.emit", _EmitFaker(exc))
    with pytest.raises(RuntimeError, match="emit boom"):
        _safe_emit("wf1", "started", on_error="raise")


def test_safe_emit_on_error_collect_returns(monkeypatch: pytest.MonkeyPatch) -> None:
    exc = RuntimeError("emit boom")
    monkeypatch.setattr("actant.effects.emit", _EmitFaker(exc))
    result = _safe_emit("wf1", "started", on_error="collect")
    assert result is exc


class _ExplodingContext:
    """``_cancel`` 抛错的协作上下文（模拟单个任务取消失败）。"""

    def _cancel(self, *, force_after: float | None = None) -> None:
        raise RuntimeError("cancel boom")


class _RecordingCore:
    def __init__(self) -> None:
        self.cancelled: list[str] = []
        self.broadcast: list[tuple[str, str]] = []

    def cancel_task(self, task_id: str) -> None:
        self.cancelled.append(task_id)

    def broadcast_cancel(self, task_id: str, workflow_id: str) -> None:
        self.broadcast.append((task_id, workflow_id))


def test_cancel_flow_tasks_continues_on_single_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """单个任务取消失败不应阻止同 workflow 其他任务被取消。

    用真实 ``Future`` 与未 start 的 ``Runtime``：取消协议本身不走替身，
    替身只提供「任务表 + Rust core」这两样能力，因此这里验证的是 flow 失败
    兜底真实走的代码路径。
    """
    import actant._internal.context as context_mod
    from actant import Runtime
    from actant._internal.tasks.result import Future

    rt = Runtime()
    rt._rust_core = _RecordingCore()
    handles = {
        "t1": Future("t1", workflow_id="wf1"),
        "t2": Future("t2", workflow_id="wf1", context=_ExplodingContext()),  # type: ignore[arg-type]
        "t3": Future("t3", workflow_id="wf1"),
        "t4": Future("t4", workflow_id="wf2"),
    }
    for task_id, handle in handles.items():
        rt._tasks[task_id] = handle
    monkeypatch.setattr(context_mod, "get_current_runtime", lambda: rt)

    _flow_module._cancel_flow_tasks("wf1")

    assert handles["t1"].state == "cancelled"
    assert handles["t2"].state == "pending"  # 取消失败的任务未被标记
    assert handles["t3"].state == "cancelled"  # 失败后仍继续
    assert handles["t4"].state == "pending"  # 不同 workflow 不受影响


def test_cancel_flow_tasks_no_runtime_returns() -> None:
    """无活跃 Runtime 时直接返回。"""
    import actant._internal.context as context_mod

    monkeypatch = pytest.MonkeyPatch()
    with monkeypatch.context() as m:
        m.setattr(context_mod, "get_current_runtime", lambda: None)
        _flow_module._cancel_flow_tasks("wf1")


def test_flow_rejects_invalid_failure_strategy() -> None:
    """非法 failure_strategy 在装饰时抛 ValueError（而非提交时才失败）。"""
    with pytest.raises(ValueError, match="failure_strategy"):

        @_flow_module.flow(failure_strategy="explode")  # type: ignore[untyped-decorator]
        def my_flow() -> None:
            return None


def test_flow_accepts_valid_failure_strategies() -> None:
    """合法 failure_strategy（含 None 默认）装饰时不报错。"""

    @_flow_module.flow(failure_strategy="fail_fast")  # type: ignore[untyped-decorator]
    def flow_fail_fast() -> None:
        return None

    @_flow_module.flow(failure_strategy="continue")  # type: ignore[untyped-decorator]
    def flow_continue() -> None:
        return None

    @_flow_module.flow  # type: ignore[untyped-decorator]
    def flow_default() -> None:
        return None


def test_wait_signal_rejects_reserved_prefix_outside_flow() -> None:
    """`@` 前缀是引擎合成等待点（timer/suspend）的保留命名空间。

    名字本身的非法性先于 flow 上下文检查：撞名会让业务信号与合成等待点
    互相命中，且该分支无需 flow 状态即可直接单测。
    """
    with pytest.raises(Exception, match="不能以 '@' 开头"):
        _flow_module.wait_signal("@timer-2")


def test_flow_handle_result_guarded_in_event_loop() -> None:
    """``FlowHandle.result`` 在 event loop 线程上立即报错，不冻结循环等待。

    终态等待是 park 阻塞循环；async 用户误调用必须拿到可操作的错误
    （与 ``Future.result`` / ``gather`` 同一口径），而不是把整个循环
    卡到超时。
    """
    import asyncio

    from actant._internal.flow import FlowHandle
    from actant.exceptions import BlockingInEventLoopError

    async def _call_in_loop() -> None:
        handle = FlowHandle(runtime=object(), workflow_id="wf-guard", flow_name="f")
        with pytest.raises(BlockingInEventLoopError):
            handle.result(timeout_ms=10)

    asyncio.run(_call_in_loop())
