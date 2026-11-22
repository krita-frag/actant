"""驱动协议：``host_flows`` 委托可注入的 ``FlowDriver``，语义不变。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from actant import Runtime, flow, host_flows, start_flow, task, use_runtime
from actant.driver import EventLoopDriver, FlowDriver


@task(name="driver_unit_add_one")
def _add_one(value: int) -> int:
    return value + 1


@flow(name="driver-unit-injected")
def _injected_flow(value: int) -> int:
    return _add_one.submit(value).result()  # type: ignore[no-any-return]


class _RecordingDriver:
    """记录被驱动的工作流，并在当前线程执行（测试专用）。"""

    def __init__(self) -> None:
        self.spawned: list[str] = []

    def spawn(self, workflow_id: str, run: Callable[[], Awaitable[Any]]) -> bool:
        self.spawned.append(workflow_id)
        asyncio.run(run())
        return True

    def join(self) -> None:
        return None


def test_host_flows_delegates_to_injected_driver() -> None:
    recorder = _RecordingDriver()
    driver: FlowDriver = recorder
    with Runtime() as rt, use_runtime(rt):
        handle = start_flow("driver-unit-injected", 41, runtime=rt)
        driven = host_flows(runtime=rt, once=True, driver=driver)
        assert rt.get_workflow_result(handle.workflow_id) == 42

    assert recorder.spawned == [handle.workflow_id]
    assert driven == [handle.workflow_id]


def test_driver_error_propagates_from_host_flows() -> None:
    class _FailingDriver:
        def spawn(self, workflow_id: str, run: Callable[[], Awaitable[Any]]) -> bool:
            raise RuntimeError("driver failed")

        def join(self) -> None:
            return None

    with Runtime() as rt, use_runtime(rt):
        start_flow("driver-unit-injected", 1, runtime=rt)
        with pytest.raises(RuntimeError, match="driver failed"):
            host_flows(runtime=rt, once=True, driver=_FailingDriver())


def test_event_loop_driver_propagates_error_completed_before_join() -> None:
    """快速完成的失败不能因 done 回调先清空 in-flight 表而被 join 丢弃。"""
    import concurrent.futures

    driver = EventLoopDriver()
    try:
        future: concurrent.futures.Future[None] = concurrent.futures.Future()
        future.set_exception(RuntimeError("late boom"))
        driver._on_done("wf-late", future)

        with pytest.raises(RuntimeError, match="late boom"):
            driver.join()
    finally:
        driver.close()
