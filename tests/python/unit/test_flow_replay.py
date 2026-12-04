"""续跑驱动单元测试：flow 定义登记、``host_flows`` 入口、``_replay_node_outcome``。

这些是"纯映射逻辑"的测试，与真实重放解耦：真实重放（已完成节点不重跑、
缺口节点补执行）由 ``tests/python/integration/test_flow_resume.py`` 覆盖。
"""

from __future__ import annotations

import sys
from types import SimpleNamespace
from typing import Any

import pytest

import actant._internal.runtime
from actant import Runtime, flow, host_flows
from actant._internal.flow import (
    _FlowState,
    _replay_node_outcome,
    _settle_flow_failure,
)
from actant.exceptions import InvalidStateError
from actant.workflow import FLOW_REGISTRY

_FLOW_MODULE = sys.modules["actant._internal.flow"]


class _FakeRuntime:
    """记录 ``_on_task_result`` 调用的假 Runtime（``_replay_node_outcome`` 的出参）。"""

    def __init__(self) -> None:
        self.results: list[Any] = []

    def _on_task_result(self, event: Any) -> None:
        self.results.append(event)


class _FakeHandle:
    """记录 ``_set_error`` 的假句柄。"""

    def __init__(self, task_id: str) -> None:
        self.task_id = task_id
        self.error: str | None = None

    def _set_error(self, message: str) -> None:
        self.error = message


class _SettleRuntime:
    """记录终态化选择的假 Runtime。"""

    def __init__(self) -> None:
        self.failed: list[tuple[str, str]] = []
        self.cancelled: list[str] = []

    def _fail_workflow(self, workflow_id: str, error: str) -> None:
        self.failed.append((workflow_id, error))

    def cancel_workflow(self, workflow_id: str) -> None:
        self.cancelled.append(workflow_id)


class TestSettleFlowFailure:
    """业务异常 → Failed；协程取消 → Cancelled，不能混为一谈。"""

    def test_business_exception_marks_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(actant._internal.runtime, "get_current_runtime", lambda: None)
        rt = _SettleRuntime()
        state = _FlowState("wf-fail")
        state.workflow_created = True

        _settle_flow_failure(rt, state, ValueError("boom"))

        assert rt.failed == [("wf-fail", "ValueError: boom")]
        assert rt.cancelled == []

    def test_cancelled_error_marks_cancelled(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import asyncio

        monkeypatch.setattr(actant._internal.runtime, "get_current_runtime", lambda: None)
        rt = _SettleRuntime()
        state = _FlowState("wf-cancel")
        state.workflow_created = True

        _settle_flow_failure(rt, state, asyncio.CancelledError())

        assert rt.cancelled == ["wf-cancel"]
        assert rt.failed == []


class TestFlowRegistry:
    """``@flow`` 导入登记定义；调用参数不在登记里（由 invocation 持久化）。"""

    def test_flow_registers_definition(self) -> None:
        @flow(name="unit-registered", version=2, timeout_ms=1234)
        def pipeline(src: str) -> None: ...

        definition = FLOW_REGISTRY.get("unit-registered")
        assert definition is not None
        assert definition.func.__name__ == "pipeline"
        assert definition.version == 2
        assert definition.timeout_ms == 1234
        # 装饰器暴露标记，供工具反查（与注册表一致）。
        assert getattr(pipeline, "__actant_flow_name__", None) == "unit-registered"
        assert getattr(pipeline, "__actant_flow_version__", None) == 2

    def test_definition_func_is_raw_function_not_wrapper(self) -> None:
        """登记的函数体必须是原函数。

        若登记的是 ``@flow`` 包装器，重放会再次进入包装器并生成**新的
        workflow_id**——"重放"静默退化成"新建工作流从头跑"，已完成节点全部重跑。
        """

        @flow(name="unit-raw-func")
        def pipeline() -> None: ...

        definition = FLOW_REGISTRY.get("unit-raw-func")
        assert definition is not None
        assert getattr(definition.func, "__actant_flow_name__", None) is None
        assert definition.func.__name__ == "pipeline"

    def test_host_flows_requires_runtime(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(actant._internal.runtime, "get_current_runtime", lambda: None)
        with pytest.raises(InvalidStateError):
            host_flows()

    def test_host_flows_skips_workflow_without_invocation(self) -> None:
        """非 flow 提交路径创建的工作流没有 invocation：跳过 + 不抛错。"""
        with Runtime() as rt:
            rt._submit_workflow("orphan-abcdef12")
            assert host_flows(runtime=rt) == []

    def test_host_flows_ignores_driver_close_after_runtime_stop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Runtime 先于 host 停止时，自动驱动的 close 失败属于关停次序。"""

        class _ClosingDriver:
            def close(self) -> None:
                raise InvalidStateError("Runtime not started")

        monkeypatch.setattr(_FLOW_MODULE, "EventLoopDriver", _ClosingDriver)
        with Runtime() as rt:
            assert host_flows(runtime=rt, once=True) == []


class TestReplayNodeOutcome:
    """``add_workflow_node`` 返回 ``created=False`` 时的四分支句柄重建。"""

    def test_completed_replays_result_through_ingest(self) -> None:
        rt = _FakeRuntime()
        handle = _FakeHandle("t-1")
        _replay_node_outcome(rt, handle, {"state": "Completed", "result": b"payload"})
        assert len(rt.results) == 1
        assert rt.results[0].state == "Completed"
        assert rt.results[0].result == b"payload"
        assert handle.error is None

    def test_failed_carries_history_error(self) -> None:
        rt = _FakeRuntime()
        handle = _FakeHandle("t-2")
        _replay_node_outcome(rt, handle, {"state": "Failed", "error": "boom"})
        assert rt.results[0].state == "Failed"
        assert rt.results[0].error == "boom"

    def test_failed_without_history_error_uses_placeholder(self) -> None:
        rt = _FakeRuntime()
        handle = _FakeHandle("t-2b")
        _replay_node_outcome(rt, handle, {"state": "Failed"})
        assert rt.results[0].error, "failed 分支必须带非空错误信息"

    def test_cancelled_marks_cancelled(self) -> None:
        rt = _FakeRuntime()
        handle = _FakeHandle("t-3")
        _replay_node_outcome(rt, handle, {"state": "Cancelled"})
        assert rt.results[0].state == "Cancelled"

    @pytest.mark.parametrize("state", ["Pending", "Running"])
    def test_in_flight_leaves_handle_waiting(self, state: str) -> None:
        """在途/排队节点：不重建终态，保持等待（结果经事件回灌）。"""
        rt = _FakeRuntime()
        handle = _FakeHandle("t-5")
        _replay_node_outcome(rt, handle, {"state": state})
        assert rt.results == []
        assert handle.error is None


def test_replay_node_outcome_accepts_simplenamespace_shape() -> None:
    """``outcome`` 实际来自 Rust dict → Python 侧为 dict；这里锁定字段名契约。"""
    rt = _FakeRuntime()
    handle = _FakeHandle("t-6")
    outcome = SimpleNamespace(state="Completed", result=b"x", error=None)
    # dict 形态（生产路径）与 Mapping 形态都应被接受。
    _replay_node_outcome(rt, handle, {"state": outcome.state, "result": outcome.result})
    assert rt.results[0].result == b"x"

def test_flow_name_with_colon_is_accepted() -> None:
    """flow 名可含 ':'（如 `team:job`）：字符集不限，存储层用长度前缀编码。

    workflow_id 进入 `workflow:{id}` journal 话题与结果分槽键，前缀扫描的
    歧义由长度前缀消除，因此无需在装饰期禁用分隔符。
    """
    from actant._internal.flow import flow

    @flow(name="a:b")
    def _some_flow() -> None:  # pragma: no cover - 仅验证装饰期不抛
        pass

    assert _some_flow.__actant_flow_name__ == "a:b"


def test_emit_terminal_cancelled_publishes_cancelled_kind(monkeypatch) -> None:
    """取消终态发布 cancelled 事件（而非 failed），与本地取消路径一致。"""
    import actant._internal.flow as flow_mod

    events = []
    # emit 经 _emit_capability_event 从 actant.effects 取用，替身打在真实缝上。
    monkeypatch.setattr("actant.effects.emit", lambda _cap, ev: events.append(ev))

    assert flow_mod._emit_terminal("wf-cancel-kind", {"error": "boom"}, "cancelled")
    assert [e.kind for e in events] == ["cancelled"]
    assert events[0].error == "boom"
