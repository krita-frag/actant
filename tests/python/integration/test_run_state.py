"""RunState 集成：真实驱动 flow / task 后查询状态视图。"""

from __future__ import annotations

from typing import Any

from actant import Runtime, flow, task
from actant.tasks import RunState
from actant.workflow import current_workflow_id


@task(name="run_state_double")
def _double(x: int) -> int:
    return x * 2


def test_flow_run_state_projection() -> None:
    """flow 与节点状态能从真实 Orchestrator 快照投影出来。"""
    captured: dict[str, Any] = {}

    @flow(name="wf-run-state")
    def pipeline(x: int) -> int:
        captured["workflow_id"] = current_workflow_id()
        return _double.submit(x).result()

    with Runtime() as runtime:
        assert pipeline(3) == 6
        workflow_id = captured["workflow_id"]
        flow_state = runtime.get_workflow_run_state(workflow_id)
        node_states = runtime.get_workflow_node_run_states(workflow_id)

    assert isinstance(flow_state, RunState)
    assert (flow_state.type, flow_state.name) == ("completed", "Completed")
    assert flow_state.is_final
    assert node_states, "workflow snapshot must contain node states"
    assert all(state.type == "completed" for state in node_states.values())


def test_async_result_run_state() -> None:
    """执行中的句柄终态可投影为 RunState。"""
    with Runtime():
        handle = _double.submit(4)
        assert handle.result(timeout=30) == 8
        state = handle.run_state()

    assert isinstance(state, RunState)
    assert (state.type, state.name) == ("completed", "Completed")
    assert state.is_final
