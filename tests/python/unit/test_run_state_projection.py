"""RunState 投影：任务 / 流程状态视图的纯函数与句柄行为。"""

from __future__ import annotations

from actant._internal.tasks.result import Future
from actant._internal.view import (
    RunState,
    _flow_run_state,
    _task_run_state,
)


class TestSnapshotProjection:
    def test_flow_states(self) -> None:
        assert _flow_run_state({"state": "Pending"}).name == "Pending"
        running = _flow_run_state({"state": "Running"})
        assert (running.type, running.name) == ("running", "Running")
        completed = _flow_run_state({"state": "Completed"})
        assert completed.is_final
        failed = _flow_run_state({"state": "Failed", "error": "[actant:worker] x"})
        # 流程级错误保持 Failed（Crashed 是任务级概念）。
        assert (failed.type, failed.name, failed.message) == (
            "failed",
            "Failed",
            "[actant:worker] x",
        )

    def test_task_running_with_retry_count_is_retrying(self) -> None:
        state = _task_run_state({"state": "Running", "retry_count": 1, "attempt": 2})
        assert (state.type, state.name, state.attempt) == ("running", "Retrying", 2)

    def test_task_crash_and_attempt(self) -> None:
        state = _task_run_state(
            {"state": "Failed", "error": "[actant:worker] boom", "attempt": 4}
        )
        assert (state.type, state.name, state.attempt) == ("failed", "Crashed", 4)

    def test_unknown_state_degrades(self) -> None:
        state = _flow_run_state({"state": "Weird"})
        assert (state.type, state.name) == ("weird", "Weird")

    def test_to_dict(self) -> None:
        state = RunState("completed", "Completed", attempt=2, message="")
        assert state.to_dict() == {
            "type": "completed",
            "name": "Completed",
            "attempt": 2,
            "message": "",
            "is_final": True,
        }


class TestFutureRunState:
    def test_lifecycle(self) -> None:
        handle = Future("t-1")
        pending = handle.run_state()
        assert (pending.type, pending.name) == ("pending", "Pending")
        assert not pending.is_final

        handle._attempt = 2
        handle._set_running()
        running = handle.run_state()
        assert (running.type, running.name, running.attempt) == (
            "running",
            "Running",
            2,
        )

        handle._finish("completed", result=1)
        completed = handle.run_state()
        assert (completed.type, completed.name) == ("completed", "Completed")
        assert completed.is_final
