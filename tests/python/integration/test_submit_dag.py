"""声明式 DAG 提交（``Runtime.submit_dag``）的行为契约。

这里钉住三件事：

1. 整图一次提交即可执行：节点按 ``deps`` 派生边，根任务在内核侧入队；
2. 失败按工作流语义收敛（``Failed`` + error 文本），而不是停在 Running；
3. 与 flow 增量提交对同一张图给出相同结果——两条路径只是「谁建图」不同。

``deps`` 是**控制依赖**：声明期载荷已经固定，上游结果不会自动注入下游参数
（那是 flow 体阻塞解析才有的能力）。需要数据依赖时用 ``Ref``/``ValueStore``
自行传值，或改用 flow。
"""

from __future__ import annotations

import time

import pytest

from actant import Runtime, flow, task
from actant._internal.tasks.frame import decode_result_value
from actant.exceptions import ConfigError
from actant.workflow import DagNodeSpec

_TERMINAL = {"Completed", "Failed", "Cancelled"}


@task(name="dag_double")
def _double(x: int) -> int:
    return x * 2


@task(name="dag_boom")
def _boom() -> int:
    raise ValueError("boom")


@flow(name="dag_flow_ref", version=1)
def _flow_ref() -> int:
    a = _double.submit(2)
    b = _double.submit(3)
    return a.result() + b.result()


def _wait_terminal(rt: Runtime, workflow_id: str, timeout_s: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        summary = rt.get_workflow_state_summary(workflow_id)
        if summary and summary.get("state") in _TERMINAL:
            state = rt.get_workflow_state(workflow_id)
            assert state is not None
            return state
        time.sleep(0.02)
    raise AssertionError(
        f"workflow {workflow_id} 未在 {timeout_s}s 内终态: "
        f"{rt.get_workflow_state_summary(workflow_id)}"
    )


def _results(state: dict) -> dict[str, int]:
    out: dict[str, int] = {}
    for task_id, entry in (state.get("tasks") or {}).items():
        raw = entry.get("result")
        if raw:
            out[task_id] = decode_result_value(raw)
    return out


def test_declared_dag_runs_and_orders_by_deps(tmp_path) -> None:
    """三节点声明图：根任务并行、后继等两条边都满足后才执行。"""
    rt = Runtime(name="dag-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        rt.submit_dag(
            "dag-1",
            [
                DagNodeSpec(_double, (2,), task_id="a"),
                DagNodeSpec(_double, (3,), task_id="b"),
                DagNodeSpec(_double, (5,), task_id="c", deps=("a", "b")),
            ],
        )
        state = _wait_terminal(rt, "dag-1")
    finally:
        rt.stop()

    assert state["state"] == "Completed"
    assert _results(state) == {"a": 4, "b": 6, "c": 10}


def test_declared_dag_failure_marks_workflow_failed(tmp_path) -> None:
    """节点失败按工作流语义收敛：工作流 Failed 且 error 指向失败原因。"""
    rt = Runtime(name="dag-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        rt.submit_dag("dag-fail", [DagNodeSpec(_boom, task_id="boom")])
        state = _wait_terminal(rt, "dag-fail")
    finally:
        rt.stop()

    assert state["state"] == "Failed"
    assert "boom" in (state.get("error") or "")


def test_declared_dag_and_flow_produce_same_results(tmp_path) -> None:
    """同一张图两种建图方式结果一致（声明式不改变任务语义）。"""
    rt = Runtime(name="dag-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        flow_value = _flow_ref()
        rt.submit_dag(
            "dag-same",
            [
                DagNodeSpec(_double, (2,), task_id="x"),
                DagNodeSpec(_double, (3,), task_id="y"),
            ],
        )
        state = _wait_terminal(rt, "dag-same")
    finally:
        rt.stop()

    assert flow_value == 10
    assert sorted(_results(state).values()) == [4, 6]


def test_declared_dag_validation_errors(tmp_path) -> None:
    """重复 id / 未知依赖 / 空图在提交前失败，错误指向具体节点。"""
    rt = Runtime(name="dag-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        with pytest.raises(ValueError, match="不能为空"):
            rt.submit_dag("dag-empty", [])
        with pytest.raises(ValueError, match="id 重复"):
            rt.submit_dag(
                "dag-dup",
                [
                    DagNodeSpec(_double, (1,), task_id="same"),
                    DagNodeSpec(_double, (2,), task_id="same"),
                ],
            )
        with pytest.raises(ValueError, match="不在本次提交的节点集合内"):
            rt.submit_dag(
                "dag-dep",
                [DagNodeSpec(_double, (1,), task_id="only", deps=("missing",))],
            )
    finally:
        rt.stop()


def test_declared_dag_over_actor_limit_is_rejected(tmp_path) -> None:
    """整图超过 actor 报文上限（4 MiB）时报 ConfigError，而不是解码期静默失败。"""
    rt = Runtime(name="dag-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        blob = b"x" * (3 * 1024 * 1024)
        with pytest.raises(ConfigError, match="actor message"):
            rt.submit_dag(
                "dag-big",
                [
                    DagNodeSpec(_double, (blob,), task_id="a"),
                    DagNodeSpec(_double, (blob,), task_id="b"),
                ],
            )
    finally:
        rt.stop()


def test_declared_dag_where_falls_back_to_task_default(tmp_path) -> None:
    """`DagNodeSpec.where/needs` 省略时回落 `@task` 默认；`where={}` 显式取消。

    回退规则与 `timeout_ms`/`priority` 一致；缺失会让 `@task(where=...)` 在
    声明式路径上被静默丢弃。用真实编排驱动：不可满足的任务默认 where 让
    节点停在延后表并给出放置原因，显式 `{}` 清除约束后正常完成。
    """
    rt = Runtime(name="dag-fallback", data_dir=str(tmp_path / "data"))
    rt.start()
    try:

        @task(name="dag-fallback-unsat", where=lambda n: n.gpu == "impossible")
        def _unsat(x: int) -> int:
            return x

        wf_pending = "dag-fallback-pending"
        rt.submit_dag(wf_pending, [DagNodeSpec(_unsat, (1,), task_id="n1")])
        deadline = time.monotonic() + 10.0
        reason = None
        while time.monotonic() < deadline:
            rows = rt.pending_nodes(wf_pending) or []
            entry = next((r for r in rows if r["name"] == "dag-fallback-unsat"), None)
            if entry is not None and entry.get("reason"):
                reason = str(entry["reason"])
                break
            time.sleep(0.02)
        assert reason is not None, "任务默认 where 应经回退生效并给出放置延后原因"
        assert "where not satisfied" in reason

        wf_clear = "dag-fallback-clear"
        rt.submit_dag(
            wf_clear, [DagNodeSpec(_unsat, (1,), task_id="n1", where={})]
        )
        state = _wait_terminal(rt, wf_clear)
        assert _results(state).get("n1") == 1
    finally:
        rt.stop()
