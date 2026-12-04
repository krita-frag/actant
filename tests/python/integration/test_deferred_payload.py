"""声明式图的数据依赖（``DependsOn``）：上游结果在派发时才搬进载荷。

与 ``flow`` 的差别：flow 体在提交时**阻塞**取上游结果再内联，所以图只能随
上游完成逐段长出来；``DependsOn`` 只记「这个参数来自哪个节点」，整图一次
声明，内核在**派发前**把前驱结果字节前置进载荷（``[0x03][n][len,data]...``），
worker 执行前按下标解出真实值。

这里钉住四件事：

1. 基本取值：两个上游的结果都能作为下游参数；
2. 自动补边：``DependsOn`` 隐含一条 DAG 边，不写 ``deps`` 也不会抢跑；
3. 嵌套容器（list / dict）里的引用同样生效；
4. 引用不存在的节点在提交期报错，错误指向具体节点。
"""

from __future__ import annotations

import time

import pytest

from actant import Runtime, task
from actant._internal.tasks.frame import decode_result_value
from actant.workflow import DagNodeSpec, DependsOn

_TERMINAL = {"Completed", "Failed", "Cancelled"}


@task(name="df_add")
def _add(a: int, b: int) -> int:
    return a + b


@task(name="df_double")
def _double(x: int) -> int:
    return x * 2


@task(name="df_slow")
def _slow(value: int, delay_ms: int) -> int:
    time.sleep(delay_ms / 1000.0)
    return value


@task(name="df_collect")
def _collect(payload, tail: int) -> str:
    """接收嵌套结构：``payload`` 里可能含跨节点引用。"""
    return f"{sorted(payload.items())}|{tail}"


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


def _results(state: dict) -> dict[str, object]:
    out: dict[str, object] = {}
    for task_id, entry in (state.get("tasks") or {}).items():
        raw = entry.get("result")
        if raw:
            out[task_id] = decode_result_value(raw)
    return out


def test_depends_on_feeds_upstream_results(tmp_path) -> None:
    """两个上游都是节点时，下游拿到的是它们的**结果**，不是 id。"""
    rt = Runtime(name="df-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        rt.submit_dag(
            "df-basic",
            [
                DagNodeSpec(_double, (3,), task_id="a"),
                DagNodeSpec(_double, (5,), task_id="b"),
                DagNodeSpec(_add, (DependsOn("a"), DependsOn("b")), task_id="join"),
            ],
        )
        state = _wait_terminal(rt, "df-basic")
    finally:
        rt.stop()

    assert state["state"] == "Completed", state.get("error")
    assert _results(state) == {"a": 6, "b": 10, "join": 16}


def test_depends_on_implies_edge(tmp_path) -> None:
    """只写 ``args`` 不写 ``deps``：数据依赖自动补边，下游不会抢跑。"""
    rt = Runtime(name="df-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        rt.submit_dag(
            "df-edge",
            [
                DagNodeSpec(_slow, (7, 150), task_id="slow"),
                # 没有 deps=(...)：边由 DependsOn 推出。
                DagNodeSpec(_double, (DependsOn("slow"),), task_id="fast"),
            ],
        )
        state = _wait_terminal(rt, "df-edge")
    finally:
        rt.stop()

    assert state["state"] == "Completed", state.get("error")
    # 抢跑会读到空值或占位，结果是确定性的 14 才说明边真的存在。
    assert _results(state) == {"slow": 7, "fast": 14}


def test_depends_on_inside_containers(tmp_path) -> None:
    """list / dict 里的引用同样被替换（按遍历顺序编号）。"""
    rt = Runtime(name="df-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        rt.submit_dag(
            "df-nested",
            [
                DagNodeSpec(_double, (1,), task_id="x"),
                DagNodeSpec(_double, (2,), task_id="y"),
                DagNodeSpec(
                    _collect,
                    ({"left": DependsOn("x"), "right": DependsOn("y")}, DependsOn("x")),
                    task_id="tail",
                ),
            ],
        )
        state = _wait_terminal(rt, "df-nested")
    finally:
        rt.stop()

    assert state["state"] == "Completed", state.get("error")
    assert _results(state)["tail"] == "[('left', 2), ('right', 4)]|2"


def test_depends_on_unknown_source_is_rejected(tmp_path) -> None:
    """引用不在本次提交里的节点（或自身）在提交期失败。"""
    rt = Runtime(name="df-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        with pytest.raises(ValueError, match="数据依赖 'missing' 不在本次提交的节点集合内"):
            rt.submit_dag(
                "df-missing",
                [DagNodeSpec(_double, (DependsOn("missing"),), task_id="solo")],
            )
        with pytest.raises(ValueError, match="数据依赖不能指向自身"):
            rt.submit_dag(
                "df-self",
                [DagNodeSpec(_double, (DependsOn("self"),), task_id="self")],
            )
        with pytest.raises(ValueError, match="source 不能为空"):
            DependsOn("")
    finally:
        rt.stop()
