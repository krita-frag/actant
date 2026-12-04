"""图语义（``GraphSemantics``）：同一张声明图，三种推进规则。

``submit_dag(..., semantics=...)`` 把「几个前驱成功才可派发」「前驱失败如何
剪枝」「工作流如何收尾」交给语义实现，选择随 DAG 持久化。这里用**同一张图**
在同一个 Runtime 里跑三种语义，只改一个参数：

- ``all_of``（默认）：全部前驱成功；任一前驱失败即剪掉整条下游锥。
- ``any_of``：任一前驱成功即派发；被放弃的竞争分支不拖累工作流结局。
- ``quorum:2``：前驱中成功两个即派发；凑不齐时合流被剪、工作流判失败。

三者的差别只有在「有分支失败」时才显现，所以两个场景各跑一遍：
两成功一失败（配额够）与一成功两失败（配额不够）。

语义跨重启的恢复由 Rust 侧
``recover_keeps_graph_semantics_when_dag_snapshot_missing`` 覆盖：那条用例
删掉 Dag 快照、只靠 journal 重建，断言恢复出的声明仍是 ``any_of``——
Python 侧同进程重开同一 data_dir 会撞 LMDB 的进程级环境锁，测不出这件事。
"""

from __future__ import annotations

import time

import pytest

from actant import Runtime, task
from actant._internal.tasks.frame import decode_result_value
from actant.workflow import DagNodeSpec

_TERMINAL = {"Completed", "Failed", "Cancelled"}


@task(name="gs_ok")
def _ok(value: int) -> int:
    return value


@task(name="gs_ok_slow")
def _ok_slow(value: int, delay_ms: int) -> int:
    time.sleep(delay_ms / 1000.0)
    return value


@task(name="gs_fail")
def _fail() -> int:
    raise RuntimeError("branch failed")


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


def _phases(state: dict) -> dict[str, str]:
    return {tid: entry["state"] for tid, entry in (state.get("tasks") or {}).items()}


def _results(state: dict) -> dict[str, int]:
    out: dict[str, int] = {}
    for task_id, entry in (state.get("tasks") or {}).items():
        raw = entry.get("result")
        if raw:
            out[task_id] = decode_result_value(raw)
    return out


def _submit(rt: Runtime, workflow_id: str, semantics: str, *, slow_ok: int, fails: int) -> dict:
    """提交「合流节点等三个前驱」的图，只改语义与成功/失败分支数。

    慢节点让失败**先于**前驱全部完成发生：否则合流节点可能已经跑完，
    剪枝逻辑就没有可观察的差别了（这条约束也是 `all_of` 断言的前提）。
    """
    nodes = [
        DagNodeSpec(_ok_slow, (1, slow_ok), task_id="a"),
        DagNodeSpec(_ok, (2,), task_id="b") if fails < 2 else DagNodeSpec(_fail, task_id="b"),
        DagNodeSpec(_ok, (3,), task_id="c") if fails < 1 else DagNodeSpec(_fail, task_id="c"),
        DagNodeSpec(_ok, (4,), task_id="join", deps=("a", "b", "c")),
    ]
    rt.submit_dag(
        workflow_id,
        nodes,
        semantics=semantics,
        failure_strategy="continue",
    )
    return _wait_terminal(rt, workflow_id)


def test_semantics_need_two_successes(tmp_path) -> None:
    """两成功一失败：只有 `all_of` 会剪掉合流。"""
    rt = Runtime(name="gs-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        all_of = _submit(rt, "gs-allof-2", "all_of", slow_ok=100, fails=1)
        any_of = _submit(rt, "gs-anyof-2", "any_of", slow_ok=100, fails=1)
        quorum = _submit(rt, "gs-quorum-2", "quorum:2", slow_ok=100, fails=1)
    finally:
        rt.stop()

    # all_of：c 先失败 ⇒ join 还在 Pending，被整条锥剪掉。
    assert _phases(all_of)["join"] == "Cancelled", _phases(all_of)
    assert all_of["state"] == "Failed"

    # any_of：a 完成即满足配额，join 照常执行；c 的失败不影响结局。
    assert _phases(any_of)["join"] == "Completed", _phases(any_of)
    assert any_of["state"] == "Completed"
    assert _results(any_of)["join"] == 4

    # quorum:2：a、b 两个成功即满足配额，join 同样执行。
    assert _phases(quorum)["join"] == "Completed", _phases(quorum)
    assert quorum["state"] == "Completed"
    assert _results(quorum)["join"] == 4


def test_semantics_quorum_not_met(tmp_path) -> None:
    """一成功两失败：`any_of` 仍能执行合流，`quorum:2` 凑不齐配额。"""
    rt = Runtime(name="gs-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        all_of = _submit(rt, "gs-allof-1", "all_of", slow_ok=100, fails=2)
        any_of = _submit(rt, "gs-anyof-1", "any_of", slow_ok=100, fails=2)
        quorum = _submit(rt, "gs-quorum-1", "quorum:2", slow_ok=100, fails=2)
    finally:
        rt.stop()

    assert _phases(all_of)["join"] == "Cancelled", _phases(all_of)
    assert all_of["state"] == "Failed"

    # any_of：一个成功就够，合流执行。
    assert _phases(any_of)["join"] == "Completed", _phases(any_of)
    assert any_of["state"] == "Completed"

    # quorum:2：配额再也凑不齐 ⇒ 合流被剪；成功了也不算契约兑现。
    assert _phases(quorum)["join"] == "Cancelled", _phases(quorum)
    assert quorum["state"] == "Failed"
    # 错误可见：既列出失败分支，也说明合流没等到配额。
    assert "branch failed" in (quorum.get("error") or "")


def test_unknown_semantics_is_rejected(tmp_path) -> None:
    """未注册的语义名在提交期报错，不静默回落到 all_of。"""
    rt = Runtime(name="gs-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        with pytest.raises(ValueError, match="invalid graph semantics"):
            rt.submit_dag(
                "gs-bad",
                [DagNodeSpec(_ok, (1,), task_id="a")],
                semantics="nope",
            )
        with pytest.raises(ValueError, match="invalid graph semantics"):
            rt.submit_dag(
                "gs-bad2",
                [DagNodeSpec(_ok, (1,), task_id="a")],
                semantics="quorum:0",
            )
    finally:
        rt.stop()
