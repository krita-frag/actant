"""子工作流提交位置的可执行契约。

`docs/architecture/framework-contract.md` §四 声明了两件事：

1. flow 体内可以调用另一个 flow——子工作流是独立工作流，父 flow 在该调用点
   同步等待它终态；
2. 任务执行体内**不能**提交——worker 子进程不持有 Runtime。

本文件把这两条钉成断言，且不做间接断言（比如只测"父 flow 能完成"），而是
直接测提交位置本身。
"""

from __future__ import annotations

import pytest

from actant import Runtime, flow, start_flow, task


@flow(name="sf_child", version=1)
def _child(x: int) -> int:
    return x + 1


@flow(name="sf_parent", version=1)
def _parent(x: int) -> int:
    # flow 体内调用子 flow：提交 + 本进程驱动，返回子工作流结果。
    return _child(x) * 10


@task(name="sf_nested_submit")
def _nested_submit(x: int) -> str:
    """在 worker 内尝试提交子工作流，返回结果或异常类型名。

    不让异常直接逃逸：跨进程的异常会被序列化再重抛，类型名在绑定层可能被
    归一化；这里断言的是"提交动作本身失败"，用类型名更确定。
    """
    try:
        start_flow("sf_child", x)
    except BaseException as exc:
        return type(exc).__name__
    return "submitted"


def test_flow_body_can_invoke_child_flow(tmp_path) -> None:
    """flow 体内调用子 flow 可用：父工作流拿到子工作流的返回值。"""
    rt = Runtime(name="sf-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        assert _parent(1) == 20
    finally:
        rt.stop()


def test_task_body_cannot_start_flow(tmp_path) -> None:
    """任务执行体内提交子工作流必须显式失败，不能静默成功或挂起。"""
    rt = Runtime(name="sf-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        outcome = _nested_submit.submit(1).result()
    finally:
        rt.stop()

    assert outcome == "InvalidStateError", (
        f"worker 内提交子工作流应因缺少 Runtime 失败，实际 {outcome!r}；"
        "若这里变成 'submitted'，说明内核新增了 worker 上行提交通道，"
        "须同步改写 framework-contract.md §四"
    )


@pytest.mark.parametrize("x", [0, 7])
def test_parent_flow_is_replayable_with_child(tmp_path, x: int) -> None:
    """父 flow 带子工作流调用时仍可重放：同一 data_dir 重启后结果一致。"""
    data_dir = str(tmp_path / f"data-{x}")
    first = Runtime(name="sf-node", data_dir=data_dir)
    first.start()
    try:
        assert _parent(x) == (x + 1) * 10
    finally:
        first.stop()

    second = Runtime(name="sf-node", data_dir=data_dir)
    second.start()
    try:
        assert _parent(x) == (x + 1) * 10
    finally:
        second.stop()
