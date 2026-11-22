"""RunState：任务 / 流程运行状态的统一只读视图。

状态视图的薄投影——只做「粗粒度 type + 人类可读 name」的展示，
不新增 Rust 状态机、不引入额外持久化。字段全部从既有来源推导：

- ``TaskLifecycle`` 事件（:meth:`RunState.from_task_event`）；
- ``Runtime.get_workflow_state_summary`` / ``get_workflow_state`` 快照；
- Rust ``[actant:KIND] message`` 错误编码（复用
  :func:`actant.exceptions._decode_error_kind`）。

与引擎状态的区别：引擎的权威状态仍是 Rust ``Phase`` / Python 句柄 ``_state``；
``RunState`` 只是只读投影。它刻意不携带时间戳（事件与快照都不提供），
需要时间线时读 ``Runtime.get_workflow_journal`` 的 ``timestamp_ns``。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from actant.exceptions import _decode_error_kind

if TYPE_CHECKING:
    from actant.capabilities import TaskEvent

#: 终态集合（与 Rust ``Terminal for Phase`` 一致：Completed / Failed / Cancelled）。
_FINAL_TYPES = frozenset({"completed", "failed", "cancelled"})

#: 引擎 phase 字符串 → 展示名。未知 phase 回退为原字符串首字母大写。
_FLOW_NAMES = {
    "pending": "Pending",
    "running": "Running",
    "completed": "Completed",
    "failed": "Failed",
    "cancelled": "Cancelled",
}

#: 任务展示名：与流程相同的基线，另有 Crashed / Retrying 两个子态。
_TASK_NAMES = {**_FLOW_NAMES, "crashed": "Crashed", "retrying": "Retrying"}


def _normalize_type(state: Any) -> str:
    """把引擎 phase 字符串规范化为小写 type（未知值原样小写）。"""
    text = str(state or "").strip()
    return text.lower() if text else "unknown"


def _failed_name(error: Any) -> str:
    """失败展示名：worker 进程崩溃判为 Crashed，其余业务失败判为 Failed。"""
    kind, _ = _decode_error_kind(str(error or ""))
    return "Crashed" if kind == "worker" else "Failed"


@dataclass(frozen=True, slots=True)
class RunState:
    """任务或流程运行状态的只读快照。

    Attributes:
        type: 粗粒度机器状态（``pending`` / ``running`` / ``completed`` /
            ``failed`` / ``cancelled``）。
        name: 人类可读子态（``Pending`` / ``Running`` / ``Retrying`` /
            ``Crashed`` / ``Completed`` / ``Failed`` / ``Cancelled``）。
        attempt: 任务派发代数（流程状态恒为 0）。
        message: 失败 / 取消说明（无则为空串）。
    """

    type: str
    name: str
    attempt: int = 0
    message: str = ""

    @property
    def is_final(self) -> bool:
        """是否终态（不再有后续状态转换）。"""
        return self.type in _FINAL_TYPES

    def to_dict(self) -> dict[str, Any]:
        """转换为可 JSON 序列化的字典。"""
        return {
            "type": self.type,
            "name": self.name,
            "attempt": self.attempt,
            "message": self.message,
            "is_final": self.is_final,
        }

    @classmethod
    def from_task_event(cls, event: TaskEvent) -> RunState:
        """把一条 ``TaskLifecycle`` 事件投影为状态视图。

        ``retried`` 事件的 ``type`` 仍是 ``running``（重试是运行中的子态），
        ``attempt`` 取即将执行的 ``next_attempt``。
        """
        kind = event.kind
        if kind == "started":
            return cls("running", "Running", attempt=event.attempt)
        if kind == "retried":
            return cls(
                "running",
                "Retrying",
                attempt=event.next_attempt,
                message=event.error,
            )
        if kind == "completed":
            return cls("completed", "Completed", attempt=event.attempt)
        if kind == "cancelled":
            return cls("cancelled", "Cancelled", attempt=event.attempt)
        if kind == "failed":
            return cls(
                "failed",
                _failed_name(event.error),
                attempt=event.attempt,
                message=event.error,
            )
        # 未来新增 kind 的兜底：保留 type，展示名首字母大写，不抛错。
        return cls(kind, kind.capitalize())


def _flow_run_state(snapshot: Mapping[str, Any]) -> RunState:
    """从 ``get_workflow_state_summary`` / ``get_workflow_state`` 快照投影流程状态。"""
    run_type = _normalize_type(snapshot.get("state"))
    name = _FLOW_NAMES.get(run_type, run_type.capitalize())
    return RunState(run_type, name, message=str(snapshot.get("error") or ""))


def _task_run_state(task: Mapping[str, Any]) -> RunState:
    """从 ``get_workflow_state`` 的单个任务快照投影任务状态。"""
    run_type = _normalize_type(task.get("state"))
    error = task.get("error")
    if run_type == "failed":
        name = _failed_name(error)
    elif run_type == "running" and int(task.get("retry_count") or 0) > 0:
        # 重试已排定 / 新代在运行：展示为运行中的重试子态。
        name = "Retrying"
    else:
        name = _TASK_NAMES.get(run_type, run_type.capitalize())
    return RunState(
        run_type,
        name,
        attempt=int(task.get("attempt") or 0),
        message=str(error or ""),
    )
