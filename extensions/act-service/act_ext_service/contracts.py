"""CLI / TUI 共用的协议语义与客户端输入解析。

这里只放**纯函数**：不读文件、不访问网络、不依赖 Textual 或 argparse。
CLI 与 TUI 的展示层各自保留输出格式、键位与颜色；同一份协议规则只在此实现，
避免两处手工同步。
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from typing import Any

__all__ = [
    "TERMINAL_STATES",
    "TERMINAL_STATE_TYPES",
    "decode_signal_payload",
    "discover_wait_points",
    "is_terminal",
    "normalize_state",
    "parse_definition_spec",
    "parse_submit_args",
    "progress_counts",
    "task_row",
    "workflow_view",
]

#: 协议 wire 口径的终态（首字母大写）。服务端 SSE 收尾也使用同一集合。
TERMINAL_STATES = frozenset({"Completed", "Failed", "Cancelled"})

#: 规范化后的小写终态 type；客户端展示与过滤统一使用它。
TERMINAL_STATE_TYPES = frozenset({"completed", "failed", "cancelled"})


def normalize_state(raw: Any) -> str:
    """协议 phase 字符串 → 小写 type；空值/未知值不抛错。"""
    text = str(raw or "").strip()
    return text.lower() if text else "unknown"


def is_terminal(raw: Any) -> bool:
    """协议 state 是否终态（大小写不敏感）。"""
    return normalize_state(raw) in TERMINAL_STATE_TYPES


def progress_counts(summary: Mapping[str, Any]) -> tuple[int | None, int | None]:
    """从状态摘要取 ``(succeeded, total)``；缺失时按 tasks 回退计算。"""
    succeeded = summary.get("succeeded_count")
    total = summary.get("total_count")
    tasks = summary.get("tasks")
    if not isinstance(succeeded, int) or isinstance(succeeded, bool):
        succeeded = None
    if not isinstance(total, int) or isinstance(total, bool):
        total = None
    if isinstance(tasks, Mapping):
        if succeeded is None:
            succeeded = sum(
                1
                for item in tasks.values()
                if isinstance(item, Mapping)
                and normalize_state(item.get("state")) == "completed"
            )
        if total is None:
            total = len(tasks)
    return succeeded, total


def workflow_view(summary: Mapping[str, Any]) -> dict[str, Any]:
    """状态摘要 → CLI / TUI 共用的工作流投影。

    ``state`` 保留协议原值；``state_type`` / ``terminal`` 是规范化口径。
    """
    raw_state = str(summary.get("state") or "")
    succeeded, total = progress_counts(summary)
    error = summary.get("error")
    return {
        "workflow_id": summary.get("workflow_id"),
        "state": raw_state,
        "state_type": normalize_state(raw_state),
        "terminal": is_terminal(raw_state),
        "failure_strategy": summary.get("failure_strategy"),
        "succeeded_count": succeeded,
        "total_count": total,
        "started_at_ms": summary.get("started_at_ms"),
        "error": str(error) if error else "",
    }


def task_row(task_id: str, task: Any) -> dict[str, Any]:
    """任务快照 → 有界诊断行；不输出 result 字节本身。"""
    payload = task if isinstance(task, Mapping) else {}
    result = payload.get("result")
    result_bytes = (
        len(result) if isinstance(result, (bytes, bytearray, memoryview)) else 0
    )
    return {
        "task_id": task_id,
        "state": payload.get("state"),
        "error": payload.get("error"),
        "retry_count": payload.get("retry_count"),
        "attempt": payload.get("attempt"),
        "has_result": result is not None,
        "result_bytes": result_bytes,
    }


def parse_submit_args(text: str) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """提交参数输入 → ``(args, kwargs)``。

    JSON 数组为位置参数、JSON 对象为关键字参数、其他 JSON 值为单个位置
    参数；空输入即无参。非法 JSON 抛 ``ValueError``。
    """
    if not text.strip():
        return (), {}
    value = json.loads(text)
    if isinstance(value, list):
        return tuple(value), {}
    if isinstance(value, dict):
        return (), value
    return (value,), {}


def decode_signal_payload(text: str) -> bytes:
    """信号输入 → 字节：``base64:`` 前缀按 base64 解码，其余按 UTF-8。

    非法 base64 抛 ``ValueError``；空输入为空字节。
    """
    if not text:
        return b""
    if text.startswith("base64:"):
        return base64.b64decode(text[len("base64:") :], validate=True)
    return text.encode("utf-8")


def parse_definition_spec(spec: str) -> tuple[str, int | None]:
    """解析 ``<name>`` 或 ``<name>@<version>``；非法输入抛 ``ValueError``。"""
    name, sep, raw_version = str(spec).partition("@")
    if not name:
        raise ValueError(f"invalid definition reference {spec!r}")
    if not sep:
        return name, None
    if not raw_version:
        raise ValueError(f"invalid definition reference {spec!r}: empty version")
    try:
        return name, int(raw_version)
    except ValueError as e:
        raise ValueError(
            f"invalid definition version {raw_version!r}: expected an integer"
        ) from e


def discover_wait_points(events: list[dict[str, Any]]) -> list[dict[str, str]]:
    """从 journal 提取等待点；``active == "1"`` 表示尚未收到信号。

    判据是客户端启发式：按 ``seq`` 顺序扫描，同一 ``wait_key`` 的最新事件在
    ``wait_point_registered`` 与 ``signal_received`` 之间取后者；其他解除形态
    保守地视为仍活跃。返回项按首次注册顺序排列。
    """
    latest: dict[str, str] = {}
    order: list[str] = []
    for event in events:
        kind = str(event.get("kind") or "")
        key = event.get("wait_key")
        if not isinstance(key, str) or not key:
            continue
        if kind not in {"wait_point_registered", "signal_received"}:
            continue
        if key not in latest:
            order.append(key)
        latest[key] = kind
    return [
        {"key": key, "active": "1" if latest[key] == "wait_point_registered" else ""}
        for key in order
    ]
