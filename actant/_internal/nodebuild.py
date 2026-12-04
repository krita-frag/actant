"""flow 与声明式 DAG 共用的节点构建。

两类提交（``@flow`` 增量提交、``Runtime.submit_dag`` 整图提交）都产出同一种
``_DagNode``。超时/优先级/放置/重试的回落规则与节点装配只维护在这里，
避免两条路径各自实现后出现重放指纹歧义。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from actant._internal.placement import (
    PlacementDecl,
    compile_placement,
    validate_needs,
)
from actant.actant import _DagNode, _RetryPolicy


def retry_policy_for(task: Any) -> Any:
    """任务的节点级重试策略；未声明重试时返回 ``None``。"""
    if task._retries <= 0:
        return None
    return _RetryPolicy(max_retries=task._retries, delay_ms=task._retry_delay_ms)


def resolve_node_options(
    task: Any,
    *,
    timeout_ms: int | None = None,
    priority: int | None = None,
    where: PlacementDecl = None,
    needs: Mapping[str, int] | None = None,
) -> tuple[int | None, int | None, list[Any] | None, dict[str, int] | None]:
    """按"调用点 > 任务默认"回落出节点的 ``(timeout, priority, where, needs)``。

    ``None`` 表示未给出并回落任务默认；显式 ``where={}`` / ``needs={}``
    表示清空继承来的约束。放置表达式在调用点给出时才编译（任务默认已在
    装饰期编译）。
    """
    resolved_timeout = (
        timeout_ms
        if timeout_ms is not None
        else (task._timeout_ms if task._timeout_ms > 0 else None)
    )
    resolved_priority = priority if priority is not None else task._priority
    where_expr = compile_placement(where) if where is not None else task._where_expr
    needs_map = validate_needs(needs) if needs is not None else task._needs
    return resolved_timeout, resolved_priority, where_expr, needs_map


def build_node(
    *,
    task_id: str,
    name: str,
    payload: bytes,
    timeout_ms: int | None,
    priority: int | None,
    where_expr: list[Any] | None,
    needs_map: dict[str, int] | None,
    retry: Any,
    inputs: Sequence[str] | None = None,
    placement_wait_ms: int | None = None,
) -> Any:
    """装配单个 ``_DagNode``；``retry`` / ``inputs`` 为空时保持默认。"""
    node = _DagNode(
        task_id=task_id,
        name=name,
        payload=payload,
        timeout_ms=timeout_ms,
        priority=priority,
        where=where_expr,
        needs=needs_map,
        placement_wait_ms=placement_wait_ms,
    )
    node.retry = retry
    if inputs:
        node.inputs = list(inputs)
    return node
