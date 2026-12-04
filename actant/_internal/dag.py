"""声明式 DAG 提交：把 ``(task, args, deps)`` 规格编译成内核节点列表。

与 ``@flow`` 增量提交的区别在**谁持有程序计数器**：

- flow 体是程序计数器：节点随执行逐段登记，每个节点一次 journal append；
- 本模块把整张图一次交给内核（:meth:`actant.Runtime.submit_dag`）：journal
  只有一个批次，图在执行前完整可见，取消与可视化才有完整对象。

节点的载荷在这里序列化（而不是在内核里）：内核只认 ``payload`` 字节，
``workflow_id`` 必须写进 v2 头部，否则 worker 回报的任务事件会归错工作流——
所以规格与序列化分两步：:class:`DagNodeSpec` 是纯数据，编译时才注入
``workflow_id``。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from actant._internal.nodebuild import (
    build_node,
    resolve_node_options,
    retry_policy_for,
)
from actant._internal.pool import Pool, resolve_pool_name, with_pool_claim
from actant._internal.tasks.helpers import _safe_serialize
from actant._internal.tasks.ref import _DeferredInput
from actant._internal.tasks.walk import walk_args


class DependsOn:
    """声明式图里"把这个前驱的结果当作参数值"的标记。

    写在 ``DagNodeSpec.args`` / ``kwargs`` 里，提交时不需要上游已存在——内核
    在派发前才把上游结果字节搬进载荷。``source`` 会自动补一条 DAG 边
    （数据依赖蕴含顺序依赖），不必在 ``deps`` 里重复声明。

    用法::

        DagNodeSpec(fetch, (url,), task_id="a")
        DagNodeSpec(merge, (DependsOn("a"), DependsOn("b"), 7), task_id="c")

    边界：结果随载荷内联，总字节受派发帧上限（4 MiB）约束；大值请让上游
    返回 ``Ref`` 句柄，而不是整个对象。同一个 ``source`` 出现多次会各占一个
    输入下标（重复搬运，不合并）。
    """

    __slots__ = ("source",)

    def __init__(self, source: str) -> None:
        if not source:
            raise ValueError("DependsOn: source 不能为空串")
        self.source = source

    def __repr__(self) -> str:
        return f"DependsOn({self.source!r})"


@dataclass(frozen=True, slots=True)
class DagNodeSpec:
    """声明式 DAG 的一个节点。

    字段语义与 ``Task.submit`` 的同名参数一致：``where`` / ``needs`` 构成放置
    声明，``priority`` 与 ``timeout_ms`` 覆盖任务自身配置，``pool`` 选择
    执行池，``deps`` 是上游节点 id（边由它派生，不再单独维护一份边表）。
    可选字段省略（``None``）时回落 ``@task`` 装饰的同名默认；``where={}``
    表示"无条件"，取消继承来的约束。

    ``task_id`` 省略时按声明顺序生成 ``t-0`` / ``t-1``…；需要被 ``deps``
    引用的节点应显式命名。长度受引擎键预算约束（超限在入图边界拒绝）。
    """

    task: Any
    args: tuple[Any, ...] = ()
    kwargs: Mapping[str, Any] = field(default_factory=dict)
    task_id: str | None = None
    deps: tuple[str, ...] = ()
    where: Any = None
    needs: Mapping[str, int] | None = None
    priority: int | None = None
    timeout_ms: int | None = None
    pool: Pool | str | None = None


def compile_nodes(
    workflow_id: str,
    specs: Sequence[DagNodeSpec],
) -> tuple[list[Any], list[tuple[str, str]]]:
    """把规格编译为 ``(_DagNode 列表, 边列表)``，供 ``Runtime.submit_dag`` 提交。

    校验在提交前完成（重复 id、未知依赖、自依赖），错误指向具体节点——
    这些错误若留给内核，报错只剩「node not found」，无法定位是哪个 ``deps``。
    """
    if not specs:
        raise ValueError("submit_dag: nodes 不能为空（空图是 flow 外壳路径）")

    ids: list[str] = []
    for index, spec in enumerate(specs):
        tid = spec.task_id or f"t-{index}"
        if not tid:
            raise ValueError(f"submit_dag: 第 {index} 个节点的 task_id 不能为空串")
        if tid in ids:
            raise ValueError(f"submit_dag: 节点 id 重复: {tid!r}")
        ids.append(tid)
    declared = set(ids)

    nodes: list[Any] = []
    edges: list[tuple[str, str]] = []
    for tid, spec in zip(ids, specs, strict=True):
        # 数据依赖先于序列化处理：`DependsOn` 要被换成按下标取值的占位，
        # 下标顺序即内核搬运上游结果的顺序。
        inputs: list[str] = []

        def _mark(value: Any, _inputs: list[str] = inputs) -> Any:
            if isinstance(value, DependsOn):
                _inputs.append(value.source)
                return _DeferredInput(len(_inputs) - 1)
            return value

        compiled_args = walk_args(tuple(spec.args), _mark)
        compiled_kwargs = walk_args(dict(spec.kwargs), _mark)

        # 数据依赖自动补边：没有这条边，节点可能在上游完成前就绪，派发时
        # 取不到结果。已显式写在 `deps` 里的不重复加。
        deps = list(spec.deps)
        for source in inputs:
            if source not in deps:
                deps.append(source)

        for dep in deps:
            if dep == tid:
                kind = "数据依赖" if dep in inputs else "依赖"
                raise ValueError(f"submit_dag: 节点 {tid!r} 的{kind}不能指向自身")
            if dep not in declared:
                kind = "数据依赖" if dep in inputs else "依赖"
                raise ValueError(
                    f"submit_dag: 节点 {tid!r} 的{kind} {dep!r} 不在本次提交的节点集合内"
                )
            edges.append((dep, tid))

        task = spec.task
        # 重试单层化：flow 与声明式路径都由 orchestrator 的节点 RetryPolicy
        # 执行重试，worker 层不再重试（payload 头部 retries 置 0）。
        payload = _safe_serialize(
            task._func,
            compiled_args,
            compiled_kwargs,
            {
                "retries": 0,
                "retry_delay_ms": 0,
                "task_id": tid,
                "workflow_id": workflow_id,
            },
            task_id=tid,
        )
        timeout_ms, priority, where_expr, needs_map = resolve_node_options(
            task,
            timeout_ms=spec.timeout_ms,
            priority=spec.priority,
            where=spec.where,
            needs=spec.needs,
        )
        # 执行池级联：节点声明 > 任务默认。池名并入 needs（即 claim 键）。
        pool_name = (
            resolve_pool_name(spec.pool) if spec.pool is not None else task._pool_name
        )
        needs_map = with_pool_claim(needs_map, pool_name)
        nodes.append(
            build_node(
                task_id=tid,
                name=task._name,
                payload=payload,
                timeout_ms=timeout_ms,
                priority=priority,
                where_expr=where_expr,
                needs_map=needs_map,
                retry=retry_policy_for(task),
                inputs=inputs,
            )
        )
    return nodes, edges
