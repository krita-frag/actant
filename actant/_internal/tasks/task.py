"""``Task`` 类与 ``@task`` 装饰器。

依赖 ``result``（``Future`` / ``_resolve_args_with_deps``）、``context``
（``TaskContext``）、``helpers``（``_safe_serialize``）。``actant._internal.flow`` 与
``actant.actant`` 的引用延迟导入，避免循环依赖。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterable, Mapping
from functools import wraps
from typing import Any, Generic, ParamSpec, Protocol, TypeVar, overload

from actant._internal.context import _require_runtime
from actant._internal.nodebuild import build_node, retry_policy_for
from actant._internal.placement import (
    PlacementDecl,
    compile_placement,
    validate_needs,
    validate_task_params,
)
from actant._internal.pool import Pool, resolve_pool_name, with_pool_claim
from actant._internal.tasks.context import TaskContext
from actant._internal.tasks.helpers import _safe_serialize
from actant._internal.tasks.ref import _materialize_refs, _value_fetch
from actant._internal.tasks.result import (
    Future,
    Submission,
    _resolve_args_with_deps,
)
from actant.actant import _TaskDef
from actant.exceptions import InvalidStateError

_logger = logging.getLogger("actant.tasks")


class _Unset:
    """``Task.with_`` 的「未提供」标记：与显式 ``None``（清空）区分。"""

    __slots__ = ()

    def __repr__(self) -> str:
        return "<unset>"


_UNSET = _Unset()

P = ParamSpec("P")
R = TypeVar("R")


class Task(Generic[R]):
    """由 ``@task`` 装饰器产生的可执行任务对象。

    支持三种入口：
    - 直接调用 ``task(*args, **kwargs)``：本地同步执行（等价于原函数）。
    - ``task.submit(*args, **kwargs)``：异步提交，返回 ``Future``；
      ``target=`` 指定执行节点。
    - ``task.map(*iterables, **kwargs)``：批量提交，返回 ``Submission``；
      迭代即按提交顺序产出结果。

    另可用 ``task.with_(...)`` 派生配置变体（共享同一函数体）。

    Args:
        func: 被包装的函数。
        name: 任务名称（默认 ``模块.函数名``）。
        timeout_ms: 每次尝试的超时（毫秒）。0 表示不设任务级超时，落到
            ``default_task_timeout_ms``（默认 30s）。
        retries: 失败后重试次数（默认 0，不重试）。
        retry_delay_ms: 重试间隔（毫秒，默认 0）。
        where: 放置条件（``NodeView -> bool`` 的 callable 或嵌套列表形式的
            s-表达式），编译为数据随任务派发；与节点标签 / 属性匹配后才允许
            放置。编译规则与可写法见 :mod:`actant._internal.placement`，
            ``explain`` 可查看编译产物。非法表达式在装饰期即报错。
        needs: 资源申请（``键 -> 正整数``），执行节点按 ``node_quotas`` 声明
            的容量原子扣减（多维，all-or-nothing）。
        placement_wait_ms: 放置等待上限（毫秒）；``None`` 继承 Worker 全局
            ``starvation_timeout_ms``，``0`` 表示不设上限。
        priority: 任务优先级（有符号整数，越大越优先）。
        pool: 任务默认执行池（``Pool`` 或池名）。省略时路由到节点的
            ``default`` 池；池名同时是节点配额键。
        silent: ``True`` 时跳过 TaskLifecycle 事件发布（started/completed/
            failed/retried/cancelled 均不 emit）。用于高吞吐批量提交场景，
            避免每个 task 产生两次事件造成结果泵噪声。默认 ``False``。
            抑制发生在提交方（事件唯一的生产方）：任务仍正常执行与回灌结果，
            只是不出现在事件流里。

    Raises:
        TypeError: ``func`` 的参数名占用提交入口的保留关键字（``where`` / ``needs`` /
            ``pool`` / ``placement_wait_ms`` / ``idempotency_key`` / ``target`` /
            ``target_endpoint``），或 ``where`` / ``needs`` 本身非法（在装饰期即
            报错，不等到提交）。
    """

    # 注意：不使用 __slots__。functools.wraps 会设置 __name__/__doc__/__wrapped__ 等
    # 属性，__slots__ 会静默丢弃它们，导致 inspect.signature 等工具失效。
    # Task 实例数量少，__slots__ 收益可忽略。

    def __init__(
        self,
        func: Callable[..., R],
        *,
        name: str | None = None,
        timeout_ms: int = 0,
        retries: int = 0,
        retry_delay_ms: int = 0,
        where: PlacementDecl = None,
        needs: Mapping[str, int] | None = None,
        placement_wait_ms: int | None = None,
        priority: int | None = None,
        pool: Pool | str | None = None,
        silent: bool = False,
    ) -> None:
        # 保留参数名先于一切校验：占用保留名的函数无法经 submit / map 传参。
        validate_task_params(func)
        # 重试参数以 u32 写进 payload 头部（V2_HEADER_STRUCT）：越界若到
        # submit 才报 struct.error，会被误诊为"载荷不可序列化"。装饰期
        # 校验给出直接错误。
        if retries < 0 or retries > 0xFFFF_FFFF:
            raise ValueError(f"retries must be in [0, 2^32), got {retries!r}")
        if retry_delay_ms < 0 or retry_delay_ms > 0xFFFF_FFFF:
            raise ValueError(
                f"retry_delay_ms must be in [0, 2^32), got {retry_delay_ms!r}"
            )
        self._func = func
        self._name = name or f"{func.__module__}.{func.__qualname__}"
        self._timeout_ms = timeout_ms
        self._retries = retries
        self._retry_delay_ms = retry_delay_ms
        # 放置声明在装饰期定稿：where 编译为引擎数据（非法即报错），
        # 原始 callable 保留供直接求值调试（self._where(view)）。
        self._where = where
        self._where_expr = compile_placement(where)
        self._needs = validate_needs(needs)
        if placement_wait_ms is not None and placement_wait_ms < 0:
            raise ValueError(
                f"placement_wait_ms must be non-negative, got {placement_wait_ms!r}"
            )
        #: 放置等待上限（毫秒）：None 继承 Worker 全局饥饿超时；0 表示不设上限。
        self._placement_wait_ms = placement_wait_ms
        self._priority = priority
        #: 任务默认执行池名（``None`` 表示不动用池选择，路由到 default 池）。
        self._pool_name = resolve_pool_name(pool)
        self._silent = silent
        # 保留原函数的元数据，使 Task 可被 functools.wraps / inspect 等工具识别。
        wraps(func)(self)

    @property
    def where_expr(self) -> list[Any] | None:
        """编译后的放置条件（线上 s-表达式），调试与测试检视用。"""
        return self._where_expr

    @property
    def needs(self) -> dict[str, int] | None:
        """资源申请（规整后的副本）。"""
        return dict(self._needs) if self._needs else None

    @property
    def placement_wait_ms(self) -> int | None:
        """放置等待上限（毫秒）；``None`` 表示继承 Worker 全局饥饿超时。"""
        return self._placement_wait_ms

    @property
    def name(self) -> str:
        return self._name

    def __call__(self, *args: Any, **kwargs: Any) -> R:
        """本地调用（等价于原函数）。

        .. warning::
            **此路径不经过分布式调度**：不进入 Worker 队列、不应用 ``retries`` /
            ``timeout_ms`` / ``priority`` / ``where`` / ``needs`` / ``silent`` 等任务配置，
            不发布 ``TaskLifecycle`` 事件，也不参与 ``cancel_task`` 协作取消。
            参数中的 ``Future`` **不会**自动解析（直接传入会导致
            cloudpickle 序列化失败或类型错误）。

            分布式执行请使用 :meth:`submit`。``__call__`` 仅适用于：
            - 本地纯函数求值（如 flow 内部已通过 ``submit`` 拿到结果后的
              后处理）；
            - 调试 / 单元测试场景下复用 task 包装的函数体。

        声明驱动：原函数是 ``async def`` 时返回 coroutine，由调用方
        ``await`` / ``asyncio.run`` 执行；是普通 ``def`` 时直接返回结果。
        框架不替调用方隐式创建事件循环。
        """
        return self._func(*args, **kwargs)

    def submit(
        self,
        *args: Any,
        target: str | None = None,
        target_endpoint: str | None = None,
        idempotency_key: str | None = None,
        where: PlacementDecl = None,
        needs: Mapping[str, int] | None = None,
        placement_wait_ms: int | None = None,
        pool: Pool | str | None = None,
        **kwargs: Any,
    ) -> Future:
        """异步提交任务，返回 ``Future`` 句柄。

        将函数与参数用 cloudpickle 序列化为 payload，通过
        ``rust_core.submit_task`` 提交到 Rust Worker 调度器。默认在本节点的
        进程池执行；传 ``target=`` 指定远端节点。

        **任务依赖**：参数中的 ``Future`` 会自动阻塞解析为其结果，
        使 ``b.submit(a.submit(x))`` 表达依赖关系。

        Args:
            target: 指定执行节点的 ``node_id``。省略时按放置条件在集群内选节点。
                目标节点不满足 ``where`` 时任务**立即失败**（不改派——改派会给出
                「跑在指定节点」的错误保证）；``needs`` 不足则原地等待到等待上限。
            target_endpoint: 目标节点的直连地址；省略时使用 ``target``。
            idempotency_key: 可选的提交幂等键。同一 Runtime 生命周期内用同一
                键重复提交**不会**产生第二个任务，而是返回首次提交的句柄
                （并发提交也只入队一次）。键不比对参数：复用键即声明"这是同一次
                提交"，首次参数为准。已取消/已失败的句柄同样原样返回。
                键随节点 ``data_dir`` 的 Store 持久化：重启或换进程后同键再提交
                抛 ``AlreadyExistsError``（消息含首次 ``task_id``），不产生第二次
                执行；该句柄已不在内存中，首次结果请用
                ``Runtime.get_task_result(task_id)`` 查询。键基数由调用方
                控制，未做 TTL/上限裁剪。
                注意：本参数为保留关键字，任务函数不能收到同名实参；在 flow
                函数体内使用会抛 ``InvalidStateError``（flow 节点身份由
                ``workflow_id`` 决定，幂等键会让新代复用旧代句柄）。
            where: 本次调用的放置条件，**整值替换**任务默认（不是合并）。
                不传（``None``）时依次回落到任务默认与 ``@flow(where=...)``；
                显式 ``where={}`` 表示"无条件"，用于取消继承来的约束。语义与
                编译规则见 :mod:`actant._internal.placement`。
            needs: 本次调用的资源申请，整值替换任务默认。
            placement_wait_ms: 本次调用的放置等待上限（毫秒），整值替换任务
                默认；``None`` 继承任务默认与 ``@flow(placement_wait_ms=...)``，
                ``0`` 表示不设上限。
            pool: 本次调用的执行池，整值替换任务默认。``None`` 依次回落到任务
                默认与 ``@flow(pool=...)``；都未声明时路由到 ``default`` 池。

        Note:
            **指定节点失联时为 fail-fast，不自动重跑**：被指定的节点
            死亡后在途任务会以 ``WorkerError`` 终结，句柄不会永久挂起，但任务
            也不会被重派发到别的节点——源节点没有"该任务尚未执行完"的持久凭据，
            自动重跑会静默重复副作用。需要重跑请显式声明重试策略
            （``@task(retries=...)``）或重新提交。

        Raises:
            InvalidStateError: 无活跃 Runtime；或在 flow 内使用 ``target=``。
            ValueError: ``idempotency_key`` 为空字符串或非字符串；
                ``target_endpoint`` 未与 ``target`` 同时给出。
            AlreadyExistsError: 该键已在当前 ``data_dir`` 提交过，且本进程无对应
                句柄（如重启后）。
        """
        if target_endpoint is not None and target is None:
            raise ValueError("target_endpoint requires target")
        return self._submit(
            args,
            kwargs,
            target=target,
            target_endpoint=target_endpoint or target,
            idempotency_key=idempotency_key,
            where=where,
            needs=needs,
            placement_wait_ms=placement_wait_ms,
            pool=pool,
        )

    def _submit(
        self,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        *,
        target: str | None,
        target_endpoint: str | None,
        idempotency_key: str | None = None,
        where: PlacementDecl = None,
        needs: Mapping[str, int] | None = None,
        placement_wait_ms: int | None = None,
        pool: Pool | str | None = None,
    ) -> Future:
        runtime = _require_runtime("task.submit")

        from actant._internal.flow import _current_flow_state

        flow_state = _current_flow_state()
        if idempotency_key is not None:
            if not isinstance(idempotency_key, str) or not idempotency_key:
                raise ValueError("idempotency_key must be a non-empty string")
            if flow_state is not None:
                # 幂等键是进程/数据目录级缓存，flow 的节点身份却包含 workflow_id：
                # continue_as_new 后同键会命中上一代句柄，跳过新代节点登记。
                raise InvalidStateError(
                    "idempotency_key is not supported inside a flow; flow nodes are "
                    "identified by workflow_id and replayed from history. Submit the "
                    "task outside the flow if you need idempotent dedup"
                )
            return runtime._idempotent_submit(
                idempotency_key,
                lambda: self._submit(
                    args,
                    kwargs,
                    target=target,
                    target_endpoint=target_endpoint,
                    idempotency_key=None,
                    where=where,
                    needs=needs,
                    placement_wait_ms=placement_wait_ms,
                    pool=pool,
                ),
            )

        resolved_args, resolved_kwargs, deps = _resolve_args_with_deps(args, kwargs)
        if flow_state is not None:
            if target is not None:
                # flow 节点由 orchestrator 按放置诉求派发，节点模型没有 pin 字段；
                # 静默忽略会给出「跑在指定节点」的错误保证。
                raise InvalidStateError(
                    "submit(target=...) is not supported inside a flow; "
                    "flow nodes are dispatched by the orchestrator. Use where/needs "
                    "placement declarations, or submit the task outside the flow"
                )
            return self._flow_submit(
                runtime,
                flow_state,
                resolved_args,
                resolved_kwargs,
                deps,
                where,
                needs,
                placement_wait_ms,
                pool,
            )

        where_expr, needs_map, wait_ms, _pool_name = self._effective_placement(
            where, needs, None, placement_wait_ms, pool
        )
        task_id, _, _, _, handle, task_def = self._prepare_task_def(
            resolved_args,
            resolved_kwargs,
            target_node=target,
            target_endpoint_addr=target_endpoint,
            runtime=runtime,
            where_expr=where_expr,
            needs_map=needs_map,
            placement_wait_ms=wait_ms,
        )
        core = runtime._rust_core
        if core is None:
            runtime._unregister_task(task_id)
            raise InvalidStateError("Runtime not started")
        try:
            core.submit_task(task_def)
        except BaseException:
            runtime._unregister_task(task_id)
            raise
        return handle

    def _effective_placement(
        self,
        where: PlacementDecl,
        needs: Mapping[str, int] | None,
        flow_state: Any,
        placement_wait_ms: int | None = None,
        pool: Pool | str | None = None,
    ) -> tuple[list[Any] | None, dict[str, int] | None, int | None, str | None]:
        """放置级联：调用点 > 任务默认 > flow 默认（整值替换，不合并）。

        返回编译后的 ``(where_expr, needs_map, placement_wait_ms, pool_name)``；
        调用点非法在本次提交即报错。只有 ``None``（未给出）才向下一级回落：
        显式传空映射即"无条件/无申请"，用来清掉任务或 flow 的默认值——否则
        调用点无法取消继承来的约束。``placement_wait_ms`` 同规则：``0`` 是
        "不设上限"，不是"未给出"。``pool`` 解析出的池名并入 ``needs_map`` 的
        ``claim``（池名即配额键）。
        """
        needs_map = validate_needs(needs) if needs is not None else self._needs
        if placement_wait_ms is not None and placement_wait_ms < 0:
            raise ValueError(
                f"placement_wait_ms must be non-negative, got {placement_wait_ms!r}"
            )
        wait_ms = (
            placement_wait_ms
            if placement_wait_ms is not None
            else self._placement_wait_ms
        )
        pool_name = resolve_pool_name(pool)
        if pool_name is None:
            pool_name = self._pool_name
        if pool_name is None and flow_state is not None:
            pool_name = getattr(flow_state, "pool", None)
        needs_map = with_pool_claim(needs_map, pool_name)
        if where is not None:
            return compile_placement(where), needs_map, wait_ms, pool_name
        where_expr = self._where_expr
        if where_expr is None and flow_state is not None:
            where_expr = flow_state.where_expr
        if wait_ms is None and flow_state is not None:
            wait_ms = flow_state.placement_wait_ms
        return where_expr, needs_map, wait_ms, pool_name

    def _flow_submit(
        self,
        runtime: Any,
        state: Any,
        resolved_args: tuple[Any, ...],
        resolved_kwargs: dict[str, Any],
        deps: list[str],
        where: PlacementDecl = None,
        needs: Mapping[str, int] | None = None,
        placement_wait_ms: int | None = None,
        pool: Pool | str | None = None,
    ) -> Future:
        """flow 上下文内的提交路径：生成节点 → 持久化 → orchestrator 派发。

        放置级联（调用点 > 任务默认 > flow 默认）在本方法内统一解析：这是
        同步与 async flow 的唯一共同入口，调用方传入未解析的 where/needs，
        避免"每条路径自行解析"再次漂移出遗漏级联的提交路径。

        节点标识 ``{任务名}-{序号}-{workflow_id}`` 确定性生成（跨重放稳定）；依赖边来自参数树引用的上游节点（``_resolve_args_with_deps``，
        上游结果已阻塞解析并内联进 payload）；经 ``_add_workflow_node`` 先持久化
        再派发。重放命中历史时（节点已存在且指纹一致）不重新提交：已完成 →
        返回记录结果的句柄；进行中 → 返回绑定句柄。
        """
        where_expr, needs_map, wait_ms, _pool_name = self._effective_placement(
            where, needs, state, placement_wait_ms, pool
        )
        task_id, payload, handle = self._prepare_flow_task(
            runtime, state, resolved_args, resolved_kwargs, where_expr, needs_map, wait_ms
        )
        self._commit_flow_task(
            runtime,
            state,
            task_id,
            payload,
            handle,
            deps,
            where_expr,
            needs_map,
            wait_ms,
        )
        return handle

    def _prepare_flow_task(
        self,
        runtime: Any,
        state: Any,
        resolved_args: tuple[Any, ...],
        resolved_kwargs: dict[str, Any],
        where_expr: list[Any] | None,
        needs_map: dict[str, int] | None,
        placement_wait_ms: int | None,
    ) -> tuple[str, bytes, Future]:
        """flow 提交第一阶段：分配确定性节点 id 并完成序列化/句柄注册。

        本阶段不触碰工作流状态，因此批量提交可以在任何一项失败时整体放弃，
        不会留下已持久化的半批节点。
        """
        seq = state.next_seq()
        task_id = f"{self._name}-{seq}-{state.workflow_id}"
        task_id, _wf, payload, _ctx, handle, _task_def = self._prepare_task_def(
            resolved_args,
            resolved_kwargs,
            target_node=None,
            target_endpoint_addr=None,
            runtime=runtime,
            task_id=task_id,
            flow_mode=True,
            where_expr=where_expr,
            needs_map=needs_map,
            placement_wait_ms=placement_wait_ms,
        )
        return task_id, payload, handle

    def _flow_retry_policy(self) -> Any:
        """`@task(retries=...)` → 节点 `RetryPolicy`（orchestrator 是唯一重试执行者）。

        payload 头部 retries 已在 flow_mode 下剥离；此处只决定节点级策略。
        """
        return retry_policy_for(self)

    def _flow_dag_node(
        self,
        task_id: str,
        payload: bytes,
        where_expr: list[Any] | None,
        needs_map: dict[str, int] | None,
        placement_wait_ms: int | None,
        retry: Any,
    ) -> Any:
        """构造单个 flow 节点定义（单条与批量提交共用）。"""
        return build_node(
            task_id=task_id,
            name=self._name,
            payload=payload,
            timeout_ms=self._timeout_ms if self._timeout_ms > 0 else None,
            priority=self._priority,
            where_expr=where_expr,
            needs_map=needs_map,
            retry=retry,
            placement_wait_ms=placement_wait_ms,
        )

    def _commit_flow_task(
        self,
        runtime: Any,
        state: Any,
        task_id: str,
        payload: bytes,
        handle: Future,
        deps: list[str],
        where_expr: list[Any] | None,
        needs_map: dict[str, int] | None,
        placement_wait_ms: int | None,
    ) -> None:
        """flow 提交第二阶段：建槽、落节点并交由 orchestrator 派发。"""
        # 工作流外壳惰性创建：首个节点提交前持久化空 workflow（含失败策略与
        # 工作流级 deadline）；空 flow 不创建工作流。
        # 经 flow 侧的唯一入口创建，顺带在真正建槽**之后**广播 submitted/started
        # ——创建只此一处，事件时序才能稳定；各自实现一遍会让时序漂移。
        from actant._internal.flow import _ensure_workflow_created

        try:
            _ensure_workflow_created(runtime, state)
            node = self._flow_dag_node(
                task_id,
                payload,
                where_expr,
                needs_map,
                placement_wait_ms,
                self._flow_retry_policy(),
            )
            outcome = runtime._add_workflow_node(state.workflow_id, node, deps)
            if not outcome.get("created"):
                # 重放命中：按历史状态重建句柄，不重新提交、不重跑。
                from actant._internal.flow import _replay_node_outcome

                _replay_node_outcome(runtime, handle, outcome)
        except BaseException:
            # 句柄在 _prepare_task_def 中已注册；建槽/加节点/重放重建任一失败
            # 都必须回滚，否则孤儿句柄会永久留在 _tasks 中。
            runtime._unregister_task(task_id)
            raise

    def _commit_flow_tasks(
        self,
        runtime: Any,
        state: Any,
        prepared: list[tuple[str, bytes, Future, list[str]]],
        where_expr: list[Any] | None,
        needs_map: dict[str, int] | None,
        placement_wait_ms: int | None,
    ) -> None:
        """flow 扇出提交第二阶段：一次批量落节点并统一派发/重放重建。

        ``prepared`` 为 ``_prepare_flow_task`` 的产物
        ``(task_id, payload, handle, deps)``。整批经 ``_add_workflow_nodes``
        提交：每个切块一次 actor 调用与一次 journal 批次（`Sync` 模式下该块只付
        一次 fsync）；任一节点预检失败整批拒绝，不会留下半批已登记节点。就绪
        任务由 Rust 侧统一入队。
        """
        if not prepared:
            return
        from actant._internal.flow import (
            _ensure_workflow_created,
            _replay_node_outcome,
        )

        try:
            _ensure_workflow_created(runtime, state)
            nodes = [
                self._flow_dag_node(
                    task_id,
                    payload,
                    where_expr,
                    needs_map,
                    placement_wait_ms,
                    self._flow_retry_policy(),
                )
                for task_id, payload, _handle, _deps in prepared
            ]
            deps_list = [deps for _task_id, _payload, _handle, deps in prepared]
            outcomes = runtime._add_workflow_nodes(
                state.workflow_id, nodes, deps_list
            )
            if len(outcomes) != len(prepared):
                raise RuntimeError(
                    "add_workflow_nodes returned "
                    f"{len(outcomes)} outcomes for {len(prepared)} nodes"
                )
            for (_task_id, _payload, handle, _deps), outcome in zip(
                prepared, outcomes, strict=True
            ):
                if not outcome.get("created"):
                    _replay_node_outcome(runtime, handle, outcome)
        except BaseException:
            # 句柄在 _prepare_task_def 中已注册；建槽/加节点/重放重建任一失败
            # 都必须回滚，否则孤儿句柄会永久留在 _tasks 中。
            for task_id, _payload, _handle, _deps in prepared:
                runtime._unregister_task(task_id)
            raise

    def _prepare_task_def(
        self,
        resolved_args: tuple[Any, ...],
        resolved_kwargs: dict[str, Any],
        *,
        target_node: str | None,
        target_endpoint_addr: str | None,
        runtime: Any,
        task_id: str | None = None,
        flow_mode: bool = False,
        where_expr: list[Any] | None = None,
        needs_map: dict[str, int] | None = None,
        placement_wait_ms: int | None = None,
    ) -> tuple[str, str, bytes, TaskContext, Future, Any]:
        """构造单个任务的内部状态（task_id, payload, Future, _TaskDef）。

        抽出此方法以支持 ``_submit`` / ``_flow_submit`` / ``_submit_rows``
        共享序列化、上下文创建、Runtime 注册逻辑，避免多条路径行为漂移。

        Args:
            task_id: 外部指定的任务标识（flow 路径传入确定性节点 id，重放
                身份）；省略时按 uuid 生成。
            flow_mode: flow 编排路径标记。置位时 payload 头部 ``retries`` 置 0
                （重试单层化：flow 任务唯一重试执行者是 orchestrator 节点
                RetryPolicy，worker 层不重试）。

        Returns:
            ``(task_id, workflow_id, payload, task_ctx, handle, task_def)``
            元组。调用方负责调用 ``core.submit_task(task_def)`` / 批量提交，
            或（flow 路径）以 payload 构造 DAG 节点经 orchestrator 派发。
        """
        if task_id is None:
            task_id = f"{self._name}-{uuid.uuid4().hex[:16]}"
        # 从 flow 上下文继承 workflow_id，使 TaskEvent 归属正确。
        from actant._internal.flow import current_workflow_id

        workflow_id = current_workflow_id() or ""

        # 值引用降级（提交方父进程）：参数树中的 Ref（上游大结果 / 用户显式
        # 传入）→ _RefArg 帧内联字节（blob 字节原样搬运，无对象级序列化）。
        # 其余参数由 `_safe_serialize` 一次性序列化，不做额外预处理。
        def _fetch(rb: bytes) -> bytes:
            return _value_fetch(rb, runtime=runtime)

        resolved_args = tuple(_materialize_refs(a, _fetch) for a in resolved_args)
        resolved_kwargs = {k: _materialize_refs(v, _fetch) for k, v in resolved_kwargs.items()}

        # 只放 `_build_v2_envelope` 真正写进头部的四个键：放置/超时/静默语义各有
        # 自己的承载（`_TaskDef` 的 where/needs/priority/timeout_ms、句柄的 silent），
        # 重复塞进 options 只会让读代码的人以为头部携带这些字段。
        options = {
            "retries": 0 if flow_mode else self._retries,
            "retry_delay_ms": 0 if flow_mode else self._retry_delay_ms,
            "task_id": task_id,
            "workflow_id": workflow_id,
        }
        payload = _safe_serialize(
            self._func,
            resolved_args,
            resolved_kwargs,
            options,
            task_id=self._name,
        )

        # 创建任务上下文（取消系统）：关联到 Future。
        task_ctx = TaskContext(task_id, workflow_id=workflow_id)

        # 创建 Future 句柄（由 Runtime._on_task_result 回调解析）。
        # silent 一并带，父进程侧据此抑制 started/终态事件——worker 子进程内的
        # 事件通道恒定关闭，不看这个选项。runtime 以弱引用随句柄记录：取消
        # 协议在任意线程调用时都能定位提交方（见 ``Future.cancel``）。
        handle = Future(
            task_id,
            context=task_ctx,
            workflow_id=workflow_id,
            silent=self._silent,
            runtime=runtime,
        )
        # 注册到 Runtime 任务表，供 list_tasks/get_task/cancel_task 查询。
        runtime._register_task(task_id, handle)

        # 构造 _TaskDef 并提交到 Rust Worker 调度器。
        task_def = _TaskDef(
            task_id=task_id,
            name=self._name,
            payload=payload,
            workflow_id=workflow_id or None,
            target_node=target_node,
            target_endpoint_addr=target_endpoint_addr,
            timeout_ms=self._timeout_ms if self._timeout_ms > 0 else None,
            where=where_expr,
            needs=needs_map,
            priority=self._priority,
            placement_wait_ms=placement_wait_ms,
        )
        return task_id, workflow_id, payload, task_ctx, handle, task_def

    def map(
        self,
        *iterables: Iterable[Any],
        target: str | None = None,
        target_endpoint: str | None = None,
        where: PlacementDecl = None,
        needs: Mapping[str, int] | None = None,
        placement_wait_ms: int | None = None,
        pool: Pool | str | None = None,
    ) -> Submission:
        """批量提交，返回 ``Submission``；迭代即按提交顺序产出结果。

        组参与内置 ``map(fn, *iterables)`` 一致：第 i 个任务收到各可迭代对象的
        第 i 个元素作为位置参数，长度按最短截断。

        ``square.map([1, 2, 3])`` → ``square(1)`` … ``square(3)``；
        ``add.map([1, 3], [2, 4])`` → ``add(1, 2)`` / ``add(3, 4)``。

        批量只走这一条入口：单次 Rust 调用 ``core.submit_tasks`` 投递全部
        TaskDefinition；两阶段提交保证序列化失败不留半批节点。

        .. note::
            ``iterables`` 中的 ``Future`` 会**逐个阻塞解析**（与 :meth:`submit`
            一致），上游任务因此串行。若需并行解析，先用 :func:`gather` 等齐
            上游，再把结果列表传给 ``map``。

        Args:
            *iterables: 一个或多个可迭代对象，按位置拉链组参。
            target: 指定执行节点的 ``node_id``（整批统一）；省略时按放置条件选节点。
            target_endpoint: 目标节点的直连地址；省略时使用 ``target``。
            where: 本次提交所有任务的放置条件，整值替换任务默认；语义同 :meth:`submit`。
            needs: 本次提交所有任务的资源申请，整值替换任务默认。
            placement_wait_ms: 本次提交的放置等待上限，整值替换任务默认。
            pool: 本次提交所有任务的执行池，整值替换任务默认；省略时依次回落到
                任务默认与 ``@flow(pool=...)``。

        Returns:
            :class:`~actant.tasks.Submission`。``list(submission)`` /
            ``for value in submission`` 按提交顺序取结果；``submission.result()``
            一次取回全部；``async def`` 中 ``await submission``；
            ``submission.futures`` 取句柄。``submission.cancel()`` 整组取消，
            ``submission.progress()`` 查进度。

        Raises:
            TypeError: 未传任何可迭代对象。
            InvalidStateError: Runtime 未启动；或在 flow 内使用 ``target=``。

        用法::

            @actant.task
            def square(x): return x * x
            with actant.Runtime():
                submission = square.map([1, 2, 3, 4, 5])
                results = submission.result()  # [1, 4, 9, 16, 25]
                for value in submission: ...    # 按序逐个取

        每项需要不同**关键字**参数时，把调用包成无参任务或用 :meth:`submit`
        循环提交；``map`` 只按位置参数组参。
        """
        if not iterables:
            raise TypeError("map() requires at least one iterable")
        if target_endpoint is not None and target is None:
            raise ValueError("target_endpoint requires target")
        return self._submit_rows(
            ((row, {}) for row in zip(*iterables, strict=False)),
            op="task.map",
            target=target,
            target_endpoint=target_endpoint,
            where=where,
            needs=needs,
            placement_wait_ms=placement_wait_ms,
            pool=pool,
        )

    def with_(
        self,
        *,
        name: str | None | _Unset = _UNSET,
        timeout_ms: int | _Unset = _UNSET,
        retries: int | _Unset = _UNSET,
        retry_delay_ms: int | _Unset = _UNSET,
        where: PlacementDecl | _Unset = _UNSET,
        needs: Mapping[str, int] | None | _Unset = _UNSET,
        placement_wait_ms: int | None | _Unset = _UNSET,
        priority: int | None | _Unset = _UNSET,
        pool: Pool | str | None | _Unset = _UNSET,
        silent: bool | _Unset = _UNSET,
    ) -> Task[R]:
        """基于当前任务派生一个配置变体，共享同一函数体。

        未提供的参数沿用当前任务的值；显式 ``None``（或 ``where={}`` /
        ``needs={}``）表示清空，与 :meth:`submit` 的放置覆盖同口径。典型用途是
        同一实现需要多组静态配置（如 CPU / GPU 两个放置变体）时，不必重复
        手写 ``@task(...)``。

        变体默认继承原任务名：事件与 DAG 节点名相同、仅配置不同；需要在日志或
        事件里区分时显式传 ``name=``，传 ``None`` 则回落到默认派生名
        （``模块.函数名``）。派生期与 ``@task`` 做同样的校验（保留参数名、
        放置表达式合法性）。

        Raises:
            TypeError: 函数参数名占用提交入口的保留字。
            ValueError: ``where`` 表达式非法。
        """
        return Task(
            self._func,
            name=self._name if isinstance(name, _Unset) else name,
            timeout_ms=self._timeout_ms if isinstance(timeout_ms, _Unset) else timeout_ms,
            retries=self._retries if isinstance(retries, _Unset) else retries,
            retry_delay_ms=(
                self._retry_delay_ms if isinstance(retry_delay_ms, _Unset) else retry_delay_ms
            ),
            where=self._where if isinstance(where, _Unset) else where,
            needs=self._needs if isinstance(needs, _Unset) else needs,
            placement_wait_ms=(
                self._placement_wait_ms
                if isinstance(placement_wait_ms, _Unset)
                else placement_wait_ms
            ),
            priority=self._priority if isinstance(priority, _Unset) else priority,
            pool=self._pool_name if isinstance(pool, _Unset) else pool,
            silent=self._silent if isinstance(silent, _Unset) else silent,
        )

    def _submit_rows(
        self,
        rows: Iterable[tuple[tuple[Any, ...], dict[str, Any]]],
        *,
        op: str,
        target: str | None,
        target_endpoint: str | None,
        where: PlacementDecl,
        needs: Mapping[str, int] | None,
        placement_wait_ms: int | None,
        pool: Pool | str | None = None,
    ) -> Submission:
        """批量提交执行体：每行是一组 ``(args, kwargs)``。

        两阶段提交、批次注册与回滚语义只在这一处维护；``op`` 是调用点描述，
        仅用于错误文案。
        """
        runtime = _require_runtime(op)

        # 判定：flow 上下文走 orchestrator 编排路径——整批成员经 ADD_NODES
        # 一次登记与一次 journal 批次落盘，但建边、重放指纹与派发裁决仍逐节点
        # 进行；独立 @task 走任务队列的批量快路径。
        from actant._internal.flow import _current_flow_state

        flow_state = _current_flow_state()
        if flow_state is not None:
            # flow 的批量节点提交要先完成整批登记、再逐节点裁决派发；提交组
            # 成员索引需在派发前建立，当前实现无法满足该顺序，故 flow 内不注册
            # 提交进度。target 参数与 submit 同口径：静默忽略会给出错误保证。
            if target is not None or target_endpoint is not None:
                raise InvalidStateError(
                    "map(target=...) is not supported inside an @flow; "
                    "flow nodes route via the orchestrator"
                )
            # 放置声明对本批统一：循环外定稿一次，避免逐项重编译同一表达式。
            where_expr, needs_map, wait_ms, _pool_name = self._effective_placement(
                where, needs, flow_state, placement_wait_ms, pool
            )
            # 两阶段提交：先完成全部序列化与句柄注册，再统一落节点。任何一项
            # 序列化失败都在触碰工作流前整体放弃，不会留下已派发的半批节点。
            prepared_nodes: list[tuple[str, bytes, Future, list[str]]] = []
            try:
                for raw_args, raw_kwargs in rows:
                    resolved_args, resolved_kwargs, deps = _resolve_args_with_deps(
                        raw_args, raw_kwargs
                    )
                    task_id, payload, handle = self._prepare_flow_task(
                        runtime,
                        flow_state,
                        resolved_args,
                        resolved_kwargs,
                        where_expr,
                        needs_map,
                        wait_ms,
                    )
                    prepared_nodes.append((task_id, payload, handle, deps))
            except BaseException:
                for _task_id, _payload, handle, _deps in prepared_nodes:
                    runtime._unregister_task(handle.task_id)
                raise

            try:
                self._commit_flow_tasks(
                    runtime,
                    flow_state,
                    prepared_nodes,
                    where_expr,
                    needs_map,
                    wait_ms,
                )
            except BaseException:
                # 批量入口预检失败时没有登记任何节点；内部错误才可能留下部分
                # 已登记节点。两种情况都终结工作流，避免已登记节点继续派发。
                for _task_id, _payload, handle, _deps in prepared_nodes:
                    runtime._unregister_task(handle.task_id)
                if flow_state.workflow_created:
                    try:
                        runtime._fail_workflow(
                            flow_state.workflow_id,
                            "submission failed",
                        )
                    except Exception:
                        _logger.warning(
                            "flow %s: failed to settle failed submission",
                            flow_state.workflow_id,
                            exc_info=True,
                        )
                raise
            return Submission(
                runtime, None, [handle for _tid, _payload, handle, _deps in prepared_nodes]
            )

        core = runtime._rust_core
        if core is None:
            raise InvalidStateError("Runtime not started")

        # 提交标识由系统生成：进度是 Submission 的核心能力，调用方无需指定，
        # 也只读（``submission.submission_id``）。
        submission_id = uuid.uuid4().hex

        # 本批统一的放置声明（非法在批量提交前即报错）。
        where_expr, needs_map, wait_ms, _pool_name = self._effective_placement(
            where, needs, None, placement_wait_ms, pool
        )

        # 准备所有 task_def + handle。任一失败则回滚已注册的 task_id。
        prepared: list[tuple[str, Future, Any]] = []
        try:
            for raw_args, raw_kwargs in rows:
                # 单遍解析本项参数：解析上游 Future（依赖边只用于 flow 路径）。
                resolved_args, resolved_kwargs, _deps = _resolve_args_with_deps(
                    raw_args, raw_kwargs
                )
                task_id, _, _, _, handle, task_def = self._prepare_task_def(
                    resolved_args,
                    resolved_kwargs,
                    target_node=target,
                    target_endpoint_addr=target_endpoint,
                    runtime=runtime,
                    where_expr=where_expr,
                    needs_map=needs_map,
                    placement_wait_ms=wait_ms,
                )
                # 标记成员身份：结果泵只对本批句柄上报提交进度。
                handle._submission_id = submission_id
                prepared.append((task_id, handle, task_def))
        except BaseException:
            # 序列化失败：清理已注册的 task_id（含 KeyboardInterrupt 等
            # 非 Exception 中断——句柄已注册，不清理就是永久孤儿）。
            for task_id, _handle, _task_def in prepared:
                runtime._unregister_task(task_id)
            raise

        # 一次性提交到 Rust scheduler。
        # submission 必须在提交前注册：任务可能在提交返回后立即完成，终态事件
        # 到达时若成员索引尚未建立，该项进度会永久丢失。
        if not prepared:
            # 空提交没有成员可注册：核心的 `finished` 以 `total > 0` 排除注册
            # 窗口，注册空提交会得到永远未完结的进度，故直接返回空 Submission。
            return Submission(runtime, submission_id, [])
        registered_ids = [task_id for task_id, _handle, _task_def in prepared]
        task_defs = [task_def for _task_id, _handle, task_def in prepared]
        try:
            core.register_submission(submission_id, registered_ids)
            core.submit_tasks(task_defs)
        except BaseException:
            # 注册与提交同在一个回滚域：句柄与批次登记都不能留半截。
            for task_id in registered_ids:
                runtime._unregister_task(task_id)
            try:
                core.remove_submission(submission_id)
            except Exception:
                # 回滚失败只记录：core 已处于失败态时 remove_submission 的
                # 异常不得顶掉提交失败的真实原因（孤儿批次随下次
                # remove/进程退出清理）。
                _logger.warning(
                    "submission rollback failed for %s; orphaned submission entry",
                    submission_id,
                    exc_info=True,
                )
            raise

        return Submission(runtime, submission_id, [handle for _, handle, _ in prepared])

    def __repr__(self) -> str:
        return f"Task(name={self._name!r})"


class _TaskDecorator(Protocol):
    """参数化 ``@task(...)`` 的返回装饰器：保留被装饰函数的返回类型。"""

    def __call__(self, func: Callable[P, R], /) -> Task[R]: ...


@overload
def task(func: Callable[P, R], /) -> Task[R]: ...


@overload
def task(
    *,
    name: str | None = None,
    timeout_ms: int = 0,
    retries: int = 0,
    retry_delay_ms: int = 0,
    where: PlacementDecl = None,
    needs: Mapping[str, int] | None = None,
    placement_wait_ms: int | None = None,
    priority: int | None = None,
    pool: Pool | str | None = None,
    silent: bool = False,
) -> _TaskDecorator: ...


def task(
    func: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    timeout_ms: int = 0,
    retries: int = 0,
    retry_delay_ms: int = 0,
    where: PlacementDecl = None,
    needs: Mapping[str, int] | None = None,
    placement_wait_ms: int | None = None,
    priority: int | None = None,
    pool: Pool | str | None = None,
    silent: bool = False,
) -> Any:
    """装饰器：将函数转换为 ``Task`` 对象。

    用法::

        @actant.task
        def fetch(url):
            ...

        @actant.task(name="heavy-compute", timeout_ms=60000, retries=3, retry_delay_ms=1000)
        def compute(data):
            ...

        @actant.task(where=lambda n: n.gpu in ("a100", "h100"), priority=10)
        def train(model):
            ...

        @actant.task(needs={"gpu": 1})  # 占用 1 个 gpu 单元（节点按 node_quotas 扣减）
        def gpu_job(data):
            ...

        @actant.task(silent=True)  # 不发 TaskLifecycle 事件，高吞吐场景
        def bulk_noop(x):
            return x

    Args:
        func: 被装饰的函数。为 ``None`` 时返回装饰器工厂（支持参数化装饰）。
        name: 任务名称（默认为 ``模块.函数名``）。
        timeout_ms: 每次尝试的超时（毫秒）。0 表示不设任务级超时，落到
            ``default_task_timeout_ms``（默认 30s）。
        retries: 失败重试次数（默认 0）。重试由 Rust Worker 执行。
        retry_delay_ms: 重试间隔（毫秒，默认 0）。
        where: 放置条件（``NodeView -> bool`` callable 或嵌套列表 s-表达式），
            与节点标签 / 属性匹配后才允许放置；无匹配节点时延后重入队，超过
            ``starvation_timeout_ms`` 转失败。可写法与编译规则见
            :mod:`actant._internal.placement`；非法表达式在装饰期即报错。
        needs: 资源申请（``键 -> 正整数``）。执行节点按
            ``_ActantConfig(node_quotas={...})`` 声明的容量原子扣减
            （多维 all-or-nothing）；不足时任务延后重入队而非失败。
        placement_wait_ms: 放置等待上限（毫秒）。``None`` 继承 Worker 全局
            ``starvation_timeout_ms``，``0`` 表示不设上限。
        priority: 任务优先级（有符号整数，越大越优先），供 Rust 调度器使用。
            ``None`` 表示使用调度器默认优先级。
        pool: 任务默认执行池（``Pool`` 或池名）。省略时路由到节点的
            ``default`` 池；池名同时是节点配额键。
        silent: ``True`` 时跳过 TaskLifecycle 事件发布。用于高吞吐批量提交
            场景，避免结果泵噪声。默认 ``False``。
    """

    def _make(f: Callable[..., R]) -> Task[R]:
        return Task(
            f,
            name=name,
            timeout_ms=timeout_ms,
            retries=retries,
            retry_delay_ms=retry_delay_ms,
            where=where,
            needs=needs,
            placement_wait_ms=placement_wait_ms,
            priority=priority,
            pool=pool,
            silent=silent,
        )

    if func is None:
        # 带参数调用：@actant.task(name="foo")
        return _make
    # 无参数调用：@actant.task
    return _make(func)


__all__ = ["Task", "task"]
