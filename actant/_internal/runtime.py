"""Python 侧 Runtime：统一注册表 + effect dispatcher。

`Runtime` 是 actant 的统一运行时入口。所有扩展点（数据面 Store/ValueStore、
观测面 TaskLifecycle/WorkflowLifecycle）都注册为 Layer，由 Runtime 按 name 分桶存储。
放置类策略（路由/调度/重试）不在此层注册：路由由 Rust `RoutePolicy` 承担，
可用内置名称或 Python callable（``Runtime(route_policy=fn)``）注入；调度器与
重试策略由 Rust 侧配置或第 3 层外部调度器承担。

# 设计

Python 侧只做 handler 分桶与分发链：Rust `CapabilityRuntime` 承载 `Store` 数据面
执行器，本模块持有其 PyO3 包装（`PyCapabilityRuntime`）但不直接暴露给用户。三条
分发路径的分工与「哪些能力有 Rust fallback」见
``docs/architecture/framework-contract.md``「Python 侧 capability 扩展路径」。

# 模块结构

`Runtime` 由若干 mixin 组合；共享状态与底层原语在 ``base``，本模块按职责
自上而下排列：

- ``Layer`` / ``_RuntimeEffectsMixin``：ERH 扩展模型的 handler 注册；
- ``_request_cancel`` / ``_cancel_workflow_tasks``：取消请求的唯一实现（两个公开
  取消入口与 flow 失败兜底共用），只依赖运行时的任务表与 Rust core；
- ``_RuntimeTaskMixin``：本地任务句柄、终态回调、生命周期事件与任务查询；
- ``_RuntimeWorkflowMixin``：持久化工作流读写、上下文值，以及 flow 提交与重放驱动；
- ``_RuntimeNetworkMixin``：节点身份、P2P 网络、节点状态更新；
- ``_RuntimeOpsMixin``：存储、健康、诊断与 Worker 控制面。

# 用法

```python
import actant

rt = actant.Runtime()
rt.layer("MyRouter", "ask").chain(my_router)
rt.layer("TaskLifecycle").chain(lambda e: print(f"task {e.kind}: {e.task_id}"))
rt.start()

# 在 handler 中：
result = actant.ask("MyRouter", ctx)
```
"""

from __future__ import annotations

import json
import logging
import math
import os
import shutil
import tempfile
import threading
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, cast

from actant._internal.base import (
    _CONTINUED_TO_CONTEXT_KEY,
    REF_INLINE_THRESHOLD,
    TASK_STATE_CANCELLED,
    TASK_STATE_COMPLETED,
    TASK_STATE_FAILED,
    TASK_STATE_RUNNING,
    _RuntimeBase,
)
from actant._internal.config import build_actant_config
from actant._internal.layout import NODE_META_FILE
from actant._internal.persistence import IdempotencyLedger, TerminalRecordStore
from actant._internal.tasks.frame import (
    RESULT_FLAG_SUCCESS,
    classify_result_frame,
    decode_error_payload,
    decode_result_value,
    is_result_ref,
    make_result_ref,
)
from actant._internal.tasks.helpers import (
    _emit_task_event,
    _EventTaskGrouper,
)
from actant._internal.view import RunState, _flow_run_state, _task_run_state
from actant.actant import (
    _ActantConfig,
    _NetworkConfig,
)
from actant.actant import (
    get_version as _get_extension_version,
)
from actant.capabilities import (
    BUILTIN_CAPABILITIES,
    RUST_BACKED_CAPABILITIES,
    TASK_LIFECYCLE,
    VALUE_STORE,
    CapabilityMeta,
    EffectKind,
    ValueStoreReq,
)
from actant.exceptions import (
    ConfigError,
    InvalidStateError,
    reconstruct_error,
)

if TYPE_CHECKING:
    from actant._internal.dag import DagNodeSpec
    from actant._internal.flow import DefinitionProvider
    from actant.actant import _ActantConfig, _StoreStats
    from actant.driver import FlowDriver
    from actant.ext.extension import Extension
    from actant.tasks import Future, SubmissionProgress

# 当前线程的 Runtime 上下文。使用 threading.local 保证每个线程有独立的活跃 Runtime。
# `Task.submit` 沿途的 perform/ask 请求经本变量解析活跃 Runtime；任务本身在 worker
# 子进程执行，不共享本局部。父进程侧结果回调（`_on_task_result`）与 TaskLifecycle
# 事件发布显式经 `use_runtime(rt)` 注入自身作为活跃 Runtime。
_runtime_local = threading.local()

_logger = logging.getLogger("actant.runtime")

# 运行时元数据写入 node_meta.json 时使用；扩展版本在模块加载时确定。
_PACKAGE_VERSION = _get_extension_version()

#: ``Runtime.test()`` 的默认 drain 超时（秒）。测试进程退出应快速，
#: 避免命中生产默认的 30s 等待。
TEST_DRAIN_TIMEOUT_SECS = 5


def get_current_runtime() -> Runtime | None:
    """返回当前线程的活跃 Runtime，无则返回 `None`。

    仅查询 ``threading.local``；子线程需通过 ``use_runtime(rt)`` 显式继承。
    任务在 worker 子进程执行，不解析本局部；父进程侧 ``_on_task_result`` 回调
    用 ``use_runtime(self)`` 显式注入运行时后发布 TaskLifecycle 事件。
    """
    return getattr(_runtime_local, "runtime", None)


def _require_runtime(op: str) -> Runtime:
    """取当前线程绑定的 Runtime；缺失时抛 ``InvalidStateError``。

    ``op`` 为调用点描述（如 ``"task.submit"``），统一拼入错误文案。
    """
    runtime = get_current_runtime()
    if runtime is None:
        raise InvalidStateError(
            f"{op}: no active Runtime; wrap your code in `with actant.Runtime() as rt:`"
        )
    return runtime


def _set_current_runtime(rt: Runtime | None) -> None:
    """把当前线程的活跃 Runtime 绑定为 ``rt``，**不恢复旧值**。

    供异步驱动使用：其 event loop 线程在生命周期内固定服务一个 Runtime，
    绑定一次即可覆盖该线程上的全部协程。需要成对恢复的场景请用
    :func:`use_runtime`。
    """
    _runtime_local.runtime = rt


class _DefaultValueStoreHandler:
    """`ValueStore` capability 的默认 handler：桥接本节点 Rust blob 原语。

    ``store`` → ``_RuntimeCore.value_store``（blob_store + BlobRef 编码）；
    ``fetch`` → ``value_fetch``（本地 get_bytes 优先，未命中按 ref.node 跨节点
    流式拉取）。由 ``Runtime.start()`` 在 handler 链为空时链入；用户可在
    start() 前预注册自定义 handler（如 S3 后端）完全替换——perform 取链末位，
    内部 Ref 解析同样经该链分发，覆盖全局生效。
    """

    def __init__(self, runtime: Runtime) -> None:
        self._runtime = runtime

    def __call__(self, req: ValueStoreReq) -> bytes:
        core = self._runtime._rust_core
        if core is None:
            raise InvalidStateError("ValueStore requires a started Runtime")
        if req.op == "store":
            return core.value_store(req.data)
        return core.value_fetch(req.ref)


class Layer:
    """构建一个 capability 的 handler 链。

    通过 `Runtime.layer(name)` 创建，支持链式 `chain(handler)` 追加。
    `chain` 直接修改 Runtime 内部 handler 列表（live view），无需显式 register。
    """

    def __init__(self, runtime: Runtime, meta: CapabilityMeta) -> None:
        self._runtime = runtime
        self._meta = meta
        # 不缓存 handlers，直接操作 runtime._layers[name]
        # 确保 runtime 内已有该 name 的列表（layer() 方法已保证）

    @property
    def name(self) -> str:
        return self._meta.name

    @property
    def kind(self) -> EffectKind:
        return self._meta.kind

    def chain(self, handler: Callable[[Any], Any]) -> Layer:
        """追加一个 handler，返回 self 以支持链式调用。

        handler 立即注册到 Runtime，对后续 **Python 端** effect 调用可见。

        .. warning::
            **Python handler 永不进入 Rust 内部 dispatch。** Rust 内部分发路径
            （如 Worker 执行任务时调用 ``task_dispatcher.dispatch()``）不经过
            Python ``_layers``——无论 ``start()`` 前后注册，Python handler 仅
            在用户代码显式调用 ``actant.ask/perform/emit(name, ...)`` 时生效。

            覆盖 Rust 内部行为（如自定义任务执行逻辑）只能用 Rust 层
            ``RuntimeBuilder`` 的 ``with_task_dispatcher`` 等 ``with_*`` 注入缝；
            Python handler 只影响 Python 侧发起的 effect。

            放置类策略（路由/调度/重试）不在 Python 层接线：它们由 Rust
            ``RoutePolicy`` / ``Scheduler`` 或第 3 层外部调度器承担。
        """
        if not callable(handler):
            raise TypeError(f"handler must be callable, got {type(handler)}")
        self._runtime.chain(self._meta.name, handler)
        return self

    def handlers(self) -> list[Callable[[Any], Any]]:
        """返回已注册 handler 列表的**副本**（委托 ``Runtime.handlers``）。"""
        return self._runtime.handlers(self._meta.name)

    def __repr__(self) -> str:
        with self._runtime._lock:
            count = len(self._runtime._layers.get(self._meta.name, []))
        return f"Layer(name={self.name!r}, kind={self.kind!r}, handlers={count})"


class _RuntimeEffectsMixin(_RuntimeBase):
    """按 name 分桶注册 capability handler。"""

    def layer(self, name: str, kind: EffectKind | None = None) -> Layer:
        """创建或获取一个 capability 的 Layer，用于追加 handler。

        Args:
            name: capability 名称（内置或自定义）。
            kind: effect 类型。内置 capability 自动推导；自定义 capability 必须指定。

        Returns:
            `Layer` 对象，可链式调用 `.chain(handler)`。
        """
        with self._lock:
            if name in BUILTIN_CAPABILITIES:
                if kind is not None and kind != BUILTIN_CAPABILITIES[name].kind:
                    raise ValueError(
                        f"capability {name!r} kind is {BUILTIN_CAPABILITIES[name].kind!r}, "
                        f"not {kind!r}"
                    )
                meta = BUILTIN_CAPABILITIES[name]
            elif name in self._metas:
                meta = self._metas[name]
            else:
                # 新自定义 capability
                if kind is None:
                    raise ValueError(f"custom capability {name!r} requires explicit kind")
                meta = CapabilityMeta(name, kind)
                self._metas[name] = meta
                self._layers[name] = []
            return Layer(cast("Runtime", self), meta)

    def chain(self, name: str, handler: Callable[[Any], Any]) -> Runtime:
        """向已存在的 capability 追加单个 handler，返回 self 以支持链式调用。

        与 ``Layer.chain`` 行为一致，区别在于此处按 name 直接操作 Runtime。
        同样存在 ``start()`` 后追加 Rust-backed handler 的限制（详见 ``Layer.chain``
        文档）。
        """
        with self._lock:
            if name not in self._layers:
                raise KeyError(f"capability {name!r} not registered")
            self._layers[name].append(handler)
            if self._started and name in RUST_BACKED_CAPABILITIES:
                _logger.warning(
                    "Runtime.chain(%r) called after Runtime.start(); "
                    "this Python handler will NOT be consulted by Rust-internal "
                    "dispatch paths (e.g. Worker task execution). It only takes "
                    "effect for Python-initiated actant.ask/perform/emit calls. "
                    "Placement policies (routing/scheduling/retry) are provided "
                    "by Rust RoutePolicy/Scheduler or a layer-3 scheduler. "
                    "To override Rust-internal behavior, configure Rust-side "
                    "handlers via RuntimeBuilder.",
                    name,
                )
        return cast("Runtime", self)

    def handlers(self, name: str) -> list[Callable[[Any], Any]]:
        """返回指定 capability 的 handler 列表副本。

        Args:
            name: capability 名称。

        Returns:
            handler 列表副本（修改不影响 Runtime 内部状态）。

        Raises:
            KeyError: capability 未注册。
        """
        with self._lock:
            if name not in self._layers:
                raise KeyError(f"capability {name!r} not registered")
            return list(self._layers[name])

    @property
    def capabilities(self) -> list[str]:
        """返回所有已注册 capability 的名称。"""
        with self._lock:
            return list(self._metas.keys())

    def capability_meta(self, name: str) -> CapabilityMeta:
        """返回指定 capability 的元数据（含自定义 capability）。"""
        with self._lock:
            if name not in self._metas:
                raise KeyError(f"capability {name!r} not registered")
            return self._metas[name]


def _cancel_workflow_tasks(
    runtime: _RuntimeTaskMixin,
    workflow_id: str,
    *,
    exclude: str | None = None,
) -> None:
    """逐个取消本节点上属于 ``workflow_id`` 的任务。

    两个调用方是同一件事的两种入口：``flow`` 失败兜底（没有发起方句柄）与
    ``Future.cancel(propagate=True)``（跳过发起方自己，故有 ``exclude``）。
    任务表遍历只此一处，避免两条路径对「哪些任务算同一 workflow」各自判断，
    也避免 ``_request_cancel`` 的级联退化成第二次手写过滤。

    单个任务取消失败不阻断其余任务：记 warning 后继续，失败本身由调用方的
    flow 异常向上传播。
    """
    # 一次性取句柄快照：任务表遍历只此一处，避免 list_tasks + 逐 id get_task
    # 的 2N 次加锁。取消动作在锁外执行（可能触发 P2P 广播）。
    with runtime._lock:
        handles = [
            handle
            for task_id, handle in runtime._tasks.items()
            if task_id != exclude and handle.workflow_id == workflow_id
        ]
    for handle in handles:
        try:
            _request_cancel(runtime, handle)
        except Exception:
            _logger.warning(
                "workflow %s: failed to cancel task %s",
                workflow_id,
                handle.task_id,
                exc_info=True,
            )


def _offload_result_frame(task_id: str, raw: bytes, runtime: Any) -> tuple[bytes, bytes | None]:
    """大成功结果帧引用化：返回 ``(control_frame, ref_bytes)``。

    控制面只承载引用（actor 消息解码上限与 wire 帧上限都不应被结果正文触发）：
    超过 ``REF_INLINE_THRESHOLD`` 的成功帧先落本节点 blob store，控制面帧换成
    引用帧。引用帧（远端执行节点由 Rust 结算路径产生）原样透传，不重复落
    blob；小结果与非成功帧不引用化。落 blob 失败降级为上报原始帧并 warning，
    ``ref_bytes`` 为 ``None``。

    ``_orphan_report`` 与 ``_prepare_completed`` 的两处引用化块共用本助手，
    判定/降级/告警口径不允许漂移。
    """
    if is_result_ref(raw):
        return raw, raw[1:]
    if len(raw) <= REF_INLINE_THRESHOLD or raw[:1] != RESULT_FLAG_SUCCESS:
        return raw, None
    # ref 模块模块级依赖本模块（get_current_runtime），无法上提；且仅
    # 大结果路径需要——小结果热路径零延迟导入开销。
    from actant._internal.tasks.ref import _value_store

    try:
        ref_bytes = _value_store(raw, runtime=runtime)
    except Exception:
        # 降级原因经 exc_info 日志承载，不静默。落 blob 失败时仍上报
        # 原始帧：小结果不受影响，大结果会被 actor 解码上限拒绝。
        _logger.warning(
            "task %s: result (%d bytes) failed to store as blob ref; "
            "reporting inline result",
            task_id,
            len(raw),
            exc_info=True,
        )
        return raw, None
    return make_result_ref(ref_bytes), ref_bytes


class _TerminalPlan(NamedTuple):
    """单条终态的两阶段结算计划。

    第一阶段（``_prepare_*``）只做分类/解码并构造上报载荷，不产生任何副作用；
    批量入口收集整批 ``report`` 后一次上报，第二阶段 ``finalize(verdict)`` 才
    落句柄终态、发事件并返回「是否保持等待」。这样批量与单条共用同一套结算
    逻辑，只在「何时上报」上不同。
    """

    handle: Any
    task_id: str
    state: str
    report: dict[str, Any] | None
    finalize: Callable[[str], bool]


# 批量上报单次携带的结果字节预算。actor 消息解码上限为 4 MiB，而单条内联
# 结果上限为 1 MiB；按字节切块保证整批（含重复的 workflow/task id）不会触发
# 解码上限，且单条超大结果仍能独占一块发送。
_REPORT_BATCH_MAX_BYTES = 1 << 20

# 批量节点提交的单批字节预算。ADD_NODES 的载荷包含每个节点的完整 payload，
# 同样受 actor 4 MiB 解码上限约束；按 payload 估算切块，避免大载荷扇出被整批
# 拒绝。单块仍只付一次 journal fsync。
_ADD_NODES_MAX_BYTES = 1 << 20


_U32_MAX = (1 << 32) - 1


def _force_after_ms(force_after: float | None) -> int:
    """把秒数转换为 Cancel 帧的 u32 毫秒；非法值在副作用发生前拒绝。"""
    if force_after is None:
        return 0
    if isinstance(force_after, bool) or not isinstance(force_after, (int, float)):
        raise TypeError(f"force_after must be a number or None, got {force_after!r}")
    if not math.isfinite(force_after) or force_after < 0:
        raise ValueError(f"force_after must be finite and >= 0, got {force_after!r}")
    return min(int(force_after * 1000), _U32_MAX)


def _request_cancel(
    runtime: _RuntimeTaskMixin | None,
    handle: Future,
    *,
    propagate: bool = False,
    force_after: float | None = None,
) -> bool:
    """提交一次取消请求：``Future.cancel`` 与 ``Runtime.cancel_task`` 的唯一实现。

    两个入口必须产生同一组副作用，否则同一次取消会因入口不同只覆盖一部分节点
    或一半职责（典型漂移：句柄入口广播 P2P、按 id 的入口只置本地 cancel_flag，
    于是 flow 任务经 ``cancel_task`` 取消时远端 Worker 收不到）。本函数按序执行
    状态门 → 协作上下文 → 预取消标记 → Rust cancel_flag → P2P 广播 → 级联 →
    排队期占位终态。

    取消是**请求**而非结论——任务可能抢在协作检查点之前跑完。本函数不发布任何
    事件：``TaskLifecycle(kind="cancelled")`` 由 :meth:`_prepare_cancelled` 的
    结算闭包在句柄真正进入取消终态时发布一次，保证事件与句柄终态同源。

    Args:
        runtime: 提交方所属的运行时（``Runtime`` 的本地任务部分）；
            ``None`` 表示句柄脱离运行时（手工构造或 shutdown 之后），此时
            只能执行本地协作取消，步骤 2-5 全部跳过。
        handle: 目标任务的句柄。
        propagate: 级联取消同一 ``workflow_id`` 下的其他本地任务。
        force_after: 取消后若未在给定秒数内协作退出，强制调用清理钩子。
            ``runtime=None`` 时 Cancel 帧通道不存在，宽限由协作上下文的
            force_after 定时器独自承载（步骤 1）；有 Runtime 时宽限随
            Cancel 帧下发（步骤 3），上下文定时器只覆盖本地协作检查点。

    Returns:
        ``True``：请求已提交（已取消的任务幂等返回 ``True``）。
        ``False``：任务已完成（成功/失败），请求未被接受。
    """
    state = handle.state
    if state in ("completed", "failed"):
        return False
    if state == "cancelled":
        return True

    task_id = handle.task_id
    workflow_id = handle.workflow_id
    # 先校验并换算，再触碰任何状态：非法 force_after 不得留下预取消标记或定时器。
    force_after_ms = _force_after_ms(force_after)
    # 1. 协作式取消：任务在下一个检查点看到取消信号并自行退出。force_after
    #    在此直传：runtime=None 时这是唯一的宽限承载通道（无 Cancel 帧可
    #    下发），静默丢弃会让调用方传入的宽限悄悄失效。
    handle._cancel_context(force_after)

    if runtime is not None:
        # 2. 预取消标记：dispatch handler 启动时检查，取消尚未被 Worker 取走的任务。
        runtime._mark_task_cancelled(task_id)
        core = runtime._rust_core
        if core is not None:
            # 3. 本地 cancel_flag：运行中的任务在下一个检查点退出。失败不阻断
            #    其余步骤（尽力而为语义），但不可静默。
            try:
                core.cancel_task(task_id, force_after_ms)
            except Exception:
                _logger.warning("cancel_task failed for %s", task_id, exc_info=True)
            # 4. P2P 广播：远端 Worker 同样置位。按任务 id 定址，故级联时逐任务广播。
            if workflow_id:
                try:
                    core.broadcast_cancel(task_id, workflow_id)
                except Exception:
                    _logger.warning(
                        "task %s: broadcast_cancel failed", task_id, exc_info=True
                    )
        # 5. 级联：同一 workflow 的其余任务各自走一遍完整协议（含各自的广播）。
        if propagate and workflow_id:
            _cancel_workflow_tasks(runtime, workflow_id, exclude=task_id)

    final_state = handle.state
    if final_state in ("completed", "failed"):
        # 竞争：任务在请求过程中跑完。回滚预取消标记——终态回收（清除该标记）
        # 已先于本次登记执行，不回滚会让该 id 永久留在集合里。
        if runtime is not None:
            runtime._clear_task_cancelled(task_id)
        return False
    # 6. 排队期占位终态：让提交方不必等到 Worker 回应就能拿到结论。真实结局
    #    到达时 Future._finish 会覆盖它，反向不成立。
    if final_state == "pending":
        handle._set_cancelled()
    return True


class _RuntimeTaskMixin(_RuntimeBase):
    """本地任务句柄的注册、取消、终态解析与事件发布。"""

    def _publish_task_event(
        self,
        kind: str,
        task_id: str,
        workflow_id: str,
        event_kwargs: dict[str, Any],
    ) -> None:
        """事件批处理器渲染回调：把本 Runtime 绑定到当前线程后直接 emit。

        由 ``_EventTaskGrouper`` 的后台 flush 线程调用（该线程无线程局部 Runtime）。

        Args:
            kind: ``TaskLifecycle`` 事件类型（started / completed / failed /
                cancelled / retried）。
            task_id: 事件源任务 id。
            workflow_id: 事件源工作流 id。
            event_kwargs: 事件附加字段（attempt/error 等）。
        """
        with use_runtime(cast("Runtime", self)):
            _emit_task_event(kind, task_id, workflow_id, **event_kwargs)

    def _emit_batch(self, kind: str, task_id: str, workflow_id: str, **kwargs: Any) -> None:
        """发布一条 ``TaskLifecycle`` 事件。

        无任何 ``TaskLifecycle`` 消费者时自动静默：该 capability 是纯可观测事件，
        唯一消费面为 Python handler，任务执行仍由 worker 结果回调（``_on_task_result``）
        驱动，跳过 emit 不影响执行语义。零消费者由 ``_task_lifecycle_consumers`` 判定。
        已启用批处理（首个事件到达时惰性创建）时把事件累积到
        ``_event_grouper`` 批量派发；未启用（无消费者 / 未 start / 防御性路径）
        时退化为带运行时上下文的同步 emit。
        """
        if not self._task_lifecycle_consumers():
            return
        batcher = self._event_grouper
        if batcher is None:
            # 未启动/停止中不走后台批处理：此时创建线程会留下无人关闭的
            # 空转线程，因此同步 emit。启动标记与线程创建必须在同一把锁内
            # 判定，否则 stop() 刚翻转为 False 时并发回调仍可能新建 batcher，
            # 该线程之后无人 close/flush。
            with self._lock:
                if self._started:
                    if self._event_grouper is None:
                        self._event_grouper = _EventTaskGrouper(
                            render=self._publish_task_event
                        )
                    batcher = self._event_grouper
            if batcher is None:
                self._publish_task_event(kind, task_id, workflow_id, kwargs)
                return
        batcher.add(kind, task_id, workflow_id, **kwargs)

    def _emit_lifecycle(self, handle: Any, kind: str, **kwargs: Any) -> None:
        """按句柄的 ``silent`` 选项发布一条 ``TaskLifecycle`` 事件。

        所有任务生命周期事件都经这里发出：``silent`` 是提交方在 ``@task`` 上
        声明的契约（"这个任务不进事件流"），判定必须与发射点同源，逐点各写
        一次会漏。
        """
        if handle.silent:
            return
        self._emit_batch(kind, handle.task_id, handle.workflow_id, **kwargs)

    def _task_lifecycle_consumers(self) -> bool:
        """批次口径下 ``TaskLifecycle`` 是否仍有 Python 消费者。

        读取 ``_layers[TASK_LIFECYCLE]`` 的非空性。加锁避免与 ``layer()/chain()``
        追加发生竞态；``TaskLifecycle`` 为纯 emit 能力，无 handler 即无可观测消费方。
        """
        with self._lock:
            return bool(self._layers.get(TASK_LIFECYCLE))

    def _on_task_results(self, completions: list[Any]) -> None:
        """批量任务结果回调：Rust 结果泵按分片批量触发。

        每条 ``completion`` 是 ``_TaskCompletion``，含 task_id / state /
        result / error / attempt。Started 逐条处理；需要编排裁决的终态（有本地
        句柄的与无句柄的接管/重派发结果）统一收集后**一次**上报整批
        （``report_task_results_batch``），拿到等长裁决后按原顺序结算句柄。
        同一任务在一批内只保留首条句柄终态，其余按无句柄回灌——与逐条处理时
        「首条结算后句柄已移除」一致。

        事件与句柄终态同源：完成/失败/取消事件始终在句柄写入终态之后发布。
        """
        # 条目按到达顺序排列：report 为上报载荷，plan 为需要结算的本地句柄
        # （无句柄的接管结果 plan 为 None）。
        entries: list[tuple[dict[str, Any] | None, _TerminalPlan | None]] = []
        seen: set[str] = set()
        # 本批成员的提交终态先收集、结束后一次上报，避免每个成员跨一次
        # PyO3 边界。
        submission_records: list[tuple[str, str]] = []
        for completion in completions:
            task_id = completion.task_id
            with self._lock:
                handle = self._tasks.get(task_id)
            if handle is None or task_id in seen:
                if task_id in seen:
                    # 同批重复终态：首条已上报/结算，后续帧是取消双路径或
                    # 回灌重投的重复，丢弃即可（跨批重复走下面的无句柄回灌）。
                    continue
                # 无本地句柄 ≠ 与本地无关：接管/重派发场景下工作流归本节点
                # 编排，任务却由别的节点以「无提交句柄」的方式执行。结果仍
                # 必须回灌 orchestrator，否则接管方的工作流永远停在 Running。
                report = self._orphan_report(completion)
                if report is not None:
                    # 同一批内同一任务的重复无句柄终态只上报一次；与有句柄
                    # 路径共用同一去重集合，避免 orchestrator 收到重复裁决。
                    seen.add(task_id)
                    entries.append((report, None))
                continue
            # 派发代数随每条事件带回：上报时原样交回，编排器据此丢弃被放弃
            # 那次执行的迟到结果。
            handle._attempt = getattr(completion, "attempt", 0)
            if completion.state == TASK_STATE_RUNNING:
                self._apply_task_started(handle)
                continue
            seen.add(task_id)
            plan = self._prepare_terminal(handle, completion)
            if plan is None:
                # 取消不成立（真实结局已到）：回收已终态句柄，避免其永久留在
                # 注册表。一次性取消标记被另一路径占用时句柄仍在途，留给占用方结算。
                if handle.state in ("completed", "failed"):
                    if handle._submission_id is not None:
                        submission_records.append((task_id, handle.state))
                    self._unregister_task(task_id)
                continue
            entries.append((plan.report, plan))
        reports = [report for report, _ in entries if report is not None]
        verdicts = self._report_task_results_batch(reports)
        index = 0
        for report, plan in entries:
            if report is not None:
                verdict = verdicts[index] if index < len(verdicts) else "unavailable"
                index += 1
            else:
                verdict = "unavailable"
            if plan is None:
                # 无句柄结果只回灌 orchestrator，裁决不作用于本地句柄。
                continue
            keep = plan.finalize(verdict)
            self._after_terminal(plan, keep, submission_records)
        if submission_records:
            self._record_submission_terminals(submission_records)

    def _on_task_result(self, completion: Any) -> None:
        """单条任务结果入口（flow 重放与测试使用）。

        结算语义只维护在批量路径 :meth:`_on_task_results`；本方法只是长度为 1
        的批量调用，避免单条与批量两套上报/结算逻辑各自漂移。
        """
        self._on_task_results([completion])

    def _apply_task_started(self, handle: Any) -> None:
        """把句柄置为 running 并发布 started（非终态，不移出注册表）。"""
        handle._set_running()
        # 乱序帧（终态先于 RUNNING 到达，如重放命中与真实帧并发）不补发
        # started：completed 之后的 started 是订阅者无法消化的事件噪声，
        # 与「事件与句柄终态同源」纪律一致。
        if handle.state in ("pending", "running"):
            self._emit_lifecycle(handle, "started")

    def _prepare_terminal(self, handle: Any, completion: Any) -> _TerminalPlan | None:
        """按终态类型构造结算计划；无动作（重复取消等）时返回 ``None``。"""
        state = completion.state
        task_id = completion.task_id
        if state == TASK_STATE_COMPLETED:
            return self._prepare_completed(handle, task_id, completion.result or b"")
        if state == TASK_STATE_FAILED:
            # 任务业务失败由内核按帧类型直接定终态（不再伪装成 COMPLETED 到达）。
            # payload 携带原异常帧；内核自身失败（超时/失联/panic）没有载荷，
            # 只有 error 文本，经 reconstruct_error 重建异常子类。
            error_text = completion.error or "unknown error"
            payload = getattr(completion, "payload", None)
            exc = (
                decode_error_payload(task_id, payload)
                if payload
                else reconstruct_error(error_text)
            )
            return self._prepare_failed(handle, task_id, exc, error_text)
        if state == TASK_STATE_CANCELLED:
            return self._prepare_cancelled(handle, task_id)
        return None

    def _prepare_completed(
        self, handle: Any, task_id: str, raw: bytes
    ) -> _TerminalPlan | None:
        """解析 COMPLETED 结果帧，构造上报载荷与终态结算闭包。"""
        kind, payload_obj, error_text = classify_result_frame(task_id, raw)
        if kind == "cancelled":
            # 取消经 COMPLETED 帧（携带 TaskCancelledError）到达时同样可能被判
            # superseded：必须把 keep 透传给调用方，否则旧代取消会注销句柄、
            # 让等待新代结果的提交方永久悬挂。
            return self._prepare_cancelled(handle, task_id)
        if kind == "failed":
            # 解码失败同样在这里落终态——否则编排节点会永久停留在 Running，
            # 工作流无法封口收尾。
            return self._prepare_failed(handle, task_id, payload_obj, error_text)
        # 控制面只承载引用：大成功结果先落 blob，结果位放引用帧（引用化、
        # 降级与告警口径见 ``_offload_result_frame``）。
        control_frame, ref_bytes = _offload_result_frame(task_id, raw, self)
        # 成功帧的载荷先解码再上报：解码失败必须让编排器看到 Failed。反序
        # （先报 Completed、再解码失败）会在同一 attempt 上产生两条互相矛盾的
        # 裁决——终态守卫丢弃后一条，工作流按 Completed 推进后继，而提交方句柄
        # 却以失败结算，DAG 视图与句柄分叉。大结果走 Ref 不物化，无需解码。
        inline_value: Any = None
        if ref_bytes is None:
            try:
                inline_value = decode_result_value(raw)
            except Exception as exc:
                msg = f"undecodable result for task {task_id!r}: {exc}"
                return self._prepare_failed(handle, task_id, msg, msg)
        report = self._terminal_report(
            handle, task_id, TASK_STATE_COMPLETED, result=control_frame
        )

        def finalize(verdict: str) -> bool:
            if verdict == "superseded":
                # 本代结果属于已被放弃的执行：新代结果仍在途，不能用陈旧结果
                # 结算句柄。保持注册，等新代结果经同一回调到达。
                _logger.info(
                    "task %s: completion superseded by a newer attempt; "
                    "handle stays pending",
                    task_id,
                )
                return True
            if not handle.workflow_id:
                # 独立任务才落终态记录；编排节点结果已在 orchestrator exec 表，
                # 重复写 Store 只会放大体积。先写记录再唤醒等待者，使
                # ``result()`` 返回后 ``get_task_result`` 立即可读。
                self._persist_task_result(task_id, raw, ref_bytes)
            if ref_bytes is not None:
                written = handle._set_result_ref(ref_bytes)
            else:
                # 内联对象路径：直接存对象避免二次序列化；任务返回 bytes
                # （如 echo(b"x")）也按对象存储，不会被误当作序列化结果。
                written = handle._set_result(inline_value)
            # 以 _finish 的真实写入为唯一 emit 条件：并发双路径（真实结果帧与
            # 重放命中重建）只有一个能写入终态，事件与写入一一对应，杜绝
            # completed 双发。占位终态（排队期预取消）被真实结局覆盖时
            # _finish 返回 True（supersedes-cancel 例外），此处照常发布。
            if written:
                self._emit_lifecycle(handle, "completed")
            return False

        return _TerminalPlan(handle, task_id, TASK_STATE_COMPLETED, report, finalize)

    def _prepare_failed(
        self,
        handle: Any,
        task_id: str,
        error_payload: Any,
        error_text: str,
    ) -> _TerminalPlan:
        """构造失败终态的上报载荷与结算闭包。"""
        report = self._terminal_report(handle, task_id, TASK_STATE_FAILED, error=error_text)

        def finalize(verdict: str) -> bool:
            if verdict in ("retry", "ignored", "superseded"):
                _logger.info(
                    "task %s: orchestrator verdict %r; handle stays pending",
                    task_id,
                    verdict,
                )
                if verdict == "retry":
                    # 重试裁决事件：与 started/completed 同一 emit 通道。子进程内
                    # 不发事件，"retried" 的唯一生产发射点在这里——worker 侧重试
                    # 只改写日志。``"ignored"`` 是迟到重复失败（重试已在途），不
                    # 重复发 retried。
                    attempt = getattr(handle, "_attempt", 0)
                    self._emit_lifecycle(
                        handle,
                        "retried",
                        attempt=attempt,
                        next_attempt=attempt + 1,
                        error=error_text,
                    )
                return True
            if verdict == "final":
                _logger.info(
                    "task %s: orchestrator finalized failure; handle settles as failed",
                    task_id,
                )
            # _set_error 接受 BaseException（含 reconstruct 后的异常对象），内部
            # dumps 存入 _error_payload。先落记录再唤醒等待者（同成功路径）。
            if not handle.workflow_id:
                # 失败文本按跨语言编码原样保存；异常对象可序列化时一并保存，
                # 使 get_task_result 重抛与同进程 result() 相同的异常类型。
                self._persist_task_failure(
                    task_id, TASK_STATE_FAILED, error_text, exc=error_payload
                )
            written = handle._set_error(error_payload)
            if written:
                self._emit_lifecycle(handle, "failed", error=error_text)
            return False

        return _TerminalPlan(handle, task_id, TASK_STATE_FAILED, report, finalize)

    def _prepare_cancelled(self, handle: Any, task_id: str) -> _TerminalPlan | None:
        """构造取消终态的上报载荷与结算闭包；不成立的取消返回 ``None``。"""
        if handle.state in ("completed", "failed"):
            _logger.info(
                "task %s: cancel terminal arrived after %s; keeping real outcome",
                task_id,
                handle.state,
            )
            return None
        # 一次性标记：两条取消路径并发到达时只有第一条做结算与发布。
        # 标记由 ``Future`` 在自身锁内原子抢占。
        if not handle._try_begin_cancel_event():
            return None
        report = self._terminal_report(handle, task_id, TASK_STATE_CANCELLED)

        def finalize(verdict: str) -> bool:
            if verdict == "superseded":
                # 陈旧取消同样不得结算句柄；撤销发布标记，让新代的真实取消
                # 仍能走完这条路径。
                handle._reset_cancel_event()
                _logger.info(
                    "task %s: cancellation superseded by a newer attempt; "
                    "handle stays pending",
                    task_id,
                )
                return True
            if not handle.workflow_id:
                self._persist_task_failure(
                    task_id, TASK_STATE_CANCELLED, "cancelled"
                )
            handle._set_cancelled()
            if handle.state in ("completed", "failed"):
                # 上报窗口内另一结果帧抢占了句柄：_set_cancelled 是 no-op，此时
                # 再发 cancelled 会让事件流与句柄终态互相矛盾。
                _logger.info(
                    "task %s: real outcome %s won during cancel; skipping cancel event",
                    task_id,
                    handle.state,
                )
                return False
            self._emit_lifecycle(handle, "cancelled")
            return False

        return _TerminalPlan(handle, task_id, TASK_STATE_CANCELLED, report, finalize)

    def _terminal_report(
        self,
        handle: Any,
        task_id: str,
        state: str,
        *,
        result: bytes | None = None,
        error: str | None = None,
    ) -> dict[str, Any] | None:
        """构造批量上报条目；非编排任务（无 workflow_id）返回 ``None``。"""
        workflow_id = getattr(handle, "workflow_id", "") or ""
        if not workflow_id:
            return None
        return {
            "workflow_id": workflow_id,
            "task_id": task_id,
            "state": state,
            "attempt": getattr(handle, "_attempt", 0),
            "result": result,
            "error": error,
        }

    def _after_terminal(
        self,
        plan: _TerminalPlan,
        keep: bool,
        submission_records: list[tuple[str, str]],
    ) -> None:
        """终态结算后的批次记账与注册表回收；裁决为保持等待时跳过。

        成员终态收集到 ``submission_records``，由调用方在整批结算后一次性
        上报，减少逐成员 PyO3 穿越。
        """
        if keep:
            return
        if plan.handle._submission_id is not None:
            submission_records.append((plan.task_id, plan.handle.state))
        # 终态后从注册表移除（本地孤儿回收）；编排裁决为重试时保持等待。
        self._unregister_task(plan.task_id)

    def _report_task_results_batch(self, reports: list[dict[str, Any]]) -> list[str]:
        """批量上报终态并按字节预算切块，返回与输入等长的裁决字符串。

        上报失败（Runtime 未启动 / actor 不可达）时保留已成功切块的真实裁决，
        仅把未上报部分标为 ``"unavailable"``——一个后续切块的失败不能把前面
        已排定的重试误判为终局。调用方据此按无后续帧结算句柄，避免提交方
        永久悬挂。
        """
        if not reports:
            return []
        verdicts: list[str] = []
        try:
            core = self._require_core()
            chunk: list[dict[str, Any]] = []
            chunk_bytes = 0
            for report in reports:
                size = len(report.get("result") or b"") + len(
                    (report.get("error") or "").encode()
                )
                if chunk and chunk_bytes + size > _REPORT_BATCH_MAX_BYTES:
                    verdicts.extend(
                        str(entry.get("verdict", "none"))
                        for entry in core.report_task_results_batch(chunk)
                    )
                    chunk = []
                    chunk_bytes = 0
                chunk.append(report)
                chunk_bytes += size
            if chunk:
                verdicts.extend(
                    str(entry.get("verdict", "none"))
                    for entry in core.report_task_results_batch(chunk)
                )
        except Exception:
            # 生产结果泵路径：Rust 已在传输层重试（``call_task_result_actor``），
            # 此处失败意味着编排器持续不可达。句柄必须结算（否则提交方永久
            # 悬挂）；工作流由租约到期 / 故障转移接管后重新派发在途任务。
            _logger.error(
                "task result batch report failed after transport retries; "
                "%d result(s) will settle locally without an orchestration verdict "
                "(workflow recovers via lease expiry / failover)",
                len(reports),
                exc_info=True,
            )
            return (verdicts + ["unavailable"] * len(reports))[: len(reports)]
        if len(verdicts) != len(reports):
            # 切块顺序与输入一致，已返回的裁决对应前 N 条；保留它们，只把
            # 缺失的尾部标为 unavailable——整批覆盖会把已排定的重试误判为终局。
            _logger.warning(
                "orchestrator returned %d verdicts for %d results; "
                "keeping known verdicts and treating the remainder as unavailable",
                len(verdicts),
                len(reports),
            )
            missing = len(reports) - len(verdicts)
            if missing > 0:
                verdicts.extend(["unavailable"] * missing)
            else:
                del verdicts[len(reports) :]
        return verdicts

    def _orphan_report(self, completion: Any) -> dict[str, Any] | None:
        """把无本地句柄的终态转成上报条目；无需上报时返回 ``None``。

        只在接管/重派发这类「工作流归本节点编排、任务无提交句柄」的场景下
        发生：截获结果的是执行者本人，句柄却留在提交方（可能已死亡）。成败
        由内核按帧类型判定，本方法只把终态转成编排器可消费的形态。
        """
        workflow_id = getattr(completion, "workflow_id", "") or ""
        task_id = completion.task_id
        state = completion.state
        if not workflow_id or state == TASK_STATE_RUNNING:
            return None
        attempt = getattr(completion, "attempt", 0)
        if state == TASK_STATE_COMPLETED:
            raw = completion.result or b""
            # 控制面只承载引用：大成功结果先落 blob，上报引用帧，避免
            # actor 消息解码上限拒绝结果。失败/取消帧不含待上报的结果
            # 正文，不在此引用化（助手内判定）。
            control_frame, _ref_bytes = _offload_result_frame(task_id, raw, self)
            kind, _value, error_text = classify_result_frame(task_id, control_frame)
            if kind == "cancelled":
                return self._orphan_entry(workflow_id, task_id, attempt, TASK_STATE_CANCELLED)
            if kind == "failed":
                return self._orphan_entry(
                    workflow_id, task_id, attempt, TASK_STATE_FAILED, error=error_text
                )
            return self._orphan_entry(
                workflow_id,
                task_id,
                attempt,
                TASK_STATE_COMPLETED,
                result=control_frame,
            )
        if state == TASK_STATE_CANCELLED:
            return self._orphan_entry(workflow_id, task_id, attempt, TASK_STATE_CANCELLED)
        if state == TASK_STATE_FAILED:
            return self._orphan_entry(
                workflow_id,
                task_id,
                attempt,
                TASK_STATE_FAILED,
                error=completion.error or "task failed (no detail reported)",
            )
        return None

    @staticmethod
    def _orphan_entry(
        workflow_id: str,
        task_id: str,
        attempt: int,
        state: str,
        *,
        result: bytes | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        return {
            "workflow_id": workflow_id,
            "task_id": task_id,
            "state": state,
            "attempt": attempt,
            "result": result,
            "error": error,
        }

    def _register_task(self, task_id: str, handle: Future) -> None:
        """注册一个已提交任务的句柄（由 ``Task.submit`` 调用）。"""
        with self._lock:
            self._tasks[task_id] = handle

    def _unregister_task(self, task_id: str) -> bool:
        """从本地任务表中移除任务句柄（任务完成后孤儿回收）。

        同步清理 ``_cancelled_tasks`` 中的条目，防止集合无界增长。
        所有任务终态路径（``_on_task_result``）都会调用此方法，
        确保 ``_cancelled_tasks`` 不会累积已完成任务的 ID。
        """
        self._clear_task_cancelled(task_id)
        with self._lock:
            if task_id in self._tasks:
                del self._tasks[task_id]
                return True
            return False

    def _mark_task_cancelled(self, task_id: str) -> None:
        """标记任务为预取消/取消中（线程安全）。"""
        with self._lock:
            self._cancelled_tasks.add(task_id)

    def _clear_task_cancelled(self, task_id: str) -> None:
        """清除任务的预取消标记（线程安全）。"""
        with self._lock:
            self._cancelled_tasks.discard(task_id)

    def _is_cancelled(self, task_id: str) -> bool:
        """查询任务是否处于**取消在途**状态（线程安全）。

        这是"取消已请求、尚未被消费"的标记，**不是任务的终态视图**：任务一旦到达
        终态（含已取消）并被注册表回收（:meth:`_unregister_task`），标记即清除。
        因此对**已经取消完成**的任务本方法返回 ``False``。

        三项查询的分工：能否取消看 :meth:`cancel_task` 的返回值；最终结果看
        ``handle.result()``；本方法只用于判断在途取消是否尚未被消费。

        替代直接访问 ``runtime._cancelled_tasks``（无锁读取违反锁定纪律）。
        """
        with self._lock:
            return task_id in self._cancelled_tasks

    def list_tasks(self) -> list[str]:
        """返回本节点在途任务的 ``task_id`` 列表（提交顺序）。

        只含**未终态**任务：任务到达终态（完成 / 失败 / 取消）后即从本地注册表
        回收，因此列表中不出现已结束的任务。孤儿任务（结果无人接收）同样在
        终态时移除。

        Returns:
            `task_id` 列表；无在途任务（或 Runtime 尚未启动）时为空列表。
        """
        with self._lock:
            return list(self._tasks.keys())

    def get_task(self, task_id: str) -> Future | None:
        """按 ``task_id`` 取在途任务句柄（``Future``），不存在返回 ``None``。

        用于从日志 / 监控里拿到 id 后回查状态：``handle.state`` 是非阻塞快照，
        ``handle.result()`` 才阻塞。已终态的任务已被回收，返回 ``None``——
        终态结果请用 :meth:`get_task_result`（持久化记录）。
        """
        with self._lock:
            return self._tasks.get(task_id)

    def get_task_result(self, task_id: str) -> Any:
        """读取独立任务被持久化的终态结果（按 ``task_id`` 跨重启查询）。

        独立任务（不经 workflow 提交）的终态记录写入 ``data_dir`` 的 Store：
        成功任务保存结果帧（大结果只存 ``Ref``），失败/取消保存错误文本。
        **大结果**经 ``ValueStore`` 拉取，与 ``Future.result()`` 语义一致。

        Args:
            task_id: 任务标识（``Future.task_id``）。

        Returns:
            任务返回值。

        Raises:
            InvalidStateError: Runtime 未启动。
            NotFoundError: 没有该 ``task_id`` 的记录——未知任务，或它由
                workflow 提交（节点结果请查 :meth:`get_workflow_state`）。
            TaskCancelledError: 任务以取消终态结束。
            ActantError: 任务以失败终态结束；重抛记录的异常（与
                ``Future.result()`` 同类型），不可反序列化时按文本重建。
        """
        # 不把 core 绑定到局部变量：本方法可能抛异常，异常 traceback 会持有
        # 当前帧的局部引用；局部 core 会延长 LMDB env 的生命周期直到 GC
        # （同进程立即重开同一 data_dir 会撞上 "environment already open"）。
        self._require_core()
        store = self._terminal
        if store is None:
            raise InvalidStateError("Runtime not started")
        return store.task_result(task_id)

    def cancel_task(self, task_id: str) -> bool:
        """尝试取消指定任务。

        取消是请求而非结论：任务可能抢在协作检查点之前跑完。返回 ``True``
        只表示请求已提交，句柄终态随后由真实结局决定（跑完即 ``completed``，
        ``result()`` 正常返回）。``TaskLifecycle(kind="cancelled")`` 由
        :meth:`_prepare_cancelled` 的结算闭包在句柄真正进入取消终态时发布一次。

        与 ``Future.cancel()`` 走同一条实现（:func:`_request_cancel`），
        因此本入口对 flow 任务同样会广播 P2P 取消，而不只是置本地 cancel_flag。

        Returns:
            ``True`` 表示任务存在且取消请求已提交；``False`` 表示任务不存在或已完成。
        """
        handle = self.get_task(task_id)
        if handle is None:
            return False
        return _request_cancel(self, handle)

    def submission_progress(self, submission_id: str) -> SubmissionProgress | None:
        """查询一次提交的进度；未注册返回 ``None``。

        进度由核心 `SubmissionTracker` 计数，但终态由 Python 结果泵在解析
        payload 后经 ``_record_submission_terminals`` 上报（Rust 结果通道无法
        区分协议成功与业务失败）：Completed / Failed / Cancelled 各计一档，
        `pending` 为未结算项。

        提交进度是**进程内存态**：成员索引随各项终态结算逐项移除，提交计数
        条目在终态后仍保留最后一次快照（供轮询方读到 ``finished``），终态提交
        由核心保留最近 64 个、超限自动逐出最旧（已逐出的提交返回 ``None``），
        条目本身只含提交 id 与四个计数。
        """
        from actant.tasks import SubmissionProgress

        if self._rust_core is None:
            return None
        data = self._rust_core.submission_progress(submission_id)
        return SubmissionProgress.from_dict(data) if data is not None else None

    def _record_submission_terminals(self, records: list[tuple[str, str]]) -> None:
        """批量上报提交成员终态（整批一次 PyO3 穿越）。

        只对 ``map`` 成员调用；观测失败不翻转任务语义，记录告警后继续。
        """
        core = self._rust_core
        if core is None or not records:
            return
        try:
            core.record_submission_terminals(records)
        except (RuntimeError, ValueError, TypeError) as e:
            _logger.warning(
                "failed to record %d submission terminal state(s): %s",
                len(records),
                e,
                exc_info=True,
            )


class _RuntimeWorkflowMixin(_RuntimeBase):
    """Orchestrator 工作流的提交、查询与上下文值读写。"""

    @property
    def definition_provider(self) -> DefinitionProvider:
        """本 Runtime 使用的 flow 定义查询面（默认进程级 ``FLOW_REGISTRY``）。"""
        return cast("DefinitionProvider", self._definition_provider)

    def start_flow(
        self,
        name: str,
        *args: Any,
        version: int | None = None,
        timeout_ms: int | None = None,
        failure_strategy: str | None = None,
        provider: DefinitionProvider | None = None,
        **kwargs: Any,
    ) -> Any:
        """提交一个 ``@flow`` 工作流，**不在调用方执行函数体**。

        主入口是模块级 :func:`actant.start_flow`；本方法是绑定当前 Runtime 的
        便捷形式，二者语义一致。

        只落盘工作流外壳与 invocation（flow 名、版本、入参）；函数体由
        :meth:`host_flows` 在任意进程重放。定义未登记时可显式传 ``version``
        （及可选的 ``timeout_ms`` / ``failure_strategy``）；定义已登记时显式
        参数须与登记值一致，否则按定义漂移报错。

        Args:
            name: flow 定义名。
            *args: 传给 flow 函数体的位置参数，随 invocation 持久化。
            version: flow 定义版本；无登记定义时必填。
            timeout_ms: 工作流级 deadline 毫秒。
            failure_strategy: ``"fail_fast"`` / ``"continue"``。
            **kwargs: 传给 flow 函数体的关键字参数。

        Returns:
            :class:`FlowHandle`；跨进程可仅凭 ``workflow_id`` 重建读取。

        Raises:
            InvalidStateError: Runtime 尚未 ``start()``。
            NotFoundError: 当前进程未登记该 flow 名，且未提供 ``version``。
            ValueError: 显式参数与已登记定义不一致。
        """
        if not self._started:
            raise InvalidStateError("Runtime must be started before start_flow()")
        # 延迟导入：`actant._internal.flow` 依赖本模块的 Runtime，模块级导入会成环。
        from actant._internal.flow import start_flow as _start_flow

        return _start_flow(
            name,
            *args,
            runtime=self,
            version=version,
            timeout_ms=timeout_ms,
            failure_strategy=failure_strategy,
            provider=self._definition_provider if provider is None else provider,
            **kwargs,
        )

    def host_flows(
        self,
        *,
        once: bool = True,
        timeout_ms: int = 0,
        driver: FlowDriver | None = None,
        stop_check: Callable[[], bool] | None = None,
    ) -> list[str]:
        """驱动本 ``data_dir`` 中尚未完成、且带 invocation 的 flow。

        主入口是模块级 :func:`actant.host_flows`；本方法是绑定当前 Runtime 的
        便捷形式，二者语义一致。

        定义来自本 Runtime 的 ``definition_provider``（默认进程级
        ``FLOW_REGISTRY``，由 ``@flow`` 导入登记），flow 名与
        入参来自 journal 的 ``Submitted.invocation``——因此提交进程与执行进程
        可以不同。缺失定义/参数的单个工作流会 warning 并跳过，不阻塞其余。

        Args:
            once: ``True`` 扫描一轮后返回；``False`` 持续轮询（host 服务形态），
                直到 ``stop_check`` 返回 ``True``。
            stop_check: 每轮扫描后查询的停止判据；``None`` 表示持续运行。
            timeout_ms: 重放体的工作流级 deadline（0 表示不设）；仅在需要
                新建工作流外壳时生效——外壳已存在（重放恢复）时沿用既有
                deadline。
            driver: 重放执行策略；``None`` 时使用唯一内建驱动 ``EventLoopDriver``。

        Returns:
            实际发起重放的 ``workflow_id`` 列表。

        Raises:
            InvalidStateError: Runtime 尚未 ``start()``，或同进程已有 host loop。
        """
        if not self._started:
            raise InvalidStateError("Runtime must be started before host_flows()")
        # 延迟导入：`actant._internal.flow` 依赖本模块的 Runtime，模块级导入会成环。
        from actant._internal.flow import host_flows as _host_flows

        return _host_flows(
            runtime=self, once=once, timeout_ms=timeout_ms, driver=driver,
            stop_check=stop_check, provider=self._definition_provider,
        )

    def _continued_to(self, workflow_id: str) -> bytes | None:
        """返回该代 ``continue_as_new`` 的后继 workflow id；无后继返回 ``None``。

        权威源是 orchestrator 的 context 表；retention 淘汰会把该表随
        ``delete_all_workflow_keys`` 整体删除，故回退到 continue_as_new 时
        同步写入 Python Store 的淘汰存活副本（见
        ``persistence.record_flow_successor``）。
        """
        recorded = self._get_workflow_context_value(
            workflow_id, _CONTINUED_TO_CONTEXT_KEY
        )
        if recorded is not None:
            return recorded
        store = self._terminal
        if store is None:
            return None
        return store.flow_successor(workflow_id)

    def _record_flow_successor(self, workflow_id: str, successor_id: bytes) -> None:
        """持久化后继指针的淘汰存活副本（写失败只降级为 warning）。"""
        store = self._terminal
        if store is None:
            return
        store.record_flow_successor(workflow_id, successor_id)

    def _submit_workflow(
        self,
        workflow_id: str,
        *,
        failure_strategy: str | None = None,
        timeout_ms: int = 0,
        name: str | None = None,
        version: int = 0,
        args: bytes | None = None,
    ) -> None:
        """创建空持久化工作流外壳（flow 提交路径第一步）。

        flow 函数体首次 ``task.submit()`` 前调用：以空 DAG 持久化工作流，
        后续节点经 :meth:`_add_workflow_node` 增量加入。
        ``timeout_ms > 0`` 时同步设置工作流级 deadline。

        ``name`` / ``version`` / ``args`` 等写入 journal 的 ``Submitted`` 事件，
        使恢复后的任意节点都能重建调用描述；非 flow 提交路径可全部省略。

        Args:
            workflow_id: 工作流唯一标识（``@flow`` 生成）。
            failure_strategy: 失败策略（``"fail_fast"`` / ``"continue"``），
                ``None`` 由 Rust 侧应用默认 FailFast。
            timeout_ms: 工作流级 deadline 毫秒（0 表示不限制）。
            name: flow 定义名；``None`` 表示不记录调用描述。
            version: flow 定义版本；0 表示未声明。
            args: 调用参数的序列化字节（上层序列化，Rust 不解析）。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        core.submit_workflow(
            workflow_id,
            failure_strategy,
            timeout_ms,
            name,
            version,
            args,
        )

    def _add_workflow_node(
        self,
        workflow_id: str,
        node: Any,
        deps: list[str],
    ) -> dict[str, Any]:
        """增量加入单个 DAG 节点（flow 提交路径核心，先持久化再派发）。

        由 ``Task.submit`` 在 flow 上下文中调用。节点在 Orchestrator 内登记、
        建边、同步落盘；重放命中历史时返回已有节点状态（不重新提交），
        提交序列指纹不一致时抛 :class:`FlowReplayError`。

        Args:
            workflow_id: 工作流唯一标识。
            node: ``_DagNode`` 节点定义。
            deps: 参数树引用的上游 ``task_id`` 列表（外部依赖会被 Rust 侧过滤）。

        Returns:
            ``{"created": bool, "state": str | None, "result": bytes | None}``。
            ``created=False`` 表示重放命中：``state``/``result`` 为历史中该
            节点的当前状态与已完成结果字节。

        Raises:
            InvalidStateError: Runtime 未启动。
            FlowReplayError: 提交序列指纹不一致。
        """
        core = self._require_core()
        return cast("dict[str, Any]", core.add_workflow_node(workflow_id, node, deps))

    def _add_workflow_nodes(
        self,
        workflow_id: str,
        nodes: list[Any],
        deps: list[list[str]],
    ) -> list[dict[str, Any]]:
        """批量增量加入 DAG 节点（flow 扇出提交核心）。

        与 :meth:`_add_workflow_node` 语义一致，但每个切块只做一次 actor 调用与
        一次 journal 批次（`Sync` 模式下该块只付一次 fsync）。用于
        ``map`` / ``map`` 在 flow 内的扇出提交；按 payload 字节预算
        切块，避免超过 actor 报文解码上限。

        Returns:
            与 ``nodes``/``deps`` 等长的结果列表；每项字段同
            :meth:`_add_workflow_node` 的返回值。
        """
        core = self._require_core()
        if len(nodes) != len(deps):
            raise ValueError(
                "add_workflow_nodes: nodes and deps length mismatch "
                f"({len(nodes)} != {len(deps)})"
            )
        outcomes: list[dict[str, Any]] = []
        chunk: list[int] = []
        chunk_bytes = 0
        for index, node in enumerate(nodes):
            # 256 字节近似覆盖 task_id / name / deps 等结构开销。
            size = len(getattr(node, "payload", b"") or b"") + 256
            if chunk and chunk_bytes + size > _ADD_NODES_MAX_BYTES:
                outcomes.extend(
                    core.add_workflow_nodes(
                        workflow_id,
                        [nodes[i] for i in chunk],
                        [deps[i] for i in chunk],
                    )
                )
                chunk = []
                chunk_bytes = 0
            chunk.append(index)
            chunk_bytes += size
        if chunk:
            outcomes.extend(
                core.add_workflow_nodes(
                    workflow_id,
                    [nodes[i] for i in chunk],
                    [deps[i] for i in chunk],
                )
            )
        return outcomes

    def submit_dag(
        self,
        workflow_id: str,
        nodes: Sequence[DagNodeSpec],
        *,
        failure_strategy: str | None = None,
        timeout_ms: int = 0,
        semantics: str | None = None,
    ) -> None:
        """整图提交并立即启动（声明式 DAG）。

        与 ``@flow`` 的区别在**谁持有程序计数器**：flow 体随执行逐段登记节点
        （每节点一次 journal append，图只能随上游完成逐段增长）；本方法把整图
        一次交给内核——journal 只有一个批次，图在执行前完整可见。

        Args:
            workflow_id: 工作流标识（唯一）。
            nodes: 节点规格列表，见 :class:`actant.workflow.DagNodeSpec`；节点
                之间用 ``deps`` 声明顺序依赖，边由它派生。要把上游**结果**
                当参数用，在 ``args``/``kwargs`` 里写
                :class:`actant.workflow.DependsOn`——它自动补边，结果由内核
                在派发前搬进载荷。
            failure_strategy: ``"fail_fast"`` / ``"continue"``；``None`` 用默认值。
            timeout_ms: 工作流级 deadline 毫秒；``0`` 表示不限。
            semantics: 图语义，决定「几个前驱成功才可派发」与失败剪枝：

                - ``"all_of"``（默认）：全部前驱成功；任一前驱失败即剪掉整条
                  下游锥。
                - ``"any_of"``：任一前驱成功即派发（OR 合流 / 竞速）。其余
                  分支成了「放弃的尝试」，只要有节点成功，工作流仍报
                  ``Completed``。
                - ``"quorum:<k>"``：前驱中成功 k 个即派发（k-of-n 投票）。
                - ``"named:<name>"``：宿主注册的实现
                  （``RuntimeBuilder::with_graph_semantics``）。

                选择随 DAG 持久化并跨节点传输——故障转移到别的机器后按同一
                套规则继续跑。配 ``"any_of"`` / ``"quorum"`` 时通常应同时给
                ``failure_strategy="continue"``：``fail_fast`` 会在第一个分支
                失败时直接终结工作流，竞速语义就失去意义了。

        Raises:
            ValueError: 节点为空、id 重复、依赖指向未声明节点或自依赖；
                或 ``semantics`` / ``failure_strategy`` 取值无法识别。
            ConfigError: 整图序列化后超过 actor 报文上限（4 MiB），需要拆成
                多个工作流或改用 flow 增量提交。
            InvalidStateError: Runtime 未启动。

        说明:
            节点没有 Python 句柄：结果经 :meth:`get_workflow_state` 的
            ``tasks[*].result`` 读取。被取消/失败的工作流同样如此。
        """
        from actant._internal.dag import compile_nodes

        core = self._require_core()
        dag_nodes, edges = compile_nodes(workflow_id, nodes)
        core.submit_dag(
            workflow_id, dag_nodes, edges, failure_strategy, timeout_ms, semantics
        )

    def cancel_workflow(self, workflow_id: str) -> None:
        """取消整个工作流（flow 失败兜底）。

        工作流及运行中任务置为 Cancelled 终态；已终态时幂等 no-op。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        core.cancel_workflow(workflow_id)

    def _fail_workflow(self, workflow_id: str, error: str) -> None:
        """以 Failed 终态结束工作流并保留错误（flow 函数体异常）。

        与 ``cancel_workflow`` 的区别：业务异常是失败而不是取消；错误串
        进入终态快照，``FlowHandle.result()`` 据此抛 ``WorkflowFailedError``。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        core.fail_workflow(workflow_id, error)

    def _seal_workflow(self, workflow_id: str) -> None:
        """封口工作流节点集（flow 函数体返回信号）。

        封口后 orchestrator 才允许工作流终态判定（增量提交期间全部已知
        节点终态不代表提交序列结束）；全部任务已终态时立即执行终态收尾。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        core.seal_workflow(workflow_id)

    def _register_wait_point(
        self,
        workflow_id: str,
        wait_key: str,
        *,
        kind: str,
        name: str | None = None,
        deadline_ms: int = 0,
    ) -> None:
        """注册持久化等待点。

        等待点是 orchestrator 的挂起原语：``(workflow_id, wait_key, 条件)``
        随工作流快照落盘，条件满足（signal 递交 / timer 到期 / 挂起恢复）时
        追加唤醒事件进入同一历史。**幂等**：同 ``wait_key`` 重复注册为 no-op，
        这是重放体天然幂等的前提。

        Args:
            workflow_id: 工作流标识。
            wait_key: 等待点注册表键（同一工作流内唯一）。
            kind: ``"signal"``（外部信号）、``"timer"``（定时到期）或
                ``"suspend"``（等待 :meth:`resume_suspended` 恢复）。
            name: ``kind="signal"`` 的信号语义名；``None`` 时退化为 ``wait_key``。
            deadline_ms: ``kind="timer"`` 的**绝对** epoch 毫秒到期时刻，须 > 0。

        Raises:
            InvalidStateError: Runtime 未启动。
            ValueError: ``kind`` 非法或 timer 缺 ``deadline_ms``。
        """
        core = self._require_core()
        core.register_wait_point(workflow_id, wait_key, kind, name, deadline_ms)

    def signal_wait_point(
        self,
        workflow_id: str,
        wait_key: str,
        payload: bytes = b"",
    ) -> bytes | None:
        """递交信号唤醒等待点（Signals capability 出口）。

        Args:
            workflow_id: 目标工作流。
            wait_key: 等待点键（flow 内 ``wait_signal(name)`` 对应 ``name``）。
            payload: 随信号携带的任意字节（默认空）。原样进入工作流历史，
                ``wait_signal`` 返回同一份字节；业务序列化由调用方负责。
                上限 4 MiB（与 actor 报文一致）：信号会在内存缓冲与历史中
                各留副本，更大载荷请改传 ``Ref``/值句柄。

        Returns:
            ``bytes`` 表示本次递交**唤醒了一个等待点**（返回其记录的 payload；
            首次递交胜出）。若该等待点此前已唤醒（重放体"已收到 → 直接返回"），
            返回的是历史 payload，重复 signal 幂等。
            ``None`` 表示此刻**没有等待点可被唤醒**，信号已入缓冲——将来注册
            同一 ``wait_key`` 的等待点会**立即生成为已唤醒态**。

        Note:
            **信号缓冲**：等待点注册前抵达的信号不会被丢弃——先入缓冲，待同一
            ``wait_key`` 的等待点注册时**立即生成为已唤醒态**。缓冲是**闩锁**：同一
            ``wait_key`` 已有缓冲时重复递交不再追加历史、不覆盖，直接返回
            ``None``，故"按返回值重试"变安全（重试是 no-op）。

            缓冲与等待点同批落盘，故**跨重启存活**（``recover`` = 快照 + 其后
            事件重放）。唯一会丢的窗口是"缓冲写入后、尚未落盘就崩溃"。

            无法区分"``wait_key`` 拼错"与"等待点尚未注册"——递交时无从得知调用
            方将来会注册什么键。这是信息论限制，不是实现缺失。

        Raises:
            InvalidStateError: Runtime 未启动。
            NotFoundError: 工作流不存在（递交方 id 写错）。
            ValueError: ``wait_key`` 为空。
            SerializationError: ``payload`` 超过 4 MiB 内联上限。
        """
        core = self._require_core()
        return cast(
            "bytes | None",
            core.signal_wait_point(workflow_id, wait_key, payload),
        )

    def resume_suspended(self, workflow_id: str) -> int:
        """恢复挂起：唤醒该工作流所有等待中的 ``suspend`` 等待点。

        与 :meth:`signal_wait_point` 的区别是**语义来源**：signal 等待一个具名
        业务事件，suspend 等待操作员的恢复指令。本方法**只唤醒 ``suspend``
        条件**，不触碰 ``signal`` / ``timer`` 等待点——恢复指令不得冒名顶替一个
        业务信号。

        按 ``workflow_id`` 而非按键唤醒，故调用方无需知道 flow 内部给挂起点分配
        了什么键，且"挂起 → 恢复 → 再挂起 → 再恢复"天然成立。

        Args:
            workflow_id: 工作流标识。

        Returns:
            本次唤醒的挂起点数量；``0`` 表示该工作流当前没有处于挂起中的挂起点
            （幂等——重复调用第二次返回 0）。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return int(core.resume_suspended(workflow_id))

    def _resolve_workflow_context_value(
        self,
        workflow_id: str,
        key: str,
        kind: str,
        candidate: bytes,
    ) -> bytes:
        """解析（首次记录 / 重放命中）确定性上下文值。

        flow 体的 wall-clock / 随机数 / UUID 必须跨重放稳定：首次执行时由
        Python 生成候选值，本方法把它写入工作流历史并返回；重放时命中历史，
        返回**记录值**（候选值被丢弃）。

        Args:
            workflow_id: 工作流标识。
            key: 上下文值键（由 flow 体的调用序号决定，如 ``ctx-1``）。
            kind: 值种类（``"now_ms"`` / ``"uuid"`` / ``"random"``）。
            candidate: 首次执行时的候选值（重放时被忽略）。

        Returns:
            记录值：首次执行等于 ``candidate``，重放时等于历史值。

        Raises:
            InvalidStateError: Runtime 未启动。
            FlowReplayError: 同 ``key`` 的历史记录是另一种 ``kind``。
        """
        core = self._require_core()
        return bytes(
            core.resolve_context_value(workflow_id, key, kind, candidate)
        )

    def _get_workflow_context_value(
        self,
        workflow_id: str,
        key: str,
    ) -> bytes | None:
        """只读查询工作流已记录的确定性上下文值（未记录返回 ``None``）。

        与 :meth:`_resolve_workflow_context_value` 的差异是**不写历史**：
        需要"读一个可能不存在的记录"时用它，避免为缺失键制造一条空记录。
        ``continue_as_new`` 用它读取续跑携带参数。
        """
        core = self._require_core()
        return cast("bytes | None", core.get_context_value(workflow_id, key))

    def _wait_wait_point(
        self,
        workflow_id: str,
        wait_key: str,
        *,
        timeout_ms: int = 0,
    ) -> bytes | None:
        """阻塞等待等待点条件满足（flow 体 park 原语）。

        **调用方须先** :meth:`_register_wait_point`：注册是把等待点写入历史的
        动作，本方法只负责 park。两步之间的竞态由 Rust 侧"先注册句柄、再检查
        是否已 Signaled"关闭——信号早到不会丢失。

        与其它工作流方法不同，本方法**不经 actor 消息循环**（在 actor 内阻塞
        会让全部工作流停摆），而是在 actor 之外阻塞，阻塞期间释放 GIL。

        Args:
            workflow_id: 工作流标识。
            wait_key: 等待点注册表键。
            timeout_ms: 等待上界；``0`` 表示无限等待。

        Returns:
            条件满足时的 payload；``None`` 表示超时，或**等待者被释放**（工作流
            进入终态时 orchestrator 会释放该工作流的全部 park 等待者）。
            这两种含义须由调用方区分——查 :meth:`get_workflow_state` 看工作流是否
            已终态（``actant._internal.flow`` 的 ``_park`` 就是这么做的），否则会把 abort
            误当成"信号返回了空 payload"，让函数体在已死的工作流上继续跑。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast(
            "bytes | None", core.wait_wait_point(workflow_id, wait_key, timeout_ms)
        )

    def _wait_wait_point_async(
        self,
        workflow_id: str,
        wait_key: str,
        *,
        timeout_ms: int = 0,
    ) -> Awaitable[bytes | None]:
        """非阻塞等待等待点条件满足（:meth:`_wait_wait_point` 的 asyncio 版本）。

        返回的 awaitable 在等待点被 signal / timer 唤醒时完成，等待期间不占用
        线程、不阻塞 event loop；调用方仍须先 :meth:`_register_wait_point`。
        语义与阻塞版本一致：``None`` 表示超时或等待者被释放，调用方须自行
        区分（见 :meth:`_wait_wait_point`）。

        Args:
            workflow_id: 工作流标识。
            wait_key: 等待点注册表键。
            timeout_ms: 等待上界；``0`` 表示无限等待。

        Returns:
            解析为 payload ``bytes`` 或 ``None`` 的 awaitable。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast(
            "Awaitable[bytes | None]",
            core.wait_wait_point_async(workflow_id, wait_key, timeout_ms),
        )

    def get_workflow_state(self, workflow_id: str) -> dict[str, Any] | None:
        """查询 Orchestrator 中 workflow 的持久化状态。

        Returns:
            状态字典（``workflow_id`` / ``state`` / ``tasks`` / 计数等），
            不存在时返回 ``None``。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast("dict[str, Any] | None", core.get_workflow_state(workflow_id))

    def get_workflow_state_summary(self, workflow_id: str) -> dict[str, Any] | None:
        """查询 workflow 状态摘要（**不含任务结果**）。

        只返回 ``workflow_id`` / ``state`` / ``failure_strategy`` / ``error`` /
        ``succeeded_count`` / ``total_count``；``tasks`` 与结果字节一概不搬。
        供"轮询终态"这类高频读取使用：完整快照每次都会克隆全部任务结果，
        M 个任务的 flow 以 50ms 轮询即 20·M 次拷贝/秒。终态确认后需要结果时
        再调 :meth:`get_workflow_state` 一次。

        Returns:
            摘要字典；工作流不存在时返回 ``None``。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast(
            "dict[str, Any] | None", core.get_workflow_state_summary(workflow_id)
        )

    def get_workflow_run_state(self, workflow_id: str) -> RunState | None:
        """工作流运行状态的统一只读视图（状态投影）。

        只读 ``get_workflow_state_summary``（不克隆任务结果），由既有快照与
        ``[actant:KIND]`` 错误编码推导 ``type`` / ``name``。工作流不存在时返回
        ``None``；已淘汰的工作流回退到终态摘要。

        Args:
            workflow_id: 工作流标识。

        Returns:
            :class:`actant.tasks.RunState`，或 ``None``。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        summary = self.get_workflow_state_summary(workflow_id)
        if summary is None:
            return None
        return _flow_run_state(summary)

    def get_workflow_node_run_states(self, workflow_id: str) -> dict[str, RunState]:
        """工作流内**全部节点**的运行状态视图（``task_id -> RunState``）。

        读取完整 ``get_workflow_state`` 快照（忽略 ``result`` 字节，不禁用其
        克隆；高频轮询请改用 :meth:`get_workflow_run_state`）。工作流不存在
        时返回空字典。

        Args:
            workflow_id: 工作流标识。

        Returns:
            任务 id 到 :class:`actant.tasks.RunState` 的映射。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        snapshot = self.get_workflow_state(workflow_id)
        if snapshot is None:
            return {}
        tasks = snapshot.get("tasks") or {}
        return {task_id: _task_run_state(task) for task_id, task in tasks.items()}

    def get_workflow_result(self, workflow_id: str) -> Any:
        """读取 workflow 函数体被持久化的返回值。

        返回值在 flow 正常结束时写入 ``data_dir`` 的 Store（大结果只存
        ``Ref``）。失败/取消的 workflow 没有返回值，本方法抛 ``NotFoundError``；
        要判断失败原因请用 :meth:`get_workflow_state`。

        用 ``continue_as_new`` 续跑过的逻辑工作流，返回值只记录在最终一代上；
        本方法沿 ``@continued_to`` 链找到最终代，故用**任意一代**的 id 查询
        结果一致。链上尚未产生返回值时抛 ``NotFoundError``。

        Args:
            workflow_id: 工作流标识（任意一代）。

        Returns:
            函数体返回值（可能是 ``None``——它同样是"已记录"的终态值）。

        Raises:
            InvalidStateError: Runtime 未启动。
            NotFoundError: 没有该 workflow 的返回值记录（未完成、失败/取消，
                或从未在此 ``data_dir`` 运行）。
        """
        self._require_core()
        store = self._terminal
        if store is None:
            raise InvalidStateError("Runtime not started")
        return store.workflow_result(workflow_id, self._continued_to)

    def get_dag(self, workflow_id: str) -> dict[str, Any] | None:
        """查询工作流的 DAG **结构**（Python 暴露面）。

        与 :meth:`get_workflow_state` 的分工：后者是**执行**状态（每个任务的
        ``state`` / ``result`` / ``error`` / ``retry_count`` / ``attempt``），
        本方法是**结构**（节点、依赖边、重试策略、超时、优先级）。

        Returns:
            ``None``（工作流不存在）或 dict：

            - ``workflow_id`` / ``failure_strategy``
            - ``default_retry_policy``：DAG 级默认重试策略。节点自身 ``retry_policy`` 为 ``None`` 时生效的是它（对应 Rust 侧 ``Dag::effective_retry_policy``），故一并暴露。
            - ``nodes``：每项 ``{task_id, name, deps, timeout_ms, priority, retry_policy}``，``deps`` 为前驱 ``task_id`` 列表。
            - ``edges``：每项 ``{from, to}``。

            **不含任务 payload**：它是签名的 cloudpickle 字节，对 Rust 不透明
            且可能很大。需要任务结果请查 :meth:`get_workflow_state` 的
            ``tasks[*]["result"]``。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast("dict[str, Any] | None", core.get_dag(workflow_id))

    def get_workflow_journal(
        self,
        workflow_id: str,
        *,
        after: tuple[int, int, int] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """读取工作流的规范化 journal（跨语言消费面）。

        导出**稳定、自描述**的字段：
        ``{seq, timestamp_ns, logical, kind, workflow_id, task_id, wait_key,
        error, payload, condition, invocation}``。

        - ``kind`` 为小写下划线稳定事件名（``"submitted"`` /
          ``"task_completed"`` 等）。集合还含 ``nodes_sealed`` /
          ``deadline_set`` / ``started_at`` / ``evicted`` 等编排元事件，消费方
          须容忍未知 kind；``evicted`` 可能出现在终态事件之后；
        - ``payload`` 是该事件的不透明业务字节（节点入参、任务结果、信号载荷、
          上下文值），可 base64 后直接导出为 JSON；
        - ``condition`` 是等待点条件的字符串标签；``invocation`` 是提交描述
          dict（无则为 ``None``）。

        Args:
            workflow_id: 工作流标识。
            after: 游标 ``(seq, timestamp_ns, logical)``（取上一项的对应字段）；
                ``None`` 表示从头读取。轮询消费方传游标可只取增量。
            limit: 只取**最近** n 条；``None`` 表示全量。长历史工作流的
                诊断面（bundle / 列表摘要）应传 limit，避免全量读放大。

        Returns:
            按 ``seq`` 升序的 journal 记录列表；工作流不存在时为空。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast(
            "list[dict[str, Any]]",
            core.get_workflow_journal(workflow_id, after=after, limit=limit),
        )

    def get_workflow_history(
        self,
        workflow_id: str,
        *,
        after: tuple[int, int, int] | None = None,
    ) -> list[dict[str, Any]]:
        """读取工作流的底层事件历史（审计出口，事实源）。

        每项 ``{sequence, timestamp_ns, logical, kind, task_id, error, payload}``，
        ``kind`` 为 Rust 事件名，``payload`` 是原始编码字节。历史是**事实源**：
        ``recover`` = 快照 + 其后事件重放，等待点与信号也以事件形式进入同一历史。

        Args:
            workflow_id: 工作流标识。
            after: 游标 ``(sequence, timestamp_ns, logical)``（取上一项的对应
                字段，``timestamp_ns`` 是 epoch 纳秒）；``None`` 表示从头读取。
                ``logical`` 是 HLC 逻辑计数：缺失它会让同一纳秒内的事件在
                边界处被重复返回。

        Returns:
            按 ``sequence`` 升序的历史记录列表；工作流不存在时为空。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast(
            "list[dict[str, Any]]",
            core.get_workflow_history(workflow_id, after=after),
        )

    def get_workflow_invocation(self, workflow_id: str) -> dict[str, Any] | None:
        """读取工作流的提交描述（``Submitted`` 事件中的 invocation）。

        Returns:
            ``{workflow_id, name, version, args}``；
            旧记录或非 flow 提交路径返回 ``None``。``args`` 是上层序列化字节，
            Python 侧可用 ``cloudpickle.loads`` 还原。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast("dict[str, Any] | None", core.get_workflow_invocation(workflow_id))

    def list_workflows(self, *, include_archived: bool = False) -> list[str]:
        """列出 workflow id。

        Args:
            include_archived: ``False``（默认）仅返回内存中活跃的非终态工作流；
                ``True`` 额外遍历 Store（``STORE_KEY_DAG`` 前缀扫描），含已完成
                并淘汰的历史工作流，适合面板展示。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return list(core.list_workflows(include_archived))

    def delete_workflow(self, workflow_id: str) -> None:
        """删除工作流（运维清理）。

        从内存与持久化存储中移除该工作流的全部状态。与
        ``completed_retention_count`` 的自动淘汰互补，供手动清理已完成/
        孤儿工作流。幂等：工作流不存在时为 no-op。

        Warning:
            运行中的工作流删除后其任务结果将不可恢复。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        core.delete_workflow(workflow_id)


class _RuntimeNetworkMixin(_RuntimeBase):
    """节点身份、peer 发现、指标与并发上限。"""

    def _write_node_meta(self) -> None:
        """将节点元数据写入 ``data_dir/node_meta.json``，供 CLI 离线查询。"""
        if not self._data_dir:
            return
        try:
            os.makedirs(self._data_dir, exist_ok=True)
            meta = {
                "node_id": self.node_id,
                "name": self._name,
                "last_started": datetime.now(timezone.utc).isoformat(),
                "version": _PACKAGE_VERSION,
            }
            meta_path = os.path.join(self._data_dir, NODE_META_FILE)
            with open(meta_path, "w", encoding="utf-8") as f:
                json.dump(meta, f, indent=2)
        except OSError:
            _logger.debug("failed to write node_meta.json", exc_info=True)

    @property
    def name(self) -> str:
        """创建 ``Runtime`` 时传入的节点名称；未命名时为空串。"""
        return self._name or ""

    @property
    def node_id(self) -> str:
        """本节点的 Actant 内部 ID（可能是用户提供的 ``name``）。"""
        core = self._require_core()
        return str(core.node_id())

    @property
    def role(self) -> str:
        """本节点拓扑角色：``"both"``（默认）/ ``"orchestrator"`` / ``"worker"``。

        配置决定，启动前后均可读。``"worker"`` 节点不驱动 flow host。
        """
        config = self._config
        return str(config.role) if config is not None else "both"

    @property
    def peer_id(self) -> str:
        """本节点的 iroh P2P peer ID（公钥 hex），用于 ``add_gossip_peer``。"""
        core = self._require_core()
        return str(core.peer_id())

    def listen_addresses(self) -> dict[str, Any]:
        """返回本节点的监听地址信息。

        Returns:
            包含以下字段的 dict：

            - ``endpoint_id``: iroh endpoint ID（节点公钥）
            - ``relay_url``: relay 服务器 URL（若启用），无则为 ``None``
            - ``direct_addrs``: 直连 IP 地址列表
            - ``endpoint_addr``: 完整 NodeAddr 编码（hex postcard），传给对端 ``dial()``
        """
        core = self._require_core()
        addrs = core.listen_addresses()
        return {
            "endpoint_id": addrs.endpoint_id,
            "relay_url": addrs.relay_url,
            "direct_addrs": list(addrs.direct_addrs),
            "endpoint_addr": addrs.endpoint_addr,
        }

    def dial(self, addr: str) -> None:
        """拨号远端节点建立 P2P 直连，并自动加入其 gossip 网络。

        Args:
            addr: 对端 ``listen_addresses()["endpoint_addr"]`` 返回的 hex 字符串。
        """
        core = self._require_core()
        core.dial(addr)

    def add_gossip_peer(self, peer_id: str) -> None:
        """将远端节点加入 gossip 网络（不建立直连）。

        Args:
            peer_id: 对端 ``peer_id`` 返回的 iroh 公钥 hex 字符串
                （注意不是 ``node_id``）。
        """
        core = self._require_core()
        core.add_gossip_peer(peer_id)

    def discover_peers(self) -> list[str]:
        """返回当前已知对等节点的 peer_id 列表。"""
        core = self._require_core()
        return list(core.discover_peers())

    def peers(self) -> list[dict[str, Any]]:
        """枚举当前在线的 peer 节点（节点可见性）。

        每项为 ``node_id`` / ``endpoint`` / ``available_slots`` / ``max_slots`` /
        ``labels`` / ``platform`` / ``last_heartbeat_ms`` / ``role`` /
        ``draining`` / ``available_quotas``。在线判定复用心跳新鲜度语义
        （超过 failure_timeout 未更新即不在线）。

        用于节点可见性与资源核算；基于此数据的路由/调度策略属第 3 层。
        需要类型化视图时交给 :meth:`actant.ext.NodeView.from_peer`（字段与
        本方法返回的键一一对应）。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        # PyO3 每次调用都新建 dict 列表，直接返回即可；再 `dict(item)` 拷贝
        # 一遍纯属浪费（节点可见性可能被高频轮询）。
        return cast("list[dict[str, Any]]", core.peers())

    def update_node_state(
        self,
        *,
        labels: Mapping[str, str] | None = None,
        quotas: Mapping[str, int] | None = None,
        draining: bool | None = None,
    ) -> None:
        """运行时更新本节点状态：标签 / 配额容量 / draining。

        任一参数为 ``None`` 表示保持当前值。标签与 draining 随下一次心跳
        广播给集群；``draining=True`` 停止接纳新任务并让远端路由跳过本节点，
        在途任务继续完成，``draining=False`` 恢复。配额容量整表替换，已用
        单元按差值保留。

        Args:
            labels: 新的标签集（整表覆盖）。总字节量超限抛 ``ConfigError``。
            quotas: 新的命名配额容量（整表覆盖）。
            draining: ``True`` 开始软停，``False`` 恢复。

        Raises:
            InvalidStateError: Runtime 未启动。
            ConfigError: 标签超出允许的字节量。
        """
        core = self._require_core()
        core.update_node_state(
            labels=dict(labels) if labels is not None else None,
            quotas=dict(quotas) if quotas is not None else None,
            draining=draining,
        )


class _RuntimeOpsMixin(_RuntimeBase):
    """存储、健康、诊断与 Worker 控制面。"""

    def on_task_log(
        self,
        callback: Callable[[dict[str, Any]], None],
        *,
        task_id: str | None = None,
    ) -> None:
        """订阅任务日志流。

        任务在 worker 子进程执行期间，``logging``（WARNING 及以上）与
        ``print`` 输出经 stderr 边带回传，每个事件调用
        ``callback({task_id, level, message})``。

        指定 ``task_id`` 时只接收该任务的日志（逐任务通道），省略则接收
        所有任务日志。通道为 tap 语义（best-effort 可丢），不承载正确性语义。

        Args:
            callback: 收到 ``dict(task_id=..., level=..., message=...)`` 时调用，
                在后台线程执行（勿在其中阻塞）。
            task_id: 可选，仅订阅该任务的日志。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        core.register_task_log_callback(callback, task_id)

    def on_worker_state(self, callback: Callable[[dict[str, Any]], None]) -> None:
        """订阅 Worker 生命周期事件。

        节点进入排空/完成排空/停止时调用
        ``callback({state, node_id})``（state ∈ ``draining``/``drained``/``stopped``）。

        Args:
            callback: 在后台线程执行（勿在其中阻塞）。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        core.register_worker_state_callback(callback)

    def why_pending(self, task_id: str) -> str | None:
        """返回任务最近一次延后（Defer）的原因，无在途延后时为 ``None``。

        诊断面：任务因放置无匹配或资源不足被延后重入队时，这里能回答
        「为什么没在跑」——原因含候选级别的失败明细（哪个节点卡在哪个子
        条件）。任务被放置、转发或到达终态后即清空。

        只覆盖**本节点**的延后记录：任务被转发到对端之后才延后的部分记在
        对端账上，需要在对端节点查询。工作流节点因上游未完成而停在
        ``Pending`` 时也不在这里（它从未被派发）——用
        :meth:`pending_nodes` 查「卡在谁后面」。

        ``None`` 有三种含义，用 :meth:`list_tasks` / :meth:`get_task` 区分：
        任务正在跑（从未延后）、任务已终态（记录已随回收清空）、或 id 不存在。
        想看全体延后任务用 :meth:`deferred_tasks`，不必先知道 id。

        Args:
            task_id: 任务 ID（``Future.task_id``）。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast("str | None", core.last_defer_reason(task_id))

    def deferred_tasks(self) -> list[dict[str, Any]]:
        """本节点处于延后状态的任务快照，按已等时长从长到短排序。

        诊断面：与 :meth:`why_pending` 同源，区别是不需要预先知道 ``task_id``
        ——排查「谁在等、等什么、等了多久」时先拿这张表，再对具体 id 追
        :meth:`get_task` 的状态。只覆盖本节点：被转发到对端后才延后的任务
        记在对端账上。任务被放置或到达终态后即从快照消失，因此空列表表示
        此刻本节点没有任务在等待放置 / 配额。

        Returns:
            每项 ``{task_id, reason, waited_ms}``；等最久的排在最前，
            无延后任务时为空列表。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        return [dict(item) for item in self._require_core().deferred_tasks()]

    def pending_nodes(self, workflow_id: str) -> list[dict[str, Any]] | None:
        """列出工作流中**还没开始执行**的节点及其阻塞原因。

        诊断面：工作流停住时，节点常停在 ``Pending`` 而从未被派发——此时
        :meth:`why_pending` 只能返回 ``None``（本节点 Worker 根本没收到这个
        任务）。本方法一次回答「谁没跑、卡在谁后面」：

        - ``waiting_on`` 非空：上游未完成；其中若出现 ``Failed`` /
          ``Cancelled``，该节点不会再跑了；
        - ``waiting_on`` 为空且 ``reason`` 非空：上游已就绪，阻塞在调度侧
          （放置无匹配 / 配额不足），原因与本节点 Worker 的延后记录同源；
        - 两者都为空：节点刚加入、还没轮到派发。

        只读阶段与依赖结构，不搬任务结果，对上百节点的 flow 也只需一次
        轻量查询；完整结果请在该节点终态后查 :meth:`get_workflow_state`。

        Args:
            workflow_id: 工作流标识（``@flow`` 返回句柄的 ``workflow_id``）。

        Returns:
            按 ``task_id`` 排序的列表，每项 ``{task_id, name, waiting_on,
            reason, waited_ms}``；``waiting_on`` 每项为 ``{task_id, state}``，
            ``reason`` / ``waited_ms`` 在无延后记录时为 ``None``。工作流
            不存在时返回 ``None``（空列表表示没有待开始节点）。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        rows = core._pending_nodes(workflow_id)
        if rows is None:
            return None
        deferred = {item["task_id"]: item for item in core.deferred_tasks()}
        pending: list[dict[str, Any]] = []
        for row in rows:
            wait = deferred.get(row["task_id"])
            pending.append(
                {
                    "task_id": row["task_id"],
                    "name": row["name"],
                    "waiting_on": [dict(dep) for dep in row["waiting_on"]],
                    "reason": wait["reason"] if wait is not None else None,
                    "waited_ms": wait["waited_ms"] if wait is not None else None,
                }
            )
        return pending

    def set_max_concurrent_tasks(self, new_max: int) -> bool:
        """运行时调整 Worker 最大并发任务数（仅支持扩容）。

        Returns:
            是否生效。缩容（``new_max <= 当前值``）不受支持：Tokio
            ``Semaphore`` 不能减少 permits，此时返回 ``False``；需要缩容请重启 Worker。
            多执行池（池数量 > 1）同样返回 ``False``：每池容量由池声明固定，
            调整总并发无法在池之间分配。
        """
        core = self._require_core()
        return bool(core.set_max_concurrent_tasks(new_max))

    @property
    def max_concurrent_tasks(self) -> int:
        """Worker 当前最大并发任务数。"""
        core = self._require_core()
        return int(core.max_concurrent_tasks())

    def forget(
        self,
        kind: Literal["task", "workflow_result", "idempotency_key"],
        key: str,
    ) -> None:
        """删除指定类型的持久化登记（幂等）。

        内部记录**不会自动过期**：它们随 ``data_dir`` 长期保留，由部署方按
        自身保留策略显式清理。已执行的副作用不会撤销。

        Args:
            kind: 记录类型。

                - ``"task"``：独立任务的终态记录（``task_id``）。删除后
                  :meth:`get_task_result` 抛 ``NotFoundError``。
                - ``"workflow_result"``：workflow 返回值记录（``workflow_id``）。
                  只删除传入 id 这一代；``continue_as_new`` 链上的其它代需逐个删除。
                - ``"idempotency_key"``：幂等键登记（内存与持久层）。删除后同键
                  提交会重新入队一次；正在执行的首次提交不受影响。
            key: 对应记录的主键。

        Raises:
            InvalidStateError: Runtime 未启动（三种 kind 都需要持久化 Store）。
            ValueError: 未知的 ``kind``。
        """
        if kind not in ("task", "workflow_result", "idempotency_key"):
            raise ValueError(
                f"unknown forget kind {kind!r}: expected 'task', "
                "'workflow_result' or 'idempotency_key'"
            )
        if kind == "idempotency_key":
            self._idempotency.forget(key)
            return
        self._require_core()
        store = self._terminal
        if store is None:
            raise InvalidStateError("Runtime not started")
        if kind == "task":
            store.forget_task(key)
        else:
            store.forget_workflow_result(key)


    def storage_stats(self) -> _StoreStats:
        """返回本地存储容量与使用情况快照。

        供运维周期性采样；启动时已同步上报一次 ``actant.store.*`` 指标。
        ``file_bytes / map_size`` 是写满判断口径（LMDB 高水位），``used_bytes``
        是不含空闲页的实际占用。

        Raises:
            InvalidStateError: Runtime 未启动。
        """
        core = self._require_core()
        return cast("_StoreStats", core.storage_stats())

    def backup_data_dir(self, dest_dir: str | os.PathLike[str]) -> int:
        """在线备份主 Store 与 orchestrator Store 到目录，返回总字节数。

        两个 LMDB 都通过各自的 backup API 复制（带 compaction），可在运行中
        调用。``data_dir/blobs`` 不在本方法范围内：内容寻址存储需要停机后做
        文件系统快照，在线逐文件复制可能得到半写 blob。

        Raises:
            InvalidStateError: Runtime 未启动。
            StorageError: 目录不可创建或复制失败。
        """
        core = self._require_core()
        return int(core.backup_data_dir(os.fspath(dest_dir)))

    @staticmethod
    def verify_backup(path: str | os.PathLike[str]) -> dict[str, Any]:
        """校验 ``backup_data_dir()`` 输出，返回布局与 store 统计。

        会启动一个临时 Runtime 实际打开备份 LMDB，而不是只检查文件存在。

        Raises:
            BackupError: 目录不存在、缺少 store 备份或备份损坏（StorageError 子类）。
        """
        from actant._internal.backup import verify_backup as _verify_backup

        return _verify_backup(os.fspath(path))

    @staticmethod
    def restore_backup(
        path: str | os.PathLike[str],
        data_dir: str | os.PathLike[str],
        *,
        confirmed: bool = False,
    ) -> dict[str, Any]:
        """把备份恢复到 ``data_dir``。

        调用前必须停止目标节点。保留 ``identity.key``，旧 store 目录改名为
        ``store.bak-<时间>-<pid>``；``data_dir/blobs`` 不在备份范围内。

        Raises:
            BackupError: 未传 ``confirmed=True``、备份无效或文件系统操作失败
                （StorageError 子类）。
        """
        from actant._internal.backup import restore_backup as _restore_backup

        return _restore_backup(
            os.fspath(path), os.fspath(data_dir), confirmed=confirmed
        )

    def health(self) -> dict[str, Any]:
        """返回本节点健康 / 就绪快照，供 ``/healthz``、``/readyz`` 等探针聚合。

        快照包含 worker 状态、draining、在线 peer 数与主 Store 容量。主 Store
        读取失败时写入 ``store_error`` 且 ``ready=False``，而不是抛出异常——健康
        探针必须始终能返回。``ready`` 的判定是：worker 为 ``healthy``、未
        draining、且主 Store 可读。

        这是**当前状态快照**，不构成持久化正确性承诺；lifecycle 事件是可丢的
        观测通道，不应作为健康判定依据。``lifecycle_dropped`` 是进程内累计的
        TaskLifecycle 缓冲溢出丢弃数（慢 handler 下由有界缓冲丢最旧事件）。

        Returns:
            未启动时包含 ``started=False`` / ``ready=False``；启动后包含
            ``node_id`` / ``worker_state`` / ``draining`` / ``peer_count`` /
            ``store`` / ``store_error``。
        """
        with self._lock:
            started = self._started
            core = self._rust_core
        if not started or core is None:
            return {
                "node_id": self._name,
                "started": False,
                "ready": False,
                "worker_state": "stopped",
                "draining": False,
                "peer_count": 0,
                "store": None,
                "store_error": None,
                "lifecycle_dropped": 0,
            }
        # 探针契约：始终返回快照，不向上抛。stop() 可能在上面取到 core 之后
        # 并发关闭它，因此整个读取段都必须兜住异常。
        try:
            worker_state = str(core.worker_state())
            draining = bool(core.is_draining())
            node_id = str(core.node_id())
            peer_count = int(core.peer_count())
        except Exception as e:
            _logger.debug("health snapshot failed", exc_info=True)
            return {
                "node_id": self._name,
                "started": True,
                "ready": False,
                "worker_state": "unknown",
                "draining": False,
                "peer_count": 0,
                "store": None,
                "store_error": f"{type(e).__name__}: {e}",
                "lifecycle_dropped": self._lifecycle_dropped(),
            }
        store: dict[str, Any] | None = None
        store_error: str | None = None
        try:
            stats = core.storage_stats()
            store = {
                "entries": stats.entries,
                "used_bytes": stats.used_bytes,
                "file_bytes": stats.file_bytes,
                "map_size": stats.map_size,
                "utilization_ratio": stats.utilization_ratio,
                "readers": stats.readers,
                "max_readers": stats.max_readers,
            }
        except Exception as e:
            # 契约：health 是探针，必须始终返回而不是抛出。仅捕获 ActantError
            # 会让 Rust panic 经 PyO3 转换出的异常逃逸探针。异常类型名一并记入
            # store_error，便于区分存储错误与绑定层错误。
            store_error = f"{type(e).__name__}: {e}"
        return {
            "node_id": node_id,
            "started": True,
            "ready": (
                worker_state == "healthy" and not draining and store_error is None
            ),
            "worker_state": worker_state,
            "draining": draining,
            "peer_count": peer_count,
            "store": store,
            "store_error": store_error,
            "lifecycle_dropped": self._lifecycle_dropped(),
        }

    def _lifecycle_dropped(self) -> int:
        """累计被有界缓冲丢弃的 TaskLifecycle 事件数（无批处理器时为 0）。"""
        batcher = self._event_grouper
        return int(batcher.dropped) if batcher is not None else 0


class Runtime(
    _RuntimeEffectsMixin,
    _RuntimeTaskMixin,
    _RuntimeWorkflowMixin,
    _RuntimeNetworkMixin,
    _RuntimeOpsMixin,
):
    """Capability 注册表 + effect dispatcher。

    所有扩展点都注册为 `Layer`，由 `Runtime` 按 name 分桶存储。
    `Runtime` 提供 `ask` / `perform` / `emit` 三种执行模型。

    # 构造入口

    ``config`` 与便捷参数（``max_concurrent_tasks`` / ``default_task_timeout_ms`` /
    ``drain_timeout_secs`` / ``remote_fallback_delay_ms`` / ``scheduler``）互斥：
    同时给出抛 ``InvalidStateError``（便捷参数会被静默忽略，静默即误导）。
    ``data_dir`` 独立于该规则——未显式传入时回退到 ``config.store.data_dir``，
    再回退到自动临时目录。

    ``Runtime()`` 以默认配置构造 ``_RuntimeCore``：``Store`` 回退到 Rust
    数据面直接读写本节点 LMDB，``ValueStore`` 默认走 Python→Rust blob 桥，两者
    开箱即用；``TaskLifecycle`` / ``WorkflowLifecycle`` 由 Python 引擎发射、
    用户以 handler 订阅。
    覆盖数据面请用 ``rt.layer("Store").chain(handler)``：该 handler 只接管
    **Python 侧发起**的 Store 调用，不改变 Rust 内部直接使用 LMDB 的路径。
    放置类策略由 Rust ``RoutePolicy`` / ``Scheduler`` 或第 3 层外部调度器承担；
    构造时不注册任何 Python 策略 handler。

    # 线程安全

    `Runtime` 内部使用 `threading.RLock` 保护注册表，支持并发注册与查询。
    ``Task.submit`` 通过 ``use_runtime(rt)`` 在独立线程池中传播上下文。

    # 生命周期

    `Runtime` 可作为 context manager 使用：

    ```python
    with actant.Runtime() as rt:
        rt.layer("MyRouter", "ask").chain(my_router)
        result = actant.ask("MyRouter", ctx)
    ```
    """

    def __init__(
        self,
        *,
        name: str | None = None,
        data_dir: str | None = None,
        config: _ActantConfig | None = None,
        max_concurrent_tasks: int | None = None,
        default_task_timeout_ms: int | None = None,
        drain_timeout_secs: int | None = None,
        remote_fallback_delay_ms: int | None = None,
        scheduler: str | None = None,
        route_policy: (
            str | Callable[[dict[str, Any], list[dict[str, Any]]], Any] | None
        ) = None,
        definition_provider: DefinitionProvider | None = None,
    ) -> None:
        # config 与便捷参数互斥（见类 docstring）：同时给出必然有一方被静默
        # 忽略，用户会以为两份设置都生效——显式拒绝而非静默。
        if config is not None:
            given = [
                param
                for param, value in (
                    ("max_concurrent_tasks", max_concurrent_tasks),
                    ("default_task_timeout_ms", default_task_timeout_ms),
                    ("drain_timeout_secs", drain_timeout_secs),
                    ("remote_fallback_delay_ms", remote_fallback_delay_ms),
                    ("scheduler", scheduler),
                )
                if value is not None
            ]
            if given:
                raise InvalidStateError(
                    f"config= and convenience parameter(s) {', '.join(given)} are "
                    "mutually exclusive; the convenience parameters would be "
                    "silently ignored when config= is given"
                )
        self._layers: dict[str, list[Callable[[Any], Any]]] = {}
        self._metas: dict[str, CapabilityMeta] = {}
        self._lock = threading.RLock()
        self._started = False
        self._rust_runtime = None  # PyCapabilityRuntime，延迟绑定
        self._rust_core = None  # _RuntimeCore，保活统一运行时
        self._name = name  # 节点名称，传给 _RuntimeCore
        # 远端放置策略：内置名称（"default" / "label_affinity"）或 Python
        # callable ``(ctx, candidates) -> 决策``，原样传给 _RuntimeCore 解析。
        self._route_policy = route_policy
        # flow 定义查询面：默认进程级 FLOW_REGISTRY；多租户/插件宿主可注入
        # 独立 registry，使 @flow 登记、start_flow 与 host_flows 共用同一作用域。
        if definition_provider is None:
            from actant._internal.flow import FLOW_REGISTRY

            definition_provider = FLOW_REGISTRY
        self._definition_provider = definition_provider
        # data_dir 解析优先级：显式参数 > config.store.data_dir > 自动临时目录。
        # 未指定时自动生成唯一临时目录，避免多实例/多测试共享 LMDB 数据
        # 导致状态污染或测试不稳定。Runtime 拥有该目录时 stop() 负责清理。
        # auto_data_dir 标志随构造参数传给 _build_config 决定网络 preset，
        # 不做路径嗅探——用户显式传入的路径（哪怕位于系统临时目录下）一律尊重。
        if data_dir is None and config is not None:
            data_dir = config.store.data_dir
        if data_dir is None:
            data_dir = tempfile.mkdtemp(prefix="actant-")
            self._owns_data_dir = True
        else:
            self._owns_data_dir = False
        self._data_dir = data_dir  # 持久化目录，传给 _RuntimeCore
        self._config: _ActantConfig | None = self._build_config(
            config=config,
            auto_data_dir=self._owns_data_dir,
            max_concurrent_tasks=max_concurrent_tasks,
            default_task_timeout_ms=default_task_timeout_ms,
            drain_timeout_secs=drain_timeout_secs,
            remote_fallback_delay_ms=remote_fallback_delay_ms,
            scheduler=scheduler,
        )
        # 已提交任务的注册表（本地任务追踪），供 list_tasks/get_task/cancel_task 查询。
        # task_id -> Future；任务查询/取消 API 的数据来源。
        self._tasks: dict[str, Future] = {}
        # 已取消任务集合（Python 端预取消标记），dispatch handler 启动时检查。
        # 用于在 Rust Worker 尚未拉取任务时实现本地取消。
        self._cancelled_tasks: set[str] = set()
        # 提交幂等：进程内句柄缓存 + 持久化映射 + 并发占位协议，见
        # ``IdempotencyLedger``。键基数由调用方控制，未做 TTL/上限裁剪。
        self._idempotency: IdempotencyLedger[Future] = IdempotencyLedger(self)
        # TaskLifecycle 事件批处理器：首个事件到达时惰性创建、stop() 时关闭。
        # 父进程侧每任务 2 次 emit（started/终态）在后台线程批量派发，降低高吞吐
        # 下的回调次数。无消费者或未 start 时不创建，保持为 None。
        self._event_grouper: Any = None
        # 终态记录与 workflow 返回值的持久化：start() 时创建、stop() 时关闭。
        # 未 start（或已 stop）时为 None，此时持久化调用被跳过。
        self._terminal: TerminalRecordStore | None = None
        # 显式安装的扩展：stop() 时逆序 close；无自动发现。
        self._extensions: list[Extension] = []
        # 注册所有内置 capability 为空 layer
        for cap_name, meta in BUILTIN_CAPABILITIES.items():
            self._metas[cap_name] = meta
            self._layers[cap_name] = []

    @staticmethod
    def _build_config(
        *,
        config: _ActantConfig | None,
        auto_data_dir: bool,
        max_concurrent_tasks: int | None,
        default_task_timeout_ms: int | None,
        drain_timeout_secs: int | None,
        remote_fallback_delay_ms: int | None,
        scheduler: str | None,
    ) -> _ActantConfig | None:
        """从 ``config`` 或便捷参数构造 ``_ActantConfig``。

        若提供了 ``config``，直接使用；否则构造一个 ``_ActantConfig``。
        ``auto_data_dir`` 为 ``True``（data_dir 由 Runtime 内部自动生成的
        临时目录）时使用 ``preset="none"`` 禁用 P2P 发现，避免测试/短生命
        周期实例受 iroh 网络初始化抖动影响；用户显式传入 data_dir 时一律
        使用默认 "local" preset，即使路径位于系统临时目录下。
        """
        if config is not None:
            return config
        preset = "none" if auto_data_dir else "local"

        return build_actant_config(
            network=_NetworkConfig(preset=preset),
            max_concurrent_tasks=max_concurrent_tasks,
            default_task_timeout_ms=default_task_timeout_ms,
            drain_timeout_secs=drain_timeout_secs,
            remote_fallback_delay_ms=remote_fallback_delay_ms,
            scheduler=scheduler,
        )

    @classmethod
    def test(
        cls,
        *,
        name: str | None = None,
        max_concurrent_tasks: int | None = None,
        default_task_timeout_ms: int | None = None,
        drain_timeout_secs: int | None = None,
        scheduler: str | None = None,
    ) -> Runtime:
        """创建适用于测试的内存模式 Runtime。

        与 ``Runtime()`` 的区别：
        - **禁用 P2P 发现**：``network.preset="none"``，不启动 iroh 网络栈，
          避免测试环境中 DNS 解析阻塞和端口竞争。
        - **临时 data_dir**：使用 ``tempfile.mkdtemp()`` 创建临时目录，
          ``stop()`` 自动清理，无状态残留。
        - **较短 drain 超时**：默认 5s（而非 30s），加速测试 teardown。

        payload 签名密钥与 ``Runtime()`` 默认一致（为空）：测试无需跨节点
        身份认证，这不是本构造器的差异项。

        适合单元测试、集成测试、CI 环境。不适合生产部署——生产环境
        请使用 ``Runtime.production()``。

        Args:
            name: 节点名称（默认 ``"test-{pid}"``）。
            max_concurrent_tasks: 单节点最大并发任务数（默认 ``num_cpus``）。
            default_task_timeout_ms: 任务默认超时毫秒（默认 30000）。
            drain_timeout_secs: 退出时等待在途任务的最长秒数（默认 5）。
            scheduler: 调度器类型（``"priority"`` / ``"fifo"``，默认 ``"priority"``）。
        """
        rt = cls(
            name=name or f"test-{os.getpid()}",
            data_dir=None,  # 自动创建临时目录，preset 自动为 "none"
            max_concurrent_tasks=max_concurrent_tasks,
            default_task_timeout_ms=default_task_timeout_ms,
            drain_timeout_secs=(
                drain_timeout_secs
                if drain_timeout_secs is not None
                else TEST_DRAIN_TIMEOUT_SECS
            ),
            scheduler=scheduler,
        )
        return rt

    @classmethod
    def production(
        cls,
        *,
        payload_signing_key: str,
        data_dir: str,
        max_concurrent_tasks: int | None = None,
        default_task_timeout_ms: int | None = None,
        drain_timeout_secs: int | None = None,
        remote_fallback_delay_ms: int | None = None,
        scheduler: str | None = None,
        network: Any = None,
        failover: Any = None,
        gossip: Any = None,
    ) -> Runtime:
        """创建生产级 Runtime，强制启用 payload 完整性签名。

        与 ``Runtime()`` 的区别：
        - **强制要求** ``payload_signing_key`` 非空（否则 ``ConfigError``），
          防止生产部署因默认空密钥导致 payload 完整性保护被静默禁用。
        - 显式设置 ``require_payload_signing=True``：任一节点密钥不匹配
          时跨节点消息会被对端拒绝，提供集群身份认证。
        - **强制心跳节点记录 MAC**（``require_signed_records=True``）：
          心跳与 claim 以集群共享密钥计算 BLAKE3 keyed MAC（与数据面同一信任
          边界），未持密钥的对端无法伪造记录加入集群视图；``name`` 必须留空
          （node_id 自动采用持久身份），友好展示名请用 ``node_labels``。
        - **空 allowlist 拒启**：``network.allowed_peer_ids`` 为空时直接
          ``ConfigError``——开放成员身份不属于生产语义。节点身份字符串可在
          启动前经 ``Runtime`` 的 ``peer_id`` 查询（iroh 传输下即 endpoint id），
          逐一登记进各节点的白名单；白名单元素是节点身份字符串，含空白或空
          条目会在启动期报 ``ConfigError``。
        - ``data_dir`` 必填：生产部署必须显式指定持久化目录，
          避免使用临时目录导致重启后状态丢失。节点身份密钥持久化于
          ``data_dir/identity.key``，endpoint id 因此跨重启稳定，
          白名单登记一次即长期有效。

        生产安全硬约束（signing key 非空 / allowlist 非空 / 强制节点记录签名）
        的校验实现见 ``actant._internal.config.validate_production_safety``，与
        ``ext.config.RuntimeConfigBuilder`` 共用同一份。

        Args:
            payload_signing_key: 集群共享密钥，所有节点必须一致。空字符串
                会抛 ``ConfigError``。
            data_dir: 持久化数据目录，必填。``node_id`` 取持久身份的
                endpoint id，保证集群内唯一且重启稳定。
            max_concurrent_tasks: 单节点最大并发任务数（默认 ``num_cpus``）。
            default_task_timeout_ms: 任务默认超时毫秒（默认 30000）。
            drain_timeout_secs: 退出时等待在途任务的最长秒数（默认 30）。
            remote_fallback_delay_ms: 远程回退延迟毫秒（默认 500）。
            scheduler: 调度器类型（``"priority"`` / ``"fifo"``，默认 ``"priority"``）。
            network: ``_NetworkConfig``，``None`` 用默认 ``local`` preset。
            failover: ``_FailoverConfig``，``None`` 用默认。
            gossip: ``_GossipConfig``，``None`` 用默认。

        Raises:
            ConfigError: ``payload_signing_key`` 为空、``data_dir`` 为空、
                ``network.allowed_peer_ids`` 为空，或生产安全约束不满足
                （与 Rust ``ActantError::Config`` 同一层级）。
        """
        if not data_dir:
            raise ConfigError(
                "production() requires an explicit data_dir: "
                "temporary directories are not safe for production persistence"
            )
        config = build_actant_config(
            payload_signing_key=payload_signing_key,
            network=network,
            failover=failover,
            gossip=gossip,
            max_concurrent_tasks=max_concurrent_tasks,
            default_task_timeout_ms=default_task_timeout_ms,
            drain_timeout_secs=drain_timeout_secs,
            remote_fallback_delay_ms=remote_fallback_delay_ms,
            scheduler=scheduler,
            production=True,
        )
        # 生产模式不设 name：node_id 取 data_dir 下的持久身份，与集群
        # 视图和 endpoint id 对齐。
        rt = cls(data_dir=data_dir, config=config)
        return rt

    def install(self, extension: Extension) -> Runtime:
        """安装一个显式扩展；``stop()`` 时按安装逆序关闭。

        没有自动发现、没有配置驱动的加载顺序——扩展由调用方显式传入。
        ``install`` 在 Runtime 已启动后调用；重复安装同一扩展对象报错。

        Raises:
            InvalidStateError: Runtime 未启动，或扩展已安装。
            TypeError: 对象缺少 ``install(runtime)`` / ``close()``。
        """
        # 延迟导入：`actant.ext` 包初始化会加载配置/发现模块，不应成为 Runtime
        # 模块导入的一部分（也避免潜在的 runtime ↔ ext 初始化环）。
        from actant.ext.extension import Extension

        if not isinstance(extension, Extension):
            raise TypeError(
                "extension must provide name, install(runtime) and close(): "
                f"got {type(extension).__name__}"
            )
        with self._lock:
            if not self._started:
                raise InvalidStateError("Runtime must be started before install()")
            if extension in self._extensions:
                raise InvalidStateError(
                    f"extension {getattr(extension, 'name', extension)!r} already installed"
                )
            self._extensions.append(extension)
        try:
            extension.install(self)
        except BaseException:
            with self._lock:
                if extension in self._extensions:
                    self._extensions.remove(extension)
            raise
        return self

    def _close_extensions(self) -> Exception | None:
        """逆序关闭扩展；单个失败不阻断其余，返回首个异常。"""
        with self._lock:
            extensions = list(self._extensions)
            self._extensions.clear()
        first: Exception | None = None
        for extension in reversed(extensions):
            try:
                extension.close()
            except Exception as exc:
                _logger.warning(
                    "extension %r close failed",
                    getattr(extension, "name", extension),
                    exc_info=True,
                )
                first = first or exc
        return first

    def start(self) -> Runtime:
        """启动 Runtime，设置为当前线程的活跃 Runtime。

        启动时创建统一的 Rust `_RuntimeCore`，并从中获取 `_CapabilityRuntime`
        视图作为 Python handler 缺失时的内置回退路径。两者共享同一套
        tokio runtime 与 capability 句柄。

        分布式任务执行：启动时创建 Rust `_RuntimeCore` 并以进程池后端执行任务。
        提交的任务经 ``submit_task`` 投递到后台 channel，由 **scheduler
        ``enqueue`` → ``ProcessTaskDispatcher``** 分发到 worker 子进程执行；
        注册结果回调，使 ``Future`` 能在任务完成时被解析。

        工作流恢复不在启动路径内隐式执行：重放会执行用户 flow 代码并重新派发
        任务，必须由调用方显式调用 :meth:`host_flows`（或运行
        ``actant worker --host-flows``）。
        """
        with self._lock:
            if self._started:
                return self
            if self._rust_runtime is None:
                from actant.actant import _RuntimeCore

                core = _RuntimeCore(
                    name=self._name,
                    data_dir=self._data_dir,
                    config=self._config,
                    route_policy=self._route_policy,
                )
                self._rust_runtime = core.capability_runtime()
                # 保留 core 引用，避免其被提前释放导致 tokio runtime 关闭。
                # 后续如需访问 workflow / network 句柄，也通过此 core。
                self._rust_core = core
            rust_core = self._rust_core
            if rust_core is not None:
                rust_core.register_task_result_callback(self._on_task_results)
                # ValueStore 默认 handler（Python→Rust blob 桥）。
                # 用户预注册的 handler 优先（perform 取链末位），仅链为空时链入。
                if not self._layers.get(VALUE_STORE):
                    self._layers[VALUE_STORE].append(_DefaultValueStoreHandler(self))
            self._started = True
            # TaskLifecycle 事件批处理器按需创建：没有订阅者时不启动后台
            # 线程，避免每个 Runtime 常驻一个 25ms 唤醒的空转线程。
            self._event_grouper = None
            self._terminal = TerminalRecordStore(self)
        _runtime_local.runtime = self
        # 启动 Worker 守护循环（订阅 P2P topic + 任务执行循环）。
        # 非阻塞：worker.run() 在 tokio 后台 spawn，使任务能被调度执行。
        # serve() 内部会事件驱动等待 Worker 进入任务执行循环（基于 watch channel），
        # 因此此处无需 time.sleep(0.1) 等硬编码等待。
        #
        # _serve() 需要 _started 已置位才肯启动（见其守卫），所以置位在
        # 此处；但失败必须整体回滚，否则调用方拿到 _started=True 而 worker 未
        # 运行，且上面两个后台线程无人关闭。
        try:
            self._serve()
            # 写入 node_meta.json 供 `actant status --data-dir` 离线读取。
            self._write_node_meta()
        except BaseException:
            self._rollback_start()
            raise
        return self

    def _release_resources(self) -> Exception | None:
        """关闭事件批处理器、终态记录与 Rust core，清理线程上下文与自有临时目录。

        返回首个清理异常供调用方决定传播还是记录；本方法自身不抛出，避免
        "启动失败"与"回滚失败"两类错误互相掩盖。用户显式传入的 data_dir 一律保留。
        """
        first_err: Exception | None = None
        # 批处理器须在 rust core 释放前关闭，使剩余事件仍能正常 emit。
        if self._event_grouper is not None:
            try:
                self._event_grouper.close()
            except Exception as e:
                _logger.warning("failed to close event batcher", exc_info=True)
                first_err = first_err or e
            self._event_grouper = None
        # 终态记录写入经 Store capability 访问 LMDB，同样必须先于 core 释放。
        if self._terminal is not None:
            try:
                self._terminal.close()
            except Exception as e:
                _logger.warning("failed to flush terminal record writer", exc_info=True)
                first_err = first_err or e
            self._terminal = None
        with self._lock:
            self._started = False
            core = self._rust_core
            # 显式置空并 del：shutdown 已释放 GIL，延迟到 GC 时 Drop iroh/actor
            # 资源会在持有 GIL 的状态下死锁。
            self._rust_core = None
            self._rust_runtime = None
        if core is not None:
            try:
                core.shutdown()
            except Exception as e:
                _logger.warning("runtime shutdown failed", exc_info=True)
                first_err = first_err or e
            finally:
                # shutdown 可能抛错；无论成败都在释放 GIL 的当下丢弃 core 引用。
                del core
        if getattr(_runtime_local, "runtime", None) is self:
            _runtime_local.runtime = None
        # 重复 stop() 时目录可能已被第一次清理；存在性检查后再删。
        if self._owns_data_dir and self._data_dir and os.path.exists(self._data_dir):
            shutil.rmtree(self._data_dir, ignore_errors=True)
        return first_err

    def _rollback_start(self) -> None:
        """回滚 ``start()`` 中 ``serve()`` 之后的失败：只释放资源，不向上抛错。"""
        self._release_resources()

    def stop(self) -> None:
        """停止 Runtime，清除线程上下文并触发 Rust 侧优雅关闭。

        Rust ``shutdown`` 内部自带 15s 软超时；超时不阻塞 Python 主线程。
        清理失败不阻断后续步骤，首个错误在资源全部释放后向上抛出。

        **提交进度终态保证**：仍在册的任务句柄在核心释放**之前**结算为
        cancelled，并把终态计入核心 ``SubmissionTracker``——每次已注册提交必然
        达到 ``finished``，进度不会停在中间计数。stop 返回后 core 已释放，
        ``submission_progress`` 恒返回 ``None``：提交最终快照只在 stop 过程中可读
        （TaskLifecycle cancelled 事件则是停机前的完整终态流）。
        """
        # 先翻转启动状态：并发事件回调不再创建新的后台批处理线程，
        # 避免它们在 close() 之后把线程重新拉起而无人回收。
        with self._lock:
            self._started = False

        # 扩展可能在 close 中调用 Runtime（停线程/读状态），必须在核心释放前关闭。
        extension_err = self._close_extensions()
        # 仍在册的句柄必须结算为 cancelled：shutdown 之后不会再有结果回灌，
        # 留着 pending 会让 ``h.result()`` 一直阻塞到超时、``h.state`` 永远停在
        # running。已在 shutdown 期间拿到真实结果的句柄已由 ``_on_task_result``
        # 注销，这里只会碰到真正未结算的那批。结算必须在 ``_release_resources``
        # 置空 core 之前完成：batch 终态记账（``_record_submission_terminals``）与
        # cancelled 事件都要在核心存活时落账，否则已注册批次的进度会永久停在
        # 中间计数。
        with self._lock:
            unsettled = list(self._tasks.values())
            self._tasks.clear()
            self._cancelled_tasks.clear()
        cancelled_records: list[tuple[str, str]] = []
        for handle in unsettled:
            try:
                handle._set_cancelled()
                # 句柄进入终态就必须有对应事件：这是订阅者最后一次能观察到该任务
                # 的机会。批处理线程尚未关闭，事件经 batcher 合并、由其 close()
                # 统一刷出（无订阅者时为空操作）。
                # 与 _prepare_cancelled 的结算闭包共用 _cancel_event_published 一次性守卫。
                if handle.state == "cancelled":
                    if handle._submission_id is not None:
                        cancelled_records.append((handle.task_id, "cancelled"))
                    if handle._try_begin_cancel_event():
                        self._emit_lifecycle(handle, "cancelled")
            except Exception:  # 单个句柄结算失败不得阻断 stop
                _logger.warning("failed to settle pending task on stop", exc_info=True)
        self._record_submission_terminals(cancelled_records)
        shutdown_err = self._release_resources()
        # 按发生顺序上报首个错误：扩展关闭先于核心释放。
        if extension_err is not None:
            raise extension_err
        if shutdown_err is not None:
            raise shutdown_err

    def __enter__(self) -> Runtime:
        return self.start()

    def __exit__(self, *exc: Any) -> None:
        """退出 with 块时停止 Runtime。

        **异常处理**：若 with 块内有业务异常（``exc[1] is not None``），
        stop 的清理异常被 log 后吞掉，**不掩盖**业务异常（遵循 PEP 343 惯例）。
        若 with 块无异常，stop 的 shutdown 异常正常向上传播。
        """
        business_exc = exc[1] is not None
        try:
            self.stop()
        except Exception:
            if business_exc:
                _logger.warning("Runtime.stop() failed during __exit__; suppressed", exc_info=True)
            else:
                raise

    def _serve(self) -> None:
        """启动 Worker 守护循环（订阅 P2P topic + 任务执行循环）。

        由 ``start()`` 调用，不对外暴露：``start()`` 是唯一启动入口。
        非阻塞：`worker.run()` 在 Rust tokio runtime 后台 spawn，直到 `stop()` 取消。
        """
        with self._lock:
            if not self._started:
                raise InvalidStateError("Runtime must be started before starting the worker")
            if self._rust_core is not None:
                self._rust_core.serve()

    def __repr__(self) -> str:
        node_id = ""
        if self._started and self._rust_core is not None:
            with suppress(Exception):
                node_id = f", node_id={self._rust_core.node_id()!r}"
        return f"Runtime(capabilities={len(self._metas)}, started={self._started}{node_id})"


@contextmanager
def use_runtime(rt: Runtime) -> Iterator[None]:
    """临时切换当前线程的活跃 Runtime。"""
    prev = getattr(_runtime_local, "runtime", None)
    _runtime_local.runtime = rt
    try:
        yield
    finally:
        _runtime_local.runtime = prev


# 分层纪律（放置类策略不进 Python handler；数据面 capability 可经 `layer().chain()`
# 覆盖，但只影响 Python 侧发起的 effect）见
# `docs/architecture/framework-contract.md`「Python 侧 capability 扩展路径」。
