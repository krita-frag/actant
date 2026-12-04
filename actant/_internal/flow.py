"""工作流编排：``@flow`` 装饰器（重放模型）。

``@flow`` 把普通函数变成可持久化、可重放的工作流：函数体内调用 ``task.submit()``
组合任务，``Future`` 作为下游参数时自动解析依赖。节点由 Rust Orchestrator
先持久化再派发；崩溃后按「快照 + 事件重放」续跑，已完成节点不重跑。

设计细节见 ``docs/guide/flows.md``：返回值与终态、提交与重放、重试归属、
确定性契约、代码演进、超时、等待点、挂起与恢复。

用法::

    import actant

    @actant.task
    def extract(src):
        return open(src).read()

    @actant.task
    def transform(raw):
        return raw.upper()

    @actant.task
    def load(data):
        print("loaded:", data)

    @actant.flow
    def pipeline(src):
        raw = extract.submit(src)        # Future
        upper = transform.submit(raw)    # 自动等待 extract 完成后取结果传入
        load.submit(upper)               # 自动等待 transform
        return upper.result()

    with actant.Runtime() as rt:
        rt.layer("WorkflowLifecycle", "emit").chain(
            lambda e: print(f"flow {e.kind}: {e.workflow_id}")
        )
        print(pipeline("data.txt"))
"""

from __future__ import annotations

import asyncio
import atexit
import logging
import os
import random
import struct
import sys
import threading
import time
import uuid
import weakref
from collections.abc import Callable, Mapping
from concurrent.futures import Future as _ExecutorFuture
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar, Token, copy_context
from dataclasses import dataclass, field
from functools import partial, wraps
from types import SimpleNamespace
from typing import Any, NoReturn, ParamSpec, Protocol, TypeVar, cast, overload

import cloudpickle

from actant._internal.base import (
    _CONTINUED_TO_CONTEXT_KEY as _CONTINUED_TO_KEY,
)
from actant._internal.base import (
    TASK_STATE_CANCELLED,
    TASK_STATE_COMPLETED,
    TASK_STATE_FAILED,
    WORKFLOW_STATE_CANCELLED,
    WORKFLOW_STATE_COMPLETED,
    WORKFLOW_STATE_FAILED,
)
from actant._internal.context import (
    _require_runtime,
    _set_current_runtime,
    get_current_runtime,
    use_runtime,
)
from actant._internal.dispatch import is_async_fn, run_coro_as_sync
from actant._internal.persistence import _decode_successor_id
from actant._internal.placement import PlacementDecl, compile_placement
from actant._internal.pool import Pool, resolve_pool_name
from actant._internal.runtime import (
    Runtime,
    _cancel_workflow_tasks,
)
from actant._internal.tasks.helpers import CallbackErrorPolicy, _emit_capability_event
from actant._internal.tasks.result import _raise_if_blocking_in_loop
from actant._internal.tasks.walk import walk_args_async
from actant._internal.view import RunState
from actant.capabilities import WORKFLOW_LIFECYCLE, WorkflowEvent
from actant.driver import EventLoopDriver, FlowDriver
from actant.exceptions import (
    ActantTimeoutError,
    FlowReplayError,
    InternalError,
    InvalidStateError,
    NotFoundError,
    WorkflowCancelledError,
    WorkflowFailedError,
)
from actant.tasks import Future

_logger = logging.getLogger("actant.flow")

P = ParamSpec("P")
R = TypeVar("R")
R_co = TypeVar("R_co", covariant=True)

# DAG 合法失败策略（镜像 Rust FailureStrategy::parse 接受的规范字符串）。
_VALID_FAILURE_STRATEGIES = ("fail_fast", "continue")


def _validate_flow_options(*, version: int, failure_strategy: str | None) -> None:
    """校验 ``@flow`` 的执行选项。"""
    if version < 0:
        raise ValueError(f"flow: version must be >= 0, got {version}")
    if failure_strategy is not None and failure_strategy not in _VALID_FAILURE_STRATEGIES:
        raise ValueError(
            f"flow: failure_strategy must be one of "
            f"{_VALID_FAILURE_STRATEGIES} or None, got {failure_strategy!r}"
        )


# flow 体返回后轮询工作流终态的间隔（秒）。终态由最后一个任务完成触发，
# 无推送通道可用（TerminalWaiterRegistry 未暴露 PyO3 桥），轮询复用
# get_workflow_state_summary 既有查询面。长 flow 占多数，采用指数退避：
# 首轮 50ms，逐轮翻倍，上限 500ms（终态只影响最后一段延迟）。
#: 终态推送等待的兜底 park 上限（秒）。正常路径终态释放即刻唤醒；
#: 该上限只兜底「唤醒丢失」场景（引擎关停、伪造信号），并非轮询周期。
_FLOW_TERMINAL_PARK_CAP_S = 0.5
#: 终态推送使用的等待键。``@`` 前缀是引擎合成等待点的保留命名空间
#: （wait_signal 已禁止 ``@`` 名），外部 signal_wait_point 误用该键只会
#: 让等待者多读一次摘要，正确性不受影响。
_FLOW_TERMINAL_WAIT_KEY = "@terminal"

# host loop 在一轮扫描没有可驱动工作流时的休眠间隔（秒），避免忙等。
_HOST_IDLE_POLL_INTERVAL_S = 0.5

#: flow 返回值异步落盘阈值。超过此大小（仅对可直接测长的 bytes/str）把
#: 序列化 + Store/blob 写入放到后台线程；completed 事件仍在其后广播。
_FLOW_RESULT_ASYNC_THRESHOLD = 8 * 1024 * 1024
_FLOW_RESULT_SAVE_EXECUTOR = ThreadPoolExecutor(
    max_workers=2, thread_name_prefix="actant-flow-result"
)
# 解释器退出时回收后台落盘线程；不等待在飞任务，避免大结果落盘阻塞退出。
atexit.register(_FLOW_RESULT_SAVE_EXECUTOR.shutdown, wait=False)

#: 挂起等待点的条件种类（Rust 侧 `WaitCondition::Suspend`）。
_SUSPEND_KIND = "suspend"

#: 挂起等待点的键前缀。与 `@timer-{n}` 同构：键由**等待序号**决定，故同一
#: flow 内多次挂起各自独立（`resume_suspended` 按 workflow_id 唤醒，不要求
#: 调用方知道具体键）。
_SUSPEND_WAIT_PREFIX = "@suspend-"

#: 当前 flow 上下文状态。
#:
#: 用 ``ContextVar`` 而非 ``threading.local``：同步 flow 体在单个执行器线程内
#: 完成，``copy_context`` 保证调用方上下文随任务进入该线程；``async def`` flow
#: 的多个协程共享同一个 event loop 线程，只有 contextvar 能随 asyncio Task
#: 隔离——``await`` 让出控制权后，其他协程设置的状态不会污染本协程。
_flow_state: ContextVar[_FlowState | None] = ContextVar("actant_flow_state", default=None)

#: flow 定义版本在确定性上下文表中的保留键/种类。
#:
#: 版本与 ``ctx-{n}`` 共用同一张记录表（它本质上也是一个"首次写入、重放读回"
#: 的确定性值），但键空间独立：``ctx-{n}`` 由调用序号决定，版本键是单例。
_FLOW_VERSION_KEY = "@flow_version"
_FLOW_VERSION_KIND = "workflow_version"

#: ``patched()`` 分支决策在确定性上下文表中的键前缀/种类。
#:
#: 键是 ``patch:{change_id}``（按 change_id 寻址，而非调用序号）：同一个
#: change_id 在重放体里无论执行多少次都取回同一条决策。
_PATCH_KEY_PREFIX = "patch:"
_PATCH_KIND = "patched"

#: ``continue_as_new`` 携带参数在**新工作流**上下文表中的保留键/种类。
#:
#: 续跑的持久性靠它：新工作流外壳先落盘、携带参数随之入历史，之后函数体才
#: 在新工作流上执行。进程若在两者之间崩溃，``host_flows`` 读到携带参数即可
#: 用正确入参恢复新工作流，而不是沿用上一代的 invocation 入参。
_CONTINUE_CARRY_KEY = "@continue_args"
_CONTINUE_CARRY_KIND = "continue_args"

#: ``continue_as_new`` 写在**旧工作流**上的"下一代 id"记录键/种类。
#:
#: 旧代重放（"新代已建、旧代未封口"时崩溃）会再次执行到 ``continue_as_new``：
#: 记录值使重放复用同一个新代 id 与同一份携带参数，而不是每重放一次就分裂出
#: 一代新工作流。续跑因此是幂等的。
_CONTINUED_TO_KIND = "continued_to"


@dataclass(frozen=True)
class FlowDefinition:
    """可重放的 flow 定义：函数体 + 装饰时声明的执行参数。

    与具体调用无关——调用参数由 ``WorkflowInvocation`` 随工作流落盘，故同一
    定义可在任意进程、任意 ``Runtime`` 上被 :func:`host_flows` 重放。
    """

    name: str
    func: Callable[..., Any]
    version: int = 0
    timeout_ms: int = 0
    failure_strategy: str | None = None
    #: 函数体是否为 ``async def``。``host_flows`` 据此选择协程化重放闭包。
    is_async: bool = False
    #: flow 默认放置条件（编译后的引擎 s-表达式）。flow 内任务未显式声明
    #: ``where`` 时整值继承；``None`` 表示无默认。
    where_expr: list[Any] | None = None
    #: flow 默认放置等待上限（毫秒），与 ``where`` 同规则继承。
    placement_wait_ms: int | None = None
    #: flow 默认执行池名。flow 内任务未显式声明 ``pool`` 时继承；``None``
    #: 表示不动用池选择，路由到节点的 ``default`` 池。
    pool: str | None = None


class FlowRegistry:
    """flow 名 → :class:`FlowDefinition` 的进程内登记表。

    ``@flow`` 在导入时登记定义，使 host loop 能只凭 journal 中的 flow 名
    找到函数体。同名后注册者覆盖先注册者（热重载/测试场景）。
    """

    def __init__(self) -> None:
        self._definitions: dict[str, FlowDefinition] = {}
        self._lock = threading.RLock()

    def register(self, definition: FlowDefinition) -> None:
        with self._lock:
            self._definitions[definition.name] = definition

    def get(self, name: str) -> FlowDefinition | None:
        with self._lock:
            return self._definitions.get(name)

    def names(self) -> list[str]:
        with self._lock:
            return sorted(self._definitions)


class DefinitionProvider(Protocol):
    """flow 定义查询面：`:func:`@flow` 的登记表与宿主查询之间的唯一契约。

    默认实现是进程级 :data:`FLOW_REGISTRY`；多租户 / 插件宿主可注入自己的
    实现，使提交方、service resolver 与 ``host_flows`` 共用同一作用域。
    """

    def get(self, name: str) -> FlowDefinition | None: ...

    def names(self) -> list[str]: ...


#: 进程级 flow 登记表。host loop 与 ``@flow`` 共享同一事实源。
FLOW_REGISTRY = FlowRegistry()


class _FlowState:
    """单个 flow 实例的运行状态（重放模型）。

    - ``workflow_id``：任务的归属工作流（TaskEvent / 节点写入目标）。
    - ``timeout_ms``：工作流级 deadline。**不在 Python 侧判定**——到期
      由 orchestrator 的超时 watcher 强还原，本类只负责把它转交
      ``_submit_workflow``（惰性创建时携带）。
    - ``_seq``：提交序号计数器。每次 flow 内 ``submit``（含重放命中）递增，
      与节点确定性标识 ``{任务名}-{序号}-{workflow_id}`` 共同构成
      "第 n 次提交" 的身份；重放体执行到同一序号时据此查历史。
    - ``workflow_created``：工作流外壳是否已持久化（惰性创建——空 flow
      不产生编排数据，不创建工作流）。
    - ``version``：本次执行的 flow 定义版本（``@flow(version=...)``）。只在
      工作流外壳创建时与历史记录比对，不参与提交序列指纹。
    - ``decisions``：本次执行中 ``patched(change_id)`` 的调用参数快照，用于
      拒绝"同一 change_id 在一次执行里被赋予矛盾默认值"的漂移。
    - ``flow_name``：flow 名（``continue_as_new`` 用它派生新工作流 id）。
    """

    def __init__(
        self,
        workflow_id: str,
        *,
        flow_name: str = "",
        failure_strategy: str | None = None,
        timeout_ms: int = 0,
        version: int = 0,
        announce: bool = True,
        invocation_args: bytes = b"",
        existing: bool = False,
        where_expr: list[Any] | None = None,
        placement_wait_ms: int | None = None,
        pool: str | None = None,
    ) -> None:
        self.workflow_id = workflow_id
        self.flow_name = flow_name
        self.failure_strategy = failure_strategy
        self.timeout_ms = timeout_ms
        self.version = version
        # flow 默认放置（@flow(where=...) 编译产物）：flow 内任务未显式声明
        # 时整值继承（任务 _submit 级联读取）。
        self.where_expr = where_expr
        #: flow 默认放置等待上限（毫秒），与 `where` / `needs` 同规则继承。
        self.placement_wait_ms = placement_wait_ms
        #: flow 默认执行池名，flow 内任务未显式声明时继承。
        self.pool = pool
        self.invocation_args = invocation_args
        self.decisions: dict[str, bool] = {}
        self.existing = existing
        self._seq = 0
        self._wait_seq = 0
        self._ctx_seq = 0
        self.workflow_created = False
        #: 惰性创建工作流时是否广播 ``submitted`` / ``started``。
        #: ``False`` 仅用于 :func:`_replay_flow`——原始执行已广播过，重放体不得
        #: 重复。
        self.announce = announce

    def next_seq(self) -> int:
        """分配下一次提交的序号（从 1 开始递增）。"""
        self._seq += 1
        return self._seq

    def next_wait_seq(self) -> int:
        """分配下一次**等待点**调用序号（从 1 开始递增）。

        与 :meth:`next_seq` 分开计数，原因是二者构成两条独立的确定性序列：
        节点的跨重放身份是 ``{任务名}-{提交序号}-{workflow_id}``，等待点的
        跨重放身份是 ``@timer-{等待序号}``。若共用计数器，新增/删减一个等待点
        会平移全部节点标识，放大重放指纹冲突面。
        """
        self._wait_seq += 1
        return self._wait_seq

    def next_ctx_seq(self) -> int:
        """分配下一次确定性上下文调用的序号（从 1 开始递增）。

        与提交序号、等待序号分开计数：上下文值的身份是"第 n 次 ctx 调用"，
        新增/删减任务提交不应平移上下文值的历史键。
        """
        self._ctx_seq += 1
        return self._ctx_seq


class FlowHandle:
    """已提交（detached）flow 的句柄。

    :func:`start_flow` 返回它时工作流外壳与 invocation 已落盘，但函数体尚未
    执行；函数体由 :meth:`Runtime.host_flows` 在任一持有相同 ``data_dir`` 与
    flow 定义的进程中驱动。句柄本身可跨进程重建（只需 ``workflow_id``）。
    """

    def __init__(self, runtime: Runtime, workflow_id: str, flow_name: str) -> None:
        self._runtime = runtime
        self.workflow_id = workflow_id
        self.flow_name = flow_name

    def __repr__(self) -> str:
        return f"FlowHandle(workflow_id={self.workflow_id!r}, flow={self.flow_name!r})"

    def state(self) -> dict[str, Any] | None:
        """工作流执行状态快照（``None`` 表示工作流不存在）。"""
        return self._runtime.get_workflow_state(self.workflow_id)

    def run_state(self) -> RunState | None:
        """工作流运行状态的统一只读视图（``None`` 表示工作流不存在）。

        见 :meth:`Runtime.get_workflow_run_state`；只读状态摘要，不克隆任务结果。
        """
        return self._runtime.get_workflow_run_state(self.workflow_id)

    def journal(self) -> list[dict[str, Any]]:
        """该工作流的稳定 journal（见 :meth:`Runtime.get_workflow_journal`）。"""
        return self._runtime.get_workflow_journal(self.workflow_id)

    def result(self, *, timeout_ms: int = 0) -> Any:
        """等待工作流进入终态并返回持久化结果。

        **不执行函数体**：本方法只读工作流状态与返回值，故可在提交进程之外
        调用。需要驱动执行时用 :meth:`Runtime.host_flows`。

        Args:
            timeout_ms: 本地等待上界（0=不限）。超时只停止等待，不取消工作流。

        Raises:
            BlockingInEventLoopError: 在运行中的 event loop 线程上调用——
                本方法会阻塞等待；async 代码请用 ``asyncio.to_thread(handle.result)``
                在 worker 线程执行，或改用 flow 内部的等待点。
            NotFoundError: 工作流不存在或返回值未落盘。
            ActantTimeoutError: 本地等待超时，或工作流因 deadline 到期失败。
            WorkflowCancelledError: 工作流被取消。
            WorkflowFailedError: 工作流以其他原因失败。
        """
        # 与 gather / Future.result 同一口径：终态等待是 park 阻塞循环，
        # 在 loop 线程上会冻结整个循环，入口即报错而非等待后超时。
        _raise_if_blocking_in_loop()
        terminal = _wait_terminal(self._runtime, self.workflow_id, timeout_ms=timeout_ms)
        state_name = terminal.get("state")
        if state_name == WORKFLOW_STATE_COMPLETED:
            return self._runtime.get_workflow_result(self.workflow_id)
        if state_name == WORKFLOW_STATE_CANCELLED:
            raise WorkflowCancelledError(
                f"flow {self.workflow_id!r} was cancelled: "
                f"{terminal.get('error') or 'workflow cancelled'}"
            )
        if _deadline_failure(terminal):
            raise _workflow_timeout_error(self.workflow_id)
        task_label, task_error = _first_failed_task(self._runtime, self.workflow_id)
        raise WorkflowFailedError(
            f"flow {self.workflow_id!r} failed: {terminal.get('error') or 'workflow failed'}",
            task_name=task_label,
            task_error=task_error,
        )


def _first_failed_task(runtime: Any, workflow_id: str) -> tuple[str | None, str | None]:
    """从工作流完整状态快照提取首个 Failed 任务的 ``(task_id, error)``。

    ``get_workflow_state`` 的 ``tasks`` 以 task_id 为键且不含显示名，因此调用方
    只能把 task_id 当作 ``WorkflowFailedError.task_name`` 的标签；结构化失败
    路径仍可能提供真实任务名。查询失败或快照中无失败任务时返回
    ``(None, None)``——异常属性的缺失不应改变失败语义本身。
    """
    try:
        state = cast("dict[str, Any] | None", runtime.get_workflow_state(workflow_id))
    except Exception:
        _logger.debug(
            "flow %s: could not read workflow state for failed task extraction",
            workflow_id,
            exc_info=True,
        )
        return None, None
    if not state:
        return None, None
    for task_id, task in (state.get("tasks") or {}).items():
        if task.get("state") == WORKFLOW_STATE_FAILED:
            return task_id, task.get("error")
    return None, None


def current_workflow_id() -> str | None:
    """返回当前上下文活跃的 workflow_id（若在 ``@flow`` 函数体中）。"""
    state = _flow_state.get()
    return state.workflow_id if state is not None else None


def _current_flow_state() -> _FlowState | None:
    """返回当前 flow 上下文状态（若在 flow 中，否则 ``None``）。

    由 ``Task.submit`` / 批量入口（``map`` / ``map``）调用：非 ``None``
    表示本次提交走 orchestrator 驱动的编排路径；``None`` 保持独立 ``@task``
    直调的任务队列语义不变。
    """
    return _flow_state.get()


def _cancel_flow_tasks(workflow_id: str) -> None:
    """取消指定 workflow 下的所有本地任务（flow 失败/超时时调用）。

    圈定任务集的判定与 ``Future.cancel(propagate=True)`` 共用
    ``Runtime._cancel_workflow_tasks``：两者都是「按 workflow 取本地任务并逐个
    提交取消请求」，差别只在失败路径没有发起方句柄可跳过。
    """
    # 函数级导入是刻意的测试缝：测试对 actant._internal.context 模块属性
    # 打补丁，调用时重新解析才能命中（模块级绑定在导入时已冻结）。
    from actant._internal.context import get_current_runtime

    runtime = get_current_runtime()
    if runtime is None:
        return
    _cancel_workflow_tasks(runtime, workflow_id)


class _FlowStateScope:
    """``with`` 上下文：设置/恢复当前 context 的 flow 状态。

    ``ContextVar.reset(token)`` 必须与 ``set`` 在同一个 context 中执行。同步
    flow 的函数体在单线程内完成，天然满足；async flow 的每个 ``asyncio.Task``
    持有独立 context 副本，``with`` 块跨越 ``await`` 也不会串到其他协程。
    """

    def __init__(self, state: _FlowState) -> None:
        self._state = state
        self._token: Token[_FlowState | None] | None = None

    def __enter__(self) -> _FlowState:
        self._token = _flow_state.set(self._state)
        return self._state

    def __exit__(self, *exc: object) -> None:
        if self._token is not None:
            _flow_state.reset(self._token)
            self._token = None


def _ensure_workflow_created(runtime: Any, state: _FlowState) -> None:
    """惰性创建工作流外壳，并在**真正创建之后**广播生命周期事件。

    这是工作流外壳的**唯一**创建入口：``Task.submit`` 的编排路径与等待点路径
    （:func:`_wait_context`）都必须经此，否则会再次出现"两处各写一遍创建块"的
    漂移（守则：同一事实只有一个源）。

    时序上刻意把 ``submitted`` / ``started`` 放在 ``_submit_workflow`` **之后**：
    事件必须在工作流建槽之后广播，否则外部观察者会拿到一个此刻不存在的
    ``workflow_id``，其立即调用 ``Runtime.signal_wait_point`` 会撞 ``NotFound``。
    事件与状态同源后，"看到 submitted ⇒ 工作流已存在"成立。
    """
    if state.workflow_created:
        return
    runtime._submit_workflow(
        state.workflow_id,
        failure_strategy=state.failure_strategy,
        timeout_ms=state.timeout_ms,
        name=state.flow_name or None,
        version=state.version,
        args=state.invocation_args,
    )
    # 版本裁决必须发生在 ``workflow_created`` 置位之前：不兼容的重放（历史
    # 版本高于当前代码）不得被当成"已创建"，否则调用方会继续在无法正确重放
    # 的工作流上提交节点。
    _adopt_workflow_version(runtime, state)
    state.workflow_created = True
    if state.announce:
        _safe_emit(state.workflow_id, "submitted")
        _safe_emit(state.workflow_id, "started")


def _adopt_workflow_version(runtime: Any, state: _FlowState) -> None:
    """记录/校验 flow 定义版本（工作流外壳创建时的唯一步骤）。

    版本与 ``ctx.*`` 走同一张确定性记录表：首次执行写入当前的
    ``state.version``，重放读回记录值。裁决规则：

    - 记录版本 == 当前版本：正常（相同代码重放）。
    - 记录版本 < 当前版本：允许。代码已升级，旧工作流按 ``patched()`` 记录的
      分支决策续跑，新分支默认不启用。
    - 记录版本 > 当前版本：抛 :class:`FlowReplayError`。当前代码比创建工作流的
      代码更旧，无法保证消费得了历史里已有的分支决策；静默重放会以错误语义
      推进工作流，故显式失败。
    """
    raw = cast(
        "bytes",
        runtime._resolve_workflow_context_value(
            state.workflow_id,
            _FLOW_VERSION_KEY,
            _FLOW_VERSION_KIND,
            struct.pack(">q", state.version),
        ),
    )
    if len(raw) != 8:
        raise FlowReplayError(
            f"flow {state.workflow_id!r}: recorded workflow version payload has "
            f"{len(raw)} bytes, expected 8"
        )
    recorded = struct.unpack(">q", raw)[0]
    if recorded > state.version:
        raise FlowReplayError(
            f"flow {state.workflow_id!r} was recorded with flow version "
            f"{recorded}, but this code declares version {state.version}; "
            "a workflow recorded by newer code cannot be replayed by older code"
        )
    if recorded < state.version:
        _logger.info(
            "flow %s: replaying workflow recorded at version %d with code "
            "version %d; recorded patched() decisions are preserved",
            state.workflow_id,
            recorded,
            state.version,
        )


def _require_flow_runtime(flow_name: str) -> Any:
    """取当前活跃 Runtime；缺失时以 flow 名报错（同步/异步入口共用）。"""
    return _require_runtime(f"flow {flow_name!r}")


def _wait_context() -> tuple[Any, _FlowState]:
    """返回当前 flow 的 ``(runtime, state)``，并确保工作流外壳已持久化。

    三条前置全部显式报错而非静默降级：

    - 不在 ``@flow`` 函数体内（线程局部无 state）→ :class:`InvalidStateError`；
    - 无活跃 Runtime → :class:`InvalidStateError`；
    - 工作流外壳尚未持久化 → 复用 ``Task.submit`` 的惰性创建路径。等待点必须
      落在已存在的工作流上，否则 Rust 侧 ``_register_wait_point`` 报 ``NotFound``
      （等待点随工作流快照落盘，无工作流即无宿主）。
    """
    state = _flow_state.get()
    if state is None:
        raise InvalidStateError(
            "sleep_until / wait_signal / suspend / patched / ctx.* 只能在 "
            "@flow 函数体内调用（当前无 flow 上下文）"
        )
    runtime = get_current_runtime()
    if runtime is None:
        raise InvalidStateError(
            "no active runtime: sleep_until / wait_signal / suspend / patched / "
            "ctx.* 需要 Runtime 上下文"
        )
    _ensure_workflow_created(runtime, state)
    return runtime, state


class _DeterministicContext:
    """flow 体的确定性上下文：wall-clock / UUID / 随机数。

    这三个值在重放时必须与首次执行一致，否则同一 ``workflow_id`` 的续跑会产生
    不同的提交序列。实现是"首次生成并写入工作流历史，重放命中历史返回记录值"，
    故值**跨进程重启存活**（随 orchestration 快照落盘）。

    只能在 ``@flow`` 函数体内使用；同序号调用了不同种类的方法（如首次是
    ``now_ms``、重放时是 ``uuid``）抛 :class:`FlowReplayError`——这是提交
    序列漂移的显式信号，不静默替换。

    用法::

        @actant.flow
        def pipeline():
            started = actant.workflow.flow_ctx.now_ms()
            run_id = actant.workflow.flow_ctx.uuid()
            jitter = actant.workflow.flow_ctx.random()
            ...
    """

    def _resolve(self, kind: str, candidate: bytes) -> bytes:
        runtime, state = _wait_context()
        key = f"ctx-{state.next_ctx_seq()}"
        return cast(
            "bytes",
            runtime._resolve_workflow_context_value(state.workflow_id, key, kind, candidate),
        )

    def now_ms(self) -> int:
        """返回 flow 内稳定的当前时刻（epoch 毫秒）。

        首次调用取 ``time.time()``；重放返回首次记录值。
        """
        raw = self._resolve("now_ms", struct.pack(">q", int(time.time() * 1000)))
        return cast("int", struct.unpack(">q", raw)[0])

    def uuid(self) -> str:
        """返回 flow 内稳定的 UUID 字符串（32 位十六进制，无连字符）。

        首次调用生成 ``uuid4().hex``；重放返回首次记录值。
        """
        raw = self._resolve("uuid", uuid.uuid4().hex.encode("utf-8"))
        return raw.decode("utf-8")

    def random(self) -> float:
        """返回 flow 内稳定的伪随机数（``[0.0, 1.0)``）。

        首次调用取 ``random.random()``；重放返回首次记录值。
        """
        raw = self._resolve("random", struct.pack(">d", random.random()))
        return cast("float", struct.unpack(">d", raw)[0])


#: 确定性上下文单例（``actant.workflow.flow_ctx``）。方法只能在 ``@flow`` 函数体内调用。
ctx = _DeterministicContext()


def _raise_if_workflow_terminal(runtime: Any, workflow_id: str) -> None:
    """park 未被唤醒时判定真实原因：工作流终态 ⇒ 抛与该终态相符的异常。

    ``Runtime.wait_wait_point`` 返回 ``None`` 有两种含义：**上界超时**，或
    **等待者被释放**——工作流进入终态时 orchestrator 会释放该工作流的全部 park
    等待者（``complete_terminal`` → ``release_wait_waiters``）。二者必须区分：

    - 不区分 ⇒ abort 会被伪装成"信号返回了空 payload"，函数体在已死的工作流上
      继续跑（其后续 ``submit`` 会被权威层以 ``InvalidState`` 拒绝）；
    - 事实源是**工作流终态**，与 :func:`_deadline_failure` 同一模式——
      不在 Python 侧复算任何计时器。

    非终态直接返回（那确实只是上界超时，沿用既有约定）。

    ``Completed`` 不会出现在这条路径：``check_workflow_completion`` 有
    ``nodes_sealed`` 守卫，而封口发生在函数体返回之后，故 park 期间工作流不可能
    被判为 ``Completed``。
    """
    try:
        state = runtime.get_workflow_state(workflow_id)
    except Exception:
        # 查询失败（Runtime 已关停等）：无法再区分，交给调用方按上界超时处理。
        _logger.debug(
            "flow %s: could not read workflow state after park release",
            workflow_id,
            exc_info=True,
        )
        return
    if state is None:
        # 工作流已被移除/淘汰：不可再恢复，不静默继续。
        raise WorkflowCancelledError(
            f"flow {workflow_id!r} no longer exists while parked "
            "(removed or evicted); the flow body cannot continue"
        )
    state_name = state.get("state")
    if state_name == WORKFLOW_STATE_FAILED:
        if _deadline_failure(state):
            raise _workflow_timeout_error(workflow_id)
        raise WorkflowFailedError(
            f"flow {workflow_id!r} failed while parked (error={state.get('error')!r})"
        )
    if state_name == WORKFLOW_STATE_CANCELLED:
        raise WorkflowCancelledError(f"flow {workflow_id!r} was aborted (workflow cancelled)")


def _register_timer_wait(runtime: Any, state: _FlowState, deadline_ms: int) -> str:
    """注册 timer 等待点并返回键（同步/异步 sleep 共用）。"""
    wait_key = f"@timer-{state.next_wait_seq()}"
    runtime._register_wait_point(
        state.workflow_id, wait_key, kind="timer", deadline_ms=deadline_ms
    )
    return wait_key


def _register_signal_wait(runtime: Any, state: _FlowState, name: str) -> None:
    """注册 signal 等待点（同步/异步 wait_signal 共用）。"""
    runtime._register_wait_point(state.workflow_id, name, kind="signal", name=name)


def _check_parked_payload(
    runtime: Any, workflow_id: str, payload: bytes | None
) -> bytes | None:
    """park 返回 ``None`` 的唯一合法原因是上界超时；终态释放必须抛错。"""
    if payload is None:
        _raise_if_workflow_terminal(runtime, workflow_id)
    return payload


def _park_payload(runtime: Any, workflow_id: str, wait_key: str, *, bound_ms: int) -> bytes | None:
    """在已注册的等待点上同步 park，返回唤醒 payload（同步 park 的唯一入口）。

    ``bound_ms == 0`` 表示不设上界。返回 ``None`` 的唯一含义是"**真正的上界
    超时**"：若 park 是被**终态释放**唤醒的（``complete_terminal`` 释放了本工作流
    的 park 等待者），:func:`_raise_if_workflow_terminal` 会直接抛错而不返回。

    三个 park 调用点（``sleep_until`` / ``wait_signal`` / ``suspend``）都必须经
    本函数：若直接把 ``_wait_wait_point`` 的 ``None`` 当成"信号返回了空
    payload"，终态释放会被误判为空结果，函数体在已死的工作流上继续执行。单一
    入口让这条判定不可能漂移。
    """
    payload = runtime._wait_wait_point(workflow_id, wait_key, timeout_ms=bound_ms)
    return _check_parked_payload(runtime, workflow_id, payload)


def _park(runtime: Any, workflow_id: str, wait_key: str, *, bound_ms: int) -> bool:
    """[`_park_payload`] 的布尔视图：``False`` 仅表示**真正的上界超时**。

    调用方的"未唤醒 ⇒ 抛超时 / 返回 None"分支因此只处理真正的超时；
    终态释放已经在 :func:`_park_payload` 内抛错，不会走到这里。
    """
    return _park_payload(runtime, workflow_id, wait_key, bound_ms=bound_ms) is not None


def sleep_until(deadline_ms: int, *, timeout_ms: int = 0) -> None:
    """在 flow 函数体内挂起到指定时刻（Timers）。

    等待点以 ``@timer-{等待序号}`` 为键注册到 orchestrator 并随工作流快照落盘：
    即使等待期间节点崩溃重启，恢复后的 flow 重放会命中同一序号与同一键，
    **已到期的等待点直接返回**（不重复挂起），未到期的在原 deadline 上继续等待。
    到期由 Rust 侧超时 watcher 的轮询周期驱动（``state_poll_interval_ms``，
    默认 500ms），故唤醒延迟上界 = 该周期。

    确定性契约：``deadline_ms`` 是 wall-clock 绝对时刻，**不参与**提交序列指纹；
    跨重放稳定的是"第 n 次 sleep"这个身份，不是具体时刻。

    Args:
        deadline_ms: 绝对 epoch 毫秒到期时刻（``int(time.time() * 1000) + 延迟``）。
        timeout_ms: 安全上界；``0`` 表示取 flow 自身的 ``timeout_ms``
            （仍为 0 则不设上界）。

    Raises:
        InvalidStateError: 不在 flow 内 / 无 Runtime。
        ActantTimeoutError: 上界内未被唤醒（含 flow 自身 deadline 到期）。
            睡眠提前返回会破坏 flow 的确定性契约，故此处**不**静默返回。
    """
    runtime, state = _wait_context()
    wait_key = _register_timer_wait(runtime, state, deadline_ms)
    bound = timeout_ms or state.timeout_ms
    if not _park(runtime, state.workflow_id, wait_key, bound_ms=bound):
        raise ActantTimeoutError(
            f"flow {state.workflow_id}: sleep_until({deadline_ms}) 在 {bound}ms 内未被唤醒"
        )


def wait_signal(name: str, *, timeout_ms: int = 0) -> bytes | None:
    """在 flow 函数体内等待名为 ``name`` 的外部信号（Signals）。

    ``name`` 即等待点键：外部用
    ``Runtime.signal_wait_point(workflow_id, name, payload)`` 递交。等待点为
    **闭锁（latch）语义**——同一名字在工作流内只注册一次，重复 await 直接返回
    已收到的 payload，这是重放体天然幂等的前提（"已收到 → 直接返回"）。

    **信号可先于等待点抵达**：递交方无需等 flow 跑到本行——等待点注册时若
    已有同名缓冲信号，会**立即生成为已唤醒态**，本函数随即返回。递交方不必
    按返回值重试。

    缓冲**跨重启存活**（随 `orch:sigbuf:` 落盘，重放路径也会缓冲先到的信号）；
    唯一会丢的窗口是"缓冲写入后、尚未落盘就崩溃"。

    Args:
        name: 信号名（同时作为等待点键，工作流内唯一）。不能以 ``@`` 开头：
            ``@timer-{n}`` / ``@suspend-{n}`` 是引擎合成等待点的保留命名空间。
        timeout_ms: ``>0`` 时为**有界**等待；``0`` 表示不设调用方上界，
            仅受 flow 自身 ``timeout_ms`` 约束。

    Returns:
        收到信号时返回递交方携带的 ``payload``（``bytes``；未携带时为空串）。
        信号是**闭锁**：同一 ``name`` 重复 await 返回**首次**递交的 payload，
        重放与跨重启恢复返回同一份字节。仅在有界等待（``timeout_ms > 0``）
        超时时返回 ``None``。

    Raises:
        InvalidStateError: 不在 flow 内 / 无 Runtime；``name`` 以 ``@`` 开头
            （``@timer-{n}`` / ``@suspend-{n}`` 是引擎合成等待点的保留命名
            空间，业务信号撞名会互相命中）。
        ActantTimeoutError: 未显式指定上界，而 flow 自身 deadline 已到期。
            未请求的提前返回会破坏确定性契约，故报错而非静默返回。
    """
    if name.startswith("@"):
        # 名字本身的非法性先于上下文检查：保留前缀与是否在 flow 内无关，
        # 也让该分支无需 flow 状态即可单测。
        raise InvalidStateError(
            f"wait_signal: 信号名 {name!r} 不能以 '@' 开头——该前缀是引擎合成"
            "等待点（timer/suspend）的保留命名空间"
        )
    runtime, state = _wait_context()
    _register_signal_wait(runtime, state, name)
    if timeout_ms > 0:
        return _park_payload(runtime, state.workflow_id, name, bound_ms=timeout_ms)
    bound = state.timeout_ms
    payload = _park_payload(runtime, state.workflow_id, name, bound_ms=bound)
    if payload is None and bound > 0:
        raise ActantTimeoutError(
            f"flow {state.workflow_id}: wait_signal({name!r}) 在 flow deadline "
            f"{bound}ms 内未收到信号"
        )
    return payload


def suspend(*, timeout_ms: int = 0) -> None:
    """在 flow 函数体内挂起，等待外部显式恢复。

    注册一个**挂起条件**等待点（``kind="suspend"``）后 park 当前线程，由
    ``Runtime.resume_suspended(workflow_id)`` 唤醒。等待点随工作流快照落盘，
    故挂起可以跨越节点重启：重放体再次执行到本函数时，若该序号对应的等待点
    已被恢复（已 ``Signaled``）则**立即返回**，不重复挂起。

    与 :func:`wait_signal` 的区别是**语义来源**：``wait_signal`` 等一个具名业务
    事件，``suspend`` 等操作员的恢复指令。因此 ``resume_suspended`` **只唤醒挂起
    点**，不会冒名顶替一个业务信号；反之 ``signal_wait_point`` 也必须用正确的
    信号名才能唤醒对应的 ``wait_signal``。

    键取 ``@suspend-{等待序号}``（与 ``@timer-{n}`` 同构），故同一 flow 内多次挂起
    各自独立，且每次挂起是独立的历史条目。

    中止不需要专用 API：``Runtime.cancel_workflow(workflow_id)`` 会让工作流进入
    ``Cancelled`` 终态，orchestrator 随即释放本工作流的 park 等待者，本函数因此
    抛出 :class:`WorkflowCancelledError`（工作流因其他原因失败时抛
    :class:`WorkflowFailedError`；deadline 到期抛 :class:`ActantTimeoutError`）。

    Args:
        timeout_ms: 安全上界；``0`` 表示取 flow 自身的 ``timeout_ms``
            （仍为 0 则无限等待，直到被恢复或被终态释放）。

    Raises:
        InvalidStateError: 不在 flow 内 / 无 Runtime。
        ActantTimeoutError: 上界内未被恢复（含 flow 自身 deadline 到期）。
        WorkflowCancelledError: 挂起期间工作流被取消（含工作流已被移除）。
        WorkflowFailedError: 挂起期间工作流因其他原因失败。

    Note:
        挂起是**协作式**的：函数体在等待点 park，Python 无法抢占正在执行的字节码。
        没有挂起点包住的纯 CPU 段不会被中止或超时打断（同 :func:`sleep_until`）。
    """
    runtime, state = _wait_context()
    wait_key = f"{_SUSPEND_WAIT_PREFIX}{state.next_wait_seq()}"
    runtime._register_wait_point(state.workflow_id, wait_key, kind=_SUSPEND_KIND)
    bound = timeout_ms or state.timeout_ms
    if not _park(runtime, state.workflow_id, wait_key, bound_ms=bound):
        raise ActantTimeoutError(f"flow {state.workflow_id}: suspend() 在 {bound}ms 内未被恢复")


def patched(change_id: str, *, enabled: bool = True) -> bool:
    """声明一个确定性的代码演化分支，并返回该工作流**实际采用**的决策。

    用于在不打断在途工作流的前提下修改 flow 体：把新逻辑包进
    ``if patched("change-id"):``，已存在的在途工作流仍走旧分支，新工作流走新
    分支。这是决策表机制（分支选择写入工作流历史），不是兼容层。

    决策是**首次执行时写入工作流历史**的确定性值（按 ``change_id`` 寻址，
    随 orchestration 快照跨重启存活）：

    - 第一次执行到本调用：记录 ``enabled`` 并返回它；
    - 之后的重放（含代码升级后）：返回**记录值**，忽略 ``enabled``；
    - 同一次执行内用同一 ``change_id`` 传入不同 ``enabled``：抛
      :class:`FlowReplayError`（分支决策自相矛盾）。

    ``change_id`` 一经使用不得复用给另一个分支——历史里已记录的决策会被
    后者继承，等于让新分支错误地沿用旧决策。

    Args:
        change_id: 分支标识，在工作流内唯一且语义稳定（如 ``"new-router-v2"``）。
        enabled: 首次执行时采用的默认决策（``True`` 表示新分支）。

    Returns:
        本工作流记录的决策（``True`` = 新分支）。

    Raises:
        InvalidStateError: 不在 flow 内 / 无 Runtime。
        FlowReplayError: 同一次执行内 ``change_id`` 的默认值前后矛盾。
        ValueError: ``change_id`` 为空。
    """
    if not change_id:
        raise ValueError("patched: change_id must not be empty")
    runtime, state = _wait_context()
    seen = state.decisions.get(change_id)
    if seen is not None and seen != enabled:
        raise FlowReplayError(
            f"flow {state.workflow_id!r}: patched({change_id!r}) was called with "
            f"enabled={enabled} after enabled={seen}; a change id must carry a "
            "single decision within one workflow run"
        )
    state.decisions[change_id] = enabled
    raw = cast(
        "bytes",
        runtime._resolve_workflow_context_value(
            state.workflow_id,
            f"{_PATCH_KEY_PREFIX}{change_id}",
            _PATCH_KIND,
            b"\x01" if enabled else b"\x00",
        ),
    )
    if raw not in (b"\x00", b"\x01"):
        raise FlowReplayError(
            f"flow {state.workflow_id!r}: recorded decision for patched("
            f"{change_id!r}) is not a single boolean byte (got {raw!r})"
        )
    return raw == b"\x01"


class _ContinueAsNew(BaseException):
    """内部控制流：``continue_as_new`` 要求以新工作流续跑。

    刻意继承 ``BaseException``：续跑不是业务失败，函数体里的
    ``except Exception`` 不应吞掉它而继续提交（那会把两代工作流的提交序列
    混在一起）。包装器在 ``except BaseException`` 之前单独捕获它。
    """

    def __init__(
        self,
        workflow_id: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> None:
        super().__init__(workflow_id)
        self.workflow_id = workflow_id
        self.args = args
        self.kwargs = kwargs


def continue_as_new(*args: Any, **kwargs: Any) -> NoReturn:
    """以新一代工作流续跑当前 flow，并重置编排状态。

    长生命周期工作流（持续追加节点的循环 / 每分钟触发一次的守护流程）会让
    DAG、执行表与事件历史无界增长，重放成本随之线性上升。``continue_as_new``
    在当前代**封口后**用新工作流 id 重新执行同一函数体，把历史与 DAG 重置为
    只有新一代的状态。

    语义与 Prefect/Temporal 的 continue-as-new 一致：函数体从**开头**重新执行，
    业务进度必须通过 ``*args``/``**kwargs`` 显式传给下一代。新工作流的外壳与
    携带参数先落盘，之后才开始执行——进程若在两者之间崩溃，
    :func:`host_flows` 会用落盘的入参恢复新一代，不会退回到原始入参。

    调用点之后本代不再提交任何节点（函数体立即中止）。

    Args:
        *args: 传给下一代工作流的全部位置参数。
        **kwargs: 传给下一代工作流的全部关键字参数。

    Raises:
        InvalidStateError: 不在 flow 内 / 无 Runtime / flow 名不可用。

    Note:
        新旧两代是**独立工作流**：``list_workflows()`` 会同时看到两者，调用方
        若按 ``workflow_id`` 观测请以最后一代为准。本代一旦封口即按正常流程
        到达终态，不会标记为特殊状态。
    """
    runtime, state = _wait_context()
    if not state.flow_name:
        raise InvalidStateError(
            f"flow {state.workflow_id!r}: continue_as_new 需要 flow 名，当前执行缺少该上下文"
        )
    new_id = f"{state.flow_name}-{uuid.uuid4().hex[:16]}"
    # 先在旧工作流上记录"下一代 id"：重放旧代时返回记录值，故续跑只发生
    # 一次（候选 id 只在首次执行时生效）。
    recorded_to = runtime._resolve_workflow_context_value(
        state.workflow_id,
        _CONTINUED_TO_KEY,
        _CONTINUED_TO_KIND,
        new_id.encode(),
    )
    decoded = _decode_successor_id(recorded_to)
    if decoded is None:
        raise FlowReplayError(
            f"flow {state.workflow_id!r}: corrupt @continued_to record; "
            f"expected UTF-8 bytes, got {type(recorded_to).__name__}"
        )
    new_id = decoded
    # 后继指针淘汰存活副本：orchestrator 的 context 表随 retention 淘汰整体
    # 删除，链式结果读取（get_workflow_result 沿链行走）会因此断裂。与
    # flow-result 同层落一份——链上任意一代被淘汰后指针仍可查。
    runtime._record_flow_successor(state.workflow_id, recorded_to)
    # 同一元组只序列化一次：submit 与 carry-over 复用同一字节串。
    carry = cloudpickle.dumps((args, kwargs))
    runtime._submit_workflow(
        new_id,
        failure_strategy=state.failure_strategy,
        timeout_ms=state.timeout_ms,
        name=state.flow_name,
        version=state.version,
        args=carry,
    )
    # 携带参数同样幂等：重放旧代时 resolve 返回首次写入的入参，即使调用点
    # 传入不同值也不会改写新代的事实。进程内续跑也使用解析后的记录值，
    # 与"崩溃后按落盘入参恢复"保持同一条事实源。
    resolved_carry = runtime._resolve_workflow_context_value(
        new_id,
        _CONTINUE_CARRY_KEY,
        _CONTINUE_CARRY_KIND,
        carry,
    )
    carried_args, carried_kwargs = cloudpickle.loads(bytes(resolved_carry))
    raise _ContinueAsNew(new_id, carried_args, carried_kwargs)


def start_flow(
    name: str,
    *args: Any,
    runtime: Any = None,
    version: int | None = None,
    timeout_ms: int | None = None,
    failure_strategy: str | None = None,
    provider: DefinitionProvider | None = None,
    **kwargs: Any,
) -> FlowHandle:
    """登记一次 flow 调用并返回句柄，**不在调用方执行函数体**。

    与直接调用 ``@flow`` 函数的区别：直接调用是"提交 + 本进程立即驱动"的
    嵌入式语法糖；本函数只把工作流外壳与 invocation（flow 名、版本、入参）
    落盘，函数体留给 :func:`host_flows` 在任意进程执行。因此提交方可以在
    返回后立即退出，工作流生命周期与客户端进程解耦。

    当前进程**未导入** flow 定义时，可显式传入 ``version``（及可选的
    ``timeout_ms`` / ``failure_strategy``）完成提交：提交方只需持有定义
    标识，函数体与其余执行参数由宿主进程的代码解析。定义已登记时，显式
    参数必须与登记值一致——不一致视为定义漂移，显式报错而不静默采用任一
    一方。

    Args:
        name: flow 名（``@flow(name=...)`` 的值）。
        *args: 传给 flow 函数体的位置参数，随 invocation 持久化。
        runtime: 目标 Runtime；``None`` 时取当前上下文。
        version: flow 定义版本。当前进程无登记定义时**必填**；有登记定义时
            可省略，若提供则须与登记版本一致。
        timeout_ms: 工作流级 deadline 毫秒。无登记定义时作为提交侧声明；
            有登记定义时若提供则须与登记值一致。
        failure_strategy: ``"fail_fast"`` / ``"continue"``。语义同
            ``timeout_ms``。
        **kwargs: 传给 flow 函数体的关键字参数。

    Returns:
        :class:`FlowHandle`；跨进程可仅凭 ``workflow_id`` 重建读取。

    Raises:
        InvalidStateError: 无可用 Runtime。
        NotFoundError: 当前进程未登记该 flow 名，且未提供 ``version``。
        ValueError: 显式参数与已登记定义不一致，或 ``failure_strategy`` 非法。
    """
    runtime = runtime if runtime is not None else get_current_runtime()
    if runtime is None:
        runtime = _require_runtime(f"start_flow({name!r})")
    provider = (
        provider
        if provider is not None
        else getattr(runtime, "_definition_provider", None) or FLOW_REGISTRY
    )
    definition = provider.get(name)
    if definition is None:
        if version is None:
            raise NotFoundError(
                f"start_flow({name!r}): no flow definition registered in this "
                f"process and no explicit version given; known flows: "
                f"{provider.names()}"
            )
        if failure_strategy is not None and failure_strategy not in _VALID_FAILURE_STRATEGIES:
            raise ValueError(
                f"start_flow({name!r}): failure_strategy must be one of "
                f"{_VALID_FAILURE_STRATEGIES}, got {failure_strategy!r}"
            )
        flow_version = version
        flow_timeout = 0 if timeout_ms is None else timeout_ms
        flow_strategy = failure_strategy
        flow_where_expr = None
        flow_placement_wait_ms = None
        flow_pool = None
    else:
        _check_definition_match(name, definition, version, timeout_ms, failure_strategy)
        flow_version = definition.version
        flow_timeout = definition.timeout_ms
        flow_strategy = definition.failure_strategy
        flow_where_expr = definition.where_expr
        flow_placement_wait_ms = definition.placement_wait_ms
        flow_pool = getattr(definition, "pool", None)
    workflow_id = f"{name}-{uuid.uuid4().hex[:16]}"
    state = _FlowState(
        workflow_id,
        flow_name=name,
        failure_strategy=flow_strategy,
        timeout_ms=flow_timeout,
        version=flow_version,
        invocation_args=cloudpickle.dumps((args, kwargs)),
        where_expr=flow_where_expr,
        placement_wait_ms=flow_placement_wait_ms,
        pool=flow_pool,
    )
    # detached 路径必须**先落盘再返回**：调用方可能在 host 启动前退出。
    _ensure_workflow_created(runtime, state)
    return FlowHandle(runtime, workflow_id, name)


def _check_definition_match(
    name: str,
    definition: FlowDefinition,
    version: int | None,
    timeout_ms: int | None,
    failure_strategy: str | None,
) -> None:
    """校验提交侧显式参数与进程内登记定义是否一致。

    显式参数只为"客户端未加载定义"的提交服务；定义已加载时它们是冗余声明，
    与登记值不符意味着提交方与宿主代码对同一 flow 的认知已漂移，故显式失败。
    """
    if version is not None and version != definition.version:
        raise ValueError(
            f"start_flow({name!r}): explicit version {version} does not match "
            f"registered definition version {definition.version}"
        )
    if timeout_ms is not None and timeout_ms != definition.timeout_ms:
        raise ValueError(
            f"start_flow({name!r}): explicit timeout_ms {timeout_ms} does not "
            f"match registered definition timeout_ms {definition.timeout_ms}"
        )
    if failure_strategy is not None and failure_strategy != definition.failure_strategy:
        raise ValueError(
            f"start_flow({name!r}): explicit failure_strategy "
            f"{failure_strategy!r} does not match registered definition "
            f"failure_strategy {definition.failure_strategy!r}"
        )


def _flow_continuation_ids(runtime: Any, active: list[str]) -> set[str]:
    """返回由某个前驱 ``continue_as_new`` 引入的 workflow_id 集合。

    旧代未封口而新代已落盘时，旧代的重放会在**同一线程内**续跑新代。闭包内的
    代只能由根代的重放链导入，不能作为独立起点重放（否则同一代被驱动两遍）。
    按图结构计算而非依赖 ``list_workflows()`` 的哈希表顺序。
    """
    successor_of: dict[str, str] = {}
    for candidate in active:
        try:
            successor = runtime._get_workflow_context_value(candidate, _CONTINUED_TO_KEY)
        except NotFoundError:
            # list_workflows 与逐个读取之间的淘汰竞态：不是异常信号，降为 debug
            # 且不带栈，避免大批量淘汰时日志放大。
            _logger.debug(
                "host_flows: workflow %s disappeared before continued_to lookup",
                candidate,
            )
            continue
        except Exception:
            # 单条工作流的上下文读取失败不得中断整轮扫描：否则 host 每轮都会
            # 在同一位置失败，后续工作流永久得不到驱动。
            _logger.warning(
                "host_flows: workflow %s continued_to lookup failed; treating as root",
                candidate,
                exc_info=True,
            )
            continue
        if successor is not None:
            if not isinstance(successor, (bytes, bytearray)):
                # 损坏/异构写入方可能给出任意类型；`bytes(int)` 会伪造 NUL id，
                # 必须先拒绝，而不是静默强转。
                _logger.warning(
                    "host_flows: workflow %s continued_to value has type %s; "
                    "treating as root",
                    candidate,
                    type(successor).__name__,
                )
                continue
            try:
                successor_of[candidate] = bytes(successor).decode()
            except ValueError:
                # 与上一条读取失败同策略：损坏的 continuation 值只跳过自身。
                # 若在此抛出，整轮 host 会在同一位置反复失败，其他工作流饥饿。
                _logger.warning(
                    "host_flows: workflow %s continued_to value is not valid UTF-8; "
                    "treating as root",
                    candidate,
                    exc_info=True,
                )
                continue
    covered: set[str] = set()
    for candidate in active:
        successor = successor_of.get(candidate)
        while successor is not None and successor not in covered:
            covered.add(successor)
            successor = successor_of.get(successor)
    return covered


#: 同一进程内每个 ``data_dir`` 只允许一个 host loop，避免两个线程重复驱动
#: 同一工作流。不同 ``data_dir`` 的 host 互不阻塞——进程级单锁会让互不相关的
#: Runtime 串行。跨进程的排他性由 ``data_dir`` 的独占打开保证；跨节点 ownership
#: 由 FailoverManager 的租约承担（受节点 role 拓扑约束）。
_HOST_LOCKS: weakref.WeakValueDictionary[str, threading.Lock] = (
    weakref.WeakValueDictionary()
)
_HOST_LOCKS_GUARD = threading.Lock()

#: host loop 锁的获取等待上界（秒）。正常竞争毫秒级内分出胜负；超时说明
#: 同 ``data_dir`` 的上一个 host loop 仍未退出——典型场景是调用方在
#: 工作流等待点 park 时持有锁，且未按契约收尾驱动。
_HOST_LOCK_ACQUIRE_TIMEOUT_S = 5.0


def _host_lock(runtime: Any) -> threading.Lock:
    """返回 ``runtime`` 所属 ``data_dir`` 的 host loop 锁。

    ``Runtime`` 构造时已把 ``data_dir`` 解析为绝对路径（未指定时是唯一临时
    目录），故同一目录的多个 Runtime 共享同一把锁。锁按目录弱引用缓存：host
    运行期间持有强引用，结束后条目可被回收，不随进程内出现过的 data_dir
    数量无界增长。
    """
    data_dir = str(getattr(runtime, "_data_dir", "") or "")
    key = os.path.realpath(data_dir) if data_dir else f"runtime-{id(runtime)}"
    with _HOST_LOCKS_GUARD:
        lock = _HOST_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _HOST_LOCKS[key] = lock
        return lock


def host_flows(
    *,
    runtime: Any = None,
    once: bool = True,
    timeout_ms: int = 0,
    driver: FlowDriver | None = None,
    stop_check: Callable[[], bool] | None = None,
    provider: DefinitionProvider | None = None,
) -> list[str]:
    """驱动本 ``data_dir`` 中尚未完成、且带 invocation 的 flow。

    这是分离式执行的核心：提交进程只需 :func:`start_flow`；任意持有相同
    ``data_dir`` 与 flow 定义的进程调用本函数即可重放并完成任务。

    定义与入参都来自 journal：``Submitted.invocation`` 给出 flow 名与
    ``cloudpickle`` 入参，``provider``（默认本 Runtime 的
    ``definition_provider``，即进程级 :data:`FLOW_REGISTRY`）给出函数体与
    执行参数。缺失定义或 invocation 时记录 warning 并跳过（不静默——否则
    "重启后什么都没发生"是最难排查的失败形态）。

    Args:
        runtime: 目标 Runtime；``None`` 时取当前上下文。
        once: ``True`` 扫描一轮后返回；``False`` 持续轮询新工作流（host 服务
            形态），直到 ``stop_check`` 返回 ``True`` 才退出。

            **注意**：不传 ``driver`` 时（内建驱动），``once=True`` 会等待本轮
            已发起的重放结束再返回；处于等待点的 flow 会一直占用到条件满足或
            工作流终态。显式传入 ``driver`` 时只负责派发并按契约返回——host
            锁只覆盖扫描阶段，调用方必须保证同一 ``data_dir`` 同时只有一个
            host，并自行 :meth:`FlowDriver.join` / :meth:`FlowDriver.close`；
            需要可中断的常驻 host 时使用 ``once=False`` + ``stop_check``。
        stop_check: 每轮扫描后查询的停止判据（如 ``stop_event.is_set``）；
            ``None`` 表示持续运行。仅在 ``once=False`` 时有意义。
        timeout_ms: 重放体的工作流级 deadline（仅在需要新建外壳时生效）。
        driver: 重放执行策略；``None`` 时使用
            :class:`~actant.driver.EventLoopDriver`（单个 event loop 承载协程，
            同步 flow 体交给 loop 的有界默认执行器）。显式传入驱动时按传入实现
            执行。
            自动驱动由本函数收尾；显式驱动由调用方负责 ``join()`` / ``close()``。

    Returns:
        ``once=True`` 时为本轮实际发起重放的 ``workflow_id`` 列表；``once=False``
        时为**最近一轮**驱动的列表（每轮清空，避免常驻 host 的返回集合随历史
        工作流无界增长）。

    Raises:
        InvalidStateError: 无可用 Runtime，或同进程已有 host loop 在运行。
    """
    runtime = runtime if runtime is not None else get_current_runtime()
    if runtime is None:
        runtime = _require_runtime("host_flows")
    if str(getattr(runtime, "role", "both")) == "worker":
        _logger.warning(
            "host_flows: runtime role is 'worker'; flow hosting is disabled on worker-only nodes"
        )
        return []
    provider = (
        provider
        if provider is not None
        else getattr(runtime, "_definition_provider", None) or FLOW_REGISTRY
    )
    host_lock = _host_lock(runtime)
    if not host_lock.acquire(timeout=_HOST_LOCK_ACQUIRE_TIMEOUT_S):
        raise InvalidStateError(
            "host_flows: another host loop for this data_dir is still running "
            f"(lock not released within {_HOST_LOCK_ACQUIRE_TIMEOUT_S}s); a previous "
            "host abandoned by Runtime.stop() may still be parked in a workflow wait"
        )
    # 不传驱动时使用唯一内建驱动。自动创建的驱动由本函数负责收尾，
    # 保证 ``once=True`` 仍在所有重放完成后才返回。
    if driver is None:
        auto_driver = True
        active_driver: FlowDriver = EventLoopDriver()
    else:
        auto_driver = False
        active_driver = driver
    driven: list[str] = []
    # 常驻 host 跨轮缓存：invocation/carry 解码结果与 continuation 覆盖集。
    # parked workflow 的 journal 不变，重复读取纯属浪费（1000 个约 47ms/轮）。
    scan_cache = _HostScanCache()
    try:
        try:
            while True:
                if once:
                    # 单轮模式严格传播：调用方（CLI 外层 / 测试）自行决定重试策略。
                    # 显式 driver 时只负责派发并按契约返回；host 锁只覆盖扫描
                    # 阶段，调用方必须保证同一 data_dir 同时只有一个 host
                    # （长驻 host 用 once=False）。内建 driver 的收尾见下方 finally。
                    _host_once(
                        runtime,
                        driven,
                        timeout_ms=timeout_ms,
                        driver=active_driver,
                        cache=scan_cache,
                        provider=provider,
                    )
                    return driven
                try:
                    progressed = _host_once(
                        runtime,
                        driven,
                        timeout_ms=timeout_ms,
                        driver=active_driver,
                        cache=scan_cache,
                        provider=provider,
                    )
                except Exception:
                    # 驱动级失能（如 EventLoopDriver 的 loop 线程死亡，
                    # ``run_coroutine_threadsafe`` 抛裸 RuntimeError）同样落到这里：
                    # 它是整轮级别的失败而非单工作流失败，轮级日志比逐条 warning
                    # 更可诊断；常驻 loop 继续重试，停止由 stop_check 判定。
                    # 常驻 host 服务的韧性契约：单轮扫描失败不得退出 host loop——
                    # 重放失败的工作流已由 ``_settle_flow_failure`` 结算为终态，
                    # 退出会让其后所有工作流（含新提交）永久无人驱动。
                    # 记录后按无进展处理，休眠续轮。
                    _logger.exception("host_flows round failed; continuing with next round")
                    progressed = False
                if stop_check is not None and stop_check():
                    return driven
                # 常驻 host 不需要跨轮历史：返回集合每轮清空，否则会随驱动过的
                # 工作流数量无界增长；本轮是否驱动由 `progressed` 单独判定。
                driven.clear()
                if not progressed:
                    # 没有可驱动的工作流：休眠后继续等待新提交，避免忙等。
                    time.sleep(_HOST_IDLE_POLL_INTERVAL_S)
        finally:
            if auto_driver:
                try:
                    active_driver.close()
                except InvalidStateError as exc:
                    # Runtime 先于 host 停止时，在飞重放会在引擎调用处失败
                    # （如封口需要 core）。这是关停次序而非工作流失败，不能让
                    # 它冒泡成 host 线程的未捕获异常，也不应掩盖 try 块的真实错误。
                    _logger.debug("host_flows: driver closed after runtime stopped: %s", exc)
    finally:
        host_lock.release()


@dataclass(frozen=True)
class _HostReplayEntry:
    """一个工作流已读取的重放入参（跨轮复用原始字节）。

    只缓存序列化字节而不缓存解码后的对象：解码结果可能被 flow 体原地修改，
    跨轮复用会让重放拿到与 journal 不一致的入参（例如改过的 list 再触发
    指纹漂移）。每轮重新解码既保持语义，又省掉 LMDB 读取。
    """

    name: str
    raw_args: bytes


@dataclass
class _HostScanCache:
    """常驻 host 的跨轮扫描缓存。

    ``active`` 未变化时 continuation 覆盖集可直接复用：``continue_as_new``
    写入 ``@continued_to`` 的同时会提交新 workflow，active 集合必然变化，
    因此缓存不会漏掉新代。``replay`` 按 active 集合裁剪，避免无界增长；单条
    入参超过 ``_HOST_REPLAY_CACHE_MAX_BYTES`` 时不缓存——常驻 host 若为每个
    parked workflow 长期持有原始入参字节，堆会随活跃数线性膨胀。
    """

    replay: dict[str, _HostReplayEntry] = field(default_factory=dict)
    active: frozenset[str] | None = None
    covered: set[str] = field(default_factory=set)


#: 单条工作流入参的跨轮缓存上限（字节）。超过则每轮重新解码，以内存换稳定。
_HOST_REPLAY_CACHE_MAX_BYTES = 1024 * 1024


def _host_once(
    runtime: Any,
    driven: list[str],
    *,
    timeout_ms: int,
    driver: FlowDriver,
    cache: _HostScanCache | None = None,
    provider: DefinitionProvider | None = None,
) -> bool:
    """扫描一轮并驱动；返回本轮是否驱动了至少一个工作流。"""
    provider = provider if provider is not None else FLOW_REGISTRY
    active = runtime.list_workflows()
    if cache is not None:
        active_set = frozenset(active)
        if cache.active == active_set:
            covered = cache.covered
        else:
            covered = _flow_continuation_ids(runtime, active)
            cache.active = active_set
            cache.covered = covered
        for workflow_id in list(cache.replay):
            if workflow_id not in active_set:
                del cache.replay[workflow_id]
    else:
        covered = _flow_continuation_ids(runtime, active)
    progressed = False
    for workflow_id in active:
        if workflow_id in covered:
            _logger.info(
                "host_flows: workflow %s is replayed by its predecessor's "
                "continue_as_new; skipping",
                workflow_id,
            )
            continue
        # ── 准备阶段：读取 invocation / 定义 / 入参。单条工作流的读取失败
        # 只跳过自身——否则 host 每轮都会在同一位置中断，后续工作流永久饥饿。
        entry = cache.replay.get(workflow_id) if cache is not None else None
        if entry is not None:
            # 缓存命中：每轮从原始字节重新解码，得到与 journal 一致的新对象。
            try:
                replay_args, replay_kwargs = cloudpickle.loads(entry.raw_args)
            except Exception:
                _logger.warning(
                    "host_flows: workflow %s cached args are not decodable; "
                    "dropping cache entry and skipping",
                    workflow_id,
                    exc_info=True,
                )
                if cache is not None:
                    cache.replay.pop(workflow_id, None)
                continue
        else:
            try:
                invocation = runtime.get_workflow_invocation(workflow_id)
                if invocation is None:
                    _logger.warning(
                        "host_flows: workflow %s has no invocation recorded; "
                        "cannot recover its flow name and args; skipping",
                        workflow_id,
                    )
                    continue
                name = str(invocation["name"])
                raw_args = invocation["args"]
                try:
                    replay_args, replay_kwargs = cloudpickle.loads(raw_args)
                except Exception:
                    _logger.warning(
                        "host_flows: workflow %s invocation args are not decodable; skipping",
                        workflow_id,
                        exc_info=True,
                    )
                    continue
                # continue-as-new 的新一代：携带参数随工作流入历史，与 invocation
                # 指向同一事实；carry 存在时以它为准（旧记录可能没有 invocation）。
                carry = runtime._get_workflow_context_value(
                    workflow_id, _CONTINUE_CARRY_KEY
                )
                if carry is not None:
                    raw_args = carry
                    try:
                        replay_args, replay_kwargs = cloudpickle.loads(carry)
                    except Exception:
                        _logger.warning(
                            "host_flows: workflow %s continue_as_new carry is not decodable; "
                            "skipping",
                            workflow_id,
                            exc_info=True,
                        )
                        continue
                entry = _HostReplayEntry(name, bytes(raw_args))
                if (
                    cache is not None
                    and len(raw_args) <= _HOST_REPLAY_CACHE_MAX_BYTES
                ):
                    cache.replay[workflow_id] = entry
            except Exception:
                _logger.warning(
                    "host_flows: workflow %s failed to prepare replay; skipping this round",
                    workflow_id,
                    exc_info=True,
                )
                continue
        name = entry.name
        definition = provider.get(name)
        if definition is None:
            _logger.warning(
                "host_flows: no flow definition registered for %r (workflow %s); skipping",
                name,
                workflow_id,
            )
            continue
        _logger.info("host_flows: replaying workflow %s (flow %r)", workflow_id, name)
        # 重放统一由协程入口承载：async 函数体直接 await，同步函数体交给
        # flow 体执行器，驱动本身只需调度协程。
        replay: Callable[[], Any] = partial(
            _replay_flow,
            definition.func,
            workflow_id,
            tuple(replay_args),
            dict(replay_kwargs),
            is_async=definition.is_async,
            runtime=runtime,
            timeout_ms=timeout_ms or definition.timeout_ms,
            failure_strategy=definition.failure_strategy,
            version=definition.version,
            flow_name=name,
            announce=False,
            where_expr=definition.where_expr,
            placement_wait_ms=definition.placement_wait_ms,
            pool=getattr(definition, "pool", None),
        )
        # 驱动阶段的异常按驱动契约向调用方传播；只有工作流级超时被视为
        # 「跳过该工作流」。
        try:
            scheduled = driver.spawn(workflow_id, replay)
        except ActantTimeoutError:
            # 单个工作流的 deadline 到期：它已被 orchestrator 置为终态，
            # 不是本轮失败。继续驱动其余工作流。
            _logger.warning(
                "host_flows: workflow %s exceeded its deadline during replay; skipping",
                workflow_id,
            )
            continue
        except InvalidStateError as exc:
            # 驱动已关闭或容量受限：
            # 只影响本条工作流，不能让整轮中止——否则排在其后的工作流每轮
            # 都被跳过，形成永久饥饿。下一轮重新扫描时再尝试。
            _logger.warning(
                "host_flows: workflow %s was not scheduled this round: %s",
                workflow_id,
                exc,
            )
            continue
        if not scheduled:
            # 该工作流已在执行中（异步驱动的重复扫描），不重复计入本轮。
            continue
        # `active` 本身已去重，同一轮内不会重复；不再做 `in driven` 线性查找。
        driven.append(workflow_id)
        progressed = True
    return progressed


class FlowFunction(Protocol[R_co]):
    """``@flow`` 装饰后的对象：函数体入口 + 分离式 ``.start``。"""

    def __call__(self, *args: Any, **kwargs: Any) -> R_co: ...

    def start(self, *args: Any, **kwargs: Any) -> FlowHandle: ...


class _FlowDecorator(Protocol):
    """参数化 ``@flow(...)`` 的返回装饰器：保留被装饰函数的返回类型。"""

    def __call__(self, func: Callable[P, R_co]) -> FlowFunction[R_co]: ...


@overload
def flow(
    func: Callable[P, R],
    /,
    *,
    name: str | None = None,
    timeout_ms: int = 0,
    failure_strategy: str | None = None,
    version: int = 0,
    where: PlacementDecl = None,
    placement_wait_ms: int | None = None,
    pool: Pool | str | None = None,
    registry: FlowRegistry | None = None,
) -> FlowFunction[R]: ...


@overload
def flow(
    *,
    name: str | None = None,
    timeout_ms: int = 0,
    failure_strategy: str | None = None,
    version: int = 0,
    where: PlacementDecl = None,
    placement_wait_ms: int | None = None,
    pool: Pool | str | None = None,
    registry: FlowRegistry | None = None,
) -> _FlowDecorator: ...


def flow(
    func: Callable[P, R] | None = None,
    *,
    name: str | None = None,
    timeout_ms: int = 0,
    failure_strategy: str | None = None,
    version: int = 0,
    where: PlacementDecl = None,
    placement_wait_ms: int | None = None,
    pool: Pool | str | None = None,
    registry: FlowRegistry | None = None,
) -> Any:
    """装饰器：将函数标记为工作流，提供生命周期事件、超时与上下文校验。

    函数体可以是普通 ``def``，也可以是 ``async def``：

    - ``def``：等待点用模块级 :func:`sleep_until` / :func:`wait_signal`，任务结果
      用 ``handle.result()``；
    - ``async def``：首个参数为 :class:`~actant.workflow.AsyncFlowContext`，等待点
      用 ``await ctx.sleep`` / ``await ctx.wait_signal`` / ``await ctx.submit``。

    异步只由函数声明决定，不需要第二个装饰器。

    被装饰的函数行为：

    1. 调用前校验存在活跃 ``Runtime``（否则抛 ``InvalidStateError``）。
    2. 生成 ``workflow_id`` 并设置 flow 上下文，使函数体内的 ``task.submit()``
       走 orchestrator 驱动的持久化编排路径（节点先持久化再派发）。
    3. 广播 ``WorkflowLifecycle`` 事件：``submitted``/``started`` 在函数体执行前
       实时广播；``completed``/``failed`` 由 Orchestrator 实际持久化状态驱动
       （最后一个任务完成触发工作流终态后广播）。
    4. Flow 级超时（``timeout_ms``）：作为**工作流级 deadline** 传给
       Orchestrator，到期由超时 watcher 强还原并抛
       ``ActantTimeoutError``。
    5. 返回的包装器带 ``.start(*args, **kwargs)``：等价于
       ``start_flow(名, ...)`` 的分离式提交——只落工作流外壳与 invocation，
       不在本进程执行函数体，由 :func:`host_flows` 在任意进程驱动。

    Args:
        func: 被装饰的编排函数（无参装饰器时由 ``flow`` 自动填充）。
        name: 工作流名称（默认 ``func.__qualname__``），用于日志与事件。
        timeout_ms: 工作流级 deadline 毫秒（0=不限制）。到期由 orchestrator
            强还原：标记工作流 ``Failed``（``workflow timeout exceeded``）并
            取消全部运行中任务；阻塞在任务等待上的函数体随之被唤醒并抛
            ``ActantTimeoutError``。

            .. warning::
                **超时不再"立即返回"**：函数体在 deadline 之后才被唤醒，
                返回时刻在 ``deadline + state_poll_interval_ms``（默认 500ms）
                量级。没有挂起点/任务等待包住的**纯 CPU 段不会被中断**
                （Python 无法中断线程），应在内部自查
                ``Runtime.get_workflow_state`` 或拆分为多个 ``Task.submit``。
                函数体若**已正常返回**而 deadline 已到期，调用方**同样抛**
                ``ActantTimeoutError``——返回值不得被当作成功（否则失败看起来
                像成功）；判定式与异常路径共用同一事实源（工作流终态）。

        failure_strategy: 工作流的失败策略。``None``
            （默认）不显式传递该参数，由 Rust 侧应用默认策略
            ``FailureStrategy::FailFast``（任一任务失败立即标记工作流失败）。
            ``"fail_fast"`` 显式 fail-fast；``"continue"`` 任务失败后工作流
            继续执行直到所有任务到达终态。装饰时校验，非法值抛 ``ValueError``。
        version: flow 定义版本（非负整数，默认 0）。首次执行时随工作流持久化，
            重放时与代码声明的版本比对：历史版本更高（回滚代码）抛
            :class:`FlowReplayError`；历史版本更低（升级代码）允许续跑，
            分支决策由 :func:`patched` 的历史记录决定。修改 flow 体时**递增**
            本值并在新分支处使用 :func:`patched`，即可保证在途工作流不被破坏。
        pool: flow 默认执行池（``Pool`` 或池名）。flow 内任务未显式声明
            ``pool`` 时整值继承；省略时路由到节点的 ``default`` 池。

    Raises:
        InvalidStateError: 无活跃 Runtime。
        ActantTimeoutError: 工作流 deadline 到期且函数体因此被中断。
        FlowReplayError: 重放的工作流记录版本高于当前代码版本。
        ValueError: ``failure_strategy`` 非法（仅接受 ``"fail_fast"`` /
            ``"continue"`` / ``None``），或 ``version`` 为负。
    """

    def _make(f: Callable[P, R]) -> Any:
        _validate_flow_options(version=version, failure_strategy=failure_strategy)
        if placement_wait_ms is not None and placement_wait_ms < 0:
            raise ValueError(
                f"placement_wait_ms must be non-negative, got {placement_wait_ms!r}"
            )
        # flow 默认放置在装饰期编译（非法即报错），随定义登记供重放恢复。
        where_expr = compile_placement(where)
        flow_pool = resolve_pool_name(pool)
        flow_name = name or f.__qualname__
        is_async = is_async_fn(f)
        # 导入时登记定义：host loop 只凭 journal 中的 flow 名即可找回函数体。
        # 调用参数不在登记里——它们随 invocation 持久化，与进程无关。
        (registry if registry is not None else FLOW_REGISTRY).register(
            FlowDefinition(
                name=flow_name,
                func=f,
                version=version,
                timeout_ms=timeout_ms,
                failure_strategy=failure_strategy,
                is_async=is_async,
                where_expr=where_expr,
                placement_wait_ms=placement_wait_ms,
                pool=flow_pool,
            )
        )

        def _replay(*args: Any, **kwargs: Any) -> Any:
            runtime = _require_flow_runtime(flow_name)
            return _replay_flow(
                f,
                f"{flow_name}-{uuid.uuid4().hex[:16]}",
                args,
                dict(kwargs),
                is_async=is_async,
                runtime=runtime,
                timeout_ms=timeout_ms,
                failure_strategy=failure_strategy,
                version=version,
                flow_name=flow_name,
                announce=True,
                where_expr=where_expr,
                placement_wait_ms=placement_wait_ms,
                pool=flow_pool,
            )

        wrapper: Any
        if is_async:

            @wraps(f)
            async def _async_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
                return await _replay(*args, **kwargs)

            wrapper = _async_wrapper
        else:

            @wraps(f)
            def _sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
                # 直接调用 = 嵌入式执行：创建（惰性）工作流 + 在本进程立即驱动。
                # 分离式执行请用 `start_flow` / `host_flows`。
                return run_coro_as_sync(_replay(*args, **kwargs))

            wrapper = _sync_wrapper

        # 标记：host loop 与工具可从包装器反查 flow 名/版本。
        setattr(wrapper, "__actant_flow_name__", flow_name)  # noqa: B010
        setattr(wrapper, "__actant_flow_version__", version)  # noqa: B010

        # 分离式提交入口：与直接调用共享同一函数对象，调用方不必用字符串
        # flow 名引用定义（重命名后字符串调用不会报错）。入参同样随 invocation
        # 持久化，函数体由 :func:`host_flows` 在任意进程执行。
        def _start(*args: Any, **kwargs: Any) -> FlowHandle:
            return start_flow(flow_name, *args, **kwargs)

        setattr(wrapper, "start", _start)  # noqa: B010
        return wrapper

    if func is None:
        return _make
    return _make(func)


#: 工作流级 deadline 到期时 orchestrator 写入的错误串（`execution.rs`
#: 的 `mark_workflow_failed("workflow timeout exceeded")`）。Python 侧据此
#: 判定"这次失败是 deadline 强还原"，而非普通任务失败。
_WORKFLOW_TIMEOUT_ERROR = "workflow timeout exceeded"


def _deadline_failure(state: dict[str, Any] | None) -> bool:
    """工作流终态是否为「deadline 到期」这一事实（唯一判定式）。

    依据 orchestrator 写入的错误串判定，不在 Python 侧复算计时器——
    ``mark_workflow_failed("workflow timeout exceeded")`` 是唯一写入点。
    """
    return bool(
        state
        and state.get("state") == WORKFLOW_STATE_FAILED
        and (state.get("error") or "") == _WORKFLOW_TIMEOUT_ERROR
    )


def _workflow_timeout_error(workflow_id: str) -> ActantTimeoutError:
    """构造「flow 超过工作流 deadline」的异常（错误消息单点生成）。"""
    return ActantTimeoutError(
        f"flow {workflow_id!r} exceeded its workflow deadline (error={_WORKFLOW_TIMEOUT_ERROR!r})"
    )


def _workflow_deadline_expired(runtime: Any, state: _FlowState) -> bool:
    """函数体异常退出后，判断这次失败是否源于工作流级 deadline 强还原。

    查询失败（Runtime 已关停等）时返回 ``False`` 放行原始异常——此时原始
    异常信息量更大。
    """
    if not state.workflow_created:
        return False
    try:
        wf_state = runtime.get_workflow_state(state.workflow_id)
    except Exception:
        _logger.debug(
            "flow %s: could not read workflow state after body failure",
            state.workflow_id,
            exc_info=True,
        )
        return False
    return _deadline_failure(wf_state)


def _settle_flow_failure(runtime: Any, state: _FlowState, exc: BaseException) -> None:
    """flow 函数体失败/超时的收尾：工作流终态化 + 级联取消 + 失败事件。

    - 业务异常经 ``_fail_workflow`` 置为 **Failed** 并保留真实错误；只有
      协程取消（``asyncio.CancelledError``）才走 ``cancel_workflow`` 置为
      Cancelled。把两者混为一谈会让 ``FlowHandle.result()`` 把业务失败报成
      「工作流被取消」并丢失错误串。
    - 本地句柄级联取消（best-effort，与既有语义一致）；
    - 广播 ``failed`` / ``cancelled`` 事件。错误源是函数体异常本身（任务失败
      经 ``Future.result()`` 重抛的同源异常）。
    """
    workflow_id = state.workflow_id
    is_cancelled = isinstance(exc, asyncio.CancelledError)
    try:
        if state.workflow_created or state.existing:
            if is_cancelled:
                runtime.cancel_workflow(workflow_id)
            else:
                runtime._fail_workflow(workflow_id, f"{type(exc).__name__}: {exc}")
    except Exception as settle_exc:
        # 工作流可能已终态（fail-fast 已触发）：终态化是兜底动作，失败不应掩盖
        # 原始异常，且日志应记录真正的**终态化失败**原因（settle_exc）。
        _logger.debug(
            "flow %s: %s skipped (%s)",
            workflow_id,
            "cancel_workflow" if is_cancelled else "fail_workflow",
            type(settle_exc).__name__,
        )
    _cancel_flow_tasks(workflow_id)
    _safe_emit(
        workflow_id,
        "cancelled" if is_cancelled else "failed",
        error=f"{type(exc).__name__}: {exc}",
    )


def _wait_terminal(
    runtime: Any,
    workflow_id: str,
    *,
    timeout_ms: int = 0,
) -> dict[str, Any]:
    """等待工作流到达终态（推送唤醒），返回终态快照；**不广播**任何生命周期事件。

    与 :func:`_wait_terminal_and_emit` 的分工：本函数是纯读取路径，供
    :meth:`FlowHandle.result` 在提交进程之外使用——终态事件已由驱动方或原始
    执行广播，消费者不能重复广播。

    ``timeout_ms`` 是本地等待上界：到期抛 :class:`ActantTimeoutError`，但**不**
    取消工作流（取消属于驱动方职责）。
    """
    deadline = 0.0 if timeout_ms <= 0 else time.monotonic() + timeout_ms / 1000.0
    while True:
        kind, summary = _read_terminal(runtime, workflow_id)
        if kind == "missing":
            # 工作流被淘汰/删除与"从未存在"是同一事实：不能当成完成，否则
            # 同一时刻 ``FlowHandle.result()`` 抛 NotFoundError 而这里返回成功。
            raise NotFoundError(f"flow {workflow_id!r} not found")
        if kind != "pending":
            if summary is None:  # 非 pending / missing 必带快照
                raise InternalError(
                    f"flow {workflow_id!r}: terminal state {kind!r} without snapshot"
                )
            return summary
        if deadline:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ActantTimeoutError(
                    f"flow {workflow_id!r} did not reach a terminal state "
                    f"within {timeout_ms}ms"
                )
        # 推送等待：终态释放会唤醒该工作流的全部等待点 waiter（毫秒级），
        # park 上限只兜底唤醒丢失。不 sleeping 轮询——每个嵌入 flow 调用
        # 不再消耗常驻的 50→500ms 轮询循环。
        park_ms = int(_FLOW_TERMINAL_PARK_CAP_S * 1000)
        if deadline:
            park_ms = min(park_ms, max(1, int((deadline - time.monotonic()) * 1000)))
        runtime._wait_wait_point(workflow_id, _FLOW_TERMINAL_WAIT_KEY, timeout_ms=park_ms)


def _read_terminal(runtime: Any, workflow_id: str) -> tuple[str, dict[str, Any] | None]:
    """读一次工作流摘要并归类终态。

    全程读摘要：终态裁决只需要 ``state`` / ``error``，完整快照每次都会把全部
    任务结果字节搬进 Python dict。返回的也是摘要（不含 ``tasks``）。
    """
    summary = cast(
        "dict[str, Any] | None", runtime.get_workflow_state_summary(workflow_id)
    )
    return _terminal_kind(summary), summary


def _terminal_kind(state: dict[str, Any] | None) -> str:
    """把工作流快照归类为终态种类（所有等待路径共用的唯一判定）。

    返回 ``"missing"`` / ``"completed"`` / ``"failed"`` / ``"cancelled"`` /
    ``"pending"``。所有等待路径共用本函数，但 ``missing`` 的裁决按路径不同：

    - **驱动路径**（``_wait_terminal_and_emit``，函数体已在本进程返回）把它当
      ``completed``：零节点 flow 从不产生工作流记录，已完成的工作流也可能被
      retention 淘汰（淘汰只针对 completed），两者都不是失败。
    - **纯读取路径**（``_wait_terminal``）转 ``NotFoundError``：没有本地结果，
      无法区分"从未存在"与"已被淘汰"，不能凭空返回成功。
    """
    if state is None:
        return "missing"
    state_name = state.get("state")
    if state_name == WORKFLOW_STATE_COMPLETED:
        return "completed"
    if state_name == WORKFLOW_STATE_FAILED:
        return "failed"
    if state_name == WORKFLOW_STATE_CANCELLED:
        return "cancelled"
    return "pending"


def _emit_terminal(
    workflow_id: str,
    state: dict[str, Any] | None,
    kind: str,
) -> bool:
    """广播终态事件；返回 ``True`` 表示已到终态。

    终态事件只在本函数发出，保证完成/失败时序只在一处维护。
    """
    if kind == "completed":
        _safe_emit(workflow_id, "completed")
        return True
    if kind == "failed":
        _safe_emit(workflow_id, "failed", error=(state or {}).get("error") or "")
        return True
    if kind == "cancelled":
        # 取消终态发布 cancelled（WorkflowEvent 支持）：与 _settle_flow_failure
        # 的本地取消路径一致，订阅者可据事件种类区分失败与取消。
        _safe_emit(
            workflow_id,
            "cancelled",
            error=(state or {}).get("error") or "workflow cancelled",
        )
        return True
    return False


def _begin_flow_generation(
    workflow_id: str,
    *,
    flow_name: str,
    failure_strategy: str | None,
    timeout_ms: int,
    version: int,
    run_args: tuple[Any, ...],
    run_kwargs: dict[str, Any],
    announce: bool,
    where_expr: list[Any] | None = None,
    placement_wait_ms: int | None = None,
    pool: str | None = None,
) -> _FlowState:
    """构造一代重放的 ``_FlowState``（sync/async 重放主循环共用）。

    ``announce`` 控制惰性创建时是否广播 ``submitted``/``started``：``False``
    （重放 / host loop）表示原始执行已广播过，重放体不得重复广播；它走的是
    同一条惰性创建路径，故靠该标志关闭广播。``existing=not announce``：host
    loop 的起点是已落盘的工作流；函数体在首次 submit 前抛错时仍需能取消/封口
    它，避免下一轮 host 无限重试同一个毒工作流。
    """
    return _FlowState(
        workflow_id,
        flow_name=flow_name,
        failure_strategy=failure_strategy,
        timeout_ms=timeout_ms,
        version=version,
        invocation_args=cloudpickle.dumps((run_args, run_kwargs)),
        announce=announce,
        existing=not announce,
        where_expr=where_expr,
        placement_wait_ms=placement_wait_ms,
        pool=pool,
    )


def _settle_flow_body_failure(
    runtime: Any,
    state: _FlowState,
    workflow_id: str,
    exc: BaseException,
) -> BaseException:
    """flow 函数体异常的统一结算（sync/async 重放主循环共用）。

    与 ``@flow`` 入口同构：deadline 强还原导致的失败对调用方呈现为超时；
    其余异常原样结算。返回调用方应 ``raise ... from exc`` 的异常对象。
    """
    if _workflow_deadline_expired(runtime, state):
        timeout_exc = _workflow_timeout_error(workflow_id)
        _settle_flow_failure(runtime, state, timeout_exc)
        return timeout_exc
    _settle_flow_failure(runtime, state, exc)
    return exc


def _seal_flow_generation(runtime: Any, workflow_id: str, state: _FlowState) -> None:
    """封口一代工作流节点集（sync/async 重放主循环共用，seal 顺序单一事实源）。

    重放命中既存节点时工作流外壳已在历史中，无需创建；但封口必须执行——
    重放体的提交序列在函数体返回后才允许终态判定。
    """
    if state.workflow_created or state.existing:
        runtime._seal_workflow(workflow_id)


def _check_generation_deadline(
    terminal: dict[str, Any] | None,
    workflow_id: str,
    *,
    cause: BaseException | None = None,
) -> None:
    """终态为 deadline 到期时抛超时异常（sync/async 重放主循环共用）。

    ``cause`` 非 ``None`` 时保留异常链（continue-as_new 分支从 ``_ContinueAsNew``
    信号中抛出）；为 ``None`` 时保持隐式上下文，与直接 ``raise`` 一致。
    """
    if not _deadline_failure(terminal):
        return
    if cause is not None:
        raise _workflow_timeout_error(workflow_id) from cause
    raise _workflow_timeout_error(workflow_id)


def _should_persist_flow_result_async(result: Any) -> bool:
    """是否把 flow 返回值落盘放到后台线程。

    直接可测长的大值（bytes / bytearray / memoryview / str）按长度判断；
    其他对象用 ``sys.getsizeof`` 做廉价估算（浅层，可能低估嵌套容器），
    避免为了猜大小先做一次完整序列化。
    """
    if isinstance(result, (bytes, bytearray, memoryview, str)):
        return len(result) >= _FLOW_RESULT_ASYNC_THRESHOLD
    try:
        return sys.getsizeof(result) >= _FLOW_RESULT_ASYNC_THRESHOLD
    except TypeError:
        return False


def _start_flow_result_save(
    runtime: Any,
    workflow_id: str,
    result: Any,
) -> _ExecutorFuture[None] | None:
    """大返回值启动后台落盘；小返回值返回 ``None`` 走同步路径。"""
    if not _should_persist_flow_result_async(result):
        return None
    return _FLOW_RESULT_SAVE_EXECUTOR.submit(
        runtime._persist_flow_result, workflow_id, result
    )


class AsyncFlowContext:
    """``async def`` flow 体的确定性上下文（由 ``@flow`` 注入）。

    所有方法都只能在 ``async def`` flow 函数体内调用。等待语义与同步 API
    一一对应：

    - :meth:`sleep` ↔ ``actant.workflow.sleep_until`` / 持久化 timer 等待点；
    - :meth:`wait_signal` ↔ ``actant.workflow.wait_signal``；
    - :meth:`submit` ↔ ``Task.submit``（节点先持久化再派发）。
    """

    async def sleep(self, seconds: float, *, timeout_ms: int = 0) -> None:
        """挂起指定秒数（``seconds`` 为非负数）。

        复用持久化 timer 等待点，键由**等待序号**决定（``@timer-{n}``）。重放
        时若该等待点已到期，立即返回；否则等到原 deadline，不会重新计时。

        Args:
            seconds: 挂起秒数（非负）。
            timeout_ms: 安全上界；``0`` 表示取 flow 自身的 ``timeout_ms``
                （仍为 0 则不设上界）。与同步 ``sleep_until`` 的语义一致。

        Raises:
            ValueError: ``seconds`` 为负。
            ActantTimeoutError: 上界内未被唤醒（含工作流级 deadline 到期），
                或等待点被释放（工作流已终态，真实原因经
                ``_raise_if_workflow_terminal`` 抛出）。
        """
        if seconds < 0:
            raise ValueError(f"ctx.sleep: seconds must be >= 0, got {seconds}")
        runtime, state = _wait_context()
        deadline_ms = int(time.time() * 1000) + int(seconds * 1000)
        wait_key = _register_timer_wait(runtime, state, deadline_ms)
        bound = timeout_ms or state.timeout_ms
        if await _park_payload_async(runtime, state.workflow_id, wait_key, bound_ms=bound) is None:
            raise ActantTimeoutError(
                f"flow {state.workflow_id!r}: ctx.sleep({seconds}) 在 {bound}ms 内未被唤醒"
            )

    async def wait_signal(
        self,
        name: str,
        *,
        timeout_ms: int = 0,
    ) -> bytes | None:
        """等待具名信号，返回递交时携带的字节（``None`` 表示超时）。

        信号早于等待点注册时由 Rust 侧缓冲，注册瞬间即生成为已唤醒态；
        重放体重复执行到同一 ``wait_signal`` 时直接返回历史 payload。

        Args:
            name: 信号语义名，同时作为等待点键。
            timeout_ms: 本地等待上界（0=沿用工作流级 deadline）。

        Raises:
            ActantTimeoutError: 工作流级 deadline 到期。
        """
        runtime, state = _wait_context()
        _register_signal_wait(runtime, state, name)
        if timeout_ms > 0:
            return await _park_payload_async(runtime, state.workflow_id, name, bound_ms=timeout_ms)
        bound = state.timeout_ms
        payload = await _park_payload_async(runtime, state.workflow_id, name, bound_ms=bound)
        if payload is None and bound > 0:
            raise ActantTimeoutError(
                f"flow {state.workflow_id!r}: wait_signal({name!r}) "
                f"exceeded the workflow deadline ({bound}ms)"
            )
        return payload

    async def submit(
        self,
        task: Any,
        /,
        *args: Any,
        where: PlacementDecl = None,
        needs: Mapping[str, int] | None = None,
        placement_wait_ms: int | None = None,
        pool: Pool | str | None = None,
        **kwargs: Any,
    ) -> Any:
        """提交任务并等待其完成，返回任务结果。

        语义等价于同步 flow 里的 ``task.submit(...).result()``：节点先持久化
        再派发，重放命中时直接返回记录结果。参数中的 :class:`Future`
        通过 ``await`` 等待（而不是阻塞线程）；等待完成后仍把上游 ``task_id``
        作为 DAG 依赖传给 orchestrator，失败传播与重放命中语义不变。

        Args:
            task: ``@task`` 装饰后的任务对象。
            *args: 任务位置参数（可含 ``Future``）。
            where: 本次调用的放置条件，**整值替换**任务默认。不传（``None``）
                时依次回落到任务默认与 ``@flow(where=...)``；显式 ``where={}``
                表示"无条件"。与同步 :meth:`Task.submit` 的同名参数语义一致，
                级联在 ``_flow_submit`` 内统一解析。
            needs: 本次调用的资源申请，整值替换任务默认。
            placement_wait_ms: 本次调用的放置等待上限（毫秒），整值替换任务
                默认；``None`` 继承任务与 ``@flow`` 默认，``0`` 表示不设上限。
            pool: 本次调用的执行池，整值替换任务默认；``None`` 依次回落到任务与
                ``@flow(pool=...)`` 默认。
            **kwargs: 任务关键字参数（可含 ``Future``）。

        Returns:
            任务返回值。大结果（``Ref``）已透明拉取反序列化。
        """
        runtime = _require_runtime("ctx.submit")
        state = _current_flow_state()
        if state is None:
            raise InvalidStateError("ctx.submit 只能在 async def flow 函数体内调用")
        resolved_args, resolved_kwargs, deps = await _resolve_args_async(args, kwargs)
        # 节点提交包含 cloudpickle 序列化与 actor 往返，都是阻塞调用：放在
        # 事件循环线程上会拖住同一 loop 上的其他 flow。executor 线程内由
        # _submit_flow_task 恢复 Runtime 上下文。
        handle = await asyncio.to_thread(
            _submit_flow_task,
            runtime,
            state,
            task,
            resolved_args,
            resolved_kwargs,
            deps,
            where,
            needs,
            placement_wait_ms,
            pool,
        )
        return await handle


def _submit_flow_task(
    runtime: Any,
    state: _FlowState,
    task: Any,
    resolved_args: tuple[Any, ...],
    resolved_kwargs: dict[str, Any],
    deps: list[str],
    where: PlacementDecl,
    needs: Mapping[str, int] | None,
    placement_wait_ms: int | None,
    pool: Pool | str | None = None,
) -> Future:
    """在 executor 线程提交一个 flow 节点（序列化 + actor 往返）。

    阻塞工作不得占用共享事件循环；线程内用 ``use_runtime`` 恢复 Runtime
    上下文，使提交路径上的 effect / ValueStore 解析与 loop 线程一致。
    """
    with use_runtime(runtime):
        return cast(
            Future,
            task._flow_submit(
                runtime,
                state,
                resolved_args,
                resolved_kwargs,
                deps,
                where,
                needs,
                placement_wait_ms,
                pool,
            ),
        )


async def _park_payload_async(
    runtime: Any,
    workflow_id: str,
    wait_key: str,
    *,
    bound_ms: int,
) -> bytes | None:
    """异步版 :func:`_park_payload`：await 等待点而非阻塞线程。"""
    payload = await runtime._wait_wait_point_async(workflow_id, wait_key, timeout_ms=bound_ms)
    # 与同步路径同源：``None`` 既可能是超时，也可能是工作流终态释放了等待者。
    return _check_parked_payload(runtime, workflow_id, payload)


async def _resolve_value_async(
    value: Any,
    seen: set[str],
    deps: list[str],
) -> Any:
    """递归 ``await`` 参数树中的 ``Future``，并收集 DAG 依赖 id。

    大结果（``Ref``）不在本阶段拉取：这里只等待终态并保留引用，真正的 blob
    拉取与反序列化发生在随后的 ``_submit_flow_task``（executor 线程）中，
    避免在事件循环线程上做跨节点 IO。
    """
    async def _resolve(item: Any) -> Any:
        if not isinstance(item, Future):
            return item
        if item.task_id not in seen:
            seen.add(item.task_id)
            deps.append(item.task_id)
        await item._wait_settled_async()
        return item._value_or_ref()

    return await walk_args_async(value, _resolve)


async def _resolve_args_async(
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> tuple[tuple[Any, ...], dict[str, Any], list[str]]:
    """异步解析提交参数，返回 ``(args, kwargs, deps)``。"""
    seen: set[str] = set()
    deps: list[str] = []
    resolved_args = tuple(
        [await _resolve_value_async(v, seen, deps) for v in args]
    )
    resolved_kwargs = {
        k: await _resolve_value_async(v, seen, deps) for k, v in kwargs.items()
    }
    return resolved_args, resolved_kwargs, deps


async def _run_async_body(
    func: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    state: _FlowState,
) -> Any:
    """在 flow 上下文中执行协程函数体。

    ``_FlowStateScope`` 的 ``ContextVar`` 随当前 asyncio Task 隔离，``with`` 块
    跨越 ``await`` 也不会被同一 loop 上的其他 flow 污染。
    """
    ctx = AsyncFlowContext()
    with _FlowStateScope(state):
        return await func(ctx, *args, **kwargs)


async def _run_sync_body(
    runtime: Any,
    func: Callable[..., R],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    state: _FlowState,
) -> R:
    """在 flow 体执行器中运行同步函数体，避免阻塞共享 event loop。

    ``copy_context`` 让调用方上下文（含用户设置的 ContextVar）随任务进入执行器
    线程；``use_runtime`` 保证函数体内的 ``Task.submit`` / effect 能解析到同一个
    Runtime。执行器由承载本次重放的 loop 提供（驱动或同步桥接各持有自己的
    默认执行器），loop 关闭时随之回收。
    """
    ctx = copy_context()

    def _call() -> R:
        # 同步函数体运行在 flow 体执行器线程；超时的唯一决策者是
        # orchestrator 的超时 watcher（工作流级 deadline），它取消运行中
        # 任务后，本次阻塞在任务等待上的调用自然被唤醒。
        with use_runtime(runtime), _FlowStateScope(state):
            return func(*args, **kwargs)

    return await asyncio.get_running_loop().run_in_executor(None, ctx.run, _call)


async def _save_flow_result(runtime: Any, workflow_id: str, result: Any) -> None:
    """落盘 flow 返回值；失败只记 warning，不反向影响已成功的编排。"""
    save_future = _start_flow_result_save(runtime, workflow_id, result)
    if save_future is None:
        runtime._persist_flow_result(workflow_id, result)
        return
    try:
        await asyncio.wrap_future(save_future)
    except Exception:
        _logger.warning(
            "flow %s: background result persistence failed",
            workflow_id,
            exc_info=True,
        )


def _should_persist_flow_result(runtime: Any, workflow_id: str) -> bool:
    """函数体成功返回后，工作流是否仍可能以 Completed 收尾。

    已因 fail-fast / continue 策略落为 Failed/Cancelled 的工作流没有返回值，
    不得写结果记录。查询失败时放行（写记录是查询能力，不参与终态判定）。
    """
    try:
        summary = runtime.get_workflow_state_summary(workflow_id)
    except Exception:
        return True
    if summary is None:
        return True
    return summary.get("state") not in (WORKFLOW_STATE_FAILED, WORKFLOW_STATE_CANCELLED)


def _forget_flow_result(runtime: Any, workflow_id: str) -> None:
    """删除早期写入、但工作流最终未成功时的返回值记录。"""
    try:
        runtime.forget("workflow_result", workflow_id)
    except Exception:
        _logger.warning(
            "flow %s: failed to remove stale result after non-completed terminal",
            workflow_id,
            exc_info=True,
        )


async def _wait_terminal_and_emit(
    runtime: Any,
    workflow_id: str,
) -> dict[str, Any] | None:
    """等待工作流到达终态，广播生命周期事件，并返回该终态快照。

    终态分类复用 :func:`_terminal_kind`。等待经等待点推送通道（终态释放会
    唤醒该工作流的全部 waiter），``await`` 期间让出 loop 使其他 parked flow
    继续推进。摘要读取不搬任务结果字节。``missing``
    在此按 ``completed`` 处理（函数体已成功返回，且工作流淘汰只针对
    completed），见 :func:`_terminal_kind`。

    返回值落盘由调用方在封口前完成（:func:`_save_flow_result`），因此
    本函数只负责等待与广播，不再持有落盘回调。
    """
    while True:
        kind, summary = _read_terminal(runtime, workflow_id)
        if kind == "missing":
            # 驱动路径：函数体已在本进程成功返回，本地结果即终态事实。
            # 零节点 flow 从不产生工作流记录；已完成的工作流也可能被
            # retention 淘汰——两者都不是失败。纯读取路径 `_wait_terminal`
            # （FlowHandle.result）没有本地结果，那里 missing 才转
            # NotFoundError。显式 delete_workflow 不经终态即移除记录，是
            # 本判定的唯一例外窗口（用户主动销毁，按 completed 处理）。
            _logger.debug(
                "flow %s: no workflow record after body completed; treating as completed",
                workflow_id,
            )
            kind = "completed"
        if kind != "pending":
            _emit_terminal(workflow_id, summary, kind)
            return summary
        # 推送等待（见 _wait_terminal）：终态释放唤醒全部 waiter，event loop
        # 在 await 期间让出，其他 parked flow 继续推进。
        await runtime._wait_wait_point_async(
            workflow_id,
            _FLOW_TERMINAL_WAIT_KEY,
            timeout_ms=int(_FLOW_TERMINAL_PARK_CAP_S * 1000),
        )


async def _replay_flow(
    func: Callable[..., Any],
    workflow_id: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    is_async: bool,
    runtime: Any,
    timeout_ms: int = 0,
    failure_strategy: str | None = None,
    version: int = 0,
    flow_name: str = "",
    announce: bool = False,
    where_expr: list[Any] | None = None,
    placement_wait_ms: int | None = None,
    pool: str | None = None,
) -> Any:
    """续跑入口：以既有 ``workflow_id`` 重放 flow 函数体（sync / async 共用）。

    第 n 次 ``submit`` 查工作流历史：节点已完成 → 返回记录结果（不重跑）；
    进行中 → 返回绑定句柄；不存在 → 新提交。指纹不一致抛 ``FlowReplayError``。
    逐代执行函数体，遇 ``continue_as_new`` 时封口旧代并推进到新代。

    ``is_async`` 选择函数体执行方式：``True`` 直接 ``await``；``False`` 在
    flow 体执行器中运行，避免阻塞承载其他重放的 event loop。

    ``announce`` 控制惰性创建时是否广播 ``submitted``/``started``：
    ``False``（重放 / host loop）表示原始执行已广播过；``True`` 仅由 ``@flow``
    直接调用（首次执行）使用。``runtime`` 与全部参数由调用方绑定，保证驱动在
    其他线程执行时 flow 体内的 ``Task.submit`` / 事件广播解析到同一个 Runtime。
    """
    # 驱动 loop 线程在生命周期内固定服务一个 Runtime；直接调用时当前线程已绑定
    # 同一 Runtime。写线程局部使事件广播与 effect 在 loop 线程上可解析。
    _set_current_runtime(runtime)
    run_args = args
    run_kwargs = dict(kwargs)
    while True:
        state = _begin_flow_generation(
            workflow_id,
            flow_name=flow_name,
            failure_strategy=failure_strategy,
            timeout_ms=timeout_ms,
            version=version,
            run_args=run_args,
            run_kwargs=run_kwargs,
            announce=announce,
            where_expr=where_expr,
            placement_wait_ms=placement_wait_ms,
            pool=pool,
        )
        try:
            if is_async:
                result = await _run_async_body(func, run_args, run_kwargs, state)
            else:
                result = await _run_sync_body(runtime, func, run_args, run_kwargs, state)
        except _ContinueAsNew as signal:
            _seal_flow_generation(runtime, workflow_id, state)
            terminal = await _wait_terminal_and_emit(runtime, workflow_id)
            _check_generation_deadline(terminal, workflow_id, cause=signal)
            workflow_id = signal.workflow_id
            run_args = signal.args
            run_kwargs = signal.kwargs
            continue
        except BaseException as exc:
            settled = _settle_flow_body_failure(runtime, state, workflow_id, exc)
            if settled is exc:
                raise
            raise settled from exc
        # 返回值先于封口落盘：Completed 一旦可见，返回值必然已可读。若工作流
        # 最终因并发失败落为 Failed/Cancelled，下面会把这条记录删掉。
        if _should_persist_flow_result(runtime, workflow_id):
            await _save_flow_result(runtime, workflow_id, result)
        _seal_flow_generation(runtime, workflow_id, state)
        terminal = await _wait_terminal_and_emit(runtime, workflow_id)
        if terminal is not None and _terminal_kind(terminal) != "completed":
            _forget_flow_result(runtime, workflow_id)
        _check_generation_deadline(terminal, workflow_id)
        return result


def _replay_node_outcome(runtime: Any, handle: Any, outcome: dict[str, Any]) -> None:
    """按重放命中的历史状态重建句柄终态（供 ``Task._flow_submit`` 调用）。

    ``outcome`` 为 ``add_workflow_node`` 返回的 ``created=False`` 结果：
    ``Completed`` → 经 ``Runtime._on_task_result`` 复用结果解析链（含大结果
    Ref 降级），``Failed``/``Cancelled`` → 对应失败/取消终态；
    ``Pending``/``Running`` → 句柄保持等待（事件到达时解析）。
    """
    state_name = outcome.get("state")
    task_id = handle.task_id
    if state_name == TASK_STATE_COMPLETED:
        runtime._on_task_result(
            SimpleNamespace(
                task_id=task_id,
                state=TASK_STATE_COMPLETED,
                result=outcome.get("result"),
                error=None,
            )
        )
    elif state_name == TASK_STATE_FAILED:
        runtime._on_task_result(
            SimpleNamespace(
                task_id=task_id,
                state=TASK_STATE_FAILED,
                result=None,
                error=outcome.get("error") or "task failed (recorded in workflow history)",
            )
        )
    elif state_name == TASK_STATE_CANCELLED:
        runtime._on_task_result(
            SimpleNamespace(
                task_id=task_id,
                state=TASK_STATE_CANCELLED,
                result=None,
                error=None,
            )
        )
    # Pending / Running：保持等待，orchestrator 派发结果经事件回灌解析。


def _safe_emit(
    workflow_id: str,
    kind: str,
    *,
    error: str = "",
    on_error: CallbackErrorPolicy = "log",
) -> Exception | None:
    """广播 WorkflowLifecycle 事件，失败时按 ``on_error`` 策略处理。

    错误策略实现收敛在 :func:`_emit_capability_event`；本函数只提供
    WorkflowLifecycle 的事件构造与日志文案。

    Args:
        on_error: ``log``（默认）仅记录 warning；``raise`` 立即抛出；
            ``collect`` 记录并返回异常。

    Returns:
        捕获到的异常（仅当 ``on_error="collect"`` 时）。
    """
    return _emit_capability_event(
        WORKFLOW_LIFECYCLE,
        lambda: WorkflowEvent(
            kind=cast(Any, kind),
            workflow_id=workflow_id,
            error=error,
        ),
        label=f"flow {workflow_id!r}: WorkflowLifecycle emit ({kind})",
        on_error=on_error,
    )


__all__ = [
    "FLOW_REGISTRY",
    "DefinitionProvider",
    "FlowDefinition",
    "FlowHandle",
    "continue_as_new",
    "current_workflow_id",
    "flow",
    "host_flows",
    "patched",
    "sleep_until",
    "start_flow",
    "suspend",
    "wait_signal",
]
