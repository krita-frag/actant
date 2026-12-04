"""``Future``：任务结果句柄、并行等待原语与任务依赖解析。

依赖 ``context``（TaskContext / TaskState）与 ``helpers``（回调调用策略）。
任务依赖解析（``_collect_dep_ids`` / ``_resolve_args_with_deps``）与 ``gather`` 因紧耦合
``Future`` 的内部完成协议亦置于本模块，供 ``Task.submit`` 与批量入口 ``map`` 使用。
公开入口 ``actant.gather`` 按上下文自适应：
同步上下文阻塞等待，async 上下文返回协程。

完成 future 共享、侵入式回调链表与大结果 ``Ref`` 的形态见
``docs/guide/tasks.md`` 的「等待与回调」「大结果与 Ref」。
"""

from __future__ import annotations

import asyncio
import threading
import weakref
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from typing import Any, overload

import cloudpickle

from actant._internal.context import get_current_runtime, use_runtime
from actant._internal.runtime import Runtime, _request_cancel
from actant._internal.tasks.context import (
    TERMINAL_TASK_STATES,
    TaskContext,
    TaskState,
)
from actant._internal.tasks.frame import (
    decode_error_payload as _decode_error_payload,
)
from actant._internal.tasks.helpers import _invoke_callback, _invoke_callbacks
from actant._internal.tasks.ref import Ref
from actant._internal.tasks.walk import walk_args
from actant._internal.view import RunState
from actant.exceptions import (
    ActantError,
    ActantTimeoutError,
    BlockingInEventLoopError,
    TaskCancelledError,
)


def _raise_if_blocking_in_loop() -> None:
    """在 event loop 线程上阻塞等待会冻结整个循环，立即转为可操作的错误。

    只由真正会阻塞的路径调用；已完成结果的读取不经过这里。
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise BlockingInEventLoopError(
        "blocking task wait inside a running event loop"
    )


# 完成协议在持锁时先置终态、锁外才 set future，因此判断"是否已完成"必须以
# _state 终态为准而非 _future.is_set()（后者存在窗口）。

# `_finish` 的"未提供该字段"哨兵；用独立对象区分"显式传入 None"。
_UNSET = object()


class _CompletionFuture:
    """``Future`` 的底层完成信号。

    基于 ``threading.Condition`` 实现，支持：
    - ``wait(timeout)``：阻塞直到完成或超时。
    - ``set()``：标记完成并唤醒所有等待者。
    - ``is_set()``：非阻塞查询。

    完成回调统一由 :meth:`Future.add_done_callback` 维护，本类只负责
    等待/唤醒，不再维护第二套回调容器。
    """

    __slots__ = ("_cond", "_done", "_lock")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._done = False

    def is_set(self) -> bool:
        with self._lock:
            return self._done

    def wait(self, timeout: float | None) -> bool:
        """阻塞直到完成或超时。返回 ``True`` 若已完成。

        已完成时直接返回；否则在 event loop 线程上立即报错，避免冻结循环。
        """
        with self._cond:
            if self._done:
                return True
            _raise_if_blocking_in_loop()
            self._cond.wait(timeout=timeout)
            return self._done

    def set(self) -> None:
        """标记完成并唤醒所有等待者。"""
        with self._lock:
            if self._done:
                return
            self._done = True
            self._cond.notify_all()


class Future:
    """异步任务结果句柄。

    基于 ``_CompletionFuture`` 实现，由 Rust 结果通道回调
    （``Runtime._on_task_result``）在任务完成时设置结果。

    分布式语义：任务由 Worker 执行，结果通过 P2P 网络回传后触发回调。

    ## 性能特性

    - ``result()`` / ``wait()``：通过 ``Condition`` 一次性等待，无轮询。
    - ``add_done_callback``：intrusive linked-list 注册，O(1) 插入。
    - ``gather`` 跨 handle 等待：所有 handle 完成信号汇聚到单个共享
      ``threading.Event``，``gather`` 仅等待该 event 一次。
    - ``__await__``：完成回调直通 event loop（``call_soon_threadsafe``），
      无每次等待的守护线程。
    """

    __slots__ = (
        "__weakref__",
        "_attempt",
        "_callbacks",
        "_cancel_event_published",
        "_context",
        "_error_payload",
        "_future",
        "_lock",
        "_result",
        "_silent",
        "_state",
        "_submission_id",
        "_submit_runtime",
        "_workflow_id",
        "task_id",
    )

    def __init__(
        self,
        task_id: str,
        *,
        context: TaskContext | None = None,
        workflow_id: str = "",
        silent: bool = False,
        runtime: Any = None,
    ) -> None:
        self.task_id = task_id
        # 结果所属派发代数：由 Rust 结果通道在每条事件上带回，结果上报时
        # 原样交回 orchestrator 做 attempt fencing（丢弃被放弃那次执行的迟到结果）。
        self._attempt = 0
        # 提交时 Runtime 的弱引用：cancel 在无 Runtime 上下文的线程调用时，
        # 取消协议（cancel_flag / P2P 广播 / 级联）仍能定位提交方 Runtime。
        # 弱引用避免句柄反向延长 Runtime 生命周期（Runtime stop 后句柄可独立
        # 存活，弱引用自然失效回落到 get_current_runtime）。
        self._submit_runtime: weakref.ref[Any] | None = (
            weakref.ref(runtime) if runtime is not None else None
        )
        self._context = context
        self._workflow_id = workflow_id
        self._silent = silent
        # 所属提交标识：仅由 Task.map 的成员句柄设置；结果泵据此决定是否上报
        # 提交进度，避免每个独立任务终态都跨一次 PyO3 边界。
        self._submission_id: str | None = None
        self._future = _CompletionFuture()
        # _result 单字段两态（见模块 docstring）：
        # - 小结果：结果对象本身（worker 结果帧反序列化产物，含 bytes 返回值）。
        # - 大结果：Ref（结果帧字节已落本节点 blob store）。
        self._result: Any = None
        self._error_payload: bytes = b""
        self._state: TaskState = "pending"
        self._callbacks: list[Callable[[Future], None]] = []
        self._lock = threading.Lock()
        # 取消事件一次性标记：取消帧有两条到达路径（Rust CANCELLED 帧 /
        # COMPLETED 帧携带 TaskCancelledError），并发到达时第二条不得重复
        # 上报 orchestrator 与发布 cancelled 事件。不能用「state 已是
        # cancelled 就跳过」——预取消占位终态之后仍要发布唯一一次事件。
        self._cancel_event_published = False

    @property
    def state(self) -> TaskState:
        """任务状态。

        - ``"pending"``：已提交但 Worker 尚未开始执行。
        - ``"running"``：Worker 正在执行。
        - ``"completed"``：成功完成，``result()`` 可立即返回。
        - ``"failed"``：执行失败，``result()`` 会重新抛出任务异常。
        - ``"cancelled"``：被取消。
        """
        with self._lock:
            return self._state

    def run_state(self) -> RunState:
        """任务运行状态的统一只读视图（见 :class:`actant.tasks.RunState`）。

        与 :attr:`state` 的差别：``RunState`` 额外带展示名与派发代数，任务与
        流程共用同一视图类型。本方法不阻塞、不解码结果，可从任意线程调用。
        """
        with self._lock:
            state = self._state
            attempt = self._attempt
        return RunState(state, state.capitalize(), attempt=attempt)

    @property
    def workflow_id(self) -> str:
        return self._workflow_id

    @property
    def silent(self) -> bool:
        """是否抑制本任务的 ``TaskLifecycle`` 事件。

        来自 ``@task(silent=True)``。事件由父进程在结果回调中发布，因此抑制
        必须在这里可见：worker 子进程侧的事件通道恒定关闭（不依赖父 runtime）。
        """
        return self._silent

    def _is_settled(self) -> bool:
        """锁内读取句柄是否已进入终态（完成协议的唯一事实源）。"""
        with self._lock:
            return self._state in TERMINAL_TASK_STATES

    def done(self) -> bool:
        """任务是否已完成（成功/失败/取消）。"""
        # 先看 future 快路径，再以 _state 复核：_finish 在锁内置终态、
        # 锁外才 set future，存在“终态已写、future 未 set”的窗口。
        if self._future.is_set():
            return True
        return self._is_settled()

    def _wait_settled(self, timeout: float | None) -> None:
        """等待终态，超时抛 ``ActantTimeoutError``。

        ``_set_*`` 在锁内置终态、锁外才 ``set`` future：``wait`` 失败可能
        落在「终态已写、future 未 set」的窗口（``add_done_callback`` 为
        同一竞态改用了 ``_state`` 判定）。这里以 ``_state`` 复核终态，
        使两条等待路径共用同一事实源，消除 `result(timeout=0)` 的假超时。
        """
        if self._future.wait(timeout=timeout):
            return
        with self._lock:
            settled = self._state in TERMINAL_TASK_STATES
        if not settled:
            raise ActantTimeoutError(f"task {self.task_id!r} did not complete within {timeout}s")

    def result(self, timeout: float | None = None) -> Any:
        """阻塞等待任务结果。

        Args:
            timeout: 最大等待秒数，``None`` 表示无限等待。

        Returns:
            任务的返回值。大结果（内部为 :class:`Ref`）时透明经 ValueStore
            拉取反序列化，首次调用后缓存。

        Raises:
            ActantTimeoutError: 等待超时。
            ActantError: 任务执行失败（重新抛出序列化的异常）。
            TaskCancelledError: 任务被取消。
        """
        self._wait_settled(timeout)
        with self._lock:
            state = self._state
            error_payload = self._error_payload
            result = self._result
        if state == "cancelled":
            raise TaskCancelledError(f"task {self.task_id!r} was cancelled")
        # 失败判定以 state 为准，不以 error_payload 是否为空为准：载荷缺失
        # （空字节 / 未来写入方漏传）时绝不能把失败读成成功并返回 None。
        if state == "failed":
            if error_payload:
                raise _decode_error_payload(self.task_id, error_payload)
            raise ActantError(f"task {self.task_id!r} failed without an error payload")
        # 单一访问路径：内部两态（对象缓存 / Ref）在此收敛。
        if isinstance(result, Ref):
            return result.result()
        return result

    def ref(self) -> Ref | None:
        """返回本结果的 :class:`Ref` 句柄（大结果时），小结果返回 ``None``。

        结果帧超过 ``REF_INLINE_THRESHOLD`` 时结果已落本节点 blob store，
        ``Ref`` 可直接作为下游 ``submit`` 参数（提交方自动解析），或经
        ``Ref.result()`` 显式拉取。
        """
        with self._lock:
            result = self._result
        return result if isinstance(result, Ref) else None

    def _value_or_ref(self) -> Any:
        """终态已达成时的取值规则：有 Ref 传 Ref，否则返回结果值。

        同步/异步依赖解析共用这一条规则，避免“异步先 await 取值、再丢弃
        改传 Ref”的分叉（那会让 origin 端多一次大值反序列化）。
        """
        ref = self.ref()
        return ref if ref is not None else self.result(timeout=0)

    def exception(self, timeout: float | None = None) -> BaseException | None:
        """阻塞等待并返回任务异常，无异常返回 ``None``。

        取消语义对齐。任务被取消时抛 ``TaskCancelledError``（与
        ``result()`` 行为一致），而非返回 ``None``。这样调用方可以通过
        ``try: result.exception() except TaskCancelledError: ...`` 统一处理取消。

        Returns:
            任务执行中抛出的异常对象；任务成功完成时返回 ``None``。

        Raises:
            ActantTimeoutError: 等待超时。
            TaskCancelledError: 任务被取消。
        """
        self._wait_settled(timeout)
        with self._lock:
            error_payload = self._error_payload
            state = self._state
        if state == "cancelled":
            raise TaskCancelledError(f"task {self.task_id!r} was cancelled")
        if state == "failed":
            if error_payload:
                return _decode_error_payload(self.task_id, error_payload)
            # 与 result() 同源：失败状态不得因载荷缺失而返回 None（假成功）。
            return ActantError(f"task {self.task_id!r} failed without an error payload")
        return None

    def cancel(
        self,
        *,
        propagate: bool = False,
        force_after: float | None = None,
    ) -> bool:
        """尝试取消任务。

        Args:
            propagate: ``True`` 时级联取消同一 ``workflow_id`` 下的其他任务，
                并通过 P2P 广播到远端 Worker。
            force_after: 取消后若任务未在 ``force_after`` 秒内协作退出，
                强制调用其清理钩子。

        Returns:
            ``True`` 表示取消请求已提交（或任务已被取消，幂等语义）；
            ``False`` 表示任务已完成（成功/失败），无法取消。

        取消协议的 Runtime 解析顺序：**提交时 Runtime 优先**（构造时记录的
        弱引用，任意线程调用都能定位提交方，语义同 :class:`Submission`），其次
        当前线程的活跃 Runtime（``get_current_runtime()``）。两者都不可用
        （提交时未绑定且调用线程无上下文）时退化为**仅本地协作取消**：只置
        句柄的协作上下文，不做 cancel_flag / P2P 广播 / 级联——该退化语义与
        :func:`_request_cancel` 对 ``runtime=None`` 的定义一致。

        本方法**只提交请求，不发布事件**。``TaskLifecycle(kind="cancelled")``
        由 ``Runtime`` 在句柄真正进入取消终态时发布（``_prepare_cancelled`` 的
        结算闭包）：取消是尽力而为的，任务可能抢在
        检查点之前跑完，此时先发 cancelled 再发 completed 会把"请求"谎报成
        "结果"。事件必须与句柄终态同源。

        实现委托给 ``Runtime._request_cancel`` 同一份协议——``Runtime.cancel_task``
        与本方法不允许出现两套副作用（协作上下文 / 预取消标记 / cancel_flag /
        P2P 广播 / 级联）。
        """
        submit_runtime = self._submit_runtime() if self._submit_runtime else None
        return _request_cancel(
            submit_runtime if submit_runtime is not None else get_current_runtime(),
            self,
            propagate=propagate,
            force_after=force_after,
        )

    def _cancel_context(self, force_after: float | None = None) -> None:
        """把取消信号置入协作上下文（无上下文时为空操作）。

        由 ``_request_cancel`` 调用：上下文属于句柄内部状态，取用与置位都留在
        本类内，取消协议不必知道 ``TaskContext`` 的形状。
        """
        if self._context is not None:
            self._context._cancel(force_after=force_after)

    def wait(self, timeout: float | None = None) -> bool:
        """等待任务完成，不取结果。

        Returns:
            ``True`` 若任务在超时前完成，``False`` 若超时。

        Raises:
            BlockingInEventLoopError: 在运行中的 event loop 线程上调用且任务
                尚未完成——阻塞等待会冻结该循环，async 代码请 ``await`` 句柄。
        """
        if self._is_settled():
            return True
        if self._future.wait(timeout=timeout):
            return True
        # 与 done() 同源：等待窗口内可能已写终态但 future 尚未 set。
        return self._is_settled()

    def add_done_callback(self, fn: Callable[[Future], None]) -> None:
        """注册回调，任务完成（成功/失败/取消）后调用。

        回调接收此 ``Future`` 作为参数。若任务已完成，回调立即同步调用。

        完成判定以锁内 ``_state`` 终态为准（而非 ``_future.is_set()``）：
        ``_set_*`` 在持锁时先置终态、释放锁后才 ``set`` future，若检查
        ``is_set()`` 会在该窗口内把回调 append 进已被清空的 ``_callbacks``
        而永久丢失——回调注册必须与完成协议共用同一终态判定源。
        """
        with self._lock:
            if self._state not in TERMINAL_TASK_STATES:
                self._callbacks.append(fn)
                return
        # 任务已完成，立即调用
        _invoke_callback(
            fn,
            self,
            label=f"Future {self.task_id}: done callback {getattr(fn, '__name__', fn)!r}",
        )

    def _remove_done_callback(self, fn: Callable[[Future], None]) -> None:
        """注销一个尚未触发的完成回调（幂等）。

        供 :func:`gather` 在超时后回收本轮注册的回调：不注销会让长期 parked
        的 handle 在反复 ``gather(timeout=...)`` 下无界累积闭包。
        """
        with self._lock:
            try:
                self._callbacks.remove(fn)
            except ValueError:
                return

    def _try_begin_cancel_event(self) -> bool:
        """原子抢占取消事件的“一次性发布”资格。

        取消帧有两条到达路径（Rust CANCELLED / COMPLETED 携带取消异常），
        结果泵与重放线程也可能并发调用。标记必须在句柄锁内检查并置位，
        否则两条路径会同时通过检查、重复上报 orchestrator 并重复发事件。
        """
        with self._lock:
            if self._cancel_event_published:
                return False
            self._cancel_event_published = True
            return True

    def _reset_cancel_event(self) -> None:
        """撤销一次性标记（仅用于 superseded：旧代取消不成立）。"""
        with self._lock:
            self._cancel_event_published = False

    # ------------------------------------------------------------------
    # 内部方法：由 Runtime._on_task_result 调用
    # ------------------------------------------------------------------

    def _set_running(self) -> None:
        """标记任务为运行中（由 Worker TaskStarted 事件触发）。"""
        with self._lock:
            if self._state == "pending":
                self._state = "running"

    def _finish(
        self,
        state: TaskState,
        *,
        result: Any = _UNSET,
        error_payload: Any = _UNSET,
    ) -> bool:
        """统一的终态写入：置 state/结果、清空回调、唤醒 future。

        Returns:
            ``True`` 表示本次调用真正写入了终态；``False`` 表示句柄已是终态
            且新状态不允许覆盖。

        终态 first-wins，**唯一例外是真实结局覆盖「预取消」**：
        ``Runtime.cancel_task`` 对仍在排队的任务会立即把句柄置为 ``cancelled``
        （提交方不必等到 worker 回应），但该任务可能已被 worker 取走并跑完，
        也可能真的失败。真实结局必须能覆盖这个占位终态，否则同一个任务会有
        三个互相矛盾的真相：句柄说 cancelled、Store 里是 Completed、事件流报
        completed。反向不成立——真实取消不得覆盖已到达的成功/失败结局。
        """
        with self._lock:
            supersedes_cancel = self._state == "cancelled" and state in (
                "completed",
                "failed",
            )
            if self._state in TERMINAL_TASK_STATES and not supersedes_cancel:
                return False
            if result is not _UNSET:
                self._result = result
            if error_payload is not _UNSET:
                self._error_payload = error_payload
            self._state = state
            callbacks = list(self._callbacks)
            self._callbacks.clear()
        # 在锁外触发 future.set()，使 Condition.notify_all 与 callback 链
        # 在不持有 self._lock 的状态下执行（避免回调内调用 result() 死锁）。
        self._future.set()
        # 终态后协作上下文不再有意义：取消 force_after 定时器，避免任务完成后
        # 定时器仍触发并打出误导性的 "force_after reached" 告警。
        if self._context is not None:
            self._context.close()
        _invoke_callbacks(
            callbacks,
            self,
            label=f"Future {self.task_id}: done callback",
        )
        return True

    def _set_result(self, result_obj: Any) -> bool:
        """设置任务成功结果（对象缓存态）并触发回调。

        Args:
            result_obj: 任务返回值（worker 结果帧反序列化产物，任意类型，
                包括 bytes）。

        Returns:
            是否真正写入（见 :meth:`_finish`）。
        """
        return self._finish("completed", result=result_obj)

    def _set_result_ref(self, ref_bytes: bytes) -> bool:
        """设置任务成功结果为 ``Ref``（大结果态）并触发回调。

        Args:
            ref_bytes: 结果帧字节落 blob 后的 BlobRef wire 编码。

        Returns:
            是否真正写入（见 :meth:`_finish`）。
        """
        return self._finish("completed", result=Ref(ref_bytes))

    def _set_error(self, error_payload_or_msg: bytes | str | BaseException) -> bool:
        """设置任务失败结果并触发回调。

        Args:
            error_payload_or_msg: 失败信息。可为：
                - ``bytes``：已序列化的异常字节（跨节点传播路径）。
                - ``str``：错误消息字符串，包装为 ``ActantError`` 再序列化。
                - ``BaseException``：异常对象（本地 dispatch 的优化路径），
                  序列化后存入 ``_error_payload`` 供 ``result()`` 重新抛出。

        Returns:
            是否真正写入（见 :meth:`_finish`）。
        """
        if isinstance(error_payload_or_msg, bytes):
            payload = error_payload_or_msg
        elif isinstance(error_payload_or_msg, BaseException):
            try:
                payload = cloudpickle.dumps(error_payload_or_msg)
            except Exception:
                # 非 picklable / 自定义 __reduce__ 非确定的异常对象：退化为
                # 文本重建的 ActantError（保证可序列化）。此函数运行在结果
                # 泵回调线程，逃逸异常会让该结果被丢弃、句柄永久 pending。
                payload = cloudpickle.dumps(ActantError(str(error_payload_or_msg)))
        else:
            payload = cloudpickle.dumps(ActantError(error_payload_or_msg))
        return self._finish("failed", error_payload=payload)

    def _set_cancelled(self) -> bool:
        """标记任务为已取消并触发回调。

        Returns:
            是否真正写入（见 :meth:`_finish`）。
        """
        return self._finish("cancelled")

    def __repr__(self) -> str:
        return f"Future(task_id={self.task_id!r}, state={self.state!r})"

    def _bridge_to_loop(self, loop: asyncio.AbstractEventLoop) -> asyncio.Future[Any]:
        """把任务完成信号桥接为 ``loop`` 上的 ``asyncio.Future``。

        经 ``add_done_callback`` 注册回调：回调在完成触发线程（Rust 事件回调
        线程）中取值并 ``call_soon_threadsafe`` 直通 event loop——无每次等待
        的守护线程、不阻塞循环。反序列化（含大结果 unpickle）发生在回调线程
        而非 loop 线程。loop 已关闭时投递失败由完成回调的错误策略记录。
        """
        aio_future: asyncio.Future[Any] = loop.create_future()

        if self.done():
            # Fast path：已完成，直接设置结果（同步，无需跨线程投递）。
            try:
                aio_future.set_result(self.result(timeout=0))
            except BaseException as exc:
                aio_future.set_exception(exc)
            return aio_future

        # 完成回调在 Rust 结果泵线程执行，该线程没有 Runtime 上下文；
        # 大结果（Ref）的 `result()` 需要 Runtime 才能经 ValueStore 拉取，
        # 故在注册时捕获当前 Runtime，并在回调线程内重建上下文。
        runtime = get_current_runtime()

        def _resolve() -> Any:
            if runtime is None:
                return self.result(timeout=0)
            with use_runtime(runtime):
                return self.result(timeout=0)

        def _on_done(_handle: Future) -> None:
            try:
                value = _resolve()
            except BaseException as exc:
                loop.call_soon_threadsafe(_set_aio_result, aio_future, None, exc)
            else:
                loop.call_soon_threadsafe(_set_aio_result, aio_future, value, None)

        self.add_done_callback(_on_done)

        def _release(_future: Any) -> None:
            # aio future 已终结（完成 / 异常 / 调用方取消）：注销句柄回调。
            # 否则 ``gather(timeout=...)`` 反复超时后，长期 parked 的 handle
            # 上会不断累积桥接闭包（与同步 gather 的超时回收同源）。
            self._remove_done_callback(_on_done)

        aio_future.add_done_callback(_release)
        return aio_future

    def __await__(self) -> Any:
        """使 ``Future`` 可在 ``async def`` 中直接 ``await``。

        完成回调直通 event loop（见 :meth:`_bridge_to_loop`）：任务完成时在
        回调线程取值，经 ``call_soon_threadsafe`` 唤醒 await 方，无需守护线程。

        用法::

            async def my_flow():
                handle = my_task.submit(x)
                result = await handle  # 等价于 await handle.result()

        Returns:
            任务的返回值（与 ``result()`` 一致）。

        Raises:
            ActantError: 任务执行失败。
            TaskCancelledError: 任务被取消。
        """
        return self._bridge_to_loop(asyncio.get_running_loop()).__await__()

    async def _wait_settled_async(self) -> None:
        """等待终态，但不取值。

        与 ``await self`` 的区别：本方法不在完成回调里调用 ``result()``，
        因此不会触发 ``Ref.result()`` 的 blob 拉取与整值反序列化。依赖解析
        需要的是“先等终态、再决定传 Ref 还是值”，不是结果对象本身。
        """
        if self.done():
            return
        loop = asyncio.get_running_loop()
        future: asyncio.Future[None] = loop.create_future()

        def _on_done(_handle: Future) -> None:
            loop.call_soon_threadsafe(_set_aio_result, future, None, None)

        self.add_done_callback(_on_done)
        try:
            await future
        finally:
            self._remove_done_callback(_on_done)


def _set_aio_result(future: Any, value: Any, exc: Any) -> None:
    """在 event loop 线程中安全设置 asyncio Future 的结果或异常。"""
    if future.done():
        return
    if exc is not None:
        future.set_exception(exc)
    else:
        future.set_result(value)


def _collect_dep_ids(value: Any, seen: set[str], ids: list[str]) -> Any:
    """单遍遍历 value：解析 ``Future`` 为其结果值，同时去重保序收集上游 task_id。

    遍历规则：按 list / tuple / dict 递归，把"解析结果"与"收集依赖 id"
    合并到单次遍历，避免两次独立递归导致规则漂移。
    ``seen``/``ids`` 由调用方持有，保证跨 ``args``/``kwargs`` 全局去重。

    大结果（内部为 ``Ref``）**不在此处取值**：``result()`` 会把大值反序列化到
    提交方内存再随 envelope 重新序列化；保留 ``Ref`` 由 ``_submit`` 解析为
    ``_RefArg`` 帧内联字节。

    两态判定必须先等终态：``Ref`` 只在结果抵达回调（``_set_result_ref``）中
    才存在。flow 内是**增量提交**的——下游 ``submit`` 通常早于上游完成，此时
    ``ref()`` 恒为 ``None``，若直接落 ``result()`` 会把大值整体反序列化进
    提交方，等于把大值钉在提交方内存里。
    """
    def _resolve(value: Any) -> Any:
        if not isinstance(value, Future):
            return value
        if value.task_id not in seen:
            seen.add(value.task_id)
            ids.append(value.task_id)
        value.wait()
        return value._value_or_ref()

    return walk_args(value, _resolve)


def _resolve_args_with_deps(
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> tuple[tuple[Any, ...], dict[str, Any], list[str]]:
    """单遍解析 ``submit`` 参数：解析上游 ``Future`` 并收集依赖 id。

    供 ``Task.submit`` / ``map`` / ``map`` 在构建编排依赖边时使用。
    单遍把"解析参数"与"收集依赖 id"合并，同一递归规则不外泄、不漂移。

    Returns:
        ``(resolved_args, resolved_kwargs, upstream_ids)``：
        - resolved_args / resolved_kwargs：参数中 ``Future`` 已替换为
          其结果值（嵌套容器递归处理）。
        - upstream_ids：本批参数中所有上游 ``task_id``，保持出现顺序并去重。
    """
    seen: set[str] = set()
    ids: list[str] = []
    resolved_args = tuple(_collect_dep_ids(a, seen, ids) for a in args)
    resolved_kwargs = {k: _collect_dep_ids(v, seen, ids) for k, v in kwargs.items()}
    return resolved_args, resolved_kwargs, ids


@dataclass(frozen=True, slots=True)
class SubmissionProgress:
    """一次提交的进度快照。

    核心 `SubmissionTracker` 维护每次提交的终态计数（Completed/Failed/Cancelled），
    ``pending`` 由总数减去已结算项推导；Python 侧只做类型化包装，
    不重复计数逻辑。

    Attributes:
        submission_id: 提交标识。
        total: 已注册的任务总数。
        completed: 成功完成数。
        failed: 失败数。
        cancelled: 取消数。
        pending: 尚未结算的任务数（含运行中与未出队）。
        finished: 所有任务均已结算（无论成功或失败）。
    """

    submission_id: str
    total: int
    completed: int
    failed: int
    cancelled: int
    pending: int
    finished: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SubmissionProgress:
        return cls(
            submission_id=str(data["submission_id"]),
            total=int(data["total"]),
            completed=int(data["completed"]),
            failed=int(data["failed"]),
            cancelled=int(data["cancelled"]),
            pending=int(data["pending"]),
            finished=bool(data["finished"]),
        )


class Submission:
    """一次 ``map`` 提交的结果视图：按提交顺序迭代结果，可查进度、整组取消。

    由 ``Task.map`` 返回。``list(submission)`` / ``for value in submission`` 按
    提交顺序逐个等待并取出结果；``submission.result()`` 一次取回全部结果；
    ``async def`` 中可 ``await submission`` 或 ``async for value in submission``。
    需要句柄（查询状态、构建依赖）时用 ``submission.futures``。进度计数以核心
    ``SubmissionTracker`` 为唯一来源（经 :meth:`Runtime.submission_progress`
    读取）；取消遍历本组句柄、走 :func:`_request_cancel` 的同一实现，并绑定
    构造本组的 Runtime。
    """

    __slots__ = ("_futures", "_runtime", "_submission_id")

    def __init__(
        self,
        runtime: Runtime,
        submission_id: str | None,
        futures: list[Future],
    ) -> None:
        self._runtime = runtime
        self._submission_id = submission_id
        self._futures = tuple(futures)

    @property
    def submission_id(self) -> str | None:
        """提交标识；独立 ``map`` 自动生成，flow 内批量节点为 ``None``。"""
        return self._submission_id

    @property
    def futures(self) -> tuple[Future, ...]:
        """本次提交的全部句柄（提交顺序）。"""
        return self._futures

    def result(
        self,
        timeout: float | None = None,
        *,
        return_exceptions: bool = False,
    ) -> list[Any]:
        """一次等待并返回全部结果，顺序与提交顺序一致。

        ``timeout`` 与 :meth:`Future.result` 一样可按位置传入；其余参数语义同
        :func:`gather`。在 ``async def`` 中使用 ``await submission``。
        """
        if not self._futures:
            return []
        return gather(
            *self._futures,
            timeout=timeout,
            return_exceptions=return_exceptions,
        )

    def progress(self) -> SubmissionProgress | None:
        """当前进度快照；flow 内批量节点（无提交标识）返回 ``None``。

        独立 ``map`` 的提交标识由系统自动生成，始终注册并跟踪；空提交不进入
        核心注册表（``total > 0`` 才视为可完成的提交），本地返回
        ``total=0, finished=True`` 的零值快照。

        终态后核心仍保留最后一次快照（供轮询方读到 ``finished``），终态提交
        由核心保留最近 64 个、超限自动逐出最旧——轮询方在终态后无需也不应
        长时间保留提交 id；成员索引随各项终态结算逐项移除，提交计数条目只含
        提交 id 与四个计数，不随组内任务数增长。
        """
        if self._submission_id is None:
            return None
        if not self._futures:
            return SubmissionProgress(
                submission_id=self._submission_id,
                total=0,
                completed=0,
                failed=0,
                cancelled=0,
                pending=0,
                finished=True,
            )
        return self._runtime.submission_progress(self._submission_id)

    def cancel(
        self,
        *,
        propagate: bool = False,
        force_after: float | None = None,
    ) -> int:
        """对本组全部句柄提交取消请求，返回请求被接受的句柄数。

        Args:
            propagate: ``True`` 时每个句柄按各自 ``workflow_id`` 级联取消同流程
                的其他任务（语义同 :meth:`Future.cancel`）。
            force_after: 每个句柄取消后未在给定秒数内协作退出时，强制调用其
                清理钩子（语义同 :meth:`Future.cancel`）。

        走 :func:`_request_cancel` 的同一实现，并绑定构造本组的 Runtime——不依赖
        调用线程当时的当前 Runtime，后台线程取消也不会退化成只置协作标记。
        已完成或已失败的句柄返回 ``False`` 不计入；与单任务取消一样，计数只表示
        **请求已提交**，最终结局以各句柄终态为准。
        """
        return sum(
            1
            for handle in self._futures
            if _request_cancel(
                self._runtime,
                handle,
                propagate=propagate,
                force_after=force_after,
            )
        )

    def __iter__(self) -> Iterator[Any]:
        """按提交顺序逐个等待并产出结果。"""
        for future in self._futures:
            yield future.result()

    async def __aiter__(self) -> AsyncIterator[Any]:
        """在 ``async def`` 中按提交顺序异步产出结果。"""
        for future in self._futures:
            yield await future

    def __await__(self) -> Any:
        """在 ``async def`` 中 ``await submission`` 一次取回全部结果。"""

        async def _results() -> list[Any]:
            if not self._futures:
                return []
            return await gather_async(*self._futures)

        return _results().__await__()

    def __len__(self) -> int:
        return len(self._futures)

    @overload
    def __getitem__(self, index: int) -> Any: ...

    @overload
    def __getitem__(self, index: slice) -> tuple[Any, ...]: ...

    def __getitem__(self, index: int | slice) -> Any:
        if isinstance(index, slice):
            return tuple(future.result() for future in self._futures[index])
        return self._futures[index].result()

    def __repr__(self) -> str:
        return (
            f"Submission(submission_id={self._submission_id!r}, "
            f"size={len(self._futures)})"
        )


def _validate_futures(futures: tuple[Future, ...], *, verb: str) -> None:
    """同步 / 异步 ``gather`` 共用的入参校验。"""
    if not futures:
        raise ValueError(f"{verb}() requires at least one Future")
    for i, handle in enumerate(futures):
        if not isinstance(handle, Future):
            raise TypeError(
                f"{verb}: futures[{i}] must be a Future, "
                f"got {type(handle).__name__}"
            )


def gather(
    *futures: Future,
    timeout: float | None = None,
    return_exceptions: bool = False,
) -> list[Any]:
    """并行等待多个 ``Future`` 完成，返回结果列表。

    这是**同步实现**；公开入口 ``actant.gather`` 由 ``context_dual`` 装配：
    同步上下文阻塞等待，async 上下文返回协程（异步实现见 :func:`gather_async`）。

    与 ``asyncio.gather`` / ``ray.get`` 语义一致：所有任务并行执行，
    等待全部完成后返回结果。与顺序 ``result()`` 不同，``gather`` 等待的是
    **最慢**的任务而非所有任务时长之和。

    ## 实现细节

    利用 ``Future._future`` 的 intrusive callback 链：在所有句柄上注册一个共享
    ``threading.Event`` 的 set 操作，主线程仅等待该 event 一次。当最慢的句柄
    完成时 event 被 set，主线程立即唤醒——无需 N 次 ``wait_for`` 累加，避免
    超时检查的 N 倍开销。

    Args:
        *futures: 一个或多个 ``Future``。
        timeout: 整体最大等待秒数，``None`` 表示无限等待。超时抛 ``ActantTimeoutError``。
        return_exceptions: ``True`` 时，失败任务的结果为异常对象而非抛出；
            ``False``（默认）时，**全部任务完成后**抛首个失败的异常——已失败的
            结果不会提前暴露，慢任务会拖住整个调用（与 asyncio.gather 的
            ``return_exceptions=False`` 语义一致）。

    Returns:
        结果列表，顺序与输入 ``futures`` 一致。

    Raises:
        ActantTimeoutError: 等待超时。
        ActantError: 任一任务失败（``return_exceptions=False`` 时，在全部
            任务完成后抛出）。
        ValueError: 未提供 ``Future``。

    用法::

        a = task1.submit(x)
        b = task2.submit(y)
        c = task3.submit(z)
        results = actant.gather(a, b, c)  # 并行等待，返回 [ra, rb, rc]

    ``Task.map`` 的返回值已内置批量等待：``results = submission.result()``。
    """
    _validate_futures(futures, verb="gather")

    # 单句柄无需共享 event 与回调注册：直接复用 Future 的等待/异常语义。
    if len(futures) == 1 and not return_exceptions:
        return [futures[0].result(timeout=timeout)]

    # Fast path: 若所有 handle 已完成，跳过共享 event 设置。
    pending = [h for h in futures if not h.done()]
    if pending:
        # 共享 event：任一 handle 完成时通过 intrusive callback set 它。
        # 主线程仅在此 event 上等待一次，避免 N 次 wait_for 累加延迟。
        shared_event = threading.Event()
        remaining_lock = threading.Lock()
        # 使用 list 包装剩余计数以便闭包内 mutable 访问。
        remaining: list[int] = [len(pending)]

        def _on_done() -> None:
            with remaining_lock:
                remaining[0] -= 1
                last = remaining[0] == 0
            if last:
                shared_event.set()

        def _callback(_handle: Future) -> None:
            _on_done()

        registered: list[tuple[Future, Callable[[Future], None]]] = []
        for h in pending:
            # 复用 handle 的完成回调链；回调本身轻量（仅原子递减 + 条件 set），
            # 不阻塞 handle 完成路径。
            h.add_done_callback(_callback)
            registered.append((h, _callback))

        # 主线程等待：所有 handle 完成或超时。
        # 共享 event 仅在最慢 handle 完成时被 set，因此 wait() 实际等待时长
        # 等于 max(handle_i 完成时间)，而非 sum。
        _raise_if_blocking_in_loop()
        try:
            completed = shared_event.wait(timeout=timeout)
        finally:
            # 超时/异常退出时注销本轮回调；已完成的 handle 回调列表已清空，
            # 注销为 no-op。
            for h, callback in registered:
                h._remove_done_callback(callback)
        if not completed:
            # 终态先于完成回调写入时 shared_event 尚未 set；以句柄终态复核，
            # 避免 timeout=0 场景下的假超时。
            completed = all(handle.done() for handle in futures)
        if not completed:
            raise ActantTimeoutError(
                f"gather: at least one handle did not complete within {timeout}s"
            )

    results: list[Any] = []
    for h in futures:
        if return_exceptions:
            # exception() 对已完成的 handle 立即返回异常对象；成功时返回 None。
            # 因此成功任务需要再调用 result() 获取实际返回值。
            try:
                exc = h.exception(timeout=0)
            except TaskCancelledError:
                # 已取消任务：作为异常收集（与 asyncio.gather 的 return_exceptions
                # 语义一致，取消也视为异常）。
                results.append(TaskCancelledError(f"task {h.task_id!r} was cancelled"))
                continue
            if exc is None:
                results.append(h.result(timeout=0))
            else:
                results.append(exc)
        else:
            # result() 对已完成的 handle 立即返回或抛出异常。
            results.append(h.result(timeout=0))
    return results


async def gather_async(
    *futures: Future,
    timeout: float | None = None,
    return_exceptions: bool = False,
) -> list[Any]:
    """异步并行等待多个 ``Future`` 完成。

    与同步 :func:`gather` 语义一致，但等待经 :meth:`Future._bridge_to_loop`
    的完成回调直通 event loop，不阻塞线程。结果提取复用同步 :func:`gather`
    （此时全部句柄已终态，其 fast path 不会阻塞）。

    Args:
        *futures: 一个或多个 ``Future``。
        timeout: 整体最大等待秒数，``None`` 表示无限等待。
        return_exceptions: ``True`` 时失败任务的结果为异常对象而非抛出。

    Raises:
        ActantTimeoutError: 等待超时。
        ActantError: 任一任务失败（``return_exceptions=False`` 时）。
        ValueError: 未提供 ``Future``。
        TypeError: 某个句柄不是 ``Future``。
    """
    _validate_futures(futures, verb="gather")
    loop = asyncio.get_running_loop()
    if all(h.done() for h in futures):
        return gather(*futures, timeout=0, return_exceptions=return_exceptions)

    bridges = [h._bridge_to_loop(loop) for h in futures]
    try:
        _, pending = await asyncio.wait(bridges, timeout=timeout)
    finally:
        # 调用方取消/超时退出时同样释放桥接引用；迟到完成由 _set_aio_result
        # 处理为 no-op。已完成桥接 future 上未取回的异常在此消费（含全部退出
        # 路径），避免 GC 的 "never retrieved" 告警；真实失败语义由下方
        # gather(timeout=0) 统一抛出。
        for f in bridges:
            if f.done():
                if not f.cancelled():
                    f.exception()
            else:
                f.cancel()
    if pending:
        raise ActantTimeoutError(
            f"gather: at least one handle did not complete within {timeout}s"
        )
    return gather(*futures, timeout=0, return_exceptions=return_exceptions)


__all__ = ["Future", "Submission", "SubmissionProgress", "gather", "gather_async"]
