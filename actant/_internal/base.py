"""Runtime 的共享状态与底层原语。

`Runtime` 由多个 mixin 组合而成：本模块声明全部实例属性，并提供不依赖
具体业务分组的底层能力——capability 分发（同步/异步）与持久化 Store/blob
读写。各 mixin 通过这些原语协作，不互相直接依赖。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal

from actant._internal.tasks.helpers import _invoke_callbacks
from actant.actant import (
    _core_enums,
    _record_capability_invocation,
    _record_capability_invocations,
)
from actant.capabilities import RUST_BACKED_CAPABILITIES, CapabilityMeta, StoreReq
from actant.exceptions import InvalidStateError, NotFoundError

if TYPE_CHECKING:
    from actant._internal.persistence import IdempotencyLedger, TerminalRecordStore
    from actant.actant import _ActantConfig, _CapabilityRuntime, _RuntimeCore
    from actant.tasks import Future

_logger = logging.getLogger("actant.runtime")

# 生命周期阶段字符串由 Rust `Phase::as_str` 单点导出（`_core_enums`），
# Python 只做别名，避免两处各写一份字面量后漂移。
_ENUMS = _core_enums()
_PHASES = _ENUMS["phases"]
TASK_STATE_RUNNING = _PHASES["running"]
TASK_STATE_COMPLETED = _PHASES["completed"]
TASK_STATE_FAILED = _PHASES["failed"]
TASK_STATE_CANCELLED = _PHASES["cancelled"]
# Rust Orchestrator workflow 状态字符串镜像（get_workflow_state 返回的
# "state" 字段，crates/actant-core/src/runtime/workflow/ 的持久化状态机）。
WORKFLOW_STATE_COMPLETED = _PHASES["completed"]
WORKFLOW_STATE_FAILED = _PHASES["failed"]
WORKFLOW_STATE_CANCELLED = _PHASES["cancelled"]

#: 工作流终态集合（唯一来源；等待/投影/持久化解码共用）。
TERMINAL_WORKFLOW_STATES: frozenset[str] = frozenset(_ENUMS["terminal_phases"])

#: 内联阈值（字节）：任务结果序列化后超过此值即包装为值引用（``Ref``）。
#: 1MB 远小于 worker 帧上限（256MB），保证大结果场景下即触发；又足够大，
#: 使毫秒级微任务完全不受额外处理影响。
#: 与 Rust 结算侧的 `RESULT_REF_THRESHOLD`
#: （crates/actant-core/src/runtime/workflow/worker/completion.rs）保持同一数值：
#: 两者都是「结果内联还是外置」的边界，分叉会让同一结果在提交侧与结算侧走
#: 不同路径。`tests/python/unit/test_task_helpers.py` 锁定二者相等。
REF_INLINE_THRESHOLD = 1024 * 1024

# continue_as_new 写入"下一代 workflow id"的保留上下文键。结果查询沿该链
# 找到最终代，使调用方用任意一代的 id 都能取到逻辑工作流的返回值。
_CONTINUED_TO_CONTEXT_KEY = "@continued_to"


class _RuntimeBase:
    """Runtime 组合根共享的实例状态与底层原语。"""

    # 全部实例状态由 Runtime.__init__ 赋值；在此声明使各 mixin 能在不互相
    # 导入的前提下共享类型已知的状态。
    _layers: dict[str, list[Callable[[Any], Any]]]
    _metas: dict[str, CapabilityMeta]
    _lock: Any
    _started: bool
    _rust_runtime: _CapabilityRuntime | None
    _rust_core: _RuntimeCore | None
    _name: str | None
    # 内置策略名（"default" / "label_affinity"）或用户 callable；
    # 由 `_RuntimeCore` 在构造时区分二者。
    _route_policy: (
        str | Callable[[dict[str, Any], list[dict[str, Any]]], Any] | None
    )
    _definition_provider: Any
    _owns_data_dir: bool
    _data_dir: str | None
    _config: _ActantConfig | None
    _tasks: dict[str, Future]
    _cancelled_tasks: set[str]
    _idempotency: IdempotencyLedger[Future]
    _event_grouper: Any
    _terminal: TerminalRecordStore | None

    def _record_effect(self, name: str, effect: str) -> None:
        """记录一次 capability 调用计数（Rust 指标面）。

        Runtime 未启动时没有指标管道，直接跳过。只由公共入口
        ``actant.ask/perform/perform_batch/emit`` 调用；框架内部经
        ``_dispatch_perform`` 的 Store / ValueStore 读写不计入，避免内部持久化
        与 payload offload 淹没业务 capability 的计数。
        """
        if self._rust_core is not None:
            _record_capability_invocation(name, effect)

    def _record_effects(self, entries: list[tuple[str, str]]) -> None:
        """批量记录 capability 调用计数（整批一次 Python→Rust 穿越）。

        与 ``_record_effect`` 同口径；供 ``actant.perform_batch`` 使用，避免逐条
        记账抵消批量快路径的单次边界穿越。
        """
        if self._rust_core is not None and entries:
            _record_capability_invocations(entries)

    def _snapshot(self, name: str) -> list[Callable[[Any], Any]]:
        """持锁拷贝 handler 列表：分发期间不持有注册表锁。"""
        with self._lock:
            return list(self._layers.get(name, []))

    def _ask_chain(
        self,
        handlers: list[Callable[[Any], Any]],
        name: str,
        request: Any,
    ) -> Any | None:
        """逆序调用 handler 链；全部弃权时返回 None（ask 型无 Rust 回退）。"""
        for handler in reversed(handlers):
            result = handler(request)
            if result is not None:
                return result
        _logger.debug("ask %r: all %d handler(s) abstained", name, len(handlers))
        return None

    def _dispatch_ask(self, name: str, request: Any) -> Any | None:
        """决策型：逆序调用 handler，第一个返回非 None 的决定结果。

        ask 型 capability 无 Rust 回退（Rust 侧无 ask 分发入口）；全部弃权时
        返回 None。
        """
        handlers = self._snapshot(name)
        return self._ask_chain(handlers, name, request)

    def _dispatch_perform(
        self,
        name: str,
        request: Any,
        *,
        handlers: list[Callable[[Any], Any]] | None = None,
    ) -> Any:
        """副作用型：调用最后注册的 handler；无 Python handler 时回退 Rust。

        ``handlers`` 可传入批次统一的 handler 快照，避免逐项重复取锁拷贝。
        """
        if handlers is None:
            handlers = self._snapshot(name)
        if handlers:
            return handlers[-1](request)
        if self._rust_runtime is not None and name in RUST_BACKED_CAPABILITIES:
            return self._rust_runtime.perform(name, request)
        raise NotFoundError(f"perform: capability {name!r} has no handlers")

    def _dispatch_emit(
        self,
        name: str,
        request: Any,
        *,
        on_error: Literal["log", "raise", "collect"] = "log",
    ) -> None:
        """反应型：所有 handler 顺序执行，无返回值。

        `emit` 型内置 capability（`TaskLifecycle` / `WorkflowLifecycle`）完全由
        Python 实现，没有 Rust 回退；未注册 handler 时为静默 no-op。

        错误策略实现唯一收敛在 ``helpers._invoke_callbacks``（含 ``collect``
        聚合抛出与 ``from errors[0]`` 保链）。

        Args:
            name: capability 名称。
            request: 事件 payload。
            on_error: 错误处理策略。
                - ``"log"``（默认）：记录 warning 并继续执行后续 handler。
                - ``"raise"``：第一个失败的 handler 抛出异常时立即向上传播。
                - ``"collect"``：收集所有错误，全部执行完后聚合抛出 ``ActantError``。
        """
        handlers = self._snapshot(name)
        _invoke_callbacks(handlers, request, label=f"emit {name!r}", policy=on_error)
    @staticmethod
    def _get_asyncio_loop() -> asyncio.AbstractEventLoop:
        """获取当前线程的 asyncio 事件循环。

        若无运行中的 loop（如从同步代码调用），抛 ``InvalidStateError``。
        该场景与 Runtime 生命周期无关，故覆写 hint，避免提示用户去
        ``Runtime.start()``。
        """
        try:
            return asyncio.get_running_loop()
        except RuntimeError as e:
            raise InvalidStateError(
                f"async dispatch requires a running asyncio event loop: {e}",
                hint=(
                    " Call this from async code (`async def` + `await`) "
                    "or run it via `asyncio.run(...)`."
                ),
            ) from e

    def _dispatch_ask_async(self, name: str, request: Any) -> Any:
        """异步决策型 effect：返回 ``asyncio.Future``。

        与 ``_dispatch_ask`` 共用 ``_ask_chain``：有 Python handler 时把整条链
        放到 executor 执行；ask 型无 Rust 回退，无 handler 时立即 resolve 为
        ``None``。
        """
        loop = self._get_asyncio_loop()
        handlers = self._snapshot(name)
        if handlers:
            return loop.run_in_executor(
                None, lambda: self._ask_chain(handlers, name, request)
            )
        fut = loop.create_future()
        fut.set_result(None)
        return fut

    def _dispatch_perform_async(
        self,
        name: str,
        request: Any,
        *,
        handlers: list[Callable[[Any], Any]] | None = None,
    ) -> Any:
        """异步副作用型 effect：返回 ``asyncio.Future``。

        - 若 Python handler 存在，在 executor 中执行最后一个 handler。
        - 若无 Python handler 但为 Rust-backed，转发到 ``perform_async``。
        - 若无 Python handler 且非 Rust-backed，返回带 ``NotFoundError`` 的 future。

        ``handlers`` 可传入批次统一的 handler 快照，避免逐项重复取锁拷贝。
        """
        loop = self._get_asyncio_loop()
        if handlers is None:
            handlers = self._snapshot(name)
        if handlers:
            last = handlers[-1]
            return loop.run_in_executor(None, lambda: last(request))
        if self._rust_runtime is not None and name in RUST_BACKED_CAPABILITIES:
            return self._rust_runtime.perform_async(name, request)
        # 异步上下文中无法同步抛异常，包装到 future 中。
        fut = loop.create_future()
        fut.set_exception(NotFoundError(f"perform_async: capability {name!r} has no handlers"))
        return fut

    def _dispatch_perform_batch_async(
        self,
        items: list[tuple[str, Any]],
    ) -> Any:
        """异步批量副作用型 effect：返回 ``asyncio.Future``。

        当全部条目都由 Rust 数据面处理（当前仅 `Store`，且无 Python handler）时，委托
        ``_rust_runtime.perform_batch_async``：单次 Python→Rust 边界穿越 +
        Rust 侧 ``join_all`` 并发执行。否则逐条分发（Python handler 在默认
        executor 中执行，Rust-backed 走 ``perform_async``），用
        ``asyncio.gather`` 并发等待。

        单个 perform 失败不中断批量——失败项在结果列表对应位置为 ``Exception`` 实例
        （``return_exceptions=True``）。Rust 批量路径在解码阶段失败（如非法
        ``Store`` 请求）时整批回退逐条分发，非法项同样只影响自己的位置。

        Args:
            items: ``(capability_name, request)`` 元组列表。

        Returns:
            ``asyncio.Future``，await 后得到结果列表，顺序与输入一致。
        """
        loop = self._get_asyncio_loop()
        if items and self._rust_runtime is not None:
            # 一次持锁判定整批，避免每个 item 各取一次注册表锁。
            with self._lock:
                all_rust_only = all(
                    not self._layers.get(name) and name in RUST_BACKED_CAPABILITIES
                    for name, _ in items
                )
            if all_rust_only:
                try:
                    return self._rust_runtime.perform_batch_async(items)
                except Exception:
                    # Rust 绑定在任何条目执行前整批解码；解码失败时没有副作用，
                    # 回退逐条分发，让非法请求成为结果列表中的异常项，与同步
                    # 路径的隔离语义一致。
                    _logger.debug(
                        "perform_batch_async: rust batch decode failed; "
                        "falling back to per-item dispatch",
                        exc_info=True,
                    )

        async def _one(name: str, request: Any, handlers: list[Callable[[Any], Any]]) -> Any:
            try:
                return await self._dispatch_perform_async(
                    name,
                    request,
                    handlers=handlers,
                )
            except Exception as exc:
                # 逐条分发在发起阶段同步失败（如请求无法解码）时，异常进入结果
                # 列表对应位置，不中断整批。
                return exc

        # 批次内同 capability 复用一份 handler 快照：减少逐项取锁拷贝，并让
        # 整批看到一致的注册视图。
        snapshots: dict[str, list[Callable[[Any], Any]]] = {}
        for name, _ in items:
            if name not in snapshots:
                snapshots[name] = self._snapshot(name)

        async def _run_batch() -> list[Any]:
            return await asyncio.gather(
                *(_one(name, request, snapshots[name]) for name, request in items),
                return_exceptions=True,
            )

        return asyncio.ensure_future(_run_batch(), loop=loop)

    def _require_started(self) -> None:
        """确保 Runtime 已启动；未启动时抛 ``InvalidStateError``。"""
        if self._rust_runtime is None:
            raise InvalidStateError("Runtime not started")

    def _require_core(self) -> Any:
        """返回 Rust 核心句柄；未启动时抛 ``InvalidStateError``。

        core 与 runtime 视图在 ``start()`` 中一起创建、在 ``stop()`` /
        ``_rollback_start()`` 中一起置空，故二者是同一条启动状态的两种视图；
        core 是网络、存储与 workflow 查询的实际抓手，需要调用 core 方法的地方
        一律经此取用，不再各自重复 "取句柄 + 判空 + 抛错" 三行。

        不需要 core 本身、只做启动检查的调用方可直接写 ``self._require_core()``
        不绑定返回值——见 :meth:`Runtime.get_task_result` 对 traceback 持有
        局部引用的顾虑。
        """
        core = self._rust_core
        if core is None:
            raise InvalidStateError("Runtime not started")
        return core

    def _store_get(self, key: str) -> bytes | None:
        """读取持久化 Store 中的原始字节；未启动时返回 ``None``。

        存储错误原样传播：调用方需要区分"未记录"与"读失败"时，不能把读失败
        静默当作未记录。
        """
        if self._rust_runtime is None:
            return None
        raw = self._dispatch_perform("Store", StoreReq(op="get", key=key.encode()))
        return None if raw is None else bytes(raw)

    def _store_put(self, key: str, value: bytes) -> None:
        """写入持久化 Store 原始字节；未启动时抛 ``InvalidStateError``。"""
        self._require_started()
        self._dispatch_perform("Store", StoreReq(op="put", key=key.encode(), value=value))

    def _store_put_batch(self, entries: list[tuple[str, bytes]]) -> None:
        """在单个 Store 事务内写入多条记录；未启动时抛 ``InvalidStateError``。"""
        self._require_started()
        self._dispatch_perform(
            "Store",
            StoreReq(
                op="put_batch",
                entries=[(key.encode(), value) for key, value in entries],
            ),
        )

    def _store_delete(self, key: str) -> None:
        """删除持久化 Store 中的记录；未启动时抛 ``InvalidStateError``。"""
        self._require_started()
        self._dispatch_perform("Store", StoreReq(op="delete", key=key.encode()))

    def _idempotent_submit(
        self,
        key: str,
        submit: Callable[[], Future],
    ) -> Future:
        """按 ``key`` 去重提交，语义见 ``IdempotencyLedger.submit_once``。"""
        return self._idempotency.submit_once(key, submit)

    def _blob_store(self, payload: bytes) -> bytes:
        """把 payload 写入本节点内容寻址 blob store，返回 ``Ref`` 编码。"""
        from actant._internal.tasks.ref import _value_store

        return _value_store(payload, runtime=self)

    def _blob_fetch(self, ref: Any) -> bytes:
        """按 ``Ref`` 编码拉取 blob 原始字节。"""
        from actant._internal.tasks.ref import _value_fetch

        return _value_fetch(ref, runtime=self)

    def _persist_task_result(self, task_id: str, frame: bytes, ref_bytes: bytes | None) -> None:
        """持久化成功任务的终态；未 start 时跳过（无 Store 可写）。"""
        store = self._terminal
        if store is not None:
            store.put_task_result(task_id, frame, ref_bytes)

    def _persist_task_failure(
        self,
        task_id: str,
        state: str,
        error_text: str,
        exc: BaseException | None = None,
    ) -> None:
        """持久化失败/取消/跳过终态；未 start 时跳过（无 Store 可写）。"""
        store = self._terminal
        if store is not None:
            store.put_task_failure(task_id, state, error_text, exc=exc)

    def _persist_flow_result(self, workflow_id: str, result: Any) -> None:
        """持久化 workflow 返回值；未 start 时跳过（无 Store 可写）。"""
        store = self._terminal
        if store is not None:
            store.put_flow_result(workflow_id, result)
