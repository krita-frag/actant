"""任务序列化 / 执行 / 事件广播辅助函数。

依赖 ``context``（``get_task_context``），不依赖 ``Future`` / ``Task``，
避免循环导入。
"""

from __future__ import annotations

import asyncio
import logging
import struct
import threading
import time
import traceback
from collections.abc import Callable
from typing import Any, Literal, cast

import cloudpickle

from actant._internal.dispatch import cancel_pending_loop_tasks, is_async_fn
from actant._internal.tasks import frame
from actant._internal.tasks.context import get_task_context
from actant.actant import _protocol_limits
from actant.capabilities import TASK_LIFECYCLE, TaskEvent
from actant.exceptions import (
    ActantError,
    PayloadTooLargeError,
    SerializationError,
    TaskCancelledError,
)

CallbackErrorPolicy = Literal["log", "raise", "collect"]

_logger = logging.getLogger("actant.tasks")


# ---------------------------------------------------------------------------
# 事件 batching：按时间窗口或数量阈值批量派发 TaskLifecycle 事件。
# 设计动机、阈值与错误策略见 docs/guide/tasks.md 的「生命周期事件批处理」。
# ---------------------------------------------------------------------------

# close() 时 join 后台 flush 线程的超时时间（秒）。
# 暴露为模块常量便于测试覆盖超时分支（避免每次测试等待 5s）。
_EVENT_BATCHER_CLOSE_JOIN_TIMEOUT: float = 5.0

# 事件批处理的默认时间窗口（毫秒）。
#
# 1ms 窗口在高频事件下每批只有一两条，拿不到批处理收益，却固定付出约
# 1000 次/秒的线程唤醒与 buffer 锁竞争；25ms 仍远低于人眼可感知的延迟上界，
# 同时让「100 条阈值」只在真正的高吞吐场景才触发。
_DEFAULT_EVENT_FLUSH_INTERVAL_MS = 25

# 事件批处理缓冲上限（条数）。lifecycle 是**可丢**的观测通道（见 Runtime.health
# 文档）；用户 handler 慢或阻塞时，生产者不得因此无界堆积。超限丢最旧事件并
# 计数，保留最近状态。
_DEFAULT_EVENT_BUFFER_LIMIT = 10_000

# Dispatch 载荷版本字节（与 `actant/_internal/tasks/worker.py` 保持一致）。
# v2：控制元数据内联为紧凑二进制头部，载荷仅序列化 (func, args, kwargs)。
_PAYLOAD_VERSION = 0x02

#: v2 头部固定前缀（小端）：version u8 + retries u32 + retry_delay_ms u32 +
#: task_id_len u16。worker 侧解析与 `_peek_task_id` 共用同一结构，避免偏移漂移。
V2_HEADER_STRUCT = struct.Struct("<BIIH")
V2_TASK_ID_LEN_OFFSET = V2_HEADER_STRUCT.size - 2
V2_TASK_ID_OFFSET = V2_HEADER_STRUCT.size

# worker 帧协议上限。超限只可能是长度字段被腐蚀或载荷失控膨胀；
# 提交侧与 worker 读帧侧共用此上限。数值由 Rust `frames::MAX_FRAME_BYTES`
# 单点导出（`_protocol_limits`），避免两侧硬编码漂移。
MAX_FRAME_BYTES = int(_protocol_limits()["max_frame_bytes"])

#: 成功帧标志位。worker 组装结果帧沿用此导入路径；其余帧编解码直接
#: 从 ``frame`` 导入（该模块是唯一实现）。
RESULT_FLAG_SUCCESS = frame.RESULT_FLAG_SUCCESS


#: 独立任务重试的退避参数，与 Rust ``RetryPolicy::default()`` 保持一致。
#: flow 节点走 orchestrator 的 RetryPolicy；这里让 worker 内重试使用同一曲线，
#: 避免同一 ``@task(retries=..., retry_delay_ms=...)`` 在 flow 内外行为不同。
RETRY_BACKOFF_MULTIPLIER = 2.0
RETRY_MAX_DELAY_MS = 60_000


def _retry_delay_ms(base_ms: int, retry_index: int) -> int:
    """第 ``retry_index`` 次重试的延迟（与 Rust ``retry_delay_ms`` 同公式）。"""
    if base_ms <= 0:
        return 0
    # 指数上限防止 2.0 ** 超大 retry_index 变成 inf 后 int() 抛 OverflowError；
    # Rust 侧用 `as u64` 的饱和转换，这里用等价的提前钳制。
    factor = max(1.0, RETRY_BACKOFF_MULTIPLIER) ** min(retry_index, 62)
    delay = int(base_ms * factor)
    return min(delay, RETRY_MAX_DELAY_MS) if RETRY_MAX_DELAY_MS > 0 else delay


class _EventTaskGrouper:
    """累积 TaskLifecycle 事件并按窗口/阈值批量派发。

    线程安全：内部 lock 保护 buffer。后台线程按 ``flush_interval_ms`` 周期
    触发 flush；调用方也可显式调用 ``flush()`` 强制立即派发。

    派发策略：每次 flush 将 buffer 中所有事件顺序 emit 到 ``TaskLifecycle``
    capability。单条渲染失败记 WARNING 后继续下一条，且不回灌该事件——回灌会
    让后台线程对每个持续失败的渲染器无限重试。
    """

    def __init__(
        self,
        *,
        render: Callable[[str, str, str, dict[str, Any]], None],
        flush_interval_ms: int = _DEFAULT_EVENT_FLUSH_INTERVAL_MS,
        flush_threshold: int = 100,
        max_buffer_size: int = _DEFAULT_EVENT_BUFFER_LIMIT,
    ) -> None:
        if flush_interval_ms < 0:
            raise ValueError(f"flush_interval_ms must be >= 0, got {flush_interval_ms}")
        if flush_threshold < 1:
            raise ValueError(f"flush_threshold must be >= 1, got {flush_threshold}")
        if max_buffer_size < 1:
            raise ValueError(f"max_buffer_size must be >= 1, got {max_buffer_size}")
        self._max_buffer_size = max_buffer_size
        self._dropped = 0
        self._flush_interval = flush_interval_ms / 1000.0
        self._flush_threshold = flush_threshold
        # 事件渲染器：``(kind, task_id, workflow_id, kwargs)``。flush 发生在后台
        # 线程，渲染器负责把事件绑定到正确的运行时上下文后 emit。必填：唯一生产
        # 调用方 ``Runtime.start`` 总是传 ``_publish_task_event``，默认值只服务于
        # 测试，反而让「未传 = 走另一条 emit 路径」成为隐式分支。
        self._render = render
        # (kind, task_id, workflow_id, kwargs) 四元组列表。
        self._buffer: list[tuple[str, str, str, dict[str, Any]]] = []
        self._lock = threading.Lock()
        # 串行化「取批 + 派发」：只保护 buffer 的 `_lock` 覆盖不到派发，
        # 两个 flush 并发时后取走的批次可能先 emit，订阅者看到的事件顺序
        # 与入队顺序相反。用 RLock 而非 Lock：渲染器里若回调本对象
        # （例如 handler 里又提交任务触发 flush），同线程重入不会死锁。
        self._flush_lock = threading.RLock()
        self._closed = False
        # 后台 flush 线程：周期性触发 flush，避免低吞吐场景下事件滞留。
        # 仅在 flush_interval > 0 时启动；interval=0 表示仅按 threshold flush。
        self._flush_thread: threading.Thread | None = None
        # 后台线程的"有活干 / 该退出"信号：add() 达到阈值与 close() 都置位，
        # 线程醒来后先清位、再判断是否已关闭，避免信号残留导致忙等。
        self._flush_request = threading.Event()
        if self._flush_interval > 0:
            self._flush_thread = threading.Thread(
                target=self._flush_loop,
                name="actant-event-batcher",
                daemon=True,
            )
            self._flush_thread.start()

    def _flush_loop(self) -> None:
        """后台线程：周期到期或收到阈值 flush 请求时派发缓冲。"""
        while True:
            # 用 wait 而非 sleep：阈值 flush 请求与 close() 都能立即唤醒。
            self._flush_request.wait(timeout=self._flush_interval)
            self._flush_request.clear()
            if self._closed:
                return
            try:
                self.flush()
            except Exception:
                _logger.debug(
                    "EventTaskGrouper: background flush raised",
                    exc_info=True,
                )

    def add(
        self,
        kind: str,
        task_id: str,
        workflow_id: str,
        **kwargs: Any,
    ) -> None:
        """添加一个事件到 buffer；达到 threshold 时请求后台线程 flush。

        有后台线程时只置位信号，不把 N 个订阅者回调搬到提交路径上；没有后台
        线程（``flush_interval_ms=0``）时退回同步 flush，否则事件永远不会派发。
        """
        do_flush = False
        with self._lock:
            if self._closed:
                # close 置位与 Runtime 收尾之间到达的事件同样计入丢弃（与溢出
                # 路径同一计数），保持"可丢但可观测"。
                self._dropped += 1
                return
            self._buffer.append((kind, task_id, workflow_id, kwargs))
            overflow = len(self._buffer) - self._max_buffer_size
            if overflow > 0:
                # 慢 handler 下这里替代无界增长：丢最旧、保最近，与观测通道
                # “可丢”的语义一致；每累计 1000 条记一次 warning，避免日志放大。
                del self._buffer[:overflow]
                self._dropped += overflow
                if (
                    self._dropped == overflow
                    or self._dropped // 1000 != (self._dropped - overflow) // 1000
                ):
                    _logger.warning(
                        "EventTaskGrouper: buffer full; dropped %d oldest event(s) "
                        "(total %d)",
                        overflow,
                        self._dropped,
                    )
            if len(self._buffer) >= self._flush_threshold:
                do_flush = True
        if not do_flush:
            return
        if self._flush_thread is not None:
            self._flush_request.set()
            return
        try:
            self.flush()
        except Exception:
            _logger.debug(
                "EventTaskGrouper: threshold flush raised",
                exc_info=True,
            )

    def flush(self) -> None:
        """立即派发 buffer 中所有事件（跨线程保持入队顺序）。"""
        with self._flush_lock:
            self._drain_and_render()

    def _drain_and_render(self) -> None:
        """取走当前批次并逐条派发。调用方必须持有 ``_flush_lock``。"""
        with self._lock:
            if not self._buffer:
                return
            events = list(self._buffer)
            self._buffer.clear()
        # 在 `_lock` 外派发，避免 emit 期间阻塞 add()；`_flush_lock` 仍由
        # 调用方持有，使两个并发 flush 不会交错派发。
        # 渲染器负责在正确的运行时上下文中 emit（本方法可能在后台线程执行，
        # 线程局部没有 Runtime）。
        for kind, task_id, workflow_id, kwargs in events:
            try:
                self._render(kind, task_id, workflow_id, kwargs)
            except Exception:
                _logger.warning(
                    "EventTaskGrouper: emit event kind=%s task=%s failed; event dropped",
                    kind,
                    task_id,
                    exc_info=True,
                )

    def close(self) -> None:
        """关闭 batcher：停止后台线程并派发剩余事件。

        显式 join 后台 flush 线程（带 5s 超时），确保：

        - flush 线程不会在调用方返回后继续访问已释放的资源。
        - 进程正常退出路径下，所有缓冲事件已被 flush 线程处理完毕。
        - 异常场景（flush 线程卡在 emit 上）下，5s 超时避免无限阻塞调用方。

        join 之后再执行一次 ``flush()``：flush 线程退出前可能已将事件从 buffer
        取出但尚未完成 emit，此处的 flush 处理 flush 线程未来得及处理的新增事件
        （close 期间若有 add 调用会被 ``_closed`` 拒绝，但 close 前已入队的
        事件可能在 flush 线程退出与本次 flush 之间的竞争窗口中遗留）。
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
        # 唤醒 flush 线程使其看到 _closed=True 并退出。
        self._flush_request.set()
        # 显式 join：带超时防止 flush 线程卡死导致调用方永久阻塞。
        # 超时后放弃 join——daemon 线程会在主进程退出时由 OS 回收。
        if self._flush_thread is not None and self._flush_thread.is_alive():
            self._flush_thread.join(timeout=_EVENT_BATCHER_CLOSE_JOIN_TIMEOUT)
            if self._flush_thread.is_alive():
                _logger.warning(
                    "EventTaskGrouper: flush thread did not exit within %ss; "
                    "abandoning join (daemon thread will be reaped on process exit)",
                    _EVENT_BATCHER_CLOSE_JOIN_TIMEOUT,
                )
            self._flush_thread = None
        # 派发剩余事件（包括 flush 线程未处理完的）。
        #
        # 抢锁带超时：`_flush_lock` 可能仍被那个卡在 emit 上的 flush 线程持有，
        # 无界等待会让 close() 挂死——正是本方法前面放弃 join 要避免的情形。
        # 抢不到就跳过收尾派发，残余事件随进程退出丢失（与「渲染器卡死」同一
        # 降级口径）。
        if self._flush_lock.acquire(timeout=_EVENT_BATCHER_CLOSE_JOIN_TIMEOUT):
            try:
                self._drain_and_render()
            finally:
                self._flush_lock.release()
        else:
            _logger.warning(
                "EventTaskGrouper: flush lock still held by a stuck flush; "
                "skipping final flush"
            )
        if self._dropped:
            _logger.warning(
                "EventTaskGrouper: %d lifecycle event(s) dropped due to buffer limit",
                self._dropped,
            )

    @property
    def dropped(self) -> int:
        """因缓冲上限被丢弃的事件总数（观测用）。"""
        with self._lock:
            return self._dropped


# 进程级复用的 asyncio 事件循环：worker 子进程主线程首个 async 任务懒创建，
# 后续任务复用，避免每任务 new_event_loop + close 的重复开销。
_worker_reuse_loop: asyncio.AbstractEventLoop | None = None


def _get_worker_reuse_loop() -> asyncio.AbstractEventLoop:
    """返回 worker 进程级复用的 asyncio 事件循环（懒创建）。"""
    global _worker_reuse_loop
    if _worker_reuse_loop is None:
        _worker_reuse_loop = asyncio.new_event_loop()
    return _worker_reuse_loop


def _run_coro(coro: Any) -> Any:
    """在 worker 子进程主线程执行 coroutine，返回结果或向上抛出异常。

    复用懒创建的进程级 loop，省掉每任务的 ``new_event_loop`` + ``close``；
    worker 是单线程解释器，复用是安全的。执行后调用
    ``cancel_pending_loop_tasks`` 清掉宿主协程遗留的后台任务，避免污染下一次
    复用。

    Args:
        coro: 已创建的 coroutine 对象（如 ``async_func(*args)`` 的返回值）。

    Returns:
        coroutine 的 return 值。

    Raises:
        coroutine 内部抛出的任何异常原样向上传播。
    """
    loop = _get_worker_reuse_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        cancel_pending_loop_tasks(loop)


def _execute_with_cancellation(
    func: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    """在 worker 子进程主线程同步执行 ``func``，仅承担协作取消检查。

    硬超时由 Rust 进程池对 worker 子进程强杀实施（``effective_timeout``），
    Python 侧不做任何超时。本函数职责是协作取消检查点：
      1. 执行前检查取消标志，已取消则立即抛 ``TaskCancelledError``；
      2. 执行后再次检查，若期间收到取消则丢弃结果并抛 ``TaskCancelledError``。

    ``async def`` 函数复用懒创建的进程级 event loop（``_get_worker_reuse_loop``）
    在当前 worker 主线程执行；loop 不关闭，执行后由 ``_cancel_pending_loop_tasks``
    清理遗留 pending 任务。

    Args:
        func: 待执行的业务函数（已反序列化）。可以是普通函数或 ``async def``。
        args: 位置参数。
        kwargs: 关键字参数。

    Returns:
        ``func`` 的返回值（对于 ``async def``，是 coroutine 的 return 值，
        而非 coroutine 对象本身）。

    Raises:
        TaskCancelledError: 执行前或执行后检测到取消标志。
        Exception: ``func`` 自身抛出的任何异常原样向上传播。
    """
    ctx = get_task_context()
    if ctx is not None and ctx.is_cancelled():
        raise TaskCancelledError(f"task {ctx.task_id!r} was cancelled before start")
    if is_async_fn(func):
        # async def 函数：复用进程级 event loop 在当前 worker 主线程执行（见
        # _run_coro）；loop 不关闭、本函数不做超时，硬超时由 Rust 进程池强杀实施。
        coro = func(*args, **kwargs)
        result = _run_coro(coro)
    else:
        result = func(*args, **kwargs)
    if ctx is not None and ctx.is_cancelled():
        raise TaskCancelledError(f"task {ctx.task_id!r} was cancelled during execution")
    return result


def _interruptible_sleep(
    duration: float,
    cancel_token: Any,
    *,
    interval: float = 0.05,
) -> None:
    """可中断的 sleep：在 duration 期间分段轮询 cancel_token。

    若 ``cancel_token`` 报告已取消，立即返回，使调用方能在下次循环顶部
    的取消检查点退出。避免重试延迟期间无法响应取消请求。

    Args:
        duration: 总睡眠时长（秒）。
        cancel_token: 拥有 ``is_cancelled() -> bool`` 方法的取消令牌。
        interval: 轮询间隔（秒），默认 50ms。
    """
    if duration <= 0:
        return
    deadline = time.monotonic() + duration
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        if cancel_token is not None and cancel_token.is_cancelled():
            return
        time.sleep(min(interval, remaining))


def _execute_with_retries(
    func: Any,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    retries: int,
    retry_delay_ms: int,
    task_id: str,
    cancel_token: Any,
) -> tuple[bool, Any]:
    """执行任务函数并处理重试/取消。

    重试循环：每次尝试前检查取消，调用 ``_execute_with_cancellation`` 执行函数。
    失败时若仍有重试次数，则等待可中断的指数退避（基值 ``retry_delay_ms``，
    与 Rust ``RetryPolicy`` 默认倍率/上限一致）后重试；否则返回异常对象。
    成功时返回结果对象。

    不发布任何 TaskLifecycle 事件：本函数运行在 worker 子进程，子进程独立于
    父 runtime，事件由父进程侧在结果回调与重试裁决处发布（见
    ``Runtime._on_task_result`` / ``_prepare_failed``）。

    执行位置：worker 子进程主线程（``actant._internal.tasks.worker`` 的唯一执行路径）。

    Returns:
        ``(success, payload)`` 元组：
        - 成功：``(True, result_obj)`` —— result_obj 是任务返回值（未序列化）。
        - 失败：``(False, exc_obj)`` —— exc_obj 是异常对象（已通过
          ``_ensure_picklable`` 处理，确保可序列化）。

        调用方负责序列化（``cloudpickle.dumps``）以跨 Rust 边界传递。
    """
    attempt = 0
    while True:
        # 协作式取消检查
        if cancel_token.is_cancelled():
            cancel_exc = TaskCancelledError(f"task {task_id!r} was cancelled")
            return False, _ensure_picklable(cancel_exc)
        try:
            result = _execute_with_cancellation(func, args, kwargs)
        except TaskCancelledError as exc:
            _logger.warning("task %s: cancelled", task_id)
            return False, _ensure_picklable(exc)
        except Exception as exc:
            if attempt < retries:
                _logger.warning(
                    "task %s: attempt %d failed (%s: %s), retrying",
                    task_id,
                    attempt,
                    type(exc).__name__,
                    exc,
                )
                delay_ms = _retry_delay_ms(retry_delay_ms, attempt)
                if delay_ms > 0:
                    # 可中断的重试延迟：分段轮询 cancel_token，
                    # 避免重试延迟期间无法响应取消请求。
                    _interruptible_sleep(
                        delay_ms / 1000,
                        cancel_token,
                        interval=0.05,
                    )
                attempt += 1
                continue
            _logger.error(
                "task %s: failed after %d attempt(s)", task_id, attempt + 1, exc_info=True
            )
            return False, _ensure_picklable(_attach_worker_traceback(exc))
        return True, result


#: 带上游输入的派发正文版本字节。
#:
#: 与 Rust 侧 ``actant_common::common::payload::INPUTS_FRAME_VERSION`` 是同一
#: 契约：有数据依赖时，内核在宿主载荷前加
#: ``[0x03][count(u32 LE)][len(u32 LE) + bytes]...``。没有输入时首字节仍是
#: envelope 自己的版本，字节完全不变。
INPUTS_FRAME_VERSION = 0x03

_INPUTS_HEADER = struct.Struct("<BI")


def _split_inputs(payload: bytes) -> tuple[list[bytes], bytes]:
    """剥掉上游结果前缀，返回 ``(inputs, envelope)``。

    没有前缀时返回 ``([], payload)``——绝大多数任务走这条分支，只多一次
    首字节比较。前缀里的每段都是"上游任务结果帧"原始字节
    （``[1B 成功标志][cloudpickle(payload)]``），下标即
    ``DagNode::inputs`` 的顺序。
    """
    if not payload or payload[0] != INPUTS_FRAME_VERSION:
        return [], payload
    if len(payload) < _INPUTS_HEADER.size:
        raise ValueError("dispatch payload truncated in inputs header")
    _, count = _INPUTS_HEADER.unpack_from(payload)
    offset = _INPUTS_HEADER.size
    inputs: list[bytes] = []
    for index in range(count):
        if offset + 4 > len(payload):
            raise ValueError(f"dispatch payload truncated before input {index}")
        (length,) = struct.unpack_from("<I", payload, offset)
        offset += 4
        if offset + length > len(payload):
            raise ValueError(f"dispatch input {index} overruns payload")
        inputs.append(payload[offset : offset + length])
        offset += length
    return inputs, payload[offset:]


def _build_v2_envelope(
    func: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    options: dict[str, Any],
    task_id: str,
) -> bytes:
    """构建 v2 Dispatch 正文：紧凑控制头部 + ``cloudpickle(func, args, kwargs)``。

    头部布局（小端，与 ``actant/_internal/tasks/worker.py::_parse_dispatch_payload`` 一致）：:

        u8   version   = ``_PAYLOAD_VERSION`` (0x02)
        u32  retries
        u32  retry_delay_ms
        u16  task_id_len ; N 字节 task_id (utf-8)
        u16  workflow_id_len ; N 字节 workflow_id (utf-8)
        其余 = ``cloudpickle(func, args, kwargs)``

    把控制元数据迁出 cloudpickle 载荷：worker 侧用 ``struct`` 单遍解析头部，只需对
    ``(func,args,kwargs)`` 反序列化，省去每任务 ``options`` dict 的编解码与字典构造。
    ``timeout_ms`` 为死参数（硬超时由 Rust 进程池强杀负责）不进入头部。
    """
    retries = int(options.get("retries", 0))
    retry_delay_ms = int(options.get("retry_delay_ms", 0))
    tid = str(options.get("task_id") or task_id).encode("utf-8")
    wid = str(options.get("workflow_id") or "").encode("utf-8")
    header = b"".join(
        [
            V2_HEADER_STRUCT.pack(_PAYLOAD_VERSION, retries, retry_delay_ms, len(tid)),
            tid,
            struct.pack("<H", len(wid)),
            wid,
        ]
    )
    triplet = cast(bytes, cloudpickle.dumps((func, args, kwargs)))
    return header + triplet


def _safe_serialize(
    func: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    options: dict[str, Any],
    *,
    task_id: str,
) -> bytes:
    """序列化任务 payload，失败时定位不可序列化的参数。

    cloudpickle 失败时原始错误消息（如 ``"can't pickle _thread.lock object"``）
    不指明是哪个参数。此函数逐个尝试序列化 func/各 args/各 kwargs values，
    在错误消息中包含参数索引/名称与 repr，帮助用户定位问题。

    返回 v2 envelope：``(_build_v2_envelope)``。控制元数据（retries/retry_delay_ms/
    task_id/workflow_id）内联为紧凑头部，仅 ``(func,args,kwargs)`` 走 cloudpickle。

    envelope 超过 ``MAX_FRAME_BYTES``（worker 帧协议上限）时抛 ``PayloadTooLargeError``：
    超限载荷会被 worker 以协议损坏拒绝并触发无意义的 crash-failover 重试，在提交侧
    快速失败并指明上限更可诊断。大载荷应自行经 ``Ref``/``ValueStore`` 值引用传递，
    而不是整体内联进任务参数。
    """
    try:
        envelope = _build_v2_envelope(func, args, kwargs, options, task_id)
    except Exception as overall:
        # 整体失败：逐个定位不可序列化的项。捕获面取全量 Exception——
        # cloudpickle 可抛 PicklingError 等非 TypeError 子类，窄捕获会让
        # 诊断分支漏接、原始堆栈直接穿透。此处不吞错：诊断后统一转
        # SerializationError 并 `from overall` 保链。
        bad: list[str] = []
        try:
            cloudpickle.dumps(func)
        except Exception as e:
            bad.append(f"func {func!r}: {e}")
        for i, a in enumerate(args):
            try:
                cloudpickle.dumps(a)
            except Exception as e:
                bad.append(f"args[{i}]={a!r}: {e}")
        for k, v in kwargs.items():
            try:
                cloudpickle.dumps(v)
            except Exception as e:
                bad.append(f"kwargs[{k!r}]={v!r}: {e}")
        detail = "; ".join(bad) if bad else f"unknown component: {overall}"
        raise SerializationError(
            f"task {task_id!r}: cannot serialize payload. Unserializable components: {detail}"
        ) from overall
    if len(envelope) > MAX_FRAME_BYTES:
        raise PayloadTooLargeError(
            len(envelope),
            MAX_FRAME_BYTES,
            task_id=task_id,
        )
    return envelope


def _attach_worker_traceback(exc: BaseException) -> BaseException:
    """把 worker 侧调用栈并入异常，跨进程回传给提交方。

    异常对象跨进程只带类型与 ``args``——traceback 不可 pickle，父进程重建后
    只剩 ``raise`` 处的一帧，任务函数里的栈等于丢失（且父进程没装 tracing 时
    worker stderr 也不可见）。这里在失败终态把栈以文本形式带上：

    - 单字符串参数的异常（绝大多数）：追加进消息——``str(exc)``、持久化的
      失败记录、``TaskLifecycle`` 的 error 都能直接看到；
    - 多参数异常（如 ``OSError(errno, strerror)``）：用 ``add_note`` 附注，
      避免改写 ``args`` 破坏 ``errno`` / ``filename`` 的语义（3.10 没有
      ``add_note``，退回追加一个参数）。

    类型保持不变：``except ValueError`` 之类的捕获语义不受影响。
    """
    try:
        stack = "".join(traceback.format_tb(exc.__traceback__))
    except Exception:  # 栈格式化本身失败时不影响结果回传
        return exc
    if not stack:
        return exc
    note = f"--- worker traceback ---\n{stack}"
    try:
        if len(exc.args) == 1 and isinstance(exc.args[0], str):
            exc.args = (f"{exc.args[0]}\n\n{note}",)
        elif hasattr(exc, "add_note"):
            exc.add_note(note)
        else:
            exc.args = (*exc.args, note)
    except Exception:  # 只读异常等极端情形：放弃附加，不让诊断影响结果
        return exc
    return exc


def _ensure_picklable(exc: BaseException) -> BaseException:
    """确保异常可序列化，不可序列化时退化为携带类型与消息的 ``RuntimeError``。

    返回异常**对象**（不是字节）：``_execute_with_retries`` 以
    ``(False, exc_obj)`` 返回，由调用方统一 ``cloudpickle.dumps`` 跨 Rust 边界。
    """
    try:
        cloudpickle.dumps(exc)
        return exc
    except Exception:
        return RuntimeError(f"{type(exc).__name__}: {exc}")


def _invoke_callback(
    fn: Callable[..., Any],
    *args: Any,
    label: str,
    policy: CallbackErrorPolicy = "log",
) -> Exception | None:
    """统一调用用户回调，按 ``policy`` 处理异常。

    - ``log``（默认）：记录 warning 并返回异常，不向上抛出。
    - ``raise``：立即向上抛出异常。
    - ``collect``：记录并返回异常，由调用方决定是否聚合抛出。

    返回捕获到的异常（若有）。
    """
    try:
        fn(*args)
    except Exception as e:
        if policy == "raise":
            raise
        _logger.warning("callback %s raised", label, exc_info=True)
        if policy == "collect":
            return e
    return None


def _invoke_callbacks(
    callbacks: list[Callable[..., Any]],
    *args: Any,
    label: str,
    policy: CallbackErrorPolicy = "log",
) -> list[Exception]:
    """批量调用回调，按 ``policy`` 收集/处理异常。

    ``collect`` 策略下收集所有异常并返回；``raise`` 策略下遇到首个异常即抛出；
    ``log`` 策略下记录并继续执行后续回调。
    """
    errors: list[Exception] = []
    for fn in callbacks:
        caught = _invoke_callback(
            fn, *args, label=f"{label}/{getattr(fn, '__name__', fn)}", policy=policy
        )
        if caught is not None:
            errors.append(caught)
    if policy == "collect" and errors:
        # ``from errors[0]`` 保留首个失败的异常链，便于 traceback 排因。
        raise ActantError(
            f"{label}: {len(errors)} callback(s) failed; first: {errors[0]!r}"
        ) from errors[0]
    return errors


def _emit_capability_event(
    capability: str,
    event_factory: Callable[[], Any],
    *,
    label: str,
    on_error: CallbackErrorPolicy = "log",
) -> Exception | None:
    """广播 lifecycle 事件的**唯一**策略实现（log / raise / collect）。

    ``_emit_task_event``（TaskLifecycle）与 flow 侧 ``_safe_emit``
    （WorkflowLifecycle）的公共底座：两者只在 capability、事件构造与日志文案
    上不同，错误策略行为必须一致——各写一份必然漂移。

    Args:
        capability: 目标 capability 名称（如 ``"TaskLifecycle"``）。
        event_factory: 无参构造事件对象的可调用；延迟构造使 ``raise`` 策略下
            事件对象只在真正 emit 时创建。
        label: 日志文案中的场景标签（如 ``"task t1: TaskLifecycle emit (failed)"``）。
        on_error: ``log``（默认）仅记录 warning；``raise`` 立即抛出；
            ``collect`` 记录并返回异常。

    Returns:
        捕获到的异常（仅当 ``on_error="collect"`` 时）。
    """
    # effects 模块模块级依赖 actant._internal.runtime，而 runtime 模块级导入
    # 本模块——此处必须保持延迟导入以打破 helpers→effects→runtime→helpers 环。
    from actant.effects import emit as _emit

    try:
        _emit(capability, event_factory())
    except Exception as e:
        if on_error == "raise":
            raise
        _logger.warning("%s: emit to %s failed", label, capability, exc_info=True)
        if on_error == "collect":
            return e
    return None


def _emit_task_event(
    kind: str,
    task_id: str,
    workflow_id: str,
    *,
    attempt: int = 0,
    next_attempt: int = 0,
    error: str = "",
    on_error: CallbackErrorPolicy = "log",
) -> Exception | None:
    """广播 ``TaskLifecycle`` 事件，失败时按 ``on_error`` 策略处理。

    generic handler 在工作线程中执行，``emit`` 需要活跃 Runtime——
    ``Runtime._publish_task_event`` 在持有上下文的线程上调用本函数。
    若 Runtime 未注册 ``TaskLifecycle`` handler，emit 静默 no-op
    （``_dispatch_emit`` 是纯 Python 回调链，没有 Rust 回退）。``@task(silent=True)`` 的
    事件抑制由 ``Runtime._emit_lifecycle`` 在结果回调中执行，不在本函数。

    Args:
        on_error: ``log``（默认）仅记录 warning；``raise`` 立即抛出；
            ``collect`` 记录并返回异常。

    Returns:
        捕获到的异常（仅当 ``on_error="collect"`` 时）。
    """
    return _emit_capability_event(
        TASK_LIFECYCLE,
        lambda: TaskEvent(
            kind=cast(Any, kind),
            task_id=task_id,
            workflow_id=workflow_id,
            attempt=attempt,
            next_attempt=next_attempt,
            error=error,
        ),
        label=f"task {task_id}: TaskLifecycle emit ({kind})",
        on_error=on_error,
    )




# 说明：本模块全部为 ``_`` 前缀私有实现，刻意不定义 ``__all__``——
# 命名空间净零冻结（scripts/api_surface.py）只登记公开面，私有名经
# 显式导入使用，无需公开契约。
