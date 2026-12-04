"""worker 子进程循环（进程池执行后端）。

入口：``python -m actant._internal.tasks.worker``。由 Rust `ProcessTaskDispatcher`
通过长度前缀二进制帧 IPC 驱动；子进程是纯 Python 解释器，不持有 Rust 核心，
职责收敛为「读帧 → 反序列化 → 执行 → 回传结果」。

帧协议、指标 / 日志边带与取消模型见 ``docs/architecture/worker-model.md``。
"""

from __future__ import annotations

import contextlib
import io
import logging
import os
import queue
import struct
import sys
import threading
import time
from typing import Any

import cloudpickle

from actant._internal.tasks.context import _DispatchTaskContext, _task_context_scope
from actant._internal.tasks.frame import format_error_text, make_failure_frame
from actant._internal.tasks.helpers import (
    _PAYLOAD_VERSION,
    MAX_FRAME_BYTES,
    RESULT_FLAG_SUCCESS,
    V2_HEADER_STRUCT,
    V2_TASK_ID_LEN_OFFSET,
    V2_TASK_ID_OFFSET,
    _ensure_picklable,
    _execute_with_retries,
    _split_inputs,
)
from actant._internal.tasks.ref import _resolve_ref_arg
from actant.exceptions import TaskCancelledError

# 帧类型常量（与 Rust `ProcessTaskDispatcher` 保持一致）。
FRAME_DISPATCH = 0x01
FRAME_CANCEL = 0x02
# 结果帧按终态再分三种：内核据此直接定终态，不反序列化也能区分成功/失败/取消。
# 必须与 Cancel 区分：同一字节靠方向区分时，任何一侧误写/回显都会把 Cancel
# 当 Result 解析。
FRAME_RESULT = 0x04
FRAME_RESULT_FAILED = 0x05
FRAME_RESULT_CANCELLED = 0x06

# 帧头 = 4 字节小端长度 + 1 字节类型。
_FRAME_HEADER = struct.Struct("<IB")

# 帧长度上限（帧头长度字段为 u32，理论最大 4GiB-1）。Rust 端
# ``ProcessTaskDispatcher::read_frame`` 与 ``write_frame`` 都以同一个 256MB 为界；
# 此处与提交侧 `_safe_serialize` 共用 `MAX_FRAME_BYTES`，三处必须一致。


# 预分配的头缓冲（worker 主线程串行使用，读写循环共用）。
_HEADER_BUF = bytearray(_FRAME_HEADER.size)
_HEADER_MV = memoryview(_HEADER_BUF)


def _read_frame(stream: Any) -> bytes | None:
    """从 stdio 读一帧（``[4B 长度][1B 类型][正文]``）。到达 EOF 返回 ``None``。

    使用 ``readinto`` + ``memoryview``，避免 ``stream.read(n)`` 为每帧分配一个
    新 ``bytes`` 对象做 header、也省掉 `_read_exact` 的 chunk list + 最终 join
    拼接复制。正文大小 < 64KB 时走同一块栈上 ``bytearray``，否则按需重新分配。
    """
    n = _read_into(stream, _HEADER_MV)
    if n == 0:
        return None
    if n != _FRAME_HEADER.size:
        raise EOFError("truncated frame header")
    length, msg_type = _FRAME_HEADER.unpack(_HEADER_BUF)
    if length < 1:
        raise ValueError(f"invalid frame length: {length}")
    if length > MAX_FRAME_BYTES:
        # 长度字段超限 = 协议损坏（见 MAX_FRAME_BYTES 注释），按损坏帧处理：
        # 异常交由 _reader_loop 记 stderr 日志并置 shutdown_event 退出。
        raise ValueError(
            f"frame length {length} exceeds protocol limit {MAX_FRAME_BYTES}"
        )
    body = _read_exact(stream, length - 1)
    return bytes([msg_type]) + body


def _read_into(stream: Any, mv: memoryview) -> int:
    """填满 ``mv``，返回实际读入字节数（EOF = 0，截断 = EOFError）。

    与 ``_read_exact`` 不同：对固定小容量缓冲（如 frame header）按 memoryview 切片
    复用，避免每次都 ``read`` 产生一次性小 bytes 对象。
    """
    remaining = len(mv)
    while remaining:
        got = stream.readinto(mv[-remaining:])
        if got == 0:
            break
        remaining -= got
    return len(mv) - remaining


def _read_exact(stream: Any, n: int) -> bytes:
    """从流中读取精确 ``n`` 字节，用 ``bytearray`` + ``readinto`` 单次分配。

    单次 ``bytearray(n)`` 分配后循环 ``readinto``：避免按 chunk 逐个产生中间
    bytes 再 ``b''.join``（每 chunk 一次分配 + 末尾一次 memcpy）。对常见小载荷
    （< 4KB 任务元数据与结果）无额外分配。
    """
    buf = bytearray(n)
    mv = memoryview(buf)
    got_total = 0
    while got_total < n:
        got = stream.readinto(mv[got_total:])
        if not got:
            raise EOFError("unexpected EOF while reading frame body")
        got_total += got
    return bytes(buf)


class _WriteVError(OSError):
    """``os.writev`` 失败，携带失败前经 syscall 已写出的字节总数。

    ``written == 0``：未写出任何字节，调用方整体重写安全；
    ``written > 0``：已有部分字节进入 pipe，重写会重复这些字节腐蚀帧流，
    调用方必须放弃重写、直接上抛。
    """

    def __init__(self, written: int, reason: BaseException) -> None:
        super().__init__(f"writev failed after writing {written} byte(s): {reason!r}")
        self.written = written
        self.reason = reason


def _writev_all(fileno: int, *bufs: bytes) -> None:
    """把多个 buffer 全部写入 ``fileno``，处理 ``os.writev`` 的短写。

    管道容量（默认 64KB）小于大正文时，单次 ``os.writev`` 只写入前段；循环推进
    已写入偏移直到全部落盘，保证帧字节序列完整——与 Rust ``write_vectored`` 的
    完成语义一致。小帧（≤ PIPE_BUF）仍是一次 syscall。

    写失败时抛 ``_WriteVError``（``written`` 为失败前已写出的累计字节数）。
    """
    written_total = 0
    remaining = list(bufs)
    while remaining:
        try:
            written = os.writev(fileno, remaining)
        except OSError as exc:
            raise _WriteVError(written_total, exc) from exc
        if written == 0:
            raise _WriteVError(written_total, OSError("pipe write returned 0 bytes"))
        written_total += written
        # 推进已写入偏移：先耗尽前部完整写出的 buffer，再截断首个未写完的 buffer。
        while remaining and written >= len(remaining[0]):
            written -= len(remaining[0])
            remaining.pop(0)
        if remaining and written:
            remaining[0] = remaining[0][written:]


def _write_frame(stream: Any, msg_type: int, body: bytes = b"") -> None:
    """向 stream 写一帧：``[4B 长度][1B 类型][正文]`` 连续写入。

    可用时走 ``os.writev`` 避免中间 bytes 拼接：把 ``[帧头含类型][body]`` 两段 iovec
    直接交给内核，跳过 ``bytes([msg_type]) + body`` 的分配 + memcpy，
    与 Rust dispatcher 侧的 ``write_vectored`` 对称。如果 ``os.writev`` 不可用或 stream
    不是带 fileno() 的 raw fd（测试内存流），回退到原拼接写法。
    """
    # 帧头含类型字节：``[4 字节长度][1 字节类型]``，与读端 ``_read_frame`` 一致。
    header = _FRAME_HEADER.pack(1 + len(body), msg_type)
    try:
        fileno = stream.fileno()
    except (AttributeError, OSError, io.UnsupportedOperation):
        # 内存流（BytesIO / tests）或不可转 fd → 兼容路径。
        stream.write(header + body)
        stream.flush()
        return
    try:
        _writev_all(fileno, header, body)
    except AttributeError:
        # 平台无 os.writev：未写出任何字节，拼接重写安全。
        stream.write(header + body)
        stream.flush()
        return
    except _WriteVError as exc:
        if exc.written != 0:
            # 部分字节已写出（如 pipe 断连前的短写成功）：全量重写会重复这些
            # 字节、腐蚀后续帧流，不可回退，直接上抛交由调用方按断连处理。
            raise
        # written == 0：仅此场景（典型为首次 writev 即遇 pipe 断连）回退拼接
        # 重写是安全的——未写出任何字节，重写不会产生重复帧字节。
        stream.write(header + body)
        stream.flush()
        return
    stream.flush()


# v2 Dispatch 头部固定前缀由 helpers 单点定义；其后跟随 task_id 字节、
# workflow_id_len u16、workflow_id 字节，剩余为 cloudpickle(func,args,kwargs)。


def _parse_dispatch_payload(
    body: bytes,
) -> tuple[int, int, str, str, bytes]:
    """解析 v2 Dispatch 正文，返回 ``(retries, retry_delay_ms, task_id, workflow_id, func_payload)``。

    头部布局与 ``actant/_internal/tasks/helpers.py::_build_v2_envelope`` 保持一致（小端）：:

        u8   version   = ``_PAYLOAD_VERSION`` (0x02)
        u32  retries
        u32  retry_delay_ms
        u16  task_id_len ; N 字节 task_id (utf-8)
        u16  workflow_id_len ; N 字节 workflow_id (utf-8)
        其余 = ``cloudpickle(func, args, kwargs)``

    版本字节非 ``_PAYLOAD_VERSION`` 或数据截断时抛 ``ValueError``，由调用方作
    协议损坏走防御分支（不影响协议循环）。
    """
    if len(body) < V2_HEADER_STRUCT.size:
        raise ValueError("dispatch payload too short for v2 header")
    version, retries, retry_delay_ms, tid_len = V2_HEADER_STRUCT.unpack_from(body)
    if version != _PAYLOAD_VERSION:
        raise ValueError(f"unsupported dispatch payload version: {version}")
    offset = V2_HEADER_STRUCT.size
    # 逐字段严格检查截断：切片静默截短会把残缺字节解码成错误值（如把下一字段
    # 的字节当 task_id 尾部），必须显式拒绝。
    # task_id 之后还需 workflow_id_len 的 2 字节头。
    if offset + tid_len + 2 > len(body):
        raise ValueError(
            f"truncated dispatch payload: task_id ({tid_len} bytes) overruns "
            f"body of {len(body)} bytes at offset {offset}"
        )
    task_id = body[offset : offset + tid_len].decode("utf-8")
    offset += tid_len
    wid_len = int.from_bytes(body[offset : offset + 2], "little")
    offset += 2
    if offset + wid_len > len(body):
        raise ValueError(
            f"truncated dispatch payload: workflow_id ({wid_len} bytes) overruns "
            f"body of {len(body)} bytes at offset {offset}"
        )
    workflow_id = body[offset : offset + wid_len].decode("utf-8")
    offset += wid_len
    return retries, retry_delay_ms, task_id, workflow_id, body[offset:]


# ───────────────────────── 复用序列化器 ─────────────────────────
# 前提：worker 单任务单线程（同一时刻至多执行一个任务），模块级对象无共享竞态。
_dump_buffer = io.BytesIO()
_dump_pickler = cloudpickle.Pickler(_dump_buffer)


def _reuse_pack(obj: Any) -> bytes:
    """用复用的 Pickler 序列化 ``obj`` 并返回字节（每次 dump 前清空 memo）。"""
    _dump_buffer.seek(0)
    _dump_buffer.truncate(0)
    _dump_pickler.clear_memo()
    _dump_pickler.dump(obj)
    return _dump_buffer.getvalue()


def _reuse_unpack(data: bytes) -> Any:
    """反序列化任务帧正文。

    与 pack 侧不同，unpack 不经复用缓冲：``cloudpickle.loads`` 直接从 bytes
    读取，经 BytesIO 中转会多一次 O(n) 全量拷贝（帧上限 256MB，MB 级结果
    上是纯浪费）。仅复用 Pickler 也不安全——Unpickler 跨 pickle 保留读取
    状态，复用有串扰风险。
    """
    return cloudpickle.loads(data)


# 指标边带行前缀：父进程 `drain_stderr` 据此识别行内容是从属指标而非日志。
_METRIC_LINE_PREFIX = "actant_metric: "

# stderr 由主线发射指标与读取线程打印协议错误并存，须经互斥串行化避免行交错。
_metric_lock = threading.Lock()


def _emit_metric(name: str, value_ms: int) -> None:
    """通过 stderr 单行上报一个从属计时指标（毫秒级整数直方图采样）。

    父进程通过该进程的 stdout 读取 Result 帧，stderr 专用于日志与指标边带。
    用户脚本在任务函数内对 stderr 的打印走独立 fd.write，与本行不交错——
    但为保险起见，本函数输出仍加锁，防止多次调用间行交错。
    """
    with _metric_lock:
        sys.stderr.write(f"{_METRIC_LINE_PREFIX}{name}={value_ms}\n")


def _elapsed_ms(elapsed_s: float) -> int:
    """浮点秒耗时转为毫秒整数（与 Rust 侧 `elapsed().as_millis()` 口径一致）。"""
    return int(elapsed_s * 1000)


class _CancelHolder:
    """把 stdin 读取线程的 ``Cancel`` 帧与执行线程的任务取消事件关联起来。

    - ``set_current(evt, task_id)`` 在开始执行新任务前调用，记录当前任务的
      取消事件与 task_id。
    - ``set_context(ctx)`` 在任务上下文建立后调用；``force_after_ms > 0`` 时
      由上下文启动宽限定时器，到期后执行 ``on_cancel`` 清理钩子。
    - ``cancel(task_id, force_after_ms)`` 由读取线程在收到 ``Cancel`` 帧时调用。
    - **task_id 关联**：Cancel 帧必须携带目标任务 id（Rust 侧 poller 恒写入
      派发时的 ``task.id``）。取消与上一任务已在任务边界交错时（``current``
      为 ``None``），取消帧可能属于刚结束的上一任务——按 task_id 匹配才记
      pending，不匹配（属于已结束任务）直接忽略。空 task_id 只可能来自损坏
      帧，忽略而不是兜底取消当前/下一任务。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._current: threading.Event | None = None
        self._current_task_id: str = ""
        self._context: Any = None
        self._pending_task_id: str | None = None
        self._pending_force_ms: int | None = None

    def set_current(self, evt: threading.Event, task_id: str) -> None:
        with self._lock:
            self._current = evt
            self._current_task_id = task_id
            if self._pending_task_id == task_id:
                evt.set()
            self._pending_task_id = None
            self._pending_force_ms = None

    def clear_current(self) -> None:
        with self._lock:
            self._current = None

    def set_context(self, ctx: Any) -> None:
        """登记当前任务的 ``TaskContext``；若取消先到，立即补上宽限定时器。"""
        with self._lock:
            self._context = ctx
            force_ms = self._pending_force_ms
            self._pending_force_ms = None
        if force_ms is not None:
            self._apply_context_cancel(ctx, force_ms)

    def clear_context(self, ctx: Any) -> None:
        with self._lock:
            if self._context is ctx:
                self._context = None

    def cancel(self, task_id: str, force_after_ms: int = 0) -> None:
        if not task_id:
            # Rust 侧 Cancel 帧恒携带目标任务 id；空 id 只可能来自损坏帧。
            # 不兜底取消当前/下一任务——协议损坏不应升级为误取消。
            with _metric_lock:
                print(
                    "actant worker: Cancel frame without task_id ignored",
                    file=sys.stderr,
                )
            return
        with self._lock:
            if self._current is not None:
                if task_id != self._current_task_id:
                    # 迟到的取消帧属于已结束的上一任务：不置位当前事件。
                    return
                self._current.set()
            else:
                # 任务边界：记下目标任务 id，待 set_current 匹配后置位。
                self._pending_task_id = task_id
            ctx = self._context
            if ctx is None:
                self._pending_force_ms = force_after_ms
                return
        self._apply_context_cancel(ctx, force_after_ms)

    @staticmethod
    def _apply_context_cancel(ctx: Any, force_after_ms: int) -> None:
        """把取消落地到执行进程的上下文。

        ``force_after_ms > 0`` 时只启动宽限定时器：任务在宽限内协作退出则由
        检查点立即调用清理钩子；不退出则由定时器兜底。``0`` 表示立即调用。
        """
        if force_after_ms > 0:
            ctx._start_force_timer(force_after_ms / 1000.0)
        else:
            ctx._cancel()


class _WorkerCancelToken:
    """桥接 stdio ``Cancel`` 帧到 ``_execute_with_retries`` 的协作取消检查。

    提供 ``is_cancelled()`` 以便复用现有重试 / 可中断 sleep 逻辑；取消事件一
    经触发即保持（``threading.Event``），并在 ``_DispatchTaskContext`` 首次
    检测到时传播到 ``on_cancel`` 清理钩子。
    """

    def __init__(self, event: threading.Event) -> None:
        self._event = event

    def is_cancelled(self) -> bool:
        return self._event.is_set()


# 任务日志边带行前缀：父进程 drain_stderr 据此识别行内容是任务日志。
# 行格式：actant_log: <ts_ms> <level> <task_id> <message>（message 单行）。
# 与帧类型常量同级，是跨语言契约，改名须两侧同步。
_LOG_LINE_PREFIX = "actant_log: "


def _emit_task_log(task_id: str, level: str, message: str) -> None:
    """把一条任务日志以 stderr 边带单行发出（多行文本拆行）。

    与 ``_emit_metric`` 同锁串行化，避免与读取线程的协议错误行交错。
    """
    ts_ms = int(time.time() * 1000)
    with _metric_lock:
        for line in message.splitlines() or [""]:
            sys.stderr.write(f"{_LOG_LINE_PREFIX}{ts_ms} {level} {task_id} {line}\n")


class _StdoutLogProxy:
    """``sys.stdout`` 文本层代理：write 输出转任务日志边带，其余属性透传。

    帧通道安全性的关键：帧写入使用 main() 捕获的 raw ``sys.stdout.buffer``，
    本代理只覆盖任务执行期间暴露给用户代码的文本层（print / f.write）。
    """

    def __init__(self, real: Any, task_id: str) -> None:
        self._real = real
        self._task_id = task_id
        self._buf: list[str] = []

    def write(self, text: str) -> int:
        # 无换行的写入只入缓冲、不做拼接：逐字符/逐段输出（``end=""`` 循环）
        # 若每次都 join 全部缓冲会退化为 O(n²)。
        if "\n" not in text:
            self._buf.append(text)
            return len(text)
        self._buf.append(text)
        joined = "".join(self._buf)
        self._buf = []
        *lines, rest = joined.split("\n")
        for line in lines:
            _emit_task_log(self._task_id, "STDOUT", line)
        if rest:
            self._buf.append(rest)
        return len(text)

    def flush(self) -> None:
        if self._buf:
            message = "".join(self._buf)
            self._buf = []
            if message:
                _emit_task_log(self._task_id, "STDOUT", message)
        with contextlib.suppress(Exception):
            self._real.flush()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


class _EdgeHandler(logging.Handler):
    """root logger handler：把任务日志写成 stderr 边带行（带 task_id）。"""

    def __init__(self, task_id: str) -> None:
        super().__init__()
        self._task_id = task_id

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = self.format(record)
        except Exception:
            message = record.getMessage()
        _emit_task_log(self._task_id, record.levelname, message)


class _TaskLogScope:
    """任务执行期的日志捕获作用域：root logger handler + stdout 文本层代理。

    进入时安装、退出时恢复。worker 单任务单线程，swap/restore 无并发风险；
    handler 级别取 WARNING——INFO 级框架内部日志量在任务粒度不可控，
    用户任务自己的 logger 可显式调级（tap 通道，不做全量日志导出）。
    """

    def __init__(self, task_id: str) -> None:
        self._task_id = task_id
        self._handler: logging.Handler | None = None
        self._real_stdout: Any = None

    def __enter__(self) -> _TaskLogScope:
        handler = _EdgeHandler(self._task_id)
        handler.setLevel(logging.WARNING)
        handler.setFormatter(logging.Formatter("%(name)s: %(message)s"))
        root = logging.getLogger()
        root.addHandler(handler)
        self._handler = handler
        self._real_stdout = sys.stdout
        sys.stdout = _StdoutLogProxy(sys.stdout, self._task_id)
        return self

    def __exit__(self, *exc: Any) -> None:
        # 先 flush 再换回真实 stdout：任务末尾没有换行的输出（``print(end="")``）
        # 还留在代理缓冲里，直接恢复引用会让这段输出静默丢失。
        current = sys.stdout
        if isinstance(current, _StdoutLogProxy):
            current.flush()
        sys.stdout = self._real_stdout
        if self._handler is not None:
            logging.getLogger().removeHandler(self._handler)


def _peek_task_id(payload: bytes) -> str:
    """从 v2 Dispatch 载荷头部提取 task_id（仅取消关联用）。

    布局见 ``helpers._build_v2_envelope``；偏移量由 ``helpers`` 的
    ``V2_TASK_ID_LEN_OFFSET`` / ``V2_TASK_ID_OFFSET`` 单点定义，与
    ``_parse_dispatch_payload`` 共用同一结构。解析失败返回空串。
    """
    try:
        _inputs, payload = _split_inputs(payload)
        if len(payload) < V2_TASK_ID_OFFSET or payload[0] != _PAYLOAD_VERSION:
            return ""
        tid_len = int.from_bytes(
            payload[V2_TASK_ID_LEN_OFFSET:V2_TASK_ID_OFFSET], "little"
        )
        end = V2_TASK_ID_OFFSET + tid_len
        if tid_len == 0 or len(payload) < end:
            return ""
        return payload[V2_TASK_ID_OFFSET:end].decode("utf-8", errors="replace")
    except Exception:
        return ""


def _run_dispatch(
    payload: bytes,
    cancel_event: threading.Event,
    cancel_holder: _CancelHolder,
    task_id: str = "",
) -> tuple[int, bytes]:
    """解析 v2 任务载荷并执行，返回 ``(帧类型, 结果正文)``。

    Rust 已校验载荷完整性，此处直接解析。控制元数据来自紧凑头部，函数载荷经
    ``cloudpickle`` 反序列化。帧类型区分成功/失败/取消，使内核无需反序列化
    即可判定终态；正文布局见 :func:`_pack_result`。``task_id`` 由
    main 预解析传入（取消关联用），此处重新解析出的值与其一致——不一致只出现
    在损坏帧，以内部解析为准。
    """
    try:
        # 上游结果前缀（声明式图的数据依赖）：内核在派发前把前驱结果搬进帧，
        # 这里先剥掉再按 envelope 解析。没有数据依赖时原样返回。
        inputs, envelope = _split_inputs(payload)
        retries, retry_delay_ms, task_id, workflow_id, func_payload = _parse_dispatch_payload(
            envelope
        )
        func, args, kwargs = _reuse_unpack(func_payload)
        # 解参数哨兵：`_RefArg` 是提交方父进程代取的字节，`_DeferredInput`
        # 是按下标取本帧携带的上游结果，两者同为结果帧字节。
        args = _resolve_ref_arg(args, inputs)
        kwargs = _resolve_ref_arg(kwargs, inputs)
    except Exception as exc:  # 头解析 / 反序列化失败：返回可序列化的错误
        from actant.exceptions import ActantError

        safe = _ensure_picklable(ActantError(
            f"failed to deserialize payload: {exc}", kind="serialization",
        ))
        return _pack_result(False, safe)

    # 硬超时由 Rust 进程池对 worker 子进程强杀实施，此处不传 timeout。
    token = _WorkerCancelToken(cancel_event)
    ctx = _DispatchTaskContext(task_id, workflow_id, token)
    # 生命周期事件（started/completed/failed/retried...）不在子进程发布：
    # 子进程无父 runtime 的事件通道，父进程在结果回调与重试裁决处发布。
    with _task_context_scope(ctx), _TaskLogScope(task_id):
        cancel_holder.set_context(ctx)
        t0 = time.monotonic()
        try:
            success, payload_obj = _execute_with_retries(
                func, args, kwargs, retries, retry_delay_ms,
                task_id, token,
            )
        finally:
            cancel_holder.clear_context(ctx)
            # 任务已退出：未触发的宽限定时器不再有意义，避免稍后误报。
            ctx.close()
    # 任务实际执行时段内（含重试的全部尝试）耗时上报到 stderr 边带，由父进程
    # drain_stderr 汇入 actant.tasks.handler_ms 直方图——保持进程池隔离后可观测性
    # 不丢失。指标名与 Rust 侧 METRIC_TASK_HANDLER_MS 是跨语言契约，改名须两侧同步。
    _emit_metric("task.handler_ms", _elapsed_ms(time.monotonic() - t0))
    return _pack_result(success, payload_obj)


def _pack_result(success: bool, payload_obj: Any) -> tuple[int, bytes]:
    """编码结果帧为 ``(帧类型, 正文)``。

    帧类型让内核**不反序列化**即可判定结局（成功 / 失败 / 取消），正文布局：

    - 成功：``[1B 0x01][cloudpickle(结果)]``
    - 失败/取消：``[1B 0x00][2B 文本长度][UTF-8 文本][cloudpickle(异常)]``

    失败帧自带文本摘要：Rust 侧用它填充 ``TaskCompletion.error``（跨节点回传、
    日志、工作流错误都读这一处），而内核不解析 pickle。异常载荷仍原样保留，
    提交方据此还原**同一异常类型**。
    """
    if success:
        try:
            return FRAME_RESULT, RESULT_FLAG_SUCCESS + _reuse_pack(payload_obj)
        except Exception:
            # 结果不可序列化：退化为携带类型与消息的 RuntimeError，
            # 与线程池后端 `_ensure_picklable` 的行为一致。
            payload_obj = RuntimeError(f"unserializable result: {payload_obj!r}")
        return FRAME_RESULT_FAILED, _pack_failure(payload_obj)
    frame_type = (
        FRAME_RESULT_CANCELLED
        if isinstance(payload_obj, TaskCancelledError)
        else FRAME_RESULT_FAILED
    )
    return frame_type, _pack_failure(payload_obj)


def _pack_failure(exc: BaseException) -> bytes:
    """编码失败帧正文：文本摘要 + 异常载荷（布局见 `make_failure_frame`）。"""
    try:
        body = _reuse_pack(exc)
    except Exception:
        body = _reuse_pack(RuntimeError(f"unserializable error: {exc!r}"))
    return make_failure_frame(format_error_text(exc), body)


def _parse_cancel_frame_body(body: bytes) -> tuple[int, str]:
    """解析 Cancel 帧正文，返回 ``(force_after_ms, task_id)``。

    布局（Rust ``frames::cancel_body`` 同构，由 ``dispatcher`` 组帧）：
    ``force_after_ms u32`` + ``task_id_len u16`` + task_id。body 不足 6 字节或
    task_id 为空时返回空串——调用方（``_CancelHolder.cancel``）按损坏帧忽略。
    """
    force_after_ms = int.from_bytes(body[:4], "little") if len(body) >= 4 else 0
    task_id = ""
    if len(body) >= 6:
        tid_len = int.from_bytes(body[4:6], "little")
        if tid_len and len(body) >= 6 + tid_len:
            task_id = body[6 : 6 + tid_len].decode("utf-8", errors="replace")
    return force_after_ms, task_id


def _reader_loop(
    stdin: Any,
    dispatch_queue: Any,
    cancel_holder: _CancelHolder,
    shutdown_event: threading.Event,
) -> None:
    """持续读取 stdin 的读取线程循环。处理 Dispatch / Cancel 帧。"""
    while True:
        try:
            frame = _read_frame(stdin)
        except Exception as exc:
            # 帧损坏 / EOF：worker 无法继续协议，记一行 stderr 诊断（父进程
            # drain_stderr 转发为日志）后通知主线程退出。
            with _metric_lock:
                print(f"actant worker: frame read failed: {exc}", file=sys.stderr)
            shutdown_event.set()
            dispatch_queue.put_nowait(None)
            return
        if frame is None:
            shutdown_event.set()
            dispatch_queue.put(None)
            return
        msg_type = frame[0]
        body = frame[1:]
        if msg_type == FRAME_DISPATCH:
            dispatch_queue.put(body)
        elif msg_type == FRAME_CANCEL:
            force_after_ms, task_id = _parse_cancel_frame_body(body)
            cancel_holder.cancel(task_id, force_after_ms)
        else:
            # 未知帧类型 = 协议错乱（父进程只会发送 DISPATCH / CANCEL）。
            # 静默忽略会让 worker 在失步状态下继续运行，结果帧可能与父进程
            # 期望的任务错配；按协议错误退出，由父进程走 crash failover。
            with _metric_lock:
                print(
                    f"actant worker: unknown frame type {msg_type:#04x}; "
                    "treating as protocol error",
                    file=sys.stderr,
                )
            shutdown_event.set()
            dispatch_queue.put_nowait(None)
            return


def _restore_process_state(cwd: str, env: dict[str, str]) -> None:
    """把 worker 的工作目录与环境变量恢复到进程启动时的基线。

    任务代码可能 ``os.chdir`` 或修改 ``os.environ``；不恢复会污染同一 worker
    进程里的后续任务。恢复失败只记录到 stderr（父进程转发为日志），不中断
    结果回传。
    """
    try:
        os.chdir(cwd)
    except OSError as exc:
        print(f"actant worker: failed to restore cwd {cwd!r}: {exc}", file=sys.stderr)
    for key in set(os.environ) - set(env):
        os.environ.pop(key, None)
    os.environ.update(env)


def main() -> int:
    stdin = sys.stdin.buffer
    stdout = sys.stdout.buffer
    stderr = sys.stderr
    # 基线在读取任何任务前捕获；每个任务结束后恢复，保证任务间隔离。
    baseline_cwd = os.getcwd()
    baseline_env = dict(os.environ)

    # 无界任务队列：同一时刻至多一个任务在执行（进程池每进程一任务），
    # 队列仅缓冲「Dispatch 已读取、主线程尚未启动」的窗口，不会堆积。
    dispatch_queue: queue.SimpleQueue[bytes | None] = queue.SimpleQueue()

    cancel_holder = _CancelHolder()
    shutdown_event = threading.Event()

    reader = threading.Thread(
        target=_reader_loop,
        args=(stdin, dispatch_queue, cancel_holder, shutdown_event),
        name="actant-worker-reader",
        daemon=True,
    )
    reader.start()

    while True:
        payload = dispatch_queue.get()
        if payload is None:
            break
        # Cancel 帧关联需要 task_id：在 set_current 前从 v2 头部解析（固定
        # 偏移 11 字节后跟随 task_id，见 _build_v2_envelope 布局注释）。
        # 解析失败（损坏帧）用空串——取消关联退化为旧行为，不影响执行路径。
        task_id = _peek_task_id(payload)
        cancel_event = threading.Event()
        cancel_holder.set_current(cancel_event, task_id)
        try:
            frame_type, body = _run_dispatch(payload, cancel_event, cancel_holder, task_id)
        except BaseException as exc:  # 防御：任何异常都转成结果帧，保协议不中断
            frame_type, body = _pack_result(False, _ensure_picklable(exc))
        finally:
            cancel_holder.clear_current()
            _restore_process_state(baseline_cwd, baseline_env)
        try:
            _write_frame(stdout, frame_type, body)
        except Exception as exc:
            # stdio 已断开（父进程停止 / 强杀）：无法上报，退出。
            print(f"actant worker: stdout write failed: {exc}", file=stderr)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
