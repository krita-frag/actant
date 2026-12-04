"""Runtime 的持久化协作者。

``Runtime`` 保留编排与句柄管理，Store 上的三类内部数据拆到这里：

- :class:`TerminalRecordStore`：独立任务终态记录与 workflow 返回值
  （合并提交、解码、删除）；
- :class:`IdempotencyLedger`：幂等键 → ``task_id`` 映射与并发提交占位协议。

两者只依赖窄协议（``_StoreBackend`` / ``_RecordBackend``，由 Runtime 实现），
不感知 Runtime 的其余部分，也不导入 ``actant._internal.runtime``——避免循环依赖，同时
让持久化逻辑可以脱离 Runtime 单测。
"""

from __future__ import annotations

import logging
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any, Generic, Protocol, TypeVar

import cloudpickle

from actant._internal.base import (
    REF_INLINE_THRESHOLD,
    TASK_STATE_CANCELLED,
    TASK_STATE_COMPLETED,
)
from actant._internal.tasks.frame import (
    RESULT_FLAG_SUCCESS,
    decode_result_value,
)
from actant.exceptions import (
    ActantTimeoutError,
    AlreadyExistsError,
    NotFoundError,
    StorageError,
    TaskCancelledError,
    reconstruct_error,
)

_logger = logging.getLogger("actant.runtime")

# Store 中所有框架内部键的保留前缀。用户的业务键不应以此前缀开头；
# 前缀独立于任何业务命名空间，使清理/审计内部记录时不会误伤用户数据。
INTERNAL_KEY_PREFIX = "__actant__:"

# 幂等键的保留前缀。值是该键首次提交的 ``task_id``（UTF-8）。
# 键作用域是本节点的 data_dir（同一 Store），与 Runtime 实例无关。
IDEMPOTENCY_KEY_PREFIX = f"{INTERNAL_KEY_PREFIX}idem:"

# 独立任务终态记录（结果帧 / 错误）与 workflow 返回值的保留前缀。
TASK_RESULT_KEY_PREFIX = f"{INTERNAL_KEY_PREFIX}task-result:"
FLOW_RESULT_KEY_PREFIX = f"{INTERNAL_KEY_PREFIX}flow-result:"

# continue_as_new 的后继指针（值：下一代 workflow_id，UTF-8）。orchestrator
# 的 context 表随 retention 淘汰整体删除（delete_all_workflow_keys），链式
# 结果读取会因此断裂；本前缀与 flow-result 同层——不经 orchestrator 淘汰，
# 链上任意一代的指针在其存活期内都可查。
FLOW_SUCCESSOR_KEY_PREFIX = f"{INTERNAL_KEY_PREFIX}flow-successor:"

_T = TypeVar("_T", bound="_SubmitHandle")



def _decode_successor_id(raw: object) -> str | None:
    """把"下一代工作流 id"的持久记录安全解码为字符串。

    只接受 ``bytes`` / ``bytearray``：历史损坏值若是 ``int``，``bytes(3)``
    会伪造 NUL id 并沿链传播；非字节或非 UTF-8 返回 ``None``，由调用方按
    损坏 continuation 处置（各自抛自己域的异常类型）。
    """
    if not isinstance(raw, (bytes, bytearray)):
        return None
    try:
        return bytes(raw).decode()
    except ValueError:
        return None

class _SubmitHandle(Protocol):
    """幂等提交返回的句柄（由 Runtime 的 ``Future`` 满足）。"""

    task_id: str


class _StoreBackend(Protocol):
    """Store KV 原语（由 Runtime 实现）。"""

    def _store_get(self, key: str) -> bytes | None: ...

    def _store_put(self, key: str, value: bytes) -> None: ...

    def _store_put_batch(self, entries: list[tuple[str, bytes]]) -> None: ...

    def _store_delete(self, key: str) -> None: ...


class _RecordBackend(_StoreBackend, Protocol):
    """终态记录额外需要的 blob 存取能力（由 Runtime 实现）。"""

    def _blob_store(self, payload: bytes) -> bytes: ...

    def _blob_fetch(self, ref: Any) -> bytes: ...


class _RecordWriter:
    """合并提交终态记录。

    默认 ``SyncMode::Sync`` 下每次 ``Store.put`` 是独立事务（commit 含 fsync，
    毫秒级）。结果泵逐任务触发终态，逐条写会把 fsync 延迟直接乘到任务吞吐上。
    本类把时间窗内的多条记录合并为一次 ``put_batch``（单事务、一次 commit），
    在不改变"进程正常退出前记录已持久化"语义的前提下消除逐任务 fsync。

    写入失败只记 warning：结果持久化是查询能力，不参与任务终态判定。
    """

    #: 无新记录时的最长合并等待时间；决定单条记录的持久化延迟上界。
    _FLUSH_INTERVAL_SECS = 0.02
    #: 单次批量上限，防止突发流量下单个事务过大。
    _MAX_BATCH = 256

    def __init__(self, backend: _StoreBackend) -> None:
        self._backend = backend
        self._cond = threading.Condition()
        self._pending: dict[str, bytes] = {}
        self._inflight = 0
        self._closing = False
        self._thread = threading.Thread(
            target=self._run, name="actant-terminal-records", daemon=True
        )
        self._thread.start()

    def enqueue(self, key: str, payload: bytes) -> None:
        """入队一条待写记录；同 key 后写覆盖先写。"""
        with self._cond:
            if not self._closing:
                self._pending[key] = payload
                if len(self._pending) >= self._MAX_BATCH:
                    self._cond.notify()
                return
        # 已进入关闭流程：不再合并，直接同步写，避免记录静默丢失。
        try:
            self._backend._store_put(key, payload)
        except Exception:
            _logger.warning("failed to persist terminal record %r", key, exc_info=True)

    def flush(self, timeout: float = 5.0) -> bool:
        """等待已入队记录全部提交；超时返回 ``False``。"""
        deadline = time.monotonic() + timeout
        with self._cond:
            self._cond.notify()
            while self._pending or self._inflight:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(remaining)
        return True

    def close(self, timeout: float = 5.0) -> None:
        """刷出剩余记录并停止后台线程。"""
        if not self.flush(timeout):
            _logger.warning("terminal record writer: flush timed out; records may be lost")
        with self._cond:
            self._closing = True
            self._cond.notify_all()
        self._thread.join(timeout)
        if self._thread.is_alive():
            _logger.warning("terminal record writer: thread did not exit within %.1fs", timeout)

    def _run(self) -> None:
        while True:
            with self._cond:
                if not self._pending and not self._closing:
                    self._cond.wait(self._FLUSH_INTERVAL_SECS)
                if not self._pending:
                    if self._closing:
                        return
                    continue
                batch = list(self._pending.items())
                self._pending.clear()
                self._inflight += 1
            try:
                self._backend._store_put_batch(batch)
            except Exception:
                _logger.warning(
                    "failed to persist %d terminal record(s)", len(batch), exc_info=True
                )
            finally:
                with self._cond:
                    self._inflight -= 1
                    self._cond.notify_all()


class TerminalRecordStore:
    """独立任务终态与 workflow 返回值的持久化记录。

    记录写入失败不得翻转任务终态或阻塞结果回传，故写路径只 warning；读取路径
    （``task_result`` / ``workflow_result``）在记录缺失时抛 ``NotFoundError``，
    并把持久化的失败异常原样重抛。
    """

    def __init__(self, backend: _RecordBackend) -> None:
        self._backend = backend
        # 合并写线程按需创建：没有任务终态/工作流返回值时不为每个 Runtime
        # 常驻一个 20ms 唤醒的线程。
        self._writer: _RecordWriter | None = None
        self._writer_lock = threading.Lock()
        self._closed = False

    def _writer_or_create(self) -> _RecordWriter | None:
        """返回合并写线程；已关闭时返回 ``None``（调用方改走同步写）。

        关闭标记与线程创建必须同锁判定：否则 ``close()`` 与新记录并发时可能
        在关闭之后创建一个无人 join/flush 的写线程，导致该记录静默丢失。
        """
        with self._writer_lock:
            if self._closed:
                return None
            if self._writer is None:
                self._writer = _RecordWriter(self._backend)
            return self._writer

    # -- 写入 ---------------------------------------------------------------

    def put_task_result(
        self, task_id: str, frame: bytes, ref_bytes: bytes | None
    ) -> None:
        """持久化成功任务的结果帧：大结果存 Ref，小结果内联帧字节。

        两态与 ``Future`` 一致：帧是
        ``[1B 成功标志][cloudpickle(payload)]``，大帧已在 blob store 中，
        记录只保存 ``Ref`` 编码，避免 LMDB 里复制一份。
        """
        if ref_bytes is not None:
            self.put_task_record(
                task_id, {"state": TASK_STATE_COMPLETED, "ref": ref_bytes}
            )
        else:
            self.put_task_record(
                task_id, {"state": TASK_STATE_COMPLETED, "frame": frame}
            )

    def put_task_failure(
        self,
        task_id: str,
        state: str,
        error_text: str,
        exc: BaseException | None = None,
    ) -> None:
        """持久化失败/取消/跳过终态（没有结果帧，只有错误文本）。

        ``exc`` 存在时一并编码：读取侧重抛原异常对象，使同进程
        ``Future.result()`` 与 :meth:`task_result` 的异常类型一致，而不是
        退化为按文本重建的泛化异常。
        """
        record: dict[str, Any] = {"state": state, "error": error_text}
        if exc is not None:
            try:
                record["exc"] = cloudpickle.dumps(exc)
            except Exception:
                # 不可序列化的异常对象吞掉后仍保留文本，读取侧回退 rebuild。
                _logger.debug(
                    "task %s: exception is not picklable; persisting text only",
                    task_id,
                    exc_info=True,
                )
        self.put_task_record(task_id, record)

    def put_task_record(self, task_id: str, record: dict[str, Any]) -> None:
        """把独立任务的终态记录编码后入队合并提交。

        结果持久化是**查询能力**，不是任务语义的一部分：编码或写入失败不得
        翻转任务终态，故只记录 warning。
        """
        try:
            payload = cloudpickle.dumps(record)
        except Exception:
            _logger.warning(
                "task %s: terminal record is not picklable; result not persisted",
                task_id,
                exc_info=True,
            )
            return
        key = f"{TASK_RESULT_KEY_PREFIX}{task_id}"
        writer = self._writer_or_create()
        if writer is None:
            # close() 之后到达的终态：同步写一次，不再拉起新的后台线程。
            try:
                self._backend._store_put(key, payload)
            except Exception:
                _logger.warning(
                    "failed to persist terminal record %r after close", key, exc_info=True
                )
            return
        writer.enqueue(key, payload)

    def put_flow_result(self, workflow_id: str, result: Any) -> None:
        """把 workflow 函数体的返回值写入持久化 Store。

        记录形态与独立任务结果一致（``put_task_result``）：返回值只序列化
        **一次**，包装为成功结果帧（``[1B 成功标志][cloudpickle(payload)]``），
        小帧内联存 ``{"frame": ...}``，大帧落 blob 后存 ``{"ref": ...}``。
        blob 落盘失败降级为内联帧字节。写失败只记 warning——返回值查询不得
        反向影响已经成功的编排。
        """
        try:
            payload = cloudpickle.dumps(result)
        except Exception:
            _logger.warning(
                "workflow %s: return value is not picklable; result not persisted",
                workflow_id,
                exc_info=True,
            )
            return
        frame = RESULT_FLAG_SUCCESS + payload
        if len(payload) > REF_INLINE_THRESHOLD:
            try:
                record: dict[str, Any] = {"ref": self._backend._blob_store(frame)}
            except Exception:
                _logger.warning(
                    "workflow %s: failed to offload return value; storing inline",
                    workflow_id,
                    exc_info=True,
                )
                record = {"frame": frame}
        else:
            record = {"frame": frame}
        # workflow 返回值低频（每工作流一次），同步写即可；它还需要在
        # completed 事件广播前可见（事件处理器会立即查询返回值）。
        try:
            self._backend._store_put(
                f"{FLOW_RESULT_KEY_PREFIX}{workflow_id}", cloudpickle.dumps(record)
            )
        except Exception:
            _logger.warning(
                "workflow %s: failed to persist return value", workflow_id, exc_info=True
            )

    # -- 读取 ---------------------------------------------------------------

    def task_result(self, task_id: str) -> Any:
        """读取独立任务的持久化终态；未记录抛 ``NotFoundError``。"""
        self.flush()
        raw = self._backend._store_get(f"{TASK_RESULT_KEY_PREFIX}{task_id}")
        if raw is None:
            raise NotFoundError(
                f"no persisted result for task {task_id!r}: only independent tasks "
                "submitted on this data_dir are recorded"
            )
        return self._decode_task_record(task_id, raw)

    def workflow_result(
        self,
        workflow_id: str,
        successor: Callable[[str], bytes | None],
    ) -> Any:
        """沿 ``continue_as_new`` 链读取 workflow 返回值。

        ``successor`` 返回该代的后继 id（无后继返回 ``None``）；链上任意一代
        都能查到最终代的返回值。
        """
        current = workflow_id
        visited: set[str] = set()
        while True:
            raw = self._backend._store_get(f"{FLOW_RESULT_KEY_PREFIX}{current}")
            if raw is not None:
                # 读取边界：损坏或跨解释器的记录可能抛任意反序列化/形状异常，
                # 统一归一化为带 workflow_id 的 StorageError，便于诊断。
                try:
                    record = cloudpickle.loads(raw)
                    if not isinstance(record, dict):
                        raise TypeError(
                            f"expected dict record, got {type(record).__name__}"
                        )
                    # 记录形态与任务结果一致：ref 键指向 blob 中的结果帧，
                    # frame 键内联结果帧；统一经 decode_result_value 解帧。
                    if "ref" in record:
                        return decode_result_value(
                            self._backend._blob_fetch(record["ref"])
                        )
                    return decode_result_value(record["frame"])
                except StorageError:
                    # blob 拉取失败是存储/容量问题，不能改写成“记录损坏”。
                    raise
                except Exception as exc:
                    raise StorageError(
                        f"corrupt workflow return record for {current!r}: {exc}"
                    ) from exc
            if current in visited:
                raise NotFoundError(
                    f"continue_as_new chain from workflow {workflow_id!r} is cyclic"
                )
            visited.add(current)
            nxt = successor(current)
            if nxt is None:
                raise NotFoundError(
                    f"no persisted return value for workflow {workflow_id!r}"
                )
            decoded = _decode_successor_id(nxt)
            if decoded is None:
                raise StorageError(
                    f"corrupt continue_as_new successor for {current!r}: "
                    f"expected UTF-8 bytes, got {type(nxt).__name__}"
                )
            current = decoded

    def _decode_task_record(self, task_id: str, raw: bytes) -> Any:
        state: Any = None
        record: dict[str, Any] = {}
        # 读取边界：与 workflow_result 同策略，损坏记录归一化为 StorageError，
        # 不把 KeyError / UnpicklingError 泄漏成“内部错误”。
        try:
            loaded = cloudpickle.loads(raw)
            if not isinstance(loaded, dict):
                raise TypeError(f"expected dict record, got {type(loaded).__name__}")
            record = loaded
            state = record.get("state")
            if state == TASK_STATE_COMPLETED:
                frame = (
                    self._backend._blob_fetch(record["ref"])
                    if "ref" in record
                    else record["frame"]
                )
                # 帧约定与结果路径一致：``[1B 成功标志][cloudpickle(payload)]``。
                return decode_result_value(frame)
        except StorageError:
            # blob 拉取失败是存储/容量问题，不能改写成“记录损坏”。
            raise
        except Exception as err:
            raise StorageError(f"corrupt task record for {task_id!r}: {err}") from err
        if state == TASK_STATE_CANCELLED:
            raise TaskCancelledError(f"task {task_id!r} was cancelled")
        if "exc" in record:
            try:
                persisted = cloudpickle.loads(record["exc"])
            except Exception:
                # 记录来自不同解释器/依赖变更时可能无法反序列化；回退文本重建。
                _logger.warning(
                    "task %s: persisted exception is not loadable; falling back to text",
                    task_id,
                    exc_info=True,
                )
                persisted = None
            if isinstance(persisted, BaseException):
                raise persisted
        # 兜底消息带上实际 state：旧版本/未知 state 且无 error 文本时，
        # "task ... failed" 的空壳消息没有任何诊断线索。
        raise reconstruct_error(
            record.get("error") or f"task {task_id!r} failed (state={state!r})"
        )

    # -- 清理 ---------------------------------------------------------------

    def forget_task(self, task_id: str) -> None:
        """删除独立任务的终态记录（幂等）。"""
        # 先刷出待写记录，避免删除后又被合并提交写回。
        self.flush()
        self._backend._store_delete(f"{TASK_RESULT_KEY_PREFIX}{task_id}")

    def forget_workflow_result(self, workflow_id: str) -> None:
        """删除 workflow 返回值的记录（幂等）。"""
        self._backend._store_delete(f"{FLOW_RESULT_KEY_PREFIX}{workflow_id}")
        self._backend._store_delete(f"{FLOW_SUCCESSOR_KEY_PREFIX}{workflow_id}")

    def record_flow_successor(self, workflow_id: str, successor_id: bytes) -> None:
        """把 continue_as_new 的后继指针持久化到 Python Store。

        orchestrator 的 context 表是权威源；本记录是其**淘汰存活副本**——
        链上任一代被 retention 淘汰后，链式结果读取靠它继续行走。
        """
        try:
            self._backend._store_put(f"{FLOW_SUCCESSOR_KEY_PREFIX}{workflow_id}", successor_id)
        except Exception:
            # 写失败不阻断 continue_as_new：权威源仍在 orchestrator，
            # 只有"淘汰 + 写失败"叠加才会断链（记 warning 便于诊断）。
            _logger.warning(
                "failed to persist flow successor for %s; chain breaks if this "
                "generation is evicted",
                workflow_id,
                exc_info=True,
            )

    def flow_successor(self, workflow_id: str) -> bytes | None:
        """读取淘汰存活的后继指针（权威源缺失时的回退）。"""
        raw = self._backend._store_get(f"{FLOW_SUCCESSOR_KEY_PREFIX}{workflow_id}")
        if raw is None:
            return None
        decoded = _decode_successor_id(raw)
        if decoded is None:
            _logger.warning(
                "corrupt flow successor record for %s; treating as missing",
                workflow_id,
            )
            return None
        return decoded.encode()

    # -- 生命周期 -----------------------------------------------------------

    def flush(self) -> None:
        """等待合并提交器写完全部待写记录。"""
        writer = self._writer
        if writer is None:
            return
        if not writer.flush():
            _logger.warning(
                "terminal records not flushed within timeout; a subsequent read "
                "may miss the most recent record"
            )

    def close(self, timeout: float = 5.0) -> None:
        """刷出剩余记录并停止后台线程。"""
        with self._writer_lock:
            self._closed = True
            writer = self._writer
        if writer is not None:
            writer.close(timeout)


class IdempotencyLedger(Generic[_T]):
    """幂等键 → ``task_id`` 映射与并发提交占位协议。

    锁只保护"占位 / 发布"这类短临界区；``submit`` 本身在锁外执行，避免依赖
    解析阻塞时串行化全部幂等提交。
    """

    def __init__(self, backend: _StoreBackend, *, wait_timeout_s: float = 30.0) -> None:
        self._backend = backend
        # 同键并发提交的等待上限。owner 卡死时等待方必须有界退出，否则调用方
        # 会永久挂起；超时后重试同键会得到 AlreadyExistsError。
        self._wait_timeout_s = wait_timeout_s
        # 弱引用：句柄仍被调用方持有则复用；被 GC 后同键提交回落到持久层语义
        # （抛 AlreadyExistsError），内存不随幂等键数量无界增长。
        self._handles: weakref.WeakValueDictionary[str, _T] = (
            weakref.WeakValueDictionary()
        )
        # 正在入队的幂等键占位：key -> 完成事件。
        self._inflight: dict[str, threading.Event] = {}
        self._lock = threading.Lock()

    def lookup(self, key: str) -> str | None:
        """查询持久化 Store 中该键已登记的任务 ID。

        存储错误原样传播——读失败时宁可拒绝提交，也不能在未确认去重状态的情况
        下重复执行。
        """
        raw = self._backend._store_get(f"{IDEMPOTENCY_KEY_PREFIX}{key}")
        if raw is None:
            return None
        return raw.decode("utf-8")

    def submit_once(self, key: str, submit: Callable[[], _T]) -> _T:
        """按 ``key`` 去重提交：首次调用 ``submit`` 并登记，其后返回同一句柄。

        语义边界：

        - 进程内命中仍存活的句柄时直接返回（同一 Runtime 实例）；
        - 句柄被 GC 后不会阻止提交：持久化 Store 已有该键时抛
          ``AlreadyExistsError``（与“重启后同键重复提交”同一语义），内存缓存
          因此不需要 TTL 或容量上限；
        - 进程内未命中但持久化 Store 已有该键（重启/另一进程/句柄已回收）：抛
          ``AlreadyExistsError`` 并带上首次提交的 ``task_id``，**不会**再次入队；
        - 并发同键提交只有一个线程成为 owner 入队，其余等待占位事件后复用同一
          句柄；owner 失败不登记，等待方重新竞争；
        - 等待有总截止时间（``wait_timeout_s``）：owner 卡住时等待方抛
          ``ActantTimeoutError``，而不是永久挂起；owner 若永久卡死（线程死锁/进程
          挂起），占位条目无法安全清除——删除它会让第二个 owner 并发入队同一键。
          此时该键在进程重启前会持续触发超时；
        - 已取消/已失败的句柄同样会被返回：取消是对"这次提交"的后续决定，
          重试提交不应把它复活；
        - 不比对参数：复用一个 ``key`` 表示调用方声明"这是同一次提交"，
          首次提交的参数即事实。

        语义边界（精确口径）：键去重是 **best-effort**、跨重启为
        **at-least-once**。任务派发（submit 返回前已入提交通道）与键登记的
        LMDB 写入非同一事务——提交后、登记落盘前进程崩溃，重启后同键再提交
        会产生第二次执行（此时首次副作用可能已在远端发生）。需要更强保证的
        场景由调用方在业务层自行判重；更强的引擎级保证需把键登记并入任务
        提交的同一持久化事务（独立任务不经 journal，无此原语）。
        """
        deadline = time.monotonic() + self._wait_timeout_s
        while True:
            owner = False
            # 双检之一：持久化查找在**锁外**进行（LMDB 读不进临界区，与类
            # docstring 的"短临界区"承诺一致）。查询结果进锁后复核。
            existing_task_id = self.lookup(key)
            with self._lock:
                handle = self._handles.get(key)
                if handle is not None:
                    return handle
                # inflight 检查必须早于持久化查找的裁决：owner 在发布句柄前已
                # 写入幂等映射，此时并发的同键提交应等待而非误判为"重启后重复"。
                inflight = self._inflight.get(key)
                if inflight is None:
                    # 双检之二：锁外查询不构成权威——并发 owner 可能在本线程
                    # 预查之后完成 `_record` 并摘除 inflight，此时锁外结果已
                    # 陈旧。锁内重查是唯一正确判定：owner 先写持久映射、后摘
                    # inflight，因此 inflight 为空时持久层必然可见其登记。
                    existing_task_id = self.lookup(key)
                    if existing_task_id is not None:
                        raise AlreadyExistsError(
                            f"idempotency_key {key!r} was already submitted on this "
                            f"data_dir (task_id={existing_task_id!r}); refusing to "
                            "submit a second time"
                        )
                    inflight = threading.Event()
                    self._inflight[key] = inflight
                    owner = True
            if not owner:
                # 另一线程已在入队同一 key：不持锁等待，命中则返回同一句柄；
                # 首次提交失败（未登记）时回到循环重试判定。总截止时间避免
                # owner 卡死时等待方永久挂起。
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ActantTimeoutError(
                        f"timed out after {self._wait_timeout_s:.0f}s waiting for a "
                        f"concurrent submission of idempotency_key {key!r}; retry the "
                        "same key after the first submission settles (it will be "
                        "rejected as already submitted)"
                    )
                inflight.wait(remaining)
                continue
            try:
                handle = submit()
            except BaseException:
                with self._lock:
                    self._inflight.pop(key, None)
                inflight.set()
                raise
            # 先落幂等映射再发布句柄：崩溃窗口内不会出现"句柄可见但键未登记"。
            # 发布全程受 finally 保护：owner 线程在 submit() 成功后、
            # inflight.set() 前被 KeyboardInterrupt/SystemExit 打断时，占位
            # 事件必须置位——否则并发同键提交在无超时的 inflight.wait() 上
            # 永久挂起。
            try:
                self._record(key, handle.task_id)
                with self._lock:
                    self._handles[key] = handle
                    self._inflight.pop(key, None)
            finally:
                # 持久化映射已写入但发布句柄前被中断（KeyboardInterrupt 等）
                # 时，必须清掉占位：否则后续同键提交看到"永远已完成的 inflight"
                # 会空转重试（lookup 命中持久层、inflight 又已 set）。
                with self._lock:
                    if self._inflight.get(key) is inflight:
                        self._inflight.pop(key, None)
                inflight.set()
            return handle

    def forget(self, key: str) -> None:
        """删除内存与持久层登记，使该键可重新提交（幂等）。"""
        with self._lock:
            self._handles.pop(key, None)
        self._backend._store_delete(f"{IDEMPOTENCY_KEY_PREFIX}{key}")

    def _record(self, key: str, task_id: str) -> None:
        """把幂等键与首次提交的 ``task_id`` 写入持久化 Store。

        写入失败只记录 warning：任务**已经入队**，此时抛错会误导调用方重试并
        产生第二次执行；进程内映射仍然去重，代价仅是本次键的去重无法跨重启。
        """
        try:
            self._backend._store_put(
                f"{IDEMPOTENCY_KEY_PREFIX}{key}", task_id.encode()
            )
        except Exception:
            _logger.warning(
                "idempotency_key %r: failed to persist mapping to task %r; "
                "dedup is now process-local for this key",
                key,
                task_id,
                exc_info=True,
            )
