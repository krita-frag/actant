"""``TerminalRecordStore`` 与 ``IdempotencyLedger`` 的关闭/写入竞态契约。"""

from __future__ import annotations

import gc
import threading
from types import SimpleNamespace

import cloudpickle
import pytest

from actant._internal.persistence import (
    FLOW_RESULT_KEY_PREFIX,
    IDEMPOTENCY_KEY_PREFIX,
    TASK_RESULT_KEY_PREFIX,
    IdempotencyLedger,
    TerminalRecordStore,
)
from actant.exceptions import ActantTimeoutError, AlreadyExistsError, StorageError


class _Backend:
    def __init__(self) -> None:
        self.puts: dict[str, bytes] = {}
        self.batches: list[list[tuple[str, bytes]]] = []

    def _store_put(self, key: str, payload: bytes) -> None:
        self.puts[key] = payload

    def _store_put_batch(self, entries: list[tuple[str, bytes]]) -> None:
        self.batches.append(entries)

    def _store_get(self, key: str) -> bytes | None:
        return self.puts.get(key)

    def _store_delete(self, key: str) -> None:
        self.puts.pop(key, None)

    def _blob_store(self, payload: bytes) -> bytes:
        return payload

    def _blob_fetch(self, ref: bytes) -> bytes:
        return ref


def test_record_after_close_is_written_synchronously_without_new_writer() -> None:
    """close() 之后到达的记录必须同步落盘，不得重建后台写线程。

    重建的写线程无人 join/flush，记录会随进程退出静默丢失。
    """
    backend = _Backend()
    store = TerminalRecordStore(backend)
    store.close()

    store.put_task_record("t-after-close", {"state": "Completed"})

    assert store._writer is None
    assert f"{TASK_RESULT_KEY_PREFIX}t-after-close" in backend.puts


def test_idempotency_ledger_recovers_from_publish_interrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """持久化映射已写、句柄发布前被中断时，后续同键提交不得空转。"""
    backend = _Backend()
    ledger = IdempotencyLedger(backend)

    def interrupted_record(key: str, task_id: str) -> None:
        backend._store_put(f"{IDEMPOTENCY_KEY_PREFIX}{key}", task_id.encode())
        raise KeyboardInterrupt

    monkeypatch.setattr(ledger, "_record", interrupted_record)
    with pytest.raises(KeyboardInterrupt):
        ledger.submit_once("key-interrupted", lambda: SimpleNamespace(task_id="t-1"))

    outcome: dict[str, BaseException] = {}

    def _second_submit() -> None:
        try:
            ledger.submit_once(
                "key-interrupted", lambda: SimpleNamespace(task_id="t-2")
            )
        except BaseException as exc:
            outcome["exc"] = exc

    worker = threading.Thread(target=_second_submit, daemon=True)
    worker.start()
    worker.join(timeout=2.0)

    assert not worker.is_alive(), "第二次提交不得在已完成的 inflight 上空转"
    assert isinstance(outcome.get("exc"), AlreadyExistsError)


def test_idempotency_ledger_rechecks_persisted_key_inside_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """锁外 lookup 的陈旧结果不得导致重复提交（回归：并发 owner 已完成登记）。"""
    backend = _Backend()
    ledger = IdempotencyLedger(backend)
    key = "race-key"
    a_looked = threading.Event()
    b_done = threading.Event()
    original_lookup = ledger.lookup
    a_calls = 0

    def patched_lookup(name: str) -> str | None:
        nonlocal a_calls
        if threading.current_thread().name == "A":
            a_calls += 1
            if a_calls == 1:
                # 模拟"预查发生在 owner 完成之前"：返回陈旧 None 并放行 B。
                stale = original_lookup(name)
                assert stale is None
                a_looked.set()
                assert b_done.wait(5.0)
                return stale
        return original_lookup(name)

    monkeypatch.setattr(ledger, "lookup", patched_lookup)

    submits: list[str] = []

    class _Handle:
        __slots__ = ("__weakref__", "task_id")

        def __init__(self, task_id: str) -> None:
            self.task_id = task_id

    def _submit() -> _Handle:
        task_id = f"t{len(submits) + 1}"
        submits.append(task_id)
        return _Handle(task_id)

    outcome: dict[str, BaseException] = {}

    def _run_b() -> None:
        assert a_looked.wait(5.0)
        handle = ledger.submit_once(key, _submit)
        assert handle.task_id == "t1"
        # 句柄被释放后 weakref 条目消失，迫使 A 走持久层复核而不是复用句柄。
        del handle
        gc.collect()
        b_done.set()

    def _run_a() -> None:
        try:
            ledger.submit_once(key, _submit)
        except BaseException as exc:
            outcome["exc"] = exc

    thread_b = threading.Thread(target=_run_b, name="B")
    thread_b.start()
    thread_a = threading.Thread(target=_run_a, name="A")
    thread_a.start()
    thread_a.join(timeout=5.0)
    thread_b.join(timeout=5.0)

    assert not thread_a.is_alive() and not thread_b.is_alive()
    assert submits == ["t1"], "同一幂等键只允许入队一次"
    assert isinstance(outcome.get("exc"), AlreadyExistsError)
    assert backend.puts[f"{IDEMPOTENCY_KEY_PREFIX}{key}"] == b"t1"


def test_corrupt_persisted_records_raise_storage_error() -> None:
    """损坏的终态记录必须以带 id 的 StorageError 暴露，而不是内部异常。"""
    backend = _Backend()
    store = TerminalRecordStore(backend)
    store.close()  # 只读路径，无需后台写线程

    backend._store_put(f"{TASK_RESULT_KEY_PREFIX}t-corrupt", b"not-a-pickle")
    with pytest.raises(StorageError, match="t-corrupt"):
        store.task_result("t-corrupt")

    backend._store_put(f"{FLOW_RESULT_KEY_PREFIX}wf-corrupt", b"not-a-pickle")
    with pytest.raises(StorageError, match="wf-corrupt"):
        store.workflow_result("wf-corrupt", lambda _workflow_id: None)


def test_storage_error_is_not_relabelled_as_corrupt_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """blob 拉取的存储错误必须原样传播，不能被改写成“记录损坏”。"""
    backend = _Backend()
    store = TerminalRecordStore(backend)
    store.close()
    backend._store_put(
        f"{FLOW_RESULT_KEY_PREFIX}wf-storage", cloudpickle.dumps({"ref": b"missing"})
    )

    def _fail(_ref: bytes) -> bytes:
        raise StorageError("map full")

    monkeypatch.setattr(backend, "_blob_fetch", _fail)
    with pytest.raises(StorageError, match="map full"):
        store.workflow_result("wf-storage", lambda _workflow_id: None)


def test_idempotency_ledger_bounded_wait_when_owner_stuck() -> None:
    """owner 卡死时同键等待者必须在总截止时间后退出，而不是永久挂起。"""

    class _Handle:
        def __init__(self, task_id: str) -> None:
            self.task_id = task_id

    backend = _Backend()
    ledger = IdempotencyLedger(backend, wait_timeout_s=0.05)
    owner_started = threading.Event()
    release_owner = threading.Event()

    def _stuck_owner() -> _Handle:
        owner_started.set()
        release_owner.wait()
        return _Handle("t-owner")

    owner = threading.Thread(
        target=lambda: ledger.submit_once("key-stuck", _stuck_owner),
        daemon=True,
    )
    owner.start()
    try:
        assert owner_started.wait(2.0), "owner 未进入 submit"
        with pytest.raises(ActantTimeoutError, match="idempotency_key 'key-stuck'"):
            ledger.submit_once("key-stuck", lambda: _Handle("t-waiter"))
    finally:
        release_owner.set()
        owner.join(timeout=2.0)
