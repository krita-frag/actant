"""``TerminalRecordStore`` 与 ``IdempotencyLedger`` 的关闭/写入竞态契约。"""

from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest

from actant._internal.persistence import (
    IDEMPOTENCY_KEY_PREFIX,
    TASK_RESULT_KEY_PREFIX,
    IdempotencyLedger,
    TerminalRecordStore,
)
from actant.exceptions import AlreadyExistsError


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
