"""``actant._internal.tasks.helpers`` 单元测试（不依赖 Runtime）。"""
from __future__ import annotations

import re
import threading
import time
from pathlib import Path

import cloudpickle
import pytest

from actant._internal.base import REF_INLINE_THRESHOLD
from actant._internal.tasks.context import TaskContext, _task_context_scope
from actant._internal.tasks.helpers import (
    RETRY_BACKOFF_MULTIPLIER,
    RETRY_MAX_DELAY_MS,
    _emit_task_event,
    _execute_with_cancellation,
    _interruptible_sleep,
    _retry_delay_ms,
    _safe_serialize,
)
from actant.exceptions import SerializationError, TaskCancelledError


class _FakeCancelToken:
    """模拟 Rust cancel_token。"""

    def __init__(self) -> None:
        self._event = threading.Event()

    def is_cancelled(self) -> bool:
        return self._event.is_set()

    def cancel(self) -> None:
        self._event.set()


def test_retry_delay_saturates_at_extreme_index() -> None:
    """极大重试序号不得让指数溢出为 inf（会抛 OverflowError 中断重试）。"""
    assert _retry_delay_ms(100, 10_000) == RETRY_MAX_DELAY_MS
    assert _retry_delay_ms(0, 10_000) == 0


def test_retry_backoff_constants_match_rust_defaults() -> None:
    """退避倍率/上限必须与 Rust ``RetryPolicy`` 默认常量一致。

    Python 侧的常量是 Rust 权威（``crates/actant-common/src/common/model.rs``）
    的镜像；直接读 Rust 源码抽取字面量比对，Rust 改值而未同步镜像时本测试
    立即失败（单靠退避表自洽测试发现不了手抄漂移）。
    """
    model_rs = (
        Path(__file__).resolve().parents[3]
        / "crates"
        / "actant-common"
        / "src"
        / "common"
        / "model.rs"
    )
    text = model_rs.read_text(encoding="utf-8")
    multiplier = re.search(r"DEFAULT_BACKOFF_MULTIPLIER:\s*f64\s*=\s*([0-9.]+)", text)
    max_delay = re.search(r"DEFAULT_MAX_DELAY_MS:\s*u64\s*=\s*(\d+)", text)
    assert multiplier is not None, "model.rs 中找不到 DEFAULT_BACKOFF_MULTIPLIER"
    assert max_delay is not None, "model.rs 中找不到 DEFAULT_MAX_DELAY_MS"
    assert float(multiplier.group(1)) == RETRY_BACKOFF_MULTIPLIER
    assert int(max_delay.group(1)) == RETRY_MAX_DELAY_MS


def test_retry_delay_matches_default_policy_table() -> None:
    """默认策略退避表与 Rust `retry_delay_ms` 的镜像测试（同一张表）。"""
    expected = [1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000]
    assert [
        _retry_delay_ms(1_000, index) for index in range(len(expected))
    ] == expected


def _eval_int_product_sum(expr: str) -> int:
    """只解析 ``a * b + c`` 形式的整数字面量表达式（不接受名称/调用）。"""
    total = 0
    for term in expr.split("+"):
        product = 1
        for factor in term.split("*"):
            product *= int(factor.strip())
        total += product
    return total


def test_result_inline_threshold_matches_rust() -> None:
    """Python 与 Rust 的「结果内联」阈值必须同源。

    ``REF_INLINE_THRESHOLD``（提交侧是否把结果包成 Ref）与
    ``RESULT_REF_THRESHOLD``（结算侧是否落 blob）描述同一个边界；直接读 Rust
    源码抽取字面量，任一侧单独调值时本测试立即失败。
    """
    completion_rs = (
        Path(__file__).resolve().parents[3]
        / "crates"
        / "actant-core"
        / "src"
        / "runtime"
        / "workflow"
        / "worker"
        / "completion.rs"
    )
    text = completion_rs.read_text(encoding="utf-8")
    found = re.search(r"const RESULT_REF_THRESHOLD: usize = ([0-9*\s+]+);", text)
    assert found is not None, "completion.rs 中找不到 RESULT_REF_THRESHOLD"
    assert _eval_int_product_sum(found.group(1)) == REF_INLINE_THRESHOLD


def test_interruptible_sleep_returns_on_cancel() -> None:
    token = _FakeCancelToken()
    t0 = time.monotonic()

    def _cancel_after() -> None:
        time.sleep(0.05)
        token.cancel()

    threading.Thread(target=_cancel_after, daemon=True).start()
    _interruptible_sleep(10.0, token, interval=0.01)
    elapsed = time.monotonic() - t0
    assert elapsed < 0.2


def test_interruptible_sleep_zero_duration_returns_immediately() -> None:
    token = _FakeCancelToken()
    _interruptible_sleep(0.0, token)


def test_interruptible_sleep_already_cancelled_returns_immediately() -> None:
    token = _FakeCancelToken()
    token.cancel()
    _interruptible_sleep(10.0, token)


def test_execute_with_cancellation_returns_value() -> None:
    def add(a: int, b: int) -> int:
        return a + b

    assert _execute_with_cancellation(add, (1, 2), {}) == 3


def test_execute_with_cancellation_propagates_exception() -> None:
    def boom() -> None:
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        _execute_with_cancellation(boom, (), {})


def test_execute_with_cancellation_checks_cancel_before_start() -> None:
    ctx = TaskContext("t-cancel")
    ctx._cancel()
    with _task_context_scope(ctx), pytest.raises(TaskCancelledError):
        _execute_with_cancellation(lambda: None, (), {})


def test_safe_serialize_round_trip() -> None:
    """v2 envelope 往返：头部 + ``(func, args, kwargs)`` 可经 canonical 解析还原。"""
    def add(a: int, b: int) -> int:
        return a + b

    from actant._internal.tasks.helpers import _PAYLOAD_VERSION
    from actant._internal.tasks.worker import _parse_dispatch_payload

    raw = _safe_serialize(add, (1, 2), {"c": 3}, {"timeout_ms": 100}, task_id="t1")
    # 首字节即版本字节。
    assert raw[0] == _PAYLOAD_VERSION
    retries, retry_delay_ms, task_id, workflow_id, func_payload = _parse_dispatch_payload(raw)
    assert retries == 0
    assert retry_delay_ms == 0
    assert task_id == "t1"  # options 未给 task_id → 回退到 task_id 参数
    assert workflow_id == ""
    func, args, kwargs = cloudpickle.loads(func_payload)
    assert args == (1, 2)
    assert kwargs == {"c": 3}
    assert func(1, 2) == 3


def test_safe_serialize_v2_header_fields() -> None:
    """options 中的控制字段迁入头部；``timeout_ms`` 为死参数不进头部。"""
    def noop() -> None:
        return None

    from actant._internal.tasks.worker import _parse_dispatch_payload

    raw = _safe_serialize(
        noop,
        (),
        {},
        {
            "retries": 3,
            "retry_delay_ms": 50,
            "task_id": "tid-1",
            "workflow_id": "wf-7",
            "timeout_ms": 999,
        },
        task_id="ignored-name",
    )
    retries, retry_delay_ms, task_id, workflow_id, func_payload = _parse_dispatch_payload(raw)
    assert retries == 3
    assert retry_delay_ms == 50
    assert task_id == "tid-1"
    assert workflow_id == "wf-7"
    # func_payload 仅含 (func, args, kwargs)。cloudpickle 经名重建对象，校验语义。
    func, args, kwargs = cloudpickle.loads(func_payload)
    assert func.__name__ == "noop"
    assert args == ()
    assert kwargs == {}


def test_parse_dispatch_payload_rejects_bad_version() -> None:
    """非 v2 版本字节或头部截断应显式抛错（协议损坏走防御分支）。"""
    import struct

    from actant._internal.tasks.worker import _parse_dispatch_payload

    # v1 风格（版本字节 0x01）→ 版本不匹配。
    body = struct.pack("<BIIH", 0x01, 0, 0, 0)
    with pytest.raises(ValueError, match="version"):
        _parse_dispatch_payload(body)

    # 头部截断。
    with pytest.raises(ValueError, match="too short"):
        _parse_dispatch_payload(b"\x02\x00")


def test_safe_serialize_fails_for_unserializable() -> None:
    def func(x: object) -> object:
        return x

    with pytest.raises(SerializationError):
        _safe_serialize(func, (threading.Lock(),), {}, {}, task_id="t1")


def test_task_context_scope_sets_and_restores() -> None:
    from actant._internal.tasks.context import get_task_context

    outer = TaskContext("outer")
    inner = TaskContext("inner")
    with _task_context_scope(outer):
        assert get_task_context() is outer
        with _task_context_scope(inner):
            assert get_task_context() is inner
        assert get_task_context() is outer
    assert get_task_context() is None


def test_task_context_scope_restores_on_exception() -> None:
    from actant._internal.tasks.context import get_task_context

    outer = TaskContext("outer")
    with _task_context_scope(outer):
        try:
            with _task_context_scope(TaskContext("inner")):
                raise RuntimeError("boom")
        except RuntimeError:
            pass
        assert get_task_context() is outer


def test_fake_cancel_token() -> None:
    token = _FakeCancelToken()
    assert not token.is_cancelled()
    token.cancel()
    assert token.is_cancelled()


class _EmitFaker:
    """用于模拟 ``emit`` 调用失败的 callable。"""

    def __init__(self, exc: Exception | None = None) -> None:
        self.exc = exc

    def __call__(self, *args: object, **kwargs: object) -> None:
        if self.exc is not None:
            raise self.exc


def test_emit_task_event_on_error_log_swallows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("actant.effects.emit", _EmitFaker(RuntimeError("emit boom")))
    result = _emit_task_event("started", "t1", "wf1", on_error="log")
    assert result is None


def test_emit_task_event_on_error_raise_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    exc = RuntimeError("emit boom")
    monkeypatch.setattr("actant.effects.emit", _EmitFaker(exc))
    with pytest.raises(RuntimeError, match="emit boom"):
        _emit_task_event("started", "t1", "wf1", on_error="raise")


def test_emit_task_event_on_error_collect_returns(monkeypatch: pytest.MonkeyPatch) -> None:
    exc = RuntimeError("emit boom")
    monkeypatch.setattr("actant.effects.emit", _EmitFaker(exc))
    result = _emit_task_event("started", "t1", "wf1", on_error="collect")
    assert result is exc


# ───────────────────────── _EventTaskGrouper.close() 显式 join 测试 ─────────────────────────


def _render_via_emit(
    kind: str, task_id: str, workflow_id: str, kwargs: dict[str, object]
) -> None:
    """测试用渲染器：等价于 Runtime 传入的 ``_publish_task_event``（上下文绑定除外）。"""
    _emit_task_event(kind, task_id, workflow_id, **kwargs)




def test_event_task_grouper_close_joins_flush_thread() -> None:
    """close() 应显式 join 后台 flush 线程，避免线程泄漏。"""
    from actant._internal.tasks.helpers import _EventTaskGrouper

    grouper = _EventTaskGrouper(render=_render_via_emit, flush_interval_ms=1, flush_threshold=100)
    flush_thread = grouper._flush_thread
    assert flush_thread is not None
    assert flush_thread.is_alive()

    grouper.close()

    # flush 线程应已退出（不再是 alive）。
    assert not flush_thread.is_alive(), "flush thread should be joined after close()"
    # 重复 close 应为 no-op（不阻塞、不抛异常）。
    grouper.close()
    assert grouper._flush_thread is None


def test_event_task_grouper_flush_serializes_concurrent_batches() -> None:
    """并发 flush 不得交错派发：后一批必须等前一批派发完。

    ``buffer`` 的锁只保护「取批」，不保护「派发」。两个 flush 并发时，各自取走
    一批后交错执行 ``_render``，订阅者看到的事件顺序就与入队顺序相反。
    ``_flush_lock`` 把「取批 + 派发」串成一整段，本用例守住这条不变量。
    """
    from actant._internal.tasks.helpers import _EventTaskGrouper

    rendered: list[str] = []
    first_started = threading.Event()
    release_first = threading.Event()

    def _render(kind: str, task_id: str, workflow_id: str, kwargs: dict[str, object]) -> None:
        if task_id == "first":
            first_started.set()
            release_first.wait(timeout=5.0)
        rendered.append(task_id)

    grouper = _EventTaskGrouper(render=_render, flush_interval_ms=0, flush_threshold=100)
    grouper.add("started", "first", "wf1")

    first_flush = threading.Thread(target=grouper.flush)
    first_flush.start()
    assert first_started.wait(timeout=2.0), "first group should have entered render"

    grouper.add("started", "second", "wf1")
    second_flush = threading.Thread(target=grouper.flush)
    second_flush.start()
    # 第一批仍卡在 render 上：第二批必须被 _flush_lock 挡住。
    time.sleep(0.2)
    assert rendered == [], "second flush interleaved with the in-flight group"

    release_first.set()
    first_flush.join(timeout=5.0)
    second_flush.join(timeout=5.0)
    assert rendered == ["first", "second"], "batches must dispatch in admission order"
    grouper.close()


def test_event_task_grouper_close_flushes_pending_events(monkeypatch: pytest.MonkeyPatch) -> None:
    """close() 应派发 close 前入队但未被后台线程处理的事件。"""
    from actant._internal.tasks.helpers import _EventTaskGrouper

    emitted: list[tuple[str, str]] = []
    monkeypatch.setattr(
        "actant.effects.emit",
        lambda *args, **kwargs: emitted.append((args[0] if args else "", args[1] if len(args) > 1 else "")),
    )

    # 仅按 threshold flush（interval=0 不启动后台线程），确保事件滞留 buffer。
    grouper = _EventTaskGrouper(render=_render_via_emit, flush_interval_ms=0, flush_threshold=100)
    grouper.add("started", "t1", "wf1")
    grouper.add("completed", "t1", "wf1")
    assert emitted == [], "no threshold flush should have fired yet"

    grouper.close()
    # close 应派发所有滞留事件。
    assert len(emitted) == 2, f"expected 2 events flushed on close, got {len(emitted)}"


def test_event_task_grouper_drops_oldest_when_buffer_exceeds_limit() -> None:
    """慢 handler 下 buffer 必须有界：超限丢最旧，保留最近事件。"""
    from actant._internal.tasks.helpers import _EventTaskGrouper

    grouper = _EventTaskGrouper(
        render=lambda *_args, **_kwargs: None,
        flush_interval_ms=0,
        flush_threshold=1_000,
        max_buffer_size=3,
    )
    for index in range(5):
        grouper.add("started", f"t{index}", "wf1")

    assert [event[1] for event in grouper._buffer] == ["t2", "t3", "t4"]
    assert grouper.dropped == 2
    grouper.close()


def test_event_task_grouper_close_aborts_join_on_stuck_flush(monkeypatch: pytest.MonkeyPatch) -> None:
    """close() 在 flush 线程卡死时应放弃 join 并记录 warning（按 join 超时）。"""
    from actant._internal.tasks import helpers as helpers_module
    from actant._internal.tasks.helpers import _EventTaskGrouper

    # 缩短 join 超时到 0.3s，使测试快速验证超时分支。
    monkeypatch.setattr(
        helpers_module, "_EVENT_BATCHER_CLOSE_JOIN_TIMEOUT", 0.3
    )

    # 永久阻塞的 emit：flush 线程进入 emit 后不会自行退出，
    # close 的 join 必然超时。
    blocker = threading.Event()

    def _stuck_emit(*args: object, **kwargs: object) -> None:
        # 永久等待直到测试结束释放 blocker（或进程退出）。
        blocker.wait(timeout=30.0)

    monkeypatch.setattr("actant.effects.emit", _stuck_emit)

    grouper = _EventTaskGrouper(render=_render_via_emit, flush_interval_ms=1, flush_threshold=100)
    flush_thread = grouper._flush_thread
    assert flush_thread is not None
    # 等待后台线程进入第一次 flush（卡在 emit 上）。
    grouper.add("started", "t1", "wf1")
    time.sleep(0.05)

    # close 应在 ~0.3s 超时后放弃 join 并返回（不抛异常）。
    start = time.monotonic()
    grouper.close()
    elapsed = time.monotonic() - start
    # 实际等待应接近 0.3s（join 超时）；放宽下限避免抖动。
    assert elapsed >= 0.25, f"close should wait ~0.3s for stuck flush, got {elapsed:.2f}s"
    assert elapsed < 2.0, f"close should not block much longer than 0.3s, got {elapsed:.2f}s"

    # 释放阻塞，让后台线程退出（避免泄漏到其他测试）。
    blocker.set()
    flush_thread.join(timeout=2.0)


def test_event_task_grouper_flush_failure_is_logged_at_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """渲染失败会丢事件，至少必须在 WARNING 级别可见。

    flush 先把 buffer 清空再逐条渲染，单条失败不会回灌；只记 DEBUG 会让
    订阅者事件在默认日志级别下静默消失。
    """
    import logging

    from actant._internal.tasks.helpers import _EventTaskGrouper

    def _boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("render failed")

    grouper = _EventTaskGrouper(render=_boom, flush_interval_ms=0, flush_threshold=100)
    grouper.add("started", "t-grouper", "wf1")
    with caplog.at_level(logging.WARNING, logger="actant.tasks"):
        grouper.flush()

    assert any(
        r.levelno >= logging.WARNING and "EventTaskGrouper" in r.getMessage()
        for r in caplog.records
    ), "渲染失败必须留下 WARNING 级记录，否则事件是无声丢失"


def test_attach_worker_traceback_keeps_type_and_appends_stack() -> None:
    """跨进程回传的异常必须带上 worker 侧调用栈。

    异常对象只序列化类型与 args（traceback 不可 pickle），不附加的话提交方
    只看得到自己的 raise 点。单消息异常追加进消息，类型保持不变。
    """
    from actant._internal.tasks.helpers import _attach_worker_traceback

    def inner() -> None:
        raise ValueError("boom")

    try:
        inner()
    except ValueError as exc:
        attached = _attach_worker_traceback(exc)

    assert isinstance(attached, ValueError)
    text = str(attached)
    assert text.startswith("boom")
    assert "--- worker traceback ---" in text
    assert "in inner" in text


def test_attach_worker_traceback_uses_notes_for_multi_arg() -> None:
    """``OSError(errno, strerror)`` 这类多参数异常不改写 args（保留 errno）."""
    from actant._internal.tasks.helpers import _attach_worker_traceback

    try:
        raise OSError(2, "no such file")
    except OSError as exc:
        attached = _attach_worker_traceback(exc)

    assert isinstance(attached, OSError)
    assert attached.errno == 2
    assert attached.strerror == "no such file"
    if hasattr(attached, "add_note"):  # 3.11+
        assert any("worker traceback" in note for note in attached.__notes__)
    else:  # 3.10：退回追加参数
        assert any("worker traceback" in str(arg) for arg in attached.args)
