"""``actant._internal.tasks.worker`` stdio 帧协议单元测试（不依赖 Runtime/子进程）。

覆盖：pipe 帧读写往返、帧长上限防线（协议损坏判定）、v2 dispatch 载荷截断
严格检查、writev 部分写失败回退语义。跨进程路径由 Python 集成测试与 e2e 派发
测试覆盖。
"""
from __future__ import annotations

import io
import os
import struct
import sys
import threading

import pytest

from actant._internal.tasks.helpers import V2_HEADER_STRUCT
from actant._internal.tasks.worker import (
    _FRAME_HEADER,
    _PAYLOAD_VERSION,
    FRAME_RESULT,
    MAX_FRAME_BYTES,
    _parse_dispatch_payload,
    _read_frame,
    _write_frame,
    _writev_all,
    _WriteVError,
)

# Windows 下 ``os.writev`` 仅 POSIX 可用（生产 ``_write_frame`` 已有无 writev 回退）。
# 依赖 writev 原语的用例在 Windows 跳过，其余用例作为 Windows CI 冒烟。
_windows_skip = pytest.mark.skipif(
    sys.platform == "win32",
    reason="依赖 POSIX os.writev 语义",
)


def _readn(f: io.FileIO, n: int) -> bytes:
    """从 raw fd 流精确读取 ``n`` 字节（FileIO.read 对管道可能短读）。"""
    buf = bytearray(n)
    view = memoryview(buf)
    got = 0
    while got < n:
        r = f.readinto(view[got:])
        if not r:
            raise EOFError("pipe closed before frame complete")
        got += r
    return bytes(buf)


# ───────────────────────── 帧语义（stdio pipe） ─────────────────────────


@_windows_skip
def test_dispatch_frame_pipe_roundtrip() -> None:
    """父端经 pipe 写 Dispatch 帧；worker 端 `_read_frame` 完整读出类型与正文。"""
    p_r, p_w = os.pipe()
    parent_side = io.FileIO(p_w, "wb")
    child_side = io.FileIO(p_r, "rb")
    try:
        body = b"dispatch-body-" * 8
        _writev_all(
            parent_side.fileno(),
            _FRAME_HEADER.pack(1 + len(body), 0x01),
            body,
        )
        parent_side.flush()

        frame = _read_frame(child_side)
        assert frame is not None
        assert frame[0] == 0x01
        assert frame[1:] == body
    finally:
        child_side.close()
        parent_side.close()


@_windows_skip
def test_write_frame_roundtrip_via_pipe() -> None:
    """`_write_frame` 写出的帧（帧头 + 正文）可被对端完整读回。"""
    p_r, p_w = os.pipe()
    child_out = io.FileIO(p_w, "wb")
    parent_in = io.FileIO(p_r, "rb")
    try:
        result = b"result-body-" * 8
        _write_frame(child_out, FRAME_RESULT, result)

        hdr = _readn(parent_in, _FRAME_HEADER.size)
        length, msg_type = _FRAME_HEADER.unpack(hdr)
        assert msg_type == FRAME_RESULT
        assert length == 1 + len(result)
        assert _readn(parent_in, length - 1) == result
    finally:
        child_out.close()
        parent_in.close()


@_windows_skip
def test_write_frame_empty_body() -> None:
    """空正文帧（Cancel）：只写 5 字节帧头。"""
    p_r, p_w = os.pipe()
    child_out = io.FileIO(p_w, "wb")
    parent_in = io.FileIO(p_r, "rb")
    try:
        _write_frame(child_out, FRAME_RESULT, b"")
        hdr = _readn(parent_in, _FRAME_HEADER.size)
        length, msg_type = _FRAME_HEADER.unpack(hdr)
        assert msg_type == FRAME_RESULT
        assert length == 1
    finally:
        child_out.close()
        parent_in.close()


# ───────────────────────── 帧长度上限（协议损坏判定） ─────────────────────────


@_windows_skip
def test_read_frame_rejects_length_over_limit() -> None:
    """帧头长度超过 MAX_FRAME_BYTES 视为协议损坏，抛 ValueError 而非巨量分配。"""
    p_r, p_w = os.pipe()
    child_side = io.FileIO(p_r, "rb")
    parent_side = io.FileIO(p_w, "wb")
    try:
        parent_side.write(_FRAME_HEADER.pack(MAX_FRAME_BYTES + 1, 0x01))
        parent_side.flush()
        with pytest.raises(ValueError, match="exceeds protocol limit"):
            _read_frame(child_side)
    finally:
        child_side.close()
        parent_side.close()


@_windows_skip
def test_read_frame_accepts_length_under_limit() -> None:
    """长度在 MAX_FRAME_BYTES 内的正常帧不受上限检查影响。"""
    p_r, p_w = os.pipe()
    child_side = io.FileIO(p_r, "rb")
    parent_side = io.FileIO(p_w, "wb")
    try:
        body = b"ok"
        parent_side.write(_FRAME_HEADER.pack(1 + len(body), 0x01))
        parent_side.write(body)
        parent_side.flush()
        frame = _read_frame(child_side)
        assert frame is not None
        assert frame[0] == 0x01
        assert frame[1:] == body
    finally:
        child_side.close()
        parent_side.close()


@_windows_skip
def test_read_frame_reports_truncated_body() -> None:
    """正文短于帧头声明长度：抛 EOFError 而非返回残缺帧。"""
    p_r, p_w = os.pipe()
    child_side = io.FileIO(p_r, "rb")
    parent_side = io.FileIO(p_w, "wb")
    try:
        parent_side.write(_FRAME_HEADER.pack(1 + 8, 0x01))
        parent_side.write(b"abc")
        parent_side.flush()
        parent_side.close()  # 关掉写端 → 读端提前 EOF
        with pytest.raises(EOFError, match="unexpected EOF"):
            _read_frame(child_side)
    finally:
        child_side.close()
        if not parent_side.closed:
            parent_side.close()


# ───────────────────────── dispatch 载荷截断严格检查 ─────────────────────────


def _v2_body(task_id: bytes, workflow_id: bytes, func_payload: bytes) -> bytes:
    return (
        V2_HEADER_STRUCT.pack(_PAYLOAD_VERSION, 0, 0, len(task_id))
        + task_id
        + len(workflow_id).to_bytes(2, "little")
        + workflow_id
        + func_payload
    )


def test_parse_dispatch_payload_rejects_truncated_task_id() -> None:
    """task_id 长度前缀超界：抛 ValueError 而非把后续字段字节当 task_id 解码。"""
    body = _v2_body(b"task-1", b"wf-1", b"payload")
    # 截到 fixed header + 2 字节（不足以容纳声明的 task_id 与 wid_len 头）。
    with pytest.raises(ValueError, match="task_id"):
        _parse_dispatch_payload(body[: V2_HEADER_STRUCT.size + 2])


def test_parse_dispatch_payload_rejects_truncated_workflow_id() -> None:
    """workflow_id 长度前缀超界：抛 ValueError 而非静默截短。"""
    body = _v2_body(b"task-1", b"wf-1", b"payload")
    # 截到 workflow_id 字段中途（保住 task_id 与 wid_len 头，砍掉 wid 一部分）。
    tid_len = len(b"task-1")
    cut = V2_HEADER_STRUCT.size + tid_len + 2 + 1
    with pytest.raises(ValueError, match="workflow_id"):
        _parse_dispatch_payload(body[:cut])


def test_parse_dispatch_payload_valid_body_unchanged() -> None:
    """完整载荷解析结果与字段一一对应（截断检查不改变正常路径行为）。"""
    body = _v2_body(b"task-1", b"wf-1", b"func-bytes")
    retries, delay_ms, task_id, workflow_id, rest = _parse_dispatch_payload(body)
    assert (retries, delay_ms) == (0, 0)
    assert task_id == "task-1"
    assert workflow_id == "wf-1"
    assert rest == b"func-bytes"


# ───────────────────────── writev 部分写失败回退语义 ─────────────────────────


@_windows_skip
def test_write_frame_falls_back_when_nothing_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """writev 首次调用即失败（未写出任何字节）：安全回退拼接重写，帧完整。"""
    p_r, p_w = os.pipe()
    child_out = io.FileIO(p_w, "wb")
    parent_in = io.FileIO(p_r, "rb")

    def _boom(fileno: int, bufs: list[bytes]) -> int:
        raise BrokenPipeError(32, "Broken pipe")

    monkeypatch.setattr(os, "writev", _boom)
    try:
        body = b"fallback-body"
        _write_frame(child_out, FRAME_RESULT, body)
        hdr = _readn(parent_in, _FRAME_HEADER.size)
        length, msg_type = _FRAME_HEADER.unpack(hdr)
        assert msg_type == FRAME_RESULT
        assert _readn(parent_in, length - 1) == body
    finally:
        child_out.close()
        parent_in.close()


# Windows 上 os.writev 不存在：此测试在 Windows 运行的是**真实生产路径**
# （monkeypatch 仅在 POSIX 上模拟同一缺失），不 skip。
def test_write_frame_falls_back_without_writev(monkeypatch: pytest.MonkeyPatch) -> None:
    """平台无 ``os.writev``：回退拼接写，帧仍完整。"""
    monkeypatch.delattr(os, "writev", raising=False)
    p_r, p_w = os.pipe()
    child_out = io.FileIO(p_w, "wb")
    parent_in = io.FileIO(p_r, "rb")
    try:
        body = b"no-writev"
        _write_frame(child_out, FRAME_RESULT, body)
        hdr = _readn(parent_in, _FRAME_HEADER.size)
        length, msg_type = _FRAME_HEADER.unpack(hdr)
        assert msg_type == FRAME_RESULT
        assert _readn(parent_in, length - 1) == body
    finally:
        child_out.close()
        parent_in.close()


@_windows_skip
def test_writev_all_rejects_zero_progress(monkeypatch: pytest.MonkeyPatch) -> None:
    """``writev`` 返回 0（对端已关的退化情形）必须上抛，不得原地死循环。"""
    monkeypatch.setattr(os, "writev", lambda fileno, bufs: 0)
    with pytest.raises(_WriteVError) as excinfo:
        _writev_all(1, b"abc")
    assert excinfo.value.written == 0
    assert "returned 0 bytes" in str(excinfo.value)


@_windows_skip
def test_write_frame_raises_when_partial_bytes_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """writev 已写出部分字节后失败：不得回退重写（会重复字节），直接上抛。"""
    p_r, p_w = os.pipe()
    child_out = io.FileIO(p_w, "wb")
    parent_in = io.FileIO(p_r, "rb")

    big_body = b"x" * 200_000  # 超过管道容量，writev 必然经历多轮短写

    call_count = [0]

    def _partial_then_fail(fileno: int, bufs: list[bytes]) -> int:
        call_count[0] += 1
        if call_count[0] == 1:
            return 64 * 1024  # 第一次调用短写成功（部分字节已进 pipe）
        raise BrokenPipeError(32, "Broken pipe")

    monkeypatch.setattr(os, "writev", _partial_then_fail)
    try:
        with pytest.raises(_WriteVError) as excinfo:
            _write_frame(child_out, FRAME_RESULT, big_body)
        # written 为失败前累计的短写字节数；_write_frame 不得回退重写。
        assert excinfo.value.written == 64 * 1024
        # writev 被 mock，pipe 实际为空：证明未发生全量重写。
        os.set_blocking(parent_in.fileno(), False)
        assert parent_in.read() is None
    finally:
        child_out.close()
        parent_in.close()


# ───────────────────────── 取消关联接线（信封 ↔ Cancel 帧） ─────────────────────────


def _rust_cancel_frame_bytes(force_after_ms: int, task_id: str) -> bytes:
    """按 Rust ``cancel_frame_bytes`` 的线上布局构造 Cancel 帧（字节级同构）。

    长度字段含类型字节：type(1) + force_after(4) + task_id_len(2) + task_id，
    与 ``[4B 长度][1B 类型][正文]`` 帧约定及 worker `_read_frame` 一致。
    """
    tid = task_id.encode("utf-8")
    frame_len = 1 + 4 + 2 + len(tid)
    return (
        struct.pack("<I", frame_len)
        + bytes([0x02])
        + struct.pack("<I", force_after_ms)
        + struct.pack("<H", len(tid))
        + tid
    )


def test_cancel_frame_associates_with_envelope_task_id() -> None:
    """端到端取消关联：真实 v2 信封 → `_peek_task_id` → Rust 同构 Cancel 帧
    → `_read_frame` → `_parse_cancel_frame_body` → `_CancelHolder` 置位。

    两条历史断链在此锁定：`_peek_task_id` 头部偏移（读不到 id → 协作取消
    永不生效）与 Cancel 帧长度字段少算类型字节（task_id 截断 1 字节 +
    残留字节令后续帧失步）。
    """
    from actant._internal.tasks.helpers import _build_v2_envelope
    from actant._internal.tasks.worker import (
        _CancelHolder,
        _parse_cancel_frame_body,
        _peek_task_id,
    )

    task_id = "demo.echo-1a2b3c4d"
    envelope = _build_v2_envelope(lambda x: x, (1,), {}, {"task_id": task_id}, task_id)

    # main() 在 set_current 前经 _peek_task_id 从信封头部取 id。
    assert _peek_task_id(envelope) == task_id

    # Cancel 帧走 _read_frame 的长度语义（含类型字节），帧必须被完整消费、
    # 解析出的 task_id 与信封 id 一致。
    pipe_r, pipe_w = os.pipe()
    reader = io.FileIO(pipe_r, "rb")
    writer = io.FileIO(pipe_w, "wb")
    try:
        writer.write(_rust_cancel_frame_bytes(1500, task_id))
        writer.flush()
        writer.close()
        frame = _read_frame(reader)
        assert frame is not None and frame[0] == 0x02
        force_after_ms, parsed_id = _parse_cancel_frame_body(frame[1:])
        assert (force_after_ms, parsed_id) == (1500, task_id)

        # 关联语义：set_current 携带信封 id 后，同 id Cancel 立即置位事件。
        holder = _CancelHolder()
        evt = threading.Event()
        holder.set_current(evt, _peek_task_id(envelope))
        holder.cancel(parsed_id, force_after_ms)
        assert evt.is_set()
        # 长度字段若少算类型字节，此处 read 将读到残留字节（失步表现）：
        # 流必须已耗尽（EOF）。
        assert reader.read(1) == b""
    finally:
        reader.close()
        writer.close()

    # 空 task_id（旧帧兼容形态）：长度 = type(1) + force_after(4) + tid_len(2)。
    legacy = struct.pack("<IBIH", 7, 0x02, 0, 0)
    assert _parse_cancel_frame_body(legacy[5:]) == (0, "")
