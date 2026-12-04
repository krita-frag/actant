"""任务结果帧的唯一编解码实现。

帧布局（worker → 父进程 / 跨节点控制面）：

- 成功帧正文：``[1B 0x01][cloudpickle(payload)]``；
- 失败帧正文：``[1B 0x00][2B len(text)][utf-8 text][cloudpickle(异常)]``；
- 引用帧正文：``[1B 0x02][BlobRef wire bytes]``。

**终态由帧类型（0x04/0x05/0x06）表达，不由这些标志字节推断**：内核拿到帧即可
决定完成 / 失败 / 取消，无需反序列化。标志字节只是载荷自描述前缀——跨节点中转
与记录读回时，接收方仍需在不知道帧类型的情况下判断"这段字节是值还是异常"。

失败帧的文本摘要（异常类型 + 消息 + 调用栈）服务内核的 ``error`` 字段；异常
载荷独立保留，提交方据此还原同一异常类型。

本模块是该字节格式在 Python 侧的唯一实现；Rust 结算路径
（``runtime/workflow/worker/completion.rs`` 的 ``RESULT_REF_FLAG``、``actant-common``
的 ``common/frames.rs`` 中的 ``split_failure_body``）与 ``RESULT_FLAG_REF`` /
``split_failure_frame`` 是跨语言契约，改名或改布局须两侧同步。
"""

from __future__ import annotations

from typing import Any, Literal

import cloudpickle

from actant.exceptions import ActantError, TaskCancelledError

#: 成功帧标志位。
RESULT_FLAG_SUCCESS = b"\x01"
#: 失败帧标志位（payload 为序列化的异常对象）。
RESULT_FLAG_FAILURE = b"\x00"
#: 结果引用帧标志位（payload 为 BlobRef wire 字节）。
RESULT_FLAG_REF = b"\x02"

ResultKind = Literal["completed", "failed", "cancelled"]


def is_result_ref(frame: bytes) -> bool:
    """帧是否为结果引用帧（``[1B 引用标志][BlobRef]``）。"""
    return frame[0:1] == RESULT_FLAG_REF


def make_result_ref(ref_bytes: bytes) -> bytes:
    """把 ``BlobRef`` wire 编码包装为结果引用帧。"""
    return RESULT_FLAG_REF + ref_bytes


def decode_result_value(frame: bytes) -> Any:
    """解码成功结果帧中的返回值（跳过 1 字节标志）。"""
    if not frame:
        raise ValueError("empty result frame")
    if frame[0:1] != RESULT_FLAG_SUCCESS:
        raise ValueError(f"result frame is not a success frame (flag={frame[0:1]!r})")
    return cloudpickle.loads(frame[1:])


def decode_error_payload(task_id: str, payload: bytes) -> BaseException:
    """把失败任务的错误载荷还原为异常对象。

    解码失败（如执行节点有、提交方没有异常类所在模块，或载荷被截断）
    必须退化为可解释的 :class:`ActantError`：``result()`` 与 ``exception()``
    共用同一入口，保证「任务失败」不会被任一 API 误判为成功。
    """
    try:
        exc = cloudpickle.loads(payload)
    except Exception as e:  # 任何解码失败都必须转成可解释的失败
        return ActantError(f"task {task_id!r} failed (error payload undecodable): {e}")
    if not isinstance(exc, BaseException):
        return ActantError(f"task {task_id!r} failed (error payload is not an exception)")
    return exc


def format_error_text(exc: BaseException) -> str:
    """失败任务的跨进程错误文本：类型 + 消息 + worker 附注。

    `_attach_worker_traceback` 对多参数异常（``OSError(errno, strerror)`` 等）用
    ``add_note`` 附 worker 调用栈——附注**不在** ``str(exc)`` 里。失败帧的文本
    摘要与提交方的 ``error_text`` 都走本函数，避免两处文本漂移。
    """
    text = f"{type(exc).__name__}: {exc}"
    notes = getattr(exc, "__notes__", None)
    if notes:
        text += "\n\n" + "\n".join(notes)
    return text


def make_failure_frame(text: str, payload: bytes) -> bytes:
    """编码失败帧正文：``[1B 0x00][2B len(text)][utf-8 text][payload]``。

    失败帧的**唯一**编码实现；worker 侧只负责序列化异常载荷，布局在此单点定义。
    """
    text_bytes = text.encode("utf-8", "replace")[:0xFFFF]
    return (
        RESULT_FLAG_FAILURE
        + len(text_bytes).to_bytes(2, "little")
        + text_bytes
        + payload
    )


def split_failure_frame(frame: bytes) -> tuple[str, bytes]:
    """拆失败帧正文为 ``(文本摘要, 异常载荷)``。

    布局 ``[1B 0x00][2B len(text)][utf-8 text][pickle 异常]``。`text` 是 worker
    给出的可读摘要（异常类型 + 消息 + 调用栈），供内核填充错误信息——内核不
    解析载荷，摘要必须与载荷并列。Rust 侧
    ``common::frames::split_failure_body`` 是同一布局的另一端实现，
    改名/改序须两侧同步。
    """
    if len(frame) < 3 or frame[0:1] != RESULT_FLAG_FAILURE:
        raise ValueError("not a failure frame")
    text_len = int.from_bytes(frame[1:3], "little")
    text_end = 3 + text_len
    if text_end > len(frame):
        raise ValueError("failure frame text length exceeds frame size")
    return frame[3:text_end].decode("utf-8", errors="replace"), frame[text_end:]


def classify_result_frame(task_id: str, raw: bytes) -> tuple[ResultKind, Any, str]:
    """把结果帧分类为终态三元组 ``(kind, value, error_text)``。

    - ``"completed"``：成功帧或引用帧，``value`` 为 ``None``（载荷按需解码）；
    - ``"cancelled"``：payload 为 ``TaskCancelledError``；
    - ``"failed"``：``value`` 是异常对象（解码失败时为错误文本），
      ``error_text`` 是用于跨进程传输的文本。

    分类是**兜底**：内核已按帧类型判定终态（成功/失败/取消），本函数只在
    拿到未分类的载荷字节时（无句柄回灌、记录读回）才需要重新判定。

    解码失败必须归类为 ``failed`` 而非上抛：结果回调由 Rust 结果泵调用，
    逃逸的异常会让该次结果被丢弃，句柄与编排工作流永久停在 pending。
    因此这里捕获 ``Exception`` 全量（不含 ``BaseException``）。
    """
    if not raw:
        msg = f"empty result frame for task {task_id!r}"
        return "failed", msg, msg
    if is_result_ref(raw):
        # 控制面只传引用：大结果正文在本地/对端 blob store，按需拉取。
        return "completed", None, ""
    flag = raw[0:1]
    if flag == RESULT_FLAG_SUCCESS:
        # 不加载载荷：大结果的原始字节随后直接落 blob（Ref），无需先物化对象。
        return "completed", None, ""
    if flag != RESULT_FLAG_FAILURE:
        msg = (
            f"unknown result frame flag {flag!r} for task {task_id!r} "
            "(expected success/failure marker)"
        )
        return "failed", msg, msg
    try:
        _text, payload_bytes = split_failure_frame(raw)
        payload_obj = cloudpickle.loads(payload_bytes)
    except Exception as exc:  # 任何解码失败都要转成失败终态，不能上抛
        msg = f"undecodable result for task {task_id!r}: {exc}"
        return "failed", msg, msg
    if isinstance(payload_obj, TaskCancelledError):
        return "cancelled", None, ""
    return "failed", payload_obj, format_error_text(payload_obj)
