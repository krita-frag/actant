//! Worker stdio 帧协议的公开编解码。
//!
//! 这是 Rust 内核与任意语言 worker 之间的唯一字节契约：
//! ``[4B 小端长度(含类型)][1B 类型][正文]``。协议语义见
//! `docs/architecture/framework-contract.md` 第三节。
//!
//! 放在 `actant-common` 而不是 `actant-core`：第三方 worker 只需依赖共享层
//! 即可复用编码器，不必引入 `actant-core` 的执行与网络子系统。

use crate::common::{ActantError, Result};

/// 单帧长度上限（长度字段含类型字节）。读端必须在分配正文缓冲前校验。
pub const MAX_FRAME_BYTES: usize = 256 * 1024 * 1024;

/// 帧头中长度字段的字节数（随后紧跟 1 字节类型）。
pub const FRAME_HEADER_LEN: usize = 4;

/// 父进程 → worker：派发任务，正文为宿主不透明载荷。
pub const FRAME_DISPATCH: u8 = 0x01;
/// 父进程 → worker：取消当前/下一个任务。
pub const FRAME_CANCEL: u8 = 0x02;
/// worker → 父进程：成功结果。
pub const FRAME_RESULT: u8 = 0x04;
/// worker → 父进程：业务失败（正文带文本摘要 + 载荷）。
pub const FRAME_RESULT_FAILED: u8 = 0x05;
/// worker → 父进程：已取消。
pub const FRAME_RESULT_CANCELLED: u8 = 0x06;

/// 失败帧正文的文本前缀长度：`[1B 标志][2B 文本长度][UTF-8 文本]`。
pub const FAILURE_TEXT_HEADER: usize = 3;

/// 编码帧头：`[4B 小端长度(含类型)][1B 类型]`。
///
/// 长度与类型的唯一编码入口：`frame_bytes` 与 dispatcher 的 vectored write
/// 共用，避免两处各自拼帧头而漂移。
///
/// # Errors
/// 正文长度加类型字节后超过 [`MAX_FRAME_BYTES`]，或 `body_len` 溢出 `usize`。
pub fn frame_header(msg_type: u8, body_len: usize) -> Result<[u8; FRAME_HEADER_LEN + 1]> {
    let frame_len = body_len
        .checked_add(1)
        .ok_or_else(|| ActantError::Worker("frame length overflow".into()))?;
    validate_frame_length(frame_len)?;
    let mut header = [0u8; FRAME_HEADER_LEN + 1];
    header[..FRAME_HEADER_LEN].copy_from_slice(&(frame_len as u32).to_le_bytes());
    header[FRAME_HEADER_LEN] = msg_type;
    Ok(header)
}

/// 编码一帧（`[4B 长度(含类型)][1B 类型][正文]`）。
pub fn frame_bytes(msg_type: u8, body: &[u8]) -> Result<Vec<u8>> {
    let header = frame_header(msg_type, body.len())?;
    let mut frame = Vec::with_capacity(header.len() + body.len());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(body);
    Ok(frame)
}

/// 校验读到的长度字段；`len` 含类型字节。
pub fn validate_frame_length(len: usize) -> Result<()> {
    if len < 1 {
        // 方向中立：同一校验同时服务出站写帧与入站读帧。
        return Err(ActantError::Worker(format!(
            "invalid frame length {len}: must include at least the type byte"
        )));
    }
    if len > MAX_FRAME_BYTES {
        return Err(ActantError::Worker(format!(
            "frame length {len} exceeds protocol limit {MAX_FRAME_BYTES}"
        )));
    }
    Ok(())
}

/// `Cancel` 帧正文：`force_after_ms u32 + task_id_len u16 + task_id`。
///
/// 超过 `u16::MAX` 的 task_id 截断：声明长度与正文必须一致，否则 worker
/// 解析失步；截断后的 id 不匹配任何真实任务，取消退化为 no-op。
pub fn cancel_body(force_after_ms: u32, task_id: &str) -> Vec<u8> {
    let tid = task_id.as_bytes();
    let tid_bytes = if tid.len() > u16::MAX as usize {
        &tid[..u16::MAX as usize]
    } else {
        tid
    };
    let mut body = Vec::with_capacity(6 + tid_bytes.len());
    body.extend_from_slice(&force_after_ms.to_le_bytes());
    body.extend_from_slice(&(tid_bytes.len() as u16).to_le_bytes());
    body.extend_from_slice(tid_bytes);
    body
}

/// 解析 `Cancel` 帧正文；`body` 不足 6 字节或 `task_id` 为空时返回空串，
/// 消费方按损坏帧忽略（本侧发出的帧恒携带目标任务 id）。
pub fn parse_cancel_body(body: &[u8]) -> (u32, String) {
    let force_after_ms = if body.len() >= 4 {
        u32::from_le_bytes([body[0], body[1], body[2], body[3]])
    } else {
        0
    };
    let task_id = if body.len() >= 6 {
        let tid_len = u16::from_le_bytes([body[4], body[5]]) as usize;
        let end = (6 + tid_len).min(body.len());
        String::from_utf8_lossy(&body[6..end]).into_owned()
    } else {
        String::new()
    };
    (force_after_ms, task_id)
}

/// 失败/取消帧正文：`[1B 标志=0x00][2B 文本长度][UTF-8 文本][载荷]`。
///
/// 超过 `u16::MAX` 字节的文本截断（长度字段容量上限）；载荷原样保留。
pub fn failure_body(text: &str, payload: &[u8]) -> Vec<u8> {
    let text_bytes = text.as_bytes();
    let text_bytes = if text_bytes.len() > u16::MAX as usize {
        &text_bytes[..u16::MAX as usize]
    } else {
        text_bytes
    };
    let mut body = Vec::with_capacity(FAILURE_TEXT_HEADER + text_bytes.len() + payload.len());
    body.push(0);
    body.extend_from_slice(&(text_bytes.len() as u16).to_le_bytes());
    body.extend_from_slice(text_bytes);
    body.extend_from_slice(payload);
    body
}

/// 拆分失败帧正文为 `(文本摘要, 载荷)`；损坏文本按可得字节截断。
pub fn split_failure_body(mut body: Vec<u8>) -> (String, Vec<u8>) {
    if body.len() < FAILURE_TEXT_HEADER {
        return (String::new(), Vec::new());
    }
    let len = u16::from_le_bytes([body[1], body[2]]) as usize;
    let end = (FAILURE_TEXT_HEADER + len).min(body.len());
    let payload = body.split_off(end);
    (
        String::from_utf8_lossy(&body[FAILURE_TEXT_HEADER..]).into_owned(),
        payload,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_roundtrip() {
        let frame = frame_bytes(FRAME_DISPATCH, b"payload").unwrap();
        assert_eq!(&frame[..4], &(8u32).to_le_bytes());
        assert_eq!(frame[4], FRAME_DISPATCH);
        assert_eq!(&frame[5..], b"payload");
    }

    #[test]
    fn frame_header_layout_matches_frame_bytes() {
        let header = frame_header(FRAME_CANCEL, 6).unwrap();
        assert_eq!(&header[..4], &(7u32).to_le_bytes());
        assert_eq!(header[4], FRAME_CANCEL);
        let frame = frame_bytes(FRAME_CANCEL, b"abcdef").unwrap();
        assert_eq!(&frame[..header.len()], &header);
    }

    #[test]
    fn frame_header_rejects_length_overflow() {
        assert!(frame_header(FRAME_DISPATCH, usize::MAX).is_err());
    }

    #[test]
    fn frame_length_bounds_enforced() {
        assert!(
            validate_frame_length(0).is_err(),
            "length must include type"
        );
        assert!(validate_frame_length(1).is_ok());
        assert!(validate_frame_length(MAX_FRAME_BYTES).is_ok());
        assert!(validate_frame_length(MAX_FRAME_BYTES + 1).is_err());
    }

    #[test]
    fn over_limit_frame_rejected() {
        let body = vec![0u8; MAX_FRAME_BYTES];
        assert!(frame_bytes(FRAME_DISPATCH, &body).is_err());
    }

    #[test]
    fn cancel_roundtrip() {
        let body = cancel_body(1500, "task-1");
        assert_eq!(parse_cancel_body(&body), (1500, "task-1".to_string()));
    }

    #[test]
    fn cancel_body_truncates_overlong_id() {
        let long = "x".repeat(u16::MAX as usize + 10);
        let body = cancel_body(0, &long);
        let (_, id) = parse_cancel_body(&body);
        assert_eq!(id.len(), u16::MAX as usize);
    }

    #[test]
    fn failure_roundtrip() {
        let body = failure_body("boom", b"exc-bytes");
        assert_eq!(body[0], 0);
        let (text, payload) = split_failure_body(body);
        assert_eq!(text, "boom");
        assert_eq!(payload, b"exc-bytes");
    }

    #[test]
    fn truncated_failure_is_lossy_not_panic() {
        let (text, payload) = split_failure_body(vec![0, 9, 0, b'x']);
        assert_eq!(text, "x");
        assert!(payload.is_empty());
    }
}
