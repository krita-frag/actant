//! Unit tests extracted from `src/runtime/dispatcher.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.
//!
//! `ProcessTaskDispatcher` 依赖真实 Python worker 子进程，进程级隔离/硬超时/
//! 强杀行为由 Python e2e 测试覆盖（见 `tests/python/`）。本模块聚焦可封闭的
//! 纯 Rust 测试：payload 签名校验（无需子进程）、帧协议常量、trait 默认实现、
//! 取消标志。

use super::*;
use crate::common::frames::MAX_FRAME_BYTES;
use std::collections::BTreeMap;

const TEST_KEY: &[u8] = b"test-key";

fn signed(payload: &[u8]) -> Vec<u8> {
    crate::common::payload::sign(TEST_KEY, payload.to_vec())
}

/// 构造一个不拉取任何 worker 的 dispatcher。`dispatch` 在校验 payload 签名
/// 失败时提前返回，无需任何子进程即可覆盖这些路径。
fn hermetic_dispatcher(key: &[u8]) -> ProcessTaskDispatcher {
    ProcessTaskDispatcher::without_workers(key.to_vec())
}

/// 构造派发入参：只有 `id` 与 `payload` 对本模块的签名校验路径有意义。
fn task_with(id: &str, payload: Vec<u8>) -> crate::common::TaskDefinition {
    let mut task = crate::test_support::contract_task(id, 0);
    task.id = crate::common::TaskId::from(id);
    task.payload = payload;
    task
}

#[test]
fn new_cancel_flag_starts_false() {
    let flag = new_cancel_flag();
    assert!(!flag.is_cancelled());
}

#[test]
fn new_requires_non_empty_worker_program() {
    let err = ProcessTaskDispatcher::new(
        1,
        WorkerLaunchSpec {
            program: String::new(),
            args: Vec::new(),
            env: BTreeMap::new(),
        },
        1000,
        TEST_KEY.to_vec(),
        None,
    );
    assert!(
        matches!(err, Err(ActantError::Config(_))),
        "empty worker_program should be rejected"
    );
}

#[test]
fn new_rejects_zero_workers() {
    let err = ProcessTaskDispatcher::new(
        0,
        WorkerLaunchSpec::default(),
        1000,
        TEST_KEY.to_vec(),
        None,
    );
    assert!(
        matches!(err, Err(ActantError::Config(_))),
        "zero-sized pool must be rejected instead of hanging every dispatch"
    );
}

#[tokio::test]
async fn dispatch_rejects_unsigned_payload() {
    let d = hermetic_dispatcher(TEST_KEY);
    let err = d
        .dispatch(
            &task_with("t", b"raw-unsigned".to_vec()),
            new_cancel_flag(),
            Duration::MAX,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, ActantError::Unauthorized(ref m) if m.contains("payload too short")),
        "expected payload verification error, got: {:?}",
        err
    );
}

#[tokio::test]
async fn dispatch_rejects_tampered_payload() {
    let d = hermetic_dispatcher(TEST_KEY);
    let mut tampered = signed(b"original");
    let last = tampered.len() - 1;
    tampered[last] ^= 0xFF;

    let err = d
        .dispatch(&task_with("t", tampered), new_cancel_flag(), Duration::MAX)
        .await
        .unwrap_err();
    assert!(
        matches!(err, ActantError::Unauthorized(ref m) if m.contains("signature mismatch")),
        "expected signature mismatch error, got: {:?}",
        err
    );
}

#[tokio::test]
async fn dispatch_with_empty_key_rejects_signed_payload() {
    // 空 key 禁用签名，但签名 payload（MAC_PREFIX 开头）应被拒绝，
    // 避免在禁用签名的节点上误处理本应签名的 payload。
    let d = hermetic_dispatcher(&[]);
    let signed_payload = crate::common::payload::sign(b"some-key", b"data".to_vec());

    let err = d
        .dispatch(
            &task_with("t", signed_payload),
            new_cancel_flag(),
            Duration::MAX,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, ActantError::Unauthorized(ref m)
            if m.contains("signing disabled but payload appears signed")),
        "expected signing-disabled rejection, got: {:?}",
        err
    );
}

#[test]
fn shutdown_default_impl_is_noop() {
    // 默认 shutdown 实现不应 panic；对已构造的 dispatcher 调用应安全。
    let d = hermetic_dispatcher(TEST_KEY);
    TaskDispatcher::shutdown(&d);
}

#[test]
fn shutdown_terminates_free_workers() {
    let d = hermetic_dispatcher(TEST_KEY);
    // shutdown 后 shutting_down 标志置位；无 worker 时不 panic。
    d.shutdown();
    assert!(d.shutting_down.load(Ordering::Acquire));
}

#[test]
fn cancel_frame_bytes_layout() {
    // Cancel 帧 = 4 字节小端长度 + 1 字节类型 + force_after_ms(4B LE)
    // + task_id_len(2B LE) + task_id。task_id 供 worker 把迟到取消与
    // 目标任务关联（任务边界上不误杀下一个任务）。长度字段含类型字节，
    // 与 `write_frame` / worker `_read_frame` 约定一致。
    let empty = cancel_frame_bytes(0, "t1").expect("encode cancel frame");
    let expected: Vec<u8> = [
        // 长 = type(1) + force_after(4) + tid_len(2) + tid(2) = 9。
        9u32.to_le_bytes().as_slice(),
        [FRAME_CANCEL].as_slice(),
        0u32.to_le_bytes().as_slice(),
        2u16.to_le_bytes().as_slice(),
        b"t1".as_slice(),
    ]
    .concat();
    assert_eq!(empty, expected);
    let force = cancel_frame_bytes(1500, "").expect("encode cancel frame");
    let expected_force: Vec<u8> = [
        // 长 = type(1) + force_after(4) + tid_len(2) + tid(0) = 7。
        7u32.to_le_bytes().as_slice(),
        [FRAME_CANCEL].as_slice(),
        1500u32.to_le_bytes().as_slice(),
        0u16.to_le_bytes().as_slice(),
    ]
    .concat();
    assert_eq!(force, expected_force);
    assert_eq!(FRAME_CANCEL, 0x02);
    assert_eq!(FRAME_RESULT, 0x04);
    assert_eq!(FRAME_DISPATCH, 0x01);
}

// ───────────────────────── cancel_stdin 克隆与真实子进程投递 ─────────────────────
//
// 协作取消的送达链 = `try_clone_cancel_stdin` 克隆写端 + poller 写帧 + 子进程
// 读到帧后协作退出。Windows 曾因克隆函数返回 `None` 使整条链失效（协作取消
// 从未送达，宽限耗尽一律强杀，on_cancel 钩子永不执行）。下面的用例在真实
// 子进程管道上验证「克隆成功 → 帧完整到达子进程」，任何平台上该链断裂即红。

/// Unix：`cat` 子进程回显验证帧经克隆写端完整到达其 stdin。
#[cfg(unix)]
#[tokio::test]
async fn cancel_stdin_clone_delivers_frame_through_real_child() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn cat");
    let stdin = child.stdin.take().expect("stdin piped");

    let mut clone = ProcessTaskDispatcher::try_clone_cancel_stdin(&stdin)
        .expect("cancel_stdin clone must succeed on supported platforms");
    // 派发写端先行关闭：cat 在读尽缓冲字节后看到 EOF 并退出。
    drop(stdin);

    let frame = cancel_frame_bytes(0, "t1").expect("encode cancel frame");
    let frame_len = frame.len();
    clone
        .write_all(&frame)
        .await
        .expect("write cancel frame through clone");
    clone.flush().await.expect("flush clone");
    drop(clone);

    let mut stdout = child.stdout.take().expect("stdout piped");
    let mut buf = vec![0u8; frame_len];
    tokio::time::timeout(Duration::from_secs(5), stdout.read_exact(&mut buf))
        .await
        .expect("read frame within timeout")
        .expect("read frame");
    assert_eq!(buf, frame);
    let _ = child.kill().await;
}

/// Windows：`DuplicateHandle` 克隆必须成功（返回 `None` 会让协作取消
/// 整体失效）。帧投递语义由 Unix 用例与 Python 冒烟共同覆盖。
#[cfg(not(unix))]
#[tokio::test]
async fn cancel_stdin_clone_succeeds_on_windows() {
    let mut child = Command::new("cmd")
        .args(["/c", "more"])
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn cmd");
    let stdin = child.stdin.take().expect("stdin piped");

    let clone = ProcessTaskDispatcher::try_clone_cancel_stdin(&stdin)
        .expect("cancel_stdin clone must succeed on Windows via DuplicateHandle");
    drop(clone);
    let _ = child.kill().await;
}

// ───────────────────────── send_frame 短写推进（大载荷回归） ─────────────────────
//
// `write_vectored` 是单次写入尝试：pipe 容量（64KB）小于正文时只写入前缀，
// 剩余字节必须按已写偏移显式推进——否则 worker 的 `read_exact` 永久等待
// 截断帧。以下用小缓冲的 tokio duplex 模拟 pipe 容量约束，验证帧字节
// 完整可达（覆盖 >1MB 参数内联的大载荷 Dispatch）。

mod send_frame {
    use super::*;
    use tokio::io::{AsyncReadExt, DuplexStream};

    /// 1MB 确定性正文：远超任何 pipe / duplex 缓冲容量，强制多次短写。
    fn big_body(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    /// 读完整帧（阻塞到写端关闭产生 EOF），返回读到的原始字节。
    async fn drain(mut reader: DuplexStream) -> Vec<u8> {
        let mut received = Vec::new();
        reader
            .read_to_end(&mut received)
            .await
            .expect("read to end");
        received
    }

    #[tokio::test]
    async fn write_frame_delivers_body_beyond_write_buffer() {
        let body = big_body(1024 * 1024);
        let body_expected = body.clone();
        // 4KB 缓冲：每次 poll_write 最多推进 4KB，write_frame 必须自行推进到写完。
        let (reader, mut writer) = tokio::io::duplex(4096);
        let expected_len = FRAME_HEADER_LEN + 1 + body.len();
        let handle =
            tokio::spawn(async move { write_frame(&mut writer, FRAME_DISPATCH, &body).await });
        let received = drain(reader).await;
        // JoinHandle 是 Future（tokio ≥1.39 无 inherent join）：await 得到
        // Result<Result<(), ActantError>, JoinError>，两层分别对应 panic 与 IO 错误。
        handle
            .await
            .expect("write_frame task must not panic")
            .expect("write_frame must succeed");
        assert_eq!(received.len(), expected_len);
        // 帧头：长度 = 1 + body_len（小端），类型 = Dispatch。
        let frame_len = (1 + body_expected.len()) as u32;
        assert_eq!(&received[..FRAME_HEADER_LEN], &frame_len.to_le_bytes());
        assert_eq!(received[FRAME_HEADER_LEN], FRAME_DISPATCH);
        // 正文逐字节一致（无截断 / 无重复）。
        assert_eq!(&received[FRAME_HEADER_LEN + 1..], &body_expected[..]);
    }

    #[tokio::test]
    async fn write_frame_small_body_single_path() {
        // 小帧（< PIPE_BUF）：一次 writev 写完，结果与大帧路径逐字节一致。
        let body = b"tiny payload".to_vec();
        let value = body.clone();
        let (reader, mut writer) = tokio::io::duplex(4096);
        let handle =
            tokio::spawn(async move { write_frame(&mut writer, FRAME_CANCEL, &value).await });
        let received = drain(reader).await;
        handle
            .await
            .expect("write_frame task must not panic")
            .expect("write_frame must succeed");
        let frame_len = (1 + body.len()) as u32;
        let mut expected = frame_len.to_le_bytes().to_vec();
        expected.push(FRAME_CANCEL);
        expected.extend_from_slice(&body);
        assert_eq!(received, expected);
    }
}

// ───────────────────────── 结果帧 → 语义结局 ─────────────────────────
//
// 帧类型是内核判定成败的唯一依据（不反序列化载荷）。失败帧正文自带文本
// 摘要，供 `TaskCompletion::error` 使用；其余字节是宿主编码的异常载荷。

mod outcome {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn failure_body(text: &str, payload: &[u8]) -> Vec<u8> {
        let mut body = vec![0x00u8];
        body.extend_from_slice(&(text.len() as u16).to_le_bytes());
        body.extend_from_slice(text.as_bytes());
        body.extend_from_slice(payload);
        body
    }

    #[test]
    fn success_frame_stays_completed() {
        match outcome_from_frame(FRAME_RESULT, vec![0x01, 9, 9]).unwrap() {
            crate::common::TaskOutcome::Completed(body) => assert_eq!(body, vec![0x01, 9, 9]),
            other => panic!("expected Completed, got {other:?}"),
        }
    }

    #[test]
    fn failed_frame_splits_text_and_payload() {
        let body = failure_body("ValueError: bad", b"PICKLE");
        match outcome_from_frame(FRAME_RESULT_FAILED, body).unwrap() {
            crate::common::TaskOutcome::Failed { error, payload } => {
                assert_eq!(error, "ValueError: bad");
                assert_eq!(payload, b"PICKLE");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[test]
    fn cancelled_frame_is_not_a_failure() {
        let body = failure_body("task cancelled", b"PICKLE");
        assert!(matches!(
            outcome_from_frame(FRAME_RESULT_CANCELLED, body).unwrap(),
            crate::common::TaskOutcome::Cancelled
        ));
    }

    #[test]
    fn truncated_text_length_is_tolerated() {
        // 声明的文本长度超过正文：按实际可得字节截断，不让整帧作废。
        let mut body = vec![0x00u8];
        body.extend_from_slice(&u16::MAX.to_le_bytes());
        body.extend_from_slice(b"short");
        match outcome_from_frame(FRAME_RESULT_FAILED, body).unwrap() {
            crate::common::TaskOutcome::Failed { error, payload } => {
                assert_eq!(error, "short");
                assert!(payload.is_empty());
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn read_frame_rejects_unknown_type() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let mut bytes = 1u32.to_le_bytes().to_vec();
        bytes.push(0x7f);
        writer.write_all(&bytes).await.expect("write frame");
        drop(writer);
        let err = read_frame(&mut reader)
            .await
            .expect_err("unknown frame type must be rejected");
        assert!(err.to_string().contains("unexpected frame type"), "{err}");
    }
}

// ───────────────────────── read_frame 长度上限（伪帧头 OOM 回归） ─────────────────────────

mod read_frame {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn header(frame_len: u32, msg_type: u8) -> Vec<u8> {
        let mut bytes = frame_len.to_le_bytes().to_vec();
        bytes.push(msg_type);
        bytes
    }

    #[tokio::test]
    async fn rejects_u32_max_length_before_allocating() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        // 只投递 5 字节伪帧头：读端若先按长度分配，这里会尝试 4GiB。
        writer
            .write_all(&header(u32::MAX, FRAME_RESULT))
            .await
            .expect("write header");
        drop(writer);
        let err = read_frame(&mut reader)
            .await
            .expect_err("oversized length must be rejected");
        assert!(
            err.to_string().contains("exceeds protocol limit"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn rejects_length_one_above_limit() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let oversized = (MAX_FRAME_BYTES + 1) as u32;
        writer
            .write_all(&header(oversized, FRAME_RESULT))
            .await
            .expect("write header");
        drop(writer);
        assert!(read_frame(&mut reader).await.is_err());
    }

    #[tokio::test]
    async fn rejects_zero_length() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        writer
            .write_all(&header(0, FRAME_RESULT))
            .await
            .expect("write header");
        drop(writer);
        let err = read_frame(&mut reader)
            .await
            .expect_err("zero length must be rejected");
        assert!(err.to_string().contains("invalid frame length"), "{err}");
    }

    #[tokio::test]
    async fn reads_body_for_valid_frame() {
        let body = b"result payload".to_vec();
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let mut bytes = header((1 + body.len()) as u32, FRAME_RESULT);
        bytes.extend_from_slice(&body);
        writer.write_all(&bytes).await.expect("write frame");
        drop(writer);
        assert_eq!(
            read_frame(&mut reader).await.unwrap(),
            Some((FRAME_RESULT, body))
        );
    }

    #[tokio::test]
    async fn clean_eof_returns_none() {
        let (writer, mut reader) = tokio::io::duplex(64);
        drop(writer);
        assert_eq!(read_frame(&mut reader).await.unwrap(), None);
    }
}

// ───────────────────────── 取消轮询器契约（TOCTOU 回归） ─────────────────────────
//
// 取消轮询器契约（TOCTOU 防护）：若结果臂在 poller「检查 active 之后、写 Cancel 帧之前」
// 释放 worker 复用，过期 Cancel 帧会滞留在复用 worker 的 stdin 上误杀下一任务。契约：
//   1) 所有处置 worker 的路径必须经 `stop_cancel_poller`（shutdown + 等待写端归还）
//      后才释放/复用 worker；
//   2) `stop_cancel_poller` 返回 `maybe_written == false` ⇒ worker stdin 上不可能
//      残留任何字节；返回 `true` ⇒ 可能残留（完整或部分）Cancel 帧，必须回收。
// 以下测试用真实 pipe 模拟 worker stdin 验证该不变量（仅 Unix：Cancel 帧走
// dup 写端，是 Unix 专属路径）。

#[cfg(unix)]
mod cancel_poller {
    use super::*;

    // 变参 `fcntl` 必须经 libc crate 调用：手工声明的变参 extern 在当前工具链上
    // 会丢失第三个实参（F_SETFL 静默失效，本 fixture 的非阻塞前提随之破坏）。
    // 定参符号 read/pipe/close 一并走 libc，保持声明单点。

    /// 创建非阻塞读端 pipe，返回 `(读端 fd, tokio 写端 File)`。
    fn pipe_fixture() -> (std::os::raw::c_int, tokio::fs::File) {
        let mut fds = [0 as std::os::raw::c_int; 2];
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0, "pipe(2) failed");
        let flags = unsafe { libc::fcntl(fds[0], libc::F_GETFL) };
        assert!(flags >= 0, "fcntl(F_GETFL) failed");
        assert_eq!(
            unsafe { libc::fcntl(fds[0], libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0,
            "fcntl(F_SETFL) failed"
        );
        // SAFETY: fds[1] 是 pipe(2) 新建的写端，所有权移入 File。
        let write_end = unsafe { std::fs::File::from_raw_fd(fds[1]) };
        (fds[0], tokio::fs::File::from_std(write_end))
    }

    /// 非阻塞读一次：pipe 上无数据/写端已关返回 `None`，否则返回已读字节。
    ///
    /// 注：pipe 空且写端已关时 `read` 返回 0（EOF），与 EAGAIN 一并视为无数据。
    fn read_once(fd: std::os::raw::c_int) -> Option<Vec<u8>> {
        let mut buf = [0u8; 16];
        // SAFETY: fd 有效且 buf 足以容纳一次读取。
        let n = unsafe { libc::read(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if n > 0 {
            Some(buf[..n as usize].to_vec())
        } else {
            None
        }
    }

    /// poller 测试脚手架的返回元组：shutdown 发送端、poller 句柄、写端归还
    /// 接收端、active 与 writing 共享标记。
    type PollerFixture = (
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
        tokio::sync::oneshot::Receiver<Option<tokio::fs::File>>,
        Arc<AtomicBool>,
        Arc<AtomicBool>,
    );

    fn spawn(write_end: tokio::fs::File, flag: &CancelFlag) -> PollerFixture {
        let active = Arc::new(AtomicBool::new(true));
        let writing = Arc::new(AtomicBool::new(false));
        let (handle, rx, shutdown_tx) = ProcessTaskDispatcher::spawn_cancel_poller(
            Some(write_end),
            flag.clone(),
            active.clone(),
            writing.clone(),
            "t1".to_string(),
        );
        (shutdown_tx, handle, rx, active, writing)
    }

    /// flag 置位且 active 为真：poller 必须写出完整 Cancel 帧，并通过 writing
    /// 标记如实上报「可能已写帧」。
    #[tokio::test]
    async fn poller_writes_cancel_frame_and_reports_written() {
        let (read_fd, write_end) = pipe_fixture();
        let flag = new_cancel_flag();
        flag.request(0);
        let (_shutdown_tx, handle, rx, _active, writing) = spawn(write_end, &flag);

        let (cancel_stdin, maybe_written) = tokio::time::timeout(Duration::from_secs(2), async {
            let cs = rx.await.expect("poller must hand back cancel_stdin");
            (cs, writing.load(Ordering::Acquire))
        })
        .await
        .expect("poller should finish within timeout");
        assert!(maybe_written, "writing flag must be set after Cancel write");
        assert!(
            cancel_stdin.is_some(),
            "poller must hand back the write end"
        );
        assert_eq!(
            read_once(read_fd).as_deref(),
            Some(
                cancel_frame_bytes(0, "t1")
                    .expect("encode cancel frame")
                    .as_slice()
            ),
            "poller must write the exact Cancel frame (force_after + task_id)"
        );
        let _ = handle.await;
        unsafe { libc::close(read_fd) };
    }

    /// flag 置位但 active 已为假：poller 不得写帧，writing 保持 false。
    #[tokio::test]
    async fn poller_skips_write_when_session_inactive() {
        let (read_fd, write_end) = pipe_fixture();
        let flag = new_cancel_flag();
        flag.request(0);
        let (_shutdown_tx, handle, rx, active, writing) = spawn(write_end, &flag);
        active.store(false, Ordering::Relaxed);

        let (cancel_stdin, maybe_written) = tokio::time::timeout(Duration::from_secs(2), async {
            let cs = rx.await.expect("poller must hand back cancel_stdin");
            (cs, writing.load(Ordering::Acquire))
        })
        .await
        .expect("poller should finish within timeout");
        assert!(!maybe_written, "inactive session must not enter write path");
        assert!(
            cancel_stdin.is_some(),
            "poller must still hand back the write end"
        );
        assert!(read_once(read_fd).is_none(), "no frame may be written");
        let _ = handle.await;
        unsafe { libc::close(read_fd) };
    }

    /// 核心回归（循环压测）：`stop_cancel_poller` 返回 clean（maybe_written ==
    /// false）时，worker stdin（此处为 pipe）上绝不允许残留任何字节。
    ///
    /// 每轮在 poller 休眠窗口内声明会话结束并停止，覆盖「结果臂先于 poller
    /// 唤醒完成释放」的竞态路径。
    #[tokio::test]
    async fn stop_cancel_poller_clean_exit_leaves_no_stale_frame() {
        for _ in 0..200 {
            let (read_fd, write_end) = pipe_fixture();
            let flag = new_cancel_flag();
            let (shutdown_tx, canceller, rx, _active, writing) = spawn(write_end, &flag);

            // 结果臂：立即声明会话结束，随后必须等待 poller 归还写端退出。
            //（stop_cancel_poller 内部 shutdown + await，返回后 poller 不可能再写。）
            let (cancel_stdin, maybe_written) =
                ProcessTaskDispatcher::stop_cancel_poller(shutdown_tx, canceller, rx, &writing)
                    .await;
            drop(cancel_stdin);

            assert!(
                !maybe_written,
                "flag never set: poller must not have entered the write path"
            );
            assert_eq!(
                read_once(read_fd),
                None,
                "clean stop must leave no stale frame on the worker stdin"
            );
            unsafe { libc::close(read_fd) };
        }
    }

    /// 核心回归（循环压测，flag 置位变体）：停止前瞬时置位取消标志。无论 poller
    /// 是否抢在被 abort 前完成写帧，输出都必须自洽：
    /// `maybe_written == true` ⇒ pipe 上恰有一个完整 Cancel 帧；
    /// `maybe_written == false` ⇒ pipe 上没有任何字节。
    #[tokio::test]
    async fn stop_cancel_poller_reports_and_pipe_state_agree() {
        for i in 0..200 {
            let (read_fd, write_end) = pipe_fixture();
            let flag = new_cancel_flag();
            let (shutdown_tx, canceller, rx, _active, writing) = spawn(write_end, &flag);
            if i % 2 == 0 {
                flag.request(0);
            }

            let (cancel_stdin, maybe_written) =
                ProcessTaskDispatcher::stop_cancel_poller(shutdown_tx, canceller, rx, &writing)
                    .await;
            drop(cancel_stdin);

            if maybe_written {
                assert_eq!(
                    read_once(read_fd).as_deref(),
                    Some(
                        cancel_frame_bytes(0, "t1")
                            .expect("encode cancel frame")
                            .as_slice()
                    ),
                    "written report must correspond to a full Cancel frame on the pipe"
                );
            } else {
                assert_eq!(
                    read_once(read_fd),
                    None,
                    "clean report must correspond to an empty pipe"
                );
            }
            unsafe { libc::close(read_fd) };
        }
    }
}

// ─────────────────── worker 池存活校验与写失败重试 ───────────────────

#[cfg(unix)]
fn sh_worker(script: &str, env: BTreeMap<String, String>) -> WorkerLaunchSpec {
    WorkerLaunchSpec::new(
        "sh".to_string(),
        vec!["-c".to_string(), script.to_string()],
        env,
    )
}

/// 空闲 worker 在池中死亡后，`pop_worker` 必须丢弃它并返回替补，
/// 而不是把死进程交给 dispatch 后触发一次无意义的 crash failover。
#[cfg(unix)]
#[tokio::test]
async fn pop_worker_discards_exited_worker_and_spawns_replacement() {
    let d = ProcessTaskDispatcher::new(
        1,
        sh_worker("exec sleep 60", BTreeMap::new()),
        50,
        Vec::new(),
        None,
    )
    .unwrap();

    let mut dead = d.free_workers.lock().pop_front().expect("one worker");
    let dead_id = dead.child.id();
    dead.child.start_kill().expect("kill idle worker");
    dead.child.wait().await.expect("reap idle worker");
    d.free_workers.lock().push_back(dead);

    let mut live = d.pop_worker().await.expect("replacement worker");
    assert_ne!(
        live.child.id(),
        dead_id,
        "pop_worker must not hand out the exited worker"
    );

    live.child.start_kill().expect("kill replacement");
    live.child.wait().await.expect("reap replacement");
    d.shutdown();
}

/// Dispatch 帧写入失败（worker 在领用后恰好退出）时必须换 worker 重试一次。
/// 重试成功的判定是进入正常的结果等待并由短超时结束，而不是返回
/// `worker terminated before dispatch`。
#[cfg(unix)]
#[tokio::test]
async fn dispatch_retries_once_when_worker_stdin_is_closed() {
    let base = std::env::temp_dir().join(format!("actant-dispatch-retry-{}", std::process::id()));
    let state = base.with_extension("state");
    let ready = base.with_extension("ready");
    let _ = std::fs::remove_file(&state);
    let _ = std::fs::remove_file(&ready);

    let script = r#"if [ -f "$ACTANT_RETRY_STATE" ]; then exec cat >/dev/null; else exec 0<&-; : > "$ACTANT_RETRY_READY"; exec sleep 60; fi"#;
    let mut env = BTreeMap::new();
    env.insert(
        "ACTANT_RETRY_STATE".to_string(),
        state.to_string_lossy().into_owned(),
    );
    env.insert(
        "ACTANT_RETRY_READY".to_string(),
        ready.to_string_lossy().into_owned(),
    );

    let d =
        ProcessTaskDispatcher::new(1, sh_worker(script, env), 50, TEST_KEY.to_vec(), None).unwrap();

    // 等第一个 worker 确认已关闭 stdin：只有此时写入才必然 EPIPE。
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !ready.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "first worker did not close stdin in time"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let err = d
        .dispatch(
            &task_with("t", signed(b"payload")),
            new_cancel_flag(),
            Duration::from_millis(200),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, ActantError::Timeout(_)),
        "expected write retry to reach a live worker and time out, got: {err:?}"
    );

    d.shutdown();
    let _ = std::fs::remove_file(&state);
    let _ = std::fs::remove_file(&ready);
}

/// 回归（cancel_stdin 丢失）：复用 worker 的第二个任务取消时，poller 必须仍持有
/// 独立取消写端——协作 worker 在宽限期内以结果帧响应（结果臂赢得并发），
/// worker 复用而非「宽限耗尽 + 杀进程 + 替补」。写端只在 poller future 内，
/// 若依赖 abort 结束 poller，fd 随 future drop 关闭且复用路径不会重建。
#[cfg(unix)]
#[tokio::test]
async fn reused_worker_keeps_cooperative_cancel() {
    let base = std::env::temp_dir().join(format!("actant-dispatch-coop-{}", std::process::id()));
    let counter = base.with_extension("cnt");
    let seen_prefix = base.with_extension("seen");
    let seen1 = std::path::PathBuf::from(format!("{}.1", seen_prefix.display()));
    let seen2 = std::path::PathBuf::from(format!("{}.2", seen_prefix.display()));
    let _ = std::fs::remove_file(&counter);
    let _ = std::fs::remove_file(&seen1);
    let _ = std::fs::remove_file(&seen2);

    // 帧协议 sh worker：每轮消费一个 Dispatch 帧（单次 read 返回整帧）；首个
    // 任务立即回空结果帧，后续任务等 Cancel 帧（5 字节）到达后再回结果帧
    // （协作取消的响应路径，与 Python worker 契约一致）。
    //
    // `seen.$n` 必须在**消费掉 Dispatch 帧之后**才创建：测试侧据此置取消标志。
    // 若写在 read 之前，标志可能在派发帧仍留在管道时就已置位，取消帧与派发帧
    // 会一起被同一次 `dd bs=4096` 吞掉，worker 随后的 5 字节 read 永远等不到
    // 数据——协作取消退化成「宽限耗尽 + 强杀」，测的就不是生产行为了。
    let script = r#"
while : ; do
  n=$(cat "$ACTANT_COOP_COUNT" 2>/dev/null || echo 0)
  n=$((n+1)); echo $n > "$ACTANT_COOP_COUNT"
  dd bs=4096 count=1 of=/dev/null 2>/dev/null
  : > "$ACTANT_COOP_SEEN.$n"
  if [ "$n" != "1" ]; then
    dd bs=5 count=1 of=/dev/null 2>/dev/null
  fi
  printf '\001\000\000\000\004'
done
"#;
    let mut env = BTreeMap::new();
    env.insert(
        "ACTANT_COOP_COUNT".to_string(),
        counter.to_string_lossy().into_owned(),
    );
    env.insert(
        "ACTANT_COOP_SEEN".to_string(),
        seen_prefix.to_string_lossy().into_owned(),
    );
    let d = ProcessTaskDispatcher::new(1, sh_worker(script, env), 1500, TEST_KEY.to_vec(), None)
        .unwrap();

    // 任务一正常完成：worker 经结果臂归还复用，**写端必须一并归还**——
    // 若靠 abort 结束 poller，写端 fd 随 future drop 关闭，复用 worker 的
    // cancel_stdin 恒为 None。
    d.dispatch(
        &task_with("t", signed(b"payload")),
        new_cancel_flag(),
        Duration::from_secs(5),
    )
    .await
    .expect("first task completes");
    assert!(
        d.free_workers
            .lock()
            .front()
            .is_some_and(|w| w.cancel_stdin.is_some()),
        "reused worker must retain its cancel_stdin write end"
    );

    // 任务二：等 worker 消费掉 Dispatch 帧（pipe 干净）后再置取消标志，
    // 保证 poller 写入的 Cancel 帧是 worker 的下一个输入。
    let flag = new_cancel_flag();
    let setter = {
        let flag = flag.clone();
        let seen2 = seen2.clone();
        tokio::spawn(async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while !seen2.exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "worker did not consume the second dispatch frame"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            flag.request(0);
        })
    };
    let started = std::time::Instant::now();
    let result = d
        .dispatch(
            &task_with("t", signed(b"payload")),
            flag.clone(),
            Duration::from_secs(5),
        )
        .await;
    setter.await.expect("flag setter must not panic");

    // 协作取消：worker 以结果帧响应 → dispatch 正常返回，耗时远小于宽限期。
    // 写过 Cancel 帧的 worker 会被回收替补（无法排除残留帧，既有 TOCTOU 设计），
    // 因此不断言 pid 复用；「写端归还」已由任务一后的断言锁定。
    assert!(
        result.is_ok(),
        "cooperative cancel must resolve via result frame, got: {:?}",
        result.err()
    );
    assert!(
        started.elapsed() < Duration::from_millis(1000),
        "cooperative cancel must beat the 1500ms grace window, took {:?}",
        started.elapsed()
    );

    d.shutdown();
    let _ = std::fs::remove_file(&counter);
    let _ = std::fs::remove_file(&seen1);
    let _ = std::fs::remove_file(&seen2);
}

/// 替补失败必须收缩信号量：worker 被永久丢弃而许可照常归还的话，后续
/// dispatch 会拿到「幽灵许可」（许可可领而队列无 worker），在空队列上
/// 反复触发 crash failover。许可守卫应在 Drop 时认领赤字并 forget。
#[cfg(unix)]
#[tokio::test]
async fn dispatch_after_lost_worker_without_replacement_shrinks_permits() {
    let mut d = ProcessTaskDispatcher::new(
        1,
        sh_worker("exec sleep 60", BTreeMap::new()),
        50,
        TEST_KEY.to_vec(),
        None,
    )
    .unwrap();
    assert_eq!(d.slots.available_permits(), 1);

    // 杀死空闲队列中的唯一 worker 并放回，模拟空闲期崩溃。
    let mut dead = d.free_workers.lock().pop_front().expect("one worker");
    dead.child.start_kill().expect("kill idle worker");
    dead.child.wait().await.expect("reap idle worker");
    d.free_workers.lock().push_back(dead);

    // 让替补必然失败：worker 程序指向不存在的二进制。
    d.launch.program = "/nonexistent-actant-worker".into();

    // dispatch 走「丢弃死 worker → 替补失败」路径，返回 Worker 错误；
    // 许可守卫应认领赤字并 forget，而不是把许可归还给不存在的 worker。
    let err = match d
        .dispatch(
            &task_with("t", signed(b"x")),
            new_cancel_flag(),
            Duration::from_secs(5),
        )
        .await
    {
        Ok(_) => panic!("dispatch must fail when no replacement can be spawned"),
        Err(e) => e,
    };
    assert!(matches!(err, ActantError::Worker(_)), "{err}");
    assert_eq!(
        d.slots.available_permits(),
        0,
        "替补失败后许可数必须等于存活 worker 数（0）"
    );
    d.shutdown();
}

/// 空闲队列在等待预算内始终为空时，pop_worker 必须返回错误走 crash
/// failover 语义，而不是 1ms 自旋永久挂起派发（且 dispatch 的超时臂
/// 此刻尚未开始计时，挂起永远不会超时）。
#[tokio::test]
async fn pop_worker_bounded_wait_on_persistently_empty_queue() {
    let d = hermetic_dispatcher(TEST_KEY);
    let started = std::time::Instant::now();
    let err = match d.pop_worker().await {
        Ok(_) => panic!("pop_worker must fail on persistently empty queue"),
        Err(e) => e,
    };
    let elapsed = started.elapsed();
    assert!(matches!(err, ActantError::Worker(_)), "{err}");
    assert!(
        elapsed >= EMPTY_QUEUE_PATIENCE,
        "必须等待满预算后才报错，实际 {elapsed:?}"
    );
    assert!(
        elapsed < EMPTY_QUEUE_PATIENCE + Duration::from_secs(2),
        "等待不得远超预算，实际 {elapsed:?}"
    );
}

#[tokio::test]
async fn disabled_dispatcher_rejects_dispatch_without_spawning_worker() {
    let dispatcher = DisabledTaskDispatcher;
    let err = dispatcher
        .dispatch(
            &task_with("submit-only", Vec::new()),
            CancelFlag::new(),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
}
