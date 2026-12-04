//! 任务 payload 分发与 worker 进程池管理。
//!
//! 进程池是唯一的任务执行后端；模块不感知 worker 的实现语言——可执行文件、
//! 入口参数与环境变量由 [`WorkerLaunchSpec`] 提供，载荷正文对 Rust 不透明。
//!
//! 进程隔离、IPC 帧协议与跨语言契约见 `docs/architecture/worker-model.md`。

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::io::IoSlice;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::Semaphore;

#[cfg(unix)]
use std::os::unix::io::{AsRawFd, FromRawFd};

use crate::common::frames::{
    cancel_body, frame_bytes, frame_header, split_failure_body, validate_frame_length,
    FRAME_CANCEL, FRAME_DISPATCH, FRAME_HEADER_LEN, FRAME_RESULT, FRAME_RESULT_CANCELLED,
    FRAME_RESULT_FAILED,
};
use crate::common::{ActantError, TaskId};
use crate::runtime::events::{EventTap, TapEvent};

/// 取消请求：取消标记 + 强制清理宽限（毫秒）。
///
/// 宽限随 `Cancel` 帧下发到 worker 子进程：清理钩子注册在执行进程的
/// `TaskContext` 上，父进程的定时器无法调用它们。`0` 表示不设置宽限。
#[derive(Clone, Default)]
pub struct CancelFlag {
    cancelled: Arc<AtomicBool>,
    force_after_ms: Arc<AtomicU32>,
}

impl CancelFlag {
    /// 创建一个未取消的标志。
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// 请求取消；`force_after_ms > 0` 时同时记录强制清理宽限。
    pub fn request(&self, force_after_ms: u32) {
        self.force_after_ms.store(force_after_ms, Ordering::Release);
        self.cancelled.store(true, Ordering::Release);
    }

    fn force_after_ms(&self) -> u32 {
        self.force_after_ms.load(Ordering::Acquire)
    }
}

/// 创建一个新鲜的取消标志（初始值为 `false`）。
pub fn new_cancel_flag() -> CancelFlag {
    CancelFlag::new()
}

// 帧类型与正文编解码由 [`crate::common::frames`] 统一定义：
// 该模块是 Rust 内核与任意语言 worker 之间的唯一字节契约，本模块只负责
// 进程池与异步 I/O。

/// 把一帧映射为语义结局。
fn outcome_from_frame(
    msg_type: u8,
    body: Vec<u8>,
) -> crate::common::Result<crate::common::TaskOutcome> {
    use crate::common::TaskOutcome;
    match msg_type {
        FRAME_RESULT => Ok(TaskOutcome::Completed(body)),
        FRAME_RESULT_FAILED => {
            let (error, payload) = split_failure_body(body);
            Ok(TaskOutcome::Failed { error, payload })
        }
        FRAME_RESULT_CANCELLED => {
            // 取消不携带载荷：提交方的取消语义由终态表达。worker 的取消原因
            // 仍在帧内文本里，仅用于本地诊断（`read_frame` 之后没有消费者，
            // 保留解析会引入无用状态）。
            Ok(TaskOutcome::Cancelled)
        }
        other => Err(ActantError::Worker(format!(
            "unexpected result frame type {other}"
        ))),
    }
}

/// `Cancel` 帧：4 字节长度 + 1 字节类型 + 正文。
///
/// 正文布局、`force_after_ms` 与 `task_id` 的作用见
/// `docs/architecture/framework-contract.md` 第三节（帧协议）。宽限必须随帧
/// 下发：用户清理钩子注册在执行进程，父进程的定时器调不到它们。
///
/// 编解码本身在 [`crate::common::frames`]；这里仅做错误归类与
/// 超长 task_id 的可观测降级（截断逻辑见 `cancel_body`）。
fn cancel_frame_bytes(force_after_ms: u32, task_id: &str) -> crate::common::Result<Vec<u8>> {
    if task_id.len() > u16::MAX as usize {
        tracing::warn!(
            len = task_id.len(),
            "task_id exceeds u16 length field; cancel frame carries a truncated id and will not match any task"
        );
    }
    frame_bytes(FRAME_CANCEL, &cancel_body(force_after_ms, task_id))
}

/// `pop_worker` 空闲队列等待预算。许可数 == 存活 worker 数的不变量
/// （由 [`Self::ensure_replacement`] 的收缩维护）保证短暂 TOCTOU 内队列
/// 必有 worker；超过预算仍为空说明池已损坏，返回错误走 crash failover
/// 语义，而不是 1ms 自旋永久挂起派发（且超时臂此刻尚未开始计时）。
const EMPTY_QUEUE_PATIENCE: Duration = Duration::from_secs(2);

/// Cancel poller 持有的子进程 stdin 写端。
///
/// Unix：`dup(2)` 出的 O_NONBLOCK fd 包装为 tokio File（异步写）；
/// Windows：`DuplicateHandle` 克隆出的同步句柄包装为 std File（写帧经
/// spawn_blocking，不阻塞 runtime 线程）。
#[cfg(unix)]
type CancelStdinFile = tokio::fs::File;
#[cfg(not(unix))]
type CancelStdinFile = std::fs::File;

/// 一个 worker 子进程：同一时刻恰好执行一个任务。
struct WorkerProc {
    child: Child,
    /// worker 写端（hot path）：派发独占持有，**无 Mutex**。
    ///
    /// 取消轮询不与派发抢同一把锁——取消通过独立克隆出来的 `cancel_stdin` 写入。
    /// Cancel 帧约 43 字节（< PIPE_BUF 512），Unix 内核保证原子写入不会与
    /// hot-path 写交错（任何 < PIPE_BUF 单次 write 到 pipe 均为原子）。
    stdin: ChildStdin,
    /// 取消帧的独立写端（Unix: dup(2)；Windows: DuplicateHandle），仅供
    /// `spawn_cancel_poller` 使用。
    cancel_stdin: Option<CancelStdinFile>,
    /// stdout 由当前在途的分发独占读取；空闲时缓存于此供复用。
    stdout: ChildStdout,
}

/// 把一帧（``[4B 长度][1B 类型][正文]``）完整写入 `writer`。
///
/// `write_vectored` 是**单次写入尝试**：pipe 容量（默认 64KB）小于帧大小时
/// 只写入前缀就返回短写计数，剩余字节必须按已写偏移显式推进——否则 worker
/// 的 `read_exact` 会永久等待一条被截断的帧（大载荷 Dispatch 挂死的根源）。
/// 首次 `write_vectored` 保住小帧（≤ pipe 容量）的单 syscall 快路径；短写后
/// 剩余正文经 `write_all` 循环推进。
///
/// 独立为自由函数以便注入任意 `AsyncWrite`（tokio duplex 等）做封闭测试。
async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg_type: u8,
    body: &[u8],
) -> Result<(), ActantError> {
    let header = frame_header(msg_type, body.len())?;
    let total = header.len() + body.len();
    let iov = [IoSlice::new(&header), IoSlice::new(body)];
    let mut written = writer
        .write_vectored(&iov)
        .await
        .map_err(map_io("worker stdin"))?;
    if written < total {
        // 短写推进：先补齐帧头剩余字节（仅当 writev 连帧头都未写完），再
        // `write_all` 剩余正文（write_all 内部循环处理后续短写）。
        if written < header.len() {
            writer
                .write_all(&header[written..])
                .await
                .map_err(map_io("worker stdin"))?;
            written = header.len();
        }
        writer
            .write_all(&body[written - header.len()..])
            .await
            .map_err(map_io("worker stdin"))?;
    }
    writer.flush().await.map_err(map_io("worker stdin"))?;
    Ok(())
}

impl WorkerProc {
    /// 向子进程发送一帧：``[4B 长度][1B 类型][正文]`` 连续写入 pipe。
    async fn send_frame(&mut self, msg_type: u8, body: &[u8]) -> Result<(), ActantError> {
        write_frame(&mut self.stdin, msg_type, body).await
    }

    /// 异步地从 stdout 读结果帧；到达 EOF 返回 `Ok(None)`。
    ///
    /// 返回 `(帧类型, 正文)`：帧类型决定任务结局（成功/失败/取消），正文是
    /// 宿主语言编码的载荷，内核不解释。
    async fn read_result_frame(&mut self) -> Result<Option<(u8, Vec<u8>)>, ActantError> {
        read_frame(&mut self.stdout).await
    }
}

/// 从 worker stdout 读一帧，与 `write_frame` 对称。
///
/// 帧头 = 4B 小端长度（含类型字节）+ 1B 类型。长度字段来自子进程，必须在分配
/// 正文缓冲前按 `MAX_FRAME_BYTES` 校验，否则一个被腐蚀的长度就会触发 GiB 级
/// 分配。到达 EOF（worker 崩溃或正常退出）返回 `Ok(None)`。
///
/// 只接受结果帧的三种类型；其它类型说明 worker 侧协议错乱，按基础设施错误
/// 上报（走 crash failover），而不猜测其语义。
///
/// 独立为自由函数以便注入任意 `AsyncRead`（tokio duplex 等）做封闭测试。
async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<(u8, Vec<u8>)>, ActantError> {
    let mut header = [0u8; FRAME_HEADER_LEN + 1];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(map_io("worker stdout")(e)),
    }
    let mut len_bytes = [0u8; FRAME_HEADER_LEN];
    len_bytes.copy_from_slice(&header[..FRAME_HEADER_LEN]);
    let len = u32::from_le_bytes(len_bytes) as usize;
    validate_frame_length(len)?;
    let msg_type = header[FRAME_HEADER_LEN];
    let body_len = len - 1;
    let mut buf = vec![0u8; body_len];
    reader
        .read_exact(&mut buf)
        .await
        .map_err(map_io("worker stdout"))?;
    if !matches!(
        msg_type,
        FRAME_RESULT | FRAME_RESULT_FAILED | FRAME_RESULT_CANCELLED
    ) {
        return Err(ActantError::Worker(format!(
            "worker returned unexpected frame type {msg_type} (expected a result frame)"
        )));
    }
    Ok(Some((msg_type, buf)))
}

fn map_io(ctx: &'static str) -> impl Fn(std::io::Error) -> ActantError + 'static {
    move |e| ActantError::Worker(format!("{ctx}: {e}"))
}

/// worker 子进程的启动规格：可执行文件 + 参数 + 环境变量，核心不解释语言语义。
///
/// Python 绑定层从运行中的解释器提取三者填入 `WorkerConfig`；Rust 嵌入方直接
/// 构造本结构指向任意遵循 stdio 帧协议的 worker。契约见
/// `docs/architecture/worker-model.md`「进程级任务隔离」。
#[derive(Debug, Clone)]
pub struct WorkerLaunchSpec {
    /// worker 可执行文件路径。不得为空白（构造时会校验）。
    pub program: String,
    /// 传给 `program` 的参数（**不含** `program` 自身）。
    pub args: Vec<String>,
    /// 注入 worker 子进程的环境变量。空表 = 完全继承父进程环境。
    ///
    /// 使用 `BTreeMap` 而非 `Vec`：键唯一且迭代顺序确定，避免重复键导致的
    /// 静默覆盖与不可复现的 spawn 行为。
    pub env: BTreeMap<String, String>,
}

impl WorkerLaunchSpec {
    /// 由 worker 程序路径、入口参数与环境变量构造启动规格。
    ///
    /// `env` 非空时注入对应环境变量，未列出的变量**完全继承父进程**；调用方
    /// 自行保证键的语义（核心不解释任何变量名，如语言运行时的模块搜索路径）。
    pub fn new(program: String, args: Vec<String>, env: BTreeMap<String, String>) -> Self {
        Self { program, args, env }
    }
}

#[cfg(test)]
impl Default for WorkerLaunchSpec {
    fn default() -> Self {
        // 测试缺省给非空 program（构造校验拒绝空 program；测试不真拉起
        // 子进程，仅满足非空前提）。
        Self {
            program: "python3".to_string(),
            args: Vec::new(),
            env: BTreeMap::new(),
        }
    }
}

/// 进程池任务分发器：固定容量的 worker 池，超时即时强杀、取消走协作宽限、
/// 崩溃即替补（杀一个补一个，容量恒定）。
///
/// 三条处置路径与宽限语义见 `docs/architecture/worker-model.md`
/// 「进程级任务隔离」与「取消模型」。
#[async_trait::async_trait]
pub trait TaskDispatcher: Send + Sync + 'static {
    /// 将任务分发给 worker 执行。
    ///
    /// 入参是完整 [`crate::common::TaskDefinition`]：后端适配器（Kubernetes / Slurm / 自研 agent）
    /// 要按 `placement`（`where` 条件 + `needs` 资源申请）、`priority`、`workflow_id`
    /// 决定落到哪个执行体、要多少资源、要不要归批；只有 `payload` 是不够的——
    /// 那会迫使每个适配器自己再解一遍宿主语言编码。核心侧不解释 `payload` 语义。
    ///
    /// `timeout` 是硬超时：超时后 dispatcher **立即强杀** worker 进程，释放计算
    /// 资源并回收并发槽位（不等待取消宽限期，任务已失联视为无需清理）。
    /// `cancel_flag` 置位时发送 `Cancel` 帧触发协作取消，宽限期
    /// （`worker_cancel_grace_ms`）内未收到结果帧才强杀兜底。两者均保持进程池
    /// 容量恒定（杀一个补一个）。`task.id` 随 `Cancel` 帧下发给 worker：任务
    /// 边界上迟到的取消帧据此与目标任务关联，不误杀下一个无辜任务
    /// （见 `cancel_frame_bytes`）。
    /// 返回值是**语义结局**，不是原始字节：[`crate::common::TaskOutcome`] 三态区分成功、
    /// 业务失败与取消。内核据此直接决定终态，不再依赖"载荷首字节"这类
    /// 只有宿主语言知道的约定——那会让 Rust 嵌入方把失败记成完成。
    /// 超时强杀、worker 崩溃、帧协议错乱等基础设施故障仍以 `Err` 返回，
    /// 由调用方按 crash failover / 重试策略处理。
    async fn dispatch(
        &self,
        task: &crate::common::TaskDefinition,
        cancel_flag: CancelFlag,
        timeout: Duration,
    ) -> crate::common::Result<crate::common::TaskOutcome>;

    /// 关闭 dispatcher 并终止所有 worker 进程。
    fn shutdown(&self) {}
}

/// submit-only 节点的占位分发器：不拉起任何 worker 进程。
///
/// Worker 的并发闸在 `max_concurrent_tasks == 0` 时不会调用 dispatch；本类型
/// 只用于满足 Runtime 对 [`TaskDispatcher`] 的持有要求。若因配置错误被调用，
/// 以 `Config` 错误明确失败，而不是 panic 或静默成功。
pub struct DisabledTaskDispatcher;

#[async_trait::async_trait]
impl TaskDispatcher for DisabledTaskDispatcher {
    async fn dispatch(
        &self,
        task: &crate::common::TaskDefinition,
        _cancel_flag: CancelFlag,
        _timeout: Duration,
    ) -> crate::common::Result<crate::common::TaskOutcome> {
        Err(ActantError::Config(format!(
            "task '{}' cannot execute: node is submit-only (max_concurrent_tasks = 0)",
            task.id
        )))
    }
}

pub struct ProcessTaskDispatcher {
    /// worker 拉起规格：可执行文件 + 参数 + 环境变量（语言无关，任意实现
    /// 同一 stdio 帧协议的程序均可作为 worker）。
    launch: WorkerLaunchSpec,
    /// 空闲 worker 队列。并发度由 `slots` 信号量保证，队列长度与之一致。
    free_workers: Mutex<VecDeque<WorkerProc>>,
    /// 并发槽位：容量 = 进程池大小，dispatch 据此公平领用空闲 worker。
    slots: Arc<Semaphore>,
    /// 进程池目标容量，用于限制连续丢弃死 worker 的次数。
    pool_size: usize,
    /// Payload 签名密钥。非空时 dispatch 会验证 payload MAC。
    signing_key: Vec<u8>,
    /// 取消后等待 worker 协作退出的宽限期，超时则强杀。
    cancel_grace: Duration,
    /// 关闭时终止空闲 worker。
    shutting_down: AtomicBool,
    /// worker 被永久丢弃且替补失败的次数。每次增加对应一个不再存在的
    /// worker；dispatch 的许可守卫据此在 Drop 时 `forget()` 自己的许可，
    /// 维持「许可数 == 存活 worker 数」不变量（详见 [`PoolPermitGuard`]）。
    lost_without_replacement: AtomicUsize,
    /// 任务日志边带出口。`None` 时 actant_log 行仅经 tracing 转发。
    log_tap: Option<EventTap>,
}

/// dispatch 并发许可的守卫：持有期间若有 worker 被永久丢弃且替补失败
/// （`lost_without_replacement` 赤字计数增加），Drop 时认领一笔赤字并
/// `forget()` 自己的许可——该许可对应的 worker 已不存在，照常归还会让
/// 后续 dispatch 拿到「幽灵许可」（许可可领而队列无 worker），只能反复
/// 触发 crash failover。认领是原子的（CAS），多许可并发归还时每个赤字
/// 恰好抵消一个许可；正常路径计数不变，Drop 即归还许可。
struct PoolPermitGuard<'a> {
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    dispatcher: &'a ProcessTaskDispatcher,
}

impl PoolPermitGuard<'_> {
    fn reconcile(&mut self) {
        if self.permit.is_none() {
            return;
        }
        let counter = &self.dispatcher.lost_without_replacement;
        loop {
            let current = counter.load(Ordering::Acquire);
            if current == 0 {
                return;
            }
            if counter
                .compare_exchange_weak(current, current - 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if let Some(permit) = self.permit.take() {
                    permit.forget();
                }
                return;
            }
        }
    }
}

impl Drop for PoolPermitGuard<'_> {
    fn drop(&mut self) {
        self.reconcile();
    }
}

impl ProcessTaskDispatcher {
    /// 创建进程池任务分发器。
    ///
    /// `launch` 完整描述如何拉起 worker 子进程（可执行文件 + 参数 + 环境变量），
    /// 核心不解释其中任何语言语义；解释器路径、模块入口与环境变量的拼装由
    /// 绑定层或嵌入方负责（见 [`WorkerLaunchSpec`]）。
    ///
    /// `log_tap` 是任务日志边带出口：`Some` 时池内 worker 的
    /// `actant_log:` 行发布为 `TapEvent::TaskLog`（可丢 tap）；`None` 时仅经
    /// tracing 转发。进程池在构造时即拉起，出口必须在此提供——后置注入会
    /// 错过首批 worker。
    pub fn new(
        num_workers: usize,
        launch: WorkerLaunchSpec,
        worker_cancel_grace_ms: u64,
        signing_key: Vec<u8>,
        log_tap: Option<EventTap>,
    ) -> crate::common::Result<Self> {
        if launch.program.trim().is_empty() {
            return Err(ActantError::Config(
                "worker launch spec must have a non-empty program path".into(),
            ));
        }
        if num_workers == 0 {
            // 0 容量信号量会让 dispatch 永远拿不到许可，表现为任务永久挂起；
            // 启动期显式拒绝，而不是留下一个“构造成功但永不执行”的池。
            return Err(ActantError::Config("worker pool size must be > 0".into()));
        }
        let cancel_grace = Duration::from_millis(worker_cancel_grace_ms.max(1));
        let dispatcher = Self {
            launch,
            free_workers: Mutex::new(VecDeque::with_capacity(num_workers)),
            slots: Arc::new(Semaphore::new(num_workers)),
            pool_size: num_workers,
            signing_key,
            cancel_grace,
            shutting_down: AtomicBool::new(false),
            lost_without_replacement: AtomicUsize::new(0),
            log_tap,
        };
        for _ in 0..num_workers {
            match ProcessTaskDispatcher::spawn_one(&dispatcher.launch, dispatcher.log_tap.clone()) {
                Ok(worker) => dispatcher.free_workers.lock().push_back(worker),
                Err(e) => {
                    // 构造失败路径必须回收已拉起的 worker：`WorkerProc` 的
                    // `child` 配置了 kill_on_drop，drop 时会终止进程，但这里
                    // 显式 start_kill 让失败更可观测，并避免依赖析构时机。
                    let spawned = std::mem::take(&mut *dispatcher.free_workers.lock());
                    for mut worker in spawned {
                        if let Err(kill_err) = worker.child.start_kill() {
                            tracing::warn!(
                                error = %kill_err,
                                "failed to kill worker after partial pool creation"
                            );
                        }
                    }
                    return Err(e);
                }
            }
        }
        Ok(dispatcher)
    }

    /// 测试专用：完全不拉取 worker 子进程。
    ///
    /// `dispatch` 在 `verify`（签名校验失败即提前返回）之前不需要 worker，
    /// 因此校验路径测试无需实际子进程，可纯 Rust 构建。
    #[cfg(test)]
    pub(crate) fn without_workers(signing_key: Vec<u8>) -> Self {
        Self {
            launch: WorkerLaunchSpec::default(),
            free_workers: Mutex::new(VecDeque::new()),
            slots: Arc::new(Semaphore::new(0)),
            pool_size: 0,
            signing_key,
            cancel_grace: Duration::from_millis(10),
            shutting_down: AtomicBool::new(false),
            lost_without_replacement: AtomicUsize::new(0),
            log_tap: None,
        }
    }
    /// 在 Unix 下从 `ChildStdin` dup 原始 fd 封装回 tokio `File`，作为取消帧独立写端。
    ///
    /// Cancel 帧约 43 字节（< PIPE_BUF 512），dup 后并发写入不会与 hot-path
    /// 写交错（POSIX 保证任何 < PIPE_BUF 的单次 write 到 pipe 为原子）。
    /// 非 Unix 返回 `None`，降级为 dispatcher 自身发送 Cancel（语义等价）。
    #[cfg(unix)]
    fn try_clone_cancel_stdin(stdin: &ChildStdin) -> Option<CancelStdinFile> {
        // 变参符号必须经 libc crate 调用：手工声明的变参 extern 在当前工具链上
        // 会丢失第三个实参（F_SETFL 静默失效，O_NONBLOCK 落不到 fd 上）。
        let raw = stdin.as_raw_fd();
        // SAFETY: `dup`/`fcntl`/`close` 是纯系统调用，`from_raw_fd` 仅在 dup 返回 ≥0 时执行。
        let dup_raw = unsafe { libc::dup(raw) };
        if dup_raw < 0 {
            return None;
        }
        // tokio `from_std` 要求底层 fd 已设置 nonblocking（否则写入会 block tokio
        // worker thread）。fcntl(F_SETFL, old | O_NONBLOCK) 完成，不依赖额外 trait。
        let flags = unsafe { libc::fcntl(dup_raw, libc::F_GETFL) };
        if flags < 0 {
            // 拿不到 flags（罕见）→ 就地关闭 dup fd（防泄漏），退回 fallback 路径
            // （poller 不写 Cancel，worker 收不到通知，宽限耗尽后由强杀兜底）。
            unsafe { libc::close(dup_raw) };
            return None;
        }
        if unsafe { libc::fcntl(dup_raw, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            unsafe { libc::close(dup_raw) };
            return None;
        }
        let std_file = unsafe { std::fs::File::from_raw_fd(dup_raw) };
        Some(tokio::fs::File::from_std(std_file))
    }

    /// Windows：`DuplicateHandle` 克隆 stdin 写端（DUPLICATE_SAME_ACCESS）。
    ///
    /// 没有克隆就没有 Cancel 帧可写：协作取消从此在 Windows 上整体失效
    /// （子进程收不到通知，宽限耗尽后一律强杀，on_cancel 清理钩子永不执行），
    /// 因此克隆失败时显式 warn 而非静默降级。kernel32 绑定手工声明——
    /// DuplicateHandle 非变参，不存在 unix 侧变参 extern 丢实参的问题，
    /// 不为此引入 windows-sys 依赖。
    #[cfg(not(unix))]
    fn try_clone_cancel_stdin(stdin: &ChildStdin) -> Option<CancelStdinFile> {
        use std::os::windows::io::{AsRawHandle, FromRawHandle};

        #[link(name = "kernel32")]
        extern "system" {
            fn GetCurrentProcess() -> *mut core::ffi::c_void;
            fn DuplicateHandle(
                h_source_process_handle: *mut core::ffi::c_void,
                h_source_handle: *mut core::ffi::c_void,
                h_target_process_handle: *mut core::ffi::c_void,
                lp_target_handle: *mut *mut core::ffi::c_void,
                dw_desired_access: u32,
                b_inherit_handle: i32,
                dw_options: u32,
            ) -> i32;
        }
        const DUPLICATE_SAME_ACCESS: u32 = 0x0000_0002;

        unsafe {
            let mut dup: *mut core::ffi::c_void = std::ptr::null_mut();
            let ok = DuplicateHandle(
                GetCurrentProcess(),
                stdin.as_raw_handle(),
                GetCurrentProcess(),
                &mut dup,
                0,
                0,
                DUPLICATE_SAME_ACCESS,
            );
            if ok == 0 || dup.is_null() {
                tracing::warn!(
                    "failed to duplicate worker stdin for cancel poller;                      cooperative cancel degrades to grace-kill on this node"
                );
                return None;
            }
            Some(std::fs::File::from_raw_handle(dup))
        }
    }

    /// 拉起单个 worker 子进程并把 stderr 转发到 tracing。
    fn spawn_one(
        launch: &WorkerLaunchSpec,
        log_tap: Option<EventTap>,
    ) -> Result<WorkerProc, ActantError> {
        let mut cmd = Command::new(&launch.program);
        cmd.args(&launch.args);
        for (k, v) in &launch.env {
            cmd.env(k, v);
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // 兜底回收：WorkerProc 在异常路径（构造失败、panic、未被 shutdown
        // 覆盖的分支）被 drop 时终止子进程，避免留下常驻 worker。
        cmd.kill_on_drop(true);
        // 独立进程组：worker 派生的子进程继承同一 pgid，取消 / 超时按组
        // 终止，避免只杀 worker 导致孙进程泄漏。
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| ActantError::Worker(format!("failed to spawn worker: {e}")))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| ActantError::Worker("worker stdin not available".into()))?;
        let cancel_stdin = Self::try_clone_cancel_stdin(&stdin);
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ActantError::Worker("worker stdout not available".into()))?;
        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(drain_stderr(stderr, log_tap));
        }
        Ok(WorkerProc {
            child,
            stdin,
            cancel_stdin,
            stdout,
        })
    }

    /// 领用一个**存活**的空闲 worker。
    ///
    /// 调用方须先持有 `slots` 信号量许可。队列中的 worker 可能在空闲期间
    /// 自行退出（崩溃、被外部终止），因此出队后先用 `try_wait` 探测；
    /// 已退出的直接丢弃并同步替补，避免把死进程交给 `send_frame` 后触发
    /// 一次无意义的 crash failover。
    ///
    /// 空闲队列短暂为空属正常 TOCTOU（并发领用），等待即可；超过
    /// [`EMPTY_QUEUE_PATIENCE`] 仍为空则说明池已损坏（如 spawn 持续失败），
    /// 返回错误走 crash failover 语义，不无限自旋。
    async fn pop_worker(&self) -> Result<WorkerProc, ActantError> {
        let mut discarded = 0usize;
        let mut empty_wait = Duration::ZERO;
        loop {
            let candidate = self.free_workers.lock().pop_front();
            if let Some(mut worker) = candidate {
                match worker.child.try_wait() {
                    Ok(None) => return Ok(worker),
                    Ok(Some(status)) => {
                        tracing::warn!(
                            ?status,
                            "discarding exited worker before dispatch; respawning"
                        );
                        crate::metrics::inc_worker_process_lost("exited");
                        drop(worker);
                        if discarded >= self.pool_size {
                            // 达到丢弃上限：最后一个死 worker 未经替补即永久
                            // 丢失，登记赤字供许可守卫收缩信号量。
                            self.lost_without_replacement.fetch_add(1, Ordering::AcqRel);
                            return Err(ActantError::Worker(
                                "worker pool kept returning exited processes; \
                                 check the worker program"
                                    .into(),
                            ));
                        }
                        discarded += 1;
                        self.ensure_replacement()?;
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "failed to probe worker liveness; respawning"
                        );
                        // 探测失败时进程可能仍存活；按崩溃路径终止后再丢弃。
                        Self::force_kill(&mut worker.child).await;
                        crate::metrics::inc_worker_process_lost("probe_failed");
                        if discarded >= self.pool_size {
                            self.lost_without_replacement.fetch_add(1, Ordering::AcqRel);
                            return Err(ActantError::Worker(format!(
                                "worker liveness probe failed: {e}"
                            )));
                        }
                        discarded += 1;
                        self.ensure_replacement()?;
                        continue;
                    }
                }
            }
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(ActantError::Internal("worker pool shut down".into()));
            }
            // 正常路径下许可数与存活 worker 数一致，空队列属并发 TOCTOU，
            // 短暂等待 worker 归队；超过预算判定池损坏，返回错误走 crash
            // failover。步进 25ms：TOCTOU 延迟可忽略，且避免 1ms 粒度定时器
            // 的累计开销把预算拖长数倍。
            if empty_wait >= EMPTY_QUEUE_PATIENCE {
                return Err(ActantError::Worker(format!(
                    "no free worker appeared within {EMPTY_QUEUE_PATIENCE:?}; \
                     worker pool may have shrunk"
                )));
            }
            empty_wait += Duration::from_millis(25);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn release_worker(&self, worker: WorkerProc) {
        // shutdown 后不再回收入池：在途任务结束（或强杀）释放的 worker 直接终止
        // 回收，否则该 worker 塞回队列后无人消费、也无人强杀，父进程存活期间
        // 泄漏一个常驻 Python 子进程。
        //
        // 判定与入队必须在同一把队列锁内完成：`shutdown()` 先置标志再取空队列，
        // 若在标志检查与 `push_back` 之间让出锁，shutdown 可能在取空队列**之后**
        // 才看到本次入队——worker 永远留在队列里无人回收。
        let mut queue = self.free_workers.lock();
        if self.shutting_down.load(Ordering::Acquire) {
            drop(queue);
            let mut worker = worker;
            tokio::spawn(async move {
                Self::force_kill(&mut worker.child).await;
            });
            return;
        }
        queue.push_back(worker);
    }

    /// 强杀一个已崩溃、失联或需回收的 worker 并替补。
    ///
    /// `reason` 仅用于指标分类（固定枚举，基数有界）。返回替补结果，调用方
    /// 决定是记录日志还是中止当前 dispatch。
    async fn kill_and_replace(
        &self,
        mut worker: WorkerProc,
        reason: &'static str,
    ) -> Result<(), ActantError> {
        Self::force_kill(&mut worker.child).await;
        crate::metrics::inc_worker_process_lost(reason);
        self.ensure_replacement()
    }

    /// 等待取消标志置位后的宽限窗口结束（15ms 轮询，与 `spawn_cancel_poller` 一致）。
    ///
    /// 取消置位后先进入 `grace` 宽限窗口；协作 worker 会在窗口内以结果帧响应，
    /// 由 `dispatch` 的**结果臂**（select 中列在前，优先）赢得并发而保留 worker 复用；
    /// 仅当窗口耗尽仍未收到结果帧（不可协作 worker）才返回，触发本臂强杀兜底。
    /// `active` 为真时才轮询，避免分发已结束（worker 释放复用后）的残留取消信号
    /// 误触发取消分支。
    /// 轮询取消旗标；置位后保持 `grace` 时长再返回——这段窗口供协作 worker
    /// 经结果臂交付取消结果（poller 已把 Cancel 帧送达，协作任务可在窗口内
    /// 收尾）。窗口耗尽仍无结果帧 ⇒ worker 阻塞在不可中断代码，由调用方
    /// 直接强杀。强杀侧**不做二次宽限**：宽限只此一段，发帧后再等第二段
    /// 会把取消延迟翻倍到 ≈ 2×`worker_cancel_grace_ms`。
    async fn wait_for_cancel(flag: &CancelFlag, active: &AtomicBool, grace: Duration) {
        loop {
            if !active.load(Ordering::Relaxed) {
                return;
            }
            if flag.is_cancelled() {
                tokio::time::sleep(grace).await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    /// 强制终止 worker 进程树并等待回收，避免僵尸与孙进程泄漏。
    ///
    /// Unix 先向 worker 所在进程组发 `SIGKILL`（`spawn_one` 以
    /// `process_group(0)` 建立独立 pgid）；Windows 用 `taskkill /T /F`
    /// 终止整棵进程树。最后仍调用 `start_kill` 兜底（例如 pgid 已失效）。
    async fn force_kill(child: &mut Child) {
        #[cfg(unix)]
        if let Some(pid) = child.id() {
            if let Ok(pgid) = libc::pid_t::try_from(pid) {
                // SAFETY: 负 pid 表示向整个进程组发送信号；pgid 在 spawn 时建立。
                let rc = unsafe { libc::kill(-pgid, libc::SIGKILL) };
                if rc != 0 {
                    let err = std::io::Error::last_os_error();
                    tracing::debug!(error = %err, pid, "failed to kill worker process group");
                }
            }
        }
        #[cfg(windows)]
        if let Some(pid) = child.id() {
            let status = tokio::process::Command::new("taskkill")
                .args(["/T", "/F", "/PID", &pid.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
            if let Err(e) = status {
                tracing::debug!(error = %e, pid, "failed to run taskkill for worker tree");
            }
        }
        if let Err(e) = child.start_kill() {
            tracing::debug!(error = %e, "failed to signal worker after group kill");
        }
        if let Err(e) = child.wait().await {
            tracing::warn!(error = %e, "failed to reap worker after group kill");
        }
    }

    /// 替补一个已丢失的 worker。
    ///
    /// 替补失败（worker 程序损坏、fork 失败等）时登记 worker 赤字，由 dispatch
    /// 的 [`PoolPermitGuard`] 在 Drop 时 `forget()` 自己的许可收缩信号量，恢复
    /// 「许可数 == 存活 worker 数」不变量：worker 被永久丢弃而许可照常归还，
    /// 后续 dispatch 会拿到「幽灵许可」——队列里并没有 worker 可领，只能反复
    /// 触发 crash failover。
    fn ensure_replacement(&self) -> Result<(), ActantError> {
        // shutdown 后不再替补：在途任务的终止路径（超时强杀/崩溃回收）会走到这里，
        // 新 spawn 的 worker 在 shutdown 语义下无人消费也无人回收，属纯泄漏。
        if self.shutting_down.load(Ordering::Acquire) {
            return Ok(());
        }
        let worker = match ProcessTaskDispatcher::spawn_one(&self.launch, self.log_tap.clone()) {
            Ok(worker) => worker,
            Err(e) => {
                self.lost_without_replacement.fetch_add(1, Ordering::AcqRel);
                crate::metrics::inc_worker_replacement_failed();
                return Err(e);
            }
        };
        self.release_worker(worker);
        Ok(())
    }

    /// 后台任务：轮询 `cancel_flag`，置位时向 worker 发送 `Cancel` 帧。
    /// `active` 标志防止 worker 被释放复用后残留的轮询误发帧。
    ///
    /// 使用独立 dup 出的 `cancel_stdin`：hot-path dispatch 不再与 poller 竞争同一把
    /// Mutex。Cancel 帧约 43 字节（< PIPE_BUF），Unix 内核保证 write 原子，不与
    /// dispatch 的并发写交错。若 `cancel_stdin` 不可用（非 Unix / dup 失败），
    /// poller 不写帧——worker 收不到通知，协作窗口自然耗尽后由强杀兜底
    /// （宽限时长不变，仅损失协作退出的可能）。
    ///
    /// `writing` 由 dispatch 与 poller 共享：poller 进入写帧路径前置位，dispatch
    /// 在 poller 结束后据此判断 worker stdin 是否可能残留 Cancel 帧
    ///（见 [`Self::stop_cancel_poller`]）。
    ///
    /// 返回的 shutdown 发送端用于协作结束 poller：poller 在**所有**退出路径
    /// （观察到取消标志 / 收到 shutdown）都经 oneshot 归还 `cancel_stdin`。
    /// 归还不可依赖 abort——写端 fd 只存在于 poller future 内，abort 丢弃
    /// future 即关闭 fd，且复用路径不会重建（仅 `spawn_one` 创建 cancel_stdin），
    /// 复用 worker 将永久失去协作取消能力。
    fn spawn_cancel_poller(
        cancel_stdin: Option<CancelStdinFile>,
        cancel_flag: CancelFlag,
        active: Arc<AtomicBool>,
        writing: Arc<AtomicBool>,
        task_id: String,
    ) -> (
        tokio::task::JoinHandle<()>,
        tokio::sync::oneshot::Receiver<Option<CancelStdinFile>>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        // 向 poller task 传入 cancel_stdin 所有权；结束后通过 oneshot 归还给 dispatch。
        // 这样 poller 活在自己的 task 里，dispatch 与 poller 之间无跨 task Arc<Mutex<…>>。
        let (ret_tx, ret_rx) = tokio::sync::oneshot::channel();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let mut cs = cancel_stdin;
            let mut shutdown_rx = shutdown_rx;
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        // 任务已正常结束：未写任何帧，无条件归还写端。
                        let _ = ret_tx.send(cs);
                        return;
                    }
                    _ = tokio::time::sleep(Duration::from_millis(15)) => {}
                }
                if cancel_flag.is_cancelled() {
                    let force_after_ms = cancel_flag.force_after_ms();
                    if let Some(c) = cs.as_mut().filter(|_| active.load(Ordering::Relaxed)) {
                        // 先置写帧标记再进入写路径：dispatch 据此得知「不能复用」。
                        // 标记仅在确有写端时置位——无写端（克隆失败）时
                        // poller 不可能写帧，置位会让结果臂不必要地回收健康 worker。
                        writing.store(true, Ordering::Release);
                        // 取消帧是对正被终止的子进程尽力而为的通知：
                        // 管道已关闭时写入必然失败，由进程组强杀兜底。
                        Self::write_cancel_frame(c, force_after_ms, &task_id).await;
                    }
                    // 归还 cancel_stdin；接收端已丢弃时发送失败，File 随之
                    // Drop 关闭 fd（此路径仅剩 poller panic 的兜底场景）。
                    let _ = ret_tx.send(cs);
                    return;
                }
            }
        });
        (handle, ret_rx, shutdown_tx)
    }

    /// 把 Cancel 帧写入 poller 持有的 stdin 克隆。
    #[cfg(unix)]
    async fn write_cancel_frame(f: &mut CancelStdinFile, force_after_ms: u32, task_id: &str) {
        let frame = match cancel_frame_bytes(force_after_ms, task_id) {
            Ok(frame) => frame,
            Err(e) => {
                tracing::warn!(error = %e, "failed to encode cancel frame");
                return;
            }
        };
        if let Err(e) = f.write_all(&frame).await {
            tracing::debug!(error = %e, "failed to write cancel frame to worker stdin");
        }
        if let Err(e) = f.flush().await {
            tracing::debug!(error = %e, "failed to flush cancel frame");
        }
    }

    /// Windows：克隆句柄是同步语义，阻塞写经 spawn_blocking 执行（不卡
    /// runtime 线程）；约 43 字节的帧几乎不可能填满管道缓冲，真正的无进展场景由
    /// grace 后的强杀兜底。与派发写端的并发交错在 Windows 匿名管道上无
    /// 原子性保证——cancel 是该 worker 的终局事件，最坏情形（帧交错损坏
    /// 一个 dispatch 帧）随强杀与替补一并恢复。
    #[cfg(not(unix))]
    async fn write_cancel_frame(f: &mut CancelStdinFile, force_after_ms: u32, task_id: &str) {
        let frame = match cancel_frame_bytes(force_after_ms, task_id) {
            Ok(frame) => frame,
            Err(e) => {
                tracing::warn!(error = %e, "failed to encode cancel frame");
                return;
            }
        };
        let mut dup = match f.try_clone() {
            Ok(dup) => dup,
            Err(e) => {
                tracing::debug!(error = %e, "failed to duplicate worker stdin for cancel frame");
                return;
            }
        };
        match tokio::task::spawn_blocking(move || {
            use std::io::Write as _;
            dup.write_all(&frame)
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::debug!(error = %e, "failed to write cancel frame to worker stdin")
            }
            Err(e) => tracing::warn!(error = %e, "cancel frame writer task failed"),
        }
    }

    /// 协作结束取消轮询任务并等待其归还写端，返回 `(cancel_stdin, poller 可能已写帧)`。
    ///
    /// 所有处置 worker 的路径都必须先经过这里再释放/复用：poller 收到 shutdown
    /// 或观察到取消标志后**归还写端并退出**，本函数等待归还完成才返回，保证
    /// 「poller 检查 active → 写 Cancel 帧」与「结果臂释放 worker 复用」互斥——
    /// 否则 poller 可能已通过 active 检查但尚未写帧，结果臂先 release 了 worker，
    /// 过期 Cancel 帧随后落入复用 worker 的 stdin，误杀下一个任务（TOCTOU）。
    ///
    /// 第二个返回值为 `true` 表示 poller 已进入写帧阶段，worker stdin 上可能残留
    /// 完整或部分 Cancel 帧，复用会让残留帧与下一任务的 Dispatch 帧失步——
    /// 调用方应回收该 worker 而非复用。
    /// worker 去留三臂（结果 / 取消 / 超时）的公共收口：
    /// 标记非活跃 → 停取消 poller → 把 poller 归还的 stdin 挂回 worker。
    /// 返回 `cancel_maybe_written`（结果臂据此判定取消与完成的竞态）。
    /// 三臂各写一份会在「先停 poller 再处置 worker」的顺序上漂移。
    /// 写失败臂不在此列：它失败于 poller 启动之前（send_frame 先于
    /// spawn_cancel_poller），无 poller/stdin 可停，直接处置 worker。
    async fn deactivate(
        active: &AtomicBool,
        shutdown_tx: tokio::sync::oneshot::Sender<()>,
        canceller: tokio::task::JoinHandle<()>,
        cancel_stdin_rx: tokio::sync::oneshot::Receiver<Option<CancelStdinFile>>,
        writing: &AtomicBool,
        worker: &mut WorkerProc,
    ) -> bool {
        active.store(false, Ordering::Relaxed);
        let (cancel_stdin, maybe_written) =
            Self::stop_cancel_poller(shutdown_tx, canceller, cancel_stdin_rx, writing).await;
        worker.cancel_stdin = cancel_stdin;
        maybe_written
    }

    async fn stop_cancel_poller(
        shutdown_tx: tokio::sync::oneshot::Sender<()>,
        canceller: tokio::task::JoinHandle<()>,
        cancel_stdin_rx: tokio::sync::oneshot::Receiver<Option<CancelStdinFile>>,
        writing: &AtomicBool,
    ) -> (Option<CancelStdinFile>, bool) {
        // 发送失败说明 poller 已通过取消路径自行退出并归还，无需通知。
        let _ = shutdown_tx.send(());
        match cancel_stdin_rx.await {
            // poller 归还写端（shutdown 未写帧 / 取消路径已写帧两种可能）；
            // 写帧是否发生以 writing 标记为准。
            Ok(cancel_stdin) => (cancel_stdin, writing.load(Ordering::Acquire)),
            // 兜底：poller 在归还前 panic，写端随 future drop 关闭 fd。
            // 等待任务退出后再读 writing，排除退出后仍推进的可能。
            Err(_) => {
                let _ = canceller.await;
                (None, writing.load(Ordering::Acquire))
            }
        }
    }
}

/// 指标边带行前缀：worker 经 stderr 单行上报从属计时指标。
const METRIC_LINE_PREFIX: &str = "actant_metric: ";

/// 任务日志边带行前缀：worker 经 stderr 单行上报任务执行期间日志。
/// 行格式：``actant_log: <ts_ms> <level> <task_id> <message>``（message 单行，
/// 多行文本由 worker 侧拆行）。**跨语言契约**：与帧类型常量同级，改名须两侧同步。
const LOG_LINE_PREFIX: &str = "actant_log: ";

/// worker 以 stderr 边带上报的「任务处理耗时」指标名。
///
/// **跨语言契约**：worker 侧实现必须发射同名指标（与帧类型字节一样，是两侧
/// 必须同步的常量）。该名字同时是用户可观测面（Prometheus 抓取目标），
/// 改名须两侧同步并记 CHANGELOG。
const METRIC_TASK_HANDLER_MS: &str = "task.handler_ms";

/// 将 worker stderr 逐行转发到 tracing，避免子进程日志丢失（隔离副产）。
///
/// 同时识别从属指标边带：以 ``actant_metric:`` 开头、形如
/// ``<name>=<value_ms>`` 的行，汇入对应 OTel histogram（当前仅
/// [`METRIC_TASK_HANDLER_MS`]）；其余行原样作为日志透传，不改变可观测性契约。
async fn drain_stderr(stderr: ChildStderr, log_tap: Option<EventTap>) {
    // 字节级读行 + lossy 解码：`lines()` 对无效 UTF-8 会让整条流失败——
    // 整体 break 会让 stderr 无人读，任务持续写 stderr 将阻塞 worker 直至
    // 强杀。worker 已注入 PYTHONUTF8=1 使非 UTF-8 字节在受控部署中不可达；
    // 字节级路径保留作为对未受控环境（用户自备解释器/代码页）的自愈兜底，
    // 无效字节就地降级为替换字符。
    let mut reader = tokio::io::BufReader::new(stderr);
    let mut buf = Vec::with_capacity(256);
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) => break, // EOF：worker 退出属正常路径。
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, "worker stderr stream failed; log sideband truncated");
                break;
            }
        }
        let line = String::from_utf8_lossy(&buf)
            .trim_end_matches(['\n', '\r'])
            .to_owned();
        if let Some(value) = line.strip_prefix(METRIC_LINE_PREFIX) {
            if let Some((name, value_ms)) = value.split_once('=') {
                if let Ok(ms) = value_ms.trim().parse::<u64>() {
                    if name == METRIC_TASK_HANDLER_MS {
                        crate::metrics::observe_task_handler_ms(ms);
                    }
                }
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix(LOG_LINE_PREFIX) {
            // 行格式：<ts_ms> <level> <task_id> <message…>。畸形行不吞——
            // 落回通用日志转发，保留排查线索。
            let mut parts = rest.splitn(4, ' ');
            let (ts, level, task_id, message) =
                match (parts.next(), parts.next(), parts.next(), parts.next()) {
                    (Some(ts), Some(level), Some(task_id), Some(message)) => {
                        (ts, level, task_id, message)
                    }
                    _ => {
                        tracing::warn!(target: "actant.worker", "malformed task log line: {line}");
                        continue;
                    }
                };
            tracing::debug!(
                target: "actant.worker.task_log",
                ts = ts,
                level = level,
                task_id = task_id,
                "{message}"
            );
            if let Some(ref tap) = log_tap {
                tap.publish(TapEvent::TaskLog {
                    task_id: TaskId::from(task_id.to_string()),
                    level: std::sync::Arc::from(level),
                    message: std::sync::Arc::from(message),
                });
            }
            continue;
        }
        tracing::warn!(target: "actant.worker", "{line}");
    }
}

/// `TaskDispatcher` 的唯一内置实现：进程池 + MAC 校验 + 协作取消。
#[async_trait::async_trait]
impl TaskDispatcher for ProcessTaskDispatcher {
    async fn dispatch(
        &self,
        task: &crate::common::TaskDefinition,
        cancel_flag: CancelFlag,
        timeout: Duration,
    ) -> crate::common::Result<crate::common::TaskOutcome> {
        // MAC 校验失败是外部可触发的事实（伪造/集群密钥不一致），
        // `verify_borrowed` 直接返回 `Unauthorized`，无需在此重新归类。
        // 借用校验零拷贝：`task.payload` 不再为按值 verify 先 clone 一整份，
        // 帧写入直接消费剥离 MAC 后的子切片。
        let verified = crate::common::payload::verify_borrowed(&self.signing_key, &task.payload)?;
        // 领用并发槽位（容量 = 进程池大小），确保公平获取空闲 worker。
        // 守卫负责在 worker 永久丢失且替补失败时 forget 许可收缩信号量。
        // `_` 前缀仅消音「未读」警告：带 Drop 的绑定仍存活到函数结束。
        let mut _permit_guard = PoolPermitGuard {
            permit: Some(
                self.slots
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| ActantError::Internal("worker pool closed".into()))?,
            ),
            dispatcher: self,
        };
        // 领用 worker 并写入 Dispatch 帧。写失败通常意味着该 worker 在领用后
        // 恰好退出（校验与写之间的 TOCTOU）；此时换一个 worker 重试一次，
        // 而不是把错误冒泡给调用方并消耗 crash failover 配额。
        let (mut worker, shutdown_tx, canceller, cancel_stdin_rx, active, writing) = {
            let mut retried = false;
            loop {
                let mut worker = self.pop_worker().await?;

                // 取出独立取消写端，交由 poller task 拥有；poller 在所有退出路径
                // （收到 shutdown / 观察到取消标志）都经 oneshot 归还，写端 fd 不会
                // 因 abort 丢失。这样 hot-path send_frame（→write_vectored）全程无
                // Mutex、无 Arc clone 竞争。
                let cancel_stdin = worker.cancel_stdin.take();
                let active = Arc::new(AtomicBool::new(true));
                // 与 poller 共享的写帧标记：poller 进入写 Cancel 路径前置位，dispatch
                // 在 poller 退出后据此判断 worker stdin 是否可能残留过期 Cancel 帧。
                let writing = Arc::new(AtomicBool::new(false));

                match worker.send_frame(FRAME_DISPATCH, verified).await {
                    Ok(()) => {
                        // Dispatch 帧写完后再启动 poller：预取消场景下 Cancel 帧
                        // 必然排在 Dispatch 之后。反序会让 Cancel 先到，worker
                        // 把它当作无当前任务的陈旧帧忽略，随后 Dispatch 照常执行。
                        let (canceller, cancel_stdin_rx, shutdown_tx) = Self::spawn_cancel_poller(
                            cancel_stdin,
                            cancel_flag.clone(),
                            active.clone(),
                            writing.clone(),
                            task.id.as_str().to_string(),
                        );
                        break (
                            worker,
                            shutdown_tx,
                            canceller,
                            cancel_stdin_rx,
                            active,
                            writing,
                        );
                    }
                    Err(e) => {
                        // poller 尚未启动，无帧可回收：直接处置 worker。
                        let cancelled = cancel_flag.is_cancelled();
                        if retried || cancelled {
                            tracing::warn!(
                                error = %e,
                                "worker dispatch write failed; no retry left"
                            );
                            if let Err(re) =
                                self.kill_and_replace(worker, "dispatch_write_failed").await
                            {
                                tracing::warn!(error = %re, "failed to respawn worker; pool shrunk");
                            }
                            return if cancelled {
                                Err(ActantError::Cancelled("task cancelled".into()))
                            } else {
                                Err(ActantError::Worker(format!(
                                    "worker terminated before dispatch: {e}"
                                )))
                            };
                        }
                        tracing::warn!(
                            error = %e,
                            "worker dispatch write failed; replacing worker and retrying once"
                        );
                        // 替补失败时不能进入下一轮：pop_worker 会在空队列上等待。
                        if let Err(re) =
                            self.kill_and_replace(worker, "dispatch_write_failed").await
                        {
                            return Err(ActantError::Worker(format!(
                                "worker terminated before dispatch ({e}); \
                                 failed to spawn replacement: {re}"
                            )));
                        }
                        retried = true;
                    }
                }
            }
        };

        let outcome = tokio::select! {
            // 结果臂优先：完成与取消/超时同时就绪时，先消费已完成结果，
            // 避免把已完成任务误判为 Cancelled/Timeout 并杀掉 worker。
            biased;
            result = worker.read_result_frame() => {
                // 先等 poller 彻底退出再决定 worker 去留：保证「poller 检查 active →
                // 写 Cancel 帧」与释放/复用互斥，过期帧不会落入复用的 worker。
                let cancel_maybe_written = Self::deactivate(
                    &active,
                    shutdown_tx,
                    canceller,
                    cancel_stdin_rx,
                    &writing,
                    &mut worker,
                )
                .await;
                match result {
                    Ok(Some((msg_type, body))) => {
                        if cancel_maybe_written {
                            // 取消与完成竞态：Cancel 帧可能已写入该 worker 的 stdin，
                            // 复用会让残留帧误杀下一任务，回收并替补。
                            tracing::warn!(
                                "cancel frame raced with task completion; recycling worker"
                            );
                            if let Err(e) = self.kill_and_replace(worker, "cancel_race").await {
                                tracing::warn!(error = %e, "failed to respawn worker; pool shrunk");
                            }
                        } else {
                            self.release_worker(worker);
                        }
                        outcome_from_frame(msg_type, body)
                    }
                    Ok(None) => {
                        // EOF：worker 崩溃退出。替补后返回错误。
                        tracing::warn!("worker encountered EOF (crash) while reading result");
                        if let Err(e) = self.kill_and_replace(worker, "eof").await {
                            tracing::warn!(error = %e, "failed to respawn worker; pool shrunk");
                        }
                        Err(ActantError::Worker(
                            "worker process crashed while executing task".into(),
                        ))
                    }
                    Err(e) => {
                        if let Err(re) = self.kill_and_replace(worker, "result_read_error").await {
                            tracing::warn!(error = %re, "failed to respawn worker; pool shrunk");
                        }
                        Err(e)
                    }
                }
            }
            _ = Self::wait_for_cancel(&cancel_flag, &active, self.cancel_grace) => {
                // 第一段宽限（wait_for_cancel 内）是协作窗口：Cancel 帧已由
                // poller 送达（cancel_stdin 克隆失败时无帧可发），窗口内无结果帧
                // ⇒ worker 阻塞在不可中断代码（或从未收到通知）。两者都只剩
                // 强杀一条路——发帧后二次宽限是纯死等（取消等待臂已给过
                // 宽限，再等只会把取消延迟翻倍），直接强杀并替补保持池容量。
                Self::deactivate(
                    &active,
                    shutdown_tx,
                    canceller,
                    cancel_stdin_rx,
                    &writing,
                    &mut worker,
                )
                .await;
                tracing::warn!("task cancelled, grace elapsed without cooperative result; killing worker");
                if let Err(e) = self
                    .kill_and_replace(worker, "cancel_grace_exceeded")
                    .await
                {
                    tracing::warn!(error = %e, "failed to respawn worker; pool shrunk");
                }
                Err(ActantError::Cancelled("task cancelled".into()))
            }
            _ = async {
                // timeout == Duration::ZERO 表示「无硬超时」（与
                // `default_task_timeout_ms = 0` 的文档口径一致）：pending
                // 永不完成，跳过硬超时臂。若用 sleep(0)，首次 poll 即到期，
                // 每个任务 spawn 即被秒杀。
                if timeout.is_zero() {
                    std::future::pending::<()>().await
                } else {
                    tokio::time::sleep(timeout).await
                }
            } => {
                Self::deactivate(
                    &active,
                    shutdown_tx,
                    canceller,
                    cancel_stdin_rx,
                    &writing,
                    &mut worker,
                )
                .await;
                tracing::warn!(timeout_ms = timeout.as_millis(), "task hard-timeout, killing worker");
                // 硬超时：任务已失联，立即强杀即时释放资源（不等取消宽限期）。
                if let Err(e) = self.kill_and_replace(worker, "hard_timeout").await {
                    tracing::warn!(error = %e, "failed to respawn worker after hard timeout; pool shrunk");
                }
                Err(ActantError::Timeout(format!(
                    "task timed out after {}ms",
                    timeout.as_millis()
                )))
            }
        };
        outcome
    }

    fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        // 取出全部空闲 worker 并强杀。start_kill 只投递终止信号，必须 spawn wait()
        // 消费终止状态回收子进程，否则留下僵尸进程。调用方保证关闭前排空在途
        // 任务；shutdown 须在 tokio 运行时上下文中执行——Rust 嵌入方在非 async
        // 上下文调用时 spawn 会 panic（违反"库代码不 panic"），降级为依赖
        // kill_on_drop 兜底（子进程随 Child drop 终止，无僵尸进程）。
        let workers = std::mem::take(&mut *self.free_workers.lock());
        let in_runtime = tokio::runtime::Handle::try_current().is_ok();
        for mut w in workers {
            if let Err(e) = w.child.start_kill() {
                tracing::warn!(error = %e, "failed to kill idle worker on shutdown");
            }
            if in_runtime {
                tokio::spawn(async move {
                    if let Err(e) = w.child.wait().await {
                        tracing::warn!(error = %e, "failed to reap worker on shutdown");
                    }
                });
            } else {
                // 无 tokio 上下文的嵌入方：临时单线程 runtime 阻塞收割
                // （shutdown 一次性路径，代价可接受），避免僵尸进程残留。
                match tokio::runtime::Builder::new_current_thread().build() {
                    Ok(rt) => {
                        if let Err(e) = rt.block_on(w.child.wait()) {
                            tracing::warn!(error = %e, "failed to reap worker on shutdown");
                        }
                    }
                    Err(e) => {
                        // runtime 构建失败：依赖 kill_on_drop 兜底（子进程随
                        // Child drop 被 SIGKILL；僵尸进程由本进程退出时回收）。
                        tracing::warn!(
                            error = %e,
                            "no tokio context and temp runtime unavailable;                              relying on kill_on_drop for worker cleanup"
                        );
                        drop(w.child);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/dispatcher.rs"]
mod tests;
