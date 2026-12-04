use std::cmp::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use rkyv::Archive;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::placement::Placement;

/// 为 ID 新类型生成统一访问器与 trait 实现。
///
/// 内部字符串为 `pub`：core 需直接读取（日志/格式化/测试断言），
/// 跨 crate 的 `pub(crate)` 不可见。构造仍走 `generate()`/`new()`/`From`。
///
/// `#[serde(transparent)]` 与 rkyv derive 保持序列化二进制兼容（与 `pub String` 时期一致）。
macro_rules! impl_id_type {
    ($name:ident) => {
        #[derive(
            Debug,
            Clone,
            Hash,
            Eq,
            PartialEq,
            Serialize,
            Deserialize,
            Archive,
            rkyv::Serialize,
            rkyv::Deserialize,
        )]
        #[serde(transparent)]
        #[rkyv(bytecheck())]
        #[rkyv(derive(Hash, Eq, PartialEq, Debug))]
        pub struct $name(pub String);

        impl $name {
            /// 生成随机 UUID 字符串的新 ID。
            pub fn generate() -> Self {
                Self(Uuid::new_v4().to_string())
            }

            /// 从已有字符串构造 ID（不校验格式，调用方负责合法性）。
            pub fn new(s: String) -> Self {
                Self(s)
            }

            /// 读取内部字符串引用。
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// 消费 ID 返回内部字符串（测试专用）。
            #[cfg(test)]
            pub fn into_inner(self) -> String {
                self.0
            }
        }

        impl From<String> for $name {
            fn from(s: String) -> Self {
                Self(s)
            }
        }

        impl From<&str> for $name {
            fn from(s: &str) -> Self {
                Self(s.to_string())
            }
        }

        impl std::str::FromStr for $name {
            type Err = std::convert::Infallible;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Ok(Self(s.to_string()))
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
    };
}

impl_id_type!(TaskId);
impl_id_type!(WorkflowId);
impl_id_type!(ActorId);
impl_id_type!(NodeId);
impl_id_type!(MessageId);

/// 内容寻址 blob 标识：blake3 32 字节哈希。
///
/// blob 原语（`runtime::blobs`）与 `BlobRef` wire 编码共用的值引用标识。
/// `#[serde(transparent)]` 使 postcard/wire 编码为裸 32 字节，无额外头部。
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BlobHash([u8; 32]);

impl BlobHash {
    /// 从 32 字节原始哈希构造。
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// 读取原始 32 字节哈希。
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl std::fmt::Display for BlobHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&data_encoding::HEXLOWER.encode(&self.0))
    }
}

impl std::str::FromStr for BlobHash {
    type Err = crate::common::ActantError;

    /// 从 64 字符小写 hex 解析。
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = data_encoding::HEXLOWER.decode(s.as_bytes()).map_err(|e| {
            crate::common::ActantError::Serialization(format!("invalid blob hash hex '{s}': {e}"))
        })?;
        let arr: [u8; 32] = bytes.try_into().map_err(|v: Vec<u8>| {
            crate::common::ActantError::Serialization(format!(
                "blob hash must be 32 bytes, got {}",
                v.len()
            ))
        })?;
        Ok(Self(arr))
    }
}

impl ActorId {
    /// Workflow orchestrator actor for a node.
    pub fn workflow(node_id: &NodeId) -> Self {
        Self::from(format!("workflow-{}", node_id.as_str()))
    }

    /// DAG gossip actor for a node.
    pub fn dag_gossip(node_id: &NodeId) -> Self {
        Self::from(format!("dag-gossip-{}", node_id.as_str()))
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize,
)]
#[rkyv(bytecheck())]
pub enum ActorStatus {
    Created,
    Running,
    Stopped,
}

#[derive(
    Debug, Clone, PartialEq, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize,
)]
#[rkyv(bytecheck())]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub delay_ms: u64,
    pub backoff_multiplier: f64,
    pub max_delay_ms: u64,
}

impl RetryPolicy {
    pub const DEFAULT_MAX_RETRIES: u32 = 3;
    pub const DEFAULT_DELAY_MS: u64 = 1000;
    pub const DEFAULT_BACKOFF_MULTIPLIER: f64 = 2.0;
    pub const DEFAULT_MAX_DELAY_MS: u64 = 60000;
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: Self::DEFAULT_MAX_RETRIES,
            delay_ms: Self::DEFAULT_DELAY_MS,
            backoff_multiplier: Self::DEFAULT_BACKOFF_MULTIPLIER,
            max_delay_ms: Self::DEFAULT_MAX_DELAY_MS,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(bytecheck())]
pub struct TaskDefinition {
    pub id: TaskId,
    pub name: String,
    pub payload: Vec<u8>,
    pub workflow_id: Option<WorkflowId>,
    pub target_node: Option<NodeId>,
    pub origin_node: Option<NodeId>,
    pub retry_policy: Option<RetryPolicy>,
    /// 有符号整数优先级。值越大越紧急。
    /// Python 层定义具体值的语义（如 LOW=-10, NORMAL=0, HIGH=10, CRITICAL=20）。
    /// Rust 仅用于调度器中的相对排序。
    #[serde(default)]
    pub priority: i32,
    pub timeout_ms: Option<u64>,
    pub attempt: u32,
    /// 任务执行租约截止时刻（epoch ms）；`0` 表示**无有效租约**。
    ///
    /// 只有一种含义：值非 0 时表示 origin 授予的租约覆盖到该时刻；值为
    /// [`TaskDefinition::NO_LEASE`] 时表示当前没有任何租约覆盖该任务（从未
    /// 租出，或已被 origin 主动放弃）——两种情况对租约检查点等效，均可立即
    /// 取回重投。写入必须经 [`TaskDefinition::relinquish_lease`] 或转发前的
    /// 授予点，判定必须经 [`TaskDefinition::lease_expired_at`]，不要各自
    /// 比较字面量。
    ///
    /// 仅独立任务在转发到远端时由 origin 设置：到期仍未收到结果即重新入队
    /// （`attempt` 递增，旧结果按 attempt fencing 拒绝）。工作流任务不使用
    /// 该字段——编排器已有自己的超时与重试语义。
    #[serde(default)]
    pub lease_deadline_ms: u64,
    /// 任务入队到调度器的时间戳（epoch ms）。用于测量调度延迟。
    #[serde(default)]
    pub enqueued_at_ms: u64,
    /// 目标节点的 Iroh endpoint 地址，用于直连任务分发。
    #[serde(default)]
    pub target_endpoint_addr: Option<String>,
    /// 源节点的 Iroh endpoint 地址，用于直连结果投递。
    #[serde(default)]
    pub origin_endpoint_addr: Option<String>,
    /// 任务放置声明：`where` 条件与 `needs` 资源申请。
    ///
    /// 语义中性——核心只求值表达式与原子扣减计数，不解释键的业务含义。
    /// 空放置对任意可执行节点成立。语法与求值语义见
    /// [`crate::common::placement`]。
    #[serde(default)]
    pub placement: Placement,
    /// `target_node` 是否为调用方的持久指定（如 `Task.submit(target=...)`）。
    ///
    /// `false` 表示 `target_node` 可能是路由器的一次性放置决策：配额等节点级
    /// 资源暂不可用时任务可清空目标重新参与路由。`true` 时配额延后不会覆盖
    /// 目标（由本地 starvation 语义兜底）；worker 崩溃等基础设施故障转移仍按
    /// 全局重路由规则处理。
    #[serde(default)]
    pub pinned_target: bool,
}

impl TaskDefinition {
    /// `lease_deadline_ms` 的「无有效租约」取值。
    ///
    /// 选 0 而非 `Option<u64>`：字段随 wire 与 rkyv 归档一起编码，改类型会
    /// 同时破坏线上格式与已落盘快照，而 0 在 epoch ms 语义下本就不可能成为
    /// 合法截止时刻，作为哨兵没有歧义。
    pub const NO_LEASE: u64 = 0;

    /// 放弃当前租约，使任务可被 origin 立即取回。
    ///
    /// 调用方：origin 的失联处置（目标节点死亡，转租约重投）与租约检查点
    /// 自身（重新入队前先解除旧租约，避免下一次判定重复命中）。
    pub fn relinquish_lease(&mut self) {
        self.lease_deadline_ms = Self::NO_LEASE;
    }

    /// 租约在 `now_ms` 时刻是否已失效（可被 origin 取回重投）。
    ///
    /// 无有效租约（[`Self::NO_LEASE`]）恒为已失效——0 早于任何真实时刻。
    pub fn lease_expired_at(&self, now_ms: u64) -> bool {
        now_ms >= self.lease_deadline_ms
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ActorMessage {
    pub id: MessageId,
    pub target: ActorId,
    pub method: String,
    pub payload: Vec<u8>,
    #[serde(skip)]
    pub(crate) reply_tx: Option<tokio::sync::oneshot::Sender<ActorMessageResult>>,
}

impl ActorMessage {
    pub fn new(target: ActorId, method: String, payload: Vec<u8>) -> Self {
        Self {
            id: MessageId::generate(),
            target,
            method,
            payload,
            reply_tx: None,
        }
    }

    pub fn with_reply(
        target: ActorId,
        method: String,
        payload: Vec<u8>,
    ) -> (Self, tokio::sync::oneshot::Receiver<ActorMessageResult>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (
            Self {
                id: MessageId::generate(),
                target,
                method,
                payload,
                reply_tx: Some(tx),
            },
            rx,
        )
    }

    pub fn take_reply_tx(&mut self) -> Option<tokio::sync::oneshot::Sender<ActorMessageResult>> {
        self.reply_tx.take()
    }
}

/// 一次任务的语义结局。**同一类型贯穿三条链路**：dispatcher 产出 → 结果回灌
/// （actor 消息）→ 跨节点 wire。三个环节都只需要"成功 / 失败 / 取消"这一层
/// 语义，各自维护一份同形枚举只会让转换点成为漂移源。
///
/// 内核只按变体分流、**不解析载荷**：载荷是宿主语言（Python / 任意 worker
/// 语言）编码的字节。这样 Rust 嵌入方与自研后端适配器不必各自约定「业务失败
/// 返回什么」，内核也不会把失败帧当成功结果一路投递到终态。
///
/// 判定来源是 stdio 帧的 `msg_type`（见 `runtime::dispatcher` 的 `FRAME_RESULT*`），
/// 不依赖反序列化：worker 崩溃、超时、取消等基础设施失败仍以 `Err` 返回，
/// 与本枚举区分。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TaskOutcome {
    /// 任务函数成功返回。载荷是宿主语言编码的结果帧。
    Completed(Vec<u8>),
    /// 任务函数失败。`error` 是 worker 侧给出的可读摘要（内核直接用作
    /// `TaskCompletion::error`，不解析载荷）；`payload` 是宿主语言编码的异常
    /// 帧，提交方据此还原**同一异常类型**。
    Failed { error: String, payload: Vec<u8> },
    /// 任务被取消（worker 观察到取消后自我终止，或内核在宽限期后强杀）。
    /// 取消不需要载荷：提交方的取消语义由终态本身表达，不还原异常。
    Cancelled,
}

#[derive(Debug, Clone)]
pub enum TaskCompletion {
    Completed {
        workflow_id: WorkflowId,
        task_id: TaskId,
        task_name: String,
        result: Vec<u8>,
        target_node: Option<NodeId>,
        /// 产出该结果的派发代数（`TaskDefinition::attempt`）。
        ///
        /// 结果回灌编排器时按此做 attempt fencing：小于任务当前代数的结果
        /// 属被放弃那次执行的迟到结果，必须丢弃。绑定层（Python 结果泵）
        /// 上报结果时原样带回，不得自行构造。
        attempt: u32,
    },
    Failed {
        workflow_id: WorkflowId,
        task_id: TaskId,
        task_name: String,
        error: String,
        /// 宿主语言编码的异常帧，供提交方还原原异常类型。
        ///
        /// 为空表示「只有文本」：dispatcher panic、超时强杀、执行节点失联等
        /// 内核侧失败没有 worker 载荷；跨节点失败经 wire 携带完整帧后同样落
        /// 在本地结算里。
        payload: Vec<u8>,
        target_node: Option<NodeId>,
        attempt: u32,
    },
    Cancelled {
        workflow_id: WorkflowId,
        task_id: TaskId,
        task_name: String,
        target_node: Option<NodeId>,
        attempt: u32,
    },
}

impl TaskCompletion {
    pub fn workflow_id(&self) -> &WorkflowId {
        match self {
            TaskCompletion::Completed { workflow_id, .. }
            | TaskCompletion::Failed { workflow_id, .. }
            | TaskCompletion::Cancelled { workflow_id, .. } => workflow_id,
        }
    }

    pub fn task_id(&self) -> &TaskId {
        match self {
            TaskCompletion::Completed { task_id, .. }
            | TaskCompletion::Failed { task_id, .. }
            | TaskCompletion::Cancelled { task_id, .. } => task_id,
        }
    }

    pub fn task_name(&self) -> &str {
        match self {
            TaskCompletion::Completed { task_name, .. }
            | TaskCompletion::Failed { task_name, .. }
            | TaskCompletion::Cancelled { task_name, .. } => task_name,
        }
    }

    pub fn target_node(&self) -> Option<&NodeId> {
        match self {
            TaskCompletion::Completed { target_node, .. }
            | TaskCompletion::Failed { target_node, .. }
            | TaskCompletion::Cancelled { target_node, .. } => target_node.as_ref(),
        }
    }

    /// 产出该结果的派发代数，用于结果回灌时的 attempt fencing。
    pub fn attempt(&self) -> u32 {
        match self {
            TaskCompletion::Completed { attempt, .. }
            | TaskCompletion::Failed { attempt, .. }
            | TaskCompletion::Cancelled { attempt, .. } => *attempt,
        }
    }
}

/// Actor 间消息返回的结构化错误信封。
///
/// 携带错误种类，使调用方可以按错误种类分支处理
///（如 `NotFound`、`Timeout`），而不必依赖错误字符串前缀匹配。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActorErrorEnvelope {
    pub kind: ActorErrorKind,
    pub message: String,
}

impl std::fmt::Display for ActorErrorEnvelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind.as_str(), self.message)
    }
}

impl ActorErrorKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Storage => "storage",
            Self::StorageIo => "storage_io",
            Self::Network => "network",
            Self::Serialization => "serialization",
            Self::Actor => "actor",
            Self::Workflow => "workflow",
            Self::Task => "task",
            Self::Worker => "worker",
            Self::Config => "config",
            Self::Metrics => "metrics",
            Self::NotFound => "not_found",
            Self::AlreadyExists => "already_exists",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::InvalidState => "invalid_state",
            Self::Unauthorized => "unauthorized",
            Self::Replay => "replay",
            Self::Internal => "internal",
        }
    }
}

/// Actor 间错误种类。
///
/// 与 [`crate::common::ActantError`] 的变体一一对应，但专门用于跨 Actor 边界序列化。
/// 使用 `snake_case` 保证 wire 格式稳定可读。
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActorErrorKind {
    Storage,
    StorageIo,
    Network,
    Serialization,
    Actor,
    Workflow,
    Task,
    Worker,
    Config,
    Metrics,
    NotFound,
    AlreadyExists,
    Timeout,
    Cancelled,
    InvalidState,
    Unauthorized,
    Replay,
    Internal,
}

impl From<&crate::common::ActantError> for ActorErrorEnvelope {
    fn from(err: &crate::common::ActantError) -> Self {
        use crate::common::ActantError;
        let (kind, message) = match err {
            ActantError::Storage(m) => (ActorErrorKind::Storage, m.clone()),
            ActantError::StorageIo(e) => (ActorErrorKind::StorageIo, e.to_string()),
            ActantError::Network(m) => (ActorErrorKind::Network, m.clone()),
            ActantError::Serialization(m) => (ActorErrorKind::Serialization, m.clone()),
            ActantError::Actor(m) => (ActorErrorKind::Actor, m.clone()),
            ActantError::Workflow(m) => (ActorErrorKind::Workflow, m.clone()),
            ActantError::Task(m) => (ActorErrorKind::Task, m.clone()),
            ActantError::Worker(m) => (ActorErrorKind::Worker, m.clone()),
            ActantError::Config(m) => (ActorErrorKind::Config, m.clone()),
            ActantError::Metrics(m) => (ActorErrorKind::Metrics, m.clone()),
            ActantError::NotFound(m) => (ActorErrorKind::NotFound, m.clone()),
            ActantError::AlreadyExists(m) => (ActorErrorKind::AlreadyExists, m.clone()),
            ActantError::Timeout(m) => (ActorErrorKind::Timeout, m.clone()),
            ActantError::Cancelled(m) => (ActorErrorKind::Cancelled, m.clone()),
            ActantError::InvalidState(m) => (ActorErrorKind::InvalidState, m.clone()),
            ActantError::Unauthorized(m) => (ActorErrorKind::Unauthorized, m.clone()),
            ActantError::Replay(m) => (ActorErrorKind::Replay, m.clone()),
            ActantError::Internal(m) => (ActorErrorKind::Internal, m.clone()),
        };
        Self { kind, message }
    }
}

impl From<crate::common::ActantError> for ActorErrorEnvelope {
    fn from(err: crate::common::ActantError) -> Self {
        Self::from(&err)
    }
}

impl From<ActorErrorEnvelope> for crate::common::ActantError {
    fn from(envelope: ActorErrorEnvelope) -> Self {
        match envelope.kind {
            ActorErrorKind::Storage => Self::Storage(envelope.message),
            ActorErrorKind::StorageIo => Self::StorageIo(std::io::Error::other(envelope.message)),
            ActorErrorKind::Network => Self::Network(envelope.message),
            ActorErrorKind::Serialization => Self::Serialization(envelope.message),
            ActorErrorKind::Actor => Self::Actor(envelope.message),
            ActorErrorKind::Workflow => Self::Workflow(envelope.message),
            ActorErrorKind::Task => Self::Task(envelope.message),
            ActorErrorKind::Worker => Self::Worker(envelope.message),
            ActorErrorKind::Config => Self::Config(envelope.message),
            ActorErrorKind::Metrics => Self::Metrics(envelope.message),
            ActorErrorKind::NotFound => Self::NotFound(envelope.message),
            ActorErrorKind::AlreadyExists => Self::AlreadyExists(envelope.message),
            ActorErrorKind::Timeout => Self::Timeout(envelope.message),
            ActorErrorKind::Cancelled => Self::Cancelled(envelope.message),
            ActorErrorKind::InvalidState => Self::InvalidState(envelope.message),
            ActorErrorKind::Unauthorized => Self::Unauthorized(envelope.message),
            ActorErrorKind::Replay => Self::Replay(envelope.message),
            ActorErrorKind::Internal => Self::Internal(envelope.message),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActorMessageResult {
    pub message_id: MessageId,
    pub payload: Vec<u8>,
    pub error: Option<ActorErrorEnvelope>,
}

/// 节点宿主平台信息，随心跳广播（节点可见性）。
///
/// 核心自动填充 `os`/`arch`/`actant_version`；`host_runtime` 由绑定层补充
/// （如 Python 层填 `platform.python_version()`），核心不感知任何语言语义。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlatformInfo {
    /// 操作系统（`std::env::consts::OS`）。
    pub os: String,
    /// CPU 架构（`std::env::consts::ARCH`）。
    pub arch: String,
    /// Actant crate 版本。
    pub actant_version: String,
    /// 宿主语言运行时描述（如 "CPython 3.12.1"）；纯 Rust 嵌入为 `None`。
    #[serde(default)]
    pub host_runtime: Option<String>,
}

impl PlatformInfo {
    /// 以本机平台信息构造；`host_runtime` 由调用方（绑定层）按需补充。
    pub fn detect() -> Self {
        Self {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            actant_version: env!("CARGO_PKG_VERSION").to_string(),
            host_runtime: None,
        }
    }
}

/// 单个标签集的序列化字节上限（key + value 长度之和）。
///
/// 标签由用户自定义且随心跳周期广播，超限直接整体丢弃并告警，防止
/// 恶意/误用配置把心跳载荷放大成带宽攻击面。
pub const NODE_LABELS_MAX_BYTES: usize = 4096;

/// 校验标签集总字节量是否在 [`NODE_LABELS_MAX_BYTES`] 之内。
pub fn node_labels_within_limit(labels: &std::collections::BTreeMap<String, String>) -> bool {
    labels.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() <= NODE_LABELS_MAX_BYTES
}

/// 运行时可变节点状态更新。
///
/// 每个字段 `None` 表示保持不变；`Some` 覆盖当前值。标签与配额随下一次
/// 心跳广播给集群，`draining` 同时让本地路由与远端候选跳过本节点。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStateUpdate {
    /// 新的标签集（整表覆盖）。
    pub labels: Option<std::collections::BTreeMap<String, String>>,
    /// 新的命名配额容量（整表覆盖；在用量按差值保留）。
    pub quotas: Option<std::collections::BTreeMap<String, u32>>,
    /// `true` 停止接纳新任务并让远端路由跳过；`false` 恢复。
    pub draining: Option<bool>,
}

/// 混合逻辑时钟时间戳（wire 协议依赖此类型）。
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
#[rkyv(bytecheck())]
pub struct HlcTimestamp {
    wall_time: u64,
    logical: u32,
}

impl HlcTimestamp {
    pub fn wall_time(&self) -> u64 {
        self.wall_time
    }

    pub fn logical(&self) -> u32 {
        self.logical
    }

    pub fn from_parts(wall_time: u64, logical: u32) -> Self {
        Self { wall_time, logical }
    }
}

impl PartialOrd for HlcTimestamp {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HlcTimestamp {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.wall_time().cmp(&other.wall_time()) {
            Ordering::Equal => self.logical().cmp(&other.logical()),
            other => other,
        }
    }
}

pub struct HybridLogicalClock {
    inner: Mutex<Inner>,
}

struct Inner {
    last_time: u64,
    logical: u32,
}

impl HybridLogicalClock {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                last_time: 0,
                logical: 0,
            }),
        }
    }

    /// 从持久化的最大事件时间戳恢复本地时钟下界。
    ///
    /// 重启后物理时钟可能回拨（NTP 调整、VM 恢复）；恢复下界后，下一次
    /// [`tick`](Self::tick) 一定严格大于 `last`，保证新事件不会排在已有
    /// 事件（及其重放水位）之前。
    pub fn restore(&self, last: HlcTimestamp) {
        let mut inner = self.inner.lock();
        let physical = Self::physical_now();
        let wall = physical.max(last.wall_time());
        inner.logical = if wall == last.wall_time() {
            last.logical()
        } else {
            0
        };
        inner.last_time = wall;
    }

    fn physical_now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    }

    pub fn tick(&self) -> HlcTimestamp {
        let mut inner = self.inner.lock();
        let physical = Self::physical_now();

        if physical > inner.last_time {
            inner.last_time = physical;
            inner.logical = 0;
        } else {
            // 饱和而非回绕：同一 wall_time 粒度内超过 2^32 次 tick 属极端边界
            // （时钟停滞/回拨叠加超高频事件），回绕会破坏 EventId 唯一性。
            inner.logical = inner.logical.saturating_add(1);
        }

        HlcTimestamp {
            wall_time: inner.last_time,
            logical: inner.logical,
        }
    }
}

impl Default for HybridLogicalClock {
    fn default() -> Self {
        Self::new()
    }
}

/// 等待点条件（持久化等待点原语）。
///
/// 纯数据结构，不解释条件语义、不触发唤醒；唤醒由 `Orchestrator` 的
/// 等待点 API 追加事件后推进状态机。定义在 common 是因为它同时属于
/// journal 的稳定事件载荷（`JournalEvent::WaitPointRegistered`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum WaitCondition {
    /// 外部信号触发（经 Signals capability 递交）。
    Signal {
        /// 信号名。与 wait_key 相互独立：wait_key 是注册表键，name 是信号语义名。
        name: String,
    },
    /// 定时到期唤醒。`deadline_ms` 为绝对 epoch 毫秒。
    Timer { deadline_ms: u64 },
    /// 挂起等待显式恢复：由 `Orchestrator::resume_suspended` 唤醒。
    ///
    /// 与 [`WaitCondition::Signal`] 的区别是**语义来源**——`Signal` 等待一个具名
    /// 业务事件，`Suspend` 等待操作员的恢复指令。二者共用
    /// `JournalEvent::SignalReceived` 作为唤醒事件，由本字段区分来源。
    Suspend,
}

/// DAG 节点定义：提交与 journal 共用的稳定结构。
///
/// `payload` 是不透明的业务载荷字节，Rust 不解析其语义。
#[derive(Debug, Clone, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(bytecheck())]
pub struct DagNode {
    pub task_id: TaskId,
    pub name: String,
    pub payload: Vec<u8>,
    pub retry_policy: Option<RetryPolicy>,
    pub timeout_ms: Option<u64>,
    /// 任务优先级（有符号整数）。数值越高越紧急。
    #[serde(default)]
    pub priority: i32,
    /// 任务放置声明，随节点派发为 `TaskDefinition::placement`。
    ///
    /// `where` 条件与 `needs` 资源申请的统一载体，语法与求值语义见
    /// [`crate::common::placement`]。空放置对任意可执行节点成立。
    #[serde(default)]
    pub placement: Placement,
    /// 数据依赖：派发前把这些任务的结果字节前置到载荷（按此顺序编号）。
    ///
    /// 载荷本身仍是宿主编码的不透明字节；内核只做**字节搬运**，不解析语义。
    /// 宿主在载荷里留出占位（Python 侧是 `_DeferredInput(index)`），worker
    /// 执行前按同一下标取值——声明式图因此不必在提交时就知道上游结果。
    ///
    /// 这些 id 必须同时是 DAG 前驱（数据依赖蕴含顺序依赖）：否则节点可能在
    /// 上游完成前就绪，派发时取不到结果。`submit_dag` 的 `DependsOn` 会自动
    /// 补边；手写 DAG 的调用方需自行保证。
    #[serde(default)]
    pub inputs: Vec<TaskId>,
}

/// 工作流提交的不可变描述（`JournalEvent::Submitted` 载荷）。
///
/// 任意节点都能据此判断“这是什么工作流、用哪版定义、带什么入参提交”，
/// 而不依赖提交进程的内存状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowInvocation {
    pub workflow_id: WorkflowId,
    /// flow 定义名；未通过定义注册提交时为空串。
    pub name: String,
    /// flow 定义版本；`0` 表示未声明。
    pub version: u32,
    /// 调用参数的序列化字节（上层序列化，Rust 不解析）。
    pub args: Vec<u8>,
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/common/model.rs"]
mod tests;
