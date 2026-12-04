use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// 节点拓扑角色。
///
/// 拓扑是部署配置而非两套运行时：同一套 core 通过角色决定
/// 「是否参与 workflow claim」「是否执行本地任务」「是否驱动 flow host」。
///
/// - [`NodeRole::Both`]（默认）：P2P 节点，既能编排也能执行本地任务。
/// - [`NodeRole::Orchestrator`]：只参与 claim 与 workflow 推进，不执行本地任务。
/// - [`NodeRole::Worker`]：只执行任务，永不 claim workflow、不驱动 flow host。
///
/// 序列化名固定为 `"both"` / `"orchestrator"` / `"worker"`，是 CLI 与
/// 配置文件的公开契约。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    /// 既能编排也能执行本地任务（P2P 默认）。
    #[default]
    Both,
    /// 仅编排：参与 claim、推进 workflow，不执行本地任务。
    Orchestrator,
    /// 仅执行：不 claim workflow、不驱动 flow host。
    Worker,
}

impl NodeRole {
    /// 解析角色名（`"both"` / `"orchestrator"` / `"worker"`）。
    ///
    /// 未知名称返回 [`crate::common::ActantError::Config`]，不做静默回退。
    pub fn parse(s: &str) -> Result<Self, crate::common::ActantError> {
        match s {
            "both" => Ok(Self::Both),
            "orchestrator" => Ok(Self::Orchestrator),
            "worker" => Ok(Self::Worker),
            other => Err(crate::common::ActantError::Config(format!(
                "unknown node role '{other}': expected one of both, orchestrator, worker"
            ))),
        }
    }

    /// 稳定字符串名（与 serde 序列化一致）。
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Both => "both",
            Self::Orchestrator => "orchestrator",
            Self::Worker => "worker",
        }
    }

    /// 是否参与 workflow claim / 故障接管 / flow host。
    pub fn can_orchestrate(&self) -> bool {
        matches!(self, Self::Both | Self::Orchestrator)
    }

    /// 是否允许在本节点执行任务。
    pub fn can_execute_locally(&self) -> bool {
        matches!(self, Self::Both | Self::Worker)
    }
}

impl std::fmt::Display for NodeRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 发现模式 — 内置策略名称。
///
/// 包装 `String` 的新类型，构造须经过 [`DiscoveryMode::parse`] 校验。
/// 未知名称在启动时返回 [`crate::common::ActantError::Config`] 而非静默回退默认值。
///
/// 内置名称见 [`discovery_mode`] 模块。自定义发现策略应通过 Rust `Discovery` trait
/// 扩展（纯 Rust 嵌入场景）或后续由 Python 层注入。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DiscoveryMode(pub String);

impl DiscoveryMode {
    /// 不做校验地构造 `DiscoveryMode`。
    ///
    /// 校验构造请用 [`DiscoveryMode::parse`]。此原始构造器供反序列化和测试使用。
    pub fn new_unchecked(s: impl Into<String>) -> Self {
        Self(s.into())
    }

    /// 校验构造器。
    ///
    /// 仅当名称是内置发现模式时返回 `Ok`，否则返回
    /// [`crate::common::ActantError::Config`] — 不做静默回退。
    pub fn parse(s: &str) -> Result<Self, crate::common::ActantError> {
        if matches!(
            s,
            discovery_mode::NONE | discovery_mode::LOCAL | discovery_mode::DNS
        ) {
            Ok(Self(s.to_string()))
        } else {
            Err(crate::common::ActantError::Config(format!(
                "unknown discovery mode '{}': expected one of {}, {}, {}",
                s,
                discovery_mode::NONE,
                discovery_mode::LOCAL,
                discovery_mode::DNS
            )))
        }
    }

    /// 校验此名称已注册。在启动时调用。
    pub fn validate(&self) -> Result<(), crate::common::ActantError> {
        Self::parse(self.as_str()).map(|_| ())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for DiscoveryMode {
    fn default() -> Self {
        Self(discovery_mode::LOCAL.to_string())
    }
}

impl std::fmt::Display for DiscoveryMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 内置发现模式常量。
///
/// - `none`：无自动发现，仅靠 `bootstrap_nodes` 显式拨号。
/// - `local`：n0 预设（DNS + Pkarr 发布 + relay 兜底），适合互联网节点。
/// - `dns`：仅 DNS endpoint 发现（`DnsAddressLookup` + `PkarrPublisher`），无 relay。
///   适合 K8s Headless Service / 自建 DNS 场景：通过 `dns_origin_domain` 指定起源域。
pub mod discovery_mode {
    /// 无自动发现。须通过 `bootstrap_nodes` 或 `dial()` 显式拨号。用于测试和 CI。
    pub const NONE: &str = "none";
    /// n0 预设：DNS Pkarr + relay 兜底。互联网节点的默认模式。
    pub const LOCAL: &str = "local";
    /// 仅 DNS endpoint 发现（无 relay）。配合 `dns_origin_domain` 使用。
    pub const DNS: &str = "dns";
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ActantConfig {
    pub actor: ActorConfig,
    pub worker: WorkerConfig,
    pub network: NetworkConfig,
    pub workflow: WorkflowConfig,
    pub store: StoreConfig,
    pub failover: FailoverConfig,
    pub gossip: GossipConfig,
    /// 任务 payload 签名密钥。
    ///
    /// - 非空时：所有任务 payload 使用 BLAKE3 keyed hash 签名，反序列化前验证签名，
    ///   防止恶意节点投递篡改 payload（生产环境推荐）。
    /// - 空时：禁用签名验证，payload 直接透传（仅用于开发/测试）。
    pub payload_signing_key: Vec<u8>,
    /// 强制要求 payload 签名。生产环境硬约束。
    ///
    /// - `false`（默认）：`payload_signing_key` 为空时仅 `warn` 日志，不阻止启动
    ///   （开发/测试的宽容语义；生产环境应显式置 `true`）。
    /// - `true`：`payload_signing_key` 为空时启动直接返回
    ///   [`crate::common::ActantError::Config`]，防止生产环境静默运行无签名模式。
    ///
    /// 由 `ActantConfig::validate` 在启动时强制检查，RuntimeBuilder 在 build 前
    /// 调用 validate，因此无法绕过。
    #[serde(default)]
    pub require_payload_signing: bool,
    /// 用户自定义节点标签，随心跳广播给集群。
    ///
    /// 总字节量（key + value 长度之和）超过 [`crate::common::model::NODE_LABELS_MAX_BYTES`]
    /// 时心跳整体置空标签并告警。
    #[serde(default)]
    pub node_labels: BTreeMap<String, String>,
    /// 宿主语言运行时描述，由绑定层填充（如 "CPython 3.12.1"）。
    /// 核心/纯 Rust 嵌入为 `None`。核心自动填充 os/arch/actant_version。
    #[serde(default)]
    pub node_host_runtime: Option<String>,
}

impl ActantConfig {
    /// 校验策略名称、零值容量/间隔与签名约束。
    ///
    /// 在启动时、反序列化或 PyConfig 转换后调用，以明确的错误拒绝未知发现模式、
    /// 调度器类型，以及会在运行期 panic 或永久阻塞的零值配置。
    ///
    /// # Payload 签名约束
    ///
    /// 当 `require_payload_signing = true` 时，`payload_signing_key` 必须非空，
    /// 否则返回 [`crate::common::ActantError::Config`]。这为生产环境提供硬失败
    /// 语义，避免依赖运行时 `warn` 日志被忽视。
    pub fn validate(&self) -> Result<(), crate::common::ActantError> {
        self.worker.scheduler_kind.validate()?;
        self.worker.validate_pools()?;
        self.network.discovery_mode.validate()?;
        self.failover.validate()?;
        // 零值容量/间隔会让 tokio channel 或 interval 在运行期 panic，
        // 在启动期一次性拒绝。`worker.max_concurrent_tasks = 0` 例外：
        // 它是 submit-only 节点的合法配置，由 Worker 派发闸显式处理。
        require_nonzero("actor.mailbox_capacity", self.actor.mailbox_capacity as u64)?;
        require_nonzero(
            "network.event_channel_capacity",
            self.network.event_channel_capacity as u64,
        )?;
        require_nonzero(
            "worker.pending_result_channel_capacity",
            self.worker.pending_result_channel_capacity as u64,
        )?;
        require_nonzero(
            "network.max_message_size",
            self.network.max_message_size as u64,
        )?;
        require_nonzero(
            "workflow.state_poll_interval_ms",
            self.workflow.state_poll_interval_ms,
        )?;
        require_nonzero(
            "workflow.persist_flush_interval_ms",
            self.workflow.persist_flush_interval_ms,
        )?;
        require_nonzero(
            "gossip.heads_broadcast_interval_ms",
            self.gossip.heads_broadcast_interval_ms,
        )?;
        // `worker.default_task_timeout_ms = 0` 是合法配置：0 = 无硬超时，
        // dispatcher 对 `timeout.is_zero()` 显式走 pending 永不到期分支，
        // 不会像早期那样 sleep(0) 立即到期把任务秒杀。
        if self.require_payload_signing && self.payload_signing_key.is_empty() {
            return Err(crate::common::ActantError::Config(
                "require_payload_signing=true but payload_signing_key is empty; \
                 configure a non-empty shared secret or set require_payload_signing=false \
                 for development"
                    .into(),
            ));
        }
        if self.network.require_signed_records && self.payload_signing_key.is_empty() {
            return Err(crate::common::ActantError::Config(
                "network.require_signed_records=true but payload_signing_key is empty; \
                 heartbeat / claim MAC needs the cluster shared secret"
                    .into(),
            ));
        }
        // map_size=0 会让 LMDB open 直接失败（mmap 长度非法），启动期拒绝。
        // `worker.worker_program` 为空不在此拒绝：纯 Rust 嵌入方注入
        // TaskDispatcher 时不 spawn worker 进程，空串是合法默认。
        if self.store.map_size == 0 {
            return Err(crate::common::ActantError::Config(
                "store.map_size must be non-zero (LMDB mmap length)".into(),
            ));
        }
        Ok(())
    }
}

fn require_nonzero(name: &str, value: u64) -> Result<(), crate::common::ActantError> {
    if value == 0 {
        return Err(crate::common::ActantError::Config(format!(
            "{name} must be >= 1"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActorConfig {
    pub mailbox_capacity: usize,
    /// 单个 Actor stop 超时（毫秒）。超时后放弃等待，使 shutdown 路径总能完成
    /// （如 network.shutdown）。默认 500ms。
    pub stop_timeout_ms: u64,
}

impl Default for ActorConfig {
    fn default() -> Self {
        Self {
            mailbox_capacity: 1024,
            stop_timeout_ms: 500,
        }
    }
}

/// 调度器类型 — 内置策略名称。
///
/// 包装 `String` 的新类型，通过 [`SchedulerKind::parse`] 校验。
/// 未知名称在启动时返回 [`crate::common::ActantError::Config`] 而非静默回退默认值。
///
/// 内置名称见 [`scheduler_kind`] 模块。自定义调度策略应通过 Rust `Scheduler` trait
/// 扩展（纯 Rust 嵌入场景）或后续由 Python 层注入。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchedulerKind(pub String);

impl SchedulerKind {
    /// 不做校验地构造 `SchedulerKind`。
    pub fn new_unchecked(s: impl Into<String>) -> Self {
        Self(s.into())
    }

    /// 校验构造器 — 检查内置调度器种类。
    pub fn parse(s: &str) -> Result<Self, crate::common::ActantError> {
        if matches!(s, scheduler_kind::FIFO | scheduler_kind::PRIORITY) {
            Ok(Self(s.to_string()))
        } else {
            Err(crate::common::ActantError::Config(format!(
                "unknown scheduler kind '{}': expected one of {}, {}",
                s,
                scheduler_kind::FIFO,
                scheduler_kind::PRIORITY
            )))
        }
    }

    /// 校验此名称已注册。在启动时调用。
    pub fn validate(&self) -> Result<(), crate::common::ActantError> {
        Self::parse(self.as_str()).map(|_| ())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for SchedulerKind {
    fn default() -> Self {
        Self(scheduler_kind::PRIORITY.to_string())
    }
}

impl std::fmt::Display for SchedulerKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 内置调度器类型常量。
pub mod scheduler_kind {
    pub const PRIORITY: &str = "priority";
    pub const FIFO: &str = "fifo";
}

/// 缺省执行池名。普通任务（未声明 `pool=`）路由到此池。
///
/// 同时是节点配额键与任务 claim 键；`actant-core` 的
/// `runtime::pool::DEFAULT_POOL_NAME` 是本常量的别名。
pub const DEFAULT_WORKER_POOL: &str = "default";

/// 一个本地执行池：独立 worker 容量与启动规格。
///
/// 池之间互相隔离（各自的进程池与信号量），任务通过 `placement.claim`
/// 的池名键选中执行池。`name` 同时是节点配额键，容量即 `workers`。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerPoolSpec {
    /// 池名。必须是唯一的非空字符串；非空池集合中必须存在 `"default"` 池。
    pub name: String,
    /// 池内 worker 子进程数（每个进程同一时刻执行一个任务）。
    pub workers: usize,
    /// 拉起本池 worker 子进程的可执行文件路径。
    #[serde(default)]
    pub worker_program: String,
    /// 传给 `worker_program` 的参数（不含 program 自身）。
    #[serde(default)]
    pub worker_args: Vec<String>,
    /// 注入本池 worker 子进程的环境变量。空表 = 完全继承父进程环境。
    #[serde(default)]
    pub worker_env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    /// 节点拓扑角色：决定是否 claim workflow 与是否执行本地任务。
    ///
    /// 默认 [`NodeRole::Both`]，保持 P2P 行为不变。
    #[serde(default)]
    pub role: NodeRole,
    /// 调度器类型，内置项见 [`scheduler_kind`]。
    #[serde(default = "default_scheduler_kind")]
    pub scheduler_kind: SchedulerKind,
    /// 任务默认硬超时（毫秒）；`0` 表示**无超时**（dispatch 跳过硬超时臂）。
    /// 与任务级 `timeout_ms = Some(0)` 视为未设置同一口径。
    #[serde(default)]
    pub default_task_timeout_ms: u64,
    /// 本地最大并发任务数（信号量背压 + 远端转发判断）。
    ///
    /// 配置了 worker 池时，该值在 `RuntimeBuilder::build` 中被归一化为所有池
    /// 的 worker 数之和，保持并发信号量与进程池总容量一致。
    pub max_concurrent_tasks: usize,
    /// 远端任务结果直连投递失败后的重试退避基数（毫秒）。
    ///
    /// 只影响重试节奏、不影响是否重试：结果重试队列按封顶指数退避一直重试到
    /// 投递成功或节点停机（放弃即丢结果，origin 会永久等待）。停机后由 origin
    /// 的失联接管 / 租约重投兜底。
    pub result_retry_base_delay_ms: u64,
    pub drain_timeout_secs: u64,
    /// 本地无法执行的任务（仅提交节点或远程转发失败）重新入队前的延迟（毫秒）。
    pub remote_fallback_delay_ms: u64,
    /// 任务因"无节点满足放置诉求"被延后（`Defer`）的最长等待时间（毫秒）。
    ///
    /// 超过该时长仍无匹配节点时，任务转为 `Failed` 并上报
    /// `no node satisfies required labels`，避免永久挂起。默认 30000ms。
    #[serde(default = "default_starvation_timeout_ms")]
    pub starvation_timeout_ms: u64,
    /// 本节点声明的命名配额容量（如 `"gpu": 2`）。
    ///
    /// 任务携带 `needs` 时，执行节点在本地原子扣减；容量耗尽则延后重入队。
    /// 心跳广播每项的**剩余**容量，路由策略据此避免转发到已满节点。
    /// 单维命名计数；多维资源（CPU/mem 向量）属第 3 层，不进核心。
    #[serde(default)]
    pub node_quotas: BTreeMap<String, u32>,
    /// 本地执行池。空且 `max_concurrent_tasks > 0` 时由
    /// `RuntimeBuilder::build` 合成单个 `default` 池（worker 数取该值，启动
    /// 规格取下方全局字段）；`max_concurrent_tasks = 0` 是 submit-only 节点，
    /// 不合成池也不拉起 worker。
    ///
    /// 池名同时是节点配额键：池内任务以 `claim[池名] = 1` 选中该池，因此
    /// 每个池的 worker 数会被归一化为 `node_quotas[池名]` 的容量。
    #[serde(default)]
    pub worker_pools: Vec<WorkerPoolSpec>,
    /// 合成 `default` 池时使用的 worker 可执行文件路径。
    ///
    /// 进程池以 `[worker_program, worker_args…]` 启动 worker；参数与环境变量
    /// 由绑定层或嵌入方提供（核心不感知任何语言语义）。Python 绑定层始终注入
    /// 运行中的解释器路径。显式配置 `worker_pools` 时本字段不参与。
    #[serde(default)]
    pub worker_program: String,
    /// 传给 `worker_program` 的参数（不含 program 自身）。Python 绑定层注入
    /// 模块入口形如 `["-m", "actant._internal.tasks.worker"]`。
    #[serde(default)]
    pub worker_args: Vec<String>,
    /// 注入 worker 子进程的环境变量。空表 = 完全继承父进程环境。
    /// Python 绑定层经此注入模块搜索路径（`PYTHONPATH`）；键唯一，重复注入
    /// 以最后一次为准。显式配置 `worker_pools` 时本字段不参与。
    #[serde(default)]
    pub worker_env: BTreeMap<String, String>,
    /// worker 进程崩溃后任务重新入队重路由的最大执行次数（含首次执行）。
    ///
    /// 进程崩溃（`ActantError::Worker`，worker 进程异常退出）属于基础设施级失败，
    /// 与业务失败、超时不同：任务会被清空 `target_node` 重新入队，由路由器重选
    /// 本地或远端节点重试。该次数即为上限，防止持久性崩溃在无退路时无限重路由。
    /// 默认 3（首次 + 最多 2 次转移）；超时与业务失败不参与此上限，保持原有失败语义。
    pub crash_failover_max_attempts: u32,
    /// 取消/硬超时触发后，向 worker 发送 `Cancel` 帧等待其协作退出的宽限期（毫秒）。
    /// 宽限期过后仍未退出则强杀进程。默认 2000ms。
    pub worker_cancel_grace_ms: u64,
    /// 待处理结果重试队列的通道容量。首次投递失败的结果将入队异步重试。
    pub pending_result_channel_capacity: usize,
    /// Worker 主循环批量 prefetch 的最小批量。
    ///
    /// `max_concurrent_tasks` 低于此值时，prefetch 批量大小仍取此值，
    /// 保证低并发节点也能一次拉取一批任务，减少 dequeue 调用次数。
    #[serde(default = "default_prefetch_min")]
    pub prefetch_min: usize,
    /// Worker 主循环批量 prefetch 的最大批量。
    ///
    /// 上限防止过度 prefetch 占用调度器内存。须 >= `prefetch_min`
    /// （构造时由 `Worker::new` 归一化，避免 `clamp` panic）。
    #[serde(default = "default_prefetch_max")]
    pub prefetch_max: usize,
}

fn default_prefetch_min() -> usize {
    16
}

fn default_prefetch_max() -> usize {
    64
}

fn default_scheduler_kind() -> SchedulerKind {
    SchedulerKind::default()
}

fn default_starvation_timeout_ms() -> u64 {
    30_000
}

impl Default for WorkerConfig {
    fn default() -> Self {
        // 进程池模型：worker 进程数与并发度默认取 CPU 核数。
        let proc_count = num_cpus::get().max(1);
        Self {
            role: NodeRole::default(),
            scheduler_kind: default_scheduler_kind(),
            default_task_timeout_ms: 30000,
            max_concurrent_tasks: proc_count,
            result_retry_base_delay_ms: 100,
            drain_timeout_secs: 30,
            remote_fallback_delay_ms: 500,
            starvation_timeout_ms: default_starvation_timeout_ms(),
            node_quotas: BTreeMap::new(),
            worker_pools: Vec::new(),
            crash_failover_max_attempts: 3,
            worker_program: String::new(),
            worker_args: Vec::new(),
            worker_env: BTreeMap::new(),
            worker_cancel_grace_ms: 2000,
            pending_result_channel_capacity: 256,
            prefetch_min: default_prefetch_min(),
            prefetch_max: default_prefetch_max(),
        }
    }
}

impl WorkerConfig {
    /// 校验执行池布局。
    ///
    /// 空集合合法：`max_concurrent_tasks > 0` 时由 `RuntimeBuilder::build`
    /// 合成 `default` 池；`0` 是 submit-only 节点（不拉起 worker）。非空集合
    /// 必须包含 [`DEFAULT_WORKER_POOL`]，池名非空、无首尾空白、唯一且不超过
    /// claim 键长度上限，`workers > 0` 且可映射为 u32 配额容量。
    ///
    /// 配额合并与总容量归一化不属于布局校验，由 builder 负责。
    pub fn validate_pools(&self) -> Result<(), crate::common::ActantError> {
        if self.worker_pools.is_empty() {
            return Ok(());
        }
        let mut names = std::collections::BTreeSet::new();
        let mut has_default = false;
        for pool in &self.worker_pools {
            if pool.name.trim().is_empty() {
                return Err(crate::common::ActantError::Config(
                    "worker pool name must not be empty".into(),
                ));
            }
            if pool.name != pool.name.trim() {
                return Err(crate::common::ActantError::Config(format!(
                    "worker pool name must not have surrounding whitespace: {:?}",
                    pool.name
                )));
            }
            if pool.name.len() > crate::common::placement::PLACEMENT_MAX_STR {
                return Err(crate::common::ActantError::Config(format!(
                    "worker pool name is {} bytes, limit is {}",
                    pool.name.len(),
                    crate::common::placement::PLACEMENT_MAX_STR
                )));
            }
            if pool.workers == 0 {
                return Err(crate::common::ActantError::Config(format!(
                    "worker pool '{}' must have at least one worker",
                    pool.name
                )));
            }
            if pool.workers > u32::MAX as usize {
                return Err(crate::common::ActantError::Config(format!(
                    "worker pool '{}' declares {} workers, exceeding the quota counter limit {}",
                    pool.name,
                    pool.workers,
                    u32::MAX
                )));
            }
            if !names.insert(pool.name.as_str()) {
                return Err(crate::common::ActantError::Config(format!(
                    "duplicate worker pool name '{}'",
                    pool.name
                )));
            }
            has_default |= pool.name == DEFAULT_WORKER_POOL;
        }
        if !has_default {
            return Err(crate::common::ActantError::Config(format!(
                "worker pools must include a '{DEFAULT_WORKER_POOL}' pool: plain tasks (no pool=) route there"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkConfig {
    /// 节点发现模式，内置常量见 [`discovery_mode`]。
    #[serde(default = "default_discovery_mode")]
    pub discovery_mode: DiscoveryMode,
    /// 引导节点 endpoint 地址（iroh EndpointAddr 格式）。
    pub bootstrap_nodes: Vec<String>,
    /// 并发直连请求-响应调用的排队上限：超出上限的调用在信号量上等待
    /// （受调用方超时钳制），不会被拒绝。
    pub max_pending_direct_requests: usize,
    /// 订阅后加入 gossip 话题的对端 endpoint ID 列表。
    /// 建立 gossip 订阅时通过 `GossipSender::join_peers` 自动添加这些对端。
    /// `bootstrap_nodes` 解析出的 endpoint id 会自动并入本集合，本字段只用于
    /// 仅有 endpoint id、不掌握地址的场景。
    #[serde(default)]
    pub gossip_bootstrap_peers: Vec<String>,
    /// 单个直连请求消息帧的最大字节数。超过此值将被拒绝，防止畸形或恶意对端导致 OOM。默认 16 MiB。
    ///
    /// 注意这只是**传输帧层**上限；所有远端输入随后还要过解码层
    /// `serialization::MAX_DECODE_SIZE`（4 MiB）——4 MiB 与本值之间的消息
    /// 能通过帧检查，但必在解码处失败。调大本值**不解除** 4 MiB 限制：
    /// 超过 4 MiB 的载荷应走 blob 通道（独立 ALPN，不受此约束）。
    #[serde(default = "default_max_message_size")]
    pub max_message_size: usize,
    /// P2P 节点认证白名单：允许加入集群的节点身份字符串集合。
    ///
    /// 空（默认）= 开放模式，接受任意对端。
    /// 非空时两处生效：传输层只接受 peer id 在列表内的对端直连（其余连接在
    /// 协议握手阶段即被关闭，不读取请求体）；failover 只接受 `node_id` 在
    /// 列表内的入站心跳。
    ///
    /// 元素是「节点身份字符串」，具体形态由传输层定义：iroh 传输下是 endpoint
    /// id（z32，`Runtime.peer_id`，此时 `node_id` 必须与之相等），自定义 fabric
    /// 下是 fabric 自己的节点标识。传输层身份与节点 id 不一致的 fabric 会在
    /// 启动期报 `Config` 错误，而不是静默失联。
    #[serde(default)]
    pub allowed_peer_ids: Vec<String>,
    /// 单次直连请求-响应调用的超时（毫秒）。覆盖 connect + open_bi + 读写全过程。
    /// 超时返回 `ActantError::Timeout`，防止对端故障导致调用方永久阻塞。默认 30s。
    #[serde(default = "default_direct_request_timeout_ms")]
    pub direct_request_timeout_ms: u64,
    /// iroh 绑定的 IPv4 监听端口。0 = 随机端口（默认）。
    #[serde(default)]
    pub listen_port: u16,
    /// iroh 绑定的 IPv4 监听 IP。空字符串或 "0.0.0.0" = 所有接口（默认）。
    #[serde(default)]
    pub listen_ip: String,
    /// 网络事件有界通道容量。
    ///
    /// `NetworkManager` 内部使用此容量的 `mpsc::channel` 缓冲 `NetworkEvent`。
    /// 控制面 gossip 消息（心跳 / claim / DAG 状态）在通道满时**背压等待**，
    /// 不丢弃；连接类事件（`PeerConnected` / `PeerDisconnected`）是观测性
    /// 通知，满时丢弃并仅记录日志。高吞吐场景下应适当增大此值。默认 1024。
    #[serde(default = "default_event_channel_capacity")]
    pub event_channel_capacity: usize,
    /// 自定义 DNS 起源域名，仅当 `discovery_mode = "dns"` 时生效。
    ///
    /// - 空字符串（默认）：使用 n0 公共 DNS 服务（`iroh.link`）。
    /// - 非空：使用此域名作为 DNS endpoint 发现的起源域，例如自建 DNS 服务时
    ///   填入 `actant.internal.example.com`。
    ///
    /// 节点会向此域发布 `_iroh.<z32-endpoint-id>.<origin_domain>` TXT 记录，
    /// 其他节点通过相同域查询。
    #[serde(default)]
    pub dns_origin_domain: String,
    /// 自定义 relay 集群 URL 列表。
    ///
    /// 非空时以 `RelayMode::Custom` **覆盖** preset 自带的 relay 配置
    /// （discovery 与 relay 正交：preset 决定发现机制，本字段决定中继）。
    /// 空（默认）= 沿用 preset 的 relay 设置。
    #[serde(default)]
    pub relay_endpoints: Vec<String>,
    /// 强制校验心跳与 claim 的成员记录 MAC（身份与信任）。
    ///
    /// `true` 时 `FailoverManager` 拒绝缺 MAC 或校验失败的 gossip 心跳与
    /// orchestrator claim——记录必须以集群共享密钥（`payload_signing_key`）
    /// 计算 BLAKE3 keyed MAC，且时间戳在 `failure_timeout_ms` 容差内。
    /// 信任模型与数据面一致：持有共享密钥即成员。
    /// `false`（默认，开发/单机模式）跳过校验；`Runtime.production()`
    /// 默认开启。开启时 `payload_signing_key` 必须非空（启动期校验）。
    #[serde(default)]
    pub require_signed_records: bool,
}

fn default_event_channel_capacity() -> usize {
    NetworkConfig::DEFAULT_EVENT_CHANNEL_CAPACITY
}

impl NetworkConfig {
    /// 默认在途直连请求-响应调用上限。
    pub const DEFAULT_MAX_PENDING_DIRECT_REQUESTS: usize = 1024;
    /// 默认直连请求消息帧最大尺寸（16 MiB）。
    pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;
    /// 默认直连请求-响应超时（30s）。
    pub const DEFAULT_DIRECT_REQUEST_TIMEOUT_MS: u64 = 30_000;
    /// 默认网络事件通道容量。
    pub const DEFAULT_EVENT_CHANNEL_CAPACITY: usize = 1024;
}

fn default_direct_request_timeout_ms() -> u64 {
    NetworkConfig::DEFAULT_DIRECT_REQUEST_TIMEOUT_MS
}

fn default_discovery_mode() -> DiscoveryMode {
    DiscoveryMode::default()
}

fn default_max_message_size() -> usize {
    NetworkConfig::DEFAULT_MAX_MESSAGE_SIZE
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            discovery_mode: default_discovery_mode(),
            bootstrap_nodes: Vec::new(),
            max_pending_direct_requests: Self::DEFAULT_MAX_PENDING_DIRECT_REQUESTS,
            gossip_bootstrap_peers: Vec::new(),
            max_message_size: default_max_message_size(),
            allowed_peer_ids: Vec::new(),
            direct_request_timeout_ms: default_direct_request_timeout_ms(),
            listen_port: 0,
            listen_ip: String::new(),
            event_channel_capacity: default_event_channel_capacity(),
            dns_origin_domain: String::new(),
            relay_endpoints: Vec::new(),
            require_signed_records: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowConfig {
    #[serde(default = "default_state_poll_interval_ms")]
    pub state_poll_interval_ms: u64,
    #[serde(default)]
    pub completed_retention_count: usize,
    /// 后台持久化刷新间隔（毫秒）。
    /// 脏工作流执行状态按此间隔批量写入存储，而非每次状态变更都写，减少写放大。
    /// 终态总是立即持久化。
    #[serde(default = "default_persist_flush_interval_ms")]
    pub persist_flush_interval_ms: u64,
    /// 事件历史留存：每个工作流最多保留多少条**已被快照吸收**的事件
    /// （即 `id <= 持久化水位` 的那一批）。
    ///
    /// `0` = **不裁剪**（显式关闭；journal（含终态结果字节）随该工作流
    /// 无限增长）。默认 `10000`：水位**之后**的事件永不裁剪——它们是
    /// 重放所需的增量，裁剪只影响已被快照吸收的历史。见事件历史留存策略。
    #[serde(default = "default_event_log_max_events_per_workflow")]
    pub event_log_max_events_per_workflow: usize,
}

// 部分反序列化（Deserialize）路径的默认值：与 `Default` 实现的字面量
// 一一对应（该实现的字段值由 test_workflow_config_defaults_match_rust
// 与 .pyi 文档三方钉住，调整默认值时同步修改这里）。
fn default_state_poll_interval_ms() -> u64 {
    500
}

fn default_persist_flush_interval_ms() -> u64 {
    200
}

fn default_event_log_max_events_per_workflow() -> usize {
    10000
}

impl Default for WorkflowConfig {
    fn default() -> Self {
        Self {
            // 默认值字面量被 `test_workflow_config_defaults_match_rust` 解析
            // 并与 .pyi 文档钉住；serde default 函数（部分反序列化路径）
            // 必须与这里的字面量一一对应，调整时两处同步改。
            // 该解析不识别数字分隔符，字面量不加 `_`。
            state_poll_interval_ms: 500,
            completed_retention_count: 1000,
            persist_flush_interval_ms: 200,
            event_log_max_events_per_workflow: 10000,
        }
    }
}

/// Store 持久化同步策略。
///
/// 控制写入路径的 fsync 行为，在 LMDB 打开时定稿（`MDB_NOSYNC` /
/// `MDB_NOMETASYNC`）。
///
/// | 模式 | 写延迟 | 数据丢失窗口 | 适用场景 |
/// |------|--------|--------------|----------|
/// | `Sync` | ~2.9 ms（含 fsync） | 0（提交即持久） | 关键状态（默认） |
/// | `NoMetaSync` | ~2.9 ms（数据页 fsync，meta 页不刷） | OS 崩溃时最近一次 meta 更新 | 可接受 meta 回退的写入密集场景 |
/// | `NoSync` | ~10-50 µs（mmap 写入） | OS 崩溃时未刷盘部分 | 可重建的缓存型数据 |
///
/// # `NoMetaSync` 语义
///
/// `NoMetaSync` 在 LMDB 打开时设置 `MDB_NOMETASYNC`：写事务 commit 时仍
/// fsync 数据页，但 meta 页（记录根页与事务 ID）不 fsync，交给 OS 异步刷盘。
/// 进程崩溃但 OS 正常运行时数据不丢失；OS 崩溃或断电时，已 fsync 的数据页
/// 可能因 meta 未落盘而不可见——回退到最近一次已持久化的 meta，而不是
/// 丢弃全部未刷盘写入。相比 `NoSync` 仍保证数据页顺序落盘，代价接近 `Sync`
/// （每次 commit 仍有数据页 fsync）；它的收益场景是同一事务内数据页较多、
/// meta 占比低的批量写，而不是单条小写入。
///
/// # `NoSync` 语义
///
/// `NoSync` 在 LMDB 打开时设置 `MDB_NOSYNC`：写事务 commit 时跳过 fsync，
/// 由 OS page cache 异步刷盘。进程崩溃但 OS 正常运行时数据不丢失；
/// OS 崩溃或断电时丢失最近未刷盘的写入。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "mode")]
pub enum SyncMode {
    /// 每次写事务 commit 即 fsync（默认，最强持久性）。
    #[default]
    Sync,
    /// 数据页 fsync，meta 页跳过 fsync（OS 崩溃时可能回退到上一个 meta）。
    NoMetaSync,
    /// 跳过 fsync，依赖 OS page cache 异步刷盘。
    NoSync,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreConfig {
    pub data_dir: Option<String>,
    pub map_size: usize,
    pub max_dbs: u32,
    /// 单 key 写入路径的同步策略。默认 [`SyncMode::Sync`]。
    ///
    /// 详见 [`SyncMode`] 文档对两种模式语义与权衡的说明。
    #[serde(default)]
    pub sync_mode: SyncMode,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            data_dir: None,
            // LMDB mmap 上限（32 GiB）。这是虚拟地址预留，不预分配磁盘空间；
            // 实际占用随数据增长。预留足够大是为了避免长跑写满后必须停机扩容。
            map_size: 32 * 1024 * 1024 * 1024,
            max_dbs: 16,
            sync_mode: SyncMode::default(),
        }
    }
}

/// 故障转移相关时序参数。
///
/// # 参数关系
///
/// 四个时序参数共同决定故障检测与工作流接管的行为，必须满足以下关系：
///
/// ```text
/// heartbeat_interval_ms < failure_timeout_ms < lease_duration_ms
///                                          <
///                            lease_expiry_check_interval_secs * 1000
///                                            (建议，非硬性约束)
/// ```
///
/// - **`heartbeat_interval_ms`**：节点发送心跳的间隔。必须远小于
///   `failure_timeout_ms`，以确保在超时窗口内至少有 2-3 次心跳机会，
///   避免网络抖动导致误判。建议 `failure_timeout_ms >= heartbeat_interval_ms * 3`。
///
/// - **`failure_timeout_ms`**：判定节点失联的超时阈值。超过此时间未收到心跳即认为
///   节点故障。必须小于 `lease_duration_ms`，否则旧持有者的租约尚未过期，
///   新节点无法安全接管工作流，可能导致双主。
///
/// - **`lease_duration_ms`**：工作流租约时长。持有者必须在此时间内续约，否则租约过期，
///   其他节点可竞争接管。默认 16000ms（固定值，不随 `failure_timeout_ms` 推导），
///   须保持严格大于 `failure_timeout_ms`；调大 `failure_timeout_ms` 时须同步调大本值，
///   否则启动校验会拒绝。
///
/// - **`lease_expiry_check_interval_secs`**：租约过期扫描周期。此值决定了从租约实际
///   过期到被检测到的延迟。建议 `lease_expiry_check_interval_secs * 1000 <=
///   lease_duration_ms / 2`，避免过期租约长时间未被清理。注意此参数以**秒**为单位，
///   其余三个以**毫秒**为单位，配置时注意单位转换。
///
/// # 故障转移时序示例
///
/// 默认值（`heartbeat=2s, failure=8s, lease=16s, check=4s`）下的典型流程：
///
/// ```text
/// t=0s    节点 A 持有工作流 W 的租约（有效期至 t=16s）
/// t=2s    A 发送心跳
/// t=4s    A 发送心跳
/// t=6s    A 发送心跳（最后一次）
/// t=8s    A 崩溃，停止心跳
/// t>14s   B 发现 `now - last_heartbeat > failure_timeout`（8s）→ 标记 A 失联
///         （判据是"最后一次心跳之后超过 timeout"，故最早也要等 t=6s+8s）
/// t≈14s   B 的故障检测轮次（周期 failure_timeout/2 = 4s）按一致性哈希选举：
///         若 W 的租约仍有效则**退让**，W 进入待接管表，逐轮重试
/// t=16s   W 的租约到期，此后 claim 不再退让
/// t≈18s   B 在下一轮故障检测中接管成功 → 重调度 W 的在途任务
/// ```
///
/// 注意 `lease_expiry_check_interval_secs` 只驱动 `expire_leases`（续租与本节点
/// 名下过期条目的清理），**不触发接管选举**；选举在故障检测循环里进行。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailoverConfig {
    /// 心跳发送间隔（毫秒）。建议 `failure_timeout_ms / 3` 以上。
    pub heartbeat_interval_ms: u64,
    /// 节点失联判定阈值（毫秒）。超过此时间未收到心跳即认为节点故障。
    /// 必须严格大于 `heartbeat_interval_ms`，严格小于 `lease_duration_ms`。
    pub failure_timeout_ms: u64,
    /// 租约过期扫描周期（**秒**）。注意与其他参数的单位差异。
    /// 必须满足（换算为毫秒）`* 1000 <= lease_duration_ms / 2`——默认
    /// 参数下即 ≤ 8s。违反该约束时失效租约滞留、本节点活跃租约过期后
    /// 长期处于「无有效租约仍在驱动」状态，双主窗口被放大。
    pub lease_expiry_check_interval_secs: u64,
    /// 工作流租约时长（毫秒）。默认 16000ms（固定值，不随
    /// `failure_timeout_ms` 推导）。必须严格大于 `failure_timeout_ms`，
    /// 否则故障检测完成前租约未过期，可能导致双主。
    #[serde(default = "default_lease_duration_ms")]
    pub lease_duration_ms: u64,
}

fn default_lease_duration_ms() -> u64 {
    16_000
}

impl Default for FailoverConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: 2000,
            failure_timeout_ms: 8000,
            // 4s 满足 validate 的 `<= lease_duration_ms / 2` 约束（默认
            // lease 16s）：失效租约滞留上界被钳在半个租期内。
            lease_expiry_check_interval_secs: 4,
            lease_duration_ms: default_lease_duration_ms(),
        }
    }
}

impl FailoverConfig {
    /// 校验时序参数关系满足故障转移安全约束。
    ///
    /// 启动时由 [`ActantConfig::validate`] 调用，违反即启动失败。五条约束的
    /// 清单、单位与违反后果见 `docs/architecture/failover.md`「时间参数」；
    /// 字段级约束写在各自字段文档里。返回
    /// [`ActantError::Config`](crate::common::ActantError::Config) 指明不满足项。
    pub fn validate(&self) -> Result<(), crate::common::ActantError> {
        if self.heartbeat_interval_ms == 0 {
            return Err(crate::common::ActantError::Config(format!(
                "failover.heartbeat_interval_ms must be > 0, got {}",
                self.heartbeat_interval_ms
            )));
        }
        if self.failure_timeout_ms <= self.heartbeat_interval_ms {
            return Err(crate::common::ActantError::Config(format!(
                "failover.failure_timeout_ms ({}) must be > heartbeat_interval_ms ({})",
                self.failure_timeout_ms, self.heartbeat_interval_ms
            )));
        }
        if self.lease_duration_ms <= self.failure_timeout_ms {
            return Err(crate::common::ActantError::Config(format!(
                "failover.lease_duration_ms ({}) must be > failure_timeout_ms ({}) to prevent split-brain",
                self.lease_duration_ms, self.failure_timeout_ms
            )));
        }
        if self.lease_expiry_check_interval_secs == 0 {
            return Err(crate::common::ActantError::Config(format!(
                "failover.lease_expiry_check_interval_secs must be > 0, got {}",
                self.lease_expiry_check_interval_secs
            )));
        }
        // 等价于 secs * 1000 > lease_ms / 2，但不做乘法：u64 用户输入下
        // 乘法在 debug 构建会 panic、release 构建回绕绕过校验（嵌套下取整
        // 等价：floor(floor(x/2)/1000) == floor(x/2000)）。
        if self.lease_expiry_check_interval_secs > self.lease_duration_ms / 2000 {
            return Err(crate::common::ActantError::Config(format!(
                "failover.lease_expiry_check_interval_secs ({}) must satisfy \
                 {}s <= lease_duration_ms / 2 ({}ms), to keep stale-lease latency \
                 within half a lease period",
                self.lease_expiry_check_interval_secs,
                self.lease_expiry_check_interval_secs,
                self.lease_duration_ms / 2
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GossipConfig {
    /// 周期性广播工作流 heads 的间隔（毫秒）。默认 30 秒。
    ///
    /// heads 是快照复制的唯一触发源：对端发现本地缺失或计数落后时才拉取
    /// 全量状态。间隔决定接管方拿到状态副本的最长延迟。
    pub heads_broadcast_interval_ms: u64,
}

impl Default for GossipConfig {
    fn default() -> Self {
        Self {
            heads_broadcast_interval_ms: 30_000,
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/common/config.rs"]
mod tests;
