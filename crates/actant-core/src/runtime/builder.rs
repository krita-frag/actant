//! 运行时构建器。
//!
//! 负责根据配置顺序构造 network → store → actor → workflow → capability 各子系统。
//! 此处只包含不依赖 PyO3 的纯 Rust 初始化逻辑；Python callable 的注册保留在 `src/py/`。

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use crate::common::scheduler_kind;
use crate::common::{ActantConfig, ActantError, ActorId, NodeId, TaskDefinition, WorkerPoolSpec};
use crate::runtime::actor::ActorSystem;
use crate::runtime::dispatcher::{
    DisabledTaskDispatcher, ProcessTaskDispatcher, TaskDispatcher, WorkerLaunchSpec,
};
use crate::runtime::events::EventTap;
use crate::runtime::layout::{IDENTITY_KEY_FILE, ORCHESTRATOR_DIR, STORE_DIR};
use crate::runtime::network::Transport;
use crate::runtime::pool::{PoolLayout, PooledTaskDispatcher, DEFAULT_POOL_NAME};
use crate::runtime::state::{LmdbStore, Store};
use crate::runtime::workflow::orchestrator::Orchestrator;
use crate::runtime::workflow::Worker;
use crate::runtime::workflow::{FailoverManager, Scheduler, TaskQueue};

const FORBIDDEN_SYSTEM_DIRS: &[&str] = &[
    "/",
    "/etc",
    "/bin",
    "/sbin",
    "/usr",
    "/lib",
    "/lib64",
    "/dev",
    "/proc",
    "/sys",
    "/boot",
    "/var/log",
    "C:\\Windows",
    "C:\\Program Files",
    "C:\\Program Files (x86)",
    "C:\\ProgramData",
];

/// 解析持久化目录：显式参数优先，其次 `config.store.data_dir`。
///
/// builder 与 PyO3 绑定层共用本函数，保证两个入口的优先级不会漂移。
pub fn resolve_data_dir(
    explicit: Option<String>,
    config: &crate::common::ActantConfig,
) -> Result<String, ActantError> {
    explicit
        .or_else(|| config.store.data_dir.clone())
        .ok_or_else(|| {
            ActantError::Config(
                "data_dir is required: pass it explicitly or set config.store.data_dir".into(),
            )
        })
}

/// 校验 operator 提供的 `data_dir` 配置。
///
/// 黑名单语义：黑名单目录是 `data_dir` 的**祖先（或相等）即拒绝**，而非仅
/// 精确匹配——防止 `/etc/actant`、`/usr/local/x` 等系统目录子路径被当作数据目录。
/// 唯一例外是 `/`：它是一切绝对路径的祖先，只做精确匹配（否则所有合法目录
/// 都会被拒绝）。
///
/// 路径归一化：`data_dir` 在首次启动时通常尚不存在，无法直接 canonicalize。
/// 实现为从候选路径逐级向上找到第一个已存在的祖先做 canonicalize（消除
/// symlink 差异，如 macOS `/var` → `/private/var`），再把其余字面量组件拼回
/// 后比对；黑名单项同样 canonicalize 后比对。
pub(crate) fn validate_data_dir(data_dir: &str) -> Result<(), ActantError> {
    let trimmed = data_dir.trim();
    if trimmed.is_empty() {
        return Err(ActantError::Config("data_dir must not be empty".into()));
    }
    let candidate = Path::new(trimmed);

    // 逐级向上找第一个已存在的祖先做 canonicalize；全部不存在（如相对路径
    // 组件耗尽）时跳过归一化——此时无法解析 symlink，维持宽松放行。
    let mut probe = candidate.to_path_buf();
    let canonical = loop {
        match probe.canonicalize() {
            Ok(base) => {
                // probe 由 candidate 逐级 parent() 得到，必为其路径前缀。
                // 不变量被破坏时无法可靠归一化，fail-closed 拒绝配置而非
                // 用空后缀静默放行。
                let Ok(suffix) = candidate.strip_prefix(&probe) else {
                    return Err(ActantError::Config(format!(
                        "data_dir {trimmed:?} cannot be normalized against {}",
                        probe.display()
                    )));
                };
                break base.join(suffix);
            }
            Err(_) => match probe.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => probe = parent.to_path_buf(),
                _ => return Ok(()),
            },
        }
    };

    for forbidden in FORBIDDEN_SYSTEM_DIRS {
        let Ok(canon_forbidden) = Path::new(forbidden).canonicalize() else {
            continue;
        };
        let hit = if *forbidden == "/" {
            canonical == canon_forbidden
        } else {
            // starts_with 为按组件的前缀比较：/etc/actant starts_with /etc，
            // 且不会误匹配 /etcfoo 这类共享字符前缀的路径。
            canonical.starts_with(&canon_forbidden)
        };
        if hit {
            return Err(ActantError::Config(format!(
                "data_dir must not point at system directory {}",
                forbidden
            )));
        }
    }
    Ok(())
}

/// 初始化 actor 系统（系统 actor 专用本地运行时，无持久化）。
///
/// `config` 来自 [`ActantConfig::actor`]：mailbox 容量与单 Actor stop 超时
/// 必须在此传入，否则 `ActorSystem::new` 会使用默认值，配置项静默失效。
/// 工作流恢复由 orchestrator 的统一工作流历史承载；mailbox 与 actor 状态
/// 均为进程内存活对象，跨重启不保留。
pub(crate) fn init_actor_system(
    node_id: &NodeId,
    config: &crate::common::ActorConfig,
) -> Result<Arc<ActorSystem>, ActantError> {
    let system = Arc::new(
        ActorSystem::new()
            .with_config(config.clone())
            .with_node_id(node_id.clone()),
    );
    Ok(system)
}

/// 读取 `data_dir/identity.key`；不存在时返回 `None`。
fn read_identity_key(data_dir: &Path) -> Result<Option<iroh::SecretKey>, ActantError> {
    let path = data_dir.join(IDENTITY_KEY_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = std::fs::read(&path)
        .map_err(|e| ActantError::Config(format!("failed to read identity.key: {e}")))?;
    let seed: [u8; 32] = bytes.try_into().map_err(|v: Vec<u8>| {
        ActantError::Config(format!(
            "identity.key corrupt: expected 32 bytes, got {}",
            v.len()
        ))
    })?;
    Ok(Some(iroh::SecretKey::from_bytes(&seed)))
}

/// 加载或创建节点身份密钥（identity.key）。
///
/// 节点身份 = iroh endpoint keypair：`data_dir/identity.key` 存 raw 32 字节
/// ed25519 seed（unix 0600）。存在则加载（endpoint id 跨重启稳定，使
/// `allowed_peer_ids` 白名单可维护）；否则生成并写入。调用方保证 `data_dir`
/// 已存在（`validate_data_dir` 之后）。
fn load_or_create_identity(data_dir: &Path) -> Result<iroh::SecretKey, ActantError> {
    let path = data_dir.join(IDENTITY_KEY_FILE);
    if let Some(key) = read_identity_key(data_dir)? {
        tracing::info!("loaded node identity key from {}", path.display());
        return Ok(key);
    }
    let key = iroh::SecretKey::generate();
    #[cfg(unix)]
    {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(|e| ActantError::Config(format!("failed to create identity.key: {e}")))?;
        file.write_all(&key.to_bytes())
            .map_err(|e| ActantError::Config(format!("failed to write identity.key: {e}")))?;
    }
    #[cfg(not(unix))]
    {
        // create_new 防两进程并发首启互相覆写身份（unix 分支同语义）。
        // Windows 无 0600 的直接等价物：ACL 收紧未实现，密钥继承卷默认
        // 权限——data_dir 应放在受限目录（见 sla-baseline 已知边界）。
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| ActantError::Config(format!("failed to create identity.key: {e}")))?;
        file.write_all(&key.to_bytes())
            .map_err(|e| ActantError::Config(format!("failed to write identity.key: {e}")))?;
    }
    tracing::info!("generated new node identity key at {}", path.display());
    Ok(key)
}

/// 未显式命名节点的默认 ID：`data_dir` 中持久身份的 endpoint id。
///
/// 与 iroh endpoint 公钥一致，因此集群内唯一、重启稳定（`identity.key`
/// 持久化）。显式命名仍由调用方负责唯一性；需要读得懂的展示名请用
/// `node_labels`。
pub fn resolve_node_id(data_dir: &str) -> Result<NodeId, ActantError> {
    validate_data_dir(data_dir)?;
    let dir = Path::new(data_dir);
    std::fs::create_dir_all(dir)
        .map_err(|e| ActantError::Config(format!("failed to create data_dir: {e}")))?;
    let key = load_or_create_identity(dir)?;
    Ok(NodeId::new(key.public().to_string()))
}

/// 只读读取已持久化身份的 endpoint id；`identity.key` 不存在时返回 `None`。
///
/// 供部署流水线在**启动前**登记 `allowed_peer_ids`：先用 [`resolve_node_id`]
/// 生成身份（CLI: `actant identity init`），再用本函数读取（`actant identity
/// show`）。不创建目录、不生成密钥。
pub fn read_node_id(data_dir: &str) -> Result<Option<NodeId>, ActantError> {
    Ok(read_identity_key(Path::new(data_dir))?.map(|key| NodeId::new(key.public().to_string())))
}

/// 校验并去重 `allowed_peer_ids`：元素是节点身份字符串（形态由传输层定义）。
///
/// 只做结构性校验（非空、无首尾空白、无内部空白）——身份字符串的语法归传输层：
/// iroh 是 z32 endpoint id，自定义 fabric 可以是任意节点名。写成完整
/// `endpoint_addr` 虽然看起来像"节点地址"，但永远不会与对端身份相等，结果是
/// 节点静默失联；带空白的条目几乎必然是配置笔误，故提前失败。
fn normalize_allowed_peer_ids(peers: &[String]) -> Result<Vec<String>, ActantError> {
    let mut normalized: Vec<String> = Vec::with_capacity(peers.len());
    for raw in peers {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ActantError::Config(
                "invalid allowed_peer_ids entry '': empty entries are not allowed".into(),
            ));
        }
        if trimmed.contains(char::is_whitespace) {
            return Err(ActantError::Config(format!(
                "invalid allowed_peer_ids entry '{raw}': identity strings must not contain whitespace"
            )));
        }
        if !normalized.iter().any(|e| e == trimmed) {
            normalized.push(trimmed.to_string());
        }
    }
    Ok(normalized)
}

/// 归一化本地执行池布局，供 `build` 构造分发器。
///
/// - `worker_pools` 为空且 `max_concurrent_tasks > 0`：用该值与全局启动规格
///   合成单个 `default` 池。
/// - `worker_pools` 为空且 `max_concurrent_tasks == 0`：submit-only 节点，
///   不合成池、也不拉起 worker（builder 使用禁用分发器）。
/// - 显式配置池：布局合法性由 [`crate::common::WorkerConfig::validate_pools`]
///   统一校验；总容量 = 各池 worker 数之和，写回 `max_concurrent_tasks`。
///
/// 池名同时是配额键：所有池（含合成的 `default` 池）的 `workers` 都会写进
/// `node_quotas`。显式 `pool="default"` 会注入 `claim["default"] = 1`，缺少该
/// 配额键会让任务被准入拒绝，因此合成池也必须登记。`node_quotas` 里同名键的
/// 既有值必须与池容量一致；不一致说明同一份容量被声明了两遍且互相矛盾，
/// 启动期直接拒绝。
fn normalize_worker_pools(worker: &mut crate::common::WorkerConfig) -> Result<(), ActantError> {
    if worker.worker_pools.is_empty() {
        if worker.max_concurrent_tasks == 0 {
            return Ok(());
        }
        worker.worker_pools.push(WorkerPoolSpec {
            name: DEFAULT_POOL_NAME.to_string(),
            workers: worker.max_concurrent_tasks,
            worker_program: worker.worker_program.clone(),
            worker_args: worker.worker_args.clone(),
            worker_env: worker.worker_env.clone(),
        });
    }

    worker.validate_pools()?;
    let mut total = 0usize;
    for pool in &worker.worker_pools {
        total = total.checked_add(pool.workers).ok_or_else(|| {
            ActantError::Config("worker pool sizes overflow the local concurrency counter".into())
        })?;
    }

    for pool in &worker.worker_pools {
        let capacity = pool.workers as u32;
        match worker.node_quotas.get(&pool.name) {
            Some(existing) if *existing != capacity => {
                return Err(ActantError::Config(format!(
                    "worker pool '{}' declares {} workers but node_quotas['{}'] is {}: \
                     the pool size is the quota capacity",
                    pool.name, pool.workers, pool.name, existing
                )));
            }
            Some(_) => {}
            None => {
                worker.node_quotas.insert(pool.name.clone(), capacity);
            }
        }
    }
    worker.max_concurrent_tasks = total;
    Ok(())
}

/// 初始化 orchestrator，可选持久化。
///
/// `event_log_override` 非 `None` 时以注入实现替换默认 LMDB 事件日志
///（无 store 的纯内存场景注入值同样生效）。
pub(crate) async fn init_orchestrator(
    data_dir: Option<&str>,
    node_id: &NodeId,
    config: &ActantConfig,
    event_log_override: Option<Arc<dyn crate::runtime::state::log::EventLog>>,
) -> Result<Orchestrator, ActantError> {
    if let Some(dir) = data_dir {
        let db_path = Path::new(dir).join(ORCHESTRATOR_DIR);
        // orchestrator 子存储与主存储使用同一 StoreConfig（map_size / max_dbs /
        // sync_mode），保证持久化语义一致。LMDB open（mmap + 可能 fsync）是
        // 阻塞 IO，挪到阻塞线程池，与本文件外 `Store::open_with_config` 的
        // 口径一致。
        let store_config = config.store.clone();
        let store = tokio::task::spawn_blocking(move || {
            LmdbStore::open_with_config(&db_path, &store_config)
        })
        .await
        .map_err(|e| ActantError::Storage(format!("store open task panicked: {e}")))?
        .map_err(|e| ActantError::Storage(format!("failed to open store: {}", e)))?;
        let async_store = Store::new(store.clone());
        // 事件日志启动恢复失败（seq 元数据 / HLC 下界的 IO 级读取失败）必须
        // 使打开失败：带病运行会让时钟回拨时新事件键覆盖旧事件（fail-fast）。
        let event_log = match event_log_override {
            Some(log) => log,
            None => Arc::new(
                crate::runtime::state::log::LmdbEventLog::new(store.clone()).map_err(|e| {
                    ActantError::Storage(format!("failed to recover event log: {e}"))
                })?,
            ),
        };
        Ok(
            Orchestrator::recover(async_store, config.clone(), Some(event_log.clone()))
                .await
                .map_err(|e| ActantError::Workflow(format!("orchestrator recover failed: {}", e)))?
                .with_node_id(node_id.clone())
                .with_event_log(event_log),
        )
    } else {
        if config.workflow.event_log_max_events_per_workflow == 0 {
            tracing::info!(
                "event_log_max_events_per_workflow=0: journal grows unbounded per workflow                  (including terminal result bytes); set a cap or rely on store.map_size                  alerts for disk headroom"
            );
        }
        let mut orchestrator = Orchestrator::new()
            .with_node_id(node_id.clone())
            .with_config(config.clone());
        if let Some(event_log) = event_log_override {
            orchestrator = orchestrator.with_event_log(event_log);
        }
        Ok(orchestrator)
    }
}

/// [`init_worker`] 的参数。
pub(crate) struct WorkerInitParams<'a> {
    pub node_id: &'a NodeId,
    /// payload 签名密钥（结果回灌验签用；空 = 开发模式禁用）。
    pub signing_key: &'a [u8],
    pub network: &'a Arc<dyn Transport>,
    /// 观测 tap（Worker 生命周期 / 日志出口）。
    pub tap: EventTap,
    /// 任务结果 correctness 通道发布端。
    pub result_feed: crate::runtime::events::TaskResultFeed,
    /// 本地节点标签，注入 Worker 用于放置适配校验。
    pub node_labels: &'a BTreeMap<String, String>,
    /// 预构造远端路由策略。`None` 使用内置 `DefaultRoutePolicy`。
    pub route_policy: Option<Arc<dyn crate::runtime::workflow::RoutePolicy>>,
    /// 预构造调度器（注入）。`Some` 时忽略 `scheduler_kind` 字符串——
    /// 该实现被 [`TaskQueue::external`] 包装后作为 Worker 的队列。
    pub scheduler: Option<Arc<dyn crate::runtime::workflow::Scheduler>>,
    /// 多池布局。`Some` 时调度器按池分 lane，Worker 使用按池票据；
    /// `None` 保持单队列 + 全局票据（单池 / submit-only / 注入 dispatcher）。
    pub pool_layout: Option<Arc<PoolLayout>>,
    /// 本地编排回灌桥开关，透传给 Worker。Python 绑定层保持 false。
    pub orchestrator_ingest: bool,
    pub scheduler_kind: &'a str,
    pub worker_config: &'a crate::common::WorkerConfig,
    pub actor_system: Arc<ActorSystem>,
    pub task_dispatcher: Arc<dyn TaskDispatcher>,
    pub failover: &'a Arc<FailoverManager>,
    pub tokio_handle: tokio::runtime::Handle,
    /// 本地 WorkflowActor 的 id。用于接收远程任务结果。
    pub workflow_actor_id: Option<crate::common::ActorId>,
    /// 本地 DagGossipActor 的 id。用于处理工作流状态请求/响应主题。
    pub dag_gossip_actor_id: Option<crate::common::ActorId>,
}

/// 初始化 worker runtime。
///
/// 调度器是进程内共享的 [`TaskQueue`]——不经过 Actor 消息协议，
/// 因此出队不受编解码尺寸上限约束。
pub(crate) async fn init_worker(params: WorkerInitParams<'_>) -> Result<Worker, ActantError> {
    // 入队唤醒信号由 TaskQueue 持有：队列与 Worker 共享同一 `Arc<Notify>`——
    // 入队侧在 enqueue 后 notify，Worker 在等待新任务时 notified，
    // 事件驱动唤醒不经过事件系统。
    // 注入的现成调度器优先；字符串 kind 仅选择内置实现。
    let task_enqueued_notify = std::sync::Arc::new(tokio::sync::Notify::new());
    let queue: Arc<TaskQueue> = if let Some(layout) = params.pool_layout.clone() {
        if params.scheduler.is_some() {
            return Err(ActantError::Config(
                "a custom scheduler cannot be partitioned across worker pools; \
                 use a single pool or the built-in scheduler"
                    .into(),
            ));
        }
        Arc::new(TaskQueue::pooled(
            layout,
            params.scheduler_kind,
            task_enqueued_notify.clone(),
        )?)
    } else if let Some(scheduler) = params.scheduler.clone() {
        // 注入实现：队列操作转发给它，唤醒信号由包装层补齐。
        Arc::new(TaskQueue::external(scheduler, task_enqueued_notify.clone()))
    } else {
        match params.scheduler_kind {
            scheduler_kind::FIFO => {
                Arc::new(TaskQueue::fifo_with_notify(task_enqueued_notify.clone()))
            }
            scheduler_kind::PRIORITY => Arc::new(TaskQueue::priority_with_notify(
                task_enqueued_notify.clone(),
            )),
            other => {
                return Err(ActantError::Config(format!(
                    "unknown scheduler kind '{}': expected one of: {}, {}",
                    other,
                    scheduler_kind::FIFO,
                    scheduler_kind::PRIORITY
                )))
            }
        }
    };

    let failover_cb = params.failover.clone();
    let worker = Worker::new(
        params.node_id.clone(),
        params.network.clone(),
        crate::runtime::workflow::worker::WorkerChannels {
            tap: params.tap,
            result_feed: params.result_feed,
            task_notify: task_enqueued_notify,
        },
        queue,
        params.task_dispatcher,
        params.worker_config,
        params.signing_key.to_vec(),
        params.tokio_handle,
    )
    .with_actor_system(params.actor_system.clone())
    .with_orchestrator_ingest(params.orchestrator_ingest)
    .with_capacity_callback(Arc::new(move |available, max| {
        failover_cb.update_local_capacity(available, max);
    }));

    // 多池布局同时作用于调度器（lane）与 Worker（每池票据）。
    let worker = match params.pool_layout.clone() {
        Some(layout) => worker.with_pool_layout(layout),
        None => worker,
    };

    let worker = match params.workflow_actor_id {
        Some(id) => worker.with_workflow_actor_id(id),
        None => worker,
    };
    let worker = match params.dag_gossip_actor_id {
        Some(id) => worker.with_dag_gossip_actor_id(id),
        None => worker,
    };
    let worker = worker.with_local_labels(params.node_labels.clone());
    let worker = match params.route_policy {
        Some(policy) => worker.with_route_policy(policy),
        None => worker,
    };
    Ok(worker)
}

/// 构建 [`crate::runtime::Runtime`] 的 builder。
///
/// 顺序构造：network → store → actor → workflow → capability。
///
/// 已知边界：network 建立之后的装配步骤（订阅 / init_worker）若失败，
/// 返回路径依赖各资源的 Drop 回收——worker 进程由 dispatcher 的
/// kill-on-drop 保证，但 iroh endpoint 的 Arc drop 不发送关闭帧，会在
/// 长驻进程中滞留到 QUIC idle timeout（仅产生 "Aborting ungracefully"
/// 告警噪声，无功能影响）。彻底闭环需把 build 尾部整体收进带清理的
/// 作用域，借用结构改动不成比例，此处以文档明示。
pub struct RuntimeBuilder {
    node_id: NodeId,
    config: ActantConfig,
    data_dir: Option<String>,
    // ── 注入缝：缺省走内置实现，行为不变 ──
    scheduler: Option<Arc<dyn crate::runtime::workflow::Scheduler>>,
    route_policy: Option<Arc<dyn crate::runtime::workflow::RoutePolicy>>,
    task_dispatcher: Option<Arc<dyn TaskDispatcher>>,
    transport: Option<Arc<dyn Transport>>,
    event_log: Option<Arc<dyn crate::runtime::state::log::EventLog>>,
    /// 宿主注册的具名图语义（`Dag::graph_semantics = named:<name>` 选择）。
    ///
    /// 内置 `all_of` / `any_of` / `quorum:k` 不需要注册。注册发生在 `build`
    /// 之后、`recover_ready_tasks` 之前——恢复期只看得见内置实现，重挂必须早于
    /// 「按 pending 计数重建可执行任务」。
    graph_semantics: Vec<(String, Arc<dyn crate::runtime::workflow::GraphSemantics>)>,
    /// 本地编排回灌桥：Rust 原生 DAG 提交路径的依赖推进需要它。
    /// **默认关闭**——Python 绑定层由事件泵承担同职责，双重回灌会产生
    /// 重试裁决竞态；仅 Rust 嵌入方（无事件泵）应显式开启。
    orchestrator_ingest: bool,
}

/// 构建期 wire 密钥租约。
///
/// 密钥存放在进程级注册表（[`crate::common::register_wire_signing_key`]）。
/// 注册之后 `build` 仍有网络、存储、进程池等可失败步骤；提前返回时由 `Drop`
/// 注销本节点条目，避免失败的构建污染同进程后续 Runtime。成功返回前
/// [`WireKeyLease::disarm`]，注销职责移交 `Runtime::shutdown`。
struct WireKeyLease {
    node_id: NodeId,
    armed: bool,
}

impl WireKeyLease {
    fn new(node_id: &NodeId) -> Self {
        Self {
            node_id: node_id.clone(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WireKeyLease {
    fn drop(&mut self) {
        if self.armed {
            crate::common::register_wire_signing_key(&self.node_id, Vec::new());
        }
    }
}

impl RuntimeBuilder {
    pub fn new(node_id: NodeId, config: ActantConfig) -> Self {
        Self {
            node_id,
            config,
            data_dir: None,
            scheduler: None,
            route_policy: None,
            task_dispatcher: None,
            transport: None,
            event_log: None,
            graph_semantics: Vec::new(),
            orchestrator_ingest: false,
        }
    }

    /// 生效的拓扑角色：节点拓扑角色由 `config.worker.role` 声明，是构建期的
    /// 唯一来源。
    fn effective_role(&self) -> crate::common::NodeRole {
        self.config.worker.role
    }

    /// 启用本地编排回灌桥。
    ///
    /// 供**纯 Rust 嵌入**使用：Rust 原生 DAG 提交（`submit` + `start`）没有
    /// Python 事件泵，任务完成后的依赖推进（后继入队）与重试裁决须由 core
    /// 内的回灌桥承担。Python 绑定层**不得**开启——它的事件泵已做同一件事，
    /// 双重回灌会让重试裁决产生竞态。
    pub fn with_orchestrator_ingest(mut self, enabled: bool) -> Self {
        self.orchestrator_ingest = enabled;
        self
    }

    /// 注册具名图语义实现，供 `Dag::graph_semantics = GraphSemanticsSpec::Named`
    /// 选择（Python 侧 `submit_dag(..., semantics="named:<name>")`）。
    ///
    /// 名字与内置值（`all_of` / `any_of` / `quorum`）冲突、或重复注册时，
    /// `build` 报配置错误——同一份 DAG 在不同节点解析到不同实现是静默错误。
    pub fn with_graph_semantics(
        mut self,
        name: impl Into<String>,
        semantics: Arc<dyn crate::runtime::workflow::GraphSemantics>,
    ) -> Self {
        self.graph_semantics.push((name.into(), semantics));
        self
    }

    /// 注入自定义任务调度器。
    ///
    /// 替换内置的 priority/fifo [`TaskQueue`] 装配。注入时
    /// `config.worker.scheduler_kind` 字符串被忽略。
    ///
    /// 多执行池（`worker_pools` 长度 > 1）与注入调度器互斥：单个实现无法
    /// 复制成多条独立 lane，`build` 在启动期返回 [`ActantError::Config`]。
    pub fn with_scheduler(
        mut self,
        scheduler: Arc<dyn crate::runtime::workflow::Scheduler>,
    ) -> Self {
        self.scheduler = Some(scheduler);
        self
    }

    /// 注入自定义远端路由策略。替换内置 [`DefaultRoutePolicy`](crate::runtime::workflow::DefaultRoutePolicy)。
    pub fn with_route_policy(
        mut self,
        policy: Arc<dyn crate::runtime::workflow::RoutePolicy>,
    ) -> Self {
        self.route_policy = Some(policy);
        self
    }

    /// 注入自定义任务分发器。
    ///
    /// 替换内置的池路由——Rust 引擎实现 [`TaskDispatcher`]（进程内/shell/
    /// 任意语言 worker）即在此接入。与显式 `config.worker.worker_pools`
    /// 互斥：同时给出时 `build` 报配置错误。
    pub fn with_task_dispatcher(mut self, dispatcher: Arc<dyn TaskDispatcher>) -> Self {
        self.task_dispatcher = Some(dispatcher);
        self
    }

    /// 注入自定义传输层。替换内置 `NetworkManager` 构造。
    pub fn with_transport(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }

    /// 注入自定义事件日志。替换按 store 有无选择的 LMDB/Memory 实现。
    pub fn with_event_log(
        mut self,
        event_log: Arc<dyn crate::runtime::state::log::EventLog>,
    ) -> Self {
        self.event_log = Some(event_log);
        self
    }

    pub fn with_data_dir(mut self, data_dir: String) -> Self {
        self.data_dir = Some(data_dir);
        self
    }

    pub async fn build(mut self) -> Result<Arc<crate::runtime::Runtime>, ActantError> {
        use crate::runtime::capability::CapabilityRuntime;
        use crate::runtime::context::Runtime as ActantRuntime;
        use crate::runtime::network::NetworkManager;
        use crate::runtime::workflow::DagGossip;
        use crate::runtime::workflow::DagGossipActor;
        use crate::runtime::workflow::FailoverManager;

        let _build_span = tracing::info_span!("runtime.build", node = %self.node_id).entered();

        // 启动前校验所有配置约束：未知 discovery/scheduler、Failover 时序、
        // payload 签名硬失败（require_payload_signing=true 且 key 为空时直接报错）。
        self.config.validate()?;
        // 是否由配置显式声明了执行池：注入自定义分发器与显式池互斥，必须在
        // 归一化（非 submit-only 的空池集合会合成 default 池）之前判定。
        let explicit_pools = !self.config.worker.worker_pools.is_empty();
        // 归一化池布局：按需合成 default 池 / 校验池名与容量 / 回写并发与配额。
        normalize_worker_pools(&mut self.config.worker)?;
        // 白名单元素必须是 endpoint id；写成完整地址会让成员校验永远失败，
        // 表现为"启动正常但 peers 恒空"，在启动期直接拒绝。
        self.config.network.allowed_peer_ids =
            normalize_allowed_peer_ids(&self.config.network.allowed_peer_ids)?;

        // 空 payload_signing_key 会禁用 payload 完整性验证，仅适用于开发/测试。
        // 生产环境必须配置非空密钥，否则恶意节点可投递伪造 cloudpickle payload。
        // require_payload_signing=true 时已由 validate 拒绝；此处仅对未强制签名的
        // 开发场景输出 warn，提醒用户此为不安全配置。
        if self.config.payload_signing_key.is_empty() {
            tracing::warn!(
                "payload_signing_key is empty — payload integrity protection DISABLED. \
                 This is unsafe for production: configure a non-empty shared secret \
                 or set require_payload_signing=true to enforce."
            );
        }

        let data_dir = resolve_data_dir(self.data_dir.clone(), &self.config)?;
        // 拒绝指向系统目录等危险路径，尽早失败（blob 存储也落在此目录下）。
        validate_data_dir(&data_dir)?;
        // blob 原语：FsStore 落盘 data_dir/blobs，随节点持久化。
        let blob_dir = Path::new(&data_dir).join("blobs");
        let blob_store = Arc::new(crate::runtime::blobs::BlobStore::open(&blob_dir).await?);

        // 节点身份：endpoint keypair 随 data_dir 持久化，endpoint id 跨重启稳定。
        // 身份密钥的创建/读取是同步 fs IO，挪到阻塞线程池（build 运行在
        // async 上下文内，直接阻塞会占住 tokio worker）。
        let identity_path = Path::new(&data_dir).to_path_buf();
        let identity = tokio::task::spawn_blocking(move || load_or_create_identity(&identity_path))
            .await
            .map_err(|e| ActantError::Internal(format!("identity task panicked: {e}")))??;

        // 将 payload 签名密钥同时作为 wire message 签名密钥。
        // 设计：单一密钥承担双重职责（payload + wire），简化运维配置。
        // 空密钥 = 禁用 wire 签名验证（未配置集群共享密钥的开发/单机模式）。
        // 非空密钥 = 集群内所有节点必须共享同一密钥；任一节点密钥不匹配
        // 将导致其跨节点消息被对端丢弃，提供端到端集群身份认证。
        // 按 node 注册——同进程多 Runtime 各自密钥互不覆盖，
        // 出站签名按消息来源节点选择（wire 模块的调用点在冻结的
        // workflow/ 子树中，密钥无法参数穿透，故保留进程级注册表）。
        //
        // 注册放在配置与路径校验之后；此后仍有可失败步骤，故用租约保证
        // 构建失败时撤销注册，避免污染同进程后续 Runtime（消息被误拒）。
        crate::common::register_wire_signing_key(
            &self.node_id,
            self.config.payload_signing_key.clone(),
        );
        let mut wire_key_lease = WireKeyLease::new(&self.node_id);

        let network: Arc<dyn Transport> = match self.transport.clone() {
            // 使用方自带传输层（不经 discovery preset 构造）。
            Some(t) => {
                tracing::debug!("build: using injected transport");
                t
            }
            None => {
                tracing::debug!("build: NetworkManager::new enter");
                // 节点发现策略由 `config.network.discovery_mode` 在 NetworkManager
                // 内部选择内置实现；自定义 Discovery 注入缝（with_discovery）因
                // 零生产调用方删除，出现真实嵌入需求时再以「缝 + 接线测试」重新引入。
                let net: Arc<dyn Transport> = Arc::new(
                    NetworkManager::connect(
                        self.node_id.clone(),
                        self.config.network.clone(),
                        Some(blob_store.clone()),
                        Some(identity.clone()),
                    )
                    .await
                    .map_err(|e| ActantError::Network(format!("network init failed: {}", e)))?,
                );
                tracing::info!("build: network ready");
                net
            }
        };

        let tap = EventTap::new();
        // correctness 通道：发布端注入 failover / Worker / Runtime，唯一接收端
        // 存入 Runtime，由绑定层结果泵经 `take_result_receiver` 取走。
        let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();

        tracing::debug!("build: init_actor_system enter");
        let actor_system = init_actor_system(&self.node_id, &self.config.actor)?;
        tracing::debug!("build: init_actor_system done");

        let store_path = Path::new(&data_dir).join(STORE_DIR);
        // 主存储使用配置中的 StoreConfig（map_size / max_dbs / sync_mode），
        // 不退回默认配置。open_with_config 内部创建目录并可能 fsync，是阻塞 IO：
        // 与 init_orchestrator 同口径丢到阻塞线程池，避免占用 tokio worker。
        let store_config = self.config.store.clone();
        let lmdb_store = tokio::task::spawn_blocking(move || {
            LmdbStore::open_with_config(&store_path, &store_config)
        })
        .await
        .map_err(|e| ActantError::Storage(format!("store open task panicked: {e}")))?
        .map_err(|e| ActantError::Storage(format!("failed to open store: {}", e)))?;
        let store = Store::new(lmdb_store.clone());
        match store.storage_stats().await {
            Ok(stats) => tracing::debug!(
                entries = stats.entries,
                util = stats.utilization(),
                readers = stats.readers,
                "store capacity snapshot"
            ),
            Err(e) => tracing::warn!(error = %e, "failed to read store capacity snapshot"),
        }

        // 使用方自带分发器（进程内/shell/任意语言 worker）优先；显式声明
        // 执行池时不能再注入单一分发器——那会绕过池路由，二者互斥。
        // 缺省为每个池构造进程池，由池路由按任务 claim 分发。任务日志边带出口
        // 须在构造时提供——进程池在此刻拉起，后置注入会错过首批 worker 的
        // stderr 事件流；所有池共享同一个 tap。
        let mut pool_layout: Option<Arc<PoolLayout>> = None;
        let task_dispatcher: Arc<dyn TaskDispatcher> = match self.task_dispatcher.clone() {
            Some(d) => {
                if explicit_pools {
                    return Err(ActantError::Config(
                        "with_task_dispatcher cannot be combined with worker_pools: the \
                         injected dispatcher replaces the entire pool routing"
                            .into(),
                    ));
                }
                d
            }
            None => {
                if self.config.worker.max_concurrent_tasks == 0 {
                    // submit-only：不拉起任何 worker。Worker 的并发闸在
                    // `max_concurrent_tasks == 0` 时拒绝本地派发；这里只为满足
                    // Runtime 对 dispatcher 的持有要求。
                    Arc::new(DisabledTaskDispatcher)
                } else {
                    let layout =
                        Arc::new(PoolLayout::from_specs(&self.config.worker.worker_pools)?);
                    let mut pools: BTreeMap<String, Arc<dyn TaskDispatcher>> = BTreeMap::new();
                    for spec in &self.config.worker.worker_pools {
                        let dispatcher = ProcessTaskDispatcher::new(
                            spec.workers,
                            WorkerLaunchSpec::new(
                                spec.worker_program.clone(),
                                spec.worker_args.clone(),
                                spec.worker_env.clone(),
                            ),
                            self.config.worker.worker_cancel_grace_ms,
                            self.config.payload_signing_key.clone(),
                            Some(tap.clone()),
                        )
                        .map_err(|e| {
                            ActantError::Config(format!(
                                "failed to create worker pool '{}': {}",
                                spec.name, e
                            ))
                        })?;
                        pools.insert(spec.name.clone(), Arc::new(dispatcher));
                    }
                    let dispatcher = Arc::new(PooledTaskDispatcher::new(layout.clone(), pools)?);
                    pool_layout = Some(layout);
                    dispatcher
                }
            }
        };

        // ── Capability 注册 ────────────────────────────────────────────
        // Rust 数据面只承载 `Store`：安装本节点 LMDB 句柄，运行期不再变化。
        tracing::debug!("build: capability register enter");
        let capability = Arc::new(CapabilityRuntime::new());
        capability.install_store(lmdb_store.clone());
        tracing::debug!("build: capability register done");

        // ── WorkflowActor ──────────────────────────────────────────────
        // Orchestrator 状态由 WorkflowActor 独占；on_start 启动 timeout/persist 循环。
        tracing::debug!("build: workflow actor spawn enter");
        let workflow_actor_id = crate::common::ActorId::workflow(&self.node_id);
        let mut orchestrator = init_orchestrator(
            Some(data_dir.as_str()),
            &self.node_id,
            &self.config,
            self.event_log.clone(),
        )
        .await?;
        // 注册宿主语义并重挂已恢复的工作流：必须早于下面按 pending 计数
        // 重建可执行任务——配额换了而计数没换，合流节点会永远等不齐。
        for (name, semantics) in &self.graph_semantics {
            orchestrator = orchestrator.with_graph_semantics(name.clone(), semantics.clone())?;
        }
        // recover 完成后立即重建"Pending 且依赖已满足"的任务。
        // 此处 WorkflowActor 尚未 spawn，Orchestrator 状态仍为独占引用，读取安全；
        // 返回的任务在 init_worker 产出调度器后重新入队（见下方 enqueue_batch）。
        // 若不接线，重启前处于可执行状态的任务会永久滞留。
        let recovered_ready_tasks = orchestrator.recover_ready_tasks();
        // 注入网络传输层，使工作流级硬超时监控可主动广播 CancelBroadcast。
        let orchestrator = orchestrator.with_network(network.clone());
        // 句柄克隆留给 Runtime（供绑定层在 actor 之外做阻塞式等待点 park）。
        // `Orchestrator: Clone` 只复制共享句柄（state 为 Arc），语义上是同一个
        // 编排器，不产生第二份状态。
        let orchestrator_handle = orchestrator.clone();
        actor_system
            .spawn(
                workflow_actor_id.clone(),
                crate::runtime::workflow::WorkflowActor::new(orchestrator),
            )
            .await?;
        tracing::debug!("build: workflow actor spawned");

        // ── FailoverManager ────────────────────────────────────────────
        // 心跳、故障检测、租约维护由 start_background_loops 启动的后台循环驱动。
        tracing::debug!("build: failover manager assemble enter");
        // 节点元数据：核心自动填充平台三要素，host_runtime 由绑定层经
        // config 提供，labels 为用户自定义。
        let mut platform = crate::common::PlatformInfo::detect();
        platform.host_runtime = self.config.node_host_runtime.clone();
        // 副本来源表：gossip 写入（每次全量状态落地的提供方），failover 读取
        // （对端失联时据此识别孤儿）。两者共享同一份，故在此创建。
        let replica_origins: crate::runtime::workflow::gossip::ReplicaOrigins =
            std::sync::Arc::new(dashmap::DashMap::new());
        let failover = Arc::new(
            FailoverManager::with_config(
                self.node_id.clone(),
                network.clone(),
                actor_system.clone(),
                workflow_actor_id.clone(),
                self.config.failover.clone(),
                // 租约的写盘 / 重启恢复 / 过期清理都以 store 为前提；缺省走
                // `FailoverManager::new()` 会让这三条路径全部静默失效。
                Some(lmdb_store.clone()),
            )
            // 心跳增量同步：共享 orchestrator 的代际缓存，避免每秒经 actor
            // 拉全量活跃清单。
            .with_orchestrator(orchestrator_handle.clone())
            .with_active_inventory(orchestrator_handle.active_inventory_handle())
            .with_replica_origins(replica_origins.clone())
            .with_role(self.effective_role())
            .with_node_metadata(Some(platform), self.config.node_labels.clone())
            // 身份与信任：心跳与 claim 以集群共享密钥计算 MAC（与数据面同一
            // 信任边界）；require_signed_records 开启时拒绝缺 MAC/坏 MAC 记录，
            // allowlist 非空时同时按节点 id 校验成员资格。
            .with_trust(
                (!self.config.payload_signing_key.is_empty())
                    .then(|| self.config.payload_signing_key.clone()),
                self.config.network.require_signed_records,
                self.config.network.allowed_peer_ids.clone(),
            )
            // 失联时终结在途任务的发布出口（与远端结果回灌同一 feed）。
            .with_result_feed(result_feed.clone()),
        );
        tracing::debug!("build: failover manager assembled");

        // ── DagGossipActor ─────────────────────────────────────────────
        // 跨节点 DAG 状态反熵同步。
        tracing::debug!("build: dag gossip actor spawn enter");
        let gossip = DagGossip::new(
            network.clone(),
            actor_system.clone(),
            workflow_actor_id.clone(),
            self.config.gossip.clone(),
        )
        .with_replica_origins(replica_origins);
        let dag_gossip_actor_id = ActorId::dag_gossip(&self.node_id);
        actor_system
            .spawn(dag_gossip_actor_id.clone(), DagGossipActor::new(gossip))
            .await?;
        tracing::info!("build: actors spawned");

        // ── 构造 Runtime 主体 ──────────────────────────────────────────
        let mut runtime = Arc::new(ActantRuntime::new(
            self.node_id.clone(),
            self.config.clone(),
            network.clone(),
            store.clone(),
            actor_system.clone(),
            workflow_actor_id.clone(),
            None, // worker 稍后注入
            capability.clone(),
            tap.clone(),
            result_feed.clone(),
            result_rx,
            task_dispatcher.clone(),
        ));
        runtime.subscribe_cancel().await?;
        failover.subscribe_topics().await?;

        // ── Worker（任务队列 + 消费循环）─────────────────────────────
        // 需要 failover 引用以便 capacity callback。tokio handle 取当前运行时。
        tracing::debug!("build: init_worker enter");
        let tokio_handle = tokio::runtime::Handle::current();
        let worker = init_worker(WorkerInitParams {
            node_id: &self.node_id,
            signing_key: &self.config.payload_signing_key,
            network: &network,
            tap: tap.clone(),
            result_feed: result_feed.clone(),
            scheduler: self.scheduler.clone(),
            pool_layout: pool_layout
                .as_ref()
                .filter(|layout| layout.len() > 1)
                .cloned(),
            node_labels: &self.config.node_labels,
            route_policy: self.route_policy.clone(),
            orchestrator_ingest: self.orchestrator_ingest,
            scheduler_kind: self.config.worker.scheduler_kind.as_str(),
            worker_config: &self.config.worker,
            actor_system: actor_system.clone(),
            task_dispatcher: task_dispatcher.clone(),
            failover: &failover,
            tokio_handle,
            workflow_actor_id: Some(workflow_actor_id.clone()),
            dag_gossip_actor_id: Some(dag_gossip_actor_id.clone()),
        })
        .await?;
        tracing::debug!("build: init_worker done");
        // with_role 覆盖需同时作用于 Worker（Worker::new 只读配置默认值）。
        let worker = worker.with_role(self.effective_role());
        // Worker 持有 Arc<dyn Scheduler>，让 failover 也能拿到 scheduler 引用。
        let worker = Arc::new(worker.with_failover_manager(failover.clone()));
        // 订阅本节点全部 topic 并 fail-fast（与 failover.subscribe_topics 同一
        // 模式）：订阅失败意味着节点失能，构建必须失败而不是静默降级。
        worker.subscribe_topics().await?;
        // 心跳广播配额剩余容量：FailoverManager 与 Worker 共享同一 QuotaTracker。
        failover.set_quota_tracker(worker.quota_tracker().clone());
        // 注入 worker 到 runtime。此处 runtime 仍是唯一 Arc 引用
        //（register_background_loop_cancel 只借用 &self，未 clone Arc），
        // 故 Arc::get_mut 可直接获取可变引用，无需克隆（克隆会
        // 引用计数变为 2，get_mut 永远返回 None → worker 从未注入。
        // 若出现额外引用，构建必须失败：返回未注入 worker 的 Runtime 会让
        // 调用方拿到一个“构建成功但永不执行任务”的半初始化对象。
        let Some(rt) = Arc::get_mut(&mut runtime) else {
            return Err(ActantError::Internal(
                "runtime Arc has multiple owners during build; worker and orchestrator cannot be injected"
                    .into(),
            ));
        };
        rt.set_worker(worker.clone());
        rt.set_orchestrator(orchestrator_handle);
        // failover 拿到 scheduler（worker 的 actor_scheduler 句柄）。
        failover.set_scheduler(worker.scheduler_clone());
        // 把恢复出的 ready 任务重新入队。经队列的 enqueue 进入调度器，
        // Worker 主循环随后按正常流程执行；
        // 终态任务不在此列（recover_ready_tasks 仅返回 Pending 且依赖已满足者）。
        if !recovered_ready_tasks.is_empty() {
            let count = recovered_ready_tasks.len();
            let scheduler = worker.scheduler_clone();
            match scheduler.enqueue_batch(recovered_ready_tasks).await {
                Ok(()) => {
                    tracing::info!(count, "re-enqueued recovered ready tasks after restart");
                }
                Err(failure) => {
                    // 恢复发生在 Worker 消费循环启动之前，队列软上限
                    // （`DEFAULT_MAX_QUEUED_TASKS`）可能小于恢复出的 ready 任务
                    // 数，`enqueue_batch` 会整批拒绝。这些任务既不在队列、也不
                    // 在结果流中，没有其它推进路径——只记日志会让工作流永久
                    // 停在 Pending。转交后台重试：Worker 在 build 返回后立即开始
                    // 消费，通常一两轮即可全部入队。
                    tracing::warn!(
                        count,
                        unconsumed = failure.unconsumed.len(),
                        error = %failure.error,
                        "recovered ready tasks rejected by scheduler; retrying in background"
                    );
                    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
                    rt.register_background_loop_cancel(cancel_tx);
                    spawn_recovered_enqueue_retry(scheduler, failure.unconsumed, cancel_rx);
                }
            }
        }
        // 所有依赖就绪后再启动心跳/故障检测后台循环（消耗 failover Arc）。
        // cancel handle 注册到 Runtime，保证 shutdown 时停止。
        tracing::debug!("build: failover start_background_loops enter");
        runtime.register_background_loop_cancel(failover.start_background_loops());
        tracing::debug!("build: failover start_background_loops done");

        // 构建成功：注销职责移交 Runtime::shutdown，租约不再兜底。
        wire_key_lease.disarm();
        tracing::info!("build: runtime ready");
        Ok(runtime)
    }
}

/// 恢复期被调度器拒绝的 ready 任务的入队重试。
///
/// 恢复发生在 Worker 消费循环启动之前，`enqueue_batch` 的软上限检查会整批
/// 拒绝超量任务。任务既不在队列、也不在结果流中，没有其它推进路径：必须
/// 重试到全部入队，或 Runtime 关闭（关闭后由停机路径统一结算）。
fn spawn_recovered_enqueue_retry(
    scheduler: Arc<dyn Scheduler>,
    tasks: Vec<TaskDefinition>,
    mut cancel_rx: tokio::sync::watch::Receiver<bool>,
) {
    if tasks.is_empty() {
        return;
    }
    tokio::spawn(async move {
        let mut pending = tasks;
        let mut delay = std::time::Duration::from_millis(20);
        let mut logged = false;
        loop {
            if *cancel_rx.borrow() {
                tracing::warn!(
                    remaining = pending.len(),
                    "runtime shut down before recovered tasks could be re-enqueued"
                );
                return;
            }
            match scheduler.enqueue_batch(pending).await {
                Ok(()) => {
                    tracing::info!("recovered ready tasks re-enqueued after retry");
                    return;
                }
                Err(failure) => {
                    if !logged {
                        tracing::warn!(
                            unconsumed = failure.unconsumed.len(),
                            error = %failure.error,
                            "recovered ready tasks still rejected; retrying with backoff"
                        );
                        logged = true;
                    }
                    pending = failure.unconsumed;
                    if pending.is_empty() {
                        return;
                    }
                    tokio::select! {
                        _ = cancel_rx.changed() => {
                            tracing::warn!(
                                remaining = pending.len(),
                                "runtime shut down before recovered tasks could be re-enqueued"
                            );
                            return;
                        }
                        _ = tokio::time::sleep(delay) => {}
                    }
                    delay = (delay * 2).min(std::time::Duration::from_secs(2));
                }
            }
        }
    });
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/builder.rs"]
mod tests;

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/workflow/wiring.rs"]
mod wiring_tests;
