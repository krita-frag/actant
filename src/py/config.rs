use std::collections::BTreeMap;

use super::error::actant_error_to_pyerr;
use pyo3::prelude::*;

use actant_core::common::{
    ActantConfig, ActantError, DiscoveryMode, FailoverConfig, GossipConfig, NetworkConfig,
    NodeRole, RetryPolicy, StoreConfig,
};
/// 将用户提供的网络 preset 字符串解析为内部 `DiscoveryMode`：此处接受任何非空
/// 字符串，启动时由 `DiscoveryMode::validate` 以 `Config` 错误拒绝未知名称。
///
/// preset 白名单、`ACTANT_DISCOVERY` 覆盖规则与「发现策略没有注入缝」见
/// `docs/guide/deployment.md`「发现 preset」。
fn discovery_mode_from_preset(preset: &str) -> PyResult<DiscoveryMode> {
    if let Ok(env_override) = std::env::var("ACTANT_DISCOVERY") {
        if !env_override.is_empty() {
            return Ok(DiscoveryMode::new_unchecked(env_override));
        }
    }
    if preset.is_empty() {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "network preset must not be empty",
        ));
    }
    Ok(DiscoveryMode::new_unchecked(preset))
}

#[pyclass(name = "_RetryPolicy", from_py_object)]
#[derive(Clone)]
pub struct PyRetryPolicy {
    #[pyo3(get)]
    pub max_retries: u32,
    #[pyo3(get)]
    pub delay_ms: u64,
    #[pyo3(get)]
    pub backoff_multiplier: f64,
    #[pyo3(get)]
    pub max_delay_ms: u64,
}

#[pymethods]
impl PyRetryPolicy {
    #[new]
    #[pyo3(signature = (max_retries=RetryPolicy::DEFAULT_MAX_RETRIES, delay_ms=RetryPolicy::DEFAULT_DELAY_MS, backoff_multiplier=RetryPolicy::DEFAULT_BACKOFF_MULTIPLIER, max_delay_ms=RetryPolicy::DEFAULT_MAX_DELAY_MS))]
    fn new(max_retries: u32, delay_ms: u64, backoff_multiplier: f64, max_delay_ms: u64) -> Self {
        Self {
            max_retries,
            delay_ms,
            backoff_multiplier,
            max_delay_ms,
        }
    }
}

impl From<PyRetryPolicy> for RetryPolicy {
    fn from(p: PyRetryPolicy) -> Self {
        Self {
            max_retries: p.max_retries,
            delay_ms: p.delay_ms,
            backoff_multiplier: p.backoff_multiplier,
            max_delay_ms: p.max_delay_ms,
        }
    }
}

impl From<RetryPolicy> for PyRetryPolicy {
    fn from(p: RetryPolicy) -> Self {
        Self {
            max_retries: p.max_retries,
            delay_ms: p.delay_ms,
            backoff_multiplier: p.backoff_multiplier,
            max_delay_ms: p.max_delay_ms,
        }
    }
}

// Compile-time assertion: PyRetryPolicy defaults must match RetryPolicy::default()
const _: () = {
    assert!(RetryPolicy::DEFAULT_MAX_RETRIES == 3);
    assert!(RetryPolicy::DEFAULT_DELAY_MS == 1000);
    assert!(RetryPolicy::DEFAULT_BACKOFF_MULTIPLIER == 2.0);
    assert!(RetryPolicy::DEFAULT_MAX_DELAY_MS == 60000);
};

#[pyclass(name = "_NetworkConfig", from_py_object)]
#[derive(Clone)]
pub struct PyNetworkConfig {
    #[pyo3(get)]
    pub preset: String,
    #[pyo3(get)]
    pub bootstrap_nodes: Vec<String>,
    #[pyo3(get)]
    pub max_pending_direct_requests: usize,
    #[pyo3(get)]
    pub gossip_bootstrap_peers: Vec<String>,
    #[pyo3(get)]
    pub max_message_size: usize,
    #[pyo3(get)]
    pub allowed_peer_ids: Vec<String>,
    #[pyo3(get)]
    pub direct_request_timeout_ms: u64,
    #[pyo3(get)]
    pub listen_port: u16,
    #[pyo3(get)]
    pub listen_ip: String,
    #[pyo3(get)]
    pub event_channel_capacity: usize,
    /// 自定义 DNS 起源域，仅当 `preset = "dns"` 时生效。
    ///
    /// 空字符串表示使用 n0 默认 `iroh.link`。非空时发布端不再写 n0 Pkarr，
    /// 自建 DNS 的 TXT 记录须由运维侧维护。
    #[pyo3(get)]
    pub dns_origin_domain: String,
    /// 自定义 relay 集群 URL 列表。非空时覆盖 preset 自带的 relay 配置。
    #[pyo3(get)]
    pub relay_endpoints: Vec<String>,
    /// 强制校验心跳节点记录签名。`Runtime.production()` 默认开启。
    #[pyo3(get)]
    pub require_signed_records: bool,
}

#[pymethods]
impl PyNetworkConfig {
    #[new]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (preset=None, bootstrap_nodes=None, max_pending_direct_requests=actant_core::common::NetworkConfig::DEFAULT_MAX_PENDING_DIRECT_REQUESTS, gossip_bootstrap_peers=None, max_message_size=actant_core::common::NetworkConfig::DEFAULT_MAX_MESSAGE_SIZE, allowed_peer_ids=None, direct_request_timeout_ms=actant_core::common::NetworkConfig::DEFAULT_DIRECT_REQUEST_TIMEOUT_MS, listen_port=0, listen_ip="", event_channel_capacity=actant_core::common::NetworkConfig::DEFAULT_EVENT_CHANNEL_CAPACITY, dns_origin_domain="", relay_endpoints=None, require_signed_records=false))]
    fn new(
        preset: Option<String>,
        bootstrap_nodes: Option<Vec<String>>,
        max_pending_direct_requests: usize,
        gossip_bootstrap_peers: Option<Vec<String>>,
        max_message_size: usize,
        allowed_peer_ids: Option<Vec<String>>,
        direct_request_timeout_ms: u64,
        listen_port: u16,
        listen_ip: &str,
        event_channel_capacity: usize,
        dns_origin_domain: &str,
        relay_endpoints: Option<Vec<String>>,
        require_signed_records: bool,
    ) -> Self {
        Self {
            preset: preset
                .unwrap_or_else(|| actant_core::common::discovery_mode::LOCAL.to_string()),
            bootstrap_nodes: bootstrap_nodes.unwrap_or_default(),
            max_pending_direct_requests,
            gossip_bootstrap_peers: gossip_bootstrap_peers.unwrap_or_default(),
            max_message_size,
            allowed_peer_ids: allowed_peer_ids.unwrap_or_default(),
            direct_request_timeout_ms,
            listen_port,
            listen_ip: listen_ip.to_string(),
            event_channel_capacity,
            dns_origin_domain: dns_origin_domain.to_string(),
            relay_endpoints: relay_endpoints.unwrap_or_default(),
            require_signed_records,
        }
    }

    /// 返回一份把 `require_signed_records` 强制置为 `true` 的副本。
    ///
    /// 供 `Runtime.production()` 使用：生产语义要求强制心跳签名，但不能就地
    /// 改写调用方传入的配置对象——同一份 `_NetworkConfig` 可能被多个 Runtime
    /// 共用，就地置位会把它永久改掉。副本在 Rust 侧用结构体更新语法构造，
    /// 新增字段由编译器兜住，不会像 Python 侧逐字段重建那样漏掉。
    fn with_required_signatures(&self) -> Self {
        Self {
            require_signed_records: true,
            ..self.clone()
        }
    }
}

impl Default for PyNetworkConfig {
    // 委托 `new`：默认值只在 `#[new]` 签名一处维护，避免第二份默认表漂移
    // （同文件 `PyStoreConfig` 同一做法）。
    fn default() -> Self {
        Self::new(
            None,
            None,
            actant_core::common::NetworkConfig::DEFAULT_MAX_PENDING_DIRECT_REQUESTS,
            None,
            actant_core::common::NetworkConfig::DEFAULT_MAX_MESSAGE_SIZE,
            None,
            actant_core::common::NetworkConfig::DEFAULT_DIRECT_REQUEST_TIMEOUT_MS,
            0,
            "",
            actant_core::common::NetworkConfig::DEFAULT_EVENT_CHANNEL_CAPACITY,
            "",
            None,
            false,
        )
    }
}

impl TryFrom<&PyNetworkConfig> for NetworkConfig {
    type Error = PyErr;

    fn try_from(c: &PyNetworkConfig) -> PyResult<Self> {
        Ok(Self {
            discovery_mode: discovery_mode_from_preset(&c.preset)?,
            bootstrap_nodes: c.bootstrap_nodes.clone(),
            max_pending_direct_requests: c.max_pending_direct_requests,
            gossip_bootstrap_peers: c.gossip_bootstrap_peers.clone(),
            max_message_size: c.max_message_size,
            allowed_peer_ids: c.allowed_peer_ids.clone(),
            direct_request_timeout_ms: c.direct_request_timeout_ms,
            listen_port: c.listen_port,
            listen_ip: c.listen_ip.clone(),
            event_channel_capacity: c.event_channel_capacity,
            dns_origin_domain: c.dns_origin_domain.clone(),
            relay_endpoints: c.relay_endpoints.clone(),
            require_signed_records: c.require_signed_records,
        })
    }
}

#[pyclass(name = "_FailoverConfig", from_py_object)]
#[derive(Clone)]
pub struct PyFailoverConfig {
    #[pyo3(get)]
    pub heartbeat_interval_ms: u64,
    #[pyo3(get)]
    pub failure_timeout_ms: u64,
    #[pyo3(get)]
    pub lease_expiry_check_interval_secs: u64,
    #[pyo3(get)]
    pub lease_duration_ms: u64,
}

#[pymethods]
impl PyFailoverConfig {
    #[new]
    #[pyo3(signature = (heartbeat_interval_ms=None, failure_timeout_ms=None, lease_expiry_check_interval_secs=None, lease_duration_ms=None))]
    fn new(
        heartbeat_interval_ms: Option<u64>,
        failure_timeout_ms: Option<u64>,
        lease_expiry_check_interval_secs: Option<u64>,
        lease_duration_ms: Option<u64>,
    ) -> Self {
        let default = FailoverConfig::default();
        Self {
            heartbeat_interval_ms: heartbeat_interval_ms.unwrap_or(default.heartbeat_interval_ms),
            failure_timeout_ms: failure_timeout_ms.unwrap_or(default.failure_timeout_ms),
            lease_expiry_check_interval_secs: lease_expiry_check_interval_secs
                .unwrap_or(default.lease_expiry_check_interval_secs),
            lease_duration_ms: lease_duration_ms.unwrap_or(default.lease_duration_ms),
        }
    }
}

impl Default for PyFailoverConfig {
    fn default() -> Self {
        let default = FailoverConfig::default();
        Self {
            heartbeat_interval_ms: default.heartbeat_interval_ms,
            failure_timeout_ms: default.failure_timeout_ms,
            lease_expiry_check_interval_secs: default.lease_expiry_check_interval_secs,
            lease_duration_ms: default.lease_duration_ms,
        }
    }
}

impl From<PyFailoverConfig> for FailoverConfig {
    fn from(c: PyFailoverConfig) -> Self {
        Self {
            heartbeat_interval_ms: c.heartbeat_interval_ms,
            failure_timeout_ms: c.failure_timeout_ms,
            lease_expiry_check_interval_secs: c.lease_expiry_check_interval_secs,
            lease_duration_ms: c.lease_duration_ms,
        }
    }
}

#[pyclass(name = "_GossipConfig", from_py_object)]
#[derive(Clone)]
pub struct PyGossipConfig {
    #[pyo3(get)]
    pub heads_broadcast_interval_ms: u64,
}

#[pymethods]
impl PyGossipConfig {
    /// 所有字段的默认值取自 Rust [`GossipConfig::default()`]（单一来源），
    /// 此处不重复维护数值，避免 PyO3 与 Rust 侧默认值漂移。
    #[new]
    #[pyo3(signature = (heads_broadcast_interval_ms=None))]
    fn new(heads_broadcast_interval_ms: Option<u64>) -> Self {
        let default = GossipConfig::default();
        Self {
            heads_broadcast_interval_ms: heads_broadcast_interval_ms
                .unwrap_or(default.heads_broadcast_interval_ms),
        }
    }
}

impl Default for PyGossipConfig {
    fn default() -> Self {
        let default = GossipConfig::default();
        Self {
            heads_broadcast_interval_ms: default.heads_broadcast_interval_ms,
        }
    }
}

impl From<PyGossipConfig> for GossipConfig {
    fn from(c: PyGossipConfig) -> Self {
        Self {
            heads_broadcast_interval_ms: c.heads_broadcast_interval_ms,
        }
    }
}

/// 持久化存储配置（PyO3 视图，对应 Rust `StoreConfig`）。
///
/// 这些参数只影响本节点的 LMDB 环境，与网络、Worker、工作流配置无关，
/// 因此不再以 `store_*` 扁平字段散落在 `_ActantConfig` 上。
#[pyclass(name = "_StoreConfig", from_py_object)]
#[derive(Clone)]
pub struct PyStoreConfig {
    /// 持久化目录。`None` 表示由 `Runtime` 解析（显式 `data_dir` 参数优先）。
    #[pyo3(get)]
    pub data_dir: Option<String>,
    /// LMDB mmap 上限（字节），是虚拟地址预留而非磁盘预分配。
    #[pyo3(get)]
    pub map_size: usize,
    /// LMDB 最大子数据库数。
    #[pyo3(get)]
    pub max_dbs: u32,
    /// 落盘同步策略：``"sync"`` / ``"no_meta_sync"`` / ``"no_sync"``。
    #[pyo3(get)]
    pub sync_mode: String,
}

#[pymethods]
impl PyStoreConfig {
    #[new]
    #[pyo3(signature = (data_dir=None, map_size=None, max_dbs=None, sync_mode=None))]
    fn new(
        data_dir: Option<String>,
        map_size: Option<usize>,
        max_dbs: Option<u32>,
        sync_mode: Option<String>,
    ) -> Self {
        let default = StoreConfig::default();
        Self {
            data_dir,
            map_size: map_size.unwrap_or(default.map_size),
            max_dbs: max_dbs.unwrap_or(default.max_dbs),
            sync_mode: sync_mode.unwrap_or_else(|| default_sync_mode_name().to_string()),
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "_StoreConfig(data_dir={:?}, map_size={}, max_dbs={}, sync_mode={:?})",
            self.data_dir, self.map_size, self.max_dbs, self.sync_mode
        )
    }
}

impl Default for PyStoreConfig {
    fn default() -> Self {
        Self::new(None, None, None, None)
    }
}

impl PyStoreConfig {
    /// 转换为 Rust `StoreConfig`；`sync_mode` 非法时返回 `ValueError`。
    fn to_rust(&self) -> PyResult<StoreConfig> {
        Ok(StoreConfig {
            data_dir: self.data_dir.clone(),
            map_size: self.map_size,
            max_dbs: self.max_dbs,
            sync_mode: sync_mode_from_str(&self.sync_mode)?,
        })
    }
}

/// 将用户提供的 scheduler kind 字符串解析为内部 `SchedulerKind`。
///
/// 此处接受任何非空字符串；启动时经
/// [`actant_core::common::SchedulerKind::validate`] 验证名称（`priority` /
/// `fifo` 封闭白名单），未知名称以 `Config` 错误拒绝（无静默回退）。
/// 自定义调度策略只能经 Rust `Scheduler` trait 注入
///（`RuntimeBuilder::with_scheduler`），Python 侧没有注册入口。
fn scheduler_kind_from_str(kind: &str) -> PyResult<actant_core::common::SchedulerKind> {
    if kind.is_empty() {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "scheduler kind must not be empty",
        ));
    }
    Ok(actant_core::common::SchedulerKind::new_unchecked(kind))
}

/// Python 侧池声明：``(池名, worker 数, 启动前缀, 额外环境变量)``。
type PyWorkerPool = (String, usize, Vec<String>, BTreeMap<String, String>);

#[pyclass(name = "_ActantConfig", from_py_object)]
#[derive(Clone)]
pub struct PyActantConfig {
    // --- 用户可配置参数 ---
    #[pyo3(get)]
    pub network: PyNetworkConfig,
    #[pyo3(get)]
    pub failover: PyFailoverConfig,
    #[pyo3(get)]
    pub gossip: PyGossipConfig,
    /// 本地并发上限（信号量背压与远端转发判断）。
    ///
    /// 显式声明 `worker_pools` 时由核心归一化为各池 worker 数之和；`0` 表示
    /// submit-only 节点（不执行本地任务）。
    #[pyo3(get)]
    pub max_concurrent_tasks: usize,
    #[pyo3(get)]
    pub default_task_timeout_ms: u64,
    #[pyo3(get)]
    pub drain_timeout_secs: u64,
    #[pyo3(get)]
    pub remote_fallback_delay_ms: u64,
    /// 任务无匹配节点（`Defer`）时的最长等待毫秒数，超时转 Failed；
    /// `0` 表示不设上限（任务持续等待配额归还或匹配节点出现）。
    #[pyo3(get)]
    pub starvation_timeout_ms: u64,
    /// 本节点声明的命名配额容量（如 `{"gpu": 2}`）。任务 `needs` 在本地扣减。
    #[pyo3(get)]
    pub node_quotas: BTreeMap<String, u32>,
    #[pyo3(get)]
    pub scheduler: String,
    /// Payload 签名密钥（必填）。所有任务 payload 使用 BLAKE3 keyed hash 签名。
    #[pyo3(get)]
    pub payload_signing_key: String,
    /// 强制要求 payload 签名。`true` 时 `payload_signing_key` 为空启动直接报错。
    /// 默认 `false`（开发/测试的宽容语义，仅 warn 日志；生产环境应显式置 `true`）。
    #[pyo3(get)]
    pub require_payload_signing: bool,
    /// 本地执行池声明：``(池名, worker 数, 启动前缀, 额外环境变量)``。
    ///
    /// 空列表：``max_concurrent_tasks > 0`` 时核心合成单个 ``default`` 池；
    /// ``0`` 表示 submit-only（不合成池、不拉起 worker）。每个池的启动命令由绑定层
    /// 拼装为 ``<前缀...> <解释器> -m actant._internal.tasks.worker`` 并注入
    /// 模块搜索路径；池名同时是节点配额键。
    #[pyo3(get)]
    pub worker_pools: Vec<PyWorkerPool>,
    /// worker 进程崩溃后任务重路由的最大执行次数（含首次）。默认取 Rust
    /// `WorkerConfig::default`（3）。
    #[pyo3(get)]
    pub crash_failover_max_attempts: u32,
    /// 用户自定义节点标签，随心跳广播给集群。超 4KB 整体丢弃。
    #[pyo3(get)]
    pub node_labels: BTreeMap<String, String>,
    /// 节点拓扑角色：`"both"`（默认）/ `"orchestrator"` / `"worker"`。
    ///
    /// orchestrator 不执行本地任务；worker 不 claim workflow、不驱动 flow host。
    #[pyo3(get)]
    pub role: String,
    // ---- 高级调优字段（默认值全部取自 Rust 侧默认值）----
    /// 本地持久化配置（目录、mmap 上限、同步策略）。
    #[pyo3(get)]
    pub store: PyStoreConfig,
    /// Worker 主循环批量 prefetch 的最小/最大批量。默认 16/64。
    #[pyo3(get)]
    pub prefetch_min: usize,
    #[pyo3(get)]
    pub prefetch_max: usize,
    /// 取消/硬超时后等待 worker 协作退出的宽限期（毫秒）。默认 2000。
    #[pyo3(get)]
    pub worker_cancel_grace_ms: u64,
    /// 远端结果投递重试队列容量。默认 256。
    #[pyo3(get)]
    pub pending_result_channel_capacity: usize,
    /// 已完成工作流的保留数。`0` = 终态后立即淘汰；`N > 0` = 最多保留
    /// N 个终态工作流，超出时淘汰最旧的。默认 1000。
    #[pyo3(get)]
    pub completed_retention_count: usize,
    /// 每个工作流保留的事件历史上限（0 = 不裁剪）。默认 0。
    ///
    /// 对应 Rust `WorkflowConfig::event_log_max_events_per_workflow`：只裁剪
    /// 已被快照吸收（水位之前）的事件，水位之后的增量永不裁剪。
    #[pyo3(get)]
    pub max_history_events: usize,
    /// 工作流状态后台落盘刷新间隔（毫秒）。默认 200。
    #[pyo3(get)]
    pub persist_flush_interval_ms: u64,
    /// 工作流状态轮询周期（毫秒），同时是等待点唤醒延迟上界。默认 500。
    #[pyo3(get)]
    pub state_poll_interval_ms: u64,
}

#[pymethods]
impl PyActantConfig {
    /// 构造 `_ActantConfig`；字段默认值与类型见 `actant/actant.pyi`，字段含义与
    /// 运行时行为见 `docs/reference/configuration.md`。
    #[new]
    #[pyo3(signature = (payload_signing_key, network=None, failover=None, gossip=None, max_concurrent_tasks=None, default_task_timeout_ms=None, drain_timeout_secs=None, remote_fallback_delay_ms=None, scheduler=None, require_payload_signing=false, crash_failover_max_attempts=None, node_labels=None, *, store=None, prefetch_min=None, prefetch_max=None, worker_cancel_grace_ms=None, pending_result_channel_capacity=None, completed_retention_count=None, max_history_events=None, persist_flush_interval_ms=None, state_poll_interval_ms=None, starvation_timeout_ms=None, node_quotas=None, role=None, worker_pools=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        payload_signing_key: String,
        network: Option<PyNetworkConfig>,
        failover: Option<PyFailoverConfig>,
        gossip: Option<PyGossipConfig>,
        max_concurrent_tasks: Option<usize>,
        default_task_timeout_ms: Option<u64>,
        drain_timeout_secs: Option<u64>,
        remote_fallback_delay_ms: Option<u64>,
        scheduler: Option<String>,
        require_payload_signing: bool,
        crash_failover_max_attempts: Option<u32>,
        node_labels: Option<BTreeMap<String, String>>,
        store: Option<PyStoreConfig>,
        prefetch_min: Option<usize>,
        prefetch_max: Option<usize>,
        worker_cancel_grace_ms: Option<u64>,
        pending_result_channel_capacity: Option<usize>,
        completed_retention_count: Option<usize>,
        max_history_events: Option<usize>,
        persist_flush_interval_ms: Option<u64>,
        state_poll_interval_ms: Option<u64>,
        starvation_timeout_ms: Option<u64>,
        node_quotas: Option<BTreeMap<String, u32>>,
        role: Option<String>,
        worker_pools: Option<Vec<PyWorkerPool>>,
    ) -> Self {
        Self::from_args(
            payload_signing_key,
            network,
            failover,
            gossip,
            max_concurrent_tasks,
            default_task_timeout_ms,
            drain_timeout_secs,
            remote_fallback_delay_ms,
            scheduler,
            require_payload_signing,
            crash_failover_max_attempts,
            node_labels,
            store,
            prefetch_min,
            prefetch_max,
            worker_cancel_grace_ms,
            pending_result_channel_capacity,
            completed_retention_count,
            max_history_events,
            persist_flush_interval_ms,
            state_poll_interval_ms,
            starvation_timeout_ms,
            node_quotas,
            role,
            worker_pools,
        )
    }
}

impl PyActantConfig {
    /// `#[new]` 与 `Default` 共用的构造逻辑：`None` 参数回退到 Rust 侧默认值，
    /// 两处不再各自复写一份默认值表。
    #[allow(clippy::too_many_arguments)]
    fn from_args(
        payload_signing_key: String,
        network: Option<PyNetworkConfig>,
        failover: Option<PyFailoverConfig>,
        gossip: Option<PyGossipConfig>,
        max_concurrent_tasks: Option<usize>,
        default_task_timeout_ms: Option<u64>,
        drain_timeout_secs: Option<u64>,
        remote_fallback_delay_ms: Option<u64>,
        scheduler: Option<String>,
        require_payload_signing: bool,
        crash_failover_max_attempts: Option<u32>,
        node_labels: Option<BTreeMap<String, String>>,
        store: Option<PyStoreConfig>,
        prefetch_min: Option<usize>,
        prefetch_max: Option<usize>,
        worker_cancel_grace_ms: Option<u64>,
        pending_result_channel_capacity: Option<usize>,
        completed_retention_count: Option<usize>,
        max_history_events: Option<usize>,
        persist_flush_interval_ms: Option<u64>,
        state_poll_interval_ms: Option<u64>,
        starvation_timeout_ms: Option<u64>,
        node_quotas: Option<BTreeMap<String, u32>>,
        role: Option<String>,
        worker_pools: Option<Vec<PyWorkerPool>>,
    ) -> Self {
        let default_worker = actant_core::common::WorkerConfig::default();
        let default_workflow = actant_core::common::WorkflowConfig::default();
        // 默认并发度 = num_cpus：多数 Python 任务为 IO-bound，
        // 用户可显式传 max_concurrent_tasks 覆盖。
        let max_concurrent = max_concurrent_tasks.unwrap_or_else(default_max_concurrent_tasks);
        Self {
            payload_signing_key,
            network: network.unwrap_or_default(),
            failover: failover.unwrap_or_default(),
            gossip: gossip.unwrap_or_default(),
            max_concurrent_tasks: max_concurrent,
            default_task_timeout_ms: default_task_timeout_ms
                .unwrap_or(default_worker.default_task_timeout_ms),
            drain_timeout_secs: drain_timeout_secs.unwrap_or(default_worker.drain_timeout_secs),
            remote_fallback_delay_ms: remote_fallback_delay_ms
                .unwrap_or(default_worker.remote_fallback_delay_ms),
            starvation_timeout_ms: starvation_timeout_ms
                .unwrap_or(default_worker.starvation_timeout_ms),
            scheduler: scheduler
                .unwrap_or_else(|| default_worker.scheduler_kind.as_str().to_string()),
            require_payload_signing,
            // 空列表：max_concurrent_tasks > 0 时由核心合成 default 池；0 为
            // submit-only（不合成池、不拉起 worker）。
            worker_pools: worker_pools.unwrap_or_default(),
            crash_failover_max_attempts: crash_failover_max_attempts
                .unwrap_or(default_worker.crash_failover_max_attempts),
            node_labels: node_labels.unwrap_or_default(),
            role: role.unwrap_or_else(|| NodeRole::default().as_str().to_string()),
            node_quotas: node_quotas.unwrap_or_default(),
            store: store.unwrap_or_default(),
            prefetch_min: prefetch_min.unwrap_or(default_worker.prefetch_min),
            prefetch_max: prefetch_max.unwrap_or(default_worker.prefetch_max),
            worker_cancel_grace_ms: worker_cancel_grace_ms
                .unwrap_or(default_worker.worker_cancel_grace_ms),
            pending_result_channel_capacity: pending_result_channel_capacity
                .unwrap_or(default_worker.pending_result_channel_capacity),
            completed_retention_count: completed_retention_count
                .unwrap_or(default_workflow.completed_retention_count),
            max_history_events: max_history_events
                .unwrap_or(default_workflow.event_log_max_events_per_workflow),
            persist_flush_interval_ms: persist_flush_interval_ms
                .unwrap_or(default_workflow.persist_flush_interval_ms),
            state_poll_interval_ms: state_poll_interval_ms
                .unwrap_or(default_workflow.state_poll_interval_ms),
        }
    }
}

impl Default for PyActantConfig {
    fn default() -> Self {
        Self::from_args(
            String::new(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
    }
}

/// [`SyncMode`] 默认值的字符串名（单一来源：Rust `SyncMode::default`）。
fn default_sync_mode_name() -> &'static str {
    match actant_core::common::SyncMode::default() {
        actant_core::common::SyncMode::Sync => "sync",
        actant_core::common::SyncMode::NoMetaSync => "no_meta_sync",
        actant_core::common::SyncMode::NoSync => "no_sync",
    }
}

/// 默认 Worker 并发度：``num_cpus``。
///
/// 进程池模型中每个 worker 子进程同一时刻执行一个任务，进程数即本地并发上限；
/// 默认取 CPU 核数（与 `WorkerConfig::default` 保持一致）。CPU 密集与 IO 密集
/// 场景均可用；如需更高并发可显式传 ``max_concurrent_tasks``，对应拉起更多进程。
fn default_max_concurrent_tasks() -> usize {
    num_cpus::get().max(1)
}

impl TryFrom<&PyActantConfig> for ActantConfig {
    type Error = PyErr;

    fn try_from(c: &PyActantConfig) -> PyResult<Self> {
        let default = ActantConfig::default();
        let worker_pools = build_worker_pools(&c.worker_pools)?;
        // 无显式执行池时由核心合成 default 池，启动规格取全局字段（解释器 +
        // 模块入口 + 模块搜索路径）；显式声明池时每个池自带规格，全局字段不参与。
        let (worker_program, worker_args, worker_env) = if worker_pools.is_empty() {
            let (program, args) = worker_launch_command(&[], &python_executable())?;
            (program, args, worker_python_env())
        } else {
            (String::new(), Vec::new(), BTreeMap::new())
        };
        Ok(Self {
            network: NetworkConfig::try_from(&c.network)?,
            failover: FailoverConfig::from(c.failover.clone()),
            gossip: GossipConfig::from(c.gossip.clone()),
            worker: actant_core::common::WorkerConfig {
                // `0` 是 submit-only 节点的合法值：不在 Python 边界抬成 1，
                // 由 `RuntimeBuilder::build` 的池归一化决定进程数（合成池至少
                // 1 个 worker，但并发上限保持 0）。
                max_concurrent_tasks: c.max_concurrent_tasks,
                // Python 语义在绑定层拼装：解释器 + 模块入口 + 模块搜索路径。
                // 核心只认「可执行文件 + 参数 + 环境变量」三要素。
                worker_program,
                worker_args,
                worker_env,
                worker_pools,
                default_task_timeout_ms: c.default_task_timeout_ms,
                drain_timeout_secs: c.drain_timeout_secs,
                remote_fallback_delay_ms: c.remote_fallback_delay_ms,
                starvation_timeout_ms: c.starvation_timeout_ms,
                node_quotas: c.node_quotas.clone(),
                role: NodeRole::parse(&c.role).map_err(actant_error_to_pyerr)?,
                scheduler_kind: scheduler_kind_from_str(&c.scheduler)?,
                crash_failover_max_attempts: c.crash_failover_max_attempts,
                prefetch_min: c.prefetch_min,
                prefetch_max: c.prefetch_max,
                worker_cancel_grace_ms: c.worker_cancel_grace_ms,
                pending_result_channel_capacity: c.pending_result_channel_capacity,
                ..default.worker
            },
            store: c.store.to_rust()?,
            workflow: actant_core::common::WorkflowConfig {
                completed_retention_count: c.completed_retention_count,
                event_log_max_events_per_workflow: c.max_history_events,
                persist_flush_interval_ms: c.persist_flush_interval_ms,
                state_poll_interval_ms: c.state_poll_interval_ms,
            },
            payload_signing_key: c.payload_signing_key.as_bytes().to_vec(),
            require_payload_signing: c.require_payload_signing,
            node_labels: c.node_labels.clone(),
            node_host_runtime: python_runtime_description(),
            ..default
        })
    }
}

/// 把 Python 的池声明转换为 Rust `WorkerPoolSpec`。
///
/// 每个池的 ``launcher`` 作为受信任启动前缀（首项为 program，其余项前置到
/// 模块入口之前），额外环境变量与 Python 运行环境（``PYTHONPATH`` /
/// ``PYTHONUTF8``）合并，同键以池声明为准。
fn build_worker_pools(
    pools: &[PyWorkerPool],
) -> PyResult<Vec<actant_core::common::WorkerPoolSpec>> {
    let mut specs = Vec::with_capacity(pools.len());
    // 每个池共享同一份 Python 运行环境（PYTHONPATH / PYTHONUTF8），只读一次
    // `sys.path`；池声明里的同键条目覆盖它。
    let base_env = if pools.is_empty() {
        BTreeMap::new()
    } else {
        worker_python_env()
    };
    // 空 launcher 的池共用当前解释器路径；只读一次 sys.executable。
    let python = if pools.iter().any(|(_, _, launcher, _)| launcher.is_empty()) {
        python_executable()
    } else {
        String::new()
    };
    for (name, workers, launcher, env) in pools {
        if name.trim().is_empty() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "worker pool name must not be empty",
            ));
        }
        if *workers == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "worker pool '{name}' must have at least one worker"
            )));
        }
        let (program, args) = worker_launch_command(launcher, &python)?;
        let mut merged = base_env.clone();
        for (key, value) in env {
            merged.insert(key.clone(), value.clone());
        }
        specs.push(actant_core::common::WorkerPoolSpec {
            name: name.clone(),
            workers: *workers,
            worker_program: program,
            worker_args: args,
            worker_env: merged,
        });
    }
    Ok(specs)
}

/// 解析池的 ``launcher`` 并拼出 worker 子进程的启动命令。
///
/// 返回 `(program, args)`：launcher 为空时使用调用方传入的解释器路径
/// （`python`，只解析一次）；非空时以首项为 program，其余项前置到模块入口
/// 之前。空条目或含 NUL 的条目直接以 `Config` 错误拒绝，不静默回退——静默
/// 回退会让调用方误以为隔离前缀已生效。
fn worker_launch_command(launcher: &[String], python: &str) -> PyResult<(String, Vec<String>)> {
    let program = if launcher.is_empty() {
        python.to_string()
    } else {
        for (index, entry) in launcher.iter().enumerate() {
            if entry.is_empty() || entry.contains('\0') {
                return Err(actant_error_to_pyerr(ActantError::Config(format!(
                    "worker pool launcher[{index}] must be a non-empty string without NUL bytes"
                ))));
            }
        }
        launcher[0].clone()
    };
    let mut args: Vec<String> = if launcher.is_empty() {
        Vec::new()
    } else {
        launcher[1..].to_vec()
    };
    args.push("-m".into());
    args.push("actant._internal.tasks.worker".into());
    Ok((program, args))
}

/// 当前解释器路径（``sys.executable``），用于拉起 worker 子进程。
///
/// Python 层始终注入运行中的解释器；仅 Rust 纯嵌入场景由嵌入方显式配置
/// `WorkerConfig::worker_program`，此时不经过本函数。
///
/// 提取失败（或得到空值）时返回空字符串并记录 `error` 日志——空
/// `worker_program` 会使 worker 子进程无法 spawn，所有任务将停在
/// 本地执行失败路径，日志必须能指向根因。
fn python_executable() -> String {
    pyo3::Python::attach(|py| {
        let extracted = pyo3::types::PyModule::import(py, "sys")
            .and_then(|sys| sys.getattr("executable"))
            .and_then(|e| e.extract::<String>());
        match extracted {
            Ok(exe) if !exe.is_empty() => exe,
            Ok(exe) => {
                tracing::error!(
                    "sys.executable resolved to an empty string; worker subprocesses \
                     will fail to spawn and tasks will not execute"
                );
                exe
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "failed to read sys.executable; worker subprocesses will fail \
                     to spawn and tasks will not execute"
                );
                String::new()
            }
        }
    })
}

/// 构造 worker 子进程的环境变量表。
///
/// 注入 `PYTHONUTF8=1`：Windows 非 UTF-8 代码页（如 cp936）下管道 stderr
/// 默认按 ANSI 编码——非 ASCII 日志字节经严格 UTF-8 校验的 Rust `lines()`
/// 读取失败会让日志边带截断，stderr 无人读而任务持续写会阻塞 worker。
/// UTF-8 模式使 stderr 字节恒为 UTF-8，整条边带契约成立。
///
/// 另注入 `PYTHONPATH` = 父解释器 `sys.path`（平台路径分隔符拼接）：
/// 进程隔离下模块级任务函数需要 by-reference 再导入。提取 `sys.path` 失败时
/// 返回空表并记录 `error` 日志——worker 将完全继承父进程环境，模块级任务
/// 函数可能以 `ModuleNotFoundError` 失败。
///
/// 条目无法拼接（例如 Windows 下某个路径含 `;`）时**不注入**并告警：一个
/// 畸形的 `PYTHONPATH` 比不注入更难排查。
fn worker_python_env() -> std::collections::BTreeMap<String, String> {
    let mut env = std::collections::BTreeMap::new();
    let path = python_sys_path();
    if path.is_empty() {
        return env;
    }
    match std::env::join_paths(path.iter()) {
        Ok(joined) => {
            env.insert(
                "PYTHONPATH".to_string(),
                joined.to_string_lossy().into_owned(),
            );
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                "failed to join sys.path into PYTHONPATH; worker will inherit \
                 the parent environment instead"
            );
        }
    }
    env.insert("PYTHONUTF8".to_string(), "1".to_string());
    env
}

/// 当前解释器的 ``sys.path``，透传给 worker 子进程作为 ``PYTHONPATH``。
fn python_sys_path() -> Vec<String> {
    pyo3::Python::attach(|py| {
        let extracted = pyo3::types::PyModule::import(py, "sys")
            .and_then(|sys| sys.getattr("path"))
            .and_then(|path| path.extract::<Vec<String>>());
        match extracted {
            Ok(path) => path,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "failed to read sys.path; worker subprocesses will run with an \
                     empty PYTHONPATH and module-level task functions may raise \
                     ModuleNotFoundError"
                );
                Vec::new()
            }
        }
    })
}

/// 解析用户提供的落盘同步策略字符串为 [`SyncMode`]。
fn sync_mode_from_str(name: &str) -> PyResult<actant_core::common::SyncMode> {
    match name {
        "sync" => Ok(actant_core::common::SyncMode::Sync),
        "no_meta_sync" => Ok(actant_core::common::SyncMode::NoMetaSync),
        "no_sync" => Ok(actant_core::common::SyncMode::NoSync),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "invalid store sync_mode '{}': expected \"sync\", \"no_meta_sync\" or \"no_sync\"",
            other
        ))),
    }
}

/// 当前 Python 运行时描述（如 ``"CPython 3.12.1"``），作为节点元数据
/// ``host_runtime`` 随心跳广播。提取失败返回 ``None``（仅损失可观测信息）。
fn python_runtime_description() -> Option<String> {
    pyo3::Python::attach(|py| {
        let platform = pyo3::types::PyModule::import(py, "platform").ok()?;
        let impl_name: String = platform
            .getattr("python_implementation")
            .ok()?
            .call0()
            .ok()?
            .extract()
            .ok()?;
        let version: String = platform
            .getattr("python_version")
            .ok()?
            .call0()
            .ok()?
            .extract()
            .ok()?;
        Some(format!("{impl_name} {version}"))
    })
}

/// 在 Python 模块上注册所有 config 相关类。
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyRetryPolicy>()?;
    m.add_class::<PyNetworkConfig>()?;
    m.add_class::<PyFailoverConfig>()?;
    m.add_class::<PyGossipConfig>()?;
    m.add_class::<PyStoreConfig>()?;
    m.add_class::<PyActantConfig>()?;
    Ok(())
}
