//! 基于心跳与租约的工作流故障转移。
//!
//! [`FailoverManager`] 维护心跳、可用槽位、活跃 workflow 与本地租约；节点失效后
//! 由健康节点通过一致性哈希选主并 claim 接管。时间参数约束、两条失联处置腿
//! 与租约持久化语义见 `docs/architecture/failover.md`。
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use rkyv::Archive;
use serde::{Deserialize, Serialize};

use crate::common::{
    should_claim_workflow, ActorId, FailoverConfig, MacOrchestratorClaim, NodeHeartbeat, NodeId,
    OrchestratorClaim, PlatformInfo, Result, TaskCompletion, TaskDefinition, TaskId, WireMessage,
    WorkflowId, STORE_KEY_LEASE, TOPIC_FAILOVER, TOPIC_HEADS, TOPIC_HEARTBEAT,
};
use crate::runtime::actor::ActorSystem;
use crate::runtime::events::{TaskLifecycleEvent, TaskResultFeed};
use crate::runtime::state::LmdbStore;
use crate::runtime::workflow::actor::workflow_methods;
use crate::runtime::workflow::orchestrator::types::{ActiveInventory, ActiveInventorySnapshot};
use crate::runtime::workflow::route::RouteCandidate;

/// 在途目标主动存活探测的单次超时上界。
///
/// 取值远小于 `failure_timeout_ms`（默认 8s）且远小于检测间隔（4s）量级：
/// 对端已死时直连握手可能拖到 QUIC 超时（数十秒），必须由本上界截断，
/// 否则探测会拖住整轮失联扫描。2s 对健康对端是极宽裕的往返预算。
const OUTBOUND_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// 租约在 Store 中的键。
fn lease_store_key(workflow_id: &WorkflowId) -> String {
    format!("{}{}", STORE_KEY_LEASE, workflow_id.0)
}

/// 租约的持久化编码（单条写入与批量续租共用同一布局）。
fn encode_lease(lease: &LeaseEntry) -> Result<Vec<u8>> {
    let persisted = PersistedLease {
        node_id: lease.node_id.clone(),
        claimed_at_ms: lease.claimed_at_ms,
        expires_at_ms: lease.expires_at_ms,
    };
    rkyv::to_bytes::<rkyv::rancor::Error>(&persisted)
        .map(|bytes| bytes.to_vec())
        .map_err(|e| crate::common::ActantError::Serialization(e.to_string()))
}

#[derive(Debug, Clone, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(bytecheck())]
struct PersistedLease {
    node_id: NodeId,
    claimed_at_ms: u64,
    expires_at_ms: u64,
}

struct PeerState {
    node_id: NodeId,
    last_heartbeat_ms: u64,
    /// 对端编排器最近一次心跳声明的活跃工作流。
    ///
    /// 失联判定发生在此字段最后一次被刷新的时刻之后，因此它等价于"对端失联
    /// 时仍在驱动的工作流"，是接管的对象清单。
    active_workflows: HashSet<WorkflowId>,
    /// 上述清单对应的代际（增量心跳据此判断是否需要覆盖）。
    inventory_version: u64,
    available_slots: u32,
    max_slots: u32,
    endpoint_addr: Option<String>,
    labels: BTreeMap<String, String>,
    platform: Option<PlatformInfo>,
    /// 对端各命名配额的剩余容量（最近一次心跳快照）。
    available_quotas: BTreeMap<String, u32>,
    /// 对端拓扑角色（用于路由排除 orchestrator）。
    role: crate::common::NodeRole,
    /// 对端是否正在 draining。
    draining: bool,
}

/// 已转发到远端 peer、结果尚未回来的在途任务条目。
///
/// 只有**直提任务**需要完整任务快照：租约到期后由 origin 重新入队，重投必须
/// 有载荷。编排任务的失败结算只用 `attempt` 与 `task_name`，不保存 payload——
/// 否则每个跨节点在途任务都会常驻一份可能很大的载荷副本。
/// 登记表条目随结果回传或重投移除，不会长期驻留。
#[derive(Debug, Clone)]
pub struct OutboundTask {
    /// 任务所属 workflow（直提任务为空串 id）。
    pub workflow_id: WorkflowId,
    /// 任务名（失败完成事件的 `task_name` 字段）。
    pub task_name: String,
    /// 转发时的派发代数；结果 fencing 与失败结算使用。
    pub attempt: u32,
    /// 转发目标节点。
    pub target_node: NodeId,
    /// 转发目标的可达地址（形态由传输层定义；iroh 下是 endpoint 地址）。用于
    /// 心跳视图不可用时的主动存活探测；`None` 时退化为以 `target_node` 作为
    /// 地址（与转发路径的取值一致）。
    pub target_endpoint_addr: Option<String>,
    /// 登记时刻，用于诊断"在途过久"。
    pub forwarded_at: Instant,
    /// 探测豁免：失联处置时被归还给 origin 的直提条目置位。其存活性由
    /// origin 的租约检查点兜底，探测无信息增量——豁免使后续每轮检测腿
    /// 跳过对已知死目标的重复 2s 直连超时。
    pub probe_exempt: bool,
    /// 转发时的任务快照；仅直提任务（`workflow_id.is_none()`）保存，
    /// 供租约到期后重新入队。编排任务为 `None`。
    pub task: Option<TaskDefinition>,
}

/// 失联检测用的轻量 peer 快照。
///
/// 检测判据只读心跳时间与活跃工作流清单；全量 [`PeerInfo`] 的 labels /
/// platform / quotas 等在此路径纯属多余克隆——检测每轮 failover 周期
/// （默认 4s）对全部 peer 执行一次。
#[derive(Debug, Clone)]
pub(crate) struct PeerDetectionView {
    last_heartbeat_ms: u64,
    active_workflows: HashSet<WorkflowId>,
}

impl PeerDetectionView {
    fn from_state(state: &PeerState) -> Self {
        Self {
            last_heartbeat_ms: state.last_heartbeat_ms,
            active_workflows: state.active_workflows.clone(),
        }
    }
}

/// 对外暴露的 peer 视图（节点可见性）。纯内存视图，不上 wire、不落盘。
#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub node_id: NodeId,
    pub last_heartbeat_ms: u64,
    /// 对端最近一次心跳声明的活跃工作流（接管时的孤儿清单）。
    pub active_workflows: HashSet<WorkflowId>,
    pub available_slots: u32,
    pub max_slots: u32,
    pub endpoint_addr: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub platform: Option<PlatformInfo>,
    /// 对端各命名配额的剩余容量（心跳快照）。
    pub available_quotas: BTreeMap<String, u32>,
    /// 对端拓扑角色。
    pub role: crate::common::NodeRole,
    /// 对端是否正在 draining。
    pub draining: bool,
}

impl From<&PeerState> for PeerInfo {
    fn from(state: &PeerState) -> Self {
        Self {
            node_id: state.node_id.clone(),
            last_heartbeat_ms: state.last_heartbeat_ms,
            active_workflows: state.active_workflows.clone(),
            available_slots: state.available_slots,
            max_slots: state.max_slots,
            endpoint_addr: state.endpoint_addr.clone(),
            labels: state.labels.clone(),
            platform: state.platform.clone(),
            available_quotas: state.available_quotas.clone(),
            role: state.role,
            draining: state.draining,
        }
    }
}

/// `claim_workflow` 的裁决结果。
///
/// 调用方必须区分「已接管」与「退让」：两者都不是错误，但只有前者允许重调度
/// 该工作流的在途任务。合并成 `Ok(())` 会让退让方也去重调度，而它并不持有
/// 该工作流。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// 本节点新建租约并广播 claim，已接管。
    Adopted,
    /// 本节点原本就持有有效租约，无需重复 claim。
    AlreadyOwned,
    /// 租约仍被其它节点有效持有，本节点退让。
    Deferred,
    /// 本节点角色不具备编排能力，未参与 claim。
    NotOrchestrator,
}

struct LeaseEntry {
    node_id: NodeId,
    claimed_at_ms: u64,
    expires_at_ms: u64,
    /// 单调时钟租约到期时刻。``Some`` 时优先用于过期判定，避免 NTP 时钟跳变
    /// 导致误判。``None`` 表示租约从持久化恢复（无单调基线），
    /// 回退到墙钟 ``expires_at_ms`` 比较。
    deadline: Option<std::time::Instant>,
}

impl LeaseEntry {
    /// 租约是否仍有效。
    ///
    /// 优先使用单调时钟 ``deadline``（若存在），否则回退到墙钟比较。
    /// ``now_ms`` 为当前墙钟毫秒，``now_monotonic`` 为当前单调时刻。
    fn is_valid(&self, now_ms: u64, now_monotonic: std::time::Instant) -> bool {
        match self.deadline {
            Some(deadline) => now_monotonic < deadline,
            None => now_ms < self.expires_at_ms,
        }
    }

    /// 构造一个带单调 deadline 的新租约（用于本进程新 claim 的租约）。
    fn new_with_monotonic(
        node_id: NodeId,
        claimed_at_ms: u64,
        expires_at_ms: u64,
        lease_duration_ms: u64,
    ) -> Self {
        Self {
            node_id,
            claimed_at_ms,
            expires_at_ms,
            deadline: std::time::Instant::now()
                .checked_add(std::time::Duration::from_millis(lease_duration_ms)),
        }
    }

    /// 构造一个从持久化恢复的租约（无单调基线，回退墙钟比较）。
    fn restored(node_id: NodeId, claimed_at_ms: u64, expires_at_ms: u64) -> Self {
        Self {
            node_id,
            claimed_at_ms,
            expires_at_ms,
            deadline: None,
        }
    }
}

impl Clone for LeaseEntry {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id.clone(),
            claimed_at_ms: self.claimed_at_ms,
            expires_at_ms: self.expires_at_ms,
            deadline: self.deadline,
        }
    }
}

/// 维护节点健康状态、workflow 租约和故障接管决策。
///
/// `FailoverManager` 通过 heartbeat topic 收集 peer 的活跃 workflow 与容量视图；
/// 当 peer 超过 `failure_timeout_ms` 未更新时，本节点会按一致性哈希判断自己是否
/// 应接管该 peer 的每个 workflow。接管流程先通知本地 `WorkflowActor` adopt 状态，
/// 再持久化租约并广播 claim。
pub struct FailoverManager {
    node_id: NodeId,
    network: Arc<dyn crate::runtime::network::Transport>,
    workflow: crate::runtime::workflow::messaging::WorkflowClient,
    scheduler: parking_lot::Mutex<Option<Arc<dyn crate::runtime::workflow::Scheduler>>>,
    peers: Arc<DashMap<NodeId, PeerState>>,
    heartbeat_interval_ms: u64,
    failure_timeout_ms: u64,
    lease_duration_ms: u64,
    lease_expiry_check_interval_secs: u64,
    leases: Arc<DashMap<WorkflowId, LeaseEntry>>,
    store: Option<LmdbStore>,
    /// Local node's available task capacity (updated by the worker).
    local_available_capacity: Arc<AtomicU32>,
    /// Local node's maximum task capacity.
    local_max_capacity: Arc<AtomicU32>,
    /// 已转发到远端 peer 的在途任务登记（`task_id` → 目标/来源信息）。
    ///
    /// 仅内存、不落盘：本表是恢复加速器而非正确性凭据——丢失只退化为"该任务
    /// 不因节点失联而终止"（回到失联处置之前的行为），不会产生错误恢复。
    outbound: Arc<DashMap<String, OutboundTask>>,
    /// 本地事件总线：失联时把在途任务终结为 `TaskFailed` 发布出去，让提交方
    /// `Future` 得以终止。`None` 时（极简测试桩）该腿只清理登记表并告警。
    result_feed: Option<TaskResultFeed>,
    /// 本节点平台信息，随心跳广播。
    platform: Option<PlatformInfo>,
    /// 本节点用户自定义标签，随心跳广播。运行时可整体替换。
    labels: parking_lot::RwLock<BTreeMap<String, String>>,
    /// 本节点拓扑角色。`Worker` 不参与 claim，也不会接管失联节点的 workflow。
    role: crate::common::NodeRole,
    /// 本节点是否正在 draining，随心跳广播。
    draining: AtomicBool,
    /// 成员记录 MAC 密钥：集群共享密钥（`payload_signing_key`）。`Some`（非空）
    /// 时出站心跳与 claim 以它计算 MAC，入站按同一密钥校验。
    signing_key: Option<Vec<u8>>,
    /// `true` 时拒绝缺签/坏 MAC 的入站心跳与 claim（身份与信任）。
    require_signed_records: bool,
    /// 允许加入集群的节点 id。空 = 不校验成员资格。
    allowed_node_ids: Vec<String>,
    /// 故障注入：本节点忽略其心跳的 peer（模拟单向网络分区）。
    #[cfg(any(test, feature = "test-support"))]
    blocked_peers: Arc<DashMap<NodeId, ()>>,
    /// 故障注入：心跳静默截止时刻（epoch ms）。之前不广播心跳。
    #[cfg(any(test, feature = "test-support"))]
    heartbeat_paused_until_ms: Arc<AtomicU64>,
    /// 本节点命名配额计数器（用于心跳广播剩余容量）。由 builder 在 Worker
    /// 创建后注入；`None` 时广播空表（等价"不提供任何配额"）。
    local_quota_tracker: Arc<parking_lot::Mutex<Option<Arc<crate::runtime::quota::QuotaTracker>>>>,
    /// 路由候选快照版本：成员或容量变更时递增，驱动缓存重建。
    peers_version: AtomicU64,
    /// 路由候选缓存：`(版本, 候选列表)`。
    ///
    /// 构建在锁外完成，写锁只替换指针；读取命中时仅做 `Arc::clone`。
    /// 缓存放这里是因为候选完全由 `peers` 派生，与成员状态同生命周期，
    /// 避免跨层失效通知。
    route_snapshot: parking_lot::RwLock<Option<(u64, Arc<Vec<RouteCandidate>>)>>,
    /// 最近一次成功查询到的活跃 workflow 清单。
    ///
    /// 心跳查询失败时沿用该清单，避免发送空清单让 peers 误以为本节点没有
    /// 孤儿 workflow（随后失联将无人接管）。
    last_active_workflows: Arc<parking_lot::RwLock<Vec<WorkflowId>>>,
    /// 活跃清单共享句柄（与 orchestrator 状态同一份缓存）。
    ///
    /// 注入后心跳与租约不再经 actor 拉全量清单：代际未变时只做 `Arc::clone`。
    /// `None` 仅出现在独立构造的测试/嵌入路径，此时回退到 actor 查询。
    active_inventory: Option<Arc<ActiveInventory>>,
    /// 状态副本来源表（与 `DagGossip` 共享；builder 装配时注入）。
    replica_origins: Option<crate::runtime::workflow::gossip::ReplicaOrigins>,
    /// orchestrator 句柄：接管后的副本就绪判定（占位符 → Ready）需要查
    /// slot 状态，reschedule 的再触发以此为准。
    /// `None` 同上（测试/嵌入路径），此时接管后不重试副本等待。
    orchestrator: Option<crate::runtime::workflow::orchestrator::Orchestrator>,
    /// 最近一次成功广播的活跃清单代际（决定下一拍是否需要带全量）。
    last_sent_inventory_version: AtomicU64,
    /// 心跳序号（驱动周期性全量重发）。
    heartbeat_seq: AtomicU64,
    /// 重调度入队失败的任务，按 task_id 保留以便逐轮重试。
    pending_reschedules: Arc<DashMap<TaskId, crate::common::TaskDefinition>>,
    /// 待接管工作流 → 触发退让的原 owner（用于判断它是否复活）。
    ///
    /// 本表是第 3 腿的唯一入口：触发退让的 peer 当轮已被 `expire_stale_peers`
    /// 移出视图，后续不再被扫描。为何退让项必须逐轮重试见
    /// `docs/architecture/failover.md`「六条处置腿」第 3 腿。条目在接管成功或
    /// 原 owner 复活时移除，不会无限累积。
    pending_claims: DashMap<WorkflowId, NodeId>,
}

impl Drop for FailoverManager {
    fn drop(&mut self) {
        tracing::debug!("FailoverManager::drop");
    }
}

impl FailoverManager {
    pub(crate) fn with_config(
        node_id: NodeId,
        network: Arc<dyn crate::runtime::network::Transport>,
        actor_system: Arc<ActorSystem>,
        workflow_actor_id: ActorId,
        config: FailoverConfig,
        store: Option<LmdbStore>,
    ) -> Self {
        let fm = Self {
            node_id,
            network,
            workflow: crate::runtime::workflow::messaging::WorkflowClient::new(
                actor_system,
                workflow_actor_id,
            ),
            scheduler: parking_lot::Mutex::new(None),
            peers: Arc::new(DashMap::new()),
            heartbeat_interval_ms: config.heartbeat_interval_ms,
            failure_timeout_ms: config.failure_timeout_ms,
            lease_duration_ms: config.lease_duration_ms,
            lease_expiry_check_interval_secs: config.lease_expiry_check_interval_secs,
            leases: Arc::new(DashMap::new()),
            store,
            local_available_capacity: Arc::new(AtomicU32::new(0)),
            local_max_capacity: Arc::new(AtomicU32::new(0)),
            outbound: Arc::new(DashMap::new()),
            result_feed: None,
            platform: None,
            labels: parking_lot::RwLock::new(BTreeMap::new()),
            role: crate::common::NodeRole::default(),
            draining: AtomicBool::new(false),
            signing_key: None,
            require_signed_records: false,
            allowed_node_ids: Vec::new(),
            #[cfg(any(test, feature = "test-support"))]
            blocked_peers: Arc::new(DashMap::new()),
            #[cfg(any(test, feature = "test-support"))]
            heartbeat_paused_until_ms: Arc::new(AtomicU64::new(0)),
            local_quota_tracker: Arc::new(parking_lot::Mutex::new(None)),
            peers_version: AtomicU64::new(0),
            route_snapshot: parking_lot::RwLock::new(None),
            last_active_workflows: Arc::new(parking_lot::RwLock::new(Vec::new())),
            active_inventory: None,
            orchestrator: None,
            last_sent_inventory_version: AtomicU64::new(0),
            heartbeat_seq: AtomicU64::new(0),
            pending_reschedules: Arc::new(DashMap::new()),
            pending_claims: DashMap::new(),
            replica_origins: None,
        };
        fm.recover_leases_from_store();
        fm
    }

    /// 注入成员信任配置（身份与信任批）。
    ///
    /// - `signing_key`：集群共享密钥（非空）。`Some` 时出站心跳与 claim 携带
    ///   BLAKE3 keyed MAC（KDF 域与 payload / wire MAC 隔离）；
    /// - `require_signed_records`：拒绝缺 MAC / 坏 MAC 的入站心跳与 claim，
    ///   并要求时间戳在 `failure_timeout_ms` 容差内（防重放）；
    /// - `allowed_node_ids`：非空时入站心跳的 `node_id` 必须在列表内
    ///   （gossip 侧成员校验；传输层另有自己的 peer 白名单）。
    ///
    /// 信任模型与数据面一致：持有共享密钥即成员，成员可为任意 node_id 发言
    /// （wire 层的任务派发 / 结果回灌也是同一信任边界）。逐节点不可抵赖的
    /// 身份需要 fabric 自己提供（mTLS / 传输层白名单）。
    pub fn with_trust(
        mut self,
        signing_key: Option<Vec<u8>>,
        require_signed_records: bool,
        allowed_node_ids: Vec<String>,
    ) -> Self {
        self.signing_key = signing_key.filter(|k| !k.is_empty());
        self.require_signed_records = require_signed_records;
        self.allowed_node_ids = allowed_node_ids;
        self
    }

    /// 心跳签名域：`signature = None` 的心跳序列化字节。
    ///
    /// 序列化失败返回错误而非降级为空载荷：空载荷是常量，以其为签名域会让
    /// 签名对任意消息内容有效，信任模型失效。
    fn signing_payload(hb: &NodeHeartbeat) -> Result<Vec<u8>> {
        let unsigned = NodeHeartbeat {
            signature: None,
            ..hb.clone()
        };
        postcard::to_allocvec(&unsigned)
            .map_err(|e| crate::common::ActantError::Serialization(e.to_string()))
    }

    /// claim 签名域：带长度前缀的 `(node_id, workflow_id, timestamp_ms)`。
    ///
    /// 使用长度前缀避免 `a|b` 与 `ab|` 之类拼接歧义；域标签隔离心跳签名。
    fn claim_signing_payload(claim: &OrchestratorClaim) -> Vec<u8> {
        let mut payload = b"actant/orchestrator-claim/v1".to_vec();
        let node = claim.node_id.as_str().as_bytes();
        payload.extend_from_slice(&(node.len() as u32).to_le_bytes());
        payload.extend_from_slice(node);
        let workflow = claim.workflow_id.as_str().as_bytes();
        payload.extend_from_slice(&(workflow.len() as u32).to_le_bytes());
        payload.extend_from_slice(workflow);
        payload.extend_from_slice(&claim.timestamp_ms.to_le_bytes());
        payload
    }

    /// 注入活跃清单共享句柄（心跳增量同步）。
    ///
    /// 与 orchestrator 状态持有同一份缓存：心跳只读代际与 `Arc` 快照，
    /// 不再每秒经 actor 拉全量清单。
    /// 注入 orchestrator 句柄（builder 装配时提供；测试可缺省——缺省时
    /// 接管后不做副本就绪重试）。
    pub(crate) fn with_orchestrator(
        mut self,
        orchestrator: crate::runtime::workflow::orchestrator::Orchestrator,
    ) -> Self {
        self.orchestrator = Some(orchestrator);
        self
    }

    pub(crate) fn with_active_inventory(mut self, inventory: Arc<ActiveInventory>) -> Self {
        self.active_inventory = Some(inventory);
        self
    }

    /// 注入副本来源表（与 `DagGossip` 共享）：孤儿判定除心跳清单外，还看
    /// "本节点这份副本是从谁那里取来的"。
    pub(crate) fn with_replica_origins(
        mut self,
        origins: crate::runtime::workflow::gossip::ReplicaOrigins,
    ) -> Self {
        self.replica_origins = Some(origins);
        self
    }

    /// 设置本节点拓扑角色。
    ///
    /// `Worker` 角色的节点永不参与 workflow claim / 故障接管；角色同时随
    /// 心跳广播，供其他节点的路由策略排除不执行任务的 orchestrator。
    pub fn with_role(mut self, role: crate::common::NodeRole) -> Self {
        self.role = role;
        self
    }

    /// 应用运行时节点状态更新（标签 / draining）。
    ///
    /// 配额由共享的 `QuotaTracker` 承载，调用方在 [`crate::runtime::workflow::Worker`]
    /// 侧更新即可；此处只维护随心跳广播的标签与 draining 标志。
    /// 标签超限由调用方先行校验，此处直接整表替换。
    pub fn apply_node_state(&self, update: &crate::common::NodeStateUpdate) {
        if let Some(labels) = &update.labels {
            *self.labels.write() = labels.clone();
        }
        if let Some(draining) = update.draining {
            self.draining.store(draining, Ordering::Relaxed);
        }
    }

    /// 注入本节点元数据（平台信息 + 标签），随心跳广播。
    pub fn with_node_metadata(
        mut self,
        platform: Option<PlatformInfo>,
        labels: BTreeMap<String, String>,
    ) -> Self {
        self.platform = platform;
        self.labels =
            parking_lot::RwLock::new(if crate::common::model::node_labels_within_limit(&labels) {
                labels
            } else {
                tracing::warn!(
                    "node_labels exceed {} bytes; labels will not be advertised",
                    crate::common::model::NODE_LABELS_MAX_BYTES
                );
                BTreeMap::new()
            });
        self
    }

    /// 获取本地编排器当前的活跃 workflow ID 列表（用于租约续期）。
    async fn active_workflow_ids(&self) -> crate::common::Result<Vec<WorkflowId>> {
        self.workflow
            .call_decode(workflow_methods::ACTIVE_WORKFLOW_IDS, ())
            .await
    }

    /// 从本地编排器接管指定 workflow。
    async fn adopt_workflow(&self, workflow_id: &WorkflowId) -> crate::common::Result<()> {
        self.workflow
            .call_void(workflow_methods::ADOPT_WORKFLOW, workflow_id)
            .await
    }

    /// 从本地编排器中移除指定 workflow（仅内存状态）。
    async fn remove_active_workflow(&self, workflow_id: &WorkflowId) -> crate::common::Result<()> {
        self.workflow
            .call_void(workflow_methods::REMOVE_ACTIVE_WORKFLOW, workflow_id)
            .await
    }

    /// 本节点是否有权执行该工作流的任务（派发前唯一闸口）。
    ///
    /// 判据只有一条：无租约或租约归本节点则放行，归对端则拒绝。三种情形与
    /// 「只摘编排 slot 不够」的理由见 `docs/architecture/failover.md`
    /// 「让位：编排层与执行层必须同时退」。
    pub fn dispatch_permitted(&self, workflow_id: &WorkflowId) -> bool {
        match self.leases.get(workflow_id) {
            Some(entry) => entry.node_id == self.node_id,
            None => true,
        }
    }

    /// 注入用于 failover 重调度的 scheduler。
    pub fn set_scheduler(&self, scheduler: Arc<dyn crate::runtime::workflow::Scheduler>) {
        *self.scheduler.lock() = Some(scheduler);
    }

    /// 注入本节点配额计数器：心跳随之广播各配额剩余容量。
    ///
    /// 采用 setter 而非构造参数：QuotaTracker 在 Worker 创建后才存在，
    /// builder 在 Worker 创建后调用（Worker 持有同一 Arc）。
    pub fn set_quota_tracker(&self, tracker: Arc<crate::runtime::quota::QuotaTracker>) {
        *self.local_quota_tracker.lock() = Some(tracker);
    }

    /// 注入本地事件总线，用于失联时终结在途任务（见 `fail_outbound_tasks_to`）。
    ///
    /// 采用 builder 方法而非构造参数：不需要该腿的调用方（如单元测试桩）
    /// 可省略注入。
    pub fn with_result_feed(mut self, result_feed: TaskResultFeed) -> Self {
        self.result_feed = Some(result_feed);
        self
    }

    /// 登记一条"已转发到远端、结果未回"的在途任务。
    ///
    /// 由 Worker 在 `forward_remote_task` 成功后调用；同一 `task_id` 重复登记
    /// 覆盖旧值（重路由场景下目标是最后一次转发目标）。
    pub fn record_outbound(
        &self,
        task: &TaskDefinition,
        target_node: &NodeId,
        target_endpoint_addr: Option<&str>,
    ) {
        self.outbound.insert(
            task.id.as_str().to_string(),
            OutboundTask {
                workflow_id: task
                    .workflow_id
                    .clone()
                    .unwrap_or_else(|| WorkflowId::from(String::new())),
                task_name: task.name.clone(),
                attempt: task.attempt,
                target_node: target_node.clone(),
                target_endpoint_addr: target_endpoint_addr.map(str::to_string),
                forwarded_at: Instant::now(),
                probe_exempt: false,
                // 仅直提任务需要重投快照；编排任务的结果失败结算不需要 payload。
                task: task.workflow_id.is_none().then(|| task.clone()),
            },
        );
    }

    /// 当前在途登记的任务 attempt（无登记返回 `None`）。
    pub(crate) fn outbound_attempt(&self, task_id: &str) -> Option<u32> {
        self.outbound.get(task_id).map(|entry| entry.attempt)
    }

    /// 取出并移除所有租约已失效的直提任务登记。
    ///
    /// 判定统一走 [`TaskDefinition::lease_expired_at`]：无有效租约（从未租出
    /// 或已被放弃）与已过截止时刻对检查点等效。编排任务不参与租约重投。
    pub fn take_expired_standalone(&self, now_ms: u64) -> Vec<(String, OutboundTask)> {
        let keys: Vec<String> =
            self.outbound
                .iter()
                .filter(|entry| {
                    entry.value().task.as_ref().is_some_and(|task| {
                        task.workflow_id.is_none() && task.lease_expired_at(now_ms)
                    })
                })
                .map(|entry| entry.key().clone())
                .collect();
        let mut expired = Vec::with_capacity(keys.len());
        for key in keys {
            // remove_if 复检谓词：collect 与 remove 之间重路由可能改写该
            // 登记（转发新目标、新 attempt），无条件 remove 会误删新值。
            if let Some((_, entry)) = self.outbound.remove_if(&key, |_, v| {
                v.task
                    .as_ref()
                    .is_some_and(|task| task.workflow_id.is_none() && task.lease_expired_at(now_ms))
            }) {
                expired.push((key, entry));
            }
        }
        expired
    }

    /// 取出并移除在途登记，除非结果比登记更旧（严格 fencing）。
    ///
    /// 判据是 `entry.attempt <= attempt` 而非相等。两个 attempt 推进者
    /// （origin 租约重投、执行节点崩溃转移）与为何不能要求相等，见
    /// `docs/architecture/failover.md`「直提任务租约与 attempt fencing」。
    pub fn take_outbound_if_not_stale(&self, task_id: &str, attempt: u32) -> Option<OutboundTask> {
        self.outbound
            .remove_if(task_id, |_, entry| entry.attempt <= attempt)
            .map(|(_, entry)| entry)
    }

    /// 当前在途登记条数（测试观测用：在途表无其他只读出口）。
    #[cfg(test)]
    pub(crate) fn outbound_len(&self) -> usize {
        self.outbound.len()
    }

    /// 取出并移除所有目标为 `dead` 的在途登记。
    fn drain_outbound_to(&self, dead: &NodeId) -> Vec<(String, OutboundTask)> {
        let keys: Vec<String> = self
            .outbound
            .iter()
            .filter(|e| &e.value().target_node == dead)
            .map(|e| e.key().clone())
            .collect();
        let mut drained = Vec::with_capacity(keys.len());
        for key in keys {
            // remove_if 复检谓词：collect 与 remove 之间 record_outbound
            // 可能已把该 task 重写为新目标的登记，无条件 remove 会误删。
            if let Some((_, entry)) = self.outbound.remove_if(&key, |_, v| v.target_node == *dead) {
                drained.push((key, entry));
            }
        }
        drained
    }

    /// 该 peer 是否处于"新鲜"心跳窗口内（可用于跳过主动探测）。
    fn is_peer_fresh(&self, node_id: &NodeId) -> bool {
        let now_ms = crate::common::epoch_millis();
        self.peers
            .get(node_id)
            .is_some_and(|p| self.is_online(p.last_heartbeat_ms, now_ms))
    }

    /// 失联处置第 2 腿之二：对心跳视图不可判的在途目标做主动存活探测。
    ///
    /// 盲区成因、探测上界与「探测成功不终结任务」的取舍见
    /// `docs/architecture/failover.md`「六条处置腿」第 2 腿之二。`skip` 是本轮
    /// 已被第 2 腿判死并处置的节点：fail-fast 重插的直提条目目标仍是死节点，
    /// 再探测无信息增量且白白消耗一次 2s 超时。
    async fn probe_outbound_targets(&self, skip: &HashSet<NodeId>) {
        // 去重：同一目标可能承载多个在途任务，只探测一次。
        let mut targets: HashMap<NodeId, Option<String>> = HashMap::new();
        for entry in self.outbound.iter() {
            let target = entry.value().target_node.clone();
            // 探测豁免条目（已归还 origin 的直提任务）直接跳过：其目标大概率
            // 已死，每轮 2s 直连超时只会拖延同循环内的接管/仲裁/重调度腿。
            if entry.value().probe_exempt || skip.contains(&target) || self.is_peer_fresh(&target) {
                continue;
            }
            targets
                .entry(target)
                .or_insert_with(|| entry.value().target_endpoint_addr.clone());
        }
        // 并发探测：串行时 K 个不可达目标会让检测轮线性膨胀到 K×2s，且
        // 推迟同循环内的接管重试与重调度腿。结果统一在并发全部返回后处置。
        let probes = targets.into_iter().map(|(target, addr)| {
            let addr = addr.unwrap_or_else(|| target.as_str().to_string());
            async move {
                let probe = self
                    .network
                    .send_direct_request(&addr, &crate::runtime::network::DirectRequest::Ping);
                let alive = matches!(
                    tokio::time::timeout(OUTBOUND_PROBE_TIMEOUT, probe).await,
                    Ok(Ok(crate::runtime::network::DirectResponse::Pong))
                );
                (target, addr, alive)
            }
        });
        for (target, addr, alive) in futures::future::join_all(probes).await {
            if alive {
                tracing::debug!(
                    node = %target.as_str(),
                    "in-flight target answered liveness probe; keeping its tasks"
                );
                continue;
            }
            tracing::warn!(
                node = %target.as_str(),
                addr = %addr,
                probe_timeout_ms = OUTBOUND_PROBE_TIMEOUT.as_millis() as u64,
                "in-flight target did not answer liveness probe; settling its tasks"
            );
            self.fail_outbound_tasks_to(&target).await;
        }
    }

    /// 失联处置第 2 腿：终结编排任务，直提任务转入租约重投。
    ///
    /// - 直提任务：把登记条目的租约置为立即到期，由 Worker 的租约检查点重新
    ///   入队（`attempt` 递增，旧执行结果被 fencing 拒绝）；
    /// - 编排任务：照常发布 `TaskFailed`，由事件泵回灌 orchestrator 决定重试。
    ///
    /// 返回终结为失败的任务数，供调用方决定是否需要打日志。
    async fn fail_outbound_tasks_to(&self, dead: &NodeId) -> usize {
        let drained = self.drain_outbound_to(dead);
        if drained.is_empty() {
            return 0;
        }
        let result_feed = self.result_feed.as_ref();
        let mut failed = 0usize;
        let mut resent = 0usize;
        // 无 result feed 时无法结算编排任务：把登记**放回**表里，下一轮再试。
        // 直接丢弃会让 origin 的编排任务永久停在 Running（没有终态事件、没有重试），
        // 而这是唯一一处能宣告「执行节点已失联」的地方。
        let mut unsettled = 0usize;
        for (task_id, mut entry) in drained {
            if entry.workflow_id.as_str().is_empty() {
                // 直提任务不在此处直接重投：放弃租约后由 origin 的租约检查点
                // （`expire_standalone_leases`）下一 tick 取走并重投——重投权在
                // origin 手上，这里只负责把任务交还。
                let Some(task) = entry.task.as_mut() else {
                    tracing::error!(
                        task_id = %task_id,
                        "standalone outbound entry has no task snapshot; dropping it"
                    );
                    continue;
                };
                task.relinquish_lease();
                entry.probe_exempt = true;
                self.outbound.insert(task_id, entry);
                resent += 1;
                continue;
            }
            let Some(result_feed) = result_feed else {
                self.outbound.insert(task_id, entry);
                unsettled += 1;
                continue;
            };
            crate::metrics::inc_failover_node_lost_tasks();
            tracing::warn!(
                task_id = %task_id,
                node = %dead.as_str(),
                workflow_id = %entry.workflow_id.as_str(),
                in_flight_ms = entry.forwarded_at.elapsed().as_millis() as u64,
                "executor node lost; settling in-flight workflow task as failed"
            );
            // 错误 kind 复用既有的 `worker`（执行侧基础设施失败），不新增 kind：
            // 新增 kind 需同时改 `ActorErrorKind` 与 Python `_KIND_TO_EXCEPTION`
            // 两处，而语义上"执行节点消失"本属执行侧失败。
            // 前缀经 `format_error_kind` 生成，避免手写格式漂移。
            let completion = TaskCompletion::Failed {
                workflow_id: entry.workflow_id,
                task_id: TaskId::from(task_id),
                task_name: entry.task_name,
                error: crate::common::format_error_kind(
                    "worker",
                    &format!(
                        "executor node {} was lost before the task produced a result; \
                         the orchestrated task is settled as failed and retried by the \
                         workflow policy",
                        dead.as_str()
                    ),
                ),
                payload: Vec::new(),
                target_node: Some(dead.clone()),
                attempt: entry.attempt,
            };
            result_feed.send(TaskLifecycleEvent::Terminal(completion));
            failed += 1;
        }
        if resent > 0 {
            tracing::warn!(
                node = %dead.as_str(),
                count = resent,
                "executor node lost; standalone tasks are queued for lease re-dispatch"
            );
        }
        if unsettled > 0 {
            tracing::error!(
                node = %dead.as_str(),
                count = unsettled,
                "no result feed on FailoverManager; in-flight tasks kept registered for a later pass"
            );
        }
        failed
    }

    /// 订阅 failover 相关 gossip topic。
    ///
    /// # Errors
    ///
    /// 如果底层网络订阅任一 topic 失败，返回错误。
    pub async fn subscribe_topics(&self) -> Result<()> {
        self.network.subscribe(TOPIC_HEARTBEAT).await?;
        self.network.subscribe(TOPIC_FAILOVER).await?;
        self.network.subscribe(TOPIC_HEADS).await?;
        // 工作流状态同步：请求与响应都走全局话题（目标节点在载荷内）。
        // 用固定话题而非 `wf-state-req:<node>`：运行期新建的话题拿不到已连接
        // 的邻居，`broadcast` 返回成功却无人接收，跨节点状态复制会静默失效。
        self.network
            .subscribe(crate::common::Topic::workflow_state_req().as_str())
            .await?;
        self.network
            .subscribe(crate::common::Topic::workflow_state_resp().as_str())
            .await?;
        Ok(())
    }

    /// 广播本节点心跳、活跃 workflow 与可用容量。
    ///
    /// # Errors
    ///
    /// 如果查询本地 workflow 状态、序列化 heartbeat 或网络广播失败，返回错误。
    pub async fn send_heartbeat(&self) -> Result<()> {
        #[cfg(any(test, feature = "test-support"))]
        if crate::common::epoch_millis() < self.heartbeat_paused_until_ms.load(Ordering::Relaxed) {
            tracing::debug!(
                node = %self.node_id.0,
                "heartbeat suppressed by fault injection"
            );
            return Ok(());
        }
        // 活跃清单要随心跳上报（对端据此判定失联节点留下了哪些孤儿），但心跳
        // 本身不能因为这次查询失败而停摆：查询失败只降级为"清单缺失"，对端
        // 就看不到本节点名下的工作流，日志里可查。
        let (inventory_version, active_workflows, sent_full) = self.local_inventory().await;
        let now_ms = crate::common::epoch_millis();
        // 监听地址查询失败不阻塞心跳：endpoint_addr 缺失只让对端无法直连本节点，
        // 心跳照常广播，错误显式记录而非静默置空。
        let endpoint_addr = match self.network.listen_addresses() {
            Ok(addresses) => Some(addresses.endpoint_addr),
            Err(e) => {
                tracing::warn!(
                    node = %self.node_id.0,
                    error = %e,
                    "failed to query listen addresses; broadcasting heartbeat without endpoint_addr"
                );
                None
            }
        };
        let hb = NodeHeartbeat {
            node_id: self.node_id.clone(),
            active_workflows,
            inventory_version,
            timestamp_ms: now_ms,
            available_slots: self.local_available_capacity.load(Ordering::Relaxed),
            max_slots: self.local_max_capacity.load(Ordering::Relaxed),
            endpoint_addr,
            platform: self.platform.clone(),
            labels: self.labels.read().clone(),
            available_quotas: self
                .local_quota_tracker
                .lock()
                .as_ref()
                .map(|t| t.available_map())
                .unwrap_or_default(),
            signature: None,
            role: self.role,
            draining: self.draining.load(Ordering::Relaxed),
        };
        // 节点记录签名：配置了共享密钥时对签名域计算 MAC。签名域序列化失败
        // 传播为错误而非发出未签名心跳——require_signed_records 的接收方会拒绝
        // 未签名记录，发送方必须能感知该失败。
        let mut hb = hb;
        if let Some(ref key) = self.signing_key {
            let payload = Self::signing_payload(&hb)?;
            match crate::common::member_record_mac(key, &payload) {
                Some(mac) => hb.signature = Some(mac.to_vec()),
                None => {
                    return Err(crate::common::ActantError::Config(
                        "heartbeat signing requested with an empty key".into(),
                    ))
                }
            }
        }
        let msg = WireMessage::NodeHeartbeat(hb);
        let data = crate::common::wire::encode_envelope(msg)?;
        tracing::debug!(
            "sending heartbeat from {} to topic {}",
            self.node_id.0,
            TOPIC_HEARTBEAT
        );
        let result = self.network.broadcast(TOPIC_HEARTBEAT, data).await;
        if let Err(ref e) = result {
            tracing::warn!("heartbeat broadcast failed: {}", e);
        }
        if result.is_ok() {
            // 只有成功广播后才推进已发送代际：失败时下一拍会重发全量，
            // 避免对端漏掉这一代清单后长期沿用旧清单。
            if sent_full {
                self.last_sent_inventory_version
                    .store(inventory_version, Ordering::Relaxed);
            }
            crate::metrics::inc_heartbeats_sent();
        }
        result
    }

    /// 计算本拍心跳要携带的活跃清单。
    ///
    /// 返回 `(代际, 清单, 是否为全量)`。共享清单可用时，代际未变且未到
    /// 周期性全量拍则清单为空（对端据此保留缓存）；否则携带完整清单。
    /// 无共享清单（独立构造的测试/嵌入路径）回退到 actor 查询，每拍全量。
    async fn local_inventory(&self) -> (u64, Vec<WorkflowId>, bool) {
        /// 周期性全量重发间隔：吸收丢失的单次更新，让对端在一个周期内自愈。
        const FULL_INVENTORY_RESYNC_EVERY: u64 = 30;

        if let Some(inventory) = self.active_inventory.as_ref() {
            let snapshot = inventory.snapshot();
            let seq = self.heartbeat_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let last_sent = self.last_sent_inventory_version.load(Ordering::Relaxed);
            let full = snapshot.generation != last_sent || seq % FULL_INVENTORY_RESYNC_EVERY == 1;
            let ids = if full {
                snapshot.ids.clone()
            } else {
                Vec::new()
            };
            return (snapshot.generation, ids, full);
        }

        let version = self.heartbeat_seq.fetch_add(1, Ordering::Relaxed) + 1;
        match self.active_workflow_ids().await {
            Ok(ids) => {
                *self.last_active_workflows.write() = ids.clone();
                (version, ids, true)
            }
            Err(e) => {
                tracing::warn!(
                    node = %self.node_id.0,
                    error = %e,
                    "failed to list active workflows for heartbeat; reusing last known inventory"
                );
                (version, self.last_active_workflows.read().clone(), true)
            }
        }
    }

    /// 全量 peer 视图快照（测试观测用）。
    ///
    /// 生产路径已不再需要全量 `PeerInfo`：对外暴露走 [`Self::peers`]（PyO3
    /// `peers()`），失联检测走 [`PeerDetectionView`] 轻量快照。与
    /// `Orchestrator::get_dag` / `Store::delete_range` 同一收口口径。
    #[cfg(test)]
    pub(crate) fn get_peer_infos(&self) -> HashMap<NodeId, PeerInfo> {
        self.peers
            .iter()
            .map(|ref_multi| (ref_multi.key().clone(), PeerInfo::from(ref_multi.value())))
            .collect()
    }

    /// 成员或容量变更后使路由候选缓存失效。
    fn bump_peers_version(&self) {
        self.peers_version.fetch_add(1, Ordering::AcqRel);
    }

    /// 返回路由候选快照；同一版本内复用同一份 `Arc`。
    ///
    /// 路由是每任务路径：命中缓存只做版本比较 + `Arc::clone`。O(N) 构建只在
    /// 成员/容量变更后的首次调用发生，且构建期间不持有缓存锁（写锁只换指针），
    /// 避免阻塞其他路由线程。`platform` 供放置 `where` 的 `node.os` /
    /// `node.arch` 求值，随快照一并搬运。
    pub(crate) fn route_candidates(&self) -> Arc<Vec<RouteCandidate>> {
        let version = self.peers_version.load(Ordering::Acquire);
        {
            let cached = self.route_snapshot.read();
            if let Some((cached_version, snapshot)) = cached.as_ref() {
                if *cached_version == version {
                    return Arc::clone(snapshot);
                }
            }
        }
        let built: Arc<Vec<RouteCandidate>> = Arc::new(
            self.peers
                .iter()
                .map(|entry| {
                    let peer = entry.value();
                    RouteCandidate {
                        node_id: peer.node_id.clone(),
                        endpoint_addr: peer.endpoint_addr.clone(),
                        available_slots: peer.available_slots,
                        max_slots: peer.max_slots,
                        role: peer.role,
                        draining: peer.draining,
                        last_heartbeat_ms: peer.last_heartbeat_ms,
                        labels: peer.labels.clone(),
                        available_quotas: peer.available_quotas.clone(),
                        platform: peer.platform.clone(),
                    }
                })
                .collect(),
        );
        {
            let mut cached = self.route_snapshot.write();
            let stale = match cached.as_ref() {
                Some((cached_version, _)) => *cached_version < version,
                None => true,
            };
            if stale {
                *cached = Some((version, Arc::clone(&built)));
            }
        }
        built
    }

    /// 返回当前在线的 peer 视图（节点可见性）。
    ///
    /// 在线判定复用心跳新鲜度语义：距上次心跳超过 `failure_timeout_ms` 或
    /// 从未收到心跳的节点不出现在结果中。返回值含节点元数据（slots/labels/
    /// platform），是面板与资源核算类第 3 层应用的数据源。
    pub fn peers(&self) -> Vec<PeerInfo> {
        let now_ms = crate::common::epoch_millis();
        self.peers
            .iter()
            .filter(|entry| self.is_online(entry.value().last_heartbeat_ms, now_ms))
            .map(|entry| PeerInfo::from(entry.value()))
            .collect()
    }

    /// 当前在线 peer 数量。
    ///
    /// 与 [`Self::peers`] 同一在线判定，但只计数、不构造 `PeerInfo`；供健康
    /// 探针等只需要数量的调用方使用。
    pub fn peer_count(&self) -> usize {
        let now_ms = crate::common::epoch_millis();
        self.peers
            .iter()
            .filter(|entry| self.is_online(entry.value().last_heartbeat_ms, now_ms))
            .count()
    }

    fn is_online(&self, last_heartbeat_ms: u64, now_ms: u64) -> bool {
        last_heartbeat_ms > 0 && now_ms.saturating_sub(last_heartbeat_ms) <= self.failure_timeout_ms
    }

    /// 一致性哈希的编排候选集：存活且具备编排角色的 peers + 本节点，排序后
    /// 返回。选举候选集在故障检测与 claim 仲裁两处共用，构造规则只此一份。
    fn orchestrator_candidate_ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self
            .peers
            .iter()
            .filter(|e| e.value().role.can_orchestrate())
            .map(|e| e.key().0.clone())
            .collect();
        ids.push(self.node_id.0.clone());
        ids.sort();
        ids
    }

    /// 故障注入：模拟本节点到 `node_id` 的单向网络分区。
    ///
    /// 立即从 peer 视图移除并忽略其后续心跳（直到 [`Self::unblock_peer`]）。
    /// 与真实断连的差异：本节点仍可向其发起直连请求，但心跳/容量视图不可见，
    /// 足以触发失联判定与副本接管。
    #[cfg(any(test, feature = "test-support"))]
    pub fn block_peer(&self, node_id: &NodeId) {
        self.blocked_peers.insert(node_id.clone(), ());
        if self.peers.remove(node_id).is_some() {
            crate::metrics::dec_connected_peers();
            self.bump_peers_version();
        }
        tracing::info!(node = %node_id.0, "fault injection: peer blocked");
    }

    /// 解除 [`Self::block_peer`] 施加的分区，允许再次接收其心跳。
    #[cfg(any(test, feature = "test-support"))]
    pub fn unblock_peer(&self, node_id: &NodeId) {
        self.blocked_peers.remove(node_id);
        tracing::info!(node = %node_id.0, "fault injection: peer unblocked");
    }

    /// 故障注入：在接下来的 `ms` 毫秒内不广播心跳。
    ///
    /// 传 0 立即恢复。用于模拟网络抖动/心跳延迟，观察对端失联判定。
    #[cfg(any(test, feature = "test-support"))]
    pub fn pause_heartbeat_for_ms(&self, ms: u64) {
        let until = crate::common::epoch_millis().saturating_add(ms);
        self.heartbeat_paused_until_ms
            .store(until, Ordering::Relaxed);
        tracing::info!(ms, "fault injection: heartbeat paused");
    }

    /// Remove peers whose last heartbeat exceeds the failure timeout and return their info.
    /// Also decrements the connected_peers gauge for each removed peer.
    pub(crate) fn expire_stale_peers(&self) -> Vec<(NodeId, PeerDetectionView)> {
        let now_ms = crate::common::epoch_millis();
        let timeout_ms = self.failure_timeout_ms;
        let stale: Vec<NodeId> = self
            .peers
            .iter()
            .filter(|ref_multi| {
                let state = ref_multi.value();
                state.last_heartbeat_ms > 0
                    && now_ms.saturating_sub(state.last_heartbeat_ms) > timeout_ms
            })
            .map(|ref_multi| ref_multi.key().clone())
            .collect();
        let mut removed = Vec::new();
        for node_id in &stale {
            // remove_if 复检谓词：collect 与 remove 之间 handle_heartbeat
            // 可能已刷新该 peer，无条件 remove 会把刚复活的健康 peer 瞬时
            // 移出视图（gauge 同步漂移）。
            if let Some((_, state)) = self.peers.remove_if(node_id, |_, state| {
                state.last_heartbeat_ms > 0
                    && now_ms.saturating_sub(state.last_heartbeat_ms) > timeout_ms
            }) {
                crate::metrics::dec_connected_peers();
                removed.push((node_id.clone(), PeerDetectionView::from_state(&state)));
            }
        }
        if !removed.is_empty() {
            self.bump_peers_version();
        }
        removed
    }

    /// 声明本节点接管指定 workflow，返回裁决而非 `()`。
    ///
    /// 裁决语义（退让与接管的区别、哪些结局允许重调度）见
    /// `docs/architecture/failover.md`「退让不是终点」。
    ///
    /// # Errors
    ///
    /// 本地 `WorkflowActor` adopt 失败、租约持久化失败、claim 序列化失败或
    /// 网络广播失败时返回错误。
    pub async fn claim_workflow(&self, workflow_id: &WorkflowId) -> Result<ClaimOutcome> {
        if !self.role.can_orchestrate() {
            tracing::debug!(
                workflow = %workflow_id.0,
                role = %self.role,
                "skipping workflow claim: node role does not orchestrate"
            );
            return Ok(ClaimOutcome::NotOrchestrator);
        }
        let now_ms = crate::common::epoch_millis();
        let now_monotonic = std::time::Instant::now();
        let lease_duration_ms = self.lease_duration_ms;
        let lease = LeaseEntry::new_with_monotonic(
            self.node_id.clone(),
            now_ms,
            now_ms.saturating_add(lease_duration_ms),
            lease_duration_ms,
        );

        // 检查与写入在 DashMap entry 的分片写锁内一次完成（与 handle_claim
        // 同一纪律）。detect 循环（本方法）与网络事件循环（handle_claim）并发：
        // check-then-insert 两步分离时，本方法的无条件 insert 会在窗口内覆盖
        // handle_claim 刚按 (timestamp, node_id) 全序仲裁写入的远端租约——本节点
        // 输掉仲裁却持租约 adopt，形成瞬时双主（第 5 腿可收敛，副作用已重复）。
        // 有效的外来租约一律退让：仲裁统一由调用方 `should_claim_workflow`
        // （一致性哈希）决定，避免两种策略互相矛盾导致脑裂。
        match self.leases.entry(workflow_id.clone()) {
            dashmap::mapref::entry::Entry::Occupied(occupied)
                if occupied.get().is_valid(now_ms, now_monotonic) =>
            {
                if occupied.get().node_id == self.node_id {
                    return Ok(ClaimOutcome::AlreadyOwned);
                }
                tracing::info!(
                    "workflow {} already claimed by {} with valid lease, deferring",
                    workflow_id.0,
                    occupied.get().node_id.0
                );
                return Ok(ClaimOutcome::Deferred);
            }
            dashmap::mapref::entry::Entry::Occupied(mut occupied) => {
                // 租约已过期：以本节点新租约原子替换。
                occupied.insert(lease.clone());
            }
            dashmap::mapref::entry::Entry::Vacant(vacant) => {
                vacant.insert(lease.clone());
            }
        }

        // 先落租约再 adopt：adopt 失败时回滚租约，避免“本地已接管但无租约”
        // 的双主窗口。广播失败不回滚——本地租约已有效，peers 可通过后续
        // 心跳/重试 claim 收敛。持久化失败回滚内存侧写入（比对键匹配，与
        // handle_claim 的补偿语义一致），使重启恢复面与内存面一致。
        if let Err(e) = self.persist_lease(workflow_id, &lease).await {
            self.leases.remove_if(workflow_id, |_, current| {
                current.node_id == lease.node_id && current.claimed_at_ms == lease.claimed_at_ms
            });
            return Err(e);
        }

        if let Err(e) = self.adopt_workflow(workflow_id).await {
            // 只回滚本次写入的租约：adopt 是异步的，期间远端 claim 可能已按
            // (timestamp, node_id) 仲裁覆盖并持久化。无条件 `remove_lease`
            // 会把赢家的租约一起删掉，形成租约真空。
            self.remove_lease_if_owned(workflow_id, &lease).await;
            return Err(e);
        }

        crate::metrics::inc_failover_claims();
        // 本节点已是该工作流的驱动者：副本来源不再指向任何对端。留着会让
        // 下一轮检测把它当作对端的孤儿重复 claim。
        if let Some(origins) = self.replica_origins.as_ref() {
            origins.remove(workflow_id);
        }

        let claim = OrchestratorClaim {
            node_id: self.node_id.clone(),
            workflow_id: workflow_id.clone(),
            timestamp_ms: now_ms,
        };
        if let Err(e) = self.broadcast_claim(&claim).await {
            tracing::warn!(
                workflow = %workflow_id.0,
                error = %e,
                "claim lease persisted locally but broadcast failed; peers will converge via retry"
            );
        }
        Ok(ClaimOutcome::Adopted)
    }

    /// 构造（含签名）并广播一条 `MacOrchestratorClaim`。
    ///
    /// 完整接管（`claim_workflow`）与分区恢复仲裁（`arbitrate_lease_overlaps`）
    /// 共用：两条路径的 claim 都必须经同一签名/封装/广播管线，避免旁路。
    async fn broadcast_claim(&self, claim: &OrchestratorClaim) -> Result<()> {
        let signature = self
            .signing_key
            .as_ref()
            .and_then(|key| {
                crate::common::member_record_mac(key, &Self::claim_signing_payload(claim))
            })
            .map(|mac| mac.to_vec())
            .unwrap_or_default();
        let msg = WireMessage::MacOrchestratorClaim(MacOrchestratorClaim {
            claim: claim.clone(),
            signature,
        });
        let data = crate::common::wire::encode_envelope(msg)?;
        self.network.broadcast(TOPIC_FAILOVER, data).await
    }

    /// 统一收尾 claim 结局：接管成功即重调度该工作流的在途任务，失败记错误日志。
    ///
    /// detect 循环、分区仲裁与待接管重试三处共用。「Adopted → 重调度」与
    /// 「Err → 日志」必须成对出现——漏掉重调度会让接管的工作流停在无人驱动的
    /// 状态——由本方法单点保证。pending_claims 的增删语义因调用方而异，
    /// 由调用方在调用前自行处理。
    ///
    /// 副本落地（占位符 → Ready）是第二个重调度触发点，由
    /// [`Self::retry_pending_claims`] 的 `AlreadyOwned` 分支负责：本方法在
    /// 占位符上调用 reschedule 只会拿到空列表。
    async fn process_claim_outcome(
        &self,
        wf_id: &WorkflowId,
        outcome: Result<ClaimOutcome>,
        context: &'static str,
    ) {
        match outcome {
            Ok(ClaimOutcome::Adopted) => {
                if let Err(e) = self.reschedule_workflow_tasks(wf_id).await {
                    tracing::error!(
                        workflow = %wf_id.0,
                        error = %e,
                        "failed to reschedule tasks after claim adoption"
                    );
                }
                // adopt 只建立 Loading 占位符；对占位符的 reschedule 静默返回
                // 空，而状态副本经 gossip 落地后没有任何再触发点——不保留
                // 重试，孤儿工作流会在接管后永久停摆。占位符期间保留在待
                // 接管表中逐轮重试（claim → AlreadyOwned → reschedule），
                // 直到副本落地（is_placeholder 转假）后自然退出。
                if self
                    .orchestrator
                    .as_ref()
                    .is_some_and(|o| o.is_placeholder(wf_id))
                {
                    self.pending_claims
                        .insert(wf_id.clone(), self.node_id.clone());
                }
            }
            Ok(_) => {}
            Err(e) => {
                tracing::error!(
                    context = context,
                    workflow = %wf_id.0,
                    error = %e,
                    "failed to claim workflow"
                );
            }
        }
    }

    /// 验签后处理远端 claim。
    ///
    /// MAC 覆盖 `(node_id, workflow_id, timestamp_ms)`，密钥为集群共享密钥：
    /// 验证通过即证明发送者持有成员密钥（与数据面同一信任边界）。
    pub async fn handle_signed_claim(&self, signed: &MacOrchestratorClaim) {
        if signed.signature.is_empty() {
            if self.require_signed_records {
                tracing::warn!(
                    workflow = %signed.claim.workflow_id.0,
                    claimant = %signed.claim.node_id.0,
                    "rejecting unsigned claim while signed records are required"
                );
                return;
            }
            self.handle_claim(&signed.claim).await;
            return;
        }
        let Some(key) = self.signing_key.as_ref() else {
            if self.require_signed_records {
                // builder 已在启动期拒绝「要求签名但无密钥」的配置；到达这里
                // 属于未接线的独立构造路径，按不可信处理（fail closed）。
                tracing::warn!(
                    workflow = %signed.claim.workflow_id.0,
                    claimant = %signed.claim.node_id.0,
                    "rejecting claim: signed records required but no key configured"
                );
                return;
            }
            // 开放模式且本节点无密钥：带签名与不带签名同信任级，直接受理。
            self.handle_claim(&signed.claim).await;
            return;
        };
        if !crate::common::verify_member_record_mac(
            key,
            &Self::claim_signing_payload(&signed.claim),
            &signed.signature,
        ) {
            tracing::warn!(
                workflow = %signed.claim.workflow_id.0,
                claimant = %signed.claim.node_id.0,
                "rejecting claim: MAC verification failed"
            );
            return;
        }
        self.handle_claim(&signed.claim).await;
    }

    /// 处理远端节点广播的 workflow claim。
    ///
    /// 远端 claim 会更新本地租约表；如果 claim 不属于本节点，本地会移除该 workflow
    /// 的 active 状态以避免双主推进。
    pub async fn handle_claim(&self, claim: &OrchestratorClaim) {
        let lease_duration_ms = self.lease_duration_ms;
        let now_ms = crate::common::epoch_millis();
        let now_monotonic = std::time::Instant::now();

        // claim 必须来自编排角色；已知 Worker 的 claim 一律拒绝。
        if let Some(peer) = self.peers.get(&claim.node_id) {
            if !peer.role.can_orchestrate() {
                tracing::warn!(
                    workflow = %claim.workflow_id.0,
                    claimant = %claim.node_id.0,
                    role = %peer.role,
                    "rejecting claim from non-orchestrator peer"
                );
                return;
            }
        }
        // 签名模式下，claimant 必须已通过签名心跳建立身份且仍在失败检测窗口内，
        // 防止未知节点凭一个裸 claim 移除本地 active workflow。
        if self.require_signed_records {
            let known = self.peers.get(&claim.node_id).is_some_and(|peer| {
                peer.role.can_orchestrate()
                    && now_ms.saturating_sub(peer.last_heartbeat_ms) <= self.failure_timeout_ms
            });
            if !known {
                tracing::warn!(
                    workflow = %claim.workflow_id.0,
                    claimant = %claim.node_id.0,
                    "rejecting claim from unknown or stale identity"
                );
                return;
            }
        }

        // 时间戳上界校验（第 3 道）：容忍 failure_timeout_ms 的时钟偏移。
        // 越界的具体后果见 `docs/architecture/failover.md`「入站 claim 的四道校验」。
        if claim.timestamp_ms.saturating_sub(now_ms) > self.failure_timeout_ms {
            tracing::warn!(
                workflow = %claim.workflow_id.0,
                claimant = %claim.node_id.0,
                claim_ts = claim.timestamp_ms,
                now_ms,
                "rejecting claim with future timestamp beyond drift tolerance"
            );
            return;
        }

        // 仲裁与写入在 DashMap entry 的分片写锁内一次完成：check-then-insert
        // 两步分离时，并发 claim(ts=200/210) 都可能基于旧租约判胜、后写者胜，
        // 旧 claim 覆盖新 claim，仲裁全序被破坏。胜出时在锁内写入租约，锁外
        // 仅补落盘（持久化失败不回滚内存侧租约，与既有语义一致）。
        // 仲裁规则与四道校验见 `docs/architecture/failover.md`「入站 claim 的四道校验」。
        let lease_to_persist: Option<LeaseEntry> =
            match self.leases.entry(claim.workflow_id.clone()) {
                dashmap::mapref::entry::Entry::Occupied(mut occupied) => {
                    let existing = occupied.get();
                    let supersedes = if existing.is_valid(now_ms, now_monotonic) {
                        claim.timestamp_ms > existing.claimed_at_ms
                            || (claim.timestamp_ms == existing.claimed_at_ms
                                && claim.node_id.0 > existing.node_id.0)
                    } else {
                        true
                    };
                    if supersedes {
                        let lease = Self::claim_lease_entry(claim, lease_duration_ms);
                        occupied.insert(lease.clone());
                        Some(lease)
                    } else {
                        None
                    }
                }
                dashmap::mapref::entry::Entry::Vacant(vacant) => {
                    let lease = Self::claim_lease_entry(claim, lease_duration_ms);
                    vacant.insert(lease.clone());
                    Some(lease)
                }
            };
        let Some(lease) = lease_to_persist else {
            tracing::debug!(
                workflow = %claim.workflow_id.0,
                claimant = %claim.node_id.0,
                claim_ts = claim.timestamp_ms,
                "ignoring stale or older orchestrator claim"
            );
            return;
        };
        // 使用 claimant 的时间戳作为基准，使租期时长在所有节点上一致，不受
        // 时钟偏差 / 网络 latency 影响。单调 deadline 以本节点接收时刻为起点，
        // 避免 NTP 跳变误判。
        if let Err(e) = self.persist_lease(&claim.workflow_id, &lease).await {
            // 持久化失败：撤销本次内存写入（锁外补偿，比对键匹配），使重启
            // 恢复面与内存面一致——否则旧持久化租约在重启后复活，可能与
            // 已接管的新主形成双主窗口。撤销失败（期间又被并发写入覆盖）
            // 保留现值，交由第 5 腿仲裁收敛。
            tracing::error!(
                workflow = %claim.workflow_id.0,
                error = %e,
                "failed to persist claimed lease; rolling back in-memory write"
            );
            self.leases.remove_if(&claim.workflow_id, |_, current| {
                current.node_id == lease.node_id && current.claimed_at_ms == lease.claimed_at_ms
            });
        }

        if claim.node_id != self.node_id {
            if let Err(e) = self.remove_active_workflow(&claim.workflow_id).await {
                tracing::warn!(error = %e, workflow_id = %claim.workflow_id.as_str(), "failover: failed to remove active workflow");
            }
            // 编排层让位之后执行层也必须让位（撤销本地排队任务）；已出队部分
            // 由 `dispatch_permitted` 拦截。见 failover.md「让位」。
            // 先取出句柄再 await：`self.scheduler.lock()` 的临时守卫活到 match
            // 结束，若把 await 放进 match 分支，parking_lot 守卫会跨 await 持有
            // （每个分片都被它锁住，且 future 不再是 Send）。
            let scheduler = self.scheduler.lock().clone();
            let removed = match scheduler {
                Some(scheduler) => scheduler.remove_workflow_tasks(&claim.workflow_id).await,
                None => 0,
            };
            if removed > 0 {
                crate::metrics::inc_failover_relinquished_tasks(removed as u64);
            }
            tracing::info!(
                claimant = %claim.node_id.0,
                workflow = %claim.workflow_id.0,
                cancelled_queued_tasks = removed,
                "relinquished workflow to claimant: removed from local active set and dropped queued tasks"
            );
        }
    }

    /// 由 claim 构造租约条目（handle_claim / 恢复期共用）。
    fn claim_lease_entry(claim: &OrchestratorClaim, lease_duration_ms: u64) -> LeaseEntry {
        LeaseEntry::new_with_monotonic(
            claim.node_id.clone(),
            claim.timestamp_ms,
            claim.timestamp_ms.saturating_add(lease_duration_ms),
            lease_duration_ms,
        )
    }

    pub async fn reschedule_workflow_tasks(&self, workflow_id: &WorkflowId) -> Result<()> {
        let tasks: Vec<crate::common::TaskDefinition> = self
            .workflow
            .call_decode(workflow_methods::RESCHEDULE_INCOMPLETE_TASKS, workflow_id)
            .await?;

        for task_def in &tasks {
            crate::metrics::inc_failover_reschedules();

            // 不再广播合成的 TaskFailed：它没有 attempt fencing，原 owner 仍可能
            // 把它当成真实失败执行重试策略。新 attempt 的 Running/Completed
            // 会以更高 HLC 覆盖旧状态。
            let sched_opt = self.scheduler.lock().clone();
            match sched_opt {
                Some(sched) => match sched.enqueue(task_def.clone()).await {
                    Ok(()) => {
                        self.pending_reschedules.remove(&task_def.id);
                    }
                    Err(e) => {
                        tracing::warn!(
                            "scheduler rejected rescheduled task {}/{}; queued for retry: {}",
                            workflow_id.0,
                            task_def.id.0,
                            e
                        );
                        self.pending_reschedules
                            .insert(task_def.id.clone(), task_def.clone());
                    }
                },
                None => {
                    tracing::warn!(
                        "no scheduler set on FailoverManager; queued rescheduled task {}/{} for retry",
                        workflow_id.0,
                        task_def.id.0
                    );
                    self.pending_reschedules
                        .insert(task_def.id.clone(), task_def.clone());
                }
            }
        }

        Ok(())
    }

    /// 重试上一轮入队失败的重调度任务。
    async fn retry_pending_reschedules(&self) {
        if self.pending_reschedules.is_empty() {
            return;
        }
        let sched_opt = self.scheduler.lock().clone();
        let Some(sched) = sched_opt else {
            return;
        };
        // 先 remove 再 enqueue、失败 reinsert：避免每轮把全部待重试任务
        // （含 payload 字节）整批克隆一份——调度器持续拒绝时该克隆按
        // failover 心跳频率重复放大内存。走 enqueue_batch：失败时 `unconsumed`
        // 原样返还所有权，任务全程零克隆。
        let task_ids: Vec<TaskId> = self
            .pending_reschedules
            .iter()
            .map(|e| e.key().clone())
            .collect();
        for task_id in task_ids {
            let Some((_, task)) = self.pending_reschedules.remove(&task_id) else {
                continue;
            };
            match sched.enqueue_batch(vec![task]).await {
                Ok(()) => {}
                Err(failure) => {
                    tracing::warn!(
                        task = %task_id.0,
                        error = %failure.error,
                        "rescheduled task still rejected; keeping for next retry"
                    );
                    // 单元素批次失败时 unconsumed 必含该任务（批次语义：
                    // 内置队列写入前检查，External 转发如实上报）。
                    if let Some(task) = failure.unconsumed.into_iter().next() {
                        self.pending_reschedules.insert(task_id, task);
                    }
                }
            }
        }
    }

    pub fn failure_timeout_ms(&self) -> u64 {
        self.failure_timeout_ms
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// 返回所有活跃租约（workflow_id, node_id, claimed_at_ms, expires_at_ms）。
    ///
    /// 测试观测用：租约表的生产出口是 `dispatch_permitted` / detect 循环，
    /// 快照仅用于断言租约生命周期。
    #[cfg(test)]
    pub(crate) fn active_leases(&self) -> Vec<(String, String, u64, u64)> {
        self.leases
            .iter()
            .map(|ref_multi| {
                let wf_id = ref_multi.key();
                let lease = ref_multi.value();
                (
                    wf_id.0.clone(),
                    lease.node_id.0.clone(),
                    lease.claimed_at_ms,
                    lease.expires_at_ms,
                )
            })
            .collect()
    }

    /// 待接管工作流快照：`(workflow_id, 原 owner)`。
    #[cfg(test)]
    pub(crate) fn pending_claims_snapshot(&self) -> Vec<(String, String)> {
        self.pending_claims
            .iter()
            .map(|e| (e.key().0.clone(), e.value().0.clone()))
            .collect()
    }

    /// 更新本地节点的容量信息（由工作线程调用，当运行任务数量变化时）。
    pub fn update_local_capacity(&self, available: u32, max: u32) {
        self.local_available_capacity
            .store(available, Ordering::Relaxed);
        self.local_max_capacity.store(max, Ordering::Relaxed);
    }

    /// 启动心跳发送和故障检测循环。
    /// 返回一个取消发送器；发送一个 `true` 会停止两个循环。
    ///
    /// 接收 `Arc<Self>` 以便后台任务持有共享引用。
    pub fn start_background_loops(self: Arc<Self>) -> tokio::sync::watch::Sender<bool> {
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

        // Heartbeat 循环
        let failover_hb = self.clone();
        let mut hb_cancel = cancel_rx.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(
                failover_hb.heartbeat_interval_ms,
            ));
            let mut hb_count: u64 = 0;
            loop {
                tokio::select! {
                    _ = hb_cancel.changed() => break,
                    _ = interval.tick() => {
                        hb_count += 1;
                        if let Err(e) = failover_hb.send_heartbeat().await {
                            tracing::warn!("background heartbeat #{} failed: {}", hb_count, e);
                        }
                    }
                }
            }
        });

        // Failover 检测循环
        let failover_fd = self.clone();
        let mut fd_cancel = cancel_rx.clone();
        let lease_check_interval_secs = failover_fd.lease_expiry_check_interval_secs;
        tokio::spawn(async move {
            let check_interval = failover_fd.failure_timeout_ms / 2;
            let mut interval =
                tokio::time::interval(std::time::Duration::from_millis(check_interval));
            let mut lease_interval =
                tokio::time::interval(std::time::Duration::from_secs(lease_check_interval_secs));
            loop {
                tokio::select! {
                    _ = fd_cancel.changed() => break,
                    _ = interval.tick() => {
                        failover_fd.detect_and_claim_failed_nodes().await;
                    }
                    _ = lease_interval.tick() => {
                        failover_fd.expire_leases().await;
                    }
                }
            }
        });

        cancel_tx
    }

    /// 检测失效 peer 并接管孤儿 workflow（一轮六条腿的编排）。
    ///
    /// 每腿的判据、执行顺序与理由见 `docs/architecture/failover.md`「六条处置腿」。
    ///
    /// 本地约束：
    /// - 先把失联 peer 清出视图，选举候选集只含存活节点，否则孤儿可能被哈希给
    ///   已失联节点；
    /// - 视图清理对所有角色执行（纯 Worker 节点的路由候选也依赖 `peers`，
    ///   失联条目不删会无界累积），接管/选举本身仍按角色门控；
    /// - 单个 workflow 接管或重调度失败只记日志并继续，避免一个损坏状态阻塞
    ///   整批恢复。
    pub async fn detect_and_claim_failed_nodes(&self) {
        let stale = self.expire_stale_peers();
        if !stale.is_empty() {
            tracing::info!(
                removed = stale.len(),
                "expired stale peers before failure detection"
            );
        }
        // 来源表只在副本随工作流一同存在时才有意义：工作流已终态/被淘汰的
        // 条目必须清掉，否则长跑进程里表会随「见过的副本总数」无界增长。
        if let (Some(origins), Some(inventory)) = (
            self.replica_origins.as_ref(),
            self.active_inventory.as_ref(),
        ) {
            if !origins.is_empty() {
                let snapshot = inventory.snapshot();
                origins.retain(|workflow_id, _| snapshot.set.contains(workflow_id));
            }
        }
        if !self.role.can_orchestrate() {
            return;
        }
        let now_ms = crate::common::epoch_millis();
        let timeout_ms = self.failure_timeout_ms();
        let my_id = &self.node_id;
        // 选举候选集合：仅存活且具备编排角色的节点（Worker 永不 claim，
        // 若留在候选集里，孤儿 workflow 可能被哈希给它而无人接管）。
        let candidate_ids = self.orchestrator_candidate_ids();

        // 待检测集合：失联快照 + 当前视图（覆盖边界时序下仍超时的 peer）。
        // 走轻量快照：本循环只读心跳时间与活跃工作流，全量 PeerInfo 的
        // labels/platform/quotas 克隆在此无消费方。
        let mut to_check: Vec<(NodeId, PeerDetectionView)> = stale;
        to_check.extend(self.peers.iter().map(|entry| {
            (
                entry.key().clone(),
                PeerDetectionView::from_state(entry.value()),
            )
        }));

        // 本轮已判死并处置过的节点：探测腿跳过（fail-fast 重插的直提条目
        // 目标仍是这些死节点，再探测无信息增量）。
        let mut failed_nodes: HashSet<NodeId> = HashSet::new();
        for (node_id, info) in &to_check {
            let is_failed = info.last_heartbeat_ms > 0
                && now_ms.saturating_sub(info.last_heartbeat_ms) > timeout_ms;
            if !is_failed {
                continue;
            }

            // 第 2 腿：无论该 peer 是否编排 workflow，都要处置转发到它
            // 身上的在途任务——死亡执行器的 active_workflows 为空，正是旧守卫
            // 让在途任务永久挂起的地方。
            let settled = self.fail_outbound_tasks_to(node_id).await;
            failed_nodes.insert(node_id.clone());

            // 孤儿清单取自 peer 最后一次心跳声明的活跃集。心跳清单之外还有一类
            // 孤儿——工作流在死者两次心跳之间提交，清单里从未出现过它——由
            // 第 6 腿按「副本来源」独立扫描（见 `adopt_orphaned_replicas`）。
            if info.active_workflows.is_empty() {
                // 纯执行器失联：没有孤儿 workflow，第 2 腿已处置完毕。
                if settled > 0 {
                    tracing::warn!(
                        node = %node_id.0,
                        settled,
                        "failed peer was an executor only; settled its in-flight tasks"
                    );
                }
                continue;
            }
            tracing::warn!(
                "detected failed node: {}, orphaned workflows: {:?}",
                node_id.0,
                info.active_workflows
                    .iter()
                    .map(|w| w.0.clone())
                    .collect::<Vec<_>>()
            );

            // 使用 per-workflow 一致性哈希将 claim 均匀分布到
            // 存活节点，而非将所有 workflow 发往
            // ID 最低的单个节点。
            for wf_id in &info.active_workflows {
                if !should_claim_workflow(&wf_id.0, &my_id.0, &candidate_ids) {
                    continue;
                }
                let outcome = self.claim_workflow(wf_id).await;
                // 本节点原本就持有有效租约：已由本地驱动，不能再重调度，
                // 否则会把 Running 任务重置并重复入队。退让同样不是错误，
                // 但需要保留在待接管表中逐轮重试；claim 失败不进表，
                // 由 process_claim_outcome 记录，下一轮检测再试。
                match &outcome {
                    Ok(ClaimOutcome::Adopted | ClaimOutcome::AlreadyOwned) => {
                        self.pending_claims.remove(wf_id);
                    }
                    Ok(outcome) => {
                        tracing::info!(
                            workflow = %wf_id.0,
                            ?outcome,
                            "claim deferred; queued for retry"
                        );
                        self.pending_claims.insert(wf_id.clone(), node_id.clone());
                    }
                    Err(_) => {}
                }
                self.process_claim_outcome(wf_id, outcome, "failure detection")
                    .await;
            }
        }

        // 第 2 腿之二：心跳视图不可判的在途目标走主动探测。
        // 放在逐 peer 扫描之后——已被判失联的 peer 其条目已在上文被清空，
        // 此处只处理"连心跳都没来得及被观测到"的残余目标。
        self.probe_outbound_targets(&failed_nodes).await;

        // 第 3 腿：重试上一轮被退让的接管。入口是本表而不是 peer 视图，
        // 因为触发退让的 peer 当轮已被移出视图（见 `pending_claims` 的文档）。
        self.retry_pending_claims().await;
        // 第 6 腿：心跳清单覆盖不到的孤儿——按「副本来源」扫描（见
        // `adopt_orphaned_replicas`）。它不受"死者是否在视图里"约束。
        self.adopt_orphaned_replicas().await;
        // 第 5 腿：分区恢复收敛——存活 peer 与本节点的活跃工作流重叠时仲裁。
        self.arbitrate_lease_overlaps().await;
        // 第 4 腿：上一轮 scheduler 拒绝的重调度任务。
        self.retry_pending_reschedules().await;
    }

    /// 分区恢复收敛（第 5 腿）：存活 peer 的活跃工作流与本节点租约重叠时仲裁。
    ///
    /// 场景、判据与「重播 claim 时不刷新时间戳」的理由见
    /// `docs/architecture/failover.md`「六条处置腿」第 5 腿。
    async fn arbitrate_lease_overlaps(&self) {
        let now_ms = crate::common::epoch_millis();
        let now_monotonic = std::time::Instant::now();
        let timeout_ms = self.failure_timeout_ms();
        // 快照本节点持有的租约，避免在 DashMap 迭代期间 await。
        let mine: Vec<(WorkflowId, LeaseEntry)> = self
            .leases
            .iter()
            .filter(|e| e.value().node_id == self.node_id)
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        for (wf_id, lease) in mine {
            let overlapped = self.peers.iter().any(|p| {
                p.value().role.can_orchestrate()
                    && now_ms.saturating_sub(p.value().last_heartbeat_ms) <= timeout_ms
                    && p.value().active_workflows.contains(&wf_id)
            });
            if !overlapped {
                continue;
            }
            if lease.is_valid(now_ms, now_monotonic) {
                tracing::warn!(
                    workflow = %wf_id.0,
                    "lease overlap with alive peer detected after partition heal; re-broadcasting claim for arbitration"
                );
                let claim = OrchestratorClaim {
                    node_id: self.node_id.clone(),
                    workflow_id: wf_id.clone(),
                    timestamp_ms: lease.claimed_at_ms,
                };
                if let Err(e) = self.broadcast_claim(&claim).await {
                    tracing::warn!(
                        workflow = %wf_id.0,
                        error = %e,
                        "failed to broadcast overlap arbitration claim"
                    );
                }
            } else {
                // 租约已失效但工作流仍在驱动（expire_leases 续租窗口内）：走完整
                // claim 重置租约并广播，让对端参与仲裁。
                let outcome = self.claim_workflow(&wf_id).await;
                self.process_claim_outcome(&wf_id, outcome, "partition-heal arbitration")
                    .await;
            }
        }
    }

    /// 重试被退让的接管。
    ///
    /// 每轮重新参加一致性哈希选举：失效 peer 已移出候选集，职责可能已经转移到
    /// 本节点。三种结局：接管成功（从表里删除并重调度）、仍退让（保留待下轮）、
    /// 原 owner 复活（从表里删除——工作流不再是孤儿）。
    async fn retry_pending_claims(&self) {
        if self.pending_claims.is_empty() {
            return;
        }
        let now_ms = crate::common::epoch_millis();
        let timeout_ms = self.failure_timeout_ms();
        let candidate_ids = self.orchestrator_candidate_ids();
        let pending: Vec<(WorkflowId, NodeId)> = self
            .pending_claims
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();

        for (wf_id, owner) in pending {
            // owner 既要在超时窗口内，也要仍在驱动该 workflow；仅“活着”不足以
            // 证明孤儿已被接管（重启后尚未恢复状态的 owner 也会发心跳）。
            let owner_alive = self.peers.get(&owner).is_some_and(|s| {
                now_ms.saturating_sub(s.last_heartbeat_ms) <= timeout_ms
                    && s.active_workflows.contains(&wf_id)
            });
            if owner_alive {
                self.pending_claims.remove(&wf_id);
                tracing::info!(
                    workflow = %wf_id.0,
                    owner = %owner.0,
                    "original orchestrator is alive again; dropping pending claim"
                );
                continue;
            }
            if !should_claim_workflow(&wf_id.0, &self.node_id.0, &candidate_ids) {
                continue;
            }
            let outcome = self.claim_workflow(&wf_id).await;
            match &outcome {
                Ok(ClaimOutcome::Adopted) => {
                    self.pending_claims.remove(&wf_id);
                    tracing::info!(
                        workflow = %wf_id.0,
                        "deferred claim succeeded on retry"
                    );
                }
                // 已持有有效租约。占位符仍在：本轮无任务可派发，但**必须保留**
                // 条目——副本落地（APPLY_FULL_STATE）本身不触发重调度。
                Ok(ClaimOutcome::AlreadyOwned) => {
                    let still_loading = self
                        .orchestrator
                        .as_ref()
                        .is_some_and(|o| o.is_placeholder(&wf_id));
                    if still_loading {
                        continue;
                    }
                    // 副本刚落地：接管时的 reschedule 打在占位符上返回空，之后
                    // 没有第二个触发点，这里补一次。restore 已把槽内任务全部
                    // reset 为 Pending，不会重置并重复执行在途任务。
                    if let Err(e) = self.reschedule_workflow_tasks(&wf_id).await {
                        tracing::error!(
                            workflow = %wf_id.0,
                            error = %e,
                            "failed to reschedule tasks after state copy landed"
                        );
                    }
                    self.pending_claims.remove(&wf_id);
                    continue;
                }
                // 仍退让：租约尚未到期，保留待下轮。
                Ok(_) => {}
                Err(_) => {}
            }
            self.process_claim_outcome(&wf_id, outcome, "pending claim retry")
                .await;
        }
    }

    /// 接管「心跳清单从未包含」的孤儿：判据是状态副本来源（第 6 腿）。
    ///
    /// 覆盖的两类缺口、不按一致性哈希筛选的理由与重复执行边界见
    /// `docs/architecture/failover.md`「六条处置腿」第 6 腿。
    async fn adopt_orphaned_replicas(&self) {
        let Some(origins) = self.replica_origins.as_ref() else {
            return;
        };
        if origins.is_empty() {
            return;
        }
        let now_ms = crate::common::epoch_millis();
        let timeout_ms = self.failure_timeout_ms();
        let live: HashSet<NodeId> = self
            .peers
            .iter()
            .filter(|entry| {
                entry.value().role.can_orchestrate()
                    && now_ms.saturating_sub(entry.value().last_heartbeat_ms) <= timeout_ms
            })
            .map(|entry| entry.key().clone())
            .collect();
        let orphaned: Vec<WorkflowId> = origins
            .iter()
            .filter(|entry| !live.contains(entry.value()))
            .map(|entry| entry.key().clone())
            .collect();
        for wf_id in orphaned {
            let outcome = self.claim_workflow(&wf_id).await;
            self.process_claim_outcome(&wf_id, outcome, "orphaned replica")
                .await;
        }
    }

    /// 入站心跳的身份与信任校验，顺序为成员白名单 → 签名有效性 →
    /// 时间戳新鲜度，任一失败即拒绝并 warn。
    ///
    /// 各项覆盖面、开放模式例外与时间戳双向容差的理由见
    /// `docs/guide/deployment.md`「信任与生产模式」。
    fn verify_heartbeat(&self, hb: &NodeHeartbeat) -> bool {
        // 开放模式（无白名单、不要求签名）：心跳只用于容量视图，全部放行。
        if self.allowed_node_ids.is_empty() && !self.require_signed_records {
            return true;
        }
        // 成员校验按节点 id（共享密钥之外的软边界：误配置的节点名一目了然，
        // 且不依赖传输层身份形态）。
        if !self.allowed_node_ids.is_empty()
            && !self
                .allowed_node_ids
                .iter()
                .any(|a| a == hb.node_id.as_str())
        {
            tracing::warn!(node = %hb.node_id.0, "heartbeat rejected: node not in allowlist");
            return false;
        }
        if !self.require_signed_records {
            return true;
        }
        // 时间戳新鲜度校验：容差取 failure_timeout_ms，且必须双向。
        // 两侧容差的理由见 `docs/guide/deployment.md`「信任与生产模式」。
        let now_ms = crate::common::epoch_millis();
        let skew_ms = now_ms.abs_diff(hb.timestamp_ms);
        if skew_ms > self.failure_timeout_ms {
            tracing::warn!(
                node = %hb.node_id.0,
                ts = hb.timestamp_ms,
                skew_ms = skew_ms,
                "heartbeat rejected: sender timestamp outside failure_timeout window (replay?)"
            );
            return false;
        }
        let Some(sig_bytes) = &hb.signature else {
            tracing::warn!(node = %hb.node_id.0, "heartbeat rejected: unsigned while require_signed_records is on");
            return false;
        };
        let Some(key) = self.signing_key.as_ref() else {
            tracing::warn!(
                node = %hb.node_id.0,
                "heartbeat rejected: signed records required but no key configured"
            );
            return false;
        };
        let payload = match Self::signing_payload(hb) {
            Ok(payload) => payload,
            Err(e) => {
                tracing::warn!(
                    node = %hb.node_id.0,
                    error = %e,
                    "heartbeat rejected: failed to serialize signing payload"
                );
                return false;
            }
        };
        if crate::common::verify_member_record_mac(key, &payload, sig_bytes) {
            true
        } else {
            tracing::warn!(node = %hb.node_id.0, "heartbeat rejected: MAC verification failed");
            false
        }
    }

    /// 处理远端心跳并更新 peer 视图。
    ///
    /// `last_heartbeat_ms` 记录**接收方本地时钟**的接收时刻而非发送方
    /// `timestamp_ms`：故障检测窗口由接收方度量，若使用发送方时钟，
    /// 跨节点时钟偏差会直接侵蚀/放大检测窗口（偏差大时误判失联或漏判）。
    pub fn handle_heartbeat(&self, hb: &NodeHeartbeat) {
        if hb.node_id != self.node_id && !self.verify_heartbeat(hb) {
            return;
        }
        #[cfg(any(test, feature = "test-support"))]
        if hb.node_id != self.node_id && self.blocked_peers.contains_key(&hb.node_id) {
            tracing::debug!(
                node = %hb.node_id.0,
                "ignoring heartbeat from blocked peer (fault injection)"
            );
            return;
        }
        if hb.node_id != self.node_id {
            tracing::debug!(
                "received heartbeat from {} with {} active workflows",
                hb.node_id.0,
                hb.active_workflows.len()
            );
            let is_new = !self.peers.contains_key(&hb.node_id);
            let received_at_ms = crate::common::epoch_millis();
            let mut peer = self.peers.entry(hb.node_id.clone()).or_insert(PeerState {
                node_id: hb.node_id.clone(),
                last_heartbeat_ms: 0,
                active_workflows: HashSet::new(),
                inventory_version: 0,
                available_slots: 0,
                max_slots: 0,
                endpoint_addr: None,
                labels: BTreeMap::new(),
                platform: None,
                available_quotas: BTreeMap::new(),
                role: crate::common::NodeRole::default(),
                draining: false,
            });
            peer.last_heartbeat_ms = received_at_ms;
            // 增量同步：代际相同说明本拍没带清单（或重发同一代），保留缓存；
            // 代际不同则本拍携带该代完整清单（空清单 = 对端确实没有活跃
            // 工作流；代际回退 = 对端重启，首拍必为全量）。
            if hb.inventory_version != peer.inventory_version {
                peer.active_workflows = hb.active_workflows.iter().cloned().collect();
                peer.inventory_version = hb.inventory_version;
            }
            peer.available_slots = hb.available_slots;
            peer.max_slots = hb.max_slots;
            peer.endpoint_addr = hb.endpoint_addr.clone();
            peer.available_quotas = hb.available_quotas.clone();
            peer.role = hb.role;
            peer.draining = hb.draining;
            // 入站标签与发送侧同限：超限整体置空，防止恶意 peer 用超大标签集
            // 经 PeerState 常驻与 peers() 输出放大带宽。
            peer.labels = if crate::common::model::node_labels_within_limit(&hb.labels) {
                hb.labels.clone()
            } else {
                tracing::warn!(
                    node = %hb.node_id.0,
                    "heartbeat labels exceed {} bytes; ignoring them",
                    crate::common::model::NODE_LABELS_MAX_BYTES
                );
                BTreeMap::new()
            };
            peer.platform = hb.platform.clone();
            if is_new {
                crate::metrics::inc_connected_peers();
            }
            // 每条心跳都必须使候选快照失效：`last_heartbeat_ms` 参与
            // `is_eligible` 的 TTL 判活（`now - last_heartbeat <= failure_timeout`），
            // 保活心跳若不 bump 版本，快照里会残留过期时间戳——空闲期（无容量/
            // 成员变更）超过 ttl 后该 peer 被路由永久判死，新提交只能 defer 到
            // 饥饿失败。无条件的 bump 代价是每心跳一次 O(N) 快照重建，在目标
            // 集群规模（≤ 百节点）下可忽略。
            self.bump_peers_version();
        }
    }

    pub async fn expire_leases(&self) {
        let now_ms = crate::common::epoch_millis();
        let now_monotonic = std::time::Instant::now();
        // 共享清单快照直接用于成员判断，避免每秒把全量 ID 再复制成 HashSet。
        let inventory_snapshot: Option<Arc<ActiveInventorySnapshot>> =
            self.active_inventory.as_ref().map(|inv| inv.snapshot());
        let fallback_active: Option<HashSet<WorkflowId>> = if inventory_snapshot.is_none() {
            match self.active_workflow_ids().await {
                Ok(ids) => Some(ids.into_iter().collect()),
                Err(e) => {
                    tracing::warn!(error = %e, "failover: failed to get active workflow ids");
                    return;
                }
            }
        } else {
            None
        };
        let is_active = |workflow_id: &WorkflowId| match (
            inventory_snapshot.as_ref(),
            fallback_active.as_ref(),
        ) {
            (Some(snapshot), _) => snapshot.set.contains(workflow_id),
            (_, Some(set)) => set.contains(workflow_id),
            _ => false,
        };

        // 两类结局：本节点活跃工作流续租，其余过期条目移除。续租为何不走
        // 重选路径、为何不刷新 claimed_at_ms，见 `docs/architecture/failover.md`
        // 「租约续期」。
        let mut lapsed_own_active: Vec<WorkflowId> = Vec::new();
        let mut expired: Vec<WorkflowId> = Vec::new();
        for entry in self.leases.iter() {
            let (wf_id, lease) = (entry.key(), entry.value());
            if lease.is_valid(now_ms, now_monotonic) {
                continue;
            }
            if lease.node_id == self.node_id && is_active(wf_id) {
                lapsed_own_active.push(wf_id.clone());
            } else {
                expired.push(wf_id.clone());
            }
        }

        for wf_id in &expired {
            self.leases.remove(wf_id);
        }
        // 过期租约与续租各自合并为一次写事务：逐 key 提交在 `Sync` 模式下是
        // 每租约一次 fsync，活跃工作流规模上千时这条周期路径会持续占用
        // LMDB 写锁与磁盘。
        if let Some(ref store) = self.store {
            if !expired.is_empty() {
                let keys: Vec<String> = expired.iter().map(lease_store_key).collect();
                let store = store.clone();
                // 周期路径的同步 LMDB 写经 spawn_blocking（理由同 persist_lease）。
                let delete_result =
                    match tokio::task::spawn_blocking(move || store.delete_batch(&keys)).await {
                        Ok(inner) => inner,
                        Err(e) => Err(crate::common::ActantError::Storage(format!(
                            "lease expire task panicked: {e}"
                        ))),
                    };
                if let Err(e) = delete_result {
                    tracing::warn!(
                        count = expired.len(),
                        error = %e,
                        "failed to delete expired leases"
                    );
                }
            }
        }

        let mut renewed_batch: Vec<(String, Vec<u8>)> = Vec::with_capacity(lapsed_own_active.len());
        for wf_id in &lapsed_own_active {
            // 续租在 entry 分片写锁内复检「仍为本节点持有」：判陈旧与写入
            // 分离时，并发的远端 claim（handle_claim）可能刚覆盖租约，无条件
            // 续租会把租约改写回本节点——远端新主与本节点双双驱动（双主）。
            // 续租只延长 expires_at_ms 与单调 deadline，保持 claimed_at_ms
            // 不变：分区愈合仲裁（handle_claim）按 (claimed_at_ms, node_id)
            // 全序裁定归属，续租式刷新会让两侧比较失去稳定基准。
            let renewed = match self.leases.entry(wf_id.clone()) {
                dashmap::mapref::entry::Entry::Occupied(mut occupied) => {
                    let current = occupied.get();
                    if current.node_id != self.node_id {
                        tracing::info!(
                            workflow = %wf_id.0,
                            owner = %current.node_id.0,
                            "skipping renewal: lease was taken over by remote claim"
                        );
                        None
                    } else {
                        let renewed = LeaseEntry::new_with_monotonic(
                            self.node_id.clone(),
                            current.claimed_at_ms,
                            now_ms.saturating_add(self.lease_duration_ms),
                            self.lease_duration_ms,
                        );
                        occupied.insert(renewed.clone());
                        Some(renewed)
                    }
                }
                dashmap::mapref::entry::Entry::Vacant(_) => None,
            };
            let Some(renewed) = renewed else {
                continue;
            };
            match encode_lease(&renewed) {
                Ok(data) => renewed_batch.push((lease_store_key(wf_id), data)),
                Err(e) => tracing::warn!(
                    workflow = %wf_id.0,
                    error = %e,
                    "failed to encode renewed lease"
                ),
            }
            tracing::debug!(
                workflow = %wf_id.0,
                "renewed lapsed lease for active workflow owned by this node"
            );
        }
        // 持久化失败只让存储中的租约停在旧到期时间：本进程内仍按新 deadline
        // 有效（不会在本轮后立刻重试续租），崩溃重启后该租约可能被提前接管，
        // 由 claim 通知（本节点收到即让位）与 lease_duration > failure_timeout
        // 的配置约束兜底。
        if let Some(ref store) = self.store {
            if !renewed_batch.is_empty() {
                let store = store.clone();
                let renew_result = match tokio::task::spawn_blocking(move || {
                    store.put_batch(&renewed_batch)
                })
                .await
                {
                    Ok(inner) => inner,
                    Err(e) => Err(crate::common::ActantError::Storage(format!(
                        "lease renew task panicked: {e}"
                    ))),
                };
                if let Err(e) = renew_result {
                    tracing::warn!(
                        count = lapsed_own_active.len(),
                        error = %e,
                        "failed to persist renewed leases"
                    );
                }
            }
        }
    }

    /// 仅当内存租约仍属于 `lease` 时删除（内存 + 持久化）。
    ///
    /// adopt 失败回滚与持久化失败回滚共用：并发 claim 可能已覆盖条目，
    /// 比对 owner + claimed_at 后才允许删除。
    async fn remove_lease_if_owned(&self, wf_id: &WorkflowId, lease: &LeaseEntry) {
        let removed = self
            .leases
            .remove_if(wf_id, |_, current| {
                current.node_id == lease.node_id && current.claimed_at_ms == lease.claimed_at_ms
            })
            .is_some();
        if removed {
            self.delete_persisted_lease(wf_id).await;
        }
    }

    /// 同步写经 spawn_blocking（理由同 [`Self::persist_lease`]）。
    async fn delete_persisted_lease(&self, wf_id: &WorkflowId) {
        if let Some(ref store) = self.store {
            let store = store.clone();
            let key = lease_store_key(wf_id);
            let delete_result = match tokio::task::spawn_blocking(move || store.delete(&key)).await
            {
                Ok(inner) => inner,
                Err(e) => Err(crate::common::ActantError::Storage(format!(
                    "lease delete task panicked: {e}"
                ))),
            };
            if let Err(e) = delete_result {
                tracing::warn!(
                    "failed to delete expired lease for workflow {}: {}",
                    wf_id.0,
                    e
                );
            }
        }
    }

    /// 同步 LMDB 写经 spawn_blocking：`Sync` 模式下 commit 含 fsync（~3ms），
    /// 直接在 async 上下文执行会把 tokio worker 整个停在磁盘 IO 上——本节点
    /// 的 handle_claim 位于网络消息接收路径，阻塞会拖慢心跳/claim 处理。
    async fn persist_lease(&self, workflow_id: &WorkflowId, lease: &LeaseEntry) -> Result<()> {
        if let Some(ref store) = self.store {
            let store = store.clone();
            let key = lease_store_key(workflow_id);
            let data = encode_lease(lease)?;
            tokio::task::spawn_blocking(move || store.put(&key, &data))
                .await
                .map_err(|e| {
                    crate::common::ActantError::Storage(format!("lease persist task panicked: {e}"))
                })??;
        }
        Ok(())
    }

    /// 启动期一次性同步扫描 + 过期清理：在 `with_config`（同步构造）内调用，
    /// 属已接受的启动路径阻塞（与 identity.key 同口径）；运行期租约写全部
    /// 走 [`Self::persist_lease`] / [`Self::delete_persisted_lease`] 的
    /// spawn_blocking 通道。
    fn recover_leases_from_store(&self) {
        if let Some(ref store) = self.store {
            let entries = match store.scan_prefix(STORE_KEY_LEASE) {
                Ok(e) => e,
                Err(e) => {
                    tracing::error!("failed to scan leases from store: {}", e);
                    return;
                }
            };
            let now_ms = crate::common::epoch_millis();
            // 启动期一次性清理的失效条目合并删除：逐 key 提交在 `Sync` 模式下
            // 会让重启延迟随历史租约数量线性增长。
            let mut stale_keys: Vec<String> = Vec::new();
            for (key, data) in entries {
                let wf_id_str = key.strip_prefix(STORE_KEY_LEASE).unwrap_or(&key);
                let wf_id = WorkflowId(wf_id_str.to_string());
                match rkyv::from_bytes::<PersistedLease, rkyv::rancor::Error>(&data) {
                    Ok(persisted) => {
                        // 恢复期消毒：claimed_at 超前本地时钟超过 failure_timeout
                        // 的租约（历史未来时间戳 claim 的残留或数据损坏）不恢复
                        // ——墙钟恢复无单调基线，未来租约重启后"永久有效"，任何
                        // 正常 claim 都无法胜出。删除而非保留，让接管重新仲裁。
                        if persisted.claimed_at_ms.saturating_sub(now_ms) > self.failure_timeout_ms
                        {
                            tracing::warn!(
                                workflow = %wf_id_str,
                                claimed_at_ms = persisted.claimed_at_ms,
                                now_ms,
                                "discarding future-dated lease from store beyond drift tolerance"
                            );
                            stale_keys.push(key);
                        } else if now_ms < persisted.expires_at_ms {
                            // 从持久化恢复的租约无单调基线，回退墙钟比较。
                            self.leases.insert(
                                wf_id,
                                LeaseEntry::restored(
                                    persisted.node_id,
                                    persisted.claimed_at_ms,
                                    persisted.expires_at_ms,
                                ),
                            );
                        } else {
                            stale_keys.push(key);
                        }
                    }
                    Err(e) => {
                        tracing::warn!("corrupt lease entry {}: {:?}", wf_id_str, e);
                        stale_keys.push(key);
                    }
                }
            }
            if let Err(e) = store.delete_batch(&stale_keys) {
                tracing::warn!(
                    count = stale_keys.len(),
                    error = %e,
                    "failed to delete stale leases during recovery"
                );
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/workflow/failover.rs"]
mod tests;
