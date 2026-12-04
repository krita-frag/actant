//! 网络传输抽象与 iroh 实现。
//!
//! 作为 Runtime 的 Network 盒。
//!
//! 公开内容：
//! - `Discovery` trait 与内置发现策略（none / local / dns）。
//! - `Transport` trait：网络传输抽象，便于测试与替换实现。
//! - `NetworkManager`：基于 iroh 的 `Transport` 实现，提供 gossip、直连请求-响应、
//!   peer 发现等能力。
//! - `DirectRequest` / `DirectResponse`：直连请求-响应协议消息。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use iroh::endpoint::{presets::Preset, Builder, Connection, RecvStream, SendStream};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointAddr, EndpointId, KeyParsingError, TransportAddr};
use iroh_gossip::api::{Event, GossipSender};
use iroh_gossip::{Gossip, TopicId};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Mutex, RwLock};

use crate::common::discovery_mode;
use crate::common::model::{BlobHash, NodeId, TaskId, TaskOutcome, WorkflowId};
use crate::common::{ActantError, NetworkConfig};
use crate::runtime::blobs::{BlobFetch, BlobStore};

/// 直连请求帧读取超时：许可在读取期间持有，停滞流（慢速流 DoS）必须在
/// 该时限内被切断并释放许可。合法请求的最长帧传输远小于此。
const DIRECT_REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// `Transport::listen_addresses()` 的结构化结果。
#[derive(Debug, Clone)]
pub struct ListenAddresses {
    pub endpoint_id: String,
    pub relay_url: Option<String>,
    pub direct_addrs: Vec<String>,
    pub endpoint_addr: String,
}

#[derive(Debug, Clone)]
pub struct PeerId(pub String);

/// Gossip 广播消息。
#[derive(Debug, Clone)]
pub struct NetworkMessage {
    pub topic: String,
    pub data: Vec<u8>,
}

/// 直连应答的写回端。
///
/// 直连请求的**接收方**必须把 [`DirectResponse`] 写回请求发起方，而写回方式
/// 由传输实现决定：iroh 用请求携带的 `SendStream`，内存总线用 oneshot，消息
/// 队列用 reply-to 主题。框架只经 [`DirectResponseChannel`] 使用它，因此传输
/// 实现不必让出任何私有类型——把自有写回逻辑包成 `ResponseSink` 即可。
///
/// 这是第三方 fabric 实现直连请求-响应（跨节点任务分发与结果回传）的唯一
/// 入口：框架从不构造 channel，只消费传输实现放进
/// [`NetworkEvent::DirectRequest`] 的那一个。
#[async_trait::async_trait]
pub trait ResponseSink: Send + Sync + 'static {
    /// 发送响应并关闭写回通道。
    ///
    /// # Errors
    ///
    /// 底层写回失败（连接断开、对端已关闭、序列化失败）时返回错误。
    async fn send(self: Box<Self>, response: DirectResponse) -> crate::common::Result<()>;
}

/// 直连请求-响应通道的不透明句柄。
pub struct DirectResponseChannel(Option<Box<dyn ResponseSink>>);

impl std::fmt::Debug for DirectResponseChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = if self.0.is_some() {
            "pending"
        } else {
            "consumed"
        };
        f.debug_tuple("DirectResponseChannel")
            .field(&state)
            .finish()
    }
}

impl DirectResponseChannel {
    /// 由传输实现构造：把自有写回方式包成 channel，随
    /// [`NetworkEvent::DirectRequest`] 交给运行时。
    ///
    /// 运行时在请求处理完成后调用 [`Self::send_response`]，写回动作完全落在
    /// `sink` 上，与具体传输无关。
    pub fn from_sink<S: ResponseSink>(sink: S) -> Self {
        Self(Some(Box::new(sink)))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn test_stub() -> Self {
        Self(None)
    }

    /// 发送响应并关闭通道。
    ///
    /// 写回动作完全落在 `sink` 上，与具体传输无关。事件循环在丢弃
    /// DirectRequest 时也经它回送 `DirectResponse::Error`，避免调用方永久阻塞。
    ///
    /// # Errors
    ///
    /// 通道已被消费或底层写回失败时返回错误。
    pub async fn send_response(self, response: DirectResponse) -> crate::common::Result<()> {
        let Some(sink) = self.0 else {
            return Err(ActantError::Network(
                "direct response channel already consumed".into(),
            ));
        };
        sink.send(response).await
    }

    /// 便捷方法：发送一个 `DirectResponse::Error` 响应。
    ///
    /// 当无法处理或投递 DirectRequest 时调用，确保对端能收到明确错误而非
    /// 永久阻塞。错误发送失败时仅记录日志——此时对端只能依赖自身超时。
    pub async fn send_error(self, message: impl Into<String>) {
        let msg = message.into();
        // 写回腿加界：对端停滞（不读流）时底层 `write_all` 会挂到 QUIC idle
        // timeout（30s 级），把串行的直连事件路由循环整队拖住——单 peer 停滞
        // 拖慢全节点直连面。回错腿限时 5s（远小于对端 direct_request_timeout
        // 的 30s，健康 peer 一次小写入远快于此），超时放弃写入交对端自身超时。
        let send = self.send_response(DirectResponse::Error {
            message: msg.clone(),
        });
        if let Err(e) = tokio::time::timeout(DIRECT_ERROR_WRITE_TIMEOUT, send).await {
            tracing::warn!(
                error = %e,
                message = %msg,
                "DirectResponse::Error write timed out; caller must rely on its own timeout",
            );
        }
    }
}

/// iroh 的直连应答写回端：把响应写进请求携带的 `SendStream` 并关闭流。
struct IrohResponseSink(SendStream);

#[async_trait::async_trait]
impl ResponseSink for IrohResponseSink {
    async fn send(self: Box<Self>, response: DirectResponse) -> crate::common::Result<()> {
        let mut send = self.0;
        let response_bytes = postcard::to_allocvec(&response)
            .map_err(|e| ActantError::Serialization(e.to_string()))?;
        write_length_prefixed(&mut send, &response_bytes).await?;
        send.finish()
            .map_err(|e| ActantError::Network(format!("finish response stream: {e}")))?;
        Ok(())
    }
}

/// 网络传输的抽象（整层通信端口，不是单一传输原语）。
///
/// Runtime 其他部分只依赖此 trait，不直接依赖 iroh：gossip 主题广播、直连
/// request/response、可连接地址、peer 发现与 blob 原语都在同一处，换 fabric
/// 不需要改内核。实现方义务见 `docs/architecture/framework-contract.md`
/// 「整层通信替换」一节；进程内实现见 `test_support::MemoryFabricHub`。
#[async_trait::async_trait]
pub trait Transport: Send + Sync + 'static {
    /// 返回本 Actant 节点 ID。
    fn node_id(&self) -> &NodeId;
    /// 返回底层传输 peer ID（iroh endpoint id 字符串）。
    fn local_peer_id(&self) -> &str;
    /// 向已订阅的 gossip topic 广播字节消息。
    ///
    /// # Errors
    ///
    /// 如果 topic 未订阅或底层 gossip 发送失败，返回错误。
    async fn broadcast(&self, topic: &str, data: Vec<u8>) -> crate::common::Result<()>;
    /// 订阅 gossip topic 并把后续消息转发为 [`NetworkEvent`]。
    ///
    /// # Errors
    ///
    /// 如果底层传输无法订阅 topic，返回错误。
    async fn subscribe(&self, topic: &str) -> crate::common::Result<()>;
    /// 把一条事件**投递给本节点自己**，如同它刚从网络收到。
    ///
    /// 存在的原因：gossip `broadcast` 只投递给邻居，**不发回发送者**。需要
    /// "本节点也处理这条广播"时（工作流 deadline 到期的取消广播，见
    /// `Orchestrator::start_time_watcher`），必须显式自投递，否则同一份
    /// 语义在本地与远端表现不一致（远端节点取消、本地节点继续跑）。
    ///
    /// 返回 `false` 表示未能投递（事件通道已满或已关闭）。默认实现为
    /// no-op 并返回 `false`：测试替身与无事件循环的传输无需实现。
    fn inject_local_event(&self, _event: NetworkEvent) -> bool {
        false
    }
    /// 接收下一条网络事件。
    async fn recv_event(&self) -> Option<NetworkEvent>;
    /// 通过 endpoint address 建立直连，并把 peer 加入已有 gossip topic。
    ///
    /// # Errors
    ///
    /// 如果地址解析或连接失败，返回错误。
    async fn dial(&self, addr: &str) -> crate::common::Result<()>;
    /// 将已知 peer id 加入所有已订阅 gossip topic。
    ///
    /// # Errors
    ///
    /// 如果 peer id 格式无效，返回错误。
    async fn add_gossip_peer(&self, peer_id: &str) -> crate::common::Result<()>;
    /// 返回当前节点可被其他节点连接的地址信息。
    ///
    /// # Errors
    ///
    /// 如果 endpoint address 无法序列化，返回错误。
    fn listen_addresses(&self) -> crate::common::Result<ListenAddresses>;
    /// 发送一次直连 request 并等待 response。
    ///
    /// # Errors
    ///
    /// 如果连接、写入、读取、反序列化或超时失败，返回错误。
    async fn send_direct_request(
        &self,
        peer_id_str: &str,
        request: &DirectRequest,
    ) -> crate::common::Result<DirectResponse>;
    /// 返回当前 gossip 视图中仍连接的 peer。
    async fn discover_peers(&self) -> crate::common::Result<Vec<PeerId>>;
    /// 关闭传输并释放底层 endpoint。
    async fn shutdown(&self) -> crate::common::Result<()>;

    // ── blob 原语 ──
    // 默认未启用（返回 Config 错误 / None）：由 `NetworkManager::connect`
    // 携带 blob 句柄的内置实现覆盖（`RuntimeBuilder` 在设置 data_dir 时装配）；
    // 测试 mock 等其他实现无需实现。

    /// blob 存储句柄；未启用 blob 原语的传输返回 `None`。
    ///
    /// 仅供需要**本地** blob 目录的调用方（绑定层的 `Ref` 落盘、恢复期本地
    /// 命中）使用。判断「能否承载大结果」请用 [`Self::supports_blobs`]——把
    /// 能力等同于「有没有 fs 存储」会把纯内存 fabric 误判为不支持。
    fn blobs(&self) -> Option<&Arc<BlobStore>> {
        None
    }

    /// 是否支持内容寻址的 blob 通道（`blob_store` + `blob_fetch`）。
    ///
    /// 默认按 [`Self::blobs`] 是否有本地存储推断；内存 fabric 等**有 blob 通道
    /// 但没有 fs 存储**的实现应覆盖为 `true`。结算路径用它决定大结果是换成
    /// 引用还是判失败，因此覆盖时必须真的实现 `blob_store` / `blob_fetch`。
    fn supports_blobs(&self) -> bool {
        self.blobs().is_some()
    }

    /// 将数据写入本地 blob 存储，返回内容寻址 hash。
    ///
    /// # Errors
    ///
    /// 未启用 blob 原语或存储写入失败时返回错误。
    async fn blob_store(&self, _data: Vec<u8>) -> crate::common::Result<BlobHash> {
        Err(ActantError::Config(
            "blob store not enabled on this transport".into(),
        ))
    }

    /// 从指定节点流式拉取 blob，返回逐块（已校验）读取句柄。
    ///
    /// # Errors
    ///
    /// 未启用 blob 原语、节点不可达或 hash 不存在时返回错误。
    async fn blob_fetch(
        &self,
        _node: &NodeId,
        _hash: BlobHash,
    ) -> crate::common::Result<BlobFetch> {
        Err(ActantError::Config(
            "blob fetch not enabled on this transport".into(),
        ))
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub enum NetworkEvent {
    Message(NetworkMessage),
    PeerConnected {
        peer_id: String,
    },
    PeerDisconnected {
        peer_id: String,
    },
    DirectRequest {
        peer_id: String,
        request: Box<DirectRequest>,
        channel: DirectResponseChannel,
    },
}

/// 在 iroh endpoint 上配置 peer 发现的 trait。
///
/// 实现接收一个最小配置的 iroh `Builder`（已设置 crypto provider），
/// 返回应用了发现机制的 builder。
pub(crate) trait Discovery: std::fmt::Debug + Send + Sync + 'static {
    /// 将此发现机制应用到 iroh endpoint builder。
    fn apply(&self, builder: Builder) -> Builder;
}

/// 无自动发现。
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct NoDiscovery;

impl Discovery for NoDiscovery {
    #[tracing::instrument(name = "discovery.none", level = "debug", skip_all)]
    fn apply(&self, builder: Builder) -> Builder {
        iroh::endpoint::presets::Minimal.apply(builder)
    }
}

/// 本地发现（iroh n0 接入点预设：N0 relay / DNS 发现；`discovery_mode="local"`）。
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LocalDiscovery;

impl Discovery for LocalDiscovery {
    #[tracing::instrument(name = "discovery.local", level = "debug", skip_all)]
    fn apply(&self, builder: Builder) -> Builder {
        iroh::endpoint::presets::N0.apply(builder)
    }
}

/// DNS endpoint 发现策略。
///
/// 启用 iroh 的 `DnsAddressLookup` + `PkarrPublisher`，禁用 relay。
/// 适合 K8s Headless Service 或自建 DNS 场景：节点通过 DNS TXT 记录
/// `_iroh.<z32-endpoint-id>.<origin_domain>` 互相发现。
///
/// 若 `dns_origin_domain` 为空，使用 n0 默认域 `iroh.link`。
#[derive(Debug, Clone, Default)]
pub(crate) struct DnsDiscovery {
    /// 自定义 DNS 起源域。空表示使用 n0 默认域。
    pub origin_domain: String,
}

impl Discovery for DnsDiscovery {
    #[tracing::instrument(name = "discovery.dns", level = "debug", skip_all, fields(origin = %self.origin_domain))]
    fn apply(&self, builder: Builder) -> Builder {
        let mut builder = iroh::endpoint::presets::Minimal.apply(builder);
        let lookup = if self.origin_domain.is_empty() {
            iroh::address_lookup::DnsAddressLookup::n0_dns()
        } else {
            iroh::address_lookup::DnsAddressLookup::builder(self.origin_domain.clone())
        };
        // 自定义起源域只影响查询；iroh 的 PkarrPublisher 只能发布到 pkarr
        // relay，无法写入自建 DNS。此时不向 n0 发布，避免把端点信息泄漏到
        // 与查询域无关的公共 relay；自建 DNS 的 TXT 记录由运维侧维护。
        if self.origin_domain.is_empty() {
            builder = builder.address_lookup(iroh::address_lookup::PkarrPublisher::n0_dns());
        }
        builder
            .address_lookup(lookup)
            .relay_mode(iroh::RelayMode::Disabled)
    }
}

/// 装箱的类型擦除发现策略。
#[derive(Debug, Clone)]
pub(crate) struct BoxedDiscovery(Arc<dyn Discovery>);

impl BoxedDiscovery {
    pub fn new<D: Discovery>(discovery: D) -> Self {
        Self(Arc::new(discovery))
    }
}

impl Discovery for BoxedDiscovery {
    fn apply(&self, builder: Builder) -> Builder {
        self.0.apply(builder)
    }
}

/// 从字符串名创建发现策略。
///
/// `dns` 模式下 `config.dns_origin_domain` 非空时使用自定义 DNS 起源域，
/// 否则回退到 n0 默认 `iroh.link`。
pub(crate) fn discovery_from_name(
    name: &str,
    config: &NetworkConfig,
) -> Result<BoxedDiscovery, ActantError> {
    let _span = tracing::debug_span!("discovery.resolve", name = name).entered();
    match name {
        discovery_mode::NONE => Ok(BoxedDiscovery::new(NoDiscovery)),
        discovery_mode::LOCAL => Ok(BoxedDiscovery::new(LocalDiscovery)),
        discovery_mode::DNS => Ok(BoxedDiscovery::new(DnsDiscovery {
            origin_domain: config.dns_origin_domain.clone(),
        })),
        other => Err(ActantError::Config(format!(
            "unknown discovery mode '{}': expected one of {}, {}, {}",
            other,
            discovery_mode::NONE,
            discovery_mode::LOCAL,
            discovery_mode::DNS
        ))),
    }
}

/// 直接请求-响应协议类型，用于点对点通信。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DirectRequest {
    /// 直接将任务完成结果交付给协调节点。
    TaskResult {
        workflow_id: WorkflowId,
        task_id: TaskId,
        task_name: String,
        outcome: TaskOutcome,
        worker_node: NodeId,
        /// 执行该任务的 attempt，用于直提任务的结果 fencing。
        attempt: u32,
    },
    /// 直接将任务分发给特定工作节点。
    ///
    /// 载荷装箱：`TaskDefinition`（含 payload 字节）远大于其余变体，
    /// 避免 enum 尺寸被最大变体主导。
    DispatchTask {
        task: Box<crate::common::model::TaskDefinition>,
    },
    /// 存活探测：仅确认对端仍在线，不产生任何副作用。
    ///
    /// 用途是故障转移的**在途转发**腿（见
    /// [`crate::runtime::workflow::FailoverManager::record_outbound`]）：当本节点
    /// 把任务转发给某 peer 后，若该 peer 从未被观测到心跳（节点在首个心跳间隔
    /// 前即失联），心跳视图无法判定其死活，此时主动探测是唯一可用的存活信号。
    /// 探测失败即可安全地把在途任务判定为失败——探测成功说明对端仍在服务，
    /// 任务继续等待结果，避免误杀。
    Ping,
}

/// 直接响应-请求协议类型，用于点对点通信。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DirectResponse {
    /// 任务结果交付的确认。
    TaskResultAck { accepted: bool },
    /// 任务分发的确认。
    DispatchAck { accepted: bool },
    /// 服务端无法投递或处理请求时返回的错误响应。
    ///
    /// 例如：事件循环无订阅者接收 DirectRequest 时，会通过此变体
    /// 主动通知调用方，避免其永久阻塞在 `await` 上等待响应。
    Error {
        /// 人类可读的错误描述。
        message: String,
    },
    /// [`DirectRequest::Ping`] 的应答：对端在线且直连协议栈可服务。
    Pong,
}

/// Actant 直连请求-响应协议的 ALPN。
const ACTANT_DIRECT_ALPN: &[u8] = b"actant/direct/1";

/// 帧长度前缀：4 字节（u32 大端序）。
const LEN_PREFIX_SIZE: usize = 4;

#[derive(Clone)]
/// 基于 iroh 的 [`Transport`] 实现。
///
/// `NetworkManager` 同时维护 gossip 订阅和直连协议。gossip 用于 topic 广播
/// （任务分发、心跳、DAG 状态、取消），直连协议用于需要确认的请求响应
/// （远端任务结果投递、Actor call 等）。
pub(crate) struct NetworkManager {
    endpoint: Endpoint,
    gossip: Gossip,
    router: Router,
    event_tx: mpsc::Sender<NetworkEvent>,
    event_rx: Arc<Mutex<mpsc::Receiver<NetworkEvent>>>,
    node_id: NodeId,
    endpoint_id_str: String,
    topic_subscriptions: Arc<RwLock<HashMap<String, (TopicId, GossipSender)>>>,
    peer_neighbor_count: Arc<RwLock<HashMap<String, usize>>>,
    gossip_bootstrap_peers: Arc<Vec<EndpointId>>,
    /// 已知的 gossip 邻居（由 `dial` / `add_gossip_peer` 登记）。
    ///
    /// 新话题必须把它们一并 join：iroh gossip 的 `subscribe` 只在创建时接收引导
    /// 集，不会补进「已建连接但当时未加入该话题」的邻居；缺了这一步，运行期新建
    /// 的话题在本节点看来订阅成功、`broadcast` 也返回 `Ok`，却一个接收方都没有。
    /// 详见 `docs/architecture/failover.md`「状态副本：接管的前提」。
    /// 已知 gossip 邻居端点集，**只增不减**（刻意延后淘汰）：节点退出后仍会
    /// 留在运行期新建话题的引导集里，代价是新话题建订时的无效拨号；既有话题
    /// 内的死邻居由 iroh 自行清理。规模化边界与裁定见
    /// `docs/operations/sla-baseline.md` §已知边界（gossip 引导集条目）。
    known_gossip_peers: Arc<RwLock<Vec<EndpointId>>>,
    max_message_size: usize,
    allowed_peer_ids: Arc<HashSet<String>>,
    direct_request_timeout: Duration,
    /// 直连 QUIC 连接复用缓存（拨号地址 → 连接）。
    ///
    /// 每次 `Endpoint::connect` 都是完整 QUIC 握手；远端任务结果/直连请求在
    /// 高吞吐下若每条都重新握手，延迟与 CPU 都会被放大一个量级。服务端
    /// `DirectProtocolHandler` 本就循环 `accept_bi`，同一连接可承载多次请求。
    direct_conns: Arc<parking_lot::Mutex<HashMap<String, Connection>>>,
    /// 按 peer 的拨号锁（single-flight）。
    ///
    /// 缓存 miss 时若 N 个并发调用各自 `endpoint.connect()`，会对同一 peer
    /// 做 N 次完整 QUIC 握手并互相覆盖缓存。这里按 peer 串行化"检查 → 拨号 →
    /// 回填"：首个持有者拨通并写入 `direct_conns`，其余等待者拿到锁后命中缓存
    /// 直接复用。用 `Weak` 存锁，无等待者时条目自动失效。
    direct_dials: Arc<parking_lot::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>>,
    /// blob 原语 facade；`None` = 未启用（`blob_store` 返回明确错误）。
    blobs: Option<Arc<BlobStore>>,
}

/// 直连连接缓存上限：与集群规模同阶，避免恶意/异常拨号地址导致无界增长。
const DIRECT_CONN_CACHE_LIMIT: usize = 256;

/// 缓存满时的逐出：弹出单个条目（HashMap 迭代序，近似随机）而非整体清空
/// ——整体清空会让超过上限的集群反复全量重握手。
fn evict_direct_cache(cache: &mut HashMap<String, Connection>) {
    while cache.len() >= DIRECT_CONN_CACHE_LIMIT {
        let Some(key) = cache.keys().next().cloned() else {
            break;
        };
        cache.remove(&key);
    }
}

impl NetworkManager {
    /// 创建 iroh endpoint、gossip router 和 direct request 处理循环。
    ///
    /// 不启用 blob 原语；需要 blob 与稳定身份时用 [`Self::connect`]。
    ///
    /// # Errors
    ///
    /// 如果配置校验失败、发现策略未知、endpoint bind 失败、router 启动失败，
    /// 或 bootstrap peer 解析失败，返回错误。
    /// 无 blob、临时身份的测试便捷构造；生产路径一律走 [`Self::connect`]。
    #[cfg(test)]
    pub(crate) async fn new(node_id: NodeId, config: NetworkConfig) -> crate::common::Result<Self> {
        Self::build(node_id, config, None, None).await
    }

    /// 创建 [`NetworkManager`]，可选择性启用 blob 原语与稳定身份。
    ///
    /// `blobs` 为 `Some` 时与 gossip / 直连协议在同一个 Router 上 accept
    /// `iroh_blobs::ALPN`；`secret_key` 为 `Some` 时 endpoint id 由该 keypair
    /// 决定（跨重启稳定），`None` 时由 iroh 生成临时密钥。发现策略由
    /// `discovery_mode` 在内置实现中选择，没有自定义注入缝——见
    /// `docs/architecture/framework-contract.md` 第二节（扩展缝）。
    ///
    /// # Errors
    ///
    /// 同 [`Self::new`]。
    pub(crate) async fn connect(
        node_id: NodeId,
        config: NetworkConfig,
        blobs: Option<Arc<BlobStore>>,
        secret_key: Option<iroh::SecretKey>,
    ) -> crate::common::Result<Self> {
        Self::build(node_id, config, blobs, secret_key).await
    }

    async fn build(
        node_id: NodeId,
        config: NetworkConfig,
        blobs: Option<Arc<BlobStore>>,
        secret_key: Option<iroh::SecretKey>,
    ) -> crate::common::Result<Self> {
        let _span = tracing::info_span!("network.new", node = %node_id).entered();
        tracing::info!(
            discovery_mode = %config.discovery_mode.as_str(),
            listen_port = config.listen_port,
            "network.new: enter"
        );
        let discovery = discovery_from_name(config.discovery_mode.as_str(), &config)?;
        tracing::debug!("network.new: discovery resolved");

        let builder = Endpoint::builder(iroh::endpoint::presets::Minimal);
        let builder = match secret_key {
            Some(key) => builder.secret_key(key),
            None => builder,
        };
        let builder = discovery.apply(builder);
        // 自定义 relay 集群覆盖 preset 的 relay 配置（二者正交）。
        let builder = if config.relay_endpoints.is_empty() {
            builder
        } else {
            let map =
                iroh::RelayMap::try_from_iter(config.relay_endpoints.iter().map(|s| s.as_str()))
                    .map_err(|e| ActantError::Config(format!("invalid relay_endpoints: {e}")))?;
            tracing::info!(
                relays = config.relay_endpoints.len(),
                "network.new: custom relay map"
            );
            builder.relay_mode(iroh::RelayMode::Custom(map))
        };
        tracing::debug!("network.new: discovery applied");

        let builder = if config.listen_port != 0 || !config.listen_ip.is_empty() {
            let ip: std::net::Ipv4Addr = if config.listen_ip.is_empty() {
                std::net::Ipv4Addr::UNSPECIFIED
            } else {
                config
                    .listen_ip
                    .parse()
                    .map_err(|e: std::net::AddrParseError| {
                        ActantError::Config(format!(
                            "invalid listen_ip '{}': {}",
                            config.listen_ip, e
                        ))
                    })?
            };
            let port = if config.listen_port == 0 {
                0
            } else {
                config.listen_port
            };
            let addr = std::net::SocketAddrV4::new(ip, port);
            builder
                .bind_addr(addr)
                .map_err(|e| ActantError::Config(format!("invalid bind address {}: {}", addr, e)))?
        } else {
            builder
        };
        tracing::debug!("network.new: calling endpoint.bind()");
        let endpoint = builder
            .bind()
            .await
            .map_err(|e| ActantError::Network(format!("failed to bind endpoint: {e}")))?;
        tracing::debug!("network.new: endpoint.bind() returned");

        let endpoint_id = endpoint.id();
        let endpoint_id_str = endpoint_id.to_string();

        tracing::info!("iroh endpoint created: endpoint_id={}", endpoint_id_str);

        let gossip = Gossip::builder().spawn(endpoint.clone());

        let allowed_peer_ids = Arc::new(build_allowed_peer_ids(&config.allowed_peer_ids));
        let max_message_size = config.max_message_size;
        let event_channel_capacity = config.event_channel_capacity;

        let (direct_event_tx, direct_event_rx) = mpsc::channel(event_channel_capacity);
        let direct_handler = Arc::new(DirectProtocolHandler {
            event_tx: direct_event_tx,
            allowed_peer_ids: allowed_peer_ids.clone(),
            semaphore: Arc::new(tokio::sync::Semaphore::new(
                config.max_pending_direct_requests,
            )),
            max_message_size,
        });

        // blob 原语：存储由调用方随 data_dir 打开；未传入的
        // 装配路径（直连 `new`，如纯嵌入/测试）不启用，blob_store 返回明确错误。
        tracing::debug!("network.new: spawning router");
        let mut router_builder = Router::builder(endpoint.clone())
            .accept(iroh_gossip::ALPN, gossip.clone())
            .accept(ACTANT_DIRECT_ALPN, direct_handler.clone());
        // 已知安全边界：blob 通道（iroh_blobs ALPN）不做 accept 级白名单。
        // 包装 handler 的三种实现（立即 Err / close+委托 / gate 禁用）均使
        // Router shutdown 死锁（leases_persist_and_expire 回归三次钉住），
        // 根因疑在 BlobsProtocol 与 Router drain 的生命周期交互。当前防线：
        // 部署层网络隔离（blob 内容寻址 + 网络可达性控制），见
        // deployment.md 信任边界表。
        router_builder = match &blobs {
            Some(store) => router_builder.accept(iroh_blobs::ALPN, store.protocol_handler()),
            None => router_builder,
        };
        let router = router_builder.spawn();
        tracing::debug!("network.new: router spawned");

        if !config.bootstrap_nodes.is_empty()
            && config.discovery_mode.as_str() == discovery_mode::LOCAL
        {
            tracing::debug!("network.new: calling endpoint.online() (LOCAL + bootstrap)");
            // iroh local preset 依赖 relay/pkarr 可达：离线环境下 online() 可能
            // 永不完成。不包裹超时会让节点启动永久阻塞在 block_on 且无诊断输出，
            // 因此超时后降级继续——与下方 bootstrap 连接失败仅告警的处理同口径。
            // 超时独立于 direct_request_timeout_ms：节点上线等待与直连请求
            // 超时是两个运维语义，调大后者（大吞吐场景）不应同步放大启动阻塞。
            let online_timeout = Duration::from_millis(ENDPOINT_ONLINE_TIMEOUT_MS);
            match tokio::time::timeout(online_timeout, endpoint.online()).await {
                Ok(()) => {
                    tracing::info!("iroh endpoint online: endpoint_id={}", endpoint_id_str)
                }
                Err(_) => tracing::warn!(
                    timeout_ms = ENDPOINT_ONLINE_TIMEOUT_MS,
                    "iroh endpoint not online within timeout (relay/pkarr unreachable?); \
                     continuing with bootstrap connect"
                ),
            }
        }

        // bootstrap_nodes 只解析一次：同一份地址同时用于 gossip 引导与直连。
        let mut bootstrap_addrs: Vec<EndpointAddr> = Vec::new();
        for raw in &config.bootstrap_nodes {
            match parse_endpoint_addr(raw) {
                Ok(addr) => bootstrap_addrs.push(addr),
                Err(e) => tracing::warn!("invalid bootstrap node address '{}': {}", raw, e),
            }
        }

        // gossip 引导集合：显式字段用于"只有 endpoint id、没有地址"的场景；
        // bootstrap_nodes 解析出的 endpoint id 自动并入，避免同一 seed 需要
        // 在两处配置（漏配时直连成功但 gossip 永不收敛，且只留 WARN）。
        let gossip_bootstrap_peers =
            merged_gossip_bootstrap_peers(&config.gossip_bootstrap_peers, &bootstrap_addrs);

        for addr in bootstrap_addrs {
            tracing::info!("connecting to bootstrap node: {:?}", addr);
            if let Err(e) = endpoint.connect(addr, ACTANT_DIRECT_ALPN).await {
                tracing::warn!("failed to connect to bootstrap node: {}", e);
            }
        }

        let (event_tx, event_rx) = mpsc::channel(config.event_channel_capacity);

        let direct_request_timeout = Duration::from_millis(config.direct_request_timeout_ms);

        let manager = Self {
            endpoint,
            gossip,
            router,
            event_tx,
            event_rx: Arc::new(Mutex::new(event_rx)),
            node_id,
            endpoint_id_str,
            topic_subscriptions: Arc::new(RwLock::new(HashMap::new())),
            peer_neighbor_count: Arc::new(RwLock::new(HashMap::new())),
            gossip_bootstrap_peers: Arc::new(gossip_bootstrap_peers),
            known_gossip_peers: Arc::new(RwLock::new(Vec::new())),
            max_message_size,
            allowed_peer_ids,
            direct_request_timeout,
            direct_conns: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            direct_dials: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            blobs,
        };

        manager.spawn_direct_event_loop(direct_event_rx);

        Ok(manager)
    }

    /// 向已订阅 topic 广播 gossip 消息。
    ///
    /// 消息尺寸在发送前校验：超过 `max_message_size` 的消息会被**所有**接收方
    /// 在入口丢弃（`inc_gossip_updates_dropped`），发送方却拿到 `Ok`——发送侧
    /// 快速失败让这种不对称在源头暴露，而不是静默丢遍全网。
    ///
    /// # Errors
    ///
    /// 如果 topic 未订阅、消息超过 `max_message_size`，或底层 gossip 广播失败，
    /// 返回错误。
    pub(crate) async fn broadcast(&self, topic: &str, data: Vec<u8>) -> crate::common::Result<()> {
        if data.len() > self.max_message_size {
            return Err(ActantError::Network(format!(
                "gossip broadcast to '{topic}' rejected: {} bytes exceeds max_message_size \
                 ({}); every receiver would silently drop it",
                data.len(),
                self.max_message_size
            )));
        }
        // 读守卫内只克隆 sender（GossipSender 为廉价克隆），锁外再 await：
        // broadcast 逐邻居发送可挂秒级（对端停滞），持锁横跨会与 pending
        // writer 一起头阻塞所有 topic 的订阅与广播。
        let sender = {
            let subs = self.topic_subscriptions.read().await;
            subs.get(topic).map(|(_, sender)| sender.clone())
        };
        if let Some(sender) = sender {
            sender
                .broadcast(Bytes::from(data))
                .await
                .map_err(|e| ActantError::Network(format!("gossip broadcast failed: {e}")))?;
            Ok(())
        } else {
            Err(ActantError::Network(format!(
                "not subscribed to topic '{topic}'"
            )))
        }
    }

    /// 订阅 gossip topic 并启动对应的接收任务；重复订阅同一 topic 是 no-op。
    ///
    /// 检查与插入在同一把写锁内完成，并发订阅同一 topic 时严格只执行一次
    /// `gossip.subscribe`，不会产生被覆盖插入后泄漏的 sender/receiver。
    ///
    /// 新话题的初始成员 = 静态引导集 ∪ [`Self::known_gossip_peers`]；为何少了
    /// 后者会让「订阅成功但无人接收」见 `docs/architecture/failover.md`
    /// 「状态副本：接管的前提」。
    ///
    /// # Errors
    ///
    /// 如果 iroh gossip 订阅失败，返回错误。
    pub(crate) async fn subscribe(&self, topic: &str) -> crate::common::Result<()> {
        // 读锁快查：已订阅直接返回。未命中才走网络订阅。
        if self.topic_subscriptions.read().await.contains_key(topic) {
            return Ok(());
        }

        let topic_id = topic_id_from_str(topic);

        // 引导集 = 静态配置 ∪ 已登记邻居。后者是运行期新建话题唯一能拿到
        // 邻居的来源（动态 dial 的 peer 不在静态配置里）。
        let mut bootstrap: Vec<EndpointId> = self.gossip_bootstrap_peers.to_vec();
        {
            let known = self.known_gossip_peers.read().await;
            for peer in known.iter() {
                if !bootstrap.contains(peer) {
                    bootstrap.push(*peer);
                }
            }
        }
        // gossip.subscribe 是网络等待，绝不持 topic_subscriptions 锁横跨：
        // 同锁的 broadcast 取读锁，tokio RwLock 写优先——pending writer 会
        // 阻塞所有 topic 的广播，bootstrap 不可达时会按秒级拖住心跳分发。
        let (sender, mut receiver) = self
            .gossip
            .subscribe(topic_id, bootstrap)
            .await
            .map_err(|e| ActantError::Network(format!("gossip subscribe failed: {e}")))?
            .split();

        // 双检插入：并发 subscribe 同一 topic 时只有先拿到写锁者登记自己的
        // 流；败者不 spawn 接收循环（否则其流会把每条控制面消息双份投递进
        // 事件通道），sender/receiver 一并丢弃，多余的 iroh 订阅随 Drop 关闭。
        let inserted = {
            let mut subs = self.topic_subscriptions.write().await;
            if subs.contains_key(topic) {
                false
            } else {
                subs.insert(topic.to_string(), (topic_id, sender));
                true
            }
        };
        if !inserted {
            // 败者：sender/receiver 随作用域 drop（关闭多余订阅），不 spawn。
            return Ok(());
        }

        let event_tx = self.event_tx.clone();
        let topic_name = topic.to_string();
        let peer_counts = self.peer_neighbor_count.clone();
        let topic_subscriptions = self.topic_subscriptions.clone();
        // 门禁必须与解码上限取齐：`WireEnvelope::decode` 走 `decode_postcard`
        // （4 MiB）。若门禁沿用 transport 帧上限（16 MiB），4–16 MiB 的消息会
        // 通过尺寸检查、在解码处被丢弃——同一事实在两个地方各判一次，且后者
        // 只留一条 warn。取 min 后超限一律在门禁处拒绝并计入 dropped。
        let max_gossip_msg_size = self.max_message_size.min(crate::common::MAX_DECODE_SIZE);
        let allowed_peer_ids = self.allowed_peer_ids.clone();
        tokio::spawn(async move {
            'recv: while let Some(result) = receiver.next().await {
                match handle_gossip_event(
                    result,
                    &topic_name,
                    &allowed_peer_ids,
                    max_gossip_msg_size,
                ) {
                    GossipEventOutcome::Message(event) => {
                        // gossip 承载心跳、claim、DAG 状态等控制面消息：
                        // 内部事件通道满时应用背压而不是丢弃。接收端关闭
                        // （Runtime 收尾）时退出接收循环。
                        if event_tx.send(event).await.is_err() {
                            tracing::debug!(
                                "network event channel closed; stopping gossip receiver for '{}'",
                                topic_name
                            );
                            break 'recv;
                        }
                    }
                    GossipEventOutcome::PeerConnected(peer_str) => {
                        let mut counts = peer_counts.write().await;
                        let count = counts.entry(peer_str.clone()).or_insert(0);
                        *count += 1;
                        if *count == 1 {
                            drop(counts);
                            if let Err(mpsc::error::TrySendError::Full(_)) =
                                event_tx.try_send(NetworkEvent::PeerConnected { peer_id: peer_str })
                            {
                                tracing::warn!(
                                    "network event channel full, dropping peer connected event"
                                );
                            }
                        }
                    }
                    GossipEventOutcome::PeerDisconnected(peer_str) => {
                        let mut counts = peer_counts.write().await;
                        if let Some(count) = counts.get_mut(&peer_str) {
                            *count = count.saturating_sub(1);
                            if *count == 0 {
                                counts.remove(&peer_str);
                                drop(counts);
                                if let Err(mpsc::error::TrySendError::Full(_)) = event_tx
                                    .try_send(NetworkEvent::PeerDisconnected { peer_id: peer_str })
                                {
                                    tracing::warn!(
                                        "network event channel full, dropping peer disconnected event"
                                    );
                                }
                            }
                        }
                    }
                    GossipEventOutcome::None => {}
                }
            }
            // 接收循环退出（事件通道关闭或 iroh 流结束）后摘除登记：残留的
            // sender 会让 broadcast / subscribe 继续返回 Ok，而消息实际无人
            // 接收——"成功却无人听"违背快速暴露不对称的原则。之后对同一
            // topic 的 subscribe 会建立全新订阅与接收循环。
            let mut subs = topic_subscriptions.write().await;
            if subs.remove(topic_name.as_str()).is_some() {
                tracing::debug!(
                    topic = %topic_name,
                    "gossip receiver exited; subscription registration removed"
                );
            }
        });

        Ok(())
    }

    /// 返回当前已发现的 peer。
    pub(crate) async fn discover_peers(&self) -> crate::common::Result<Vec<PeerId>> {
        let counts = self.peer_neighbor_count.read().await;
        let peers = counts.keys().map(|id| PeerId(id.clone())).collect();
        Ok(peers)
    }

    /// 接收下一条网络事件。
    ///
    /// 实现持 `tokio::Mutex` 跨 `recv().await`，串行化事件消费。
    /// 当前为单消费者模型（Worker 仅启动一个 `start_network_event_loop`），
    /// 故不会成为瓶颈。若未来改为多 worker 共享 `event_rx`，需重构为
    /// `broadcast`/`mpsc` 分发，否则多消费者会在此互斥锁上排队。
    pub(crate) async fn recv_event(&self) -> Option<NetworkEvent> {
        let mut guard = self.event_rx.lock().await;
        guard.recv().await
    }

    /// 连接 endpoint address，并把该 peer 加入所有已订阅 gossip topic。
    ///
    /// # Errors
    ///
    /// 如果 address 解码或 iroh 连接失败，返回错误。
    pub(crate) async fn dial(&self, addr: &str) -> crate::common::Result<()> {
        let endpoint_addr = parse_endpoint_addr(addr)
            .map_err(|e| ActantError::Network(format!("invalid endpoint address: {e}")))?;
        let conn = self
            .endpoint
            .connect(endpoint_addr.clone(), ACTANT_DIRECT_ALPN)
            .await
            .map_err(|e| ActantError::Network(format!("dial failed: {e}")))?;
        let remote_id = conn.remote_id();
        tracing::info!(
            "connected to {:?} (endpoint_id={})",
            endpoint_addr,
            remote_id
        );

        // 回填直连缓存：dial 已完成 QUIC 握手，后续 send_direct_request
        // 以同一地址串或 endpoint id 串作为键命中即可免去二次握手。
        {
            let mut cache = self.direct_conns.lock();
            cache.retain(|_, c| c.close_reason().is_none());
            evict_direct_cache(&mut cache);
            cache.insert(addr.to_string(), conn.clone());
            cache.insert(remote_id.to_string(), conn.clone());
        }

        self.join_gossip_peer(remote_id).await;

        Ok(())
    }

    /// 手动把 peer id 加入所有已订阅 gossip topic，并登记为已知邻居。
    ///
    /// 登记之后新建的话题也会自动把它 join 进来（见 [`Self::subscribe`]）。
    ///
    /// # Errors
    ///
    /// 如果 peer id 不是合法 endpoint id，返回错误。
    pub(crate) async fn add_gossip_peer(&self, peer_id_str: &str) -> crate::common::Result<()> {
        let peer_id: EndpointId = peer_id_str.parse().map_err(|e| {
            ActantError::Network(format!("invalid endpoint id '{peer_id_str}': {e}"))
        })?;
        self.join_gossip_peer(peer_id).await;
        Ok(())
    }

    async fn join_gossip_peer(&self, peer_id: EndpointId) {
        // 先登记邻居（不持话题锁），保证之后新建的话题能把它 join 进来。
        {
            let mut known = self.known_gossip_peers.write().await;
            if !known.contains(&peer_id) {
                known.push(peer_id);
            }
        }
        // 读守卫内收集克隆、锁外逐个 await（失效模式同 broadcast：逐 topic
        // join_peers 的网络等待会与 pending writer 一起阻塞广播）。
        let senders: Vec<(String, _)> = {
            let subs = self.topic_subscriptions.read().await;
            subs.iter()
                .map(|(name, (_tid, sender))| (name.clone(), sender.clone()))
                .collect()
        };
        if senders.is_empty() {
            return;
        }
        let peer_str = peer_id.to_string();
        for (topic_name, sender) in senders {
            match sender.join_peers(vec![peer_id]).await {
                Ok(()) => {
                    tracing::debug!(
                        "joined peer {} into gossip topic '{}'",
                        peer_str,
                        topic_name
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        "failed to join peer {} into gossip topic '{}': {}",
                        peer_str,
                        topic_name,
                        e
                    );
                }
            }
        }
    }

    /// 本节点 iroh endpoint（crate 内测试复用：直接驱动 `BlobFetch`
    /// 等以 endpoint 为入参的原语，不必绕道公开传输接口）。
    #[cfg(test)]
    pub(crate) fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// 返回 endpoint id、relay URL、direct addresses 和 hex 编码 endpoint address。
    ///
    /// `Transport::listen_addresses` 的实现：当前 endpoint 的地址集合。
    ///
    /// # Errors
    ///
    /// 如果 endpoint address 不能序列化，返回错误。
    pub(crate) fn listen_addresses(&self) -> crate::common::Result<ListenAddresses> {
        let addr = self.endpoint.addr();
        let endpoint_id = addr.id.to_string();
        let relay_url = addr.addrs.iter().find_map(|a| match a {
            TransportAddr::Relay(url) => Some(url.to_string()),
            _ => None,
        });
        let direct_addrs: Vec<String> = addr
            .addrs
            .iter()
            .filter_map(|a| match a {
                TransportAddr::Ip(sock) => Some(sock.to_string()),
                _ => None,
            })
            .collect();
        let endpoint_addr = data_encoding::HEXLOWER.encode(
            &postcard::to_allocvec(&addr).map_err(|e| ActantError::Serialization(e.to_string()))?,
        );
        Ok(ListenAddresses {
            endpoint_id,
            relay_url,
            direct_addrs,
            endpoint_addr,
        })
    }

    /// 返回本 Actant 节点 ID。
    /// 测试便捷入口；生产读取节点 id 经 `Transport::node_id` trait 方法。
    #[cfg(test)]
    pub(crate) fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// blob 存储 facade 句柄；未启用时返回 `None`。
    pub(crate) fn blobs(&self) -> Option<&Arc<BlobStore>> {
        self.blobs.as_ref()
    }

    /// 将数据写入本地 blob 存储，返回内容寻址 hash（blake3 32 字节）。
    ///
    /// # Errors
    ///
    /// 节点未启用 blob 存储（直连 [`Self::new`] 构造）时返回
    /// [`ActantError::Config`]；存储写入失败时返回 [`ActantError::Storage`]。
    pub(crate) async fn blob_store(&self, data: Vec<u8>) -> crate::common::Result<BlobHash> {
        let Some(blobs) = self.blobs.as_ref() else {
            return Err(ActantError::Config(
                "blob store not enabled on this node: set data_dir so RuntimeBuilder \
                 installs the local blob store into NetworkManager"
                    .into(),
            ));
        };
        blobs.store(data).await
    }

    /// 从指定节点流式拉取 blob，返回逐块（≤16KiB leaf，已校验）读取句柄。
    ///
    /// 取消语义：drop 句柄或显式 [`BlobFetch::close`] 都会立即关闭底层连接。
    ///
    /// # Errors
    ///
    /// 节点地址无效或不可达（[`ActantError::Network`]）、hash 不存在
    /// （[`ActantError::NotFound`]）时返回错误。
    pub(crate) async fn blob_fetch(
        &self,
        node: &NodeId,
        hash: BlobHash,
    ) -> crate::common::Result<BlobFetch> {
        let addr = parse_endpoint_addr(node.as_str()).map_err(|e| {
            ActantError::Network(format!("invalid blob source node '{}': {e}", node.as_str()))
        })?;
        // 连接 + fsm 握手的有界性由 `BlobFetch::start` 内部闭环保证
        // （超时路径显式关连接，不依赖外层 timeout——那会把已建立的
        // Connection 连同 conn 句柄一起 drop，滞留到 QUIC idle timeout）。
        // 不可达或故意不响应的 provider 否则会让取值线程永久阻塞
        // （Python `_blob_fetch` 直接 await 此调用）。
        BlobFetch::start(&self.endpoint, addr, hash, self.direct_request_timeout).await
    }

    /// 取一条可用直连连接：命中缓存则复用，对端已关闭时重拨并回填。
    async fn direct_connection(
        &self,
        peer_id_str: &str,
        addr: EndpointAddr,
    ) -> crate::common::Result<Connection> {
        if let Some(conn) = self.cached_direct(peer_id_str) {
            return Ok(conn);
        }
        let dial = self.dial_lock(peer_id_str);
        let _guard = dial.lock().await;
        // 等锁期间可能已有别的调用拨通并回填：二次检查避免重复握手。
        if let Some(conn) = self.cached_direct(peer_id_str) {
            return Ok(conn);
        }
        let conn = self
            .endpoint
            .connect(addr, ACTANT_DIRECT_ALPN)
            .await
            .map_err(|e| ActantError::Network(format!("connect to {peer_id_str} failed: {e}")))?;
        {
            let mut cache = self.direct_conns.lock();
            cache.retain(|_, c| c.close_reason().is_none());
            evict_direct_cache(&mut cache);
            cache.insert(peer_id_str.to_string(), conn.clone());
        }
        Ok(conn)
    }

    /// 缓存命中且连接未关闭时返回连接。
    fn cached_direct(&self, peer_id_str: &str) -> Option<Connection> {
        self.direct_conns
            .lock()
            .get(peer_id_str)
            .filter(|conn| conn.close_reason().is_none())
            .cloned()
    }

    /// 取该 peer 的拨号锁（无等待者时条目可被后续插入清理）。
    fn dial_lock(&self, peer_id_str: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut dials = self.direct_dials.lock();
        if let Some(existing) = dials.get(peer_id_str).and_then(std::sync::Weak::upgrade) {
            return existing;
        }
        if dials.len() >= DIRECT_CONN_CACHE_LIMIT {
            dials.retain(|_, weak| weak.strong_count() > 0);
        }
        let fresh = Arc::new(tokio::sync::Mutex::new(()));
        dials.insert(peer_id_str.to_string(), Arc::downgrade(&fresh));
        fresh
    }

    /// 发送一次直连请求并等待响应。
    ///
    /// # Errors
    ///
    /// 如果 peer address 无效、连接失败、请求或响应序列化失败、读取超过大小上限、
    /// 或超过 `direct_request_timeout`，返回错误。
    #[tracing::instrument(level = "debug", skip(self, request), fields(peer = %peer_id_str))]
    pub(crate) async fn send_direct_request(
        &self,
        peer_id_str: &str,
        request: &DirectRequest,
    ) -> crate::common::Result<DirectResponse> {
        let t0 = std::time::Instant::now();
        let endpoint_addr = parse_endpoint_addr(peer_id_str).map_err(|e| {
            ActantError::Network(format!("invalid peer address '{peer_id_str}': {e}"))
        })?;

        let timeout = self.direct_request_timeout;
        let peer_for_timeout = peer_id_str.to_string();
        let max_message_size = self.max_message_size;

        let result = tokio::time::timeout(timeout, async {
            let conn = self.direct_connection(peer_id_str, endpoint_addr).await?;

            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| ActantError::Network(format!("open_bi failed: {e}")))?;

            let request_bytes = postcard::to_allocvec(request)
                .map_err(|e| ActantError::Serialization(e.to_string()))?;
            write_length_prefixed(&mut send, &request_bytes).await?;

            send.finish()
                .map_err(|e| ActantError::Network(format!("finish send stream: {e}")))?;

            let response_bytes = read_length_prefixed(&mut recv, max_message_size).await?;
            let response: DirectResponse =
                crate::common::decode_postcard_with_limit(&response_bytes, max_message_size)?;

            Ok::<_, ActantError>(response)
        })
        .await;

        // 失败后丢弃缓存连接：半死连接（对端已重启/流被重置）只会在下一次
        // 请求再失败一次；重拨交给下一条请求，不在本路径重试——转发类请求
        // 重试可能让任务被执行两次。
        if !matches!(result, Ok(Ok(_))) {
            self.direct_conns.lock().remove(peer_id_str);
        }

        match result {
            Ok(inner_result) => {
                let response = inner_result?;
                let total = t0.elapsed();
                crate::metrics::observe_direct_request_ms(total.as_millis() as u64);
                Ok(response)
            }
            Err(_) => {
                tracing::warn!(
                    peer = %peer_for_timeout,
                    timeout = ?timeout,
                    "direct request timed out"
                );
                Err(ActantError::Timeout(format!(
                    "direct request to {peer_for_timeout} timed out after {:?}",
                    timeout
                )))
            }
        }
    }

    /// 关闭 router 和 iroh endpoint。
    ///
    /// # Errors
    ///
    /// 如果 router shutdown 失败，返回错误。
    pub(crate) async fn shutdown(&self) -> crate::common::Result<()> {
        self.router
            .shutdown()
            .await
            .map_err(|e| ActantError::Network(format!("failed to shutdown network router: {e}")))?;
        self.endpoint.close().await;
        Ok(())
    }

    fn spawn_direct_event_loop(&self, mut rx: mpsc::Receiver<DirectEvent>) {
        let event_tx = self.event_tx.clone();
        tokio::spawn(async move {
            while let Some(event) = rx.recv().await {
                route_direct_request(&event_tx, event).await;
            }
        });
    }
}

#[async_trait::async_trait]
impl Transport for NetworkManager {
    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn local_peer_id(&self) -> &str {
        &self.endpoint_id_str
    }

    async fn broadcast(&self, topic: &str, data: Vec<u8>) -> crate::common::Result<()> {
        self.broadcast(topic, data).await
    }

    async fn subscribe(&self, topic: &str) -> crate::common::Result<()> {
        self.subscribe(topic).await
    }

    async fn recv_event(&self) -> Option<NetworkEvent> {
        self.recv_event().await
    }

    /// 自投递：把事件推回本节点自己的事件通道。
    ///
    /// gossip 广播不回环，故"本节点也要处理"的广播（超时取消）必须走这里。
    /// 通道满时事件被丢弃——这与 gossip 路径的降级语义一致（尽力投递），
    /// 但必须留告警：丢弃一条取消 = 本地在途任务不会被强还原。
    fn inject_local_event(&self, event: NetworkEvent) -> bool {
        match self.event_tx.try_send(event) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(
                    "network event channel full, dropping self-injected event; \
                     the corresponding local cancel will not be applied"
                );
                // 独立计数：丢一条本地注入（取消）是 correctness 级事件，
                // 混进 gossip.updates.dropped（语义为 stale/oversized/
                // unauthorized/lagged）会让该指标无法区分两种故障。
                crate::metrics::inc_self_injected_events_dropped();
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                tracing::warn!("network event channel closed, self-injected event dropped");
                false
            }
        }
    }

    async fn dial(&self, addr: &str) -> crate::common::Result<()> {
        self.dial(addr).await
    }

    async fn add_gossip_peer(&self, peer_id: &str) -> crate::common::Result<()> {
        self.add_gossip_peer(peer_id).await
    }

    fn listen_addresses(&self) -> crate::common::Result<ListenAddresses> {
        self.listen_addresses()
    }

    async fn send_direct_request(
        &self,
        peer_id_str: &str,
        request: &DirectRequest,
    ) -> crate::common::Result<DirectResponse> {
        self.send_direct_request(peer_id_str, request).await
    }

    async fn discover_peers(&self) -> crate::common::Result<Vec<PeerId>> {
        self.discover_peers().await
    }

    async fn shutdown(&self) -> crate::common::Result<()> {
        self.shutdown().await
    }

    // blob 原语：委托给同名固有方法（固有方法优先，显式转发消歧）。

    fn blobs(&self) -> Option<&Arc<BlobStore>> {
        NetworkManager::blobs(self)
    }

    async fn blob_store(&self, data: Vec<u8>) -> crate::common::Result<BlobHash> {
        NetworkManager::blob_store(self, data).await
    }

    async fn blob_fetch(&self, node: &NodeId, hash: BlobHash) -> crate::common::Result<BlobFetch> {
        NetworkManager::blob_fetch(self, node, hash).await
    }
}

#[derive(Debug)]
enum DirectEvent {
    Request {
        peer_id: String,
        request: DirectRequest,
        channel: DirectResponseChannel,
    },
}

/// [`DirectEvent`] 路由结果，供单元测试断言丢弃分支（不依赖真实 iroh 流）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectRouteOutcome {
    /// 请求已转发到 network event channel。
    Forwarded,
    /// network event channel 已满，请求被丢弃。
    ChannelFull,
    /// network event channel 已关闭（事件循环已退出），请求被丢弃。
    ChannelClosed,
}

/// 直连请求被拒时回给对端的稳定原因文案（协议可见）。两条投递腿共用：
/// 各写一份会让对端可观测面无谓分化；改动即改协议，两侧同步收紧。
const DIRECT_REJECT_BUSY: &str = "node busy: event channel full";
const DIRECT_REJECT_SHUTDOWN: &str = "node shutting down: event channel closed";

/// 直连回错腿的写超时（秒）。
const DIRECT_ERROR_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// LOCAL + bootstrap 模式下等待 iroh endpoint online 的上界（毫秒）。
///
/// 与 `direct_request_timeout_ms` 解耦：前者是启动阶段的可达性等待，
/// 后者是每请求的投递超时。
const ENDPOINT_ONLINE_TIMEOUT_MS: u64 = 30_000;

/// 直连请求投递失败（事件通道满 / 事件循环已退出）的统一回错腿。
///
/// 满与关闭都必须回错：请求未被投递，静默丢弃会让对端干等自身
/// `direct_request_timeout`（默认 30s）。`channel` 从 try_send 原样返回的
/// 失败事件中收回；`source` 供 warn 区分投递腿（route / 直连 handler）。
async fn reject_direct_request(
    channel: DirectResponseChannel,
    full: bool,
    source: impl std::fmt::Display,
) {
    if full {
        tracing::warn!(
            source = %source,
            "event channel full, rejecting direct request with error response"
        );
        channel.send_error(DIRECT_REJECT_BUSY).await;
    } else {
        // 事件循环已退出（仅发生在 shutdown/panic）：请求未投递也无法处理，
        // 必须回错并如实上报，否则对端干等自身超时、调用方误判已转发。
        tracing::warn!(
            source = %source,
            "event channel closed (event loop exited), rejecting direct request"
        );
        channel.send_error(DIRECT_REJECT_SHUTDOWN).await;
    }
}

/// 将单个直连请求路由到 network event channel。
///
/// 两条丢弃路径（超尺寸、channel 满）都会在 [`DirectResponseChannel`] 仍可写时
/// 回送 `DirectResponse::Error`，让对端**快速失败**而非阻塞等待自身
/// `direct_request_timeout`（默认 30s）。回送失败仅记录日志——此时对端只能
/// 依赖自身超时，与 [`DirectResponseChannel::send_error`] 的契约一致。
async fn route_direct_request(
    event_tx: &mpsc::Sender<NetworkEvent>,
    event: DirectEvent,
) -> DirectRouteOutcome {
    let DirectEvent::Request {
        peer_id,
        request,
        channel,
    } = event;
    let event = NetworkEvent::DirectRequest {
        peer_id,
        request: Box::new(request),
        channel,
    };
    match event_tx.try_send(event) {
        Ok(()) => DirectRouteOutcome::Forwarded,
        // try_send 失败时把事件（连同 channel 所有权）原样返回，借此收回
        // channel 交给统一回错腿（`reject_direct_request`）。
        Err(mpsc::error::TrySendError::Full(event)) => {
            if let NetworkEvent::DirectRequest { channel, .. } = event {
                reject_direct_request(channel, true, "route_direct_request").await;
            }
            DirectRouteOutcome::ChannelFull
        }
        Err(mpsc::error::TrySendError::Closed(event)) => {
            if let NetworkEvent::DirectRequest { channel, .. } = event {
                reject_direct_request(channel, false, "route_direct_request").await;
            }
            DirectRouteOutcome::ChannelClosed
        }
    }
}

/// Gossip 事件处理结果，将 ``subscribe`` 中的后台循环逻辑抽出为可单元测试的纯函数。
#[derive(Debug)]
enum GossipEventOutcome {
    /// 应转发为 ``NetworkEvent::Message`` 的消息事件。
    Message(NetworkEvent),
    /// 有 peer 加入该 topic，需更新邻居计数并可能触发 ``PeerConnected``。
    PeerConnected(String),
    /// 有 peer 离开该 topic，需更新邻居计数并可能触发 ``PeerDisconnected``。
    PeerDisconnected(String),
    /// 无需进一步处理的事件（已被丢弃、Lagged、错误等）。
    None,
}

/// 将单个 gossip 接收结果转换为可处理的事件 outcome。
///
/// 负责 peer allowlist、消息大小检查、邻居计数语义，便于在测试中直接驱动
/// 而不必构造真实 iroh gossip receiver。
fn handle_gossip_event<E: std::fmt::Display>(
    result: Result<Event, E>,
    topic_name: &str,
    allowed_peer_ids: &HashSet<String>,
    max_gossip_msg_size: usize,
) -> GossipEventOutcome {
    match result {
        Ok(Event::Received(msg)) => {
            if !peer_allowed(allowed_peer_ids, &msg.delivered_from.to_string()) {
                tracing::warn!(
                    "gossip message on '{}' from {} rejected: peer not in allowed_peer_ids",
                    topic_name,
                    msg.delivered_from,
                );
                crate::metrics::inc_gossip_updates_dropped();
                return GossipEventOutcome::None;
            }
            let content_len = msg.content.len();
            if content_len > max_gossip_msg_size {
                tracing::warn!(
                    "gossip message on '{}' from {} exceeds size limit: {} > {}, dropping",
                    topic_name,
                    msg.delivered_from,
                    content_len,
                    max_gossip_msg_size,
                );
                crate::metrics::inc_gossip_updates_dropped();
                return GossipEventOutcome::None;
            }
            GossipEventOutcome::Message(NetworkEvent::Message(NetworkMessage {
                topic: topic_name.to_string(),
                data: msg.content.to_vec(),
            }))
        }
        Ok(Event::NeighborUp(peer_id)) => {
            tracing::debug!("gossip neighbor up on '{}': {}", topic_name, peer_id);
            GossipEventOutcome::PeerConnected(peer_id.to_string())
        }
        Ok(Event::NeighborDown(peer_id)) => {
            tracing::debug!("gossip neighbor down on '{}': {}", topic_name, peer_id);
            GossipEventOutcome::PeerDisconnected(peer_id.to_string())
        }
        Ok(Event::Lagged) => {
            tracing::warn!("gossip lagged on topic '{}'", topic_name);
            // Lagged 意味着 iroh 内部缓冲已丢事件；计入 dropped 让丢失可观测
            // （周期性心跳 / heads 广播负责最终收敛）。
            crate::metrics::inc_gossip_updates_dropped();
            GossipEventOutcome::None
        }
        Err(e) => {
            tracing::warn!("gossip error on '{}': {}", topic_name, e);
            GossipEventOutcome::None
        }
    }
}

#[derive(Debug, Clone)]
struct DirectProtocolHandler {
    event_tx: mpsc::Sender<DirectEvent>,
    allowed_peer_ids: Arc<HashSet<String>>,
    semaphore: Arc<tokio::sync::Semaphore>,
    max_message_size: usize,
}

impl ProtocolHandler for DirectProtocolHandler {
    fn accept(
        &self,
        conn: Connection,
    ) -> impl std::future::Future<Output = Result<(), AcceptError>> + Send {
        let this = Arc::new(self.clone());
        async move {
            this.handle_connection(conn)
                .await
                .map_err(AcceptError::from_err)
        }
    }

    async fn shutdown(&self) {}
}

impl DirectProtocolHandler {
    async fn handle_connection(self: Arc<Self>, conn: Connection) -> crate::common::Result<()> {
        let remote_id = conn.remote_id().to_string();

        if !peer_allowed(&self.allowed_peer_ids, &remote_id) {
            return Err(ActantError::Network(format!(
                "peer {} not in allowed_peer_ids",
                remote_id
            )));
        }

        loop {
            // 先等待对端打开双向流，再领取并发许可。若反过来，允许的 peer
            // 可以只建连接不发流，长期占用许可并耗尽直连并发额度。
            let (send, mut recv) = conn
                .accept_bi()
                .await
                .map_err(|e| ActantError::Network(format!("accept_bi failed: {e}")))?;

            let permit = self
                .semaphore
                .clone()
                .acquire_owned()
                .await
                .map_err(|e| ActantError::Internal(format!("semaphore closed: {e}")))?;

            // 读取必须在超时内完成：许可在读取期间持有，对端开流后停滞不发
            // （慢速流 DoS）会永久占住许可——max_pending_direct_requests 个
            // 停滞流即可让所有直连请求（任务结果投递、Ping 探测、任务转发）
            // 排队瘫痪，故障转移的探测腿还会因此误判健康在途任务死亡。
            // 超时值与 `direct_request_timeout` 同量级（10s）：合法请求的最长
            // 帧传输远小于此，停滞连接不值得占用许可等待。
            let read_result = tokio::time::timeout(DIRECT_REQUEST_READ_TIMEOUT, async {
                read_length_prefixed(&mut recv, self.max_message_size).await
            })
            .await;
            let request_bytes = match read_result {
                Ok(Ok(bytes)) => bytes,
                Ok(Err(e)) => {
                    tracing::warn!("failed to read direct request from {}: {}", remote_id, e);
                    // 连接尚可写时回送错误，让对端快速失败；发送失败仅记录日志
                    //（连接本身已损坏时对端只能依赖自身超时）。
                    DirectResponseChannel::from_sink(IrohResponseSink(send))
                        .send_error(format!("failed to read direct request: {e}"))
                        .await;
                    continue;
                }
                Err(_) => {
                    tracing::warn!(
                        peer = %remote_id,
                        timeout_ms = DIRECT_REQUEST_READ_TIMEOUT.as_millis(),
                        "direct request read timed out while holding a permit; \
                         releasing permit and continuing"
                    );
                    DirectResponseChannel::from_sink(IrohResponseSink(send))
                        .send_error("direct request read timed out")
                        .await;
                    continue;
                }
            };

            // 尺寸上限在解码前用原始字节判定（零成本）：后续
            // route_direct_request 直接复用已解码消息，不再为测大小
            // 重新序列化整个请求。
            if request_bytes.len() > self.max_message_size {
                tracing::warn!(
                    peer = %remote_id,
                    size = request_bytes.len(),
                    limit = self.max_message_size,
                    "direct request exceeds size limit, rejecting"
                );
                DirectResponseChannel::from_sink(IrohResponseSink(send))
                    .send_error(format!(
                        "direct request rejected: size {} exceeds limit {}",
                        request_bytes.len(),
                        self.max_message_size
                    ))
                    .await;
                continue;
            }

            let request: DirectRequest = match crate::common::decode_postcard_with_limit(
                &request_bytes,
                self.max_message_size,
            ) {
                Ok(req) => req,
                Err(e) => {
                    tracing::warn!(
                        "failed to deserialize direct request from {}: {}",
                        remote_id,
                        e
                    );
                    DirectResponseChannel::from_sink(IrohResponseSink(send))
                        .send_error(format!("failed to decode direct request: {e}"))
                        .await;
                    continue;
                }
            };

            let channel = DirectResponseChannel::from_sink(IrohResponseSink(send));
            if let Err(err) = self.event_tx.try_send(DirectEvent::Request {
                peer_id: remote_id.clone(),
                request,
                channel,
            }) {
                // try_send 失败时原样返回事件，收回 channel 交给统一回错腿。
                // DirectEvent 当前仅 Request 一个变体，直接解构。
                let (channel, full) = match err {
                    mpsc::error::TrySendError::Full(DirectEvent::Request { channel, .. }) => {
                        (channel, true)
                    }
                    mpsc::error::TrySendError::Closed(DirectEvent::Request { channel, .. }) => {
                        (channel, false)
                    }
                };
                reject_direct_request(channel, full, format!("direct handler from {remote_id}"))
                    .await;
            }

            drop(permit);
            drop(recv);
        }
    }
}

fn build_allowed_peer_ids(peers: &[String]) -> HashSet<String> {
    peers
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn peer_allowed(allowed: &HashSet<String>, peer_id: &str) -> bool {
    allowed.is_empty() || allowed.contains(peer_id.trim())
}

fn topic_id_from_str(topic: &str) -> TopicId {
    let hash = blake3::hash(topic.as_bytes());
    TopicId::from(*hash.as_bytes())
}

pub(crate) fn parse_endpoint_addr(s: &str) -> crate::common::Result<EndpointAddr> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(ActantError::Config("empty endpoint address".into()));
    }

    // Hex-encoded postcard, produced by endpoint_addr_str().
    if let Ok(bytes) = data_encoding::HEXLOWER.decode(trimmed.as_bytes()) {
        // 配置输入：用 decode_postcard 校验大小，避免巨大 hex 字符串触发 OOM。
        if let Ok(addr) = crate::common::decode_postcard(&bytes) {
            return Ok(addr);
        }
    }

    // node_id@ip:port shorthand used in tests and bootstrap configs.
    if let Some((node_part, addr_part)) = trimmed.split_once('@') {
        let node_id: EndpointId = node_part.parse().map_err(|e: KeyParsingError| {
            ActantError::Config(format!("invalid endpoint id '{node_part}': {e}"))
        })?;
        let socket_addr: std::net::SocketAddr = addr_part.parse().map_err(|e| {
            ActantError::Config(format!("invalid socket address '{addr_part}': {e}"))
        })?;
        return Ok(EndpointAddr::new(node_id).with_ip_addr(socket_addr));
    }

    Err(ActantError::Config(format!(
        "invalid endpoint address '{}': expected hex-encoded postcard or node_id@ip:port",
        s
    )))
}

/// 合并 gossip 引导集合：显式 endpoint id + 已解析的 `bootstrap_nodes`。
///
/// `bootstrap_nodes` 若只用于直连，gossip 成员关系不会建立（表现为直连成功
/// 但永远看不到 peers），因此把地址里的 endpoint id 自动并入。显式字段保留
/// 给"只有 id、没有地址"的场景；重复项去重。
fn merged_gossip_bootstrap_peers(
    explicit: &[String],
    bootstrap_nodes: &[EndpointAddr],
) -> Vec<EndpointId> {
    let mut peers: Vec<EndpointId> = Vec::new();
    for raw in explicit {
        match raw.parse::<EndpointId>() {
            Ok(id) => {
                if !peers.contains(&id) {
                    peers.push(id);
                }
            }
            Err(e) => tracing::warn!("invalid gossip_bootstrap_peer '{}': {}", raw, e),
        }
    }
    for addr in bootstrap_nodes {
        if !peers.contains(&addr.id) {
            peers.push(addr.id);
        }
    }
    peers
}

async fn write_length_prefixed(send: &mut SendStream, data: &[u8]) -> crate::common::Result<()> {
    // 长度前缀用 u32 BE 编码。data.len() > u32::MAX 时显式失败，
    // 否则 `as u32` 会静默截断，使对端按截断后的长度读取导致协议失步。
    let len = u32::try_from(data.len()).map_err(|_| {
        ActantError::Network(format!(
            "write_length_prefixed: data len {} exceeds u32::MAX",
            data.len()
        ))
    })?;
    send.write_all(&len.to_be_bytes())
        .await
        .map_err(|e| ActantError::Network(format!("write length prefix: {e}")))?;
    send.write_all(data)
        .await
        .map_err(|e| ActantError::Network(format!("write payload: {e}")))?;
    Ok(())
}

async fn read_length_prefixed(
    recv: &mut RecvStream,
    max_size: usize,
) -> crate::common::Result<Vec<u8>> {
    let mut len_buf = [0u8; LEN_PREFIX_SIZE];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(|e| ActantError::Network(format!("read length prefix: {e}")))?;
    let len = u32::from_be_bytes(len_buf) as usize;

    if len > max_size {
        return Err(ActantError::Network(format!(
            "message frame too large: {} > {}",
            len, max_size
        )));
    }

    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| ActantError::Network(format!("read payload: {e}")))?;
    Ok(buf)
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/network.rs"]
mod tests;
