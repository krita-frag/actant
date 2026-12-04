//! 测试辅助工具（仅测试构建或 `test-support` feature 编译）。
//!
//! 为多个模块的单测提供共享的 mock 基础设施，避免在每个测试模块内
//! 重复实现 `Transport` / 容量跟踪等桩。遵循 AGENTS.md「生产代码禁止
//! 桩函数与 Mock」——本文件只在 `cfg(test)` 或 `test-support` feature 下
//! 编译，门禁在 `src/lib.rs`。
//!
//! 本文件同时导出可复用的**契约测试**（`assert_scheduler_contract` /
//! `assert_transport_contract` / `assert_event_log_contract` /
//! `assert_dispatcher_contract` / `assert_direct_request_leg` /
//! `assert_blob_fetch_contract`）：第三方实现对应 trait 时可直接调用，
//! 把文档里的语义承诺跑成断言。
//!
//! 替身命名法：`Mock*` = 记录调用的最小桩（断言交互序列，不做真实工作）；
//! `Memory*` = 可工作的进程内实现（跑真实链路，如 [`MemoryFabric`]）；
//! `Recording*` = 可观测的写回端（配合 `recording_response_channel` 断言应答
//! 内容）。同一文件里三种角色的边界：桩验证「谁调了什么」，可工作实现验证
//! 「链路是否成立」。
//!
//! 另含 [`MemoryFabricHub`]：进程内可工作的整层通信实现（地址即节点 ID、
//! 不占端口），用于在单进程里跑真实的双节点链路，也是「`Transport` 是整层
//! fabric 端口」的验收载体（示例见 `examples/memory_fabric.rs`）。

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::common::{ActantError, BlobHash, NodeId, Result, TaskDefinition, TaskId};
use crate::runtime::blobs::{BlobFetch, BlobStream};
use crate::runtime::dispatcher::{CancelFlag, TaskDispatcher};
use crate::runtime::network::{
    DirectRequest, DirectResponse, DirectResponseChannel, ListenAddresses, NetworkEvent, PeerId,
    ResponseSink, Transport,
};
use crate::runtime::state::log::EventLog;
use crate::runtime::workflow::Scheduler;

// Mock transport 广播记录类型。
type BroadcastLog = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// 记录所有 `broadcast` 调用的最小 `Transport` 桩。
///
/// - `broadcasts`：按调用顺序记录 `(topic, data)`。
/// - `subscribed`：记录 `subscribe` 调用过的 topic。
///
/// 其余方法返回默认值或 `None`；足以支撑不依赖真实网络的纯逻辑测试。
/// 直连应答不在本类型上观测——应答走 `DirectResponseChannel` 自己的 sink，
/// 测试用 [`recording_response_channel`] 直接断言。
#[derive(Clone)]
pub struct MockTransport {
    pub node_id: NodeId,
    pub local_peer_id: String,
    pub broadcasts: BroadcastLog,
    pub subscribed: Arc<Mutex<Vec<String>>>,
    /// `send_direct_request` 的应答。`None`（默认）表示对端不响应（返回错误），
    /// 用于模拟不可达对端；设为 `Some(Pong)` 即模拟存活对端。
    pub direct_request_response: Arc<Mutex<Option<DirectResponse>>>,
}

#[allow(dead_code)]
impl MockTransport {
    pub fn new(node_id: &str) -> Self {
        Self {
            node_id: NodeId::from(node_id.to_string()),
            local_peer_id: format!("peer-{}", node_id),
            broadcasts: Arc::new(Mutex::new(Vec::new())),
            subscribed: Arc::new(Mutex::new(Vec::new())),
            direct_request_response: Arc::new(Mutex::new(None)),
        }
    }

    /// 设置所有 `send_direct_request` 的应答（用于存活探测等请求-响应测试）。
    pub fn with_direct_request_response(&self, response: DirectResponse) {
        *self.direct_request_response.lock() = Some(response);
    }

    /// 返回至今记录到的广播次数。
    pub fn broadcast_count(&self) -> usize {
        self.broadcasts.lock().len()
    }

    /// 返回最近一次广播的 `(topic, data)`（若有）。
    pub fn last_broadcast(&self) -> Option<(String, Vec<u8>)> {
        self.broadcasts.lock().last().cloned()
    }

    /// 返回是否已订阅给定 topic。
    pub fn subscribed_to(&self, topic: &str) -> bool {
        self.subscribed.lock().iter().any(|t| t == topic)
    }
}

/// 直连应答记录表。
pub type ResponseLog = Arc<Mutex<Vec<DirectResponse>>>;

/// 记录直连应答的 sink（测试用）。
pub struct RecordingResponseSink(ResponseLog);

#[async_trait::async_trait]
impl ResponseSink for RecordingResponseSink {
    async fn send(self: Box<Self>, response: DirectResponse) -> Result<()> {
        self.0.lock().push(response);
        Ok(())
    }
}

/// 构造一个把应答写进 `ResponseLog` 的直连通道，供测试断言"回了什么"。
///
/// 这是测试观测应答的正确位置：应答由通道自己的 sink 承担，与具体传输无关，
/// 因此不需要给 `Transport` 增加一个只为测试存在的转发方法。
pub fn recording_response_channel() -> (DirectResponseChannel, ResponseLog) {
    let log: ResponseLog = Arc::new(Mutex::new(Vec::new()));
    let channel = DirectResponseChannel::from_sink(RecordingResponseSink(Arc::clone(&log)));
    (channel, log)
}

#[async_trait::async_trait]
impl Transport for MockTransport {
    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn local_peer_id(&self) -> &str {
        &self.local_peer_id
    }

    async fn broadcast(&self, topic: &str, data: Vec<u8>) -> Result<()> {
        self.broadcasts.lock().push((topic.to_string(), data));
        Ok(())
    }

    async fn subscribe(&self, topic: &str) -> Result<()> {
        self.subscribed.lock().push(topic.to_string());
        Ok(())
    }

    async fn recv_event(&self) -> Option<NetworkEvent> {
        None
    }

    async fn dial(&self, _addr: &str) -> Result<()> {
        Ok(())
    }

    async fn add_gossip_peer(&self, _peer_id: &str) -> Result<()> {
        Ok(())
    }

    fn listen_addresses(&self) -> Result<ListenAddresses> {
        Ok(ListenAddresses {
            endpoint_id: self.local_peer_id.clone(),
            relay_url: None,
            direct_addrs: Vec::new(),
            endpoint_addr: self.local_peer_id.clone(),
        })
    }

    async fn send_direct_request(
        &self,
        _peer_id_str: &str,
        _request: &DirectRequest,
    ) -> Result<DirectResponse> {
        match self.direct_request_response.lock().clone() {
            Some(response) => Ok(response),
            None => Err(ActantError::Internal(
                "MockTransport: send_direct_request not implemented".into(),
            )),
        }
    }

    async fn discover_peers(&self) -> Result<Vec<crate::runtime::network::PeerId>> {
        Ok(Vec::new())
    }

    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

/// 最小 `Scheduler` 桩：所有操作返回空/默认值，不持有真实队列。
///
/// 适用于不需要真实调度行为的单测（如验证 Worker 的 builder / getter / shutdown）。
/// 遵循 AGENTS.md「生产代码禁止桩函数与 Mock」——本类型仅编译进 test 构建产物。
pub struct MockScheduler {
    closed: Arc<std::sync::atomic::AtomicBool>,
}

#[allow(dead_code)]
impl MockScheduler {
    pub fn new() -> Self {
        Self {
            closed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }
}

impl Default for MockScheduler {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl crate::runtime::workflow::Scheduler for MockScheduler {
    async fn enqueue(
        &self,
        _task: crate::common::TaskDefinition,
    ) -> std::result::Result<(), crate::common::ActantError> {
        Ok(())
    }

    async fn enqueue_batch(
        &self,
        _tasks: Vec<crate::common::TaskDefinition>,
    ) -> std::result::Result<(), crate::runtime::workflow::EnqueueFailure> {
        Ok(())
    }

    async fn try_dequeue(&self) -> Result<Option<crate::common::TaskDefinition>> {
        Ok(None)
    }

    async fn dequeue_batch(&self, _limit: usize) -> Result<Vec<crate::common::TaskDefinition>> {
        Ok(Vec::new())
    }

    fn close(&self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    async fn remove_workflow_tasks(&self, _workflow_id: &crate::common::WorkflowId) -> usize {
        0
    }
}

// ── 可复用契约测试 ──

/// 构造契约测试用任务。
///
/// `priority` 仅对 priority 调度器有意义；FIFO 调度器按入队顺序消费。
pub fn contract_task(name: &str, priority: i32) -> TaskDefinition {
    TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::generate(),
        name: name.to_string(),
        payload: Vec::new(),
        workflow_id: None,
        target_node: None,
        origin_node: None,
        retry_policy: None,
        priority,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    }
}

/// 断言 `EventLog` 契约：追加/游标/批量/话题隔离。
///
/// 适用于生产实现（`LmdbEventLog`）与第三方实现；调用前 `topic` 必须不存在。
/// 不覆盖 `trim_absorbed` 的保留策略（与具体存储形态相关，由实现自测）。
pub fn assert_event_log_contract<E: EventLog + ?Sized>(log: &E, topic: &str) {
    assert!(
        log.read_after(topic, None)
            .expect("read_after on fresh topic must succeed")
            .is_empty(),
        "fresh topic must be empty"
    );

    let first = log.append(topic, b"one").expect("append must succeed");
    let second = log.append(topic, b"two").expect("append must succeed");
    assert!(second > first, "event ids must increase");

    let all = log
        .read_after(topic, None)
        .expect("read_after must succeed");
    assert_eq!(all.len(), 2, "read_after(None) must return every event");
    assert_eq!(all[0].id, first);
    assert_eq!(all[1].id, second);
    assert_eq!(all[0].payload, b"one");
    assert_eq!(all[1].payload, b"two");

    let tail = log
        .read_after(topic, Some(&first))
        .expect("read_after must succeed");
    assert_eq!(tail.len(), 1, "cursor must be exclusive");
    assert_eq!(tail[0].id, second);
    assert!(
        log.read_after(topic, Some(&second))
            .expect("read_after must succeed")
            .is_empty(),
        "reading after the last id must be empty"
    );

    let batch = log
        .append_events(&[(topic, b"a"), (topic, b"b")])
        .expect("append_events must succeed");
    assert_eq!(
        batch.len(),
        2,
        "append_events must return one id per payload"
    );
    assert!(batch[0] > second && batch[1] > batch[0]);
    assert_eq!(
        log.read_after(topic, None)
            .expect("read_after must succeed")
            .len(),
        4,
        "batch append must be visible atomically"
    );

    assert!(
        log.list_topics()
            .expect("list_topics must succeed")
            .iter()
            .any(|name| name == topic),
        "list_topics must contain the written topic"
    );
    assert!(
        log.read_after("contract-unknown-topic", None)
            .expect("unknown topic must read empty")
            .is_empty(),
        "unknown topic must be empty"
    );
}

/// 断言调度器满足 `Scheduler` 的公共语义契约。
///
/// 覆盖文档承诺的五件事：计数自洽、出队语义、批量出队、按工作流撤销、
/// `close` 的幂等与 drain 行为。适用于生产实现（`TaskQueue`）与第三方实现；
/// `MockScheduler` 只是空桩，不满足本契约。
///
/// 调用前调度器必须为空且未关闭。
pub async fn assert_scheduler_contract<S: Scheduler + ?Sized>(scheduler: &S) {
    // 「起始未关闭」以入队被接受为证（trait 不暴露 is_closed）。
    // 空队列语义以出队行为为准（`len`/`is_empty` 已随接口收缩删除）。
    assert!(
        scheduler
            .try_dequeue()
            .await
            .expect("dequeue must succeed")
            .is_none(),
        "fresh scheduler must dequeue None"
    );

    let Ok(()) = scheduler.enqueue(contract_task("contract-single", 0)).await else {
        panic!("open scheduler must accept enqueue");
    };
    let Some(first) = scheduler.try_dequeue().await.expect("dequeue must succeed") else {
        panic!("queued task must be dequeueable");
    };
    assert_eq!(first.name, "contract-single");
    assert!(
        scheduler
            .try_dequeue()
            .await
            .expect("dequeue must succeed")
            .is_none(),
        "queue must be empty after dequeue"
    );

    let Ok(()) = scheduler
        .enqueue_batch(vec![
            contract_task("contract-batch-a", 1),
            contract_task("contract-batch-b", 2),
        ])
        .await
    else {
        panic!("open scheduler must accept enqueue_batch");
    };
    let batch = scheduler
        .dequeue_batch(10)
        .await
        .expect("dequeue_batch must succeed");
    assert_eq!(batch.len(), 2, "dequeue_batch must return all queued tasks");
    assert!(scheduler
        .try_dequeue()
        .await
        .expect("dequeue must succeed")
        .is_none());

    // 按工作流撤销：只移除目标工作流的任务，直提任务（`workflow_id` 为 `None`）保留。
    let workflow = crate::common::WorkflowId::from("contract-wf");
    let mut scoped_a = contract_task("contract-scoped-a", 0);
    scoped_a.workflow_id = Some(workflow.clone());
    let mut scoped_b = contract_task("contract-scoped-b", 0);
    scoped_b.workflow_id = Some(workflow.clone());
    let Ok(()) = scheduler
        .enqueue_batch(vec![
            scoped_a,
            scoped_b,
            contract_task("contract-standalone", 0),
        ])
        .await
    else {
        panic!("open scheduler must accept enqueue_batch");
    };
    assert_eq!(
        scheduler.remove_workflow_tasks(&workflow).await,
        2,
        "remove_workflow_tasks must remove every queued task of the workflow"
    );
    let survivors = scheduler
        .dequeue_batch(10)
        .await
        .expect("dequeue_batch must succeed");
    assert_eq!(
        survivors.len(),
        1,
        "tasks of other workflows (and standalone tasks) must survive"
    );
    assert_eq!(survivors.len(), 1);
    assert_eq!(survivors[0].name, "contract-standalone");
    assert_eq!(
        scheduler.remove_workflow_tasks(&workflow).await,
        0,
        "removing an absent workflow must report 0 and touch nothing"
    );

    // 关闭语义的最后一段：`close` 不得清空已排队任务。
    let Ok(()) = scheduler
        .enqueue(contract_task("contract-retained", 0))
        .await
    else {
        panic!("open scheduler must accept enqueue");
    };
    scheduler.close();
    scheduler.close();

    assert!(
        scheduler
            .enqueue(contract_task("contract-rejected", 0))
            .await
            .is_err(),
        "closed scheduler must reject enqueue"
    );
    let rejected = scheduler
        .enqueue_batch(vec![contract_task("contract-rejected-batch", 0)])
        .await
        .expect_err("closed scheduler must reject enqueue_batch");
    assert_eq!(
        rejected.unconsumed.len(),
        1,
        "拒绝整批时必须把任务全部报告为未入队"
    );

    let Some(retained) = scheduler.try_dequeue().await.expect("dequeue must succeed") else {
        panic!("close must retain already queued tasks");
    };
    assert_eq!(retained.name, "contract-retained");
    assert!(
        scheduler
            .try_dequeue()
            .await
            .expect("dequeue must succeed")
            .is_none(),
        "closed queue must be drained after the retained task is taken"
    );
}

/// 断言传输实现满足 `Transport` 的公共语义契约。
///
/// 覆盖身份、订阅幂等、广播、地址可见性、peer 查询与关闭幂等。测试替身
/// （`MockTransport`）与自定义传输都应满足。
pub async fn assert_transport_contract<T: Transport + ?Sized>(transport: &T, probe_topic: &str) {
    assert!(
        !transport.node_id().as_str().is_empty(),
        "transport must expose a non-empty node id"
    );
    assert!(
        !transport.local_peer_id().is_empty(),
        "transport must expose a non-empty local peer id"
    );

    let Ok(()) = transport.subscribe(probe_topic).await else {
        panic!("transport must accept subscribe");
    };
    let Ok(()) = transport.subscribe(probe_topic).await else {
        panic!("repeated subscribe must be tolerated");
    };
    let Ok(()) = transport.broadcast(probe_topic, b"contract".to_vec()).await else {
        panic!("transport must broadcast on a subscribed topic");
    };

    let Ok(addrs) = transport.listen_addresses() else {
        panic!("transport must expose listen addresses");
    };
    assert!(
        !addrs.endpoint_id.is_empty(),
        "listen addresses must carry an endpoint id"
    );

    if transport.discover_peers().await.is_err() {
        panic!("discover_peers must not fail for a healthy transport");
    }

    let Ok(()) = transport.shutdown().await else {
        panic!("transport must shut down cleanly");
    };
    let Ok(()) = transport.shutdown().await else {
        panic!("repeated shutdown must be tolerated");
    };
}

/// 直连请求-应答腿的契约：`requester` 向 `responder` 的 peer 发 [`DirectRequest::Ping`]，
/// 必须在 `MEMORY_FABRIC_REQUEST_TIMEOUT` 内拿回 [`DirectResponse::Pong`]。
///
/// 应答腿是跨节点任务分发 / 结果回传 / 存活探测的承重路径，且 **不在**
/// [`assert_transport_contract`] 的覆盖范围（它只验无对端也能跑的无状态腿）。
/// 实现方需要两个端点：`responder` 侧由本契约自己驱动 `recv_event` 循环——
/// 任何消费 `NetworkEvent::DirectRequest` 的组件（运行时事件循环、测试替身）
/// 都扮演同一角色，收到 `Ping` 回 `Pong`、其他请求回 `Error`。
pub async fn assert_direct_request_leg<T: Transport + ?Sized>(
    requester: &T,
    responder: &T,
    responder_peer_id: &str,
) {
    let responder_loop = async {
        while let Some(NetworkEvent::DirectRequest {
            request, channel, ..
        }) = responder.recv_event().await
        {
            let response = match *request {
                DirectRequest::Ping => DirectResponse::Pong,
                other => DirectResponse::Error {
                    message: format!("contract responder: unexpected {other:?}"),
                },
            };
            let _ = channel.send_response(response).await;
        }
    };
    let roundtrip = async {
        tokio::select! {
            response = requester.send_direct_request(responder_peer_id, &DirectRequest::Ping) => response,
            _ = responder_loop => panic!("responder event loop ended before answering"),
        }
    };
    let response = tokio::time::timeout(MEMORY_FABRIC_REQUEST_TIMEOUT, roundtrip)
        .await
        .expect("direct request must be answered within the contract timeout")
        .expect("direct request must not fail on a healthy transport pair");
    assert!(
        matches!(response, DirectResponse::Pong),
        "Ping must be answered with Pong, got {response:?}"
    );
}

/// blob 拉取句柄的契约：块序保持、内容逐字节等于 `expected`、EOF 幂等、
/// `close` 幂等（连续调用不 panic）。
///
/// 第三方 fabric 实现 `Transport::blob_fetch` 时用它自证「逐块交付已校验数据」
/// ——实现方在自己的 `blob_fetch` 里返回 `BlobFetch::from_stream(...)`，把句柄
/// 交给本契约。错误后收敛为结束态的语义依赖人为错误注入，由 crate 内
/// scripted-stream 单测覆盖，不在本契约（无法对任意实现注入故障）。
pub async fn assert_blob_fetch_contract(
    mut fetch: crate::runtime::blobs::BlobFetch,
    expected: &[u8],
) {
    let mut got = Vec::new();
    while let Some(chunk) = fetch.next_chunk().await {
        got.extend_from_slice(&chunk.expect("every chunk must be Ok on a healthy stream"));
    }
    assert_eq!(
        got, expected,
        "chunks must reassemble to the expected bytes, in order"
    );
    assert!(fetch.next_chunk().await.is_none(), "EOF must be idempotent");
    fetch.close();
    fetch.close();
}

/// [`TaskDispatcher`] 契约的行为探针。
///
/// dispatcher 的语义依赖载荷解释权（核心不解释 payload，实现方自定义任务
/// 如何执行），因此契约无法凭空构造任务——由实现方按以下语义提供两个探针：
///
/// - `instant`：**立即返回**（不做任何有意义的等待）；
/// - `long`：**运行明显超过契约传入的短超时**（用于验证硬超时强杀与取消
///   宽限两条语义），且响应 `cancel_flag`（协作取消）。
pub struct DispatcherProbes {
    pub instant: TaskDefinition,
    pub long: TaskDefinition,
}

/// [`TaskDispatcher`] 契约：语义结局、硬超时有界、取消有界、关闭后拒绝。
///
/// 四条断言对应 trait 文档承诺的四件事：
/// 1. 正常派发返回 `Ok(TaskOutcome)`——语义结局而非原始字节；instant 探针
///    必须落在 `Completed`。
/// 2. 硬超时强杀有界：超过 `short_timeout` 的任务在超时后**有限时间内**
///    以 `Err` 结束（基础设施故障），不得悬挂、不得把超时记成 `Completed`。
/// 3. 取消有界且尊重终态：派发前请求取消的任务在有限时间内到达
///    `Cancelled` 或 `Err`（协作取消成功 / 宽限后强杀兜底）——`Completed`
///    说明取消通道失效。
/// 4. `shutdown` 后拒绝新派发（`Err`）且自身幂等。
///
/// 注意第 4 条会关闭 dispatcher：契约运行后实现不可再用。
pub async fn assert_dispatcher_contract<D: TaskDispatcher + ?Sized>(
    dispatcher: &D,
    probes: &DispatcherProbes,
    short_timeout: std::time::Duration,
) {
    use std::time::Duration;

    // 1) 正常派发：语义结局。
    let outcome = dispatcher
        .dispatch(&probes.instant, CancelFlag::new(), Duration::from_secs(30))
        .await
        .expect("dispatch of an instant task must not fail on a healthy dispatcher");
    assert!(
        matches!(outcome, crate::common::TaskOutcome::Completed(_)),
        "an instant task must end as Completed, got {outcome:?}"
    );

    // 2) 硬超时：有界 + Err。
    let started = std::time::Instant::now();
    let result = dispatcher
        .dispatch(&probes.long, CancelFlag::new(), short_timeout)
        .await;
    let elapsed = started.elapsed();
    assert!(
        elapsed <= short_timeout + Duration::from_secs(5),
        "hard timeout must be enforced promptly: dispatch returned after {elapsed:?} (short_timeout = {short_timeout:?})"
    );
    assert!(
        result.is_err(),
        "a task exceeding its hard timeout must end as an infrastructure Err, got {result:?}"
    );

    // 3) 取消：有界 + 非 Completed。
    let cancel = CancelFlag::new();
    cancel.request(0);
    let started = std::time::Instant::now();
    let outcome = dispatcher
        .dispatch(&probes.long, cancel, Duration::from_secs(30))
        .await;
    let elapsed = started.elapsed();
    assert!(
        elapsed <= Duration::from_secs(10),
        "a cancelled task must terminate within the grace bound, took {elapsed:?}"
    );
    if let Ok(outcome) = outcome {
        assert!(
            !matches!(outcome, crate::common::TaskOutcome::Completed(_)),
            "a task whose cancel was requested before dispatch must not end as Completed, got {outcome:?}"
        );
    }

    // 4) 关闭后拒绝 + 幂等。
    dispatcher.shutdown();
    let result = dispatcher
        .dispatch(&probes.instant, CancelFlag::new(), Duration::from_secs(30))
        .await;
    assert!(
        result.is_err(),
        "dispatch after shutdown must be rejected, got {result:?}"
    );
    dispatcher.shutdown();
}

// ───────────────────────── 进程内 fabric（可工作的整层实现） ─────────────────────────

/// 直连请求-响应的应答超时：与 `NetworkConfig::direct_request_timeout_ms`
/// 同量级，够长以覆盖正常处理，够短以免测试挂死。
const MEMORY_FABRIC_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// 进程内 fabric 总线：节点注册表 + 话题订阅表。
///
/// 与 [`MockTransport`] 的区别：这是**可工作的整层通信实现**——广播真的投递给
/// 其它节点，直连请求真的拿到响应，节点之间真的能互相路由任务与回传结果。
/// 用途是验证「换掉整层通信后运行时仍成立」，而不是记录调用序列。
///
/// 一个进程内可以有任意多个 [`MemoryFabric`] 挂到同一个 hub 上：地址即节点 ID，
/// 不占端口、不建连接，因此可以在单元测试与示例里跑真实的双节点工作流。
pub struct MemoryFabricHub {
    inner: Mutex<HubInner>,
}

#[derive(Default)]
struct HubInner {
    /// 地址 → 投递通道。
    nodes: HashMap<String, mpsc::Sender<NetworkEvent>>,
    /// 话题 → 订阅者地址集合。
    topics: HashMap<String, HashSet<String>>,
    /// `(持有节点地址, 内容哈希)` → 内容。按节点分键，使 `blob_fetch(node, ..)`
    /// 的寻址语义与真实 fabric 一致（不是「全局一坨 blob」）。
    blobs: HashMap<(String, [u8; 32]), Arc<Vec<u8>>>,
}

impl Default for MemoryFabricHub {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryFabricHub {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HubInner::default()),
        }
    }

    /// 注册一个节点并返回它的传输句柄。地址 = `node_id`。
    ///
    /// 注册即生效（早于 Runtime 启动），因此对端可以在本节点 worker 起来之前
    /// 就解析到地址、发出请求。
    pub fn connect(self: &Arc<Self>, node_id: &str) -> Arc<MemoryFabric> {
        let (tx, rx) = mpsc::channel(1024);
        self.inner
            .lock()
            .nodes
            .insert(node_id.to_string(), tx.clone());
        Arc::new(MemoryFabric {
            node_id: NodeId::from(node_id.to_string()),
            addr: node_id.to_string(),
            hub: Arc::clone(self),
            tx,
            rx: tokio::sync::Mutex::new(rx),
            subscriptions: Mutex::new(HashSet::new()),
            closed: AtomicBool::new(false),
            blobs_enabled: AtomicBool::new(true),
        })
    }

    fn unregister(&self, addr: &str) {
        let mut inner = self.inner.lock();
        inner.nodes.remove(addr);
        for subscribers in inner.topics.values_mut() {
            subscribers.remove(addr);
        }
    }

    fn subscribe(&self, addr: &str, topic: &str) {
        self.inner
            .lock()
            .topics
            .entry(topic.to_string())
            .or_default()
            .insert(addr.to_string());
    }

    /// 向话题的全部订阅者（除发送方）投递；返回成功入队的接收方数量。
    fn broadcast(&self, from: &str, topic: &str, data: Vec<u8>) -> usize {
        let targets: Vec<mpsc::Sender<NetworkEvent>> = {
            let inner = self.inner.lock();
            inner
                .topics
                .get(topic)
                .map(|subscribers| {
                    subscribers
                        .iter()
                        .filter(|addr| addr.as_str() != from)
                        .filter_map(|addr| inner.nodes.get(addr).cloned())
                        .collect()
                })
                .unwrap_or_default()
        };
        targets
            .into_iter()
            .filter(|tx| {
                // 队列满即丢弃：与 iroh gossip 一致的尽力而为语义，慢节点不能
                // 反压整个 fabric。
                tx.try_send(NetworkEvent::Message(
                    crate::runtime::network::NetworkMessage {
                        topic: topic.to_string(),
                        data: data.clone(),
                    },
                ))
                .is_ok()
            })
            .count()
    }

    fn deliver(&self, addr: &str, event: NetworkEvent) -> bool {
        let tx = self.inner.lock().nodes.get(addr).cloned();
        match tx {
            Some(tx) => tx.try_send(event).is_ok(),
            None => false,
        }
    }

    fn peers_of(&self, addr: &str) -> Vec<PeerId> {
        self.inner
            .lock()
            .nodes
            .keys()
            .filter(|candidate| candidate.as_str() != addr)
            .map(|candidate| PeerId(candidate.clone()))
            .collect()
    }

    /// 发出一次直连请求并等待对端应答。
    async fn request(
        &self,
        from: &str,
        peer: &str,
        request: DirectRequest,
    ) -> Result<DirectResponse> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let event = NetworkEvent::DirectRequest {
            peer_id: from.to_string(),
            request: Box::new(request),
            channel: DirectResponseChannel::from_sink(OneShotSink(Some(tx))),
        };
        if !self.deliver(peer, event) {
            return Err(ActantError::Network(format!(
                "memory fabric: peer '{peer}' is not registered or its event queue is full"
            )));
        }
        match tokio::time::timeout(MEMORY_FABRIC_REQUEST_TIMEOUT, rx).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(_)) => Err(ActantError::Network(format!(
                "memory fabric: peer '{peer}' dropped the response channel without replying"
            ))),
            Err(_) => Err(ActantError::Timeout(format!(
                "memory fabric: direct request to '{peer}' timed out after {MEMORY_FABRIC_REQUEST_TIMEOUT:?}"
            ))),
        }
    }
}

/// 直连应答写回端：把 `DirectResponse` 交给请求方等待的 oneshot。
struct OneShotSink(Option<tokio::sync::oneshot::Sender<DirectResponse>>);

#[async_trait::async_trait]
impl ResponseSink for OneShotSink {
    async fn send(mut self: Box<Self>, response: DirectResponse) -> Result<()> {
        let Some(tx) = self.0.take() else {
            return Err(ActantError::Network(
                "memory fabric: response channel already consumed".into(),
            ));
        };
        tx.send(response).map_err(|_| {
            ActantError::Network("memory fabric: requester dropped before the reply".into())
        })
    }
}

/// 进程内 [`Transport`] 实现（见 [`MemoryFabricHub`]）。
///
/// 只实现 trait 的公共方法，不引用任何 `iroh` 类型——它是「整层通信可替换」
/// 的活证明：`RuntimeBuilder::with_transport` 注入后，任务分发、结果回传、
/// 心跳与取消广播都走这条内存总线。
pub struct MemoryFabric {
    node_id: NodeId,
    addr: String,
    hub: Arc<MemoryFabricHub>,
    tx: mpsc::Sender<NetworkEvent>,
    rx: tokio::sync::Mutex<mpsc::Receiver<NetworkEvent>>,
    subscriptions: Mutex<HashSet<String>>,
    closed: AtomicBool,
    /// blob 通道开关：默认开。关掉用于验「无 blob 通道」的能力缺失路径。
    blobs_enabled: AtomicBool,
}

impl MemoryFabric {
    /// 打开/关闭本节点的 blob 通道。
    ///
    /// 关闭后 `supports_blobs` 返回 `false`，`blob_store` / `blob_fetch` 报
    /// `Config` 错误——模拟「fabric 没有 blob 侧车」的部署。用于验证结算路径
    /// 在能力缺失时 fail-fast 而不是静默内联后挂起。
    pub fn set_blobs_enabled(&self, enabled: bool) {
        self.blobs_enabled.store(enabled, Ordering::Release);
    }
}

#[async_trait::async_trait]
impl Transport for MemoryFabric {
    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn local_peer_id(&self) -> &str {
        &self.addr
    }

    async fn broadcast(&self, topic: &str, data: Vec<u8>) -> Result<()> {
        if !self.subscriptions.lock().contains(topic) {
            return Err(ActantError::Network(format!(
                "memory fabric: broadcast on unsubscribed topic '{topic}'"
            )));
        }
        self.hub.broadcast(&self.addr, topic, data);
        Ok(())
    }

    async fn subscribe(&self, topic: &str) -> Result<()> {
        // 幂等：重复订阅不得重复注册（否则同一消息会被投递多次）。
        if self.subscriptions.lock().insert(topic.to_string()) {
            self.hub.subscribe(&self.addr, topic);
        }
        Ok(())
    }

    fn inject_local_event(&self, event: NetworkEvent) -> bool {
        self.tx.try_send(event).is_ok()
    }

    async fn recv_event(&self) -> Option<NetworkEvent> {
        if self.closed.load(Ordering::Acquire) {
            return None;
        }
        self.rx.lock().await.recv().await
    }

    async fn dial(&self, _addr: &str) -> Result<()> {
        // 共享总线：节点在 connect 时已互相可见，拨号无事可做。
        Ok(())
    }

    async fn add_gossip_peer(&self, _peer_id: &str) -> Result<()> {
        Ok(())
    }

    fn listen_addresses(&self) -> Result<ListenAddresses> {
        Ok(ListenAddresses {
            endpoint_id: self.addr.clone(),
            relay_url: None,
            direct_addrs: vec![self.addr.clone()],
            endpoint_addr: self.addr.clone(),
        })
    }

    async fn send_direct_request(
        &self,
        peer_id_str: &str,
        request: &DirectRequest,
    ) -> Result<DirectResponse> {
        self.hub
            .request(&self.addr, peer_id_str, request.clone())
            .await
    }

    async fn discover_peers(&self) -> Result<Vec<PeerId>> {
        Ok(self.hub.peers_of(&self.addr))
    }

    async fn shutdown(&self) -> Result<()> {
        self.closed.store(true, Ordering::Release);
        self.hub.unregister(&self.addr);
        Ok(())
    }

    // ── blob 通道（内存实现） ──
    // 没有 fs 存储，因此 `blobs()` 保持 `None`；能力由 `supports_blobs` 显式
    // 声明。这条组合正是 `supports_blobs` 存在的理由：把「有 blob 通道」与
    // 「有本地 fs 目录」解耦。

    fn supports_blobs(&self) -> bool {
        self.blobs_enabled.load(Ordering::Acquire)
    }

    async fn blob_store(&self, data: Vec<u8>) -> Result<BlobHash> {
        if !self.supports_blobs() {
            return Err(ActantError::Config(
                "blob channel is disabled on this fabric".into(),
            ));
        }
        let hash = BlobHash::from_bytes(*blake3::hash(&data).as_bytes());
        self.hub
            .inner
            .lock()
            .blobs
            .insert((self.addr.clone(), *hash.as_bytes()), Arc::new(data));
        Ok(hash)
    }

    async fn blob_fetch(&self, node: &NodeId, hash: BlobHash) -> Result<BlobFetch> {
        if !self.supports_blobs() {
            return Err(ActantError::Config(
                "blob channel is disabled on this fabric".into(),
            ));
        }
        let data = self
            .hub
            .inner
            .lock()
            .blobs
            .get(&(node.as_str().to_string(), *hash.as_bytes()))
            .cloned()
            .ok_or_else(|| {
                ActantError::NotFound(format!("blob {hash} not found on node {node}"))
            })?;
        Ok(BlobFetch::from_stream(Box::new(MemoryBlobStream {
            data,
            offset: 0,
        })))
    }
}

/// 内存 fabric 的 blob 数据源：按固定块长切片交付。
///
/// 与 iroh 实现的差别只有「块从哪来」——这正是 [`BlobStream`] 要抽象的边界。
struct MemoryBlobStream {
    data: Arc<Vec<u8>>,
    offset: usize,
}

#[async_trait::async_trait]
impl BlobStream for MemoryBlobStream {
    async fn next_chunk(&mut self) -> Result<Option<bytes::Bytes>> {
        const CHUNK: usize = 64 * 1024;
        if self.offset >= self.data.len() {
            return Ok(None);
        }
        let end = (self.offset + CHUNK).min(self.data.len());
        let chunk = bytes::Bytes::copy_from_slice(&self.data[self.offset..end]);
        self.offset = end;
        Ok(Some(chunk))
    }

    fn total_size(&self) -> u64 {
        self.data.len() as u64
    }
}
