//! Unit tests extracted from `src/runtime/workflow/runtime/network_router.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use crate::common::{
    ActorId, ActorMessage, ActorMessageResult, NodeId, TaskCompletion, TaskDefinition, TaskId,
    Topic, WireEnvelope, WireMessage, WireTaskOutcome, WorkflowId,
};
use crate::runtime::actor::{Actor, ActorSystem};
use crate::runtime::dispatcher::CancelFlag;
use crate::runtime::events::{TapEvent, TaskLifecycleEvent};
use crate::runtime::network::{
    DirectRequest, DirectResponse, DirectResponseChannel, ListenAddresses, NetworkEvent,
    NetworkMessage, PeerId, Transport,
};
use crate::runtime::workflow::Scheduler;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

// ───────────────────────── Mock Transport ─────────────────────────

struct MockTransport {
    node_id: NodeId,
    local_peer_id: String,
    responses: StdMutex<Vec<(DirectResponseChannel, DirectResponse)>>,
}

impl MockTransport {
    fn new(node_id: &str, peer_id: &str) -> Self {
        Self {
            node_id: NodeId::from(node_id.to_string()),
            local_peer_id: peer_id.to_string(),
            responses: StdMutex::new(Vec::new()),
        }
    }

    fn take_responses(&self) -> Vec<(DirectResponseChannel, DirectResponse)> {
        std::mem::take(&mut *self.responses.lock().unwrap())
    }
}

#[async_trait::async_trait]
impl Transport for MockTransport {
    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn local_peer_id(&self) -> &str {
        &self.local_peer_id
    }

    async fn broadcast(&self, _topic: &str, _data: Vec<u8>) -> crate::common::Result<()> {
        Ok(())
    }

    async fn subscribe(&self, _topic: &str) -> crate::common::Result<()> {
        Ok(())
    }

    async fn recv_event(&self) -> Option<NetworkEvent> {
        None
    }

    async fn dial(&self, _addr: &str) -> crate::common::Result<()> {
        Ok(())
    }

    async fn add_gossip_peer(&self, _peer_id: &str) -> crate::common::Result<()> {
        Ok(())
    }

    fn listen_addresses(&self) -> crate::common::Result<ListenAddresses> {
        Err(crate::common::ActantError::Internal("mock".into()))
    }

    async fn send_direct_request(
        &self,
        _peer_id_str: &str,
        _request: DirectRequest,
    ) -> crate::common::Result<DirectResponse> {
        Err(crate::common::ActantError::Internal("mock".into()))
    }

    async fn send_direct_response(
        &self,
        channel: DirectResponseChannel,
        response: DirectResponse,
    ) -> crate::common::Result<()> {
        self.responses.lock().unwrap().push((channel, response));
        Ok(())
    }

    async fn discover_peers(&self) -> crate::common::Result<Vec<PeerId>> {
        Ok(vec![])
    }

    async fn shutdown(&self) -> crate::common::Result<()> {
        Ok(())
    }
}

// ───────────────────────── Mock Scheduler ─────────────────────────

struct MockScheduler {
    enqueued: StdMutex<Vec<TaskDefinition>>,
    closed: AtomicBool,
}

impl MockScheduler {
    fn new() -> Self {
        Self {
            enqueued: StdMutex::new(Vec::new()),
            closed: AtomicBool::new(false),
        }
    }
}

#[async_trait::async_trait]
impl Scheduler for MockScheduler {
    async fn enqueue(&self, task: TaskDefinition) -> crate::common::Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(crate::common::ActantError::Internal(
                "scheduler is closed".into(),
            ));
        }
        self.enqueued.lock().unwrap().push(task);
        Ok(())
    }

    async fn enqueue_batch(&self, tasks: Vec<TaskDefinition>) -> crate::common::Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(crate::common::ActantError::Internal(
                "scheduler is closed".into(),
            ));
        }
        self.enqueued.lock().unwrap().extend(tasks);
        Ok(())
    }

    async fn try_dequeue(&self) -> crate::common::Result<Option<TaskDefinition>> {
        let mut guard = self.enqueued.lock().unwrap();
        Ok(if guard.is_empty() {
            None
        } else {
            Some(guard.remove(0))
        })
    }

    async fn dequeue_batch(&self, limit: usize) -> crate::common::Result<Vec<TaskDefinition>> {
        let mut guard = self.enqueued.lock().unwrap();
        let count = guard.len().min(limit);
        Ok(guard.drain(..count).collect())
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    async fn remove_workflow_tasks(&self, _workflow_id: &crate::common::WorkflowId) -> usize {
        0
    }
}

// ───────────────────────── Echo Actor ─────────────────────────

struct EchoActor;

#[async_trait::async_trait]
impl Actor for EchoActor {
    fn actor_type(&self) -> &str {
        "echo"
    }

    async fn handle_message(
        &mut self,
        msg: ActorMessage,
    ) -> crate::common::Result<ActorMessageResult> {
        Ok(ActorMessageResult {
            message_id: msg.id,
            payload: vec![],
            error: None,
        })
    }
}

// ───────────────────────── Test Helpers ─────────────────────────

fn make_router(
    network: Arc<dyn Transport>,
    scheduler: Arc<dyn Scheduler>,
    actor_system: Option<Arc<ActorSystem>>,
) -> NetworkEventRouter {
    NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network,
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    })
}

fn make_task(name: &str) -> TaskDefinition {
    TaskDefinition {
        tags: Vec::new(),
        quota: None,
        pinned_target: false,
        id: TaskId::from(format!("task-{}", name)),
        name: name.to_string(),
        payload: Vec::new(),
        workflow_id: None,
        target_node: None,
        origin_node: None,
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    }
}

// ───────────────────────── Tests ─────────────────────────

#[tokio::test]
async fn handle_direct_dispatch_task_sends_ack() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let router = make_router(transport.clone(), scheduler, None);

    let task = make_task("direct");
    let channel = DirectResponseChannel::test_stub();
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-B".to_string(),
            request: Box::new(DirectRequest::DispatchTask { task: task.clone() }),
            channel,
        })
        .await;

    let responses = transport.take_responses();
    assert_eq!(responses.len(), 1);
    assert!(matches!(
        responses[0].1,
        DirectResponse::DispatchAck { accepted: true }
    ));
}

#[tokio::test]
async fn handle_direct_task_result_without_actor_publishes_event() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();
    let mut rx = result_rx;
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap,
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let channel = DirectResponseChannel::test_stub();
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-B".to_string(),
            request: Box::new(DirectRequest::TaskResult {
                workflow_id: WorkflowId::from("wf-1".to_string()),
                task_id: TaskId::from("t-1".to_string()),
                task_name: "tn".to_string(),
                outcome: WireTaskOutcome::Completed(vec![1, 2]),
                worker_node: NodeId::from("node-B".to_string()),
                attempt: 0,
            }),
            channel,
        })
        .await;

    let event = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
        .await
        .expect("event should be published")
        .expect("event bus should not be closed");
    assert!(matches!(
        event,
        TaskLifecycleEvent::TaskCompleted(TaskCompletion::Completed { .. })
    ));
}

/// 结果方向完整性回归（S1）：配置签名密钥的 origin 侧——
/// - 带有效 MAC 的 Completed 载荷：验签剥 MAC 后原字节投递；
/// - 未签名的裸载荷：不进 Python 反序列化，按 Failed 结算。
#[tokio::test]
async fn handle_task_result_completed_verifies_mac_when_key_configured() {
    let key = b"cluster-secret".to_vec();
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();
    let mut rx = result_rx;
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: key.clone(),
        network: transport,
        tap,
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let channel = DirectResponseChannel::test_stub();
    // 有效签名帧。
    let signed = crate::common::payload::sign(&key, vec![7, 8, 9]);
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-B".to_string(),
            request: Box::new(DirectRequest::TaskResult {
                workflow_id: WorkflowId::from("wf-mac".to_string()),
                task_id: TaskId::from("t-ok".to_string()),
                task_name: "tn".to_string(),
                outcome: WireTaskOutcome::Completed(signed),
                worker_node: NodeId::from("node-B".to_string()),
                attempt: 0,
            }),
            channel,
        })
        .await;

    let event = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
        .await
        .expect("signed event should be published")
        .expect("event bus should not be closed");
    match event {
        TaskLifecycleEvent::TaskCompleted(TaskCompletion::Completed { result, .. }) => {
            assert_eq!(
                result,
                vec![7, 8, 9],
                "MAC header must be stripped on delivery"
            );
        }
        other => panic!("expected completed with verified payload, got {other:?}"),
    }

    // 未签名裸帧：按 Failed 结算，载荷绝不投递。
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-B".to_string(),
            request: Box::new(DirectRequest::TaskResult {
                workflow_id: WorkflowId::from("wf-mac".to_string()),
                task_id: TaskId::from("t-bad".to_string()),
                task_name: "tn".to_string(),
                outcome: WireTaskOutcome::Completed(vec![1, 2, 3]),
                worker_node: NodeId::from("node-B".to_string()),
                attempt: 0,
            }),
            channel: DirectResponseChannel::test_stub(),
        })
        .await;

    let event = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
        .await
        .expect("unsigned event should settle as failed")
        .expect("event bus should not be closed");
    assert!(
        matches!(
            event,
            TaskLifecycleEvent::TaskFailed(TaskCompletion::Failed { ref error, .. })
                if error.contains("result MAC verification failed")
        ),
        "unsigned result must settle as MAC-failure, got {event:?}"
    );
}

#[tokio::test]
async fn handle_peer_connected_publishes_event() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let mut rx = tap.subscribe();
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap,
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    router
        .handle(NetworkEvent::PeerConnected {
            peer_id: "peer-B".to_string(),
        })
        .await;

    let event = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
        .await
        .expect("event should be published")
        .expect("event bus should not be closed");
    assert!(matches!(event, TapEvent::PeerConnected(ref s) if s.as_str() == "peer-B"));
}

#[tokio::test]
async fn handle_cancel_broadcast_sets_running_flag_only() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let cancel_flags: Arc<parking_lot::Mutex<HashMap<String, CancelFlag>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));
    let flag = crate::runtime::dispatcher::new_cancel_flag();
    cancel_flags
        .lock()
        .insert("t-cancel".to_string(), flag.clone());
    let cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, std::time::Instant>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap,
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags,
        cancelled_tasks: cancelled_tasks.clone(),
    });

    let broadcast = crate::common::wire::CancelBroadcast {
        task_id: TaskId::from("t-cancel".to_string()),
        workflow_id: WorkflowId::from("wf-1".to_string()),
    };
    let envelope = crate::common::wire::WireEnvelope::wrap(
        crate::common::wire::WireMessage::CancelBroadcast(broadcast),
    )
    .unwrap();
    let payload = postcard::to_allocvec(&envelope).unwrap();

    router
        .handle(NetworkEvent::Message(NetworkMessage {
            topic: "actant:cancel".to_string(),
            data: payload,
        }))
        .await;

    assert!(flag.is_cancelled());
    assert!(
        !cancelled_tasks.lock().contains_key("t-cancel"),
        "运行中的任务只置 flag；登记「派发前取消」条目会让 pending gauge 与实际不符"
    );
}

/// 无运行中 flag（任务仍在队列）时必须登记「派发前取消」条目，供派发前短路。
#[tokio::test]
async fn handle_cancel_broadcast_registers_queued_task() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, std::time::Instant>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: cancelled_tasks.clone(),
    });

    let broadcast = crate::common::wire::CancelBroadcast {
        task_id: TaskId::from("t-queued".to_string()),
        workflow_id: WorkflowId::from("wf-1".to_string()),
    };
    let envelope = crate::common::wire::WireEnvelope::wrap(
        crate::common::wire::WireMessage::CancelBroadcast(broadcast),
    )
    .unwrap();
    let payload = postcard::to_allocvec(&envelope).unwrap();

    router
        .handle(NetworkEvent::Message(NetworkMessage {
            topic: "actant:cancel".to_string(),
            data: payload,
        }))
        .await;

    assert!(
        cancelled_tasks.lock().contains_key("t-queued"),
        "排队中的任务必须登记，才能被派发前短路"
    );
}

#[tokio::test]
async fn handle_workflow_state_request_routes_to_dag_gossip_actor() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let actor_system = Arc::new(ActorSystem::new());
    let dag_gossip_id = ActorId::from("dag-gossip-node-A");
    actor_system
        .spawn(dag_gossip_id.clone(), EchoActor)
        .await
        .unwrap();

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: Some(actor_system.clone()),
        workflow_actor_id: None,
        dag_gossip_actor_id: Some(dag_gossip_id.clone()),
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let req = crate::common::wire::WorkflowStateRequest {
        workflow_id: WorkflowId::from("wf-1".to_string()),
        requesting_node: NodeId::from("node-B".to_string()),
        target_node: NodeId::from("node-A".to_string()),
    };
    let envelope =
        WireEnvelope::wrap(WireMessage::WorkflowStateRequest(req)).expect("wire envelope wrap");
    let payload = postcard::to_allocvec(&envelope).unwrap();

    router
        .handle(NetworkEvent::Message(NetworkMessage {
            topic: Topic::workflow_state_req().as_str().to_string(),
            data: payload,
        }))
        .await;
}

#[tokio::test]
async fn handle_direct_task_result_routes_to_workflow_actor() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let actor_system = Arc::new(ActorSystem::new());
    let workflow_actor_id = ActorId::from("workflow-node-A");
    actor_system
        .spawn(workflow_actor_id.clone(), EchoActor)
        .await
        .unwrap();

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport.clone(),
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: Some(actor_system.clone()),
        workflow_actor_id: Some(workflow_actor_id.clone()),
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let channel = DirectResponseChannel::test_stub();
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-B".to_string(),
            request: Box::new(DirectRequest::TaskResult {
                workflow_id: WorkflowId::from("wf-1".to_string()),
                task_id: TaskId::from("t-1".to_string()),
                task_name: "tn".to_string(),
                outcome: WireTaskOutcome::Completed(vec![1, 2]),
                worker_node: NodeId::from("node-B".to_string()),
                attempt: 0,
            }),
            channel,
        })
        .await;

    let responses = transport.take_responses();
    assert_eq!(responses.len(), 1);
    assert!(matches!(
        responses[0].1,
        DirectResponse::TaskResultAck { accepted: true }
    ));
}

#[tokio::test]
async fn handle_peer_disconnected_publishes_event() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let mut rx = tap.subscribe();
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap,
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    router
        .handle(NetworkEvent::PeerDisconnected {
            peer_id: "peer-B".to_string(),
        })
        .await;

    let event = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
        .await
        .expect("event should be published")
        .expect("event bus should not be closed");
    assert!(matches!(event, TapEvent::PeerDisconnected(ref s) if s.as_str() == "peer-B"));
}

#[tokio::test]
async fn handle_heartbeat_topic_dispatches_to_failover_manager() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let node_id = NodeId::from("node-A".to_string());
    let actor_system = Arc::new(ActorSystem::new());
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        node_id.clone(),
        transport.clone(),
        actor_system,
        ActorId::workflow(&node_id),
        crate::common::FailoverConfig::default(),
        None,
    ));

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: Some(failover.clone()),
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let hb = crate::common::NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: std::collections::BTreeMap::new(),
        platform: None,
        available_quotas: std::collections::BTreeMap::new(),
        node_id: NodeId::from("node-B".to_string()),
        active_workflows: vec![],
        timestamp_ms: crate::common::epoch_millis(),
        available_slots: 4,
        max_slots: 8,
        endpoint_addr: None,
        role: crate::common::NodeRole::Both,
        draining: false,
    };
    let envelope = WireEnvelope::wrap(WireMessage::NodeHeartbeat(hb)).expect("wire envelope wrap");
    let payload = postcard::to_allocvec(&envelope).unwrap();

    router
        .handle(NetworkEvent::Message(NetworkMessage {
            topic: Topic::heartbeat().as_str().to_string(),
            data: payload,
        }))
        .await;

    // 直连分发：FailoverManager 应登记 peer 及其容量视图。
    let peers = failover.get_peer_infos();
    let peer = peers
        .get(&NodeId::from("node-B".to_string()))
        .expect("peer should be registered from heartbeat");
    assert_eq!(peer.available_slots, 4);
    assert_eq!(peer.max_slots, 8);
}

#[tokio::test]
async fn handle_failover_topic_dispatches_claim_to_failover_manager() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let node_id = NodeId::from("node-A".to_string());
    let actor_system = Arc::new(ActorSystem::new());
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        node_id.clone(),
        transport.clone(),
        actor_system,
        ActorId::workflow(&node_id),
        crate::common::FailoverConfig::default(),
        None,
    ));

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: Some(failover.clone()),
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let claim = crate::common::OrchestratorClaim {
        node_id: NodeId::from("node-B".to_string()),
        workflow_id: WorkflowId::from("wf-1".to_string()),
        timestamp_ms: crate::common::epoch_millis(),
    };
    let envelope = WireEnvelope::wrap(WireMessage::SignedOrchestratorClaim(
        crate::common::SignedOrchestratorClaim {
            claim,
            signature: vec![],
        },
    ))
    .expect("wire envelope wrap");
    let payload = postcard::to_allocvec(&envelope).unwrap();

    router
        .handle(NetworkEvent::Message(NetworkMessage {
            topic: Topic::failover().as_str().to_string(),
            data: payload,
        }))
        .await;

    // 直连分发：远端 claim 应记录到本地租约表。
    let leases = failover.active_leases();
    assert!(
        leases
            .iter()
            .any(|(w, n, _, _)| w == "wf-1" && n == "node-B"),
        "remote claim should be recorded: {leases:?}"
    );
}

/// 记录到达方法的 Actor 桩：验证 wire 消息直连分发到了目标 actor 方法。
struct RecordingActor {
    methods: Arc<StdMutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl Actor for RecordingActor {
    fn actor_type(&self) -> &str {
        "recording"
    }

    async fn handle_message(
        &mut self,
        msg: ActorMessage,
    ) -> crate::common::Result<ActorMessageResult> {
        self.methods.lock().unwrap().push(msg.method);
        Ok(ActorMessageResult {
            message_id: msg.id,
            payload: vec![],
            error: None,
        })
    }
}

#[tokio::test]
async fn handle_heads_topic_dispatches_exchange_to_dag_gossip_actor() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let actor_system = Arc::new(ActorSystem::new());
    let dag_gossip_id = ActorId::dag_gossip(&NodeId::from("node-A".to_string()));
    let methods = Arc::new(StdMutex::new(Vec::new()));
    actor_system
        .spawn(
            dag_gossip_id.clone(),
            RecordingActor {
                methods: methods.clone(),
            },
        )
        .await
        .unwrap();

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: Some(actor_system),
        workflow_actor_id: None,
        dag_gossip_actor_id: Some(dag_gossip_id),
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let exchange = crate::common::HeadsExchange {
        node_id: NodeId::from("node-B".to_string()),
        heads: vec![],
    };
    let envelope =
        WireEnvelope::wrap(WireMessage::HeadsExchange(exchange)).expect("wire envelope wrap");
    let payload = postcard::to_allocvec(&envelope).unwrap();

    router
        .handle(NetworkEvent::Message(NetworkMessage {
            topic: Topic::heads().as_str().to_string(),
            data: payload,
        }))
        .await;

    // 直连分发：HANDLE_HEADS_EXCHANGE 方法应被调用。
    for _ in 0..50 {
        if !methods.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        *methods.lock().unwrap(),
        vec![crate::runtime::workflow::gossip_methods::HANDLE_HEADS_EXCHANGE.to_string()],
        "heads exchange should be dispatched directly to the dag gossip actor"
    );
}

#[tokio::test]
async fn handle_task_result_failed_publishes_event() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();
    let mut rx = result_rx;
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap,
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let channel = DirectResponseChannel::test_stub();
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-B".to_string(),
            request: Box::new(DirectRequest::TaskResult {
                workflow_id: WorkflowId::from("wf-1".to_string()),
                task_id: TaskId::from("t-1".to_string()),
                task_name: "tn".to_string(),
                outcome: WireTaskOutcome::Failed("boom".to_string()),
                worker_node: NodeId::from("node-B".to_string()),
                attempt: 0,
            }),
            channel,
        })
        .await;

    let event = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
        .await
        .expect("event should be published")
        .expect("event bus should not be closed");
    assert!(matches!(event, TaskLifecycleEvent::TaskFailed(_)));
}

#[tokio::test]
async fn handle_task_result_cancelled_publishes_event() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();
    let mut rx = result_rx;
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport,
        tap,
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    let channel = DirectResponseChannel::test_stub();
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-B".to_string(),
            request: Box::new(DirectRequest::TaskResult {
                workflow_id: WorkflowId::from("wf-1".to_string()),
                task_id: TaskId::from("t-1".to_string()),
                task_name: "tn".to_string(),
                outcome: WireTaskOutcome::Cancelled,
                worker_node: NodeId::from("node-B".to_string()),
                attempt: 0,
            }),
            channel,
        })
        .await;

    let event = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
        .await
        .expect("event should be published")
        .expect("event bus should not be closed");
    assert!(matches!(event, TaskLifecycleEvent::TaskCancelled(_)));
}

// ───────────────────── 直连存活探测（在途转发腿） ─────────────────────

/// `DirectRequest::Ping` 必须被应答为 `Pong`：这是心跳视图不可用时
/// 判定"在途转发目标是否仍在线"的唯一信号，缺了它该腿会静默失效。
#[tokio::test]
async fn handle_direct_request_ping_responds_pong() {
    let transport = Arc::new(MockTransport::new("node-A", "peer-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        network: transport.clone(),
        tap: crate::runtime::events::EventTap::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    });

    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-prober".to_string(),
            request: Box::new(DirectRequest::Ping),
            channel: DirectResponseChannel::test_stub(),
        })
        .await;

    let responses = transport.take_responses();
    assert_eq!(responses.len(), 1, "Ping must produce exactly one response");
    assert!(
        matches!(responses[0].1, DirectResponse::Pong),
        "Ping must be answered with Pong, got {:?}",
        responses[0].1
    );
}
