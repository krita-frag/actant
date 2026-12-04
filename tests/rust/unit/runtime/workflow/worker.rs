//! Unit tests extracted from `src/runtime/workflow/worker.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::completion::DispatchResult;
use super::delivery::{start_pending_result_loop, try_enqueue_pending_result};
use super::*;

#[tokio::test]
async fn pending_results_channel_rejects_when_full() {
    // 验证：容量为 1 的 pending_results 通道，填满后 try_send 返回 Full。
    // enqueue_pending_result! 宏在此情况下应发出 warn 并丢弃，而非阻塞或 panic。
    let (tx, mut rx) = tokio::sync::mpsc::channel::<PendingResult>(1);
    let capacity = 1usize;

    let req = DirectRequest::Ping;

    // 第一次入队成功
    assert!(
        try_enqueue_pending_result(&tx, "peer-1".to_string(), req.clone(), 0, capacity).await,
        "first enqueue should succeed"
    );
    assert_eq!(rx.len(), 1, "first enqueue should succeed");

    // 第二次入队：通道已满，应被丢弃（函数返回 false），rx 不应增长。
    assert!(
        !try_enqueue_pending_result(&tx, "peer-2".to_string(), req, 0, capacity).await,
        "second enqueue must be dropped (channel full)"
    );
    assert_eq!(
        rx.len(),
        1,
        "second enqueue must be dropped (channel full), not blocked"
    );

    // 取出一个后，下一次入队应再次成功。
    let _ = rx.recv().await.expect("first item present");
    let req2 = DirectRequest::Ping;
    assert!(
        try_enqueue_pending_result(&tx, "peer-3".to_string(), req2, 0, capacity).await,
        "enqueue should succeed after drain"
    );
    assert_eq!(rx.len(), 1, "enqueue should succeed after drain");
}

// ───────────────────────── Worker 纯逻辑测试 ─────────────────────────

use crate::common::{NodeHeartbeat, WorkerConfig};
use crate::runtime::events::TaskLifecycleEvent;
use crate::runtime::network::NetworkEvent;
use crate::runtime::workflow::Scheduler;
use crate::test_support::{MockScheduler, MockTransport};
use std::sync::Arc as StdArc;

fn make_worker(node_id: &str) -> Worker {
    let (tap, result_feed, _result_rx) = make_worker_channels();
    make_worker_with_channels(node_id, tap, result_feed)
}

/// 测试通道三元组：tap、feed 发布端与接收端（需要断言终态事件的测试保留
/// 接收端）。
fn make_worker_channels() -> (
    crate::runtime::events::EventTap,
    crate::runtime::events::TaskResultFeed,
    tokio::sync::mpsc::UnboundedReceiver<TaskLifecycleEvent>,
) {
    let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();
    (
        crate::runtime::events::EventTap::new(),
        result_feed,
        result_rx,
    )
}

fn make_worker_with_channels(
    node_id: &str,
    tap: crate::runtime::events::EventTap,
    result_feed: crate::runtime::events::TaskResultFeed,
) -> Worker {
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new(node_id));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let dispatcher =
        Arc::new(crate::runtime::dispatcher::ProcessTaskDispatcher::without_workers(Vec::new()));
    let handle = tokio::runtime::Handle::current();
    Worker::new(
        NodeId::from(node_id.to_string()),
        network,
        crate::runtime::workflow::worker::WorkerChannels {
            tap,
            result_feed,
            task_notify: Arc::new(tokio::sync::Notify::new()),
        },
        scheduler,
        dispatcher,
        &WorkerConfig::default(),
        Vec::new(),
        handle,
    )
}

#[test]
fn worker_state_as_str_returns_canonical_strings() {
    assert_eq!(WorkerState::Running.as_str(), "healthy");
    assert_eq!(WorkerState::Draining.as_str(), "draining");
    assert_eq!(WorkerState::Stopped.as_str(), "stopped");
}

#[tokio::test]
async fn worker_getters_return_configured_values() {
    let worker = make_worker("node-A");
    assert_eq!(worker.node_id().as_str(), "node-A");
    assert_eq!(worker.state(), WorkerState::Running);
    assert_eq!(
        worker.max_concurrent_tasks(),
        WorkerConfig::default().max_concurrent_tasks
    ); // 进程池模型默认并发度 = num_cpus
    assert_eq!(worker.running_task_count(), 0);
}

#[tokio::test]
async fn worker_builder_methods_update_state() {
    let worker = make_worker("node-A")
        .with_max_concurrent_tasks(4)
        .with_task_timeout(Duration::from_millis(7500))
        .with_drain_timeout(Duration::from_secs(10))
        .with_workflow_actor_id(crate::common::ActorId::workflow(&NodeId::from(
            "node-A".to_string(),
        )))
        .with_dag_gossip_actor_id(crate::common::ActorId::dag_gossip(&NodeId::from(
            "node-A".to_string(),
        )))
        .with_actor_system(Arc::new(crate::runtime::actor::ActorSystem::new()));

    assert_eq!(worker.max_concurrent_tasks(), 4);
    assert_eq!(worker.running_task_count(), 0);
}

#[tokio::test]
async fn worker_shutdown_sends_cancel_signal() {
    let worker = make_worker("node-A");
    // subscribe_state 用于观察；shutdown 通过 cancel watch 发送 true。
    let rx = worker.subscribe_state();
    worker.shutdown();
    // shutdown 仅发送 cancel 信号，不直接改 state（state 由 run 循环处理）。
    // 这里验证不 panic 即可。
    drop(rx);
}

#[tokio::test]
async fn worker_mark_draining_transitions_state_to_draining() {
    let worker = make_worker("node-A");
    let rx = worker.subscribe_state();
    assert_eq!(worker.state(), WorkerState::Running);
    worker.mark_draining();
    // mark_draining 通过 state watch 发送 Draining
    assert_eq!(*rx.borrow(), WorkerState::Draining);
    assert_eq!(worker.state(), WorkerState::Draining);
}

#[test]
fn quota_defer_clears_unpinned_route_target_but_keeps_pin() {
    fn task(pinned: bool) -> TaskDefinition {
        TaskDefinition {
            id: TaskId::from("t-1".to_string()),
            name: "echo".to_string(),
            payload: Vec::new(),
            workflow_id: None,
            target_node: Some(NodeId::from("node-B".to_string())),
            origin_node: None,
            retry_policy: None,
            priority: 0,
            timeout_ms: None,
            attempt: 0,
            enqueued_at_ms: 0,
            target_endpoint_addr: Some("addr-b".to_string()),
            origin_endpoint_addr: None,
            placement: Default::default(),
            pinned_target: pinned,
            lease_deadline_ms: 0,
        }
    }

    let mut routed = task(false);
    Worker::release_routing_target_on_quota_defer(&mut routed);
    assert!(routed.target_node.is_none());
    assert!(routed.target_endpoint_addr.is_none());

    let mut pinned = task(true);
    Worker::release_routing_target_on_quota_defer(&mut pinned);
    assert_eq!(
        pinned.target_node.as_ref().map(|n| n.0.as_str()),
        Some("node-B")
    );
    assert_eq!(pinned.target_endpoint_addr.as_deref(), Some("addr-b"));
}

#[tokio::test]
async fn defer_tracking_lifetime_is_per_field() {
    let worker = make_worker("node-A");

    // 首次延后：记录饥饿起点与原因（起点由 `record_defer_reason` 顺带写入）。
    assert!(!worker.starvation_exceeded("t-1", std::time::Duration::from_secs(30)));
    worker.record_defer_reason("t-1", "needs gpu=1, 0 available");
    assert_eq!(
        worker.last_defer_reason("t-1").as_deref(),
        Some("needs gpu=1, 0 available")
    );
    // 批量视图与单查同源：不需要预先知道 id 也能列出"谁在等、等什么、等了多久"。
    let snapshot = worker.deferred_tasks();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].task_id, "t-1");
    assert_eq!(snapshot[0].reason, "needs gpu=1, 0 available");

    // 等更久的任务排在前面（`since` 更早）。
    worker.record_defer_reason("t-0", "no node satisfies placement");
    {
        let mut tracked = worker.defer_state.lock();
        tracked.get_mut("t-0").unwrap().since =
            Some(std::time::Instant::now() - std::time::Duration::from_millis(50));
    }
    let snapshot = worker.deferred_tasks();
    assert_eq!(snapshot[0].task_id, "t-0");
    assert!(snapshot[0].waited_ms >= 50, "{:?}", snapshot[0]);
    assert!(snapshot[1].waited_ms <= snapshot[0].waited_ms);
    worker.clear_task_tracking("t-0");

    // 获得放置：清延后视图，弹跳预算保留（它计的是转发失败次数）。
    assert!(!worker.record_reroute_bounce("t-1"));
    worker.clear_defer_state("t-1");
    assert_eq!(worker.last_defer_reason("t-1"), None);
    assert!(worker.deferred_tasks().is_empty());
    assert!(!worker.defer_state.lock().is_empty());

    // 转发成功 / 本地执行：清弹跳预算，条目此时为空壳，应被剪除。
    worker.clear_reroute_state("t-1");
    assert!(worker.defer_state.lock().is_empty());

    // 终态：整条移除。
    worker.record_defer_reason("t-1", "boom");
    assert!(!worker.record_reroute_bounce("t-1"));
    assert!(!worker.starvation_exceeded("t-1", std::time::Duration::from_secs(30)));
    worker.clear_task_tracking("t-1");
    assert!(worker.defer_state.lock().is_empty());
}

#[tokio::test]
async fn starvation_timeout_prefers_task_override() {
    let worker = make_worker("node-A");
    let mut task = unrouted_task();

    // None：继承 Worker 全局值。
    task.placement.wait_timeout_ms = None;
    assert_eq!(
        worker.starvation_timeout_for(&task),
        worker.starvation_timeout
    );
    // 0：本任务不设上限。
    task.placement.wait_timeout_ms = Some(0);
    assert!(worker.starvation_timeout_for(&task).is_zero());
    // 显式值：本任务专用。
    task.placement.wait_timeout_ms = Some(1_234);
    assert_eq!(worker.starvation_timeout_for(&task).as_millis(), 1_234);
}

#[tokio::test]
async fn starvation_exceeded_uses_passed_timeout_and_zero_means_infinite() {
    let worker = make_worker("node-A");
    worker.record_defer_reason("t-starve", "waiting");
    {
        let mut tracked = worker.defer_state.lock();
        tracked.get_mut("t-starve").unwrap().since =
            Some(std::time::Instant::now() - std::time::Duration::from_millis(50));
    }
    // 阈值 10ms、已等 50ms：超时。
    assert!(worker.starvation_exceeded("t-starve", std::time::Duration::from_millis(10)));
    // 0 表示不设上限：永不判饥饿。
    assert!(!worker.starvation_exceeded("t-starve", std::time::Duration::ZERO));
    worker.clear_task_tracking("t-starve");
}

// ───────────────────────── NetworkEventRouter 测试 ─────────────────────────

use crate::runtime::events::TapEvent as BusTapEvent;

#[tokio::test]
async fn router_handle_message_unknown_topic_is_noop() {
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed: result_feed.clone(),
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });

    // 未知主题 + 无效 payload：不应 panic，不应产生事件。
    router
        .handle_message("totally/unknown/topic", b"garbage")
        .await;
    // 无从验证「无事件」，但只要不 panic 即认为通过。
}

#[tokio::test]
async fn router_handle_message_heartbeat_dispatches_to_failover() {
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-A"));
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let node_id = NodeId::from("node-A".to_string());
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        node_id.clone(),
        network.clone(),
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&node_id),
        crate::common::FailoverConfig::default(),
        None,
    ));
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: Some(failover.clone()),
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });

    let hb = NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: std::collections::BTreeMap::new(),
        platform: None,
        available_quotas: std::collections::BTreeMap::new(),
        node_id: NodeId::from("node-HB".to_string()),
        active_workflows: vec![],
        timestamp_ms: 12345,
        available_slots: 4,
        max_slots: 8,
        endpoint_addr: Some("peer-node-HB".to_string()),
        role: crate::common::NodeRole::Both,
        draining: false,
    };
    // 构造 heartbeat 主题的 WireEnvelope
    let envelope =
        crate::common::WireEnvelope::wrap(crate::common::WireMessage::NodeHeartbeat(hb.clone()))
            .expect("wire envelope wrap");
    let topic = crate::common::Topic::heartbeat().to_string();
    let payload = crate::runtime::workflow::messaging::encode(&envelope).expect("encode envelope");

    router.handle_message(&topic, &payload).await;

    // 直连分发：FailoverManager 应登记 peer 及其容量视图。
    let peers = failover.get_peer_infos();
    let peer = peers
        .get(&hb.node_id)
        .expect("peer should be registered from heartbeat");
    assert_eq!(peer.available_slots, 4);
    assert_eq!(peer.max_slots, 8);
    assert_eq!(peer.endpoint_addr.as_deref(), Some("peer-node-HB"));
}

#[tokio::test]
async fn router_handle_task_result_returns_false_without_actor_system() {
    // 无 actor_system / workflow_actor_id：handle_task_result 应返回 false。
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });

    let accepted = router
        .handle_task_result(
            WorkflowId::from("wf-1".to_string()),
            TaskId::from("t-1".to_string()),
            "echo".to_string(),
            crate::common::TaskOutcome::Completed(vec![1, 2, 3]),
            NodeId::from("node-Z".to_string()),
            0,
        )
        .await;
    assert!(
        accepted,
        "should return true (publishes to event bus) without actor system"
    );
}

// ───────────────────────── Worker 扩展测试 ─────────────────────────

#[tokio::test]
async fn worker_set_max_concurrent_tasks_expands_capacity() {
    let worker = make_worker("node-expand").with_max_concurrent_tasks(2);
    assert_eq!(worker.max_concurrent_tasks(), 2);
    assert!(
        worker.set_max_concurrent_tasks(4),
        "expand must report applied"
    );
    assert_eq!(worker.max_concurrent_tasks(), 4);
    assert_eq!(worker.running_task_count(), 0);
}

#[tokio::test]
async fn worker_set_max_concurrent_tasks_shrink_ignored() {
    let worker = make_worker("node-shrink").with_max_concurrent_tasks(8);
    assert_eq!(worker.max_concurrent_tasks(), 8);
    assert!(
        !worker.set_max_concurrent_tasks(2),
        "shrink must be reported as unsupported, not applied"
    );
    assert_eq!(worker.max_concurrent_tasks(), 8, "shrink should be ignored");
}

#[tokio::test]
async fn worker_cancel_task_returns_false_for_unknown_task() {
    let worker = make_worker("node-cancel");
    assert!(!worker.cancel_task("nonexistent-task", 0));
}

/// 本地取消必须登记「派发前取消」注册表。
///
/// 任务尚在调度器队列（无 `cancel_flag` 可置）时若只返回 false 而不登记，
/// 取消请求会被静默丢弃——任务照常执行到完成，`propagate=True` 的级联取消
/// 形同虚设。远端 `CancelBroadcast` 路径与本地路径都须「置 flag + 登记」双写。
#[tokio::test]
async fn worker_cancel_task_registers_pre_dispatch_cancellation() {
    let worker = make_worker("node-cancel-pending");
    assert!(
        !worker.cancel_task("queued-task", 0),
        "无运行中任务时仍返回 false（契约不变）"
    );
    assert!(
        worker.cancelled_tasks.lock().contains_key("queued-task"),
        "未进执行的任务必须登记到派发前取消注册表"
    );
}

#[tokio::test]
async fn worker_notify_stopped_sets_state() {
    let worker = make_worker("node-stop");
    assert_eq!(worker.state(), WorkerState::Running);
    worker.notify_stopped();
    assert_eq!(worker.state(), WorkerState::Stopped);
}

#[tokio::test]
async fn worker_notify_stopped_publishes_lifecycle_event_once() {
    let tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    // WorkerStopped 走独立生命周期通道（与通用 tap 隔离，日志洪泛不影响送达）。
    let mut rx = tap.subscribe_lifecycle();
    let worker = make_worker_with_channels("node-stop-event", tap, result_feed);

    worker.notify_stopped();
    worker.notify_stopped();

    let event = rx.try_recv().expect("WorkerStopped must be published");
    assert!(
        matches!(event, BusTapEvent::WorkerStopped { .. }),
        "expected WorkerStopped, got {event:?}"
    );
    assert!(
        rx.try_recv().is_err(),
        "repeat notify_stopped must not republish WorkerStopped"
    );
}

#[tokio::test]
async fn worker_capacity_callback_invoked_on_notify() {
    let calls = StdArc::new(std::sync::Mutex::new(Vec::new()));
    let calls_clone = calls.clone();
    let cb: Arc<dyn Fn(u32, u32) + Send + Sync> = Arc::new(move |avail, max| {
        calls_clone.lock().unwrap().push((avail, max));
    });
    let worker = make_worker("node-cb")
        .with_capacity_callback(cb)
        .with_max_concurrent_tasks(2);
    worker.set_max_concurrent_tasks(4); // 扩张，回调应触发
    let recorded = calls.lock().unwrap().clone();
    assert!(
        recorded.iter().any(|(avail, max)| *max == 4 && *avail > 0),
        "capacity callback should fire on set_max_concurrent_tasks: {:?}",
        recorded
    );
}

#[tokio::test]
async fn worker_with_failover_manager_stores_arc() {
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-fo"));
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        NodeId::from("node-fo".to_string()),
        network.clone(),
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&NodeId::from("node-fo".to_string())),
        crate::common::FailoverConfig::default(),
        None,
    ));
    let worker = make_worker("node-fo").with_failover_manager(failover);
    // select_remote_target 返回 None（无 peers / 无心跳）
    // 仅验证 worker 构造成功，failover 已设置。
    assert_eq!(worker.node_id().as_str(), "node-fo");
}

#[tokio::test]
async fn worker_scheduler_and_dispatcher_accessors() {
    let worker = make_worker("node-acc");
    let _sched_arc = worker.scheduler_clone();
    let _disp = worker.task_dispatcher();
    // 不 panic 即通过
}

// ───────────────────────── NetworkEventRouter 扩展测试 ─────────────────────────

/// 记录到达方法的 Actor 桩：验证 wire 消息直连分发到了目标 actor 方法。
struct RecordingActor {
    methods: Arc<parking_lot::Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl crate::runtime::actor::Actor for RecordingActor {
    fn actor_type(&self) -> &str {
        "recording"
    }

    async fn handle_message(
        &mut self,
        msg: crate::common::ActorMessage,
    ) -> crate::common::Result<crate::common::ActorMessageResult> {
        self.methods.lock().push(msg.method);
        Ok(crate::common::ActorMessageResult {
            message_id: msg.id,
            payload: vec![],
            error: None,
        })
    }
}

/// (router, result 接收端, transport)。断言 correctness 事件的测试用
/// result_rx。
fn make_router(
    node_id: &str,
) -> (
    NetworkEventRouter,
    tokio::sync::mpsc::UnboundedReceiver<TaskLifecycleEvent>,
    Arc<MockTransport>,
) {
    let network = Arc::new(MockTransport::new(node_id));
    let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed: result_feed.clone(),
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });
    (router, result_rx, network)
}

#[tokio::test]
async fn router_handle_message_cancel_broadcast_sets_cancel_flag() {
    let (_router, _result_rx, _network) = make_router("node-cancel");

    // 在 cancel_flags 中注册一个 task，然后用新的 router 测试 cancel 逻辑
    let task_id = "task-cancel-test";
    {
        // 用不同的 router 测试 cancel 逻辑
        let flag = crate::runtime::dispatcher::new_cancel_flag();
        let mut flags_map = std::collections::HashMap::new();
        flags_map.insert(task_id.to_string(), flag.clone());
        let cancel_flags = Arc::new(parking_lot::Mutex::new(flags_map));
        let cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>> =
            Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let router2 = NetworkEventRouter::new(NetworkEventRouterConfig {
            signing_key: Vec::new(),
            result_feed: crate::runtime::events::TaskResultFeed::new().0,
            scheduler: Arc::new(MockScheduler::new()),
            actor_system: None,
            workflow_actor_id: None,
            dag_gossip_actor_id: None,
            failover: None,
            cancel_flags: cancel_flags.clone(),
            cancelled_tasks: cancelled_tasks.clone(),
        });

        let cancel_msg = crate::common::wire::CancelBroadcast {
            task_id: TaskId::from(task_id.to_string()),
            workflow_id: WorkflowId::from("wf-cancel".to_string()),
        };
        // 与生产契约一致：取消广播经 WireEnvelope 封装（签名集群下随 MAC 验证）。
        let envelope = crate::common::wire::WireEnvelope::wrap(
            crate::common::wire::WireMessage::CancelBroadcast(cancel_msg),
        )
        .unwrap();
        let payload = postcard::to_allocvec(&envelope).unwrap();
        let topic =
            crate::common::Topic::from(crate::common::wire::constants::TOPIC_CANCEL).to_string();
        router2.handle_message(&topic, &payload).await;

        assert!(flag.is_cancelled(), "cancel flag should be set");
        assert!(
            !cancelled_tasks.lock().contains_key(task_id),
            "running tasks are cancelled via flag only; a pre-dispatch entry would leak the gauge"
        );
    }
    drop(_router);
}

#[tokio::test]
async fn router_handle_message_failover_claim_dispatches_to_failover() {
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-failover"));
    let node_id = NodeId::from("node-failover".to_string());
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        node_id.clone(),
        network.clone(),
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&node_id),
        crate::common::FailoverConfig::default(),
        None,
    ));

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler: Arc::new(MockScheduler::new()) as Arc<dyn Scheduler>,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: Some(failover.clone()),
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });

    let claim = crate::common::wire::OrchestratorClaim {
        node_id: NodeId::from("node-claimer".to_string()),
        workflow_id: WorkflowId::from("wf-claim".to_string()),
        timestamp_ms: 12345,
    };
    let envelope = crate::common::WireEnvelope::wrap(
        crate::common::WireMessage::MacOrchestratorClaim(crate::common::MacOrchestratorClaim {
            claim,
            signature: vec![],
        }),
    )
    .expect("wire envelope wrap");
    let topic = crate::common::Topic::failover().to_string();
    let payload = crate::runtime::workflow::messaging::encode(&envelope).expect("encode");

    router.handle_message(&topic, &payload).await;

    // 直连分发：远端 claim 应记录到本地租约表。
    let leases = failover.active_leases();
    assert!(
        leases
            .iter()
            .any(|(w, n, _, _)| w == "wf-claim" && n == "node-claimer"),
        "remote claim should be recorded: {leases:?}"
    );
}

#[tokio::test]
async fn router_handle_message_invalid_payload_is_silently_ignored() {
    let (router, _result_rx, _network) = make_router("node-invalid");

    // 给已知 topic 传入无效 payload，不应 panic。
    let topic = crate::common::Topic::heartbeat().to_string();
    router.handle_message(&topic, b"invalid-payload").await;

    let topic = crate::common::Topic::failover().to_string();
    router.handle_message(&topic, b"invalid-payload").await;
}

#[tokio::test]
async fn router_handle_direct_request_dispatch_task_sends_ack() {
    let (router, _result_rx, _network) = make_router("node-direct");

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-direct".to_string()),
        name: "direct_test".to_string(),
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
    };
    let channel = DirectResponseChannel::test_stub();

    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-X".to_string(),
            request: Box::new(crate::runtime::network::DirectRequest::DispatchTask {
                task: Box::new(task),
            }),
            channel,
        })
        .await;
    // MockScheduler.enqueue 总是 Ok，ack 应为 true。不 panic 即通过。
}

#[tokio::test]
async fn router_handle_direct_request_task_result_publishes_event() {
    let (router, mut result_rx, _network) = make_router("node-result");

    let channel = DirectResponseChannel::test_stub();

    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-Y".to_string(),
            request: Box::new(crate::runtime::network::DirectRequest::TaskResult {
                workflow_id: WorkflowId::from("wf-result".to_string()),
                task_id: TaskId::from("t-result".to_string()),
                task_name: "result_test".to_string(),
                outcome: crate::common::TaskOutcome::Completed(vec![42]),
                worker_node: NodeId::from("node-worker".to_string()),
                attempt: 0,
            }),
            channel,
        })
        .await;

    // handle_task_result 无 actor_system 时走 publish_completion 路径。
    let event = tokio::time::timeout(Duration::from_millis(500), result_rx.recv())
        .await
        .expect("event published in time")
        .expect("event present");
    assert!(matches!(
        event,
        TaskLifecycleEvent::Terminal(TaskCompletion::Completed { .. })
    ));
}

#[tokio::test]
async fn router_fences_standalone_task_results_by_attempt() {
    let network = Arc::new(MockTransport::new("node-fence"));
    let (result_feed, mut result_rx) = crate::runtime::events::TaskResultFeed::new();
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        NodeId::from("node-fence".to_string()),
        network.clone() as Arc<dyn Transport>,
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&NodeId::from("node-fence".to_string())),
        crate::common::FailoverConfig::default(),
        None,
    ));
    let mut task = unrouted_task();
    task.id = TaskId::from("t-fence");
    task.attempt = 2;
    failover.record_outbound(&task, &NodeId::from("node-peer".to_string()), None);

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed: result_feed.clone(),
        scheduler: Arc::new(MockScheduler::new()),
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: Some(failover.clone()),
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });

    let result = |attempt: u32| {
        Box::new(DirectRequest::TaskResult {
            workflow_id: WorkflowId::from(String::new()),
            task_id: TaskId::from("t-fence"),
            task_name: "fenced".to_string(),
            outcome: crate::common::TaskOutcome::Completed(vec![1]),
            worker_node: NodeId::from("node-peer".to_string()),
            attempt,
        })
    };

    // 旧 attempt 的迟到结果：拒绝，且不得解除新 attempt 的在途登记。
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer".to_string(),
            request: result(1),
            channel: DirectResponseChannel::test_stub(),
        })
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), result_rx.recv())
            .await
            .is_err(),
        "stale result must not publish a completion"
    );
    assert_eq!(failover.outbound_len(), 1);

    // 与登记一致的 attempt：接受并清出登记。
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer".to_string(),
            request: result(2),
            channel: DirectResponseChannel::test_stub(),
        })
        .await;
    let event = tokio::time::timeout(Duration::from_millis(500), result_rx.recv())
        .await
        .expect("current attempt must publish in time")
        .expect("event present");
    assert!(matches!(
        event,
        TaskLifecycleEvent::Terminal(TaskCompletion::Completed { .. })
    ));
    assert_eq!(failover.outbound_len(), 0);
}

#[tokio::test]
async fn router_handle_message_empty_workflow_id_routes_to_result_feed() {
    let (router, mut result_rx, _network) = make_router("node-empty-wf");

    // handle_task_result with empty workflow_id goes through publish_completion
    let accepted = router
        .handle_task_result(
            WorkflowId::from("".to_string()),
            TaskId::from("t-empty".to_string()),
            "empty_wf_task".to_string(),
            crate::common::TaskOutcome::Failed {
                error: "test error".to_string(),
                payload: Vec::new(),
            },
            NodeId::from("node-remote".to_string()),
            0,
        )
        .await;
    assert!(accepted, "empty workflow_id should return true");

    let event = tokio::time::timeout(Duration::from_millis(500), result_rx.recv())
        .await
        .expect("event published in time")
        .expect("event present");
    assert!(matches!(
        event,
        TaskLifecycleEvent::Terminal(TaskCompletion::Failed { .. })
    ));
}

#[tokio::test]
async fn router_handle_task_result_cancelled_outcome_publishes_event() {
    let (router, mut result_rx, _network) = make_router("node-cancel-outcome");

    let accepted = router
        .handle_task_result(
            WorkflowId::from("wf-cancel".to_string()),
            TaskId::from("t-cancel".to_string()),
            "cancel_task".to_string(),
            crate::common::TaskOutcome::Cancelled,
            NodeId::from("node-remote".to_string()),
            0,
        )
        .await;
    assert!(accepted, "cancelled outcome should return true");

    let event = tokio::time::timeout(Duration::from_millis(500), result_rx.recv())
        .await
        .expect("event published in time")
        .expect("event present");
    assert!(matches!(
        event,
        TaskLifecycleEvent::Terminal(TaskCompletion::Cancelled { .. })
    ));
}

#[tokio::test]
async fn router_handle_direct_request_dispatch_task_ack_accepted() {
    let (router, _result_rx, network) = make_router("node-dispatch-ack");

    let task = make_task_for_completion("t-direct-dispatch", "direct_dispatch");
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-D".to_string(),
            request: Box::new(crate::runtime::network::DirectRequest::DispatchTask {
                task: Box::new(task),
            }),
            channel: DirectResponseChannel::test_stub(),
        })
        .await;

    // MockTransport 的 send_direct_response 返回 Ok，因此应记录一次广播（内部调用）。
    // 实际上 MockTransport 的 send_direct_response 返回 Ok 但不记录；此处仅验证不 panic。
    assert_eq!(network.broadcast_count(), 0);
}

struct RejectingScheduler;

#[async_trait::async_trait]
impl Scheduler for RejectingScheduler {
    async fn enqueue(&self, _task: TaskDefinition) -> crate::common::Result<()> {
        Err(ActantError::Internal("scheduler closed".into()))
    }

    async fn enqueue_batch(
        &self,
        _tasks: Vec<TaskDefinition>,
    ) -> std::result::Result<(), crate::runtime::workflow::EnqueueFailure> {
        Ok(())
    }

    async fn try_dequeue(&self) -> crate::common::Result<Option<TaskDefinition>> {
        Ok(None)
    }

    async fn dequeue_batch(&self, _limit: usize) -> crate::common::Result<Vec<TaskDefinition>> {
        Ok(Vec::new())
    }

    fn close(&self) {}

    async fn remove_workflow_tasks(&self, _workflow_id: &crate::common::WorkflowId) -> usize {
        0
    }
}

#[tokio::test]
async fn router_handle_direct_request_dispatch_task_ack_rejected() {
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let scheduler: Arc<dyn Scheduler> = Arc::new(RejectingScheduler);
    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed,
        scheduler,
        actor_system: None,
        workflow_actor_id: None,
        dag_gossip_actor_id: None,
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });

    let task = make_task_for_completion("t-direct-dispatch", "direct_dispatch");
    router
        .handle(NetworkEvent::DirectRequest {
            peer_id: "peer-D".to_string(),
            request: Box::new(crate::runtime::network::DirectRequest::DispatchTask {
                task: Box::new(task),
            }),
            channel: DirectResponseChannel::test_stub(),
        })
        .await;

    // RejectingScheduler 拒绝入队，应走 accepted=false 分支并尝试发送响应；
    // MockTransport 的 send_direct_response 返回 Ok，因此不 panic 即通过。
}

#[tokio::test]
async fn router_handle_message_heads_exchange_dispatches_to_dag_gossip_actor() {
    let node_id = NodeId::from("node-heads".to_string());
    let actor_system = Arc::new(crate::runtime::actor::ActorSystem::new());
    let dag_gossip_actor_id = crate::common::ActorId::dag_gossip(&node_id);
    let methods = Arc::new(parking_lot::Mutex::new(Vec::new()));
    actor_system
        .spawn(
            dag_gossip_actor_id.clone(),
            RecordingActor {
                methods: methods.clone(),
            },
        )
        .await
        .unwrap();

    let router = NetworkEventRouter::new(NetworkEventRouterConfig {
        signing_key: Vec::new(),
        result_feed: crate::runtime::events::TaskResultFeed::new().0,
        scheduler: Arc::new(MockScheduler::new()) as Arc<dyn Scheduler>,
        actor_system: Some(actor_system),
        workflow_actor_id: None,
        dag_gossip_actor_id: Some(dag_gossip_actor_id),
        failover: None,
        cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
        cancelled_tasks: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
    });

    let exchange = crate::common::wire::HeadsExchange {
        node_id: NodeId::from("node-peer".to_string()),
        heads: Vec::new(),
    };
    let envelope =
        crate::common::WireEnvelope::wrap(crate::common::WireMessage::HeadsExchange(exchange))
            .expect("wire envelope wrap");
    let topic = crate::common::Topic::heads().to_string();
    let payload = crate::runtime::workflow::messaging::encode(&envelope).expect("encode");

    router.handle_message(&topic, &payload).await;

    // 直连分发：HANDLE_HEADS_EXCHANGE 方法应被调用。
    for _ in 0..50 {
        if !methods.lock().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        *methods.lock(),
        vec![crate::runtime::workflow::gossip_methods::HANDLE_HEADS_EXCHANGE.to_string()],
        "heads exchange should be dispatched directly to the dag gossip actor"
    );
}

// ───────────────────────── delivery::start_pending_result_loop ─────────────────────────

#[tokio::test]
async fn start_pending_result_loop_returns_sendable_channel() {
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-delivery"));
    let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

    let tx = start_pending_result_loop(network, cancel_rx, Duration::from_millis(1), 16);

    // 通道应可用
    assert!(
        !tx.is_closed(),
        "pending_result channel should be open after start"
    );
}

#[tokio::test]
async fn start_pending_result_loop_keeps_retrying_after_max_attempts() {
    // 结果不再按 max_attempts 丢弃。这里只验证循环在超限后仍存活；
    // 具体重试/最终投递行为由 delivery 单测覆盖。
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-fail"));
    let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

    let tx = start_pending_result_loop(network, cancel_rx, Duration::from_millis(1), 16);

    let req = DirectRequest::Ping;
    assert!(
        try_enqueue_pending_result(&tx, "peer-x".to_string(), req, 0, 16).await,
        "enqueue should succeed"
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !tx.is_closed(),
        "retry loop must stay alive past max attempts"
    );
}

#[tokio::test]
async fn start_pending_result_loop_shutdown_on_cancel() {
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-shutdown"));
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

    let tx = start_pending_result_loop(network, cancel_rx, Duration::from_millis(100), 16);

    // 发送取消信号
    let _ = cancel_tx.send(true);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 后台任务退出后，pending_rx 被 drop，通道关闭。
    // try_send 应返回 Closed，try_enqueue_pending_result 返回 false。
    let req = DirectRequest::Ping;
    assert!(
        !try_enqueue_pending_result(&tx, "peer-y".to_string(), req, 0, 16).await,
        "enqueue should fail after loop shutdown (receiver dropped)"
    );
}

// ───────────────────────── cancel::spawn_cancelled_tasks_cleanup_loop ─────────────────────────

#[tokio::test]
async fn spawn_cancelled_tasks_cleanup_loop_starts_without_panic() {
    use std::time::Instant;

    let cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));

    // 插入一些条目
    {
        let mut map = cancelled_tasks.lock();
        map.insert("task-1".to_string(), Instant::now());
        map.insert("task-2".to_string(), Instant::now());
    }

    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::runtime::Handle::current();
    cancel::spawn_cancelled_tasks_cleanup_loop(&handle, cancelled_tasks.clone(), cancel_rx);

    // 验证 loop 启动后不 panic，条目仍在（清理间隔 60s，短时间内不会清理）
    assert_eq!(cancelled_tasks.lock().len(), 2, "entries should remain");

    // 关闭 loop
    let _ = cancel_tx.send(true);
    tokio::time::sleep(Duration::from_millis(10)).await;
}

#[tokio::test]
async fn spawn_cancelled_tasks_cleanup_loop_shutdown_on_cancel() {
    use std::time::Instant;

    let cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));

    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::runtime::Handle::current();
    cancel::spawn_cancelled_tasks_cleanup_loop(&handle, cancelled_tasks.clone(), cancel_rx);

    // 立即取消
    let _ = cancel_tx.send(true);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 插入一个过期条目
    {
        let mut map = cancelled_tasks.lock();
        map.insert(
            "post-cancel".to_string(),
            Instant::now() - Duration::from_secs(400),
        );
    }

    // 短暂等待（远小于 60s 清理间隔），确认条目仍在
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        cancelled_tasks.lock().contains_key("post-cancel"),
        "entry should remain (cleanup interval not reached)"
    );
}

#[tokio::test]
async fn spawn_cancelled_tasks_cleanup_loop_empty_map_no_panic() {
    let cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));

    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::runtime::Handle::current();
    cancel::spawn_cancelled_tasks_cleanup_loop(&handle, cancelled_tasks.clone(), cancel_rx);

    // 短暂等待，空 map 不应 panic
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        cancelled_tasks.lock().is_empty(),
        "empty map should remain empty"
    );

    let _ = cancel_tx.send(true);
}

// ───────────────────────── Configurable mock transport for Worker internals ─────────────────────────

use crate::runtime::network::{DirectRequest, DirectResponse, ListenAddresses, PeerId};
use std::sync::Mutex as StdMutex;

struct ConfigurableMockTransport {
    node_id: NodeId,
    local_peer_id: String,
    direct_response: StdMutex<Option<Result<DirectResponse>>>,
    requested_peer: StdMutex<Option<String>>,
}

impl ConfigurableMockTransport {
    fn new(node_id: &str) -> Self {
        Self {
            node_id: NodeId::from(node_id.to_string()),
            local_peer_id: format!("peer-{}", node_id),
            direct_response: StdMutex::new(None),
            requested_peer: StdMutex::new(None),
        }
    }

    fn with_direct_response(self, response: Result<DirectResponse>) -> Self {
        *self.direct_response.lock().unwrap() = Some(response);
        self
    }

    fn take_requested_peer(&self) -> Option<String> {
        self.requested_peer.lock().unwrap().take()
    }
}

#[async_trait::async_trait]
impl Transport for ConfigurableMockTransport {
    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn local_peer_id(&self) -> &str {
        &self.local_peer_id
    }

    async fn broadcast(&self, _topic: &str, _data: Vec<u8>) -> Result<()> {
        Ok(())
    }

    async fn subscribe(&self, _topic: &str) -> Result<()> {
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
        peer_id_str: &str,
        _request: &DirectRequest,
    ) -> Result<DirectResponse> {
        *self.requested_peer.lock().unwrap() = Some(peer_id_str.to_string());
        self.direct_response
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| Err(ActantError::Internal("no response configured".into())))
    }

    async fn discover_peers(&self) -> Result<Vec<PeerId>> {
        Ok(Vec::new())
    }

    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

fn make_worker_with_transport(node_id: &str, transport: Arc<dyn Transport>) -> Worker {
    let scheduler: Arc<dyn Scheduler> = Arc::new(MockScheduler::new());
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let dispatcher =
        Arc::new(crate::runtime::dispatcher::ProcessTaskDispatcher::without_workers(Vec::new()));
    let handle = tokio::runtime::Handle::current();
    let tap = crate::runtime::events::EventTap::new();
    Worker::new(
        NodeId::from(node_id.to_string()),
        transport,
        crate::runtime::workflow::worker::WorkerChannels {
            tap,
            result_feed,
            task_notify: Arc::new(tokio::sync::Notify::new()),
        },
        scheduler,
        dispatcher,
        &WorkerConfig::default(),
        Vec::new(),
        handle,
    )
}

fn unrouted_task() -> TaskDefinition {
    TaskDefinition {
        id: TaskId::from("t-route".to_string()),
        name: "route_test".to_string(),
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
        placement: Default::default(),
        pinned_target: false,
        lease_deadline_ms: 0,
    }
}

// ───────────────────────── route_task tests ─────────────────────────

#[tokio::test]
async fn select_remote_target_without_failover_returns_none() {
    let transport = Arc::new(ConfigurableMockTransport::new("node-A"));
    let worker = make_worker_with_transport("node-A", transport);
    assert!(matches!(
        worker.route_task(&unrouted_task(), &NodeId::from("node-A".to_string())),
        crate::runtime::workflow::RouteDecision::Local
    ));
}

#[tokio::test]
async fn invalid_placement_is_rejected_instead_of_deferred() {
    use crate::common::placement::{Placement, Sexp};

    let transport = Arc::new(ConfigurableMockTransport::new("node-A"));
    let worker = make_worker_with_transport("node-A", transport);
    let node = NodeId::from("node-A".to_string());

    // 无法编译的 where：配置错误，不能伪装成"暂无匹配节点"等到 starvation。
    let mut task = unrouted_task();
    task.placement = Placement {
        require: Some(Sexp::List(vec![Sexp::Str("bogus-op".to_string())])),
        claim: Default::default(),
        wait_timeout_ms: None,
    };
    match worker.route_task(&task, &node) {
        crate::runtime::workflow::RouteDecision::Reject { reason } => {
            assert!(
                !reason.is_empty(),
                "reject reason must explain the root cause"
            );
        }
        other => panic!("expected Reject for invalid where, got {other:?}"),
    }

    // 非法的 needs（空键）：同样在路由期拒绝。
    let mut task = unrouted_task();
    task.placement.claim = std::collections::BTreeMap::from([(String::new(), 1u32)]);
    assert!(matches!(
        worker.route_task(&task, &node),
        crate::runtime::workflow::RouteDecision::Reject { .. }
    ));
}

#[tokio::test]
async fn select_remote_target_filters_unavailable_peers() {
    let transport = Arc::new(ConfigurableMockTransport::new("node-A"));
    let network: Arc<dyn Transport> = transport.clone();
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        NodeId::from("node-A".to_string()),
        network,
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&NodeId::from("node-A".to_string())),
        crate::common::FailoverConfig::default(),
        None,
    ));
    let worker = make_worker_with_transport("node-A", transport)
        .with_max_concurrent_tasks(4)
        .with_failover_manager(failover.clone());

    // 注册一个 available_slots=0 的 peer
    let hb = NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: std::collections::BTreeMap::new(),
        platform: None,
        available_quotas: std::collections::BTreeMap::new(),
        node_id: NodeId::from("node-B".to_string()),
        active_workflows: vec![],
        timestamp_ms: crate::common::epoch_millis(),
        available_slots: 0,
        max_slots: 8,
        endpoint_addr: Some("node-B-addr".to_string()),
        role: crate::common::NodeRole::Both,
        draining: false,
    };
    failover.handle_heartbeat(&hb);

    assert!(matches!(
        worker.route_task(&unrouted_task(), &NodeId::from("node-A".to_string())),
        crate::runtime::workflow::RouteDecision::Local
    ));
}

#[tokio::test]
async fn select_remote_target_returns_peer_with_more_available_slots() {
    let transport = Arc::new(ConfigurableMockTransport::new("node-A"));
    let network: Arc<dyn Transport> = transport.clone();
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        NodeId::from("node-A".to_string()),
        network,
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&NodeId::from("node-A".to_string())),
        crate::common::FailoverConfig::default(),
        None,
    ));
    let worker = make_worker_with_transport("node-A", transport)
        .with_max_concurrent_tasks(4)
        .with_failover_manager(failover.clone());

    // 本地有 4 个可用槽位，peer 有 8 个，应被选中
    let hb = NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: std::collections::BTreeMap::new(),
        platform: None,
        available_quotas: std::collections::BTreeMap::new(),
        node_id: NodeId::from("node-B".to_string()),
        active_workflows: vec![],
        timestamp_ms: crate::common::epoch_millis(),
        available_slots: 8,
        max_slots: 8,
        endpoint_addr: Some("node-B-addr".to_string()),
        role: crate::common::NodeRole::Both,
        draining: false,
    };
    failover.handle_heartbeat(&hb);

    let (target, addr) =
        match worker.route_task(&unrouted_task(), &NodeId::from("node-A".to_string())) {
            crate::runtime::workflow::RouteDecision::Remote {
                node_id,
                endpoint_addr,
            } => (node_id, endpoint_addr),
            other => panic!("expected remote decision, got {other:?}"),
        };
    assert_eq!(target.as_str(), "node-B");
    assert_eq!(addr, "node-B-addr");
}

#[tokio::test]
async fn select_remote_target_skips_stale_heartbeat() {
    let transport = Arc::new(ConfigurableMockTransport::new("node-A"));
    let network: Arc<dyn Transport> = transport.clone();
    let config = crate::common::FailoverConfig {
        failure_timeout_ms: 100,
        heartbeat_interval_ms: 30,
        lease_duration_ms: 250,
        ..Default::default()
    };
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        NodeId::from("node-A".to_string()),
        network,
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&NodeId::from("node-A".to_string())),
        config,
        None,
    ));

    let worker = make_worker_with_transport("node-A", transport)
        .with_max_concurrent_tasks(4)
        .with_failover_manager(failover.clone());

    let hb = NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: std::collections::BTreeMap::new(),
        platform: None,
        available_quotas: std::collections::BTreeMap::new(),
        node_id: NodeId::from("node-B".to_string()),
        active_workflows: vec![],
        timestamp_ms: crate::common::epoch_millis(),
        available_slots: 8,
        max_slots: 8,
        endpoint_addr: Some("node-B-addr".to_string()),
        role: crate::common::NodeRole::Both,
        draining: false,
    };
    failover.handle_heartbeat(&hb);
    // last_heartbeat_ms 由接收方本地时钟记录；真实等待超过
    // failure_timeout_ms（100ms）使其失联。
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert!(matches!(
        worker.route_task(&unrouted_task(), &NodeId::from("node-A".to_string())),
        crate::runtime::workflow::RouteDecision::Local
    ));
}

#[tokio::test]
async fn select_remote_target_peer_not_better_than_local_returns_none() {
    let transport = Arc::new(ConfigurableMockTransport::new("node-A"));
    let network: Arc<dyn Transport> = transport.clone();
    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        NodeId::from("node-A".to_string()),
        network,
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&NodeId::from("node-A".to_string())),
        crate::common::FailoverConfig::default(),
        None,
    ));
    // 本地 4 个槽位，peer 也 4 个，不应被选中
    let worker = make_worker_with_transport("node-A", transport)
        .with_max_concurrent_tasks(4)
        .with_failover_manager(failover.clone());

    let hb = NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: std::collections::BTreeMap::new(),
        platform: None,
        available_quotas: std::collections::BTreeMap::new(),
        node_id: NodeId::from("node-B".to_string()),
        active_workflows: vec![],
        timestamp_ms: crate::common::epoch_millis(),
        available_slots: 4,
        max_slots: 4,
        endpoint_addr: Some("node-B-addr".to_string()),
        role: crate::common::NodeRole::Both,
        draining: false,
    };
    failover.handle_heartbeat(&hb);

    assert!(matches!(
        worker.route_task(&unrouted_task(), &NodeId::from("node-A".to_string())),
        crate::runtime::workflow::RouteDecision::Local
    ));
}

// ───────────────────────── forward_remote_task tests ─────────────────────────

#[tokio::test]
async fn forward_remote_task_uses_target_endpoint_addr_when_present() {
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::DispatchAck { accepted: true })),
    );
    let worker = make_worker_with_transport("node-A", transport.clone());

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-forward".to_string()),
        name: "forward_test".to_string(),
        payload: Vec::new(),
        workflow_id: None,
        target_node: Some(NodeId::from("node-B".to_string())),
        origin_node: None,
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: Some("custom-endpoint-addr".to_string()),
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    };

    let result = worker
        .forward_remote_task(&task, &NodeId::from("node-B".to_string()))
        .await;
    assert!(result.is_ok());
    assert_eq!(
        transport.take_requested_peer().as_deref(),
        Some("custom-endpoint-addr")
    );
}

#[tokio::test]
async fn forward_remote_task_falls_back_to_node_id() {
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::DispatchAck { accepted: true })),
    );
    let worker = make_worker_with_transport("node-A", transport.clone());

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-forward".to_string()),
        name: "forward_test".to_string(),
        payload: Vec::new(),
        workflow_id: None,
        target_node: Some(NodeId::from("node-B".to_string())),
        origin_node: None,
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    };

    let result = worker
        .forward_remote_task(&task, &NodeId::from("node-B".to_string()))
        .await;
    assert!(result.is_ok());
    assert_eq!(transport.take_requested_peer().as_deref(), Some("node-B"));
}

#[tokio::test]
async fn forward_remote_task_rejected_ack_returns_error() {
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::DispatchAck { accepted: false })),
    );
    let worker = make_worker_with_transport("node-A", transport);

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-forward".to_string()),
        name: "forward_test".to_string(),
        payload: Vec::new(),
        workflow_id: None,
        target_node: Some(NodeId::from("node-B".to_string())),
        origin_node: None,
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    };

    let result = worker
        .forward_remote_task(&task, &NodeId::from("node-B".to_string()))
        .await;
    assert!(result.is_err());
}

// ───────────────────────── publish_task_completion ─────────────────────────

fn make_remote_task(origin: &str) -> TaskDefinition {
    TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-remote".to_string()),
        name: "remote_task".to_string(),
        payload: vec![1, 2, 3],
        workflow_id: Some(WorkflowId::from("wf-remote".to_string())),
        target_node: Some(NodeId::from("node-A".to_string())),
        origin_node: Some(NodeId::from(origin.to_string())),
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: Some("origin-addr".to_string()),
        lease_deadline_ms: 0,
    }
}

fn make_local_task() -> TaskDefinition {
    TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-local".to_string()),
        name: "local_task".to_string(),
        payload: vec![1, 2, 3],
        workflow_id: Some(WorkflowId::from("wf-local".to_string())),
        target_node: Some(NodeId::from("node-A".to_string())),
        origin_node: Some(NodeId::from("node-A".to_string())),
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

#[tokio::test]
async fn publish_task_completion_local_completed_publishes_event() {
    let (result_feed, mut result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (tx, _rx) = tokio::sync::mpsc::channel::<PendingResult>(16);

    let completion = TaskCompletion::Completed {
        attempt: 0,
        workflow_id: WorkflowId::from("wf-local".to_string()),
        task_id: TaskId::from("t-local".to_string()),
        task_name: "local_task".to_string(),
        result: vec![42],
        target_node: Some(NodeId::from("node-A".to_string())),
    };

    publish_task_completion(
        completion,
        &make_local_task(),
        &NodeId::from("node-A".to_string()),
        &*Arc::new(ConfigurableMockTransport::new("node-A")),
        &result_feed,
        &tx,
        &[],
    )
    .await;

    let event = tokio::time::timeout(Duration::from_millis(200), result_rx.recv())
        .await
        .expect("event in time")
        .expect("event present");
    assert!(matches!(
        event,
        TaskLifecycleEvent::Terminal(TaskCompletion::Completed { .. })
    ));
}

#[tokio::test]
async fn publish_task_completion_remote_ack_accepted_succeeds() {
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (tx, rx) = tokio::sync::mpsc::channel::<PendingResult>(16);
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::TaskResultAck { accepted: true })),
    );

    let completion = TaskCompletion::Completed {
        attempt: 0,
        workflow_id: WorkflowId::from("wf-remote".to_string()),
        task_id: TaskId::from("t-remote".to_string()),
        task_name: "remote_task".to_string(),
        result: vec![42],
        target_node: Some(NodeId::from("node-A".to_string())),
    };

    publish_task_completion(
        completion,
        &make_remote_task("node-B"),
        &NodeId::from("node-A".to_string()),
        &*transport,
        &result_feed,
        &tx,
        &[],
    )
    .await;

    // 直接送达成功，不应入队 pending result。
    assert_eq!(rx.len(), 0);
}

#[tokio::test]
async fn publish_task_completion_remote_ack_rejected_enqueues_retry() {
    let _tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (tx, rx) = tokio::sync::mpsc::channel::<PendingResult>(16);
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::TaskResultAck { accepted: false })),
    );

    let completion = TaskCompletion::Completed {
        attempt: 0,
        workflow_id: WorkflowId::from("wf-remote".to_string()),
        task_id: TaskId::from("t-remote".to_string()),
        task_name: "remote_task".to_string(),
        result: vec![42],
        target_node: Some(NodeId::from("node-A".to_string())),
    };

    publish_task_completion(
        completion,
        &make_remote_task("node-B"),
        &NodeId::from("node-A".to_string()),
        &*transport,
        &result_feed,
        &tx,
        &[],
    )
    .await;

    assert_eq!(rx.len(), 1, "rejected ack should enqueue pending result");
}

#[tokio::test]
async fn publish_task_completion_remote_unexpected_response_enqueues_retry() {
    let _tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (tx, rx) = tokio::sync::mpsc::channel::<PendingResult>(16);
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::DispatchAck { accepted: true })),
    );

    let completion = TaskCompletion::Completed {
        attempt: 0,
        workflow_id: WorkflowId::from("wf-remote".to_string()),
        task_id: TaskId::from("t-remote".to_string()),
        task_name: "remote_task".to_string(),
        result: vec![42],
        target_node: Some(NodeId::from("node-A".to_string())),
    };

    publish_task_completion(
        completion,
        &make_remote_task("node-B"),
        &NodeId::from("node-A".to_string()),
        &*transport,
        &result_feed,
        &tx,
        &[],
    )
    .await;

    assert_eq!(
        rx.len(),
        1,
        "unexpected response should enqueue pending result"
    );
}

#[tokio::test]
async fn publish_task_completion_remote_network_error_enqueues_retry() {
    let _tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (tx, rx) = tokio::sync::mpsc::channel::<PendingResult>(16);
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Err(ActantError::Network("down".into()))),
    );

    let completion = TaskCompletion::Completed {
        attempt: 0,
        workflow_id: WorkflowId::from("wf-remote".to_string()),
        task_id: TaskId::from("t-remote".to_string()),
        task_name: "remote_task".to_string(),
        result: vec![42],
        target_node: Some(NodeId::from("node-A".to_string())),
    };

    publish_task_completion(
        completion,
        &make_remote_task("node-B"),
        &NodeId::from("node-A".to_string()),
        &*transport,
        &result_feed,
        &tx,
        &[],
    )
    .await;

    assert_eq!(rx.len(), 1, "network error should enqueue pending result");
}

#[tokio::test]
async fn publish_task_completion_remote_waits_for_queue_capacity() {
    let _tap = crate::runtime::events::EventTap::new();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    // 容量 1，先占满；发布方必须等待而不是丢弃结果或发本地 Failed。
    let (tx, mut rx) = tokio::sync::mpsc::channel::<PendingResult>(1);
    tx.send(PendingResult {
        target: "origin-addr".to_string(),
        request: DirectRequest::Ping,
        attempts: 0,
    })
    .await
    .unwrap();
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::TaskResultAck { accepted: false })),
    );
    let node_id = NodeId::from("node-A".to_string());
    let task = make_remote_task("node-B");

    let completion = TaskCompletion::Completed {
        attempt: 0,
        workflow_id: WorkflowId::from("wf-remote".to_string()),
        task_id: TaskId::from("t-remote".to_string()),
        task_name: "remote_task".to_string(),
        result: vec![42],
        target_node: Some(NodeId::from("node-A".to_string())),
    };

    let publish = publish_task_completion(
        completion,
        &task,
        &node_id,
        &*transport,
        &result_feed,
        &tx,
        &[],
    );
    tokio::pin!(publish);

    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut publish)
            .await
            .is_err(),
        "full retry queue must backpressure the publisher"
    );

    // 释放一个槽位后发布应完成，结果进入重试队列。
    let _ = rx.recv().await.expect("prefilled entry");
    tokio::time::timeout(Duration::from_millis(200), &mut publish)
        .await
        .expect("publish completes after capacity frees");
    assert!(rx.recv().await.is_some(), "result must be enqueued");
}

// ───────────────────────── build_completion_from_dispatch_result ─────────────────────────

fn make_task_for_completion(id: &str, name: &str) -> TaskDefinition {
    TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from(id.to_string()),
        name: name.to_string(),
        payload: Vec::new(),
        workflow_id: Some(WorkflowId::from("wf-completion".to_string())),
        target_node: Some(NodeId::from("node-A".to_string())),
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

#[test]
fn build_completion_from_ok_result_returns_completed() {
    let task = make_task_for_completion("t-ok", "ok_task");
    let result: DispatchResult = Ok(Ok(crate::common::TaskOutcome::Completed(vec![1, 2, 3])));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Completed { result, .. } => assert_eq!(result, vec![1, 2, 3]),
        other => panic!("expected Completed, got {:?}", other),
    }
}

#[test]
fn build_completion_from_task_outcome_failed_preserves_payload() {
    let task = make_task_for_completion("t-biz", "biz_task");
    let result: DispatchResult = Ok(Ok(crate::common::TaskOutcome::Failed {
        error: "ValueError: bad input".into(),
        payload: b"pickled-exception".to_vec(),
    }));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Failed { error, payload, .. } => {
            // 内核不解析载荷，摘要直接取自 worker 给出的文本。
            // 业务失败不带 `[actant:kind]` 前缀：异常由 payload 还原，前缀
            // 只会在事件与工作流 error 的展示面上留下噪音。
            assert_eq!(error, "ValueError: bad input");
            // 载荷必须原样保留：提交方靠它还原原异常类型。
            assert_eq!(payload, b"pickled-exception");
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

/// worker 回报取消（`TaskOutcome::Cancelled`）同样映射为取消终态，
/// 不得进入失败重试裁决。
#[test]
fn build_completion_from_task_outcome_cancelled_returns_cancelled() {
    let task = make_task_for_completion("t-biz-cancel", "biz_cancel");
    let result: DispatchResult = Ok(Ok(crate::common::TaskOutcome::Cancelled));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Cancelled { task_id, .. } => assert_eq!(task_id.as_str(), "t-biz-cancel"),
        other => panic!("expected Cancelled, got {:?}", other),
    }
}

#[test]
fn build_completion_from_dispatch_error_returns_failed() {
    let task = make_task_for_completion("t-err", "err_task");
    let result: DispatchResult = Ok(Err(ActantError::Task("dispatch failed".into())));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Failed { error, .. } => {
            assert!(error.contains("dispatch failed"));
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

/// worker 进程崩溃类失败必须保持 `[actant:worker]` kind。
///
/// kind 前缀决定 Python 侧重建哪个异常子类：标成 `task` 会让「执行进程崩溃」
/// 与普通业务失败同为 `TaskError`，而 `fail_outbound_tasks_to` 对「执行节点失联」
/// 用的是 `worker`——同一类基础设施失败在两条路径上不能给出不同异常类型。
#[test]
fn build_completion_from_worker_error_keeps_worker_kind() {
    let task = make_task_for_completion("t-worker", "worker_task");
    let result: DispatchResult = Ok(Err(ActantError::Worker(
        "worker process crashed while executing task".into(),
    )));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Failed { error, .. } => {
            assert!(
                error.starts_with("[actant:worker] "),
                "worker crash must keep the worker kind, got {error:?}"
            );
            assert!(error.contains("worker process crashed"));
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

/// 非 worker 类错误仍按 `task` kind 上报（不要因为上一条把一切都标成 worker）。
#[test]
fn build_completion_from_task_error_uses_task_kind() {
    let task = make_task_for_completion("t-task-kind", "task_kind");
    let result: DispatchResult = Ok(Err(ActantError::Task("business failure".into())));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Failed { error, .. } => {
            assert!(
                error.starts_with("[actant:task] "),
                "non-worker errors must keep the task kind, got {error:?}"
            );
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

/// 取消（`ActantError::Cancelled`）必须映射为取消终态而非失败。
///
/// 回归防护：映射为 Failed 会让已取消的任务进入重试裁决被重新入队执行
/// （取消被"复活"），并在 fail-fast 策略下把工作流错误判为 Failed。
#[test]
fn build_completion_from_cancelled_dispatch_returns_cancelled() {
    let task = make_task_for_completion("t-cancel", "cancel_task");
    let result: DispatchResult = Ok(Err(ActantError::Cancelled("task cancelled".into())));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Cancelled { task_id, .. } => {
            assert_eq!(task_id.as_str(), "t-cancel");
        }
        other => panic!("expected Cancelled, got {:?}", other),
    }
}

#[test]
fn build_completion_from_static_str_panic_returns_failed() {
    let task = make_task_for_completion("t-panic", "panic_task");
    let payload: Box<dyn std::any::Any + Send> = Box::new("static panic msg");
    let result: DispatchResult = Err(payload);
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Failed { error, .. } => {
            // panic 原文不透传到 wire（TaskCompletion::Failed.error 会被序列化
            // 发往 orchestrator 节点），仅保留通用 "dispatcher panicked" 标记。
            assert!(
                error.contains("dispatcher panicked"),
                "error should contain generic 'dispatcher panicked', got: {error}"
            );
            assert!(
                !error.contains("static panic msg"),
                "panic message must NOT leak to wire-bound error field, got: {error}"
            );
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

#[test]
fn build_completion_from_string_panic_returns_failed() {
    let task = make_task_for_completion("t-panic-string", "panic_string_task");
    let payload: Box<dyn std::any::Any + Send> = Box::new("owned panic msg".to_string());
    let result: DispatchResult = Err(payload);
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Failed { error, .. } => {
            assert!(
                error.contains("dispatcher panicked"),
                "error should contain generic 'dispatcher panicked', got: {error}"
            );
            assert!(
                !error.contains("owned panic msg"),
                "panic message must NOT leak to wire-bound error field, got: {error}"
            );
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

#[test]
fn build_completion_from_non_string_panic_returns_failed() {
    let task = make_task_for_completion("t-panic-nonstring", "panic_nonstring_task");
    let payload: Box<dyn std::any::Any + Send> = Box::new(42i32);
    let result: DispatchResult = Err(payload);
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(1000),
    );
    match completion {
        TaskCompletion::Failed { error, .. } => {
            assert!(
                error.contains("dispatcher panicked"),
                "error should contain generic 'dispatcher panicked', got: {error}"
            );
            assert!(
                !error.contains("<non-string panic>"),
                "non-string panic placeholder must NOT leak to wire-bound error field, got: {error}"
            );
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

#[tokio::test]
async fn build_completion_from_timeout_returns_failed() {
    let task = make_task_for_completion("t-timeout", "timeout_task");
    // 硬超时由 dispatcher 内部强杀 worker 后返回 `ActantError::Timeout`。
    let result: DispatchResult = Ok(Err(ActantError::Timeout("timed out".into())));
    let completion = build_completion_from_dispatch_result(
        result,
        &task,
        crate::common::epoch_millis(),
        Duration::from_millis(500),
    );
    match completion {
        TaskCompletion::Failed { error, .. } => {
            assert!(error.contains("task timed out after 500ms"));
        }
        other => panic!("expected Failed, got {:?}", other),
    }
}

// ───────────────────────── is_worker_crash ─────────────────────────

#[test]
fn worker_crash_classifies_only_worker_error_as_crash() {
    // 仅 `ActantError::Worker`（worker 子进程异常退出）被视为"进程崩溃"，触发故障转移。
    assert!(is_worker_crash(&Ok(Err(ActantError::Worker(
        "worker process crashed while executing task".into(),
    )))));

    // 业务失败、硬超时、成功、panic 均不视为进程崩溃。
    assert!(!is_worker_crash(&Ok(Err(ActantError::Task(
        "dispatch failed".into(),
    )))));
    assert!(!is_worker_crash(&Ok(Err(ActantError::Timeout(
        "task timed out".into(),
    )))));
    assert!(!is_worker_crash(&Ok(Ok(
        crate::common::TaskOutcome::Completed(vec![1, 2, 3])
    ))));
    let panic_payload: Box<dyn std::any::Any + Send> = Box::new("boom".to_string());
    assert!(!is_worker_crash(&Err(panic_payload)));
}

#[tokio::test]
async fn workspace_crash_failover_config_defaults() {
    // 崩溃故障转移默认上限为 3（首次执行 + 最多 2 次转移），并在 Worker 构造时生效。
    let worker = make_worker("node-A");
    let cfg = WorkerConfig::default();
    assert_eq!(cfg.crash_failover_max_attempts, 3);
    assert_eq!(worker.crash_failover_max_attempts, 3);
}
// ───────────────────────── Worker background loops ─────────────────────────

#[tokio::test]
async fn start_network_event_loop_runs_and_shuts_down_on_cancel() {
    let worker = make_worker("node-net-loop");
    worker.start_network_event_loop();
    // 发送 cancel 信号，后台任务应退出，不 panic 即通过。
    worker.shutdown();
    tokio::time::sleep(Duration::from_millis(50)).await;
}

// ───────────────────────── 崩溃故障转移重入队 ─────────────────────────

/// 记录入队任务的调度器：既能出队预置任务，也能捕获每次 `enqueue`（含崩溃重入队）。
struct RecordingScheduler {
    queue: parking_lot::Mutex<std::collections::VecDeque<TaskDefinition>>,
    recorded: Arc<parking_lot::Mutex<Vec<TaskDefinition>>>,
}

impl RecordingScheduler {
    fn new() -> Self {
        Self {
            queue: parking_lot::Mutex::new(std::collections::VecDeque::new()),
            recorded: Arc::new(parking_lot::Mutex::new(Vec::new())),
        }
    }

    fn seed(&self, task: TaskDefinition) {
        self.queue.lock().push_back(task);
    }
}

#[async_trait::async_trait]
impl Scheduler for RecordingScheduler {
    async fn enqueue(&self, task: TaskDefinition) -> crate::common::Result<()> {
        self.recorded.lock().push(task.clone());
        self.queue.lock().push_back(task);
        Ok(())
    }

    async fn enqueue_batch(
        &self,
        tasks: Vec<TaskDefinition>,
    ) -> std::result::Result<(), crate::runtime::workflow::EnqueueFailure> {
        for t in tasks {
            let _ = self.enqueue(t).await;
        }
        Ok(())
    }

    async fn try_dequeue(&self) -> crate::common::Result<Option<TaskDefinition>> {
        Ok(self.queue.lock().pop_front())
    }

    async fn dequeue_batch(&self, limit: usize) -> crate::common::Result<Vec<TaskDefinition>> {
        let mut out = Vec::new();
        let mut q = self.queue.lock();
        for _ in 0..limit {
            match q.pop_front() {
                Some(t) => out.push(t),
                None => break,
            }
        }
        Ok(out)
    }

    async fn remove_workflow_tasks(&self, _workflow_id: &crate::common::WorkflowId) -> usize {
        0
    }
}

/// 模拟 worker 子进程崩溃的分发器：立即返回 `ActantError::Worker`。
struct CrashDispatcher;

#[async_trait::async_trait]
impl crate::runtime::dispatcher::TaskDispatcher for CrashDispatcher {
    async fn dispatch(
        &self,
        _task: &crate::common::TaskDefinition,
        _cancel_flag: crate::runtime::dispatcher::CancelFlag,
        _timeout: Duration,
    ) -> crate::common::Result<crate::common::TaskOutcome> {
        Err(ActantError::Worker(
            "worker process crashed while executing task".into(),
        ))
    }
}

#[tokio::test]
async fn worker_crash_reenqueues_task_for_failover() {
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-A"));
    let scheduler = Arc::new(RecordingScheduler::new());
    let scheduler_trait: Arc<dyn Scheduler> = scheduler.clone();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let dispatcher: Arc<dyn crate::runtime::dispatcher::TaskDispatcher> = Arc::new(CrashDispatcher);
    let handle = tokio::runtime::Handle::current();

    let worker = Worker::new(
        NodeId::from("node-A".to_string()),
        network,
        crate::runtime::workflow::worker::WorkerChannels {
            tap: crate::runtime::events::EventTap::new(),
            result_feed: result_feed.clone(),
            task_notify: Arc::new(tokio::sync::Notify::new()),
        },
        scheduler_trait,
        dispatcher,
        &WorkerConfig::default(),
        Vec::new(),
        handle,
    );

    scheduler.seed(TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-crash".to_string()),
        name: "crash_task".to_string(),
        payload: Vec::new(),
        workflow_id: Some(WorkflowId::from("wf-crash".to_string())),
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
    });

    let pending_tx = start_pending_result_loop(
        worker.network.clone(),
        worker.cancel_rx.clone(),
        worker.result_retry_base_delay,
        worker.pending_result_channel_capacity,
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let loop_fut = worker.run_task_execution_loop(&pending_tx, &notify);
    tokio::pin!(loop_fut);

    // 轮询等待崩溃重入队（remote_fallback_delay 默认 500ms）完成，总超时 5s，
    // 轮询断言不依赖固定时序窗口（固定窗口在慢机上有边界 flake）。每 20ms 检查一次
    // 重入队条件；执行循环若提前退出视为失败。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !scheduler.recorded.lock().is_empty() {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {
                panic!("crash-failover re-enqueue did not happen within 5s");
            }
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            result = &mut loop_fut => {
                result.unwrap();
                panic!("task execution loop exited before crash-failover re-enqueue");
            }
        }
    }

    let recorded = scheduler.recorded.lock().clone();
    // 首次重入队（attempt 1）与下一次（attempt 2）之间至少间隔
    // remote_fallback_delay（500ms），检测到首次后立即快照，恰好捕获一次。
    // attempt 递增、target_node 清空（交由路由器重选），且保留原 task_id。
    assert_eq!(recorded.len(), 1, "expected one crash-failover re-enqueue");
    let rerouted = &recorded[0];
    assert_eq!(rerouted.id.as_str(), "t-crash");
    assert_eq!(
        rerouted.attempt, 1,
        "attempt should be incremented on failover"
    );
    assert_eq!(
        rerouted.target_node, None,
        "target should be cleared for re-route"
    );

    worker.shutdown();
}

#[tokio::test]
async fn run_task_execution_loop_enters_drain_and_stops() {
    let worker = make_worker("node-run-loop");
    let pending_tx = start_pending_result_loop(
        worker.network.clone(),
        worker.cancel_rx.clone(),
        worker.result_retry_base_delay,
        worker.pending_result_channel_capacity,
    );

    let handle = tokio::spawn(async move {
        // 先置 Draining 再进入 loop，loop 开头检测到 Draining 会直接退出。
        worker.mark_draining();
        let notify = worker.task_notify.clone();
        worker
            .run_task_execution_loop(&pending_tx, &notify)
            .await
            .unwrap();
    });

    tokio::time::timeout(Duration::from_millis(500), handle)
        .await
        .expect("run_task_execution_loop should exit after drain")
        .expect("spawn should not panic");
}

#[tokio::test]
async fn run_task_execution_loop_cancel_signal_triggers_drain() {
    let worker = make_worker("node-cancel-loop");
    let pending_tx = start_pending_result_loop(
        worker.network.clone(),
        worker.cancel_rx.clone(),
        worker.result_retry_base_delay,
        worker.pending_result_channel_capacity,
    );

    let handle = tokio::spawn(async move {
        // 让 loop 先运行一小段时间，然后 cancel。
        let cancel_tx = worker.cancel.clone();
        let notify = worker.task_notify.clone();
        let loop_fut = worker.run_task_execution_loop(&pending_tx, &notify);
        tokio::pin!(loop_fut);
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(50)) => {
                let _ = cancel_tx.send(true);
                // loop_fut 在 drain 后应完成。
                loop_fut.await.unwrap();
            }
            result = &mut loop_fut => {
                result.unwrap();
            }
        }
    });

    tokio::time::timeout(Duration::from_millis(500), handle)
        .await
        .expect("run_task_execution_loop should exit after cancel")
        .expect("spawn should not panic");
}

#[tokio::test]
async fn forward_remote_task_unexpected_response_returns_error() {
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Ok(DirectResponse::TaskResultAck { accepted: true })),
    );
    let worker = make_worker_with_transport("node-A", transport);

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-forward".to_string()),
        name: "forward_test".to_string(),
        payload: Vec::new(),
        workflow_id: None,
        target_node: Some(NodeId::from("node-B".to_string())),
        origin_node: None,
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    };

    let result = worker
        .forward_remote_task(&task, &NodeId::from("node-B".to_string()))
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn forward_remote_task_network_error_returns_error() {
    let transport = Arc::new(
        ConfigurableMockTransport::new("node-A")
            .with_direct_response(Err(ActantError::Network("down".into()))),
    );
    let worker = make_worker_with_transport("node-A", transport);

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-forward".to_string()),
        name: "forward_test".to_string(),
        payload: Vec::new(),
        workflow_id: None,
        target_node: Some(NodeId::from("node-B".to_string())),
        origin_node: None,
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    };

    let result = worker
        .forward_remote_task(&task, &NodeId::from("node-B".to_string()))
        .await;
    assert!(result.is_err());
}

// ───────────────────────── 重入队弹跳上限 ─────────────────────────

#[tokio::test]
async fn record_reroute_bounce_fails_task_after_limit() {
    let worker = make_worker("node-bounce");
    for _ in 0..MAX_REROUTE_BOUNCES {
        assert!(
            !worker.record_reroute_bounce("task-bounce"),
            "bounces within the limit must not fail the task"
        );
    }
    assert!(
        worker.record_reroute_bounce("task-bounce"),
        "bounce {MAX_REROUTE_BOUNCES}+1 must fail the task"
    );
    // 超限时计数已清零：新任务同名 id 重新从 1 计。
    assert!(!worker.record_reroute_bounce("task-bounce"));
}

// ───────────────────────── drain 丢任务补偿 ─────────────────────────

#[tokio::test]
async fn publish_drained_task_cancellation_publishes_local_cancelled_event() {
    let (result_feed, mut result_rx) = crate::runtime::events::TaskResultFeed::new();
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-drain-local"));
    let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel::<PendingResult>(4);

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-drain-local".to_string()),
        name: "drain-local".to_string(),
        payload: vec![],
        workflow_id: Some(WorkflowId::from("wf-drain")),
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
    };

    // 本地任务结算只发布事件：drain 丢弃的任务以 TaskCancelled
    // 事件通知订阅者，不经 orchestrator 回灌（编排推进由 Python 事件泵经
    // `Worker::report_task_results_batch` 桥发起）。
    let node_id = NodeId::from("node-drain-local".to_string());
    publish_drained_task_cancellation(
        task,
        &DrainNotifyCtx {
            node_id: &node_id,
            network: network.as_ref(),
            result_feed: &result_feed,
            pending_results: &pending_tx,
            signing_key: &[],
        },
    )
    .await;

    let event = result_rx.recv().await.expect("event published");
    match event {
        TaskLifecycleEvent::Terminal(completion @ TaskCompletion::Cancelled { .. }) => {
            assert_eq!(completion.task_id().to_string(), "t-drain-local");
            assert_eq!(completion.workflow_id().as_str(), "wf-drain");
        }
        other => panic!("expected Cancelled terminal, got {other:?}"),
    }
}

#[tokio::test]
async fn publish_drained_task_cancellation_enqueues_remote_result_for_origin() {
    // 远端任务（origin != 本节点）：Cancelled 完成经 publish_task_completion
    // 走直连回传；MockTransport 直连失败时结果进入重试队列（不静默丢失）。
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-drain-remote"));
    let (pending_tx, mut pending_rx) = tokio::sync::mpsc::channel::<PendingResult>(4);

    let task = TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-drain-remote".to_string()),
        name: "drain-remote".to_string(),
        payload: vec![],
        workflow_id: Some(WorkflowId::from("wf-drain-remote")),
        target_node: None,
        origin_node: Some(NodeId::from("node-origin".to_string())),
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    };

    // 远端任务（origin != 本节点）：结算经直连回传 origin 节点，本地不落
    // orchestrator。
    let node_id = NodeId::from("node-drain-remote".to_string());
    publish_drained_task_cancellation(
        task,
        &DrainNotifyCtx {
            node_id: &node_id,
            network: network.as_ref(),
            result_feed: &result_feed,
            pending_results: &pending_tx,
            signing_key: &[],
        },
    )
    .await;

    // test_support::MockTransport 的 send_direct_request 返回 Err →
    // 结果应进入 pending retry queue 而非被丢弃。
    let pending = tokio::time::timeout(Duration::from_secs(1), pending_rx.recv())
        .await
        .expect("result should be enqueued for retry")
        .expect("channel open");
    assert_eq!(pending.target, "node-origin");
}

// ───────────────────────── delivery 超限补偿事件 ─────────────────────────

#[tokio::test]
async fn pending_result_loop_never_gives_up_and_publishes_no_local_compensation() {
    let transport = Arc::new(MockTransport::new("node-comp"));
    let (_result_feed, mut result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let pending_tx = start_pending_result_loop(transport, cancel_rx, Duration::from_millis(1), 10);

    let req = crate::runtime::network::DirectRequest::TaskResult {
        workflow_id: WorkflowId::from("wf-comp".to_string()),
        task_id: TaskId::from("t-comp".to_string()),
        task_name: "comp".to_string(),
        outcome: crate::common::TaskOutcome::Completed(vec![1]),
        worker_node: NodeId::from("node-comp".to_string()),
        attempt: 0,
    };
    pending_tx
        .send(PendingResult {
            target: "peer-comp".to_string(),
            request: req,
            attempts: 1,
        })
        .await
        .unwrap();

    // origin 在远端，本地 TaskFailed 无法终止它的等待；必须继续重试。
    let event = tokio::time::timeout(Duration::from_millis(100), result_rx.recv()).await;
    assert!(
        event.is_err(),
        "executor must not publish a local compensation event"
    );
}

// ───────────────────────── detached re-enqueue 终态回退 ─────────────────────────

fn reenqueue_ctx(
    result_feed: &crate::runtime::events::TaskResultFeed,
    state: tokio::sync::watch::Receiver<WorkerState>,
) -> super::completion::ReenqueueCtx {
    let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel(4);
    super::completion::ReenqueueCtx {
        node_id: NodeId::from("node-requeue".to_string()),
        network: Arc::new(MockTransport::new("node-requeue")),
        result_feed: result_feed.clone(),
        pending_results: pending_tx,
        state,
        defer_state: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        signing_key: Vec::new(),
    }
}

#[tokio::test]
async fn reenqueue_cancels_pending_task_when_worker_draining() {
    let (result_feed, mut result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (_state_tx, state_rx) = tokio::sync::watch::channel(WorkerState::Draining);
    let ctx = reenqueue_ctx(&result_feed, state_rx);
    let scheduler: Arc<dyn Scheduler> = Arc::new(RejectingScheduler);
    let mut task = unrouted_task();
    task.id = TaskId::from("t-requeue-drain".to_string());

    super::completion::reenqueue_with_retry(scheduler, task, &ctx, "test re-enqueue").await;

    let event = tokio::time::timeout(Duration::from_millis(500), result_rx.recv())
        .await
        .expect("cancellation must be published before drain")
        .expect("event present");
    assert!(matches!(
        event,
        TaskLifecycleEvent::Terminal(TaskCompletion::Cancelled { .. })
    ));
}

#[tokio::test]
async fn reenqueue_publishes_failed_after_scheduler_keeps_rejecting() {
    let (result_feed, mut result_rx) = crate::runtime::events::TaskResultFeed::new();
    let (_state_tx, state_rx) = tokio::sync::watch::channel(WorkerState::Running);
    let ctx = reenqueue_ctx(&result_feed, state_rx);
    // 终态发布必须清理延后/弹跳跟踪：detached 重入队路径补发终态时
    // 任务已离开调度循环，遗留条目既泄漏内存，也会在 task_id 复用时把
    // 新任务误判为早已 starvation。
    ctx.defer_state
        .lock()
        .entry("t-requeue-fail".to_string())
        .or_default()
        .reason = Some("boom".to_string());
    let scheduler: Arc<dyn Scheduler> = Arc::new(RejectingScheduler);
    let mut task = unrouted_task();
    task.id = TaskId::from("t-requeue-fail".to_string());

    super::completion::reenqueue_with_retry(scheduler, task, &ctx, "test re-enqueue").await;

    let event = tokio::time::timeout(Duration::from_secs(2), result_rx.recv())
        .await
        .expect("failure must be published after retries")
        .expect("event present");
    assert!(matches!(
        event,
        TaskLifecycleEvent::Terminal(TaskCompletion::Failed { .. })
    ));
    assert!(
        ctx.defer_state.lock().is_empty(),
        "terminal publish must clear the whole tracking entry"
    );
}

/// 工作流已让位给对端时，已出队（`inflight`）的任务不得派发。
///
/// 排队中的任务由 `FailoverManager::handle_claim` 撤销，但预取到 `inflight` 的
/// 那部分撤不掉。放出去会让副作用在新旧两个主上各发生一次，而本地 slot 已被
/// `remove_active_workflow` 摘掉，完成回灌无处可去、结果静默丢弃。
///
/// 本用例走真实执行循环：任务确实从调度器出队，随后被租约闸拦下。
#[tokio::test]
async fn dispatch_gate_drops_task_when_workflow_lease_held_by_peer() {
    /// 记录是否被调用；被调用即说明租约闸没生效。
    struct CountingDispatcher {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl crate::runtime::dispatcher::TaskDispatcher for CountingDispatcher {
        async fn dispatch(
            &self,
            _task: &crate::common::TaskDefinition,
            _cancel_flag: crate::runtime::dispatcher::CancelFlag,
            _timeout: Duration,
        ) -> crate::common::Result<crate::common::TaskOutcome> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(crate::common::TaskOutcome::Completed(Vec::new()))
        }
    }

    let network: Arc<dyn Transport> = Arc::new(MockTransport::new("node-A"));
    let scheduler = Arc::new(RecordingScheduler::new());
    let scheduler_trait: Arc<dyn Scheduler> = scheduler.clone();
    let (result_feed, _result_rx) = crate::runtime::events::TaskResultFeed::new();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dispatcher: Arc<dyn crate::runtime::dispatcher::TaskDispatcher> =
        Arc::new(CountingDispatcher {
            calls: calls.clone(),
        });
    let handle = tokio::runtime::Handle::current();

    let failover = Arc::new(crate::runtime::workflow::FailoverManager::with_config(
        NodeId::from("node-A".to_string()),
        network.clone(),
        Arc::new(crate::runtime::actor::ActorSystem::new()),
        crate::common::ActorId::workflow(&NodeId::from("node-A".to_string())),
        crate::common::FailoverConfig::default(),
        None,
    ));

    let worker = Worker::new(
        NodeId::from("node-A".to_string()),
        network,
        crate::runtime::workflow::worker::WorkerChannels {
            tap: crate::runtime::events::EventTap::new(),
            result_feed: result_feed.clone(),
            task_notify: Arc::new(tokio::sync::Notify::new()),
        },
        scheduler_trait,
        dispatcher,
        &WorkerConfig::default(),
        Vec::new(),
        handle,
    )
    .with_failover_manager(failover.clone());

    // 让位：对端 claim 了该工作流（本地 slot 被摘除、租约归对端）。
    let workflow_id = WorkflowId::from("wf-relinquished".to_string());
    failover
        .handle_claim(&crate::common::OrchestratorClaim {
            node_id: NodeId::from("node-Z".to_string()),
            workflow_id: workflow_id.clone(),
            timestamp_ms: crate::common::epoch_millis(),
        })
        .await;
    assert!(!failover.dispatch_permitted(&workflow_id));

    scheduler.seed(TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-relinquished".to_string()),
        name: "relinquished_task".to_string(),
        payload: Vec::new(),
        workflow_id: Some(workflow_id.clone()),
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
    });

    let pending_tx = start_pending_result_loop(
        worker.network.clone(),
        worker.cancel_rx.clone(),
        worker.result_retry_base_delay,
        worker.pending_result_channel_capacity,
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let loop_fut = worker.run_task_execution_loop(&pending_tx, &notify);
    tokio::pin!(loop_fut);

    // 轮询等待任务离开调度器（被出队），再确认它没有被派发。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if scheduler.queue.lock().is_empty() {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {
                panic!("task was never dequeued within 5s");
            }
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            result = &mut loop_fut => {
                result.unwrap();
                panic!("task execution loop exited while waiting for the gate");
            }
        }
    }
    // 再给执行循环一点时间：若闸口缺失，dispatch 会在这段窗口内被调用。
    // 用 select 而不是裸 sleep——loop_fut 需要被轮询才会推进。
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(150)) => {}
        result = &mut loop_fut => {
            result.unwrap();
            panic!("task execution loop exited before the gate assertion");
        }
    }

    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "workflow lease held by another node: task must not be dispatched"
    );
}

// ───────────────────── 大结果：无 blob 通道时的投递边界 ─────────────────────

/// 结果超过 actor 报文上限且传输没有 blob 通道时必须报错。
///
/// 这条断言锁住的是「不再静默内联」：静默返回超限帧会让 COMPLETE_TASK 被
/// actor 拒绝、回灌重试耗尽后工作流永久停在 Running（旧行为）。
#[test]
fn inline_result_rejects_payload_over_actor_limit() {
    let oversized = vec![0u8; crate::common::MAX_DECODE_SIZE + 1];
    let err = super::completion::inline_result(oversized)
        .expect_err("oversized inline result must fail fast");
    let message = err.to_string();
    assert!(
        message.contains("no blob channel"),
        "error must name the missing capability: {message}"
    );
    assert!(
        message.contains(&crate::common::MAX_DECODE_SIZE.to_string()),
        "error must name the limit: {message}"
    );
}

/// 上限内（含恰好等于上限）的结果仍然内联交付。
#[test]
fn inline_result_accepts_payload_within_actor_limit() {
    let at_limit = vec![7u8; crate::common::MAX_DECODE_SIZE];
    let result = super::completion::inline_result(at_limit).expect("limit is inclusive");
    assert_eq!(result.len(), crate::common::MAX_DECODE_SIZE);
}

/// 部分入队失败时只重试 `unconsumed`：已入队任务不得重复执行。
#[tokio::test]
async fn enqueue_with_retry_only_retries_unconsumed_subset() {
    use parking_lot::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    struct PartialScheduler {
        attempts: AtomicUsize,
        enqueued: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl crate::runtime::workflow::Scheduler for PartialScheduler {
        async fn enqueue_batch(
            &self,
            mut tasks: Vec<TaskDefinition>,
        ) -> std::result::Result<(), crate::runtime::workflow::EnqueueFailure> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 && tasks.len() > 1 {
                let first = tasks.remove(0);
                self.enqueued.lock().push(first.name.clone());
                return Err(crate::runtime::workflow::EnqueueFailure::new(
                    crate::common::ActantError::Internal("partial enqueue".into()),
                    tasks,
                ));
            }
            for task in tasks {
                self.enqueued.lock().push(task.name.clone());
            }
            Ok(())
        }

        async fn try_dequeue(&self) -> crate::common::Result<Option<TaskDefinition>> {
            Ok(None)
        }

        async fn dequeue_batch(&self, _limit: usize) -> crate::common::Result<Vec<TaskDefinition>> {
            Ok(Vec::new())
        }

        async fn remove_workflow_tasks(&self, _workflow_id: &WorkflowId) -> usize {
            0
        }
    }

    let scheduler = Arc::new(PartialScheduler {
        attempts: AtomicUsize::new(0),
        enqueued: Mutex::new(Vec::new()),
    });
    let (feed, _rx) = TaskResultFeed::new();
    let tasks = vec![
        make_task_for_completion("a", "a"),
        make_task_for_completion("b", "b"),
        make_task_for_completion("c", "c"),
    ];

    super::completion::enqueue_with_retry(
        scheduler.clone(),
        tasks,
        Duration::ZERO,
        "test partial enqueue",
        &feed,
    )
    .await;

    assert_eq!(scheduler.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        scheduler.enqueued.lock().clone(),
        vec!["a".to_string(), "b".to_string(), "c".to_string()],
        "already-enqueued task must not be retried"
    );
}

// ───────────────────── 多池：跨池队头阻塞回归 ─────────────────────

/// default 池只有一个执行位且被慢任务占满时，gpu 池的任务必须立即派发。
///
/// 这是跨池队头阻塞的回归点：单队列 + 单桶票据会让慢任务占满全局并发后，
/// 其他池的任务只能在队列里等；按池 lane + 每池票据后，gpu 任务不受 default
/// 池占用影响。
#[tokio::test]
async fn pooled_worker_does_not_block_other_pool_when_default_pool_saturated() {
    use crate::runtime::pool::{PoolLayout, DEFAULT_POOL_NAME};
    use crate::runtime::workflow::TaskQueue;
    use std::collections::BTreeMap;

    struct GateDispatcher {
        started: Arc<parking_lot::Mutex<Vec<String>>>,
        completed: Arc<parking_lot::Mutex<Vec<String>>>,
        release: Arc<tokio::sync::Semaphore>,
    }

    #[async_trait::async_trait]
    impl TaskDispatcher for GateDispatcher {
        async fn dispatch(
            &self,
            task: &TaskDefinition,
            _cancel_flag: CancelFlag,
            _timeout: Duration,
        ) -> Result<TaskOutcome> {
            let id = task.id.as_str().to_string();
            if task.placement.claim.contains_key("gpu") {
                self.completed.lock().push(id);
                return Ok(TaskOutcome::Completed(Vec::new()));
            }
            // default 池任务：阻塞到测试显式放行，模拟慢任务占满执行位。
            self.started.lock().push(id);
            let permit = self
                .release
                .acquire()
                .await
                .map_err(|_| ActantError::Internal("release gate closed".into()))?;
            drop(permit);
            self.completed.lock().push(task.id.as_str().to_string());
            Ok(TaskOutcome::Completed(Vec::new()))
        }
    }

    fn pooled_task(id: &str, pool: Option<&str>) -> TaskDefinition {
        let mut placement = crate::common::Placement::default();
        if let Some(pool) = pool {
            placement.claim.insert(pool.to_string(), 1);
        }
        TaskDefinition {
            placement,
            pinned_target: false,
            id: TaskId::from(id.to_string()),
            name: id.to_string(),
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
            lease_deadline_ms: TaskDefinition::NO_LEASE,
        }
    }

    let node_id = NodeId::from("node-hol".to_string());
    let layout = Arc::new(
        PoolLayout::new(
            DEFAULT_POOL_NAME,
            BTreeMap::from([(DEFAULT_POOL_NAME.to_string(), 1), ("gpu".to_string(), 1)]),
        )
        .unwrap(),
    );
    let notify = Arc::new(tokio::sync::Notify::new());
    let scheduler: Arc<dyn Scheduler> = Arc::new(
        TaskQueue::pooled(
            layout.clone(),
            crate::common::scheduler_kind::FIFO,
            notify.clone(),
        )
        .unwrap(),
    );

    let started = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let completed = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let dispatcher: Arc<dyn TaskDispatcher> = Arc::new(GateDispatcher {
        started: started.clone(),
        completed: completed.clone(),
        release: release.clone(),
    });

    let config = WorkerConfig {
        max_concurrent_tasks: 2,
        node_quotas: BTreeMap::from([
            (DEFAULT_POOL_NAME.to_string(), 1u32),
            ("gpu".to_string(), 1u32),
        ]),
        ..WorkerConfig::default()
    };
    let (result_feed, _rx) = crate::runtime::events::TaskResultFeed::new();
    let worker = Worker::new(
        node_id,
        Arc::new(MockTransport::new("node-hol")),
        crate::runtime::workflow::worker::WorkerChannels {
            tap: crate::runtime::events::EventTap::new(),
            result_feed,
            task_notify: notify.clone(),
        },
        scheduler.clone(),
        dispatcher,
        &config,
        Vec::new(),
        tokio::runtime::Handle::current(),
    )
    .with_pool_layout(layout);

    scheduler
        .enqueue_batch(vec![
            pooled_task("d1", None),
            pooled_task("d2", None),
            pooled_task("g1", Some("gpu")),
        ])
        .await
        .unwrap();

    let pending_tx = start_pending_result_loop(
        worker.network.clone(),
        worker.cancel_rx.clone(),
        worker.result_retry_base_delay,
        worker.pending_result_channel_capacity,
    );
    let cancel = worker.cancel.clone();
    let task_notify = worker.task_notify.clone();
    let handle = tokio::spawn(async move {
        worker
            .run_task_execution_loop(&pending_tx, &task_notify)
            .await
    });

    // 等 default 池的慢任务真正开始执行，再断言 gpu 任务能在其未完成时结束。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while started.lock().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "default 池任务未在 5s 内开始执行"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    while completed.lock().iter().all(|id| id != "g1") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "gpu 任务被 default 池的慢任务阻塞（跨池队头阻塞）"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let completed_snapshot = completed.lock().clone();
    assert!(
        !completed_snapshot.iter().any(|id| id == "d1" || id == "d2"),
        "断言前提失败：default 池任务应仍在执行，实际已完成 {completed_snapshot:?}"
    );

    // 放行慢任务并正常关停。
    release.add_permits(8);
    cancel.send(true).expect("cancel receiver alive");
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("execution loop should exit after drain")
        .expect("execution loop should not panic")
        .expect("execution loop returned error");
}
