//! Unit tests extracted from `src/runtime/context.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use crate::common::wire::TOPIC_CANCEL;
use crate::common::{ActantConfig, ActorId, NodeId};
use crate::runtime::actor::ActorSystem;
use crate::runtime::capability::CapabilityRuntime;
use crate::runtime::dispatcher::{ProcessTaskDispatcher, TaskDispatcher};
use crate::runtime::events::EventTap;
use crate::runtime::state::{LmdbStore, Store};
use crate::test_support::MockTransport;
use tempfile::tempdir;

/// 构造一个不拉取 worker 子进程的进程池分发器，供 `Runtime::new` 传递
/// （运行时存储调度器，测试中不真正派发任务）。
fn hermetic_dispatcher() -> Arc<dyn TaskDispatcher> {
    Arc::new(ProcessTaskDispatcher::without_workers(Vec::new()))
}

fn make_runtime(node_id: &str) -> (Runtime, Arc<MockTransport>) {
    let transport = Arc::new(MockTransport::new(node_id));
    let network: Arc<dyn Transport> = transport.clone();
    let dir = tempdir().unwrap();
    let lmdb = LmdbStore::open(dir.path()).unwrap();
    let store = Store::new(lmdb);
    let actor_system = Arc::new(ActorSystem::new());
    let workflow_actor_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    let capability = Arc::new(CapabilityRuntime::new());
    let tap = EventTap::new();
    let (result_feed, result_rx) = crate::runtime::events::TaskResultFeed::new();
    let dispatcher = hermetic_dispatcher();
    let rt = Runtime::new(
        NodeId::from(node_id.to_string()),
        ActantConfig::default(),
        network,
        store,
        actor_system,
        workflow_actor_id,
        None,
        capability,
        tap,
        result_feed,
        result_rx,
        dispatcher,
    );
    (rt, transport)
}

fn make_runtime_only(node_id: &str) -> Runtime {
    make_runtime(node_id).0
}

#[test]
fn dropping_last_runtime_handle_unregisters_wire_key() {
    let node = NodeId::from("wire-drop-test".to_string());
    crate::common::register_wire_signing_key(&node, b"wire-drop-key".to_vec());
    assert!(
        crate::common::wire::wire_signing_key_registered(&node),
        "precondition: key must be registered"
    );

    let rt = make_runtime_only("wire-drop-test");
    let clone = rt.clone();
    // 克隆共享同一密钥所有权：先释放原件不得注销。
    drop(rt);
    assert!(
        crate::common::wire::wire_signing_key_registered(&node),
        "key must survive while a cloned Runtime handle is alive"
    );
    // 最后一个句柄释放 → Drop 兜底注销，避免进程级注册表泄漏。
    drop(clone);
    assert!(
        !crate::common::wire::wire_signing_key_registered(&node),
        "last Runtime handle drop must unregister the process-global wire key"
    );
}

#[test]
fn disarmed_wire_key_owner_does_not_clear_newer_registration() {
    // 显式 shutdown 注销本节点密钥后，旧 Runtime 的延迟 Drop（shutdown 失败时
    // 交给 GC）不得抹掉同 node_id 新 Runtime 已注册的密钥。
    let node = NodeId::from("wire-key-lifecycle".to_string());
    let rt = make_runtime_only("wire-key-lifecycle");

    crate::common::register_wire_signing_key(&node, Vec::new());
    rt.wire_key.disarm();
    crate::common::register_wire_signing_key(&node, b"newer-runtime-key".to_vec());

    drop(rt);
    assert!(
        crate::common::wire::wire_signing_key_registered(&node),
        "a disarmed owner must not unregister a key registered by a newer Runtime"
    );

    crate::common::register_wire_signing_key(&node, Vec::new());
}

#[test]
fn getters_return_configured_values() {
    let rt = make_runtime_only("node-X");
    assert_eq!(rt.node_id().as_str(), "node-X");
    assert_eq!(rt.workflow_actor_id().as_str(), "workflow-node-X");
    assert!(rt.worker().is_none());
    assert!(rt.network().node_id().as_str() == "node-X");
}

#[test]
fn take_result_receiver_is_exactly_once() {
    let rt = make_runtime_only("node-take");
    // 原件可取走唯一接收端。
    let mut rx = rt
        .take_result_receiver()
        .expect("original runtime must yield the receiver");
    // 二次取取得 None——单消费者契约由类型与状态共同保证。
    assert!(
        rt.take_result_receiver().is_none(),
        "second take must return None"
    );
    // 克隆体同样取不到（result_rx 不参与 Clone）。
    let clone = rt.clone();
    assert!(clone.take_result_receiver().is_none());
    // 取走后通道仍可用（发送端由 Worker / failover 持有）。
    assert!(rx.try_recv().is_err());
}

#[test]
fn register_background_loop_cancel_is_noop_on_shutdown_when_unused() {
    // 注册一个取消句柄但不发送，验证它被存入列表且不 panic。
    let rt = make_runtime_only("node-A");
    let (tx, _rx) = tokio::sync::watch::channel(false);
    rt.register_background_loop_cancel(tx);
    // 列表非空不影响其它访问器
    assert_eq!(rt.node_id().as_str(), "node-A");
}

#[test]
fn shutdown_completes_without_worker_or_actors() {
    // 无 worker、无已注册 Actor：shutdown 应顺序停止所有不存在的 Actor 并返回 Ok。
    let rt = make_runtime_only("node-A");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(rt.shutdown());
    assert!(result.is_ok(), "shutdown should succeed: {:?}", result);
}

#[test]
fn shutdown_sends_cancel_to_registered_loops() {
    // 注册一个取消句柄；shutdown 应发送 true，使 receiver 观察到 true。
    let rt = make_runtime_only("node-B");
    let (tx, rx) = tokio::sync::watch::channel(false);
    rt.register_background_loop_cancel(tx);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(rt.shutdown());
    assert!(result.is_ok());
    // 取消信号应已被发送
    assert!(*rx.borrow(), "cancel signal should be sent on shutdown");
}

#[test]
fn clone_preserves_handles() {
    // Runtime 是 Clone（廉价 Arc 句柄复制）；clone 后访问器应指向同一节点。
    let rt = make_runtime_only("node-C");
    let rt2 = rt.clone();
    assert_eq!(rt.node_id().as_str(), rt2.node_id().as_str());
    assert_eq!(
        rt.workflow_actor_id().as_str(),
        rt2.workflow_actor_id().as_str()
    );
}

#[tokio::test]
async fn store_accessor_round_trips_data() {
    // 验证 store 访问器返回的 Store 可正常读写（间接验证 Store 句柄有效）。
    let rt = make_runtime_only("node-D");
    rt.store().put("ctx-test", b"hello").await.unwrap();
    let val = rt.store().get("ctx-test").await.unwrap();
    assert_eq!(val, Some(b"hello".to_vec()));
}

#[test]
fn worker_slot_starts_empty_and_reports_absence() {
    let rt = make_runtime_only("node-E");
    assert!(rt.worker().is_none());
}

#[tokio::test]
async fn subscribe_cancel_and_broadcast_cancel() {
    let (rt, transport) = make_runtime("node-F");
    rt.subscribe_cancel().await.expect("subscribe cancel");
    rt.broadcast_cancel("task-1", "wf-1")
        .await
        .expect("broadcast cancel");
    assert!(transport.broadcast_count() >= 1);
    assert!(transport.subscribed_to(TOPIC_CANCEL));
}

#[test]
fn task_dispatcher_accessor_returns_handle() {
    let rt = make_runtime_only("node-G");
    // 仅验证访问器返回的句柄可调用 shutdown 而不 panic。
    rt.task_dispatcher().shutdown();
}

// ───────────────────────── submit_job 接线测试 ─────────────────────────

/// 记录入队任务的调度器桩：`dequeue_batch` 恒为空，任务留在记录里供断言。
///
/// 仅编译进测试产物；`with_scheduler` 注入后经 `RuntimeBuilder` 真实接管，
/// 确保 `submit_job` 走的是生产装配的 Worker 调度入口。
#[derive(Default)]
struct RecordingScheduler {
    enqueued: parking_lot::Mutex<Vec<crate::common::TaskDefinition>>,
}

#[async_trait::async_trait]
impl crate::runtime::workflow::Scheduler for RecordingScheduler {
    async fn enqueue(
        &self,
        task: crate::common::TaskDefinition,
    ) -> std::result::Result<(), crate::common::ActantError> {
        self.enqueued.lock().push(task);
        Ok(())
    }

    async fn enqueue_batch(
        &self,
        tasks: Vec<crate::common::TaskDefinition>,
    ) -> std::result::Result<(), crate::runtime::workflow::EnqueueFailure> {
        self.enqueued.lock().extend(tasks);
        Ok(())
    }

    async fn dequeue_batch(
        &self,
        _limit: usize,
    ) -> std::result::Result<Vec<crate::common::TaskDefinition>, crate::common::ActantError> {
        Ok(Vec::new())
    }

    async fn remove_workflow_tasks(&self, _workflow_id: &crate::common::WorkflowId) -> usize {
        0
    }
}

#[tokio::test]
async fn submit_job_enqueues_with_local_origin_through_builder() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node_id = NodeId::from("node-submit-job".to_string());
    let mut mock = MockTransport::new("node-submit-job");
    mock.local_peer_id = node_id.as_str().to_string();
    let scheduler = Arc::new(RecordingScheduler::default());

    let runtime =
        crate::runtime::builder::RuntimeBuilder::new(node_id.clone(), ActantConfig::default())
            .with_data_dir(dir.path().to_string_lossy().into_owned())
            .with_transport(Arc::new(mock))
            .with_scheduler(scheduler.clone())
            .with_task_dispatcher(hermetic_dispatcher())
            .build()
            .await
            .expect("build with injected scheduler");

    let mut task = crate::test_support::contract_task("job-1", 0);
    task.id = crate::common::TaskId::from("job-1");
    // 调用方给出的陈旧源信息必须被本地节点覆盖，否则结果会投递到错误节点。
    task.origin_node = Some(NodeId::from("stale-origin".to_string()));
    task.origin_endpoint_addr = None;
    task.payload = b"opaque-job-payload".to_vec();

    let task_id = runtime
        .submit_job(task)
        .await
        .expect("submit_job should enqueue");
    assert_eq!(task_id.as_str(), "job-1");

    {
        let enqueued = scheduler.enqueued.lock();
        assert_eq!(enqueued.len(), 1, "exactly one task must be enqueued");
        let job = &enqueued[0];
        assert_eq!(job.id.as_str(), "job-1");
        assert_eq!(
            job.origin_node.as_ref().map(NodeId::as_str),
            Some(node_id.as_str()),
            "origin_node must be the local node"
        );
        assert_eq!(
            job.origin_endpoint_addr.as_deref(),
            Some(node_id.as_str()),
            "missing origin_endpoint_addr must be filled from the local transport"
        );
        assert_eq!(job.payload, b"opaque-job-payload");
    }

    // 调用方显式给出的 endpoint 必须原样保留，不能被本地地址覆盖。
    let mut explicit = crate::test_support::contract_task("job-2", 0);
    explicit.id = crate::common::TaskId::from("job-2");
    explicit.origin_endpoint_addr = Some("custom-endpoint".to_string());
    runtime
        .submit_job(explicit)
        .await
        .expect("submit_job should enqueue explicit endpoint");

    {
        let enqueued = scheduler.enqueued.lock();
        assert_eq!(enqueued.len(), 2, "both jobs must be enqueued");
        assert_eq!(
            enqueued[1].origin_endpoint_addr.as_deref(),
            Some("custom-endpoint"),
            "caller-provided origin_endpoint_addr must be preserved"
        );
    }

    runtime.shutdown().await.expect("shutdown ok");
}

#[tokio::test]
async fn submit_job_without_worker_returns_invalid_state() {
    let rt = make_runtime_only("node-no-worker");
    let task = crate::test_support::contract_task("job-2", 0);
    let err = rt
        .submit_job(task)
        .await
        .expect_err("no worker must reject");
    assert!(
        matches!(err, ActantError::InvalidState(_)),
        "expected InvalidState, got: {err:?}"
    );
}

#[tokio::test]
async fn submit_job_rejects_workflow_task() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node_id = NodeId::from("node-submit-wf".to_string());
    let mut mock = MockTransport::new("node-submit-wf");
    mock.local_peer_id = node_id.as_str().to_string();
    let scheduler = Arc::new(RecordingScheduler::default());

    let runtime = crate::runtime::builder::RuntimeBuilder::new(node_id, ActantConfig::default())
        .with_data_dir(dir.path().to_string_lossy().into_owned())
        .with_transport(Arc::new(mock))
        .with_scheduler(scheduler.clone())
        .with_task_dispatcher(hermetic_dispatcher())
        .build()
        .await
        .expect("build with injected scheduler");

    let mut task = crate::test_support::contract_task("wf-task", 0);
    task.workflow_id = Some(crate::common::WorkflowId::from("wf-1".to_string()));
    let err = runtime
        .submit_job(task)
        .await
        .expect_err("workflow task must be rejected");
    assert!(
        matches!(err, ActantError::Task(_)),
        "expected Task error, got: {err:?}"
    );
    assert!(
        scheduler.enqueued.lock().is_empty(),
        "rejected task must not reach the scheduler"
    );

    runtime.shutdown().await.expect("shutdown ok");
}
