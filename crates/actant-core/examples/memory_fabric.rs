//! 换整层通信的验收示例：两个 Runtime 跑在进程内 fabric 上。
//!
//! 目标：证明 `Transport` 是**真的 fabric 端口**，不是"只能换 iroh 参数"的
//! 假缝。示例只用 `actant-core` 的公开 API（`RuntimeBuilder::with_transport`
//! + `test-support` 的 `MemoryFabricHub`）搭出两个节点：
//!
//! - 节点 `fabric-a` 只做提交与编排，`RoutePolicy` 把每个任务都转发出去；
//! - 节点 `fabric-b` 真正执行任务，并把结果经直连请求回传给 `fabric-a`；
//! - 两条腿都不碰 iroh：心跳（候选视图）、任务分发 `DispatchTask` 及其
//!   `DispatchAck`、结果回传 `TaskResult` 及其 `TaskResultAck` 全部走内存总线。
//!
//! 这里的关键不是"能注入一个替身"，而是**应答腿可用**：直连请求的接收方要把
//! 响应写回发起方，写回方式由传输实现经 `ResponseSink` 提供。
//! `DirectResponseChannel` 只要求一个 `ResponseSink`，不绑定具体传输实现，
//! 因此 crate 外的 fabric 也能产生 `NetworkEvent::DirectRequest`——
//! 跨节点分发与结果回传整条链路可用。
//!
//! 运行：`cargo run -p actant-core --features test-support --example memory_fabric`
//!
//! 自证方式：把 `MemoryFabric::send_direct_request` 改成直接返回错误，本示例会
//! 在「任务必须由远端节点执行」处失败——说明它跑的是真实链路。
//!
//! 示例末尾覆盖两条 blob 边界：
//!
//! - 通道**可用**时，5 MiB 结果在控制面上只占 42 字节引用帧，按引用取回后
//!   逐字节一致（证明 `BlobStream` 让 crate 外的 fabric 也能承载大结果）；
//! - 关掉通道后同一结果必须判失败并带可诊断错误，而不是静默内联后卡在
//!   Running。
//!
//! 两节点还以**生产级信任配置**运行：`require_signed_records=true` + 节点
//! 白名单。心跳与 claim 的成员 MAC 走集群共享密钥（`payload_signing_key`），
//! 与 iroh 传输同一代码路径——成员信任不绑定传输层身份，这是 `with_trust`
//! 接缝的接线证明。

use std::sync::Arc;

use parking_lot::Mutex;
use std::time::{Duration, Instant};

use actant_core::common::{
    verify, ActantConfig, DiscoveryMode, Result, TaskDefinition, TaskId, TaskOutcome, WorkflowId,
};
use actant_core::runtime::builder::RuntimeBuilder;
use actant_core::runtime::dispatcher::TaskDispatcher;
use actant_core::runtime::workflow::{
    Dag, DagNode, Phase, RouteCandidate, RouteContext, RouteDecision, RoutePolicy,
    WorkflowExecution,
};
use actant_core::runtime::Runtime;
use actant_core::test_support::MemoryFabricHub;

/// 每个任务都转发给候选集中的第一个 peer（本示例只有一个对端）。
///
/// 用策略而不是「本地 0 槽位」来强制远端：0 槽位依赖 Worker 在取许可之前
/// 完成路由这一实现细节，策略注入则是公开契约。
struct AlwaysRemote;

impl RoutePolicy for AlwaysRemote {
    fn select_target(&self, _ctx: &RouteContext, candidates: &[RouteCandidate]) -> RouteDecision {
        match candidates.first() {
            Some(candidate) => RouteDecision::Remote {
                node_id: candidate.node_id.clone(),
                endpoint_addr: candidate
                    .endpoint_addr
                    .clone()
                    .unwrap_or_else(|| candidate.node_id.as_str().to_string()),
            },
            // 心跳视图还没收到对端心跳：延后重试，由 Worker 的退避路径兜底。
            None => RouteDecision::Defer {
                reason: "no peer in heartbeat view yet".into(),
            },
        }
    }
}

/// 进程内执行体：验签后按任务名返回结果，并记录执行顺序。
#[derive(Clone)]
struct RecordingDispatcher {
    signing_key: Vec<u8>,
    executed: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl TaskDispatcher for RecordingDispatcher {
    async fn dispatch(
        &self,
        task: &TaskDefinition,
        _cancel_flag: actant_core::runtime::dispatcher::CancelFlag,
        _timeout: Duration,
    ) -> Result<TaskOutcome> {
        let body = verify(&self.signing_key, task.payload.clone())?;
        let name = String::from_utf8(body)
            .map_err(|e| actant_core::common::ActantError::Serialization(e.to_string()))?;
        self.executed.lock().push(name.clone());
        if name == "huge" {
            // 超过 actor 报文上限（4 MiB）的结果：内存 fabric 没有 blob 通道，
            // 内核必须把这次完成判为失败，而不是静默内联后卡在 Running。
            return Ok(TaskOutcome::Completed(vec![0x5a; 5 * 1024 * 1024]));
        }
        Ok(TaskOutcome::Completed(
            format!("{name}:executed-on-local").into_bytes(),
        ))
    }
}

async fn build_node(
    node_id: &str,
    hub: &Arc<MemoryFabricHub>,
    signing_key: &[u8],
    policy: Arc<dyn RoutePolicy>,
    data_dir: &std::path::Path,
) -> std::result::Result<
    (
        Arc<Runtime>,
        Arc<Mutex<Vec<String>>>,
        Arc<actant_core::test_support::MemoryFabric>,
    ),
    Box<dyn std::error::Error>,
> {
    let executed = Arc::new(Mutex::new(Vec::new()));
    let fabric = hub.connect(node_id);
    let transport: Arc<dyn actant_core::runtime::network::Transport> = fabric.clone();
    let mut config = ActantConfig {
        payload_signing_key: signing_key.to_vec(),
        ..ActantConfig::default()
    };
    config.network.discovery_mode = DiscoveryMode::new_unchecked("none");
    // 心跳周期压到 100ms，让候选视图在示例内快速收敛；三条时序约束
    // （heartbeat < failure_timeout < lease_duration）仍按配置校验器满足。
    config.failover.heartbeat_interval_ms = 100;
    config.failover.failure_timeout_ms = 1_500;
    config.failover.lease_duration_ms = 6_000;
    config.failover.lease_expiry_check_interval_secs = 1;
    // 生产级信任配置跑在自定义 fabric 上：心跳与 claim 以集群共享密钥计算
    // MAC（与 iroh 传输同一代码路径），白名单按节点 id 比对。这证明成员信任
    // 不再绑定 iroh 身份——签名模式可在任意 transport 上开启。
    config.network.require_signed_records = true;
    config.network.allowed_peer_ids = vec!["fabric-a".to_string(), "fabric-b".to_string()];

    let runtime = RuntimeBuilder::new(node_id.into(), config)
        .with_data_dir(data_dir.to_string_lossy().into_owned())
        .with_transport(transport)
        .with_route_policy(policy)
        .with_task_dispatcher(Arc::new(RecordingDispatcher {
            signing_key: signing_key.to_vec(),
            executed: Arc::clone(&executed),
        }))
        // Rust 嵌入无 Python 事件泵：依赖推进与重试裁决由 core 的回灌桥承担。
        .with_orchestrator_ingest(true)
        .build()
        .await?;
    Ok((runtime, executed, fabric))
}

/// 启动 worker 守护循环并等到 ready（`run()` 进入执行循环后才置标志）。
async fn start_worker(runtime: &Arc<Runtime>) -> tokio::task::JoinHandle<()> {
    let worker = runtime
        .worker()
        .expect("worker must be set by builder")
        .clone();
    let handle = tokio::spawn(async move {
        if let Err(e) = worker.run().await {
            tracing::error!(error = %e, "worker daemon exited with error");
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !runtime.worker().map(|w| w.is_ready()).unwrap_or(false) {
        assert!(Instant::now() < deadline, "worker did not become ready");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    handle
}

/// 提交一个单节点工作流并等到终态；返回终态快照与结果字节集（若有）。
///
/// 类型经 `Runtime` 访问器推导——`Orchestrator` 是 crate 内部类型，嵌入方拿不到
/// 名字，只能拿到句柄，这里如实示范该用法。
async fn run_single(
    node: &Arc<Runtime>,
    workflow_id: WorkflowId,
    task_name: &str,
    timeout_secs: u64,
    context: impl Fn() -> String,
) -> std::result::Result<(WorkflowExecution, Option<Vec<Vec<u8>>>), Box<dyn std::error::Error>> {
    let orchestrator = node
        .orchestrator_handle()
        .expect("orchestrator must be set by builder");
    let scheduler = node
        .worker()
        .expect("worker must be set by builder")
        .scheduler_clone();

    let mut dag = Dag::new();
    dag.add_node(DagNode {
        task_id: TaskId::from(task_name.to_string()),
        name: task_name.to_string(),
        payload: task_name.as_bytes().to_vec(),
        retry_policy: None,
        timeout_ms: None,
        priority: 0,
        placement: Default::default(),
        inputs: Vec::new(),
    })?;
    let roots = orchestrator
        .submit_dag(workflow_id.clone(), dag, None, None)
        .await?;
    scheduler.enqueue_batch(roots).await?;

    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        if let Some((_, state_bytes, _, _)) =
            orchestrator.get_workflow_state_bytes(&workflow_id).await
        {
            let execution: WorkflowExecution =
                actant_core::common::serialization::deserialize_rkyv_value(&state_bytes)?;
            if execution.state != Phase::Running && execution.state != Phase::Pending {
                let results = orchestrator.get_results(&workflow_id).await;
                return Ok((execution, results));
            }
        }
        if Instant::now() > deadline {
            panic!(
                "workflow task {task_name} did not reach a terminal state in {timeout_secs}s ({})",
                context()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    actant_core::observability::init();

    let signing_key = b"memory-fabric-demo-key".to_vec();
    let hub = Arc::new(MemoryFabricHub::new());
    let dir_a = tempfile::tempdir()?;
    let dir_b = tempfile::tempdir()?;

    // 先起执行节点：提交节点在收到它的心跳之前只会 Defer。
    let (node_b, executed_b, fabric_b) = build_node(
        "fabric-b",
        &hub,
        &signing_key,
        Arc::new(AlwaysRemote),
        dir_b.path(),
    )
    .await?;
    let (node_a, executed_a, _fabric_a) = build_node(
        "fabric-a",
        &hub,
        &signing_key,
        Arc::new(AlwaysRemote),
        dir_a.path(),
    )
    .await?;

    let worker_a = start_worker(&node_a).await;
    let worker_b = start_worker(&node_b).await;

    // 线性两跳：第二跳由 a 的编排器在完成裁决后重新入队 → 再次转发给 b。
    let workflow_id = WorkflowId::from("memory-fabric-wf".to_string());
    let mut dag = Dag::new();
    for (id, name) in [("first", "step-first"), ("second", "step-second")] {
        dag.add_node(DagNode {
            task_id: TaskId::from(id.to_string()),
            name: name.to_string(),
            payload: name.as_bytes().to_vec(),
            retry_policy: None,
            timeout_ms: None,
            priority: 0,
            placement: Default::default(),
            inputs: Vec::new(),
        })?;
    }
    dag.add_edge(
        TaskId::from("first".to_string()),
        TaskId::from("second".to_string()),
    )?;

    let orchestrator = node_a
        .orchestrator_handle()
        .expect("orchestrator must be set by builder")
        .clone();
    let scheduler = node_a
        .worker()
        .expect("worker must be set by builder")
        .scheduler_clone();
    let roots = orchestrator
        .submit_dag(workflow_id.clone(), dag, None, None)
        .await?;
    scheduler.enqueue_batch(roots).await?;

    let deadline = Instant::now() + Duration::from_secs(30);
    let results = loop {
        if let Some(results) = orchestrator.get_results(&workflow_id).await {
            break results;
        }
        if Instant::now() > deadline {
            let state = orchestrator.get_workflow_state_bytes(&workflow_id).await;
            panic!(
                "workflow did not complete over the in-memory fabric; executed_on_b={:?}, \
                 executed_on_a={:?}, state_present={}",
                executed_b.lock(),
                executed_a.lock(),
                state.is_some()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let on_b = executed_b.lock().clone();
    let on_a = executed_a.lock().clone();
    println!("executed on fabric-b: {on_b:?}");
    println!("executed on fabric-a: {on_a:?}");
    println!("results: {}", results.len());

    // 结果确实由远端执行：本地一个都没跑，远端按依赖顺序跑满两跳。
    assert!(
        on_a.is_empty(),
        "policy always forwards; fabric-a must not execute anything: {on_a:?}"
    );
    assert_eq!(
        on_b,
        vec!["step-first", "step-second"],
        "both hops must execute on fabric-b in dependency order"
    );
    assert_eq!(
        results.len(),
        2,
        "workflow must produce one result per node"
    );

    // ── 边界 1：blob 通道可用时，5 MiB 结果以引用过控制面并可按引用取回 ──
    //
    // 控制面（actor 报文 4 MiB、wire 帧 16 MiB）不能被结果正文触发。内存 fabric
    // 实现了 `blob_store` / `blob_fetch`（`supports_blobs() == true`，但 `blobs()`
    // 仍是 None——它没有 fs 存储），结算路径据此把大结果换成引用帧。
    let huge_wf = WorkflowId::from("memory-fabric-huge-wf".to_string());
    let (execution, huge_results) = run_single(&node_a, huge_wf, "huge", 30, || {
        format!("executed_on_b={:?}", executed_b.lock())
    })
    .await?;
    assert_eq!(
        execution.state,
        Phase::Completed,
        "large result must be delivered when the fabric has a blob channel: {:?}",
        execution.error
    );
    let huge_results = huge_results.expect("completed workflow must expose results");
    let frame = huge_results
        .first()
        .expect("huge task must produce a result");
    println!(
        "huge result: {} bytes on the control plane (ref frame)",
        frame.len()
    );
    let reference = actant_core::common::decode_result_ref(frame)?
        .expect("oversized result must travel as a BlobRef frame, not inline");
    let resolved =
        actant_core::runtime::blobs::resolve_result_frame(node_a.network().as_ref(), frame).await?;
    assert_eq!(
        resolved.len(),
        5 * 1024 * 1024,
        "value must round-trip by ref"
    );
    assert!(
        resolved.iter().all(|b| *b == 0x5a),
        "resolved bytes must match what the task returned"
    );
    println!(
        "resolved 5 MiB from node {} via blob channel (control-plane frame was {} bytes)",
        reference.node,
        frame.len()
    );

    // ── 边界 2：关掉 blob 通道后，同一结果必须失败而不是挂起 ──
    //
    // 关通道后 `supports_blobs()` 为 false：5 MiB 既不能引用化也不能内联投递。
    // 旧行为是回灌重试耗尽后工作流永久停在 Running；现在必须在有限时间内落到
    // Failed 并带可诊断错误。
    fabric_b.set_blobs_enabled(false);
    let blind_wf = WorkflowId::from("memory-fabric-no-blob-wf".to_string());
    let (execution, _) = run_single(&node_a, blind_wf, "huge", 20, || {
        format!("executed_on_b={:?}", executed_b.lock())
    })
    .await?;
    let error = execution.error.unwrap_or_default();
    println!(
        "no blob channel: state={:?} error={:?}",
        execution.state, error
    );
    assert_eq!(
        execution.state,
        Phase::Failed,
        "undeliverable result must fail the workflow"
    );
    assert!(
        error.contains("no blob channel"),
        "error must explain the missing capability: {error}"
    );
    fabric_b.set_blobs_enabled(true);

    worker_a.abort();
    worker_b.abort();
    node_a.shutdown().await?;
    node_b.shutdown().await?;
    println!("验收通过：整层通信换成进程内 fabric 后，跨节点分发 + 结果回传全链路成立");
    Ok(())
}
