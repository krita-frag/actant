//! 纯 Rust 嵌入示例。
//!
//! 目标：在不依赖 PyO3 / Python 解释器的前提下，用 Actant 核心 API 跑通
//! 「提交 → DAG 依赖 → 任务执行 → 结果聚合」全链路：
//!
//! 1. 自定义 [`TaskDispatcher`]（编译期注册的 Rust 闭包，进程内执行，µs 级
//!    延迟路径——不经 worker 子进程 IPC）经 `RuntimeBuilder::with_task_dispatcher`
//!    注入；
//! 2. 构造线性 DAG（a → b → c），提交给 orchestrator；
//! 3. 自定义 dispatcher 的执行体根据任务名返回结果字节（模拟任意语言的
//!    worker 程序——stdio 帧协议的另一端可以是任何实现）；
//! 4. 轮询 `get_results` 直到 DAG 全部完成，断言三个任务的执行顺序满足依赖。
//!
//! 运行：`cargo run --no-default-features --example rust_embed`
//! （本示例不触碰 py 模块，在默认 feature 下同样可编译运行；但验收门禁以
//! no-default-features 构建为准——那是"核心不依赖 PyO3"的证明）。
//!
//! 契约文档见 `docs/architecture/framework-contract.md`。

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actant::common::{verify, ActantConfig, TaskId, WorkflowId};
use actant::runtime::builder::RuntimeBuilder;
use actant::runtime::dispatcher::TaskDispatcher;
use actant::runtime::workflow::{Dag, DagNode, Phase, WorkflowExecution};

/// 轮询 worker 就绪标志（Python 绑定层 serve() 的就绪等待等价物）。
fn worker_ready(runtime: &actant::runtime::Runtime) -> bool {
    runtime.worker().map(|w| w.is_ready()).unwrap_or(false)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 便携诊断：ACTANT_TRACING=1 时安装 subscriber（嵌入方自选观测栈，核心不强装）。
    actant::observability::init();

    let signing_key = b"rust-embed-demo-key".to_vec();

    // ── 1. 自定义任务分发器：进程内 Rust 闭包执行 ─────────────────────
    //
    // 这是「换执行语言」扩展缝的 Rust 侧形态：dispatch 收到完整
    // `TaskDefinition`——`payload` 仍是不透明字节，但放置声明（where/needs）、
    // 优先级与 workflow_id 都可读，后端适配器据此决定落到哪个执行体、要多少
    // 资源。生产中同样的缝可以接 shell / Lua / Kubernetes / 任何语言的 worker
    // （实现同一 stdio 帧协议）。
    #[derive(Clone)]
    struct ClosureDispatcher {
        signing_key: Vec<u8>,
        /// 记录实际执行顺序，供依赖断言。
        executed: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl TaskDispatcher for ClosureDispatcher {
        async fn dispatch(
            &self,
            task: &actant::common::TaskDefinition,
            _cancel_flag: actant::runtime::dispatcher::CancelFlag,
            _timeout: Duration,
        ) -> actant::common::Result<actant::common::TaskOutcome> {
            // 核心提交路径对 payload 签名；进程内执行同样先验签——
            // 完整走一遍「不透明字节」契约。
            let body = verify(&self.signing_key, task.payload.clone())?;
            // 载荷语义由宿主定义：本示例直接把任务名放进正文。
            let name = String::from_utf8(body.clone())
                .map_err(|e| actant::common::ActantError::Serialization(e.to_string()))?;

            self.executed.lock().unwrap().push(name.clone());

            // 业务失败必须显式声明为 `Failed`：内核按枚举定终态。若这里返回
            // `Completed`，失败任务会被记成成功并继续推进后继节点——那正是
            // 「内核读不懂载荷」时每个自定义 dispatcher 各自踩的坑。
            if name.ends_with("-fail") {
                return Ok(actant::common::TaskOutcome::Failed {
                    error: format!("{name}: simulated business failure"),
                    // 宿主编码的异常载荷：Rust 嵌入方可以塞任意自有编码。
                    payload: b"host-encoded-error".to_vec(),
                });
            }

            // 完整任务定义可读：本示例把 priority 编进结果帧作为证据；生产实现
            // 据此选择执行体（Pod 规格 / Slurm 分区 / 亲和组）。
            Ok(actant::common::TaskOutcome::Completed(
                format!("{name}:p{}:ok({} bytes)", task.priority, body.len()).into_bytes(),
            ))
        }
    }

    let executed = Arc::new(Mutex::new(Vec::new()));
    let dispatcher: Arc<dyn TaskDispatcher> = Arc::new(ClosureDispatcher {
        signing_key: signing_key.clone(),
        executed: Arc::clone(&executed),
    });

    // ── 2. 组装 Runtime（无 data_dir：纯内存；discovery none：单机） ──
    let mut config = ActantConfig::default();
    config.network.discovery_mode = actant::common::DiscoveryMode::new_unchecked("none");
    config.payload_signing_key = signing_key.clone();

    let dir = tempfile::tempdir()?;
    let runtime = RuntimeBuilder::new("rust-embed-node".into(), config)
        .with_data_dir(dir.path().to_str().unwrap().to_string())
        .with_task_dispatcher(dispatcher)
        // Rust 嵌入无 Python 事件泵：启用 core 内的本地编排回灌桥，
        // 依赖推进（后继入队）与重试裁决由 core 承担。
        .with_orchestrator_ingest(true)
        .build()
        .await?;

    // ── 3. 构造并提交线性 DAG：a → b → c ─────────────────────────────
    let workflow_id = WorkflowId::from("rust-embed-demo-wf".to_string());
    let mut dag = Dag::new();
    for (id, name) in [("a", "step-a"), ("b", "step-b"), ("c", "step-c")] {
        dag.add_node(DagNode {
            task_id: TaskId::from(id.to_string()),
            name: name.to_string(),
            // 载荷是「不透明字节」契约的原始形态：提交方不签名，核心在
            // TaskDefinition 构造处统一签一次（与 Python 层提交路径一致），
            // dispatcher 侧 `verify` 是同一签名的消费端。
            payload: name.as_bytes().to_vec(),
            retry_policy: None,
            timeout_ms: None,
            priority: 0,

            placement: Default::default(),
            inputs: Vec::new(),
        })?;
    }
    dag.add_edge(TaskId::from("a".to_string()), TaskId::from("b".to_string()))?;
    dag.add_edge(TaskId::from("b".to_string()), TaskId::from("c".to_string()))?;

    // 提交 + 派发：`submit_dag` 在一次写入内完成「登记 → 封口 → 置 Running →
    // 返回根任务」，随后 roots 进调度器，Worker 主循环派发给注入的 dispatcher；
    // 后继任务在前驱完成时经完成裁决（`FailureOutcome::Successors`）自动入队。
    // 整图提交只有这一个入口，不存在「已登记未启动」的中间态。
    let orchestrator = runtime
        .orchestrator_handle()
        .expect("orchestrator must be set by builder")
        .clone();
    let scheduler = runtime
        .worker()
        .expect("worker must be set by builder")
        .scheduler_clone();
    // worker.run() 即 Rust 侧的 serve（Python 绑定层在 serve() 里做同样的事）：
    // spawn 守护循环，驱动任务执行 / 结果回灌 / 网络事件路由。**必须先于
    // enqueue 启动**——TaskEnqueued Notify 无队列，先 enqueue 后 run 会错过
    // 唤醒信号；结果回灌泵同样由 run() 驱动。
    let worker = runtime
        .worker()
        .expect("worker must be set by builder")
        .clone();
    let worker_task = tokio::spawn(async move {
        if let Err(e) = worker.run().await {
            tracing::error!(error = %e, "worker daemon exited with error");
        }
    });
    // 就绪门：run() 进入执行循环前置 ready 标志，避免与 prefetch 的竞态。
    while !worker_ready(&runtime) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let roots = orchestrator
        .submit_dag(workflow_id.clone(), dag, None, None)
        .await?;
    scheduler.enqueue_batch(roots).await?;

    // ── 4. 等待 DAG 完成，断言依赖顺序 ────────────────────────────────
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let results = loop {
        if let Some(results) = orchestrator.get_results(&workflow_id).await {
            break results;
        }
        if std::time::Instant::now() > deadline {
            panic!("workflow did not complete within 30s");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let order = executed.lock().unwrap().clone();
    println!("executed order: {order:?}");
    println!("results: {} tasks", results.len());
    for (i, r) in results.iter().enumerate() {
        println!("  result[{i}] = {}", String::from_utf8_lossy(r));
    }

    assert_eq!(
        order,
        vec!["step-a", "step-b", "step-c"],
        "DAG 依赖顺序必须被遵守"
    );
    assert_eq!(results.len(), 3);

    // ── 5. 失败路径：业务失败必须落 Failed，且不得推进后继 ──────────────
    //
    // 这是「内核能否判成败」的验收点。dispatcher 返回 `TaskOutcome::Failed`
    // 后若内核仍按完成处理，下面三条断言会同时失败：工作流会停在 Completed、
    // 结果集非空、后继 `step-after` 被执行。
    let failed_wf = WorkflowId::from("rust-embed-failure-wf".to_string());
    let mut failed_dag = Dag::new();
    for (id, name) in [("bad", "step-fail"), ("after", "step-after")] {
        failed_dag.add_node(DagNode {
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
    failed_dag.add_edge(
        TaskId::from("bad".to_string()),
        TaskId::from("after".to_string()),
    )?;

    let roots = orchestrator
        .submit_dag(failed_wf.clone(), failed_dag, None, None)
        .await?;
    scheduler.enqueue_batch(roots).await?;

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let execution = loop {
        if let Some((_, exec_bytes, _, _)) = orchestrator.get_workflow_state_bytes(&failed_wf).await
        {
            let execution: WorkflowExecution =
                actant::common::serialization::deserialize_rkyv_value(&exec_bytes)?;
            if execution.state != Phase::Running && execution.state != Phase::Pending {
                break execution;
            }
        }
        if std::time::Instant::now() > deadline {
            panic!("failure workflow did not reach a terminal state within 30s");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    assert_eq!(
        execution.state,
        Phase::Failed,
        "业务失败必须被内核判为 Failed，而不是 Completed"
    );
    assert!(
        orchestrator.get_results(&failed_wf).await.is_none(),
        "失败工作流不得产出结果集"
    );
    let order = executed.lock().unwrap().clone();
    assert!(
        !order.contains(&"step-after".to_string()),
        "前驱失败后后继节点不得执行: {order:?}"
    );
    assert!(
        execution
            .error
            .as_deref()
            .unwrap_or("")
            .contains("simulated business failure"),
        "工作流错误应携带失败任务的摘要: {:?}",
        execution.error
    );
    println!(
        "failure path: state={:?}, error={:?}",
        execution.state, execution.error
    );

    worker_task.abort();
    runtime.shutdown().await?;
    println!("验收通过：纯 Rust 引擎跑通 提交 → DAG → 执行 → 聚合 全链路");
    Ok(())
}
