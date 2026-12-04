//! 图语义（`GraphSemantics`）：同一张声明图，三种推进规则。
//!
//! 演示的是一条扩展缝的三种取值，节点、边、载荷完全相同，只换
//! `Dag::graph_semantics`：
//!
//! | 语义 | 合流就绪 | 分支失败时 | 工作流收尾 |
//! |---|---|---|---|
//! | `all_of`（默认） | 全部前驱成功 | 剪掉整条下游锥 | 任一失败即 `Failed` |
//! | `any_of` | 任一前驱成功 | 只剪「再也凑不齐」的后继 | 有成功节点即 `Completed` |
//! | `quorum:2` | 两个前驱成功 | 同上，按配额判断 | 合流被剪即 `Failed` |
//!
//! 两个场景各跑一遍，只有「有分支失败」时三者才分得开：
//!
//! - `two_ok`：`a`、`b` 成功，`c` 失败 —— `all_of` 剪掉合流，另两个照跑；
//! - `one_ok`：只剩 `a` 成功 —— `quorum:2` 凑不齐配额，`any_of` 仍够。
//!
//! 运行：`cargo run --no-default-features --example graph_semantics`
//!
//! 这个示例同时是扩展性的验收载体：`GraphSemantics` 的实现者不需要改内核，
//! 也不需要理解 journal / failover / gossip —— 那些机制原样复用。

use std::sync::Arc;
use std::time::Duration;

use actant::common::{verify, ActantConfig, TaskDefinition, TaskId, TaskOutcome, WorkflowId};
use actant::runtime::builder::RuntimeBuilder;
use actant::runtime::dispatcher::{CancelFlag, TaskDispatcher};
use actant::runtime::workflow::{Dag, DagNode, GraphSemanticsSpec, Phase, Terminal};

/// 进程内 dispatcher：载荷就是节点名，`*-fail` 结尾的节点报业务失败。
#[derive(Clone)]
struct NameDispatcher {
    signing_key: Vec<u8>,
}

#[async_trait::async_trait]
impl TaskDispatcher for NameDispatcher {
    async fn dispatch(
        &self,
        task: &TaskDefinition,
        _cancel_flag: CancelFlag,
        _timeout: Duration,
    ) -> actant::common::Result<TaskOutcome> {
        let body = verify(&self.signing_key, task.payload.clone())?;
        let name = String::from_utf8(body)
            .map_err(|e| actant::common::ActantError::Serialization(e.to_string()))?;
        if name.ends_with("-fail") {
            // 业务失败必须显式声明结局：内核据此定终态并触发剪枝。
            return Ok(TaskOutcome::Failed {
                error: format!("{name}: simulated branch failure"),
                payload: Vec::new(),
            });
        }
        Ok(TaskOutcome::Completed(name.into_bytes()))
    }
}

fn node(id: &str) -> DagNode {
    DagNode {
        task_id: TaskId::from(id.to_string()),
        name: id.to_string(),
        payload: id.as_bytes().to_vec(),
        retry_policy: None,
        timeout_ms: None,
        priority: 0,
        placement: Default::default(),
        inputs: Vec::new(),
    }
}

/// `a`、`b`、`c` → `join`；`failing` 指定哪几个根节点失败。
fn diamond(semantics: GraphSemanticsSpec, failing: &[&str]) -> Dag {
    let mut dag = Dag::new();
    dag.graph_semantics = semantics;
    dag.failure_strategy = actant::runtime::workflow::FailureStrategy::Continue;
    for pred in ["a", "b", "c"] {
        let name = if failing.contains(&pred) {
            format!("{pred}-fail")
        } else {
            pred.to_string()
        };
        let mut n = node(&name);
        // 节点 id 保持 a/b/c，`join` 的边才认得出前驱。
        n.task_id = TaskId::from(pred.to_string());
        dag.add_node(n).unwrap();
    }
    dag.add_node(node("join")).unwrap();
    for pred in ["a", "b", "c"] {
        dag.add_edge(
            TaskId::from(pred.to_string()),
            TaskId::from("join".to_string()),
        )
        .unwrap();
    }
    dag
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    actant::observability::init();

    let signing_key = b"graph-semantics-demo-key".to_vec();
    let mut config = ActantConfig::default();
    config.network.discovery_mode = actant::common::DiscoveryMode::new_unchecked("none");
    config.payload_signing_key = signing_key.clone();

    let dir = tempfile::tempdir()?;
    let runtime = RuntimeBuilder::new("graph-semantics-node".into(), config)
        .with_data_dir(dir.path().to_str().unwrap().to_string())
        .with_task_dispatcher(Arc::new(NameDispatcher {
            signing_key: signing_key.clone(),
        }))
        // Rust 嵌入无 Python 事件泵：依赖推进与重试裁决由 core 承担。
        .with_orchestrator_ingest(true)
        .build()
        .await?;

    let orchestrator = runtime
        .orchestrator_handle()
        .expect("orchestrator must be set by builder")
        .clone();
    let scheduler = runtime
        .worker()
        .expect("worker must be set by builder")
        .scheduler_clone();
    let worker = runtime
        .worker()
        .expect("worker must be set by builder")
        .clone();
    let worker_task = tokio::spawn(async move {
        if let Err(e) = worker.run().await {
            tracing::error!(error = %e, "worker daemon exited with error");
        }
    });
    while !worker_ready(&runtime) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let cases = [("two_ok", &["c"][..]), ("one_ok", &["b", "c"][..])];
    let semantics = [
        ("all_of", GraphSemanticsSpec::AllOf),
        ("any_of", GraphSemanticsSpec::AnyOf),
        ("quorum:2", GraphSemanticsSpec::Quorum { quorum: 2 }),
    ];

    // 期望值写死在示例里：这是行为验收，不是「打印一下看看」。三种语义
    // 两两可分——`two_ok` 区分 all_of 与其它两种，`one_ok` 区分 any_of 与
    // quorum:2。
    let expected: [(&str, &str, Phase, Phase); 6] = [
        ("two_ok", "all_of", Phase::Failed, Phase::Cancelled),
        ("two_ok", "any_of", Phase::Completed, Phase::Completed),
        ("two_ok", "quorum:2", Phase::Completed, Phase::Completed),
        ("one_ok", "all_of", Phase::Failed, Phase::Cancelled),
        ("one_ok", "any_of", Phase::Completed, Phase::Completed),
        ("one_ok", "quorum:2", Phase::Failed, Phase::Cancelled),
    ];
    let mut observed: Vec<(&str, &str, Phase, Phase)> = Vec::new();

    println!(
        "\n{:<10} {:<10} {:<12} {:<10} nodes",
        "scenario", "semantics", "workflow", "join"
    );
    println!("{}", "-".repeat(78));
    for (scenario, failing) in cases {
        for (label, spec) in &semantics {
            let workflow_id = WorkflowId::from(format!("{scenario}-{}", label.replace(':', "-")));
            let dag = diamond(spec.clone(), failing);
            let roots = orchestrator
                .submit_dag(workflow_id.clone(), dag, None, None)
                .await?;
            scheduler.enqueue_batch(roots).await?;

            let state = wait_terminal(&orchestrator, &workflow_id).await?;
            let join = state
                .tasks
                .get(&TaskId::from("join".to_string()))
                .map(|t| t.state)
                .unwrap_or(Phase::Pending);
            println!(
                "{:<10} {:<10} {:<12} {:<10} {}",
                scenario,
                label,
                state.state.as_str(),
                join.as_str(),
                summarize(&state),
            );
            observed.push((scenario, label, state.state, join));
        }
    }

    for (want, got) in expected.iter().zip(&observed) {
        assert_eq!(
            want, got,
            "graph semantics mismatch: expected {:?}, got {:?}",
            want, got
        );
    }
    println!(
        "\n验收通过：同一张声明图，三种语义给出三种推进结果（{} 个场景全部符合预期）",
        observed.len()
    );

    worker_task.abort();
    runtime.shutdown().await?;
    Ok(())
}

fn worker_ready(runtime: &actant::runtime::Runtime) -> bool {
    runtime
        .worker()
        .map(|w| w.state() == actant::runtime::workflow::WorkerState::Running)
        .unwrap_or(false)
}

async fn wait_terminal(
    orchestrator: &actant::runtime::workflow::orchestrator::Orchestrator,
    workflow_id: &WorkflowId,
) -> Result<actant::runtime::workflow::WorkflowExecution, Box<dyn std::error::Error>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(state) = orchestrator.get_state(workflow_id) {
            if state.state.is_terminal() {
                return Ok(state);
            }
        }
        if std::time::Instant::now() > deadline {
            return Err(format!("workflow {} did not terminate", workflow_id.as_str()).into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn summarize(state: &actant::runtime::workflow::WorkflowExecution) -> String {
    let mut ids: Vec<&TaskId> = state.tasks.keys().collect();
    ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    ids.iter()
        .map(|id| format!("{}={}", id.as_str(), short(&state.tasks[*id].state)))
        .collect::<Vec<_>>()
        .join(" ")
}

fn short(phase: &Phase) -> &'static str {
    match phase {
        Phase::Pending => "P",
        Phase::Running => "R",
        Phase::Completed => "C",
        Phase::Failed => "F",
        Phase::Cancelled => "X",
    }
}
