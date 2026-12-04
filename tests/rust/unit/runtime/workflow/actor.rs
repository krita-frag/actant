//! Unit tests extracted from `src/runtime/workflow/actor.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use std::collections::HashMap;
use std::sync::Arc;

use super::*;
use crate::common::ActorId;
use crate::runtime::actor::ActorSystem;
use crate::runtime::workflow::DagNode;

fn make_node(id: &str, name: &str) -> DagNode {
    DagNode {
        task_id: TaskId::from(id.to_string()),
        name: name.to_string(),
        payload: Vec::new(),
        retry_policy: None,
        timeout_ms: None,
        priority: 0,
        placement: Default::default(),
        inputs: Vec::new(),
    }
}

#[tokio::test]
async fn workflow_actor_submit_shell_and_incremental_start_roundtrip() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-1");
    // actor 协议只承载「空 DAG 外壳 + 逐节点 ADD_NODE」的增量提交；整图提交
    // 是 Rust 嵌入方直连路径（Orchestrator::submit_dag）。SUBMIT 对非空 DAG
    // 必须显式拒绝——否则整图登记后停在 Pending 无人派发，重启才被 recover
    // 捡起。
    let orchestrator = Orchestrator::new();
    let actor = WorkflowActor::new(orchestrator.clone());
    system.spawn(actor_id.clone(), actor).await.unwrap();

    let wf_id = WorkflowId::from("wf-1");
    system
        .call(
            &actor_id,
            workflow_methods::SUBMIT,
            encode(&(wf_id.clone(), Dag::new(), None::<WorkflowInvocation>)).unwrap(),
        )
        .await
        .unwrap();

    let mut full = Dag::new();
    full.add_node(make_node("a", "task_a")).unwrap();
    let rejected = system
        .call(
            &actor_id,
            workflow_methods::SUBMIT,
            encode(&(wf_id.clone(), full, None::<WorkflowInvocation>)).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        rejected.error.is_some(),
        "non-empty DAG must be rejected at the actor"
    );

    // 增量加节点：首个节点自动把外壳置 Running（flow 提交路径的自动启动语义）。
    orchestrator
        .add_node(&wf_id, make_node("a", "task_a"), vec![])
        .await
        .unwrap();
    let state = orchestrator.get_state(&wf_id).unwrap();
    assert_eq!(state.state, Phase::Running);

    system
        .stop_timeout(&actor_id, std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

// ───────────────────────── 结果回灌单路化 ─────────────────────────

use crate::runtime::state::log::{EventLog, MemoryEventLog};
use crate::runtime::workflow::orchestrator::types::JournalEvent;
use crate::runtime::workflow::{FailureStrategy, Phase, Terminal};

/// 构造带事件日志的 WorkflowActor 并 spawn，返回编排器句柄——测试经此句柄
/// 整图提交（`submit_dag`）与直查状态，不经 actor 协议。
async fn spawn_workflow_actor(
    system: &ActorSystem,
    actor_id: &ActorId,
    event_log: Arc<MemoryEventLog>,
) -> Orchestrator {
    let orchestrator = Orchestrator::new().with_event_log(event_log);
    system
        .spawn(actor_id.clone(), WorkflowActor::new(orchestrator.clone()))
        .await
        .unwrap();
    orchestrator
}

/// 经三条路径注入同一任务结果（Local / Remote / Gossip）。
///
/// `ON_TASK_RESULT` 载荷：`(workflow_id, task_id, outcome, attempt, source)`。
async fn inject_result(
    system: &ActorSystem,
    actor_id: &ActorId,
    wf_id: &WorkflowId,
    task_id: &TaskId,
    outcome: TaskOutcome,
    source: ResultSource,
) {
    system
        .call(
            actor_id,
            workflow_methods::ON_TASK_RESULT,
            encode(&(wf_id.clone(), task_id.clone(), outcome, 0u32, source)).unwrap(),
        )
        .await
        .unwrap()
        .error
        .map(|e| panic!("inject_result failed: {e}"))
        .unwrap_or(());
}

/// 统计事件日志 topic 中各事件的次数。
fn count_events(event_log: &MemoryEventLog, wf_id: &WorkflowId) -> HashMap<String, usize> {
    let topic = format!("workflow:{}", wf_id.as_str());
    let mut counts: HashMap<String, usize> = HashMap::new();
    for entry in event_log.read_after(&topic, None).unwrap() {
        let payload: JournalEvent = postcard::from_bytes(&entry.payload).unwrap();
        let name = match payload {
            JournalEvent::Submitted { .. } => "Submitted",
            JournalEvent::NodeAdded { .. } => "NodeAdded",
            JournalEvent::Started { .. } => "Started",
            JournalEvent::TaskCompleted { .. } => "TaskCompleted",
            JournalEvent::TaskFailed { .. } => "TaskFailed",
            JournalEvent::TaskCancelled { .. } => "TaskCancelled",
            JournalEvent::Completed { .. } => "Completed",
            JournalEvent::Cancelled { .. } => "Cancelled",
            JournalEvent::Failed { .. } => "Failed",
            JournalEvent::WaitPointRegistered { .. } => "WaitPointRegistered",
            JournalEvent::SignalReceived { .. } => "SignalReceived",
            JournalEvent::TimerFired { .. } => "TimerFired",
            JournalEvent::ContextValue { .. } => "ContextValue",
            JournalEvent::Recovered { .. } => "Recovered",
            JournalEvent::NodesSealed { .. } => "NodesSealed",
            JournalEvent::DeadlineSet { .. } => "DeadlineSet",
            JournalEvent::Evicted { .. } => "Evicted",
            JournalEvent::StartedAt { .. } => "StartedAt",
        };
        *counts.entry(name.to_string()).or_default() += 1;
    }
    counts
}

/// 同一任务完成结果经三条路径（本地通道 / 远端直连 / gossip）重复注入：
/// 状态只推进一次，历史事件不重复，迟到的失败结果不改写终态（幂等）。
#[tokio::test]
async fn task_result_three_paths_idempotent() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-s8-complete");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log.clone()).await;

    // 两个独立节点：a 完成后工作流仍非终态（b 未决），可在非终态阶段
    // 验证三路重复注入的幂等性；b 经本地通道收尾触发工作流终态。
    let wf_id = WorkflowId::from("wf-s8-complete");
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.add_node(make_node("b", "task_b")).unwrap();

    orchestrator
        .submit_dag(wf_id.clone(), dag, None, None)
        .await
        .unwrap();

    let task_id = TaskId::from("a");

    // 路径 1：本地完成通道（legacy COMPLETE_TASK）。
    let resp = system
        .call(
            &actor_id,
            workflow_methods::COMPLETE_TASK,
            encode(&(wf_id.clone(), task_id.clone(), vec![1u8, 2, 3], 0u32)).unwrap(),
        )
        .await
        .unwrap();
    assert!(resp.error.is_none(), "{:?}", resp.error);
    let completion: TaskCompletionResponse = decode(&resp.payload).unwrap();
    assert!(!completion.workflow_terminal, "b is still pending");

    // 路径 2：远端直连携带同一结果重复注入。
    inject_result(
        &system,
        &actor_id,
        &wf_id,
        &task_id,
        TaskOutcome::Completed(vec![1u8, 2, 3]),
        ResultSource::Remote,
    )
    .await;

    // 迟到失败结果经两条路径注入：终态不可被改写。
    for source in [ResultSource::Local, ResultSource::Remote] {
        inject_result(
            &system,
            &actor_id,
            &wf_id,
            &task_id,
            TaskOutcome::Failed {
                error: "late failure".to_string(),
                payload: Vec::new(),
            },
            source,
        )
        .await;
    }

    // 状态：a Completed（结果未被改写）、工作流非终态（b 未决）。
    let state = system
        .call(
            &actor_id,
            workflow_methods::GET_STATE,
            encode(&wf_id).unwrap(),
        )
        .await
        .unwrap();
    let exec: Option<crate::runtime::workflow::WorkflowExecution> = decode(&state.payload).unwrap();
    let exec = exec.expect("workflow state should exist");
    assert!(!exec.is_terminal());
    assert_eq!(exec.tasks[&task_id].state, Phase::Completed);
    assert_eq!(
        exec.tasks[&task_id].result.as_deref().cloned(),
        Some(vec![1u8, 2, 3])
    );

    // 历史：完成事件恰好一次，无失败事件（终态守卫拒绝不追加历史）。
    let counts = count_events(&event_log, &wf_id);
    assert_eq!(counts.get("TaskCompleted"), Some(&1), "{counts:?}");
    assert!(!counts.contains_key("TaskFailed"), "{counts:?}");
    assert!(!counts.contains_key("Failed"), "{counts:?}");

    // b 经本地通道完成：工作流收尾。
    system
        .call(
            &actor_id,
            workflow_methods::COMPLETE_TASK,
            encode(&(wf_id.clone(), TaskId::from("b"), vec![9u8], 0u32)).unwrap(),
        )
        .await
        .unwrap();

    let state = system
        .call(
            &actor_id,
            workflow_methods::GET_STATE,
            encode(&wf_id).unwrap(),
        )
        .await
        .unwrap();
    let exec: Option<crate::runtime::workflow::WorkflowExecution> = decode(&state.payload).unwrap();
    let exec = exec.expect("workflow state should exist");
    assert_eq!(exec.state, Phase::Completed);

    let counts = count_events(&event_log, &wf_id);
    assert_eq!(counts.get("Completed"), Some(&1), "{counts:?}");

    system
        .stop_timeout(&actor_id, std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

/// 失败语义（WorkflowLevel 统一）：远端直连的失败结果在 fail-fast
/// 工作流中立即触发工作流 Failed——与本地通道及 gossip 路径行为一致
/// （TaskOnly 会使 fail-fast 工作流悬挂在非终态）。
#[tokio::test]
async fn remote_failure_fail_fast_fails_workflow() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-s8-failfast");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log.clone()).await;

    let wf_id = WorkflowId::from("wf-s8-failfast");
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.add_node(make_node("b", "task_b")).unwrap();
    dag.add_edge(TaskId::from("a"), TaskId::from("b")).unwrap();

    orchestrator
        .submit_dag(wf_id.clone(), dag, None, None)
        .await
        .unwrap();

    // 远端直连路径报告 a 失败（fail-fast 默认策略）。
    inject_result(
        &system,
        &actor_id,
        &wf_id,
        &TaskId::from("a"),
        TaskOutcome::Failed {
            error: "boom".to_string(),
            payload: Vec::new(),
        },
        ResultSource::Remote,
    )
    .await;

    let state = system
        .call(
            &actor_id,
            workflow_methods::GET_STATE,
            encode(&wf_id).unwrap(),
        )
        .await
        .unwrap();
    let exec: Option<crate::runtime::workflow::WorkflowExecution> = decode(&state.payload).unwrap();
    let exec = exec.expect("workflow state should exist");
    assert_eq!(
        exec.state,
        Phase::Failed,
        "fail-fast must fail the workflow"
    );
    assert_eq!(exec.tasks[&TaskId::from("a")].state, Phase::Failed);

    let counts = count_events(&event_log, &wf_id);
    assert_eq!(counts.get("TaskFailed"), Some(&1), "{counts:?}");
    assert_eq!(counts.get("Failed"), Some(&1), "{counts:?}");

    system
        .stop_timeout(&actor_id, std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

/// continue 策略下，gossip 失败结果仅标记任务失败、工作流保持非终态；
/// 同一失败经其余路径重复注入不产生重复事件；其余任务完成后工作流
/// 因存在失败任务进入 Failed。
#[tokio::test]
async fn gossip_failure_continue_strategy_consistent_across_paths() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-s8-continue");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log.clone()).await;

    let wf_id = WorkflowId::from("wf-s8-continue");
    let mut dag = Dag::new();
    dag.failure_strategy = FailureStrategy::Continue;
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.add_node(make_node("b", "task_b")).unwrap();

    orchestrator
        .submit_dag(wf_id.clone(), dag, None, None)
        .await
        .unwrap();

    // 报告 a 失败：任务 Failed，工作流非终态（b 未终态）。
    inject_result(
        &system,
        &actor_id,
        &wf_id,
        &TaskId::from("a"),
        TaskOutcome::Failed {
            error: "boom".to_string(),
            payload: Vec::new(),
        },
        ResultSource::Local,
    )
    .await;

    let state = system
        .call(
            &actor_id,
            workflow_methods::GET_STATE,
            encode(&wf_id).unwrap(),
        )
        .await
        .unwrap();
    let exec: Option<crate::runtime::workflow::WorkflowExecution> = decode(&state.payload).unwrap();
    let exec = exec.expect("workflow state should exist");
    assert_eq!(exec.tasks[&TaskId::from("a")].state, Phase::Failed);
    assert!(!exec.is_terminal(), "continue strategy must not fail yet");

    // 同一失败经 Local 与 Remote 重复注入：不重复推进。
    inject_result(
        &system,
        &actor_id,
        &wf_id,
        &TaskId::from("a"),
        TaskOutcome::Failed {
            error: "boom".to_string(),
            payload: Vec::new(),
        },
        ResultSource::Local,
    )
    .await;
    inject_result(
        &system,
        &actor_id,
        &wf_id,
        &TaskId::from("a"),
        TaskOutcome::Failed {
            error: "boom".to_string(),
            payload: Vec::new(),
        },
        ResultSource::Remote,
    )
    .await;

    // b 完成：全部任务终态且存在失败 → 工作流 Failed。
    system
        .call(
            &actor_id,
            workflow_methods::COMPLETE_TASK,
            encode(&(wf_id.clone(), TaskId::from("b"), vec![9u8], 0u32)).unwrap(),
        )
        .await
        .unwrap();

    let state = system
        .call(
            &actor_id,
            workflow_methods::GET_STATE,
            encode(&wf_id).unwrap(),
        )
        .await
        .unwrap();
    let exec: Option<crate::runtime::workflow::WorkflowExecution> = decode(&state.payload).unwrap();
    let exec = exec.expect("workflow state should exist");
    assert_eq!(exec.state, Phase::Failed);
    assert_eq!(exec.tasks[&TaskId::from("a")].state, Phase::Failed);
    assert_eq!(exec.tasks[&TaskId::from("b")].state, Phase::Completed);

    let counts = count_events(&event_log, &wf_id);
    assert_eq!(counts.get("TaskFailed"), Some(&1), "{counts:?}");
    // b 的完成即工作流收尾：存在失败任务 → 终态为 Failed，终态路径只记
    // Failed（不记 TaskCompleted / Completed）。
    assert_eq!(counts.get("Failed"), Some(&1), "{counts:?}");

    system
        .stop_timeout(&actor_id, std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

/// 迟到结果守卫：工作流按 retention 淘汰后，再经 ON_TASK_RESULT 回灌的
/// 结果必须按终局 Settled 返回，而不是 NotFound 上抛——后者会被执行侧
/// router 归类为「origin 拒绝」，进入对确定性拒绝没有终结条件的
/// 重投队列（每次重投都是一次 origin 直连 + actor 往返的常驻负载）。
#[tokio::test]
async fn late_result_for_evicted_workflow_settles_without_error() {
    use crate::common::ActantConfig;
    use crate::runtime::state::Store;
    use tempfile::tempdir;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let mut config = ActantConfig::default();
    config.workflow.completed_retention_count = 0;
    let orchestrator = Orchestrator::new()
        .with_config(config)
        .with_store(store)
        .with_event_log(event_log.clone());

    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-evicted-result");
    system
        .spawn(actor_id.clone(), WorkflowActor::new(orchestrator.clone()))
        .await
        .unwrap();

    let wf_id = WorkflowId::from("wf-evicted-result");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    orchestrator
        .submit_dag(wf_id.clone(), dag, None, None)
        .await
        .unwrap();
    system
        .call(
            &actor_id,
            workflow_methods::MARK_TASK_RUNNING,
            encode(&(wf_id.clone(), TaskId::from("only"))).unwrap(),
        )
        .await
        .unwrap();

    // 任务完成 → 工作流终态 → retention=0 立即淘汰。
    inject_result(
        &system,
        &actor_id,
        &wf_id,
        &TaskId::from("only"),
        TaskOutcome::Completed(b"r".to_vec()),
        ResultSource::Local,
    )
    .await;

    // 淘汰后的迟到结果：必须 Ok 且无重试裁决，而不是 NotFound 错误。
    let resp = system
        .call(
            &actor_id,
            workflow_methods::ON_TASK_RESULT,
            encode(&(
                wf_id.clone(),
                TaskId::from("only"),
                TaskOutcome::Failed {
                    error: "[actant:worker] late delivery".to_string(),
                    payload: Vec::new(),
                },
                0u32,
                ResultSource::Remote,
            ))
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        resp.error.is_none(),
        "淘汰工作流的迟到结果不得上抛 NotFound: {:?}",
        resp.error
    );
    let verdict: crate::runtime::workflow::FailureOutcome = decode(&resp.payload).unwrap();
    assert!(
        matches!(verdict, crate::runtime::workflow::FailureOutcome::Settled),
        "淘汰工作流的迟到结果不得产生重试裁决"
    );
    system
        .stop_timeout(&actor_id, std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

/// 过期派发代数的结果必须返回 `Superseded`（而非 `Settled`）：Python 句柄
/// 据此区分「新代结果在途」与「不会再有结果帧」，避免用陈旧结果结算。
#[tokio::test]
async fn stale_result_verdict_is_superseded_not_settled() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-superseded");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log).await;

    let wf_id = WorkflowId::from("wf-superseded");
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    let roots = orchestrator
        .submit_dag(wf_id.clone(), dag, None, None)
        .await
        .unwrap();
    let task_id = roots[0].id.clone();
    // 模拟崩溃恢复：Running → Pending 且 attempt 递增到 1。
    orchestrator.mark_task_running(&wf_id, &task_id).unwrap();
    orchestrator.reschedule_incomplete_tasks(&wf_id).unwrap();

    let verdict_of = |attempt: u32| {
        let system = &system;
        let actor_id = &actor_id;
        let wf_id = wf_id.clone();
        let task_id = task_id.clone();
        async move {
            let response = system
                .call(
                    actor_id,
                    workflow_methods::ON_TASK_RESULT,
                    encode(&(
                        wf_id,
                        task_id,
                        TaskOutcome::Completed(b"payload".to_vec()),
                        attempt,
                        ResultSource::Local,
                    ))
                    .unwrap(),
                )
                .await
                .unwrap();
            crate::runtime::workflow::messaging::decode::<crate::runtime::workflow::FailureOutcome>(
                &response.payload,
            )
            .unwrap()
        }
    };

    assert!(
        matches!(
            verdict_of(0).await,
            crate::runtime::workflow::FailureOutcome::Superseded
        ),
        "stale attempt must yield Superseded, not Settled"
    );
    // 新一代结果被受理（Completed 在线上映射为 Settled）。
    assert!(matches!(
        verdict_of(1).await,
        crate::runtime::workflow::FailureOutcome::Settled
    ));
}

/// 批量结果回灌：整批完成事件只落一个 journal 批次。
///
/// 单条回灌每任务一次 `append`（Sync 模式下每任务一次 fsync）；批量入口必须
/// 把整批 `TaskCompleted` 与工作流终态事件合并成一次 `append_events`，否则
/// Python 结果泵的合并投递在落盘侧没有收益。
#[tokio::test]
async fn batch_task_results_share_one_journal_commit() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-batch-commit");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log.clone()).await;

    let wf_id = WorkflowId::from("wf-batch-commit");
    let mut dag = Dag::new();
    for id in ["a", "b", "c", "d"] {
        dag.add_node(make_node(id, "task")).unwrap();
    }
    orchestrator
        .submit_dag(wf_id.clone(), dag, None, None)
        .await
        .unwrap();
    // submit_dag 本身只落一个批次；以下只统计完成侧的新增批次。
    let commits_before = event_log.batch_appends();

    let results: Vec<(WorkflowId, TaskId, TaskOutcome, u32, ResultSource)> = ["a", "b", "c", "d"]
        .iter()
        .map(|id| {
            (
                wf_id.clone(),
                TaskId::from(*id),
                TaskOutcome::Completed(vec![1u8]),
                0u32,
                ResultSource::Local,
            )
        })
        .collect();
    let response = system
        .call(
            &actor_id,
            workflow_methods::ON_TASK_RESULTS_BATCH,
            encode(&results).unwrap(),
        )
        .await
        .unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);
    let verdicts: Vec<Option<crate::runtime::workflow::FailureOutcome>> =
        decode(&response.payload).unwrap();
    assert_eq!(verdicts.len(), 4, "响应必须与输入等长");

    assert_eq!(
        event_log.batch_appends(),
        commits_before + 1,
        "整批完成事件必须只落一次 journal"
    );

    let topic = format!("workflow:{}", wf_id.as_str());
    let events: Vec<JournalEvent> = event_log
        .read_after(&topic, None)
        .unwrap()
        .into_iter()
        .map(|entry| postcard::from_bytes(&entry.payload).unwrap())
        .collect();
    let completed = events
        .iter()
        .filter(|event| matches!(event, JournalEvent::TaskCompleted { .. }))
        .count();
    assert_eq!(completed, 4, "四条 TaskCompleted 必须全部入历史");
    assert!(
        events
            .iter()
            .any(|event| matches!(event, JournalEvent::Completed { .. })),
        "工作流终态事件必须与整批完成同批落盘"
    );
}

/// 批量完成 + `completed_retention_count = 0`：暂存终态事件必须在淘汰前落盘。
///
/// 若批次末尾才 flush，`Completed` 会在 `Evicted` 与 `hide_topic` 之后追加，
/// 重写序号键把已淘汰 topic 重新暴露给恢复扫描；topic 内最后一条事件也会变成
/// `Completed` 而不是墓碑。
#[tokio::test]
async fn batch_completion_with_immediate_eviction_keeps_topic_hidden() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-batch-evict");
    let event_log = Arc::new(MemoryEventLog::default());
    let mut config = crate::common::ActantConfig::default();
    config.workflow.completed_retention_count = 0;
    let orchestrator = Orchestrator::new()
        .with_config(config)
        .with_event_log(event_log.clone());
    let orchestrator_handle = orchestrator.clone();
    system
        .spawn(actor_id.clone(), WorkflowActor::new(orchestrator))
        .await
        .unwrap();

    let wf_id = WorkflowId::from("wf-batch-evict");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    orchestrator_handle
        .submit_dag(wf_id.clone(), dag, None, None)
        .await
        .unwrap();

    let results: Vec<(WorkflowId, TaskId, TaskOutcome, u32, ResultSource)> = vec![(
        wf_id.clone(),
        TaskId::from("only"),
        TaskOutcome::Completed(vec![1u8]),
        0u32,
        ResultSource::Local,
    )];
    let response = system
        .call(
            &actor_id,
            workflow_methods::ON_TASK_RESULTS_BATCH,
            encode(&results).unwrap(),
        )
        .await
        .unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);

    let topic = format!("workflow:{}", wf_id.as_str());
    assert!(
        !event_log.list_topics().unwrap().contains(&topic),
        "淘汰后 topic 必须保持隐藏，暂存终态事件不得在 hide 之后追加"
    );
    let events: Vec<JournalEvent> = event_log
        .read_after(&topic, None)
        .unwrap()
        .into_iter()
        .map(|entry| postcard::from_bytes(&entry.payload).unwrap())
        .collect();
    assert!(
        matches!(events.last(), Some(JournalEvent::Evicted { .. })),
        "墓碑必须是 topic 内最后一条事件，实际: {:?}",
        events.last()
    );
}

/// 批量增量加入节点：一次 actor 调用只落一个 journal 批次。
#[tokio::test]
async fn batch_add_nodes_share_one_journal_commit() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-add-nodes");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log.clone()).await;

    let wf_id = WorkflowId::from("wf-add-nodes");
    orchestrator
        .submit(wf_id.clone(), Dag::new())
        .await
        .unwrap();
    let commits_before = event_log.batch_appends();

    let nodes: Vec<(DagNode, Vec<TaskId>)> = ["a", "b", "c", "d"]
        .iter()
        .map(|id| (make_node(id, "task"), Vec::new()))
        .collect();
    let response = system
        .call(
            &actor_id,
            workflow_methods::ADD_NODES,
            encode(&(wf_id.clone(), nodes)).unwrap(),
        )
        .await
        .unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);
    let outcomes: Vec<crate::runtime::workflow::orchestrator::types::AddNodeOutcome> =
        decode(&response.payload).unwrap();
    assert_eq!(outcomes.len(), 4, "响应必须与输入等长");
    assert!(
        outcomes.iter().all(|outcome| matches!(
            outcome,
            crate::runtime::workflow::orchestrator::types::AddNodeOutcome::Created {
                ready: Some(_)
            }
        )),
        "四个根节点都应在同一批内就绪"
    );

    assert_eq!(
        event_log.batch_appends(),
        commits_before + 1,
        "整批节点必须只落一次 journal"
    );
    let counts = count_events(&event_log, &wf_id);
    assert_eq!(counts.get("NodeAdded"), Some(&4));
    assert_eq!(counts.get("Started"), Some(&1), "工作流只自动启动一次");
    assert_eq!(counts.get("StartedAt"), Some(&1));
}

/// 批量加入的节点全部是重放命中：不写 journal、不标脏，逐项返回历史状态。
#[tokio::test]
async fn batch_add_nodes_replay_hits_skip_journal() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-add-nodes-replay");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log.clone()).await;

    let wf_id = WorkflowId::from("wf-add-nodes-replay");
    orchestrator
        .submit(wf_id.clone(), Dag::new())
        .await
        .unwrap();
    let nodes: Vec<(DagNode, Vec<TaskId>)> = vec![
        (make_node("a", "task"), Vec::new()),
        (make_node("b", "task"), Vec::new()),
    ];
    orchestrator.add_nodes(&wf_id, nodes.clone()).await.unwrap();
    let commits_before = event_log.batch_appends();

    let outcomes = orchestrator.add_nodes(&wf_id, nodes).await.unwrap();
    assert_eq!(outcomes.len(), 2);
    assert!(outcomes.iter().all(|outcome| matches!(
        outcome,
        crate::runtime::workflow::orchestrator::types::AddNodeOutcome::Existing { .. }
    )));
    assert_eq!(
        event_log.batch_appends(),
        commits_before,
        "全量重放命中不得新增 journal 批次"
    );
}

/// 批量内重复 id 在登记前整批拒绝，不留下半批节点。
#[tokio::test]
async fn batch_add_nodes_rejects_duplicate_ids_atomically() {
    let system = ActorSystem::new();
    let actor_id = ActorId::from("wf-actor-add-nodes-dup");
    let event_log = Arc::new(MemoryEventLog::default());
    let orchestrator = spawn_workflow_actor(&system, &actor_id, event_log).await;

    let wf_id = WorkflowId::from("wf-add-nodes-dup");
    orchestrator
        .submit(wf_id.clone(), Dag::new())
        .await
        .unwrap();
    let duplicate = vec![
        (make_node("a", "task"), Vec::new()),
        (make_node("a", "task"), Vec::new()),
    ];
    let err = orchestrator.add_nodes(&wf_id, duplicate).await.unwrap_err();
    assert!(
        err.to_string().contains("duplicate task id"),
        "重复 id 必须显性拒绝，实际: {err}"
    );
    let dag = orchestrator
        .get_dag(&wf_id)
        .expect("workflow must still exist");
    assert_eq!(dag.node_count(), 0, "拒绝的批次不得留下任何节点");
}
