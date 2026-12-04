//! Unit tests extracted from `src/runtime/workflow/dag.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use crate::common::RetryPolicy;

/// 级联取消用邻接表：单元测试的 WorkflowExecution 不构建真实 DAG，
/// 空图即「失败任务无下游」，不触发级联。
fn empty_dag() -> Dag {
    Dag::new()
}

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

fn make_linear_dag() -> Dag {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.add_node(make_node("b", "task_b")).unwrap();
    dag.add_node(make_node("c", "task_c")).unwrap();
    dag.add_edge(TaskId::from("a"), TaskId::from("b")).unwrap();
    dag.add_edge(TaskId::from("b"), TaskId::from("c")).unwrap();
    dag
}

// --- 放置校验 ---

#[test]
fn add_node_rejects_invalid_placement() {
    use std::collections::BTreeMap;

    use crate::common::placement::{Sexp, PLACEMENT_MAX_CLAIM_KEYS};
    use crate::common::ActantError;

    // 非法树：`label` 多给了一个操作数（元数错误）。Rust 嵌入方在登记节点时
    // 就必须失败，而不是等路由期 Defer 耗满 starvation 超时。
    let mut bad_expr = make_node("bad-expr", "bad_expr");
    bad_expr.placement.require = Some(Sexp::List(vec![
        Sexp::Str("label".into()),
        Sexp::Str("gpu".into()),
        Sexp::Str("extra".into()),
    ]));
    assert!(matches!(
        empty_dag().add_node(bad_expr),
        Err(ActantError::Config(_))
    ));

    // needs 越界：0 值、空键、超量键都由 validate_claim 拦下。
    for claim in [
        BTreeMap::from([("gpu".to_string(), 0u32)]),
        BTreeMap::from([(String::new(), 1u32)]),
        (0..=PLACEMENT_MAX_CLAIM_KEYS)
            .map(|i| (format!("r{i}"), 1))
            .collect(),
    ] {
        let mut bad_claim = make_node("bad-claim", "bad_claim");
        bad_claim.placement.claim = claim;
        assert!(matches!(
            empty_dag().add_node(bad_claim),
            Err(ActantError::Config(_))
        ));
    }

    // 合法放置照常登记。
    let mut ok = make_node("ok", "ok");
    ok.placement.claim = BTreeMap::from([("gpu".to_string(), 1u32)]);
    ok.placement.require = Some(Sexp::List(vec![
        Sexp::Str("=".into()),
        Sexp::List(vec![Sexp::Str("label".into()), Sexp::Str("gpu".into())]),
        Sexp::Str("a100".into()),
    ]));
    assert!(empty_dag().add_node(ok).is_ok());
}

// --- Phase 测试 ---

#[test]
fn phase_as_str_returns_canonical_constants() {
    assert_eq!(Phase::Pending.as_str(), phase_str::PENDING);
    assert_eq!(Phase::Running.as_str(), phase_str::RUNNING);
    assert_eq!(Phase::Completed.as_str(), phase_str::COMPLETED);
    assert_eq!(Phase::Failed.as_str(), phase_str::FAILED);
    assert_eq!(Phase::Cancelled.as_str(), phase_str::CANCELLED);
}

#[test]
fn phase_parse_roundtrips_all_variants() {
    for p in [
        Phase::Pending,
        Phase::Running,
        Phase::Completed,
        Phase::Failed,
        Phase::Cancelled,
    ] {
        let s = p.as_str();
        assert_eq!(Phase::parse(s), Some(p), "roundtrip failed for {s}");
    }
}

#[test]
fn phase_parse_is_case_insensitive() {
    assert_eq!(Phase::parse("pending"), Some(Phase::Pending));
    assert_eq!(Phase::parse("RUNNING"), Some(Phase::Running));
}

#[test]
fn phase_parse_unknown_returns_none() {
    assert_eq!(Phase::parse("unknown"), None);
    assert_eq!(Phase::parse(""), None);
    assert_eq!(Phase::parse("Completedd"), None);
}

#[test]
fn failure_strategy_as_str_returns_canonical_constants() {
    assert_eq!(FailureStrategy::FailFast.as_str(), "fail_fast");
    assert_eq!(FailureStrategy::Continue.as_str(), "continue");
}

#[test]
fn failure_strategy_parse_roundtrips() {
    assert_eq!(
        FailureStrategy::parse("fail_fast"),
        Some(FailureStrategy::FailFast)
    );
    assert_eq!(
        FailureStrategy::parse("continue"),
        Some(FailureStrategy::Continue)
    );
}

#[test]
fn failure_strategy_parse_rejects_unknown_values() {
    // 未文档化的历史别名不再接受：parse 失败即配置错误（公开 API 只收缩）。
    assert_eq!(FailureStrategy::parse("failfast"), None);
    assert_eq!(FailureStrategy::parse("continue_on_failure"), None);
    assert_eq!(FailureStrategy::parse("best_effort"), None);
    assert_eq!(FailureStrategy::parse("FAIL_FAST"), None);
}

#[test]
fn failure_strategy_parse_unknown_returns_none() {
    assert_eq!(FailureStrategy::parse("unknown"), None);
    assert_eq!(FailureStrategy::parse(""), None);
}

// --- WorkflowExecution 测试 ---

#[test]
fn workflow_execution_new_creates_pending_state() {
    let wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    assert_eq!(wf.state, Phase::Pending);
    assert_eq!(wf.total_count(), 1);
}

#[test]
fn mark_task_completed_triggers_workflow_completion() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.seal_nodes();
    wf.mark_task_completed(&TaskId::from("a"), b"ok".to_vec(), None);
    assert_eq!(wf.state, Phase::Completed);
}

#[test]
fn fail_task_with_fail_fast_strategy() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    )
    .with_failure_strategy(FailureStrategy::FailFast);
    wf.mark_running();
    wf.seal_nodes();
    wf.fail_task(&empty_dag(), &TaskId::from("a"), "boom".into(), None);
    assert_eq!(wf.state, Phase::Failed);
    assert!(wf.error.as_deref().unwrap().contains("boom"));
}

#[test]
fn fail_task_with_continue_strategy_keeps_running() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string()), TaskId::from("b".to_string())],
    )
    .with_failure_strategy(FailureStrategy::Continue);
    wf.mark_running();
    wf.seal_nodes();
    wf.fail_task(&empty_dag(), &TaskId::from("a"), "boom".into(), None);
    // 工作流未完成，因为 task b 仍在运行
    assert!(!wf.state.is_terminal());

    // task b 完成 → 工作流转 Failed
    wf.mark_task_completed(&TaskId::from("b"), b"ok".to_vec(), None);
    assert_eq!(wf.state, Phase::Failed);
}

#[test]
fn fail_task_idempotent_when_already_terminal() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    )
    .with_failure_strategy(FailureStrategy::FailFast);
    wf.mark_running();
    wf.fail_task(&empty_dag(), &TaskId::from("a"), "first".into(), None);
    wf.fail_task(&empty_dag(), &TaskId::from("a"), "second".into(), None);
    // 第二次调用不应修改错误消息
    assert!(wf.error.as_deref().unwrap().contains("first"));
}

#[test]
fn reset_task_from_failed_state() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.fail_task(&empty_dag(), &TaskId::from("a"), "boom".into(), None);
    wf.reset_task(&TaskId::from("a"), true, false);
    let task = &wf.tasks[&TaskId::from("a")];
    assert_eq!(task.state, Phase::Pending);
    assert_eq!(task.retry_count(), 1);
    assert!(task.result.is_none());
}

#[test]
fn reset_task_idempotent_for_completed_task() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.mark_task_completed(&TaskId::from("a"), b"ok".to_vec(), None);
    wf.reset_task(&TaskId::from("a"), false, true);
    let task = &wf.tasks[&TaskId::from("a")];
    assert_eq!(task.state, Phase::Completed);
}

#[test]
fn is_expired_returns_true_when_deadline_passed() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.set_deadline_ms(0);
    wf.started_at_ms = Some(crate::common::epoch_millis() - 100);
    assert!(wf.is_expired());
}

#[test]
fn is_expired_returns_false_when_no_deadline_set() {
    let wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    assert!(!wf.is_expired());
}

#[test]
fn mark_workflow_failed_sets_all_running_tasks() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string()), TaskId::from("b".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a"));
    wf.mark_task_running(&TaskId::from("b"));
    wf.mark_workflow_failed("fatal".into());
    assert_eq!(wf.state, Phase::Failed);
    assert_eq!(wf.tasks[&TaskId::from("a")].state, Phase::Failed);
    assert_eq!(wf.tasks[&TaskId::from("b")].state, Phase::Failed);
}

#[test]
fn cancel_task_cancels_running_task_only() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a"));
    assert!(wf.cancel_task(&TaskId::from("a")));
    assert_eq!(wf.tasks[&TaskId::from("a")].state, Phase::Cancelled);
    assert!(!wf.cancel_task(&TaskId::from("a"))); // 幂等：不会再次取消
}

/// 单任务取消必须级联取消全部传递后继：后继的前驱门控永远等不到目标完成，
/// 不级联时它们永久停在 Pending，工作流无法收敛到终态。
#[test]
fn cancel_task_cascade_cancels_pending_descendants() {
    let dag = make_linear_dag();
    let a = TaskId::from("a");
    let b = TaskId::from("b");
    let c = TaskId::from("c");
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![a.clone(), b.clone(), c.clone()],
    );
    wf.mark_running();
    wf.mark_task_running(&a);
    wf.seal_nodes();

    let cancelled = wf.cancel_task_cascade(&dag, &a);
    assert_eq!(cancelled, vec![a.clone(), b.clone(), c.clone()]);
    assert_eq!(wf.tasks[&b].state, Phase::Cancelled);
    assert_eq!(wf.tasks[&c].state, Phase::Cancelled);
    assert_eq!(wf.state, Phase::Cancelled);
    assert!(wf.is_terminal());

    // 幂等：已取消的目标不再产生事件。
    assert!(wf.cancel_task_cascade(&dag, &a).is_empty());
}

/// 回归：fail-fast（默认）策略下「全部节点被取消」必须使工作流进入
/// `Cancelled` 终态。
///
/// 终态判定按「全部节点终态 + 类别优先级（Failed > Cancelled > Completed）」
/// 收敛（`check_workflow_completion`）：只看「成功数等于总数」会让全取消
/// （succeeded=0）既不满足 Completed、也没有 Failed 分支可走，工作流永久停在
/// `Running`——flow 的终态轮询（`_wait_terminal_and_emit`）因此永不返回，
/// 表现为测试挂起。
#[test]
fn all_cancelled_failfast_workflow_terminates_cancelled() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string()), TaskId::from("b".to_string())],
    );
    wf.mark_running();
    wf.seal_nodes();
    assert!(!wf.is_terminal());

    assert!(wf.cancel_task(&TaskId::from("a")));
    assert!(
        !wf.is_terminal(),
        "仍有在途节点时不得提前终态化：{:?}",
        wf.state
    );

    assert!(wf.cancel_task(&TaskId::from("b")));
    assert_eq!(
        wf.state,
        Phase::Cancelled,
        "全部节点被取消须以 Cancelled 收尾"
    );
    assert!(wf.is_terminal());
}

/// 混合终态（已完成 + 被取消，无失败）→ 工作流为 `Cancelled`。
///
/// 缺结果不等于成功：不得因「无失败节点」而把部分取消的工作流报告为
/// `Completed`，否则调用方会拿到不完整的结果集。
#[test]
fn partially_cancelled_workflow_is_not_reported_completed() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string()), TaskId::from("b".to_string())],
    );
    wf.mark_running();
    wf.seal_nodes();
    assert!(wf.mark_task_completed(&TaskId::from("a"), b"r".to_vec(), None));
    assert!(!wf.is_terminal());

    assert!(wf.cancel_task(&TaskId::from("b")));
    assert_eq!(wf.state, Phase::Cancelled);
    assert!(wf.is_terminal());
}

/// 未封口（flow 增量提交进行中）时取消不得提前终态化——后续还会有新节点
/// 加入，「全部已知节点终态」不代表提交序列结束；封口时点才是判定时机。
#[test]
fn cancel_before_seal_does_not_terminate_workflow() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    assert!(wf.cancel_task(&TaskId::from("a")));
    assert!(!wf.is_terminal(), "未封口不得终态化：{:?}", wf.state);

    wf.seal_nodes();
    assert_eq!(wf.state, Phase::Cancelled, "封口即收尾");
}

#[test]
fn collected_result_slices_sort_by_task_id() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![
            TaskId::from("c".to_string()),
            TaskId::from("a".to_string()),
            TaskId::from("b".to_string()),
        ],
    );
    wf.mark_running();
    wf.mark_task_completed(&TaskId::from("c"), b"result-c".to_vec(), None);
    wf.mark_task_completed(&TaskId::from("a"), b"result-a".to_vec(), None);
    wf.mark_task_completed(&TaskId::from("b"), b"result-b".to_vec(), None);
    let results = wf.collected_result_slices();
    assert_eq!(results.len(), 3);
    // 应按 task_id 升序：a,b,c
    assert_eq!(results[0], b"result-a");
    assert_eq!(results[1], b"result-b");
    assert_eq!(results[2], b"result-c");
}

// --- Terminal trait 测试 ---

fn assert_terminal(variants: &[Phase], expected: bool) {
    for v in variants {
        assert_eq!(
            v.is_terminal(),
            expected,
            "{v:?} terminal expected {expected}"
        );
    }
}

#[test]
fn terminal_states_are_terminal() {
    assert_terminal(&[Phase::Completed, Phase::Failed, Phase::Cancelled], true);
    assert_terminal(&[Phase::Pending, Phase::Running], false);
}

// --- Dag 图测试 ---

#[test]
fn add_node_increments_count_and_allows_lookup() {
    let mut dag = Dag::new();
    dag.add_node(make_node("t1", "task1")).unwrap();
    assert_eq!(dag.node_count(), 1);
    assert!(dag.get_node(&TaskId::from("t1")).is_some());
    assert!(dag.get_node(&TaskId::from("missing")).is_none());
}

#[test]
fn add_edge_links_predecessors_and_successors() {
    let dag = make_linear_dag();
    assert_eq!(dag.edges().len(), 2);
    assert_eq!(dag.predecessor_count(&TaskId::from("a")), 0);
    assert_eq!(dag.predecessor_count(&TaskId::from("b")), 1);
    assert_eq!(dag.predecessor_count(&TaskId::from("c")), 1);

    let succ_ids = dag.successor_ids(&TaskId::from("a"));
    assert_eq!(succ_ids, vec![TaskId::from("b")]);
}

#[test]
fn duplicate_edge_is_idempotent() {
    let mut dag = make_linear_dag();
    dag.add_edge(TaskId::from("a"), TaskId::from("b")).unwrap();
    assert_eq!(dag.edges().len(), 2);
    assert_eq!(dag.predecessor_count(&TaskId::from("b")), 1);
    assert_eq!(dag.successor_ids(&TaskId::from("a")).len(), 1);
}

#[test]
fn edges_are_sorted_for_stable_snapshots() {
    let mut dag = Dag::new();
    for id in ["c", "a", "b"] {
        dag.add_node(make_node(id, id)).unwrap();
    }
    dag.add_edge(TaskId::from("c"), TaskId::from("a")).unwrap();
    dag.add_edge(TaskId::from("b"), TaskId::from("c")).unwrap();

    let edges: Vec<(String, String)> = dag
        .edges()
        .into_iter()
        .map(|edge| (edge.from.as_str().to_string(), edge.to.as_str().to_string()))
        .collect();
    assert_eq!(
        edges,
        vec![
            ("b".to_string(), "c".to_string()),
            ("c".to_string(), "a".to_string())
        ],
        "edge snapshot order must be deterministic across HashMap iteration"
    );
}

#[test]
fn add_edge_rejects_missing_from_node() {
    let mut dag = Dag::new();
    dag.add_node(make_node("b", "task_b")).unwrap();
    let err = dag
        .add_edge(TaskId::from("missing"), TaskId::from("b"))
        .unwrap_err();
    assert!(matches!(err, crate::common::ActantError::Workflow(_)));
}

#[test]
fn add_edge_rejects_missing_to_node() {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    let err = dag
        .add_edge(TaskId::from("a"), TaskId::from("missing"))
        .unwrap_err();
    assert!(matches!(err, crate::common::ActantError::Workflow(_)));
}

#[test]
fn add_edge_rejects_self_loop() {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    let err = dag
        .add_edge(TaskId::from("a"), TaskId::from("a"))
        .unwrap_err();
    assert!(matches!(err, crate::common::ActantError::Workflow(_)));
}

#[test]
fn add_edge_rejects_cycle() {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.add_node(make_node("b", "task_b")).unwrap();
    dag.add_edge(TaskId::from("a"), TaskId::from("b")).unwrap();
    let err = dag
        .add_edge(TaskId::from("b"), TaskId::from("a"))
        .unwrap_err();
    assert!(matches!(
        err,
        crate::common::ActantError::Workflow(ref m) if m.contains("cycle")
    ));
}

#[test]
fn roots_identify_entry_nodes() {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.add_node(make_node("b", "task_b")).unwrap();
    dag.add_node(make_node("c", "task_c")).unwrap();
    dag.add_edge(TaskId::from("a"), TaskId::from("b")).unwrap();
    dag.add_edge(TaskId::from("b"), TaskId::from("c")).unwrap();
    dag.add_edge(TaskId::from("a"), TaskId::from("c")).unwrap();

    let root_ids: Vec<&str> = dag.roots().iter().map(|n| n.task_id.as_str()).collect();
    assert_eq!(root_ids, vec!["a"]);
}

#[test]
fn topological_sort_orders_correctly() {
    let dag = make_linear_dag();
    let sorted = dag.topological_sort().unwrap();
    let ids: Vec<&str> = sorted.iter().map(|n| n.task_id.as_str()).collect();
    assert_eq!(ids, vec!["a", "b", "c"]);
}

#[test]
fn topological_sort_detects_cycle() {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.add_node(make_node("b", "task_b")).unwrap();
    dag.add_edge(TaskId::from("a"), TaskId::from("b")).unwrap();
    let sorted = dag.topological_sort().unwrap();
    assert_eq!(sorted.len(), 2);
}

#[test]
fn topological_sort_empty_dag() {
    let dag = Dag::new();
    let sorted = dag.topological_sort().unwrap();
    assert!(sorted.is_empty());
}

#[test]
fn predecessors_of_returns_node_references() {
    let dag = make_linear_dag();
    let preds = dag.predecessors_of(&TaskId::from("c"));
    assert_eq!(preds.len(), 1);
    assert_eq!(preds[0].task_id.as_str(), "b");
}

#[test]
fn effective_retry_policy_prefers_node_over_dag_default() {
    let mut dag = Dag::new();
    let mut node = make_node("a", "task_a");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 5,
        delay_ms: 200,
        backoff_multiplier: 3.0,
        max_delay_ms: 10000,
    });
    dag.add_node(node).unwrap();
    dag.default_retry_policy = Some(RetryPolicy::default());

    let policy = dag.effective_retry_policy(&TaskId::from("a")).unwrap();
    assert_eq!(policy.max_retries, 5);
    assert_eq!(policy.delay_ms, 200);
}

#[test]
fn effective_retry_policy_falls_back_to_dag_default() {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    dag.default_retry_policy = Some(RetryPolicy {
        max_retries: 7,
        delay_ms: 500,
        backoff_multiplier: 2.0,
        max_delay_ms: 30000,
    });

    let policy = dag.effective_retry_policy(&TaskId::from("a")).unwrap();
    assert_eq!(policy.max_retries, 7);
}

#[test]
fn effective_retry_policy_returns_none_when_no_policy() {
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "task_a")).unwrap();
    assert!(dag.effective_retry_policy(&TaskId::from("a")).is_none());
}

#[test]
fn effective_retry_policy_returns_none_for_missing_node() {
    let dag = Dag::new();
    assert!(dag
        .effective_retry_policy(&TaskId::from("missing"))
        .is_none());
}

#[test]
fn nodes_iterator_visits_all_nodes() {
    let dag = make_linear_dag();
    let count = dag.nodes().count();
    assert_eq!(count, 3);
}

// --- 终态守卫（can_transition_task）测试 ---

/// 取消后迟到的失败上报不得把 Cancelled 改写为 Failed。
///
/// flow 函数体在工作流级取消后被唤醒并抛 `WorkflowCancelledError`，驱动器会
/// 按「函数体异常」再上报一次失败；两条路径竞态时取消必须胜出，否则调用方
/// 看到的是「失败」并丢失「被取消」这一事实。
#[test]
fn late_failure_after_cancel_does_not_override_terminal() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a".to_string()));
    wf.mark_cancelled();
    assert_eq!(wf.state, Phase::Cancelled);

    wf.mark_workflow_failed("WorkflowCancelledError: aborted".to_string());
    assert_eq!(wf.state, Phase::Cancelled, "取消不得被迟到的失败改写");
    assert!(
        wf.error.is_none(),
        "取消的终态原因不得被失败错误串覆盖: {:?}",
        wf.error
    );
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(task.state, Phase::Cancelled, "task must stay Cancelled");
}

/// 已 Failed 的工作流：迟到的失败上报不得覆盖更准确的终态原因。
#[test]
fn late_failure_keeps_first_terminal_reason() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-2".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a".to_string()));
    wf.mark_workflow_failed("workflow timeout exceeded".to_string());

    wf.mark_workflow_failed("ActantTimeoutError: enriched message".to_string());
    assert_eq!(wf.state, Phase::Failed);
    assert_eq!(
        wf.error.as_deref(),
        Some("workflow timeout exceeded"),
        "首个终态原因必须保留"
    );
}

/// 取消后迟到的完成结果不得把 Cancelled 任务改写为 Completed，
/// 也不得把 Cancelled 工作流"复活"为 Completed。
#[test]
fn late_completion_after_cancel_does_not_revive_workflow() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string()), TaskId::from("b".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a".to_string()));
    wf.mark_cancelled();
    assert_eq!(wf.state, Phase::Cancelled);

    // 迟到完成：被守卫拒绝，返回 false，状态不发生任何变化。
    let applied = wf.mark_task_completed(&TaskId::from("a".to_string()), b"r".to_vec(), None);
    assert!(!applied, "late completion must be rejected");
    assert_eq!(wf.state, Phase::Cancelled, "workflow must stay Cancelled");
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(task.state, Phase::Cancelled, "task must stay Cancelled");
    assert!(task.result.is_none(), "no result may be attached");
    assert_eq!(wf.succeeded_count(), 0);
}

/// 失败（FailFast 工作流级失败）后迟到的完成结果不得把 Failed 工作流
/// 复活为 Completed，也不得覆盖 Failed 任务状态。
#[test]
fn late_completion_after_failure_does_not_revive_workflow() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string()), TaskId::from("b".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a".to_string()));
    wf.fail_task(
        &empty_dag(),
        &TaskId::from("a".to_string()),
        "boom".to_string(),
        None,
    );
    assert_eq!(wf.state, Phase::Failed, "FailFast must fail the workflow");

    let applied = wf.mark_task_completed(&TaskId::from("a".to_string()), b"r".to_vec(), None);
    assert!(!applied, "late completion must be rejected");
    assert_eq!(wf.state, Phase::Failed, "workflow must stay Failed");
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(task.state, Phase::Failed);
    assert_eq!(task.error.as_deref(), Some("boom"));
}

/// 已 Completed 的任务重复完成仍被拒绝（幂等），且不重复累计 succeeded_count。
#[test]
fn duplicate_completion_is_idempotent_and_returns_false() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.seal_nodes();
    assert!(wf.mark_task_completed(&TaskId::from("a".to_string()), b"r1".to_vec(), None));
    assert!(wf.is_terminal());

    let applied = wf.mark_task_completed(&TaskId::from("a".to_string()), b"r2".to_vec(), None);
    assert!(!applied, "duplicate completion must be rejected");
    assert_eq!(
        wf.succeeded_count(),
        1,
        "succeeded_count must not double count"
    );
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(
        task.result.as_deref().map(|v| v.as_slice()),
        Some(b"r1".as_slice())
    );
}

/// can_transition_task 的判定口径：终态工作流一律拒绝；
/// 非终态工作流下，终态任务拒绝、Pending/Running 任务放行。
#[test]
fn can_transition_task_guards_workflow_and_task_terminal_states() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string()), TaskId::from("b".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a".to_string()));

    assert!(wf.can_transition_task(&TaskId::from("a".to_string())));
    assert!(wf.can_transition_task(&TaskId::from("b".to_string())));

    // 任务终态 → 拒绝
    wf.mark_task_completed(&TaskId::from("b".to_string()), b"r".to_vec(), None);
    assert!(!wf.can_transition_task(&TaskId::from("b".to_string())));

    // 工作流终态 → 全部拒绝
    wf.cancel_task(&TaskId::from("a".to_string()));
    wf.mark_cancelled();
    assert!(wf.is_terminal());
    assert!(!wf.can_transition_task(&TaskId::from("a".to_string())));
    assert!(!wf.can_transition_task(&TaskId::from("b".to_string())));
}

// --- attempt fencing（结果接受侧派发代数校验）测试 ---

/// 过期派发代数（attempt 0）的迟到完成结果在代数推进（重派发 → attempt 1）后
/// 被丢弃：任务状态、结果与 succeeded_count 均不变；同代（attempt 1）结果正常接受。
#[test]
fn stale_attempt_result_is_dropped_and_current_attempt_accepted() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.mark_task_running(&TaskId::from("a".to_string()));
    // 故障转移重派发：attempt 0 → 1
    wf.reset_task(&TaskId::from("a".to_string()), false, true);
    assert_eq!(wf.tasks[&TaskId::from("a".to_string())].attempt(), 1);

    // 旧代在途执行的迟到结果 → 丢弃
    let applied =
        wf.mark_task_completed(&TaskId::from("a".to_string()), b"stale".to_vec(), Some(0));
    assert!(!applied, "stale-generation result must be dropped");
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(task.state, Phase::Pending, "task must stay Pending");
    assert!(task.result.is_none(), "no stale result may be attached");
    assert_eq!(wf.succeeded_count(), 0);

    // 当代结果 → 接受
    assert!(wf.mark_task_completed(&TaskId::from("a".to_string()), b"fresh".to_vec(), Some(1)));
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(task.state, Phase::Completed);
    assert_eq!(
        task.result.as_deref().map(|v| v.as_slice()),
        Some(b"fresh".as_slice())
    );
    assert_eq!(wf.succeeded_count(), 1);
}

/// 更新一代（attempt 大于当前记录）的结果不高于任何守卫拦截——fencing 只拒绝
/// 落后代数，超前代数（如调度侧已推进但本节点状态滞后）放行。
#[test]
fn newer_attempt_result_is_accepted() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.seal_nodes();
    assert!(wf.mark_task_completed(&TaskId::from("a".to_string()), b"r".to_vec(), Some(7)));
    assert_eq!(wf.state, Phase::Completed);
}

/// 结果通路未携带派发代数（`None`）时 fencing 放行——向后兼容：
/// 协议扩展前所有结果都走该路径，不得被误拒。
#[test]
fn unknown_attempt_result_is_accepted_for_backward_compat() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    );
    wf.mark_running();
    wf.seal_nodes();
    wf.reset_task(&TaskId::from("a".to_string()), false, true);
    assert!(wf.mark_task_completed(&TaskId::from("a".to_string()), b"r".to_vec(), None));
    assert_eq!(wf.state, Phase::Completed);
}

/// 过期派发代数的失败报告同样被 fencing 丢弃；同代失败报告正常生效。
#[test]
fn stale_attempt_failure_report_is_dropped() {
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-1".to_string()),
        vec![TaskId::from("a".to_string())],
    )
    .with_failure_strategy(FailureStrategy::Continue);
    wf.mark_running();
    wf.reset_task(&TaskId::from("a".to_string()), false, true);

    let applied_before = wf.tasks[&TaskId::from("a".to_string())].clone();
    wf.fail_task(
        &empty_dag(),
        &TaskId::from("a".to_string()),
        "stale boom".to_string(),
        Some(0),
    );
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(
        task.state, applied_before.state,
        "stale failure must be dropped"
    );
    assert!(task.error.is_none(), "stale failure must not record error");

    wf.fail_task(
        &empty_dag(),
        &TaskId::from("a".to_string()),
        "fresh boom".to_string(),
        Some(1),
    );
    let task = wf.tasks.get(&TaskId::from("a".to_string())).unwrap();
    assert_eq!(task.state, Phase::Failed);
    assert_eq!(task.error.as_deref(), Some("fresh boom"));
}

#[test]
fn is_expired_treats_u64_max_deadline_as_never_expiring() {
    let mut wf =
        WorkflowExecution::new(WorkflowId("wf".into()), vec![TaskId::from("a".to_string())]);
    wf.started_at_ms = Some(1_000);
    wf.set_deadline_ms(u64::MAX);
    assert!(
        !wf.is_expired(),
        "u64::MAX deadline must not overflow into an immediate expiry"
    );
}

#[test]
fn is_expired_detects_elapsed_deadline() {
    let mut wf =
        WorkflowExecution::new(WorkflowId("wf".into()), vec![TaskId::from("a".to_string())]);
    // 起始时间取当前时刻之前，deadline 为 0 时应当立即过期。
    wf.started_at_ms = Some(crate::common::epoch_millis().saturating_sub(1));
    wf.set_deadline_ms(0);
    assert!(wf.is_expired(), "already-elapsed deadline must expire");

    wf.set_deadline_ms(u64::MAX / 2);
    assert!(!wf.is_expired(), "future deadline must not expire");
}

/// fail-fast 的 Failed 工作流仍含 Pending 兄弟：迟到的取消结果不得把它们
/// 改写为 Cancelled。
///
/// `cancel_task` 与 `mark_cancelled` / `fail_task` 共用同一个终态前提——
/// 已终态工作流不可被任何任务事件改写。缺了这条守卫，执行节点上报的
/// `Cancelled` 结果（例如工作流因别的节点失败已被 fail-fast 终结、该任务的
/// 取消广播还在路上）会把 Pending 兄弟翻成 Cancelled 并写 `TaskCancelled`
/// 事件，终态快照因此变成「Failed 工作流 + Cancelled 任务」。
#[test]
fn late_cancel_after_workflow_failed_does_not_rewrite_pending_tasks() {
    let failed_task = TaskId::from("a".to_string());
    let pending_task = TaskId::from("b".to_string());
    let mut wf = WorkflowExecution::new(
        WorkflowId::from("wf-late-cancel".to_string()),
        vec![failed_task.clone(), pending_task.clone()],
    );
    wf.mark_running();
    wf.mark_task_running(&failed_task);
    // fail-fast：a 失败 → 工作流立即 Failed，Running 任务记 Failed，
    // 从未派发的 b 保持 Pending（这正是守卫要保护的窗口）。
    wf.mark_workflow_failed("boom".to_string());
    assert_eq!(wf.state, Phase::Failed);
    assert_eq!(
        wf.tasks.get(&pending_task).unwrap().state,
        Phase::Pending,
        "前提：fail-fast 不触碰 Pending 兄弟"
    );

    let cancelled = wf.cancel_task(&pending_task);
    assert!(!cancelled, "终态工作流上的取消必须被拒绝");
    assert_eq!(
        wf.tasks.get(&pending_task).unwrap().state,
        Phase::Pending,
        "Pending 兄弟不得被迟到的取消改写"
    );
    assert_eq!(wf.state, Phase::Failed, "工作流终态不得改变");
}

// ─────────────── task_id 键长预算 ───────────────

/// 结果分槽键 `orch:task_result:{wf_len}:{wf}:{task_id}` 受 LMDB 511 字节键限：
/// 预算按 workflow_id 上限预留，超预算 id 必须在入图边界拒绝——否则 flush
/// 整批失败并按重试节奏无限循环（工作流永久停摆），不能等到落盘才暴露。
#[test]
fn oversized_task_id_rejected_at_add_node() {
    let mut dag = Dag::new();
    let oversized = "x".repeat(MAX_TASK_ID_LEN + 1);
    let err = dag
        .add_node(make_node(&oversized, "too-long"))
        .expect_err("超预算 task_id 必须在 add_node 拒绝");
    assert!(
        err.to_string().contains("key budget"),
        "错误信息应说明键长预算: {err}"
    );
}

#[test]
fn boundary_task_id_at_budget_accepted() {
    let mut dag = Dag::new();
    let at_budget = "x".repeat(MAX_TASK_ID_LEN);
    dag.add_node(make_node(&at_budget, "boundary"))
        .expect("预算上界的 task_id 应被接受");
}
