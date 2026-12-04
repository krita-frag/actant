//! Unit tests extracted from `src/runtime/submission.rs`.

use super::*;
use crate::common::{TaskCompletion, TaskId, WorkflowId};

fn tid(s: &str) -> TaskId {
    TaskId::from(s)
}

fn completed(task: &str) -> TaskCompletion {
    TaskCompletion::Completed {
        workflow_id: WorkflowId::from("wf"),
        task_id: tid(task),
        task_name: "n".into(),
        result: Vec::new(),
        target_node: None,
        attempt: 0,
    }
}

#[test]
fn register_reports_total_and_pending() {
    let tracker = SubmissionTracker::new();
    let p = tracker.register("b-1", [tid("t-1"), tid("t-2")]);
    assert_eq!(p.total, 2);
    assert_eq!(p.pending, 2);
    assert!(!p.finished());
}

#[test]
fn terminal_counts_converge_to_finished() {
    let tracker = SubmissionTracker::new();
    tracker.register("b-1", [tid("t-1"), tid("t-2"), tid("t-3")]);

    tracker.record_terminal(&tid("t-1"), SubmissionItemState::Completed);
    tracker.record_terminal(&tid("t-2"), SubmissionItemState::Failed);
    let p = tracker
        .record_terminal(&tid("t-3"), SubmissionItemState::Cancelled)
        .unwrap();

    assert_eq!(p.completed, 1);
    assert_eq!(p.failed, 1);
    assert_eq!(p.cancelled, 1);
    assert_eq!(p.pending, 0);
    assert!(p.finished());
}

#[test]
fn duplicate_terminal_is_idempotent() {
    let tracker = SubmissionTracker::new();
    tracker.register("b-1", [tid("t-1"), tid("t-2")]);

    assert!(tracker
        .record_terminal(&tid("t-1"), SubmissionItemState::Completed)
        .is_some());
    assert!(tracker
        .record_terminal(&tid("t-1"), SubmissionItemState::Completed)
        .is_none());

    let p = tracker.progress("b-1").unwrap();
    assert_eq!(p.completed, 1);
    assert_eq!(p.pending, 1);
}

#[test]
fn non_member_terminal_is_ignored() {
    let tracker = SubmissionTracker::new();
    tracker.register("b-1", [tid("t-1")]);
    assert!(tracker
        .record_terminal(&tid("t-other"), SubmissionItemState::Failed)
        .is_none());
    assert_eq!(tracker.progress("b-1").unwrap().pending, 1);
}

#[test]
fn incremental_registration_accumulates_members() {
    let tracker = SubmissionTracker::new();
    tracker.register("b-1", [tid("t-1")]);
    let p = tracker.register("b-1", [tid("t-2"), tid("t-1")]);
    assert_eq!(p.total, 2);
    // len() 读出口已随 API 收缩移除：经 progress 验证提交仍单提交存在。
    assert_eq!(tracker.progress("b-1").unwrap().total, 2);
}

#[test]
fn task_cannot_belong_to_two_submissions() {
    let tracker = SubmissionTracker::new();
    tracker.register("b-1", [tid("t-1")]);
    // t-1 已属于 b-1：b-2 只应计入 t-2，不得把 t-1 重复计入。
    let p = tracker.register("b-2", [tid("t-1"), tid("t-2")]);
    assert_eq!(p.total, 1);
    assert_eq!(tracker.progress("b-1").unwrap().total, 1);
}

#[test]
fn concurrent_registration_of_same_task_counts_once() {
    use std::sync::{Arc, Barrier};

    let tracker = Arc::new(SubmissionTracker::new());
    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = ["b-1", "b-2"]
        .into_iter()
        .map(|submission_id| {
            let tracker = Arc::clone(&tracker);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                tracker.register(submission_id, [tid("t-1")]);
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("registration thread panicked");
    }

    // 无论哪个线程先插入，任务只归属一个 submission：总数之和恒为 1。
    let totals: u32 = ["b-1", "b-2"]
        .iter()
        .filter_map(|id| tracker.progress(id))
        .map(|p| p.total)
        .sum();
    assert_eq!(totals, 1);
}

#[test]
fn completion_state_mapping() {
    assert_eq!(
        SubmissionItemState::from_completion(&completed("t-1")),
        Some(SubmissionItemState::Completed)
    );
    let running_like = TaskCompletion::Failed {
        workflow_id: WorkflowId::from("wf"),
        task_id: tid("t-1"),
        task_name: "n".into(),
        error: "e".into(),
        payload: Vec::new(),
        target_node: None,
        attempt: 0,
    };
    assert_eq!(
        SubmissionItemState::from_completion(&running_like),
        Some(SubmissionItemState::Failed)
    );
}

#[test]
fn remove_clears_submission_and_members() {
    let tracker = SubmissionTracker::new();
    tracker.register("b-1", [tid("t-1")]);
    assert!(tracker.remove("b-1"));
    assert!(tracker.progress("b-1").is_none());
    assert!(tracker
        .record_terminal(&tid("t-1"), SubmissionItemState::Completed)
        .is_none());
}

/// `remove` 是提交的终结点：即使成员索引在清理后才被读到（remove 与
/// record_terminal 并发的窗口），迟到终态也不得把索引回插回来。
#[test]
fn removed_submission_does_not_resurrect_member_index() {
    let tracker = SubmissionTracker::new();
    let task = tid("t-late");
    tracker.register("b-race", [task.clone()]);
    assert!(tracker.remove("b-race"));
    // 模拟并发窗口：remove 的 retain 之后，终态上报才拿到成员映射。
    tracker.members.insert(task.clone(), "b-race".to_string());

    assert!(
        tracker
            .record_terminal(&task, SubmissionItemState::Completed)
            .is_none(),
        "已移除的提交不接受终态结算"
    );
    assert!(
        !tracker.members.contains_key(&task),
        "终态结算不得在 remove 之后回插成员索引（永久残留）"
    );
}

/// 终态提交有界保留：第 65 个终态结算把最旧的提交逐出，其余保留；
/// 进行中提交不受逐出影响。
#[test]
fn terminal_submissions_bounded_retention_evicts_oldest() {
    let tracker = SubmissionTracker::new();

    // 64 个终态提交：全部保留。
    for i in 0..MAX_TERMINAL_SUBMISSIONS {
        let id = format!("b-{i}");
        tracker.register(&id, [tid(&format!("t-{i}"))]);
        tracker
            .record_terminal(&tid(&format!("t-{i}")), SubmissionItemState::Completed)
            .unwrap();
    }
    assert!(
        tracker.progress("b-0").is_some(),
        "未超限时最旧终态提交必须保留"
    );

    // 第 65 个终态提交：最旧者被逐出。
    tracker.register("b-over", [tid("t-over")]);
    tracker
        .record_terminal(&tid("t-over"), SubmissionItemState::Completed)
        .unwrap();
    assert!(
        tracker.progress("b-0").is_none(),
        "超出保留数的最旧终态提交必须被逐出"
    );
    assert!(tracker.progress("b-over").is_some());
    // 其余 63 个 + 最新的一个仍在保留区。
    for i in 1..MAX_TERMINAL_SUBMISSIONS {
        assert!(
            tracker.progress(&format!("b-{i}")).is_some(),
            "未超限提交 b-{i} 不得被误逐出"
        );
    }

    // 进行中提交不受影响：与终态提交共存时保持可查。
    tracker.register("b-live", [tid("t-live-1"), tid("t-live-2")]);
    tracker.record_terminal(&tid("t-live-1"), SubmissionItemState::Completed);
    assert!(tracker.progress("b-live").is_some());
    assert_eq!(tracker.progress("b-live").unwrap().pending, 1);
    tracker.register("b-another", [tid("t-a")]);
    for i in 0..MAX_TERMINAL_SUBMISSIONS {
        let id = format!("c-{i}");
        tracker.register(&id, [tid(&format!("ct-{i}"))]);
        tracker
            .record_terminal(&tid(&format!("ct-{i}")), SubmissionItemState::Failed)
            .unwrap();
    }
    assert!(
        tracker.progress("b-live").is_some(),
        "终态提交滚动逐出不得影响进行中提交"
    );
}

/// 增量注册让已终态提交重新出现未结算项：撤出终态保留队列后，
/// 不再占据可逐出名额，也不会被后续终态滚动误逐出。
#[test]
fn incremental_registration_reopens_terminal_submission() {
    let tracker = SubmissionTracker::new();
    tracker.register("b-re", [tid("t-re-1")]);
    tracker
        .record_terminal(&tid("t-re-1"), SubmissionItemState::Completed)
        .unwrap();
    assert!(tracker.progress("b-re").unwrap().finished());

    tracker.register("b-re", [tid("t-re-2")]);
    let p = tracker.progress("b-re").unwrap();
    assert!(!p.finished());
    assert_eq!(p.pending, 1);

    // 灌满保留队列，b-re 不在队列中，不得被逐出。
    for i in 0..(MAX_TERMINAL_SUBMISSIONS + 1) {
        let id = format!("r-{i}");
        tracker.register(&id, [tid(&format!("rt-{i}"))]);
        tracker
            .record_terminal(&tid(&format!("rt-{i}")), SubmissionItemState::Completed)
            .unwrap();
    }
    assert!(
        tracker.progress("b-re").is_some(),
        "重新打开的提交是进行中提交，不得被终态滚动逐出"
    );
}
