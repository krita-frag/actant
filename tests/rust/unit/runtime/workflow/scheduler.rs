//! `TaskQueue` 与 `Scheduler` 契约的单元测试。
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use crate::common::TaskId;
use crate::runtime::workflow::TaskQueue;

fn make_task(name: &str, priority: i32) -> TaskDefinition {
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

#[tokio::test]
async fn priority_queue_dequeues_highest_priority_first() {
    let queue = TaskQueue::priority_with_notify(std::sync::Arc::new(tokio::sync::Notify::new()));
    queue.enqueue(make_task("low", -10)).await.unwrap();
    queue.enqueue(make_task("high", 10)).await.unwrap();
    queue.enqueue(make_task("mid", 0)).await.unwrap();

    assert_eq!(queue.try_dequeue().await.unwrap().unwrap().name, "high");
    assert_eq!(queue.try_dequeue().await.unwrap().unwrap().name, "mid");
    assert_eq!(queue.try_dequeue().await.unwrap().unwrap().name, "low");
    assert!(queue.try_dequeue().await.unwrap().is_none());
}

#[tokio::test]
async fn enqueue_batch_and_dequeue_batch_roundtrip() {
    let queue = TaskQueue::priority_with_notify(std::sync::Arc::new(tokio::sync::Notify::new()));
    queue
        .enqueue_batch(vec![make_task("a", 1), make_task("b", 2)])
        .await
        .unwrap();

    let batch = queue.dequeue_batch(10).await.unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].name, "b");
    assert_eq!(batch[1].name, "a");
}

#[tokio::test]
async fn fifo_queue_preserves_insertion_order() {
    let queue = TaskQueue::fifo_with_notify(std::sync::Arc::new(tokio::sync::Notify::new()));
    queue.enqueue(make_task("first", 0)).await.unwrap();
    queue.enqueue(make_task("second", 0)).await.unwrap();

    assert_eq!(queue.try_dequeue().await.unwrap().unwrap().name, "first");
    assert_eq!(queue.try_dequeue().await.unwrap().unwrap().name, "second");
}

#[tokio::test]
async fn closed_queue_rejects_new_tasks() {
    let queue = TaskQueue::priority_with_notify(std::sync::Arc::new(tokio::sync::Notify::new()));
    queue.close();

    assert!(
        queue.enqueue(make_task("x", 0)).await.is_err(),
        "closed queue must reject enqueue"
    );
    assert!(
        queue.enqueue_batch(vec![make_task("y", 0)]).await.is_err(),
        "closed queue must reject enqueue_batch"
    );
}

/// 批量入队必须与单条入队共用「软上限」计量。
///
/// 上限只在单条路径检查时，批量路径可多批提交无限突破上限：队列无界增长，
/// 且 drain 期被拒的任务没有任何终态通知。本用例先把队列恰好填满，再验证
/// 批与单条两路都被拒。
#[tokio::test]
async fn enqueue_batch_respects_queue_soft_limit() {
    let queue = TaskQueue::fifo_with_notify(std::sync::Arc::new(tokio::sync::Notify::new()));

    let full: Vec<TaskDefinition> = (0..DEFAULT_MAX_QUEUED_TASKS)
        .map(|i| make_task(&format!("cap-{i}"), 0))
        .collect();
    queue
        .enqueue_batch(full)
        .await
        .expect("恰好填满软上限的批次必须被接受");

    let err = queue
        .enqueue_batch(vec![make_task("over-limit", 0)])
        .await
        .expect_err("超出软上限的批次必须被拒绝");
    assert!(
        matches!(err.error, crate::common::ActantError::Worker(_)),
        "队列满应返回 Worker 错误，实际: {err:?}"
    );
    assert_eq!(err.unconsumed.len(), 1, "整批被拒时必须报告全部任务未入队");
    assert!(
        queue
            .enqueue(make_task("over-limit-single", 0))
            .await
            .is_err(),
        "单条入队必须与批量共用同一上限"
    );

    // 契约：返回 Err 时整批都不得入队。拒绝后队列仍应恰好是填满的那一批，
    // 不能留下被拒批次的任何前缀——否则调用方重试会重复入队。
    let drained = queue
        .dequeue_batch(DEFAULT_MAX_QUEUED_TASKS + 1)
        .await
        .expect("dequeue must succeed");
    assert_eq!(drained.len(), DEFAULT_MAX_QUEUED_TASKS);
    assert!(
        drained.iter().all(|task| task.name.starts_with("cap-")),
        "rejected batch must not leave partial entries in the queue"
    );
    assert!(
        drained
            .iter()
            .all(|task| !task.name.starts_with("over-limit")),
        "rejected single task must not be queued"
    );
}

/// 外部调度器的 async 方法必须直接 await，不得阻塞运行时。
///
/// 在 current_thread runtime 上，`block_on` 会阻塞唯一线程，使 tokio timer
/// 无法推进而永久挂起。
#[tokio::test(flavor = "current_thread")]
async fn external_scheduler_awaits_without_blocking_runtime() {
    struct TimerScheduler;

    #[async_trait]
    impl Scheduler for TimerScheduler {
        async fn enqueue(&self, _task: TaskDefinition) -> Result<()> {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            Ok(())
        }

        async fn enqueue_batch(
            &self,
            _tasks: Vec<TaskDefinition>,
        ) -> std::result::Result<(), EnqueueFailure> {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            Ok(())
        }

        async fn try_dequeue(&self) -> Result<Option<TaskDefinition>> {
            Ok(None)
        }

        async fn dequeue_batch(&self, _limit: usize) -> Result<Vec<TaskDefinition>> {
            Ok(vec![])
        }

        async fn remove_workflow_tasks(&self, _workflow_id: &crate::common::WorkflowId) -> usize {
            0
        }
    }

    let notify = Arc::new(tokio::sync::Notify::new());
    let queue = TaskQueue::external(Arc::new(TimerScheduler), notify);

    queue.enqueue(make_task("x", 0)).await.unwrap();
    queue.enqueue_batch(vec![make_task("y", 0)]).await.unwrap();
    assert!(queue.try_dequeue().await.unwrap().is_none());
    assert!(queue.dequeue_batch(10).await.unwrap().is_empty());
}

// --- Scheduler 契约测试（供第三方实现复用） ---

#[tokio::test]
async fn priority_queue_satisfies_scheduler_contract() {
    crate::test_support::assert_scheduler_contract(&TaskQueue::priority_with_notify(
        std::sync::Arc::new(tokio::sync::Notify::new()),
    ))
    .await;
}

#[tokio::test]
async fn fifo_queue_satisfies_scheduler_contract() {
    crate::test_support::assert_scheduler_contract(&TaskQueue::fifo_with_notify(
        std::sync::Arc::new(tokio::sync::Notify::new()),
    ))
    .await;
}

/// 注入外部调度器后，enqueue 必须唤醒共享的 `Notify`。
///
/// 注入缝只接管「队列」，唤醒语义由 [`TaskQueue::external`] 补齐：外部实现
/// 拿不到 Worker 等待的那个 `Notify`，若不代发信号，Worker 只能靠主循环
/// 1s 的租约检查轮询，吞吐被压到 1 次/秒。
#[tokio::test]
async fn injected_scheduler_signals_shared_notify_on_enqueue() {
    struct NullScheduler;

    #[async_trait]
    impl Scheduler for NullScheduler {
        async fn enqueue(&self, _task: TaskDefinition) -> Result<()> {
            Ok(())
        }
        async fn enqueue_batch(
            &self,
            _tasks: Vec<TaskDefinition>,
        ) -> std::result::Result<(), EnqueueFailure> {
            Ok(())
        }
        async fn try_dequeue(&self) -> Result<Option<TaskDefinition>> {
            Ok(None)
        }
        async fn dequeue_batch(&self, _limit: usize) -> Result<Vec<TaskDefinition>> {
            Ok(Vec::new())
        }
        async fn remove_workflow_tasks(&self, _workflow_id: &crate::common::WorkflowId) -> usize {
            0
        }
    }

    let notify = Arc::new(tokio::sync::Notify::new());
    let queue = TaskQueue::external(Arc::new(NullScheduler), notify.clone());

    // 先挂起一个等待者，再入队：等待者必须在超时前被唤醒。
    let waiter = {
        let notify = notify.clone();
        tokio::spawn(async move { notify.notified().await })
    };
    tokio::task::yield_now().await;

    queue
        .enqueue(make_task("wake", 0))
        .await
        .expect("external enqueue must succeed");

    tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("enqueue must signal the shared notify for injected schedulers")
        .expect("waiter task must not panic");
}

/// 撤销某工作流排队任务：只过滤目标任务，不影响其他工作流与直提任务。
#[tokio::test]
async fn remove_workflow_tasks_filters_only_target_workflow() {
    let wf_a = WorkflowId::from("wf-a");
    let wf_b = WorkflowId::from("wf-b");
    let queue = TaskQueue::priority_with_notify(std::sync::Arc::new(tokio::sync::Notify::new()));

    let mut a1 = make_task("a1", 0);
    a1.workflow_id = Some(wf_a.clone());
    let mut a2 = make_task("a2", 0);
    a2.workflow_id = Some(wf_a.clone());
    let mut b1 = make_task("b1", 0);
    b1.workflow_id = Some(wf_b.clone());
    let standalone = make_task("solo", 0);

    queue
        .enqueue_batch(vec![a1, a2, b1, standalone])
        .await
        .unwrap();

    let removed = queue.remove_workflow_tasks(&wf_a).await;
    assert_eq!(removed, 2, "只应移除 wf-a 的两条");

    let mut left = Vec::new();
    while let Some(task) = queue.try_dequeue().await.unwrap() {
        left.push(task.name);
    }
    left.sort();
    assert_eq!(
        left,
        vec!["b1".to_string(), "solo".to_string()],
        "其他工作流与直提任务必须保留"
    );

    // 再撤一次：已无该工作流任务，返回 0 且不误删。
    assert_eq!(queue.remove_workflow_tasks(&wf_a).await, 0);
}

/// 未消费任务必须逐个结算为 Failed 终态。
///
/// 后台提交泵（单条 / 批量）在入队失败时只记日志会让提交方句柄永久 Pending；
/// 结算出口由 `settle_unconsumed` 单点提供，本用例钉住它的可观测结果。
#[test]
fn settle_unconsumed_emits_failed_terminal_per_task() {
    use crate::common::{ActantError, TaskCompletion, WorkflowId};
    use crate::runtime::events::{TaskLifecycleEvent, TaskResultFeed};

    let (feed, mut rx) = TaskResultFeed::new();
    let mut with_workflow = make_task("wf-task", 0);
    with_workflow.workflow_id = Some(WorkflowId::from("wf-1".to_string()));
    let standalone = make_task("solo-task", 0);
    let failure = EnqueueFailure::new(
        ActantError::Worker("scheduler queue full (10000/10000)".into()),
        vec![with_workflow, standalone],
    );

    assert_eq!(settle_unconsumed(failure, &feed), 2);

    let mut names = Vec::new();
    while let Ok(event) = rx.try_recv() {
        match event {
            TaskLifecycleEvent::Terminal(TaskCompletion::Failed {
                workflow_id,
                task_name,
                error,
                ..
            }) => {
                assert!(
                    error.contains("scheduler queue full"),
                    "结算错误必须携带入队失败原因，实际: {error}"
                );
                if task_name == "solo-task" {
                    assert!(
                        workflow_id.as_str().is_empty(),
                        "无工作流任务应以空 workflow_id 承载"
                    );
                }
                names.push(task_name);
            }
            other => panic!("未消费任务只能结算为 Failed 终态，实际: {other:?}"),
        }
    }
    names.sort();
    assert_eq!(names, vec!["solo-task".to_string(), "wf-task".to_string()]);
}

// ───────────────────────── 多池 lane ─────────────────────────

use crate::runtime::pool::{PoolLayout, DEFAULT_POOL_NAME};
use std::collections::BTreeMap;

fn pooled_layout() -> std::sync::Arc<PoolLayout> {
    std::sync::Arc::new(
        PoolLayout::new(
            DEFAULT_POOL_NAME,
            BTreeMap::from([(DEFAULT_POOL_NAME.to_string(), 1), ("gpu".to_string(), 1)]),
        )
        .unwrap(),
    )
}

fn task_with_claim(name: &str, pool: Option<&str>) -> TaskDefinition {
    let mut task = make_task(name, 0);
    if let Some(pool) = pool {
        task.placement.claim.insert(pool.to_string(), 1);
    }
    task
}

#[tokio::test]
async fn pooled_queue_isolates_lanes_by_pool_claim() {
    let queue = TaskQueue::pooled(
        pooled_layout(),
        crate::common::scheduler_kind::FIFO,
        std::sync::Arc::new(tokio::sync::Notify::new()),
    )
    .unwrap();
    queue
        .enqueue_batch(vec![
            task_with_claim("plain", None),
            task_with_claim("gpu-a", Some("gpu")),
            task_with_claim("gpu-b", Some("gpu")),
        ])
        .await
        .unwrap();

    let gpu = queue.dequeue_batch_for_pool("gpu", 10).await.unwrap();
    assert_eq!(
        gpu.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["gpu-a", "gpu-b"],
        "gpu lane 只能返回 gpu 任务"
    );
    let default = queue
        .dequeue_batch_for_pool(DEFAULT_POOL_NAME, 10)
        .await
        .unwrap();
    assert_eq!(
        default.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["plain"],
        "default lane 只能返回未声明池的任务"
    );
    assert!(
        queue.dequeue_batch_for_pool("missing", 1).await.is_err(),
        "未知 lane 必须报错，而不是返回空集合"
    );
}

#[tokio::test]
async fn pooled_queue_rejects_batch_claiming_multiple_pools() {
    let queue = TaskQueue::pooled(
        pooled_layout(),
        crate::common::scheduler_kind::FIFO,
        std::sync::Arc::new(tokio::sync::Notify::new()),
    )
    .unwrap();
    let mut conflict = task_with_claim("conflict", Some(DEFAULT_POOL_NAME));
    conflict.placement.claim.insert("gpu".to_string(), 1);
    let ok = task_with_claim("ok", None);

    let failure = queue.enqueue_batch(vec![ok, conflict]).await.unwrap_err();
    assert_eq!(
        failure.unconsumed.len(),
        2,
        "任一任务非法时整批未入队，unconsumed 必须覆盖全批"
    );
    // 整批未入队：各 lane 仍为空。
    assert!(queue
        .dequeue_batch_for_pool(DEFAULT_POOL_NAME, 10)
        .await
        .unwrap()
        .is_empty());
}
