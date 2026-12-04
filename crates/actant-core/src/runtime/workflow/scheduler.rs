//! 任务队列：注入缝（[`Scheduler`]）与内置实现（[`TaskQueue`]）。
//!
//! Worker 通过 `Arc<dyn Scheduler>` 与队列交互，队列状态由 [`TaskQueue`]
//! 直接持有——不存在消息协议层，因此出队不受任何编解码尺寸上限约束
//! （`TaskDefinition` 内嵌任务载荷，若经消息回传会撞上 `decode_postcard`
//! 的 4MiB 上限）。
//!
//! # 消费协议
//!
//! 消费方（Worker 主循环）用「批量出队 + 唤醒信号」驱动：
//! 队列空时 `dequeue_batch` 立即返回空集合，随后在构造时注入的 `Notify`
//! 上等待；入队侧在 `enqueue` 后 `notify_one()` 唤醒一个等待者。
//! 不提供阻塞式 `dequeue`：它会让「空队列等待」与「关闭信号」两套语义
//! 纠缠在一起，而唤醒信号已经覆盖了同样的等待需求。
//!
//! 阻塞 / 关闭语义与扩展方式见 `docs/architecture/scheduler.md`。

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;

use crate::common::{ActantError, Result, TaskCompletion, TaskDefinition, WorkflowId};
use crate::runtime::pool::PoolLayout;

/// 批量入队失败：`error` 是原因，`unconsumed` 是**确定未入队**的任务。
///
/// 调用方只重试/结算 `unconsumed`，已入队任务不得出现在这里——否则重试会
/// 重复执行，失败结算会与仍在执行的任务冲突。
#[derive(Debug)]
pub struct EnqueueFailure {
    pub error: ActantError,
    pub unconsumed: Vec<TaskDefinition>,
}

impl EnqueueFailure {
    pub fn new(error: ActantError, unconsumed: Vec<TaskDefinition>) -> Self {
        Self { error, unconsumed }
    }
}

/// 把调度器**未消费**的任务结算为 Failed 终态，返回结算数量。
///
/// `Scheduler` 契约要求调用方只重试/结算 `EnqueueFailure::unconsumed`：单条
/// 投递只记日志会让提交方句柄永久停在 Pending（`result(timeout)` 只能靠超时
/// 感知，`gather` 会一直等）。PyO3 提交泵的单条与批量两条后台路径共用本
/// 实现，口径不得漂移。
pub fn settle_unconsumed(
    failure: EnqueueFailure,
    result_feed: &crate::runtime::events::TaskResultFeed,
) -> usize {
    use crate::runtime::events::TaskLifecycleEvent;
    let error_text = format!("task enqueue failed: {}", failure.error);
    let count = failure.unconsumed.len();
    for task in failure.unconsumed {
        result_feed.send(TaskLifecycleEvent::Terminal(TaskCompletion::Failed {
            // TaskCompletion.workflow_id 非 Option：无工作流的独立任务以空 id
            // 承载（与终态事件 `workflow_id_or_empty` 同一口径）。
            workflow_id: task
                .workflow_id
                .clone()
                .unwrap_or_else(|| WorkflowId::from(String::new())),
            task_id: task.id.clone(),
            task_name: task.name.clone(),
            error: error_text.clone(),
            payload: Vec::new(),
            target_node: task.target_node.clone(),
            attempt: task.attempt,
        }));
    }
    count
}

impl fmt::Display for EnqueueFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (unconsumed {} task(s))",
            self.error,
            self.unconsumed.len()
        )
    }
}

impl std::error::Error for EnqueueFailure {}

impl From<EnqueueFailure> for ActantError {
    fn from(failure: EnqueueFailure) -> Self {
        failure.error
    }
}

/// 调度队列软上限（FIFO / Priority 共用）：排队任务数超过该值时 `enqueue`
/// 显式拒绝，防止上游突发提交（大载荷批量 map）内存无上界增长。执行侧背压
/// （Worker 信号量、prefetch 上限）都在下游，队列是唯一无界点——有界化后
/// 与 Actor 邮箱（有界 1024）语义对齐。软上限而非硬背压：入队路径是同步
/// 快照调用，等待会阻塞提交方；拒绝让调用方（提交方句柄/重试腿）显式失败。
pub const DEFAULT_MAX_QUEUED_TASKS: usize = 10_000;

/// 任务调度器抽象：Worker 与调度策略之间的最小契约。
///
/// 内置实现是 [`TaskQueue`]（FIFO / 优先级 / 外部包装 / 按池 lane）。外部
/// Rust 用户可实现本 trait 替换调度策略（公平调度、加权轮询、截止时间优先等），
/// 经 `RuntimeBuilder::with_scheduler` 注入；注入的实现被
/// [`TaskQueue::external`] 包装，由该包装补齐「入队后唤醒 Worker」语义。
/// 多执行池场景使用 [`TaskQueue::pooled`] 的内置 lane，自定义实现不参与。
#[async_trait]
pub trait Scheduler: Send + Sync + 'static {
    /// 入队单个任务。默认委托给 [`Self::enqueue_batch`]。
    async fn enqueue(&self, task: TaskDefinition) -> Result<()> {
        self.enqueue_batch(vec![task])
            .await
            .map_err(|failure| failure.error)
    }

    /// 批量入队。调度器已关闭（drain 模式）或容量不足时返回 `Err`。
    ///
    /// 失败必须准确报告 `unconsumed`：返回 `Err` 时，`unconsumed` 只能包含
    /// **确定未入队**的任务，已入队任务必须排除。调用方
    /// （`worker::completion::enqueue_with_retry`）只重试/结算 `unconsumed`；
    /// 把已入队任务放进来会导致重复执行，把未入队任务漏掉会让句柄永久悬挂。
    /// 内置队列在写入前检查关闭/容量，因此失败时整批都未入队。
    async fn enqueue_batch(
        &self,
        tasks: Vec<TaskDefinition>,
    ) -> std::result::Result<(), EnqueueFailure>;

    /// 非阻塞出队：立即返回一个任务或 `None`。默认委托给
    /// [`Self::dequeue_batch`]（契约要求批量出队同样非阻塞）。
    ///
    /// 解码 / 传输失败以 `Err` 返回——调用方不得把 `Err` 当作「队列为空」。
    async fn try_dequeue(&self) -> Result<Option<TaskDefinition>> {
        Ok(self.dequeue_batch(1).await?.into_iter().next())
    }

    /// 至多出队 `limit` 个任务，按实现自身的出队序返回（FIFO 即入队序；
    /// 优先级实现返回优先级最高的若干个，组内按入队序）。队列不足时返回
    /// 数量少于 `limit`，为空时返回空集合。
    ///
    /// 解码 / 传输失败以 `Err` 返回：静默返回空集合会被调用方误判为
    /// 「队列为空」，而已出队任务不会回到队列。
    async fn dequeue_batch(&self, limit: usize) -> Result<Vec<TaskDefinition>>;

    /// 从指定执行池 lane 出队。
    ///
    /// 只有内置 [`TaskQueue::Pooled`] 实现按池分区；默认返回错误，因为把
    /// 单队列结果冒充某个池的任务会让 Worker 用错票据。多池 + 自定义
    /// scheduler 在 `RuntimeBuilder::build` 阶段即被拒绝。
    async fn dequeue_batch_for_pool(
        &self,
        pool: &str,
        _limit: usize,
    ) -> Result<Vec<TaskDefinition>> {
        Err(ActantError::Config(format!(
            "scheduler does not support worker pool lane '{pool}'"
        )))
    }

    /// 移除该工作流所有**尚未出队**的任务，返回移除数量。
    ///
    /// 用于「让位」：本节点收到的 claim 表明另一节点已成为工作流的编排者时，
    /// 本地排队但未开始执行的任务必须一并撤销。只摘编排状态
    ///（`remove_active_workflow`）不够——执行层仍会把它们派发出去，副作用会在
    /// 新旧两个主上各发生一次，而完成回灌时 slot 已删、结果被静默丢弃。
    ///
    /// 已经出队（在 `inflight` 或执行中）的任务不在此列，由派发前的
    /// 租约所有权校验拦截。实现必须是无副作用的纯队列操作：不发终态事件、
    /// 不重排、不重试——工作流已归对方，撤销的任务由对方重新派发。
    async fn remove_workflow_tasks(&self, workflow_id: &WorkflowId) -> usize;

    /// 关闭调度器：拒绝新入队并唤醒等待中的消费者。
    ///
    /// 调用后进入 drain 模式：新入队返回
    /// `Err(ActantError::InvalidState("scheduler is closed ..."))`；
    /// 已排队任务保留，仍可经 `try_dequeue` / `dequeue_batch` 取出。
    /// 幂等。无 drain 语义的实现可沿用默认 no-op。
    fn close(&self) {}
}

/// 内置调度队列：FIFO / 优先级 / 外部实现包装 / 按池 lane。
///
/// 四种形态共享同一唤醒信号，因此 Worker 只需等待一个 `Notify`，
/// 不必关心背后是哪种策略。
pub enum TaskQueue {
    Fifo {
        queue: parking_lot::Mutex<std::collections::VecDeque<TaskDefinition>>,
        notify: Arc<tokio::sync::Notify>,
        closed: std::sync::atomic::AtomicBool,
        max_queued: usize,
    },
    Priority {
        queues: parking_lot::Mutex<
            std::collections::BTreeMap<
                std::cmp::Reverse<i32>,
                std::collections::VecDeque<TaskDefinition>,
            >,
        >,
        notify: Arc<tokio::sync::Notify>,
        closed: std::sync::atomic::AtomicBool,
        max_queued: usize,
    },
    /// 注入缝：使用者提供的调度策略实现。队列操作全部转发给该实现。
    ///
    /// 仍持有共享的 `notify`：外部实现只负责队列，唤醒语义必须由本层补齐。
    /// 否则 Worker 等待 `notify.notified()` 时，enqueue 转发成功后永远不会
    /// 唤醒消费者，只能靠主循环的 1s 租约检查兜底（吞吐被压成 1 次/秒）。
    External {
        scheduler: Arc<dyn Scheduler>,
        notify: Arc<tokio::sync::Notify>,
    },
    /// 按执行池分 lane 的内置队列。每个 lane 是独立的 FIFO / 优先级队列，
    /// 共享同一唤醒信号；`enqueue_batch` 按 [`PoolLayout`] 路由，
    /// `dequeue_batch_for_pool` 只从指定 lane 取。
    Pooled {
        layout: Arc<PoolLayout>,
        lanes: std::collections::BTreeMap<String, TaskQueue>,
        cursor: std::sync::atomic::AtomicUsize,
    },
}

impl TaskQueue {
    /// 使用共享的唤醒信号构造 FIFO 队列。
    ///
    /// `notify` 必须与 Worker 等待的是同一 `Arc<Notify>`，否则入队信号
    /// 唤不醒消费者。
    pub fn fifo_with_notify(notify: Arc<tokio::sync::Notify>) -> Self {
        Self::Fifo {
            queue: parking_lot::Mutex::new(std::collections::VecDeque::new()),
            notify,
            closed: std::sync::atomic::AtomicBool::new(false),
            max_queued: DEFAULT_MAX_QUEUED_TASKS,
        }
    }

    pub fn priority_with_notify(notify: Arc<tokio::sync::Notify>) -> Self {
        Self::Priority {
            queues: parking_lot::Mutex::new(std::collections::BTreeMap::new()),
            notify,
            closed: std::sync::atomic::AtomicBool::new(false),
            max_queued: DEFAULT_MAX_QUEUED_TASKS,
        }
    }

    /// 用注入的调度策略实现构造（注入缝）。
    ///
    /// 队列操作全部转发给该实现；`notify` 由本层持有，用于在转发入队成功后
    /// 唤醒 Worker。
    pub fn external(scheduler: Arc<dyn Scheduler>, notify: Arc<tokio::sync::Notify>) -> Self {
        Self::External { scheduler, notify }
    }

    /// 按池布局构造多 lane 内置队列（FIFO / 优先级）。
    pub fn pooled(
        layout: Arc<PoolLayout>,
        kind: &str,
        notify: Arc<tokio::sync::Notify>,
    ) -> Result<Self> {
        let mut lanes = std::collections::BTreeMap::new();
        for name in layout.names() {
            let lane = match kind {
                crate::common::scheduler_kind::FIFO => Self::fifo_with_notify(notify.clone()),
                crate::common::scheduler_kind::PRIORITY => {
                    Self::priority_with_notify(notify.clone())
                }
                other => {
                    return Err(ActantError::Config(format!(
                        "unknown scheduler kind '{other}': expected one of: {}, {}",
                        crate::common::scheduler_kind::FIFO,
                        crate::common::scheduler_kind::PRIORITY
                    )))
                }
            };
            lanes.insert(name.to_string(), lane);
        }
        Ok(Self::Pooled {
            layout,
            lanes,
            cursor: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// 内置队列的同步入队（Pooled 的 lane 只会是 FIFO / Priority）。
    fn enqueue_builtin(
        &self,
        tasks: Vec<TaskDefinition>,
    ) -> std::result::Result<(), EnqueueFailure> {
        match self {
            Self::Fifo {
                queue,
                notify,
                closed,
                max_queued,
            } => {
                // closed 检查与容量计量都在队列锁内：与 `close()` 的 store
                // 原子化——检查在锁外时，通过检查的任务可能被抢占到
                // drain 收尾之后才入队，滞留死队列且无终态通知（提交方挂死）。
                let mut q = queue.lock();
                if closed.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(EnqueueFailure::new(closed_err(), tasks));
                }
                let queued = q.len();
                if queued + tasks.len() > *max_queued {
                    return Err(EnqueueFailure::new(
                        queue_full_err(queued, *max_queued, tasks.len()),
                        tasks,
                    ));
                }
                q.extend(tasks);
                drop(q);
                notify.notify_one();
                Ok(())
            }
            Self::Priority {
                queues,
                notify,
                closed,
                max_queued,
            } => {
                let mut qs = queues.lock();
                if closed.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(EnqueueFailure::new(closed_err(), tasks));
                }
                let queued: usize = qs.values().map(|v| v.len()).sum();
                if queued + tasks.len() > *max_queued {
                    return Err(EnqueueFailure::new(
                        queue_full_err(queued, *max_queued, tasks.len()),
                        tasks,
                    ));
                }
                for task in tasks {
                    let key = std::cmp::Reverse(task.priority);
                    qs.entry(key).or_default().push_back(task);
                }
                drop(qs);
                notify.notify_one();
                Ok(())
            }
            Self::External { .. } | Self::Pooled { .. } => Err(EnqueueFailure::new(
                ActantError::Internal(
                    "worker pool lane must be a built-in FIFO or priority queue".into(),
                ),
                tasks,
            )),
        }
    }

    /// 内置 lane 的同步出队（Pooled 的 lane 只会是 FIFO / Priority）。
    fn pop_builtin(&self, limit: usize) -> Result<Vec<TaskDefinition>> {
        match self {
            Self::Fifo { queue, .. } => {
                let mut q = queue.lock();
                let count = limit.min(q.len());
                Ok(q.drain(..count).collect())
            }
            Self::Priority { queues, .. } => {
                let mut result = Vec::with_capacity(limit);
                let mut qs = queues.lock();
                while result.len() < limit {
                    let Some(key) = qs.keys().next().copied() else {
                        break;
                    };
                    use std::collections::btree_map::Entry;
                    match qs.entry(key) {
                        Entry::Occupied(mut entry) => match entry.get_mut().pop_front() {
                            Some(task) => result.push(task),
                            None => {
                                entry.remove();
                            }
                        },
                        Entry::Vacant(_) => break,
                    }
                }
                Ok(result)
            }
            Self::External { .. } | Self::Pooled { .. } => Err(ActantError::Internal(
                "worker pool lane must be a built-in FIFO or priority queue".into(),
            )),
        }
    }

    /// 内置 lane 的同步工作流撤销（Pooled 的 lane 只会是 FIFO / Priority）。
    fn remove_workflow_builtin(&self, workflow_id: &WorkflowId) -> usize {
        match self {
            Self::Fifo { queue, .. } => {
                let mut q = queue.lock();
                let before = q.len();
                q.retain(|task| task.workflow_id.as_ref() != Some(workflow_id));
                before - q.len()
            }
            Self::Priority { queues, .. } => {
                let mut qs = queues.lock();
                let mut removed = 0;
                for q in qs.values_mut() {
                    let before = q.len();
                    q.retain(|task| task.workflow_id.as_ref() != Some(workflow_id));
                    removed += before - q.len();
                }
                qs.retain(|_, q| !q.is_empty());
                removed
            }
            Self::External { .. } | Self::Pooled { .. } => 0,
        }
    }
}

/// 拒绝入队的统一构造：容量上限是软上限，超限让提交方显式失败。
fn queue_full_err(queued: usize, max_queued: usize, incoming: usize) -> ActantError {
    ActantError::Worker(format!(
        "scheduler queue full ({queued}/{max_queued}), rejecting {incoming} task(s)"
    ))
}

fn closed_err() -> ActantError {
    ActantError::InvalidState("scheduler is closed (drain mode), rejecting task".into())
}

#[async_trait]
impl Scheduler for TaskQueue {
    async fn enqueue_batch(
        &self,
        mut tasks: Vec<TaskDefinition>,
    ) -> std::result::Result<(), EnqueueFailure> {
        if tasks.is_empty() {
            return Ok(());
        }
        // 统一在分发前打时间戳：注入实现的 enqueue 不会自己设置，
        // 队列延迟指标会恒为 0。
        let now_ms = crate::common::epoch_millis();
        for task in &mut tasks {
            task.enqueued_at_ms = now_ms;
        }
        match self {
            Self::Fifo { .. } | Self::Priority { .. } => self.enqueue_builtin(tasks),
            // 外部调度器是 async：在 async 调用链内直接 await，绝不在
            // tokio worker 任务里 block_on（会阻塞运行时线程）。
            Self::External { scheduler, notify } => {
                scheduler.enqueue_batch(tasks).await?;
                notify.notify_one();
                Ok(())
            }
            Self::Pooled { layout, lanes, .. } => {
                // 先整批解析池路由：任一路由声明非法（如命中多个池）则整批
                // 未入队，避免把未入队任务拆成「部分成功」而污染
                // `unconsumed` 口径。单 lane 容量不足只拒绝该 lane 的任务，
                // 已写入其他 lane 的部分不会出现在 `unconsumed` 里。
                // 按 lane 索引分桶：池名到索引只建一次，避免为每个任务分配
                // 一份池名字符串。
                let names: Vec<&str> = layout.names().collect();
                let index_by_name: std::collections::BTreeMap<&str, usize> = names
                    .iter()
                    .copied()
                    .enumerate()
                    .map(|(index, name)| (name, index))
                    .collect();
                let mut lane_indices = Vec::with_capacity(tasks.len());
                for task in &tasks {
                    match layout.pool_for(task) {
                        Ok(name) => {
                            let Some(index) = index_by_name.get(name) else {
                                return Err(EnqueueFailure::new(
                                    ActantError::Internal(format!(
                                        "worker pool lane '{name}' missing"
                                    )),
                                    tasks,
                                ));
                            };
                            lane_indices.push(*index);
                        }
                        Err(error) => return Err(EnqueueFailure::new(error, tasks)),
                    }
                }
                let mut buckets: Vec<Vec<TaskDefinition>> =
                    (0..names.len()).map(|_| Vec::new()).collect();
                for (task, index) in tasks.into_iter().zip(lane_indices) {
                    buckets[index].push(task);
                }
                let mut first_error: Option<ActantError> = None;
                let mut unconsumed = Vec::new();
                for (index, batch) in buckets.into_iter().enumerate() {
                    if batch.is_empty() {
                        continue;
                    }
                    let name = names[index];
                    let Some(lane) = lanes.get(name) else {
                        if first_error.is_none() {
                            first_error = Some(ActantError::Internal(format!(
                                "worker pool lane '{name}' missing"
                            )));
                        }
                        unconsumed.extend(batch);
                        continue;
                    };
                    if let Err(failure) = lane.enqueue_builtin(batch) {
                        if first_error.is_none() {
                            first_error = Some(failure.error);
                        }
                        unconsumed.extend(failure.unconsumed);
                    }
                }
                match first_error {
                    Some(error) => Err(EnqueueFailure::new(error, unconsumed)),
                    None => Ok(()),
                }
            }
        }
    }

    async fn dequeue_batch(&self, limit: usize) -> Result<Vec<TaskDefinition>> {
        match self {
            Self::External { scheduler, .. } => scheduler.dequeue_batch(limit).await,
            Self::Fifo { .. } | Self::Priority { .. } => self.pop_builtin(limit),
            Self::Pooled { lanes, cursor, .. } => {
                if lanes.is_empty() {
                    return Ok(Vec::new());
                }
                let names: Vec<&TaskQueue> = lanes.values().collect();
                let start = cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % names.len();
                let mut result = Vec::with_capacity(limit);
                for offset in 0..names.len() {
                    if result.len() >= limit {
                        break;
                    }
                    let lane = names[(start + offset) % names.len()];
                    let remaining = limit - result.len();
                    result.extend(lane.pop_builtin(remaining)?);
                }
                Ok(result)
            }
        }
    }

    async fn dequeue_batch_for_pool(
        &self,
        pool: &str,
        limit: usize,
    ) -> Result<Vec<TaskDefinition>> {
        match self {
            Self::Pooled { lanes, .. } => match lanes.get(pool) {
                Some(lane) => lane.pop_builtin(limit),
                None => Err(ActantError::Config(format!(
                    "worker pool lane '{pool}' does not exist"
                ))),
            },
            _ => Err(ActantError::Config(
                "scheduler does not support worker pool lanes".into(),
            )),
        }
    }

    async fn remove_workflow_tasks(&self, workflow_id: &WorkflowId) -> usize {
        match self {
            Self::External { scheduler, .. } => scheduler.remove_workflow_tasks(workflow_id).await,
            Self::Fifo { .. } | Self::Priority { .. } => self.remove_workflow_builtin(workflow_id),
            Self::Pooled { lanes, .. } => lanes
                .values()
                .map(|lane| lane.remove_workflow_builtin(workflow_id))
                .sum(),
        }
    }

    fn close(&self) {
        use std::sync::atomic::Ordering;
        match self {
            Self::Fifo { closed, notify, .. } | Self::Priority { closed, notify, .. } => {
                closed.store(true, Ordering::Release);
                notify.notify_waiters();
            }
            Self::External { scheduler, notify } => {
                scheduler.close();
                // 外部实现的 close 不认识本层的 notify：显式唤醒等待者，
                // 否则 `dequeue_batch` + `notified()` 的消费循环会一直挂着。
                notify.notify_waiters();
            }
            Self::Pooled { lanes, .. } => {
                for lane in lanes.values() {
                    lane.close();
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/workflow/scheduler.rs"]
mod tests;
