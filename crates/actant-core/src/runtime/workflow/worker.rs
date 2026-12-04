//! Worker 执行运行时。
//!
//! [`Worker`] 从 [`Scheduler`] 拉取 [`TaskDefinition`]，决定本地执行还是转发远端，
//! 再经 [`TaskDispatcher`] 调用 handler；不理解 payload 的业务语义，只处理签名后的
//! 字节、超时、取消、并发槽位与结果投递。
//!
//! 主循环步骤与关闭顺序见 `docs/architecture/worker-model.md`。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::common::{
    epoch_millis, format_error_kind, ActantError, NodeId, Result, TaskCompletion, TaskDefinition,
    TaskId, TaskOutcome, Topic, WorkerConfig, WorkflowId,
};
use crate::runtime::actor::ActorSystem;
use crate::runtime::dispatcher::{new_cancel_flag, CancelFlag, TaskDispatcher};
use crate::runtime::events::{EventTap, TapEvent, TaskLifecycleEvent, TaskResultFeed};
use crate::runtime::network::Transport;
use crate::runtime::pool::PoolLayout;
use crate::runtime::workflow::messaging::encode;
use crate::runtime::workflow::FailureOutcome;
use crate::runtime::workflow::Scheduler;

mod cancel;
mod delivery;
mod router;

pub(crate) use cancel::apply_cancel_request;
use delivery::PendingResult;
pub(crate) use router::{NetworkEventRouter, NetworkEventRouterConfig};

#[cfg(test)]
use crate::runtime::network::DirectResponseChannel;

/// 批量预取任务：一次拉取最多 `limit` 个到本地 inflight 队列，队列空时阻塞在
/// `TaskEnqueued` 信号上而不是忙轮询。
///
/// 批量的收益与信号丢失的兜底见 `docs/architecture/worker-model.md`「批量预取」。
/// 返回值恒非空；`limit` 恒 ≥ 1（`prefetch_min` 已归一化）。
async fn prefetch_tasks(
    scheduler: &Arc<dyn Scheduler>,
    notify: &Arc<tokio::sync::Notify>,
    limit: usize,
) -> Vec<TaskDefinition> {
    loop {
        match scheduler.dequeue_batch(limit).await {
            Ok(batch) if !batch.is_empty() => return batch,
            Ok(_) => {}
            Err(e) => {
                tracing::error!(error = %e, "scheduler dequeue_batch failed; backing off");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        }
        // 队列空：等待 Notify 信号唤醒，避免忙轮询。
        notify.notified().await;
    }
}

/// 直提任务租约检查间隔。
///
/// 只影响"发现过期"的延迟，不影响任务本身的超时语义；与节点失联判定窗口
/// （`failure_timeout_ms`）相互独立。
const STANDALONE_LEASE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// 远端转发失败 / submit-only 回退重入队的每任务弹跳上限。
///
/// 与 [`WorkerConfig::crash_failover_max_attempts`]（进程崩溃故障转移）相互独立：
/// 本上限针对"转发被对端拒绝"或"本地无并发且无远端可用"导致的重入队弹跳。
/// 超限后任务转为 `TaskCompletion::Failed` 并走既有完成事件投递路径，
/// 避免任务在调度器与主循环之间无限弹跳占用资源。
const MAX_REROUTE_BOUNCES: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkerState {
    Running,
    Draining,
    Stopped,
}

impl WorkerState {
    /// Stable string representation used across the PyO3 boundary.
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkerState::Running => "healthy",
            WorkerState::Draining => "draining",
            WorkerState::Stopped => "stopped",
        }
    }
}

/// 把并发容量计数安全收窄到 `u32`（心跳/回调视图的字段宽度）。
fn capacity_pair(available: usize, max: usize) -> (u32, u32) {
    (
        u32::try_from(available).unwrap_or(u32::MAX),
        u32::try_from(max).unwrap_or(u32::MAX),
    )
}

/// 任务延后 / 弹跳的跟踪状态（每个 `task_id` 一条）。
///
/// `since` 是 starvation 上界的起点（首次 `Defer` 时刻），`reason` 供
/// `why_pending` 回答"为什么没在跑"，`bounces` 是"转发失败 / 提交专用节点
/// 回退"的弹跳预算。三者由不同阶段写入，但必须落在同一个任务的同一条记录
/// 上——拆成三张表就会出现"已放置却仍记为饥饿"这类自相矛盾的视图。
#[derive(Debug, Default)]
pub(super) struct DeferState {
    since: Option<Instant>,
    reason: Option<String>,
    bounces: u32,
}

impl DeferState {
    /// 是否已无待跟踪内容（清理时据此剪除条目，避免空壳堆积）。
    fn is_idle(&self) -> bool {
        self.since.is_none() && self.reason.is_none() && self.bounces == 0
    }
}

/// 一条延后快照（诊断面）：任务为什么在等、已经等了多久。
///
/// `waited_ms` 从首次 `Defer` 起算（与 starvation 判定同一起点，见
/// `Worker::record_defer_reason`），被放置后随原因一起清空。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredTask {
    pub task_id: String,
    pub reason: String,
    pub waited_ms: u64,
}

/// 单节点任务执行器。
///
/// Worker 同时处理本地任务执行和跨节点任务转发。它持有 scheduler、dispatcher、
/// 网络传输和运行中任务取消表，是 Python `@task.submit()` 进入 Rust 运行时后的
/// 主要执行面。Worker 自身不拥有 workflow 状态；workflow 推进由
/// `WorkflowActor`/`Orchestrator` 负责。
pub struct Worker {
    /// payload 签名密钥：远端结果回灌的 Completed 载荷在投递进结果泵前验签
    /// （结果方向完整性——框架契约承诺）。空 = 禁用（开发模式）。
    signing_key: Vec<u8>,
    node_id: NodeId,
    network: Arc<dyn Transport>,
    scheduler: Arc<dyn Scheduler>,
    /// 观测 tap：Worker 生命周期事件（draining/drained/stopped）。
    tap: EventTap,
    /// 任务结果 correctness 通道：TaskStarted 与终态事件发布端。
    /// 任务生命周期事件出口（correctness 通道）。PyO3 提交路径在后台入队
    /// 失败时用它结算 `unconsumed` 句柄（scheduler 契约：调用方负责结算）。
    pub result_feed: TaskResultFeed,
    /// 入队唤醒信号：与任务队列持有的 `Notify` 是同一实例。
    task_notify: Arc<tokio::sync::Notify>,
    /// 票据释放唤醒信号：多池模式下主循环在所有池都满载时等待它，
    /// 任务完成后立即重试取任务，而不是等租约 tick。
    slot_notify: Arc<tokio::sync::Notify>,
    task_dispatcher: Arc<dyn TaskDispatcher>,
    actor_system: Option<Arc<ActorSystem>>,
    /// 本地 WorkflowActor 的 id。用于将远程 task result 路由到编排器。
    workflow_actor_id: Option<crate::common::ActorId>,
    /// 本地 DagGossipActor 的 id。用于处理工作流状态请求/响应主题。
    dag_gossip_actor_id: Option<crate::common::ActorId>,
    /// 远端 peer 容量视图，用于 unrouted task 的自动路由。
    failover: Option<Arc<crate::runtime::workflow::FailoverManager>>,
    /// 远端路由策略：默认内置实现，可经 `with_route_policy` 注入。
    route_policy: Arc<dyn crate::runtime::workflow::RoutePolicy>,
    /// 本地编排回灌桥开关：仅 Rust 嵌入（无 Python 事件泵）开启。
    /// Python 绑定层保持关闭——事件泵已承担同职责，双重回灌会产生重试
    /// 裁决竞态。
    orchestrator_ingest: bool,
    /// 最大并发任务数。用 AtomicUsize 支持运行时扩容（`set_max_concurrent_tasks`）。
    max_concurrent_tasks: Arc<std::sync::atomic::AtomicUsize>,
    task_timeout: Duration,
    /// 进程池 worker 崩溃后任务重路由的最大执行次数（含首次）。见 [`WorkerConfig::crash_failover_max_attempts`]。
    crash_failover_max_attempts: u32,
    cancel: Arc<tokio::sync::watch::Sender<bool>>,
    cancel_rx: tokio::sync::watch::Receiver<bool>,
    drain_timeout: Duration,
    /// 本地执行票据。多池模式下按池隔离，避免共享桶造成跨池队头阻塞。
    ///
    /// 用 `Arc` 共享：派发任务时只克隆指针，避免每任务复制池 → 信号量的映射。
    slots: Arc<WorkerSlots>,
    state: Arc<tokio::sync::watch::Sender<WorkerState>>,
    /// 远端结果直连投递失败后的重试退避基数。
    result_retry_base_delay: Duration,
    remote_fallback_delay: Duration,
    /// 任务因无匹配节点被 `Defer` 的最长等待时间。
    starvation_timeout: Duration,
    /// 本地节点标签（放置适配校验用）。运行时可整体替换。
    local_labels: Arc<parking_lot::RwLock<std::collections::BTreeMap<String, String>>>,
    /// 节点拓扑角色：Orchestrator 不执行本地任务。
    role: crate::common::NodeRole,
    /// soft draining 标志：为 true 时本地路由不再选择本节点，在途任务继续完成。
    /// 与 `WorkerState::Draining`（关停流程）不同，此标志可逆。
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// 每个任务的延后 / 弹跳跟踪（一条记录覆盖饥饿起点、诊断原因、弹跳预算）。
    ///
    /// 三项同键同生命周期：被放置时清前两项、转发成功时清弹跳、到达终态时
    /// 整条移除。拆成三张平行表要三把锁、两套清理，且无法保证同一个任务
    /// 的延后视图自洽（例如"已放置但仍记为饥饿"）。
    defer_state: Arc<parking_lot::Mutex<HashMap<String, DeferState>>>,
    pending_result_channel_capacity: usize,
    /// 批量 prefetch 的最小/最大批量。由 [`WorkerConfig::prefetch_min`] /
    /// [`WorkerConfig::prefetch_max`] 配置，构造时归一化保证 `min <= max`。
    prefetch_min: usize,
    prefetch_max: usize,
    /// Callback invoked when running task count changes: (available, max).
    capacity_callback: Option<Arc<dyn Fn(u32, u32) + Send + Sync>>,
    /// Handle to the tokio runtime — used by publish_lifecycle to spawn
    /// tasks even when called from a non-tokio thread (e.g. Python).
    tokio_handle: tokio::runtime::Handle,
    /// 运行中任务的 cancel_flag 注册表：task_id → CancelFlag。
    /// Python 层调用 cancel_task(task_id) 时，通过此表找到对应的 cancel_flag 并置为 true。
    cancel_flags: Arc<parking_lot::Mutex<std::collections::HashMap<String, CancelFlag>>>,
    /// 通过远端取消广播标记的 task_id 集合（带 TTL 时间戳）。
    /// 这只承载“跨节点取消”的可见性，不负责本地 Python 预取消状态。
    /// key: task_id, value: 取消请求注册时间。
    /// 超过 ``CANCELLED_TASKS_TTL`` 的条目由后台清理任务定期移除。
    cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>>,
    /// Worker 就绪信号：``run()`` 完成初始化进入任务执行循环前设为 true。
    /// ``wait_for_ready`` 据此阻塞，事件驱动等待 Worker 就绪。
    /// 用 ``watch`` 而非 ``Notify`` 是因为 watch 的状态是持久的——
    /// 即使 ``wait_for_ready`` 在 ``run()`` 设值后才调用也能立即返回，
    /// 避免 notify 先于 wait 导致的永久阻塞。
    ready: Arc<tokio::sync::watch::Sender<bool>>,
    /// 提交进度计数器。终态完成事件经
    /// [`SubmissionTracker::record_terminal`](crate::runtime::submission::SubmissionTracker::record_terminal)
    /// 更新；绑定层用 [`Worker::submission_tracker`] 注册与查询。
    submission_tracker: Arc<crate::runtime::submission::SubmissionTracker>,
    /// 本节点命名配额计数器（容量来自 `WorkerConfig::node_quotas`）。
    /// 任务派发前原子扣减，守卫随任务生命周期归还；心跳广播剩余容量。
    quota_tracker: Arc<crate::runtime::quota::QuotaTracker>,
}

/// [`Worker::report_task_results_batch`] 的返回裁决（回传 Python 事件泵）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TaskReportVerdict {
    /// orchestrator 已排定重试：本节点已按 `delay_ms` 延迟把重试任务入队
    /// 调度器，提交方句柄应保持等待。
    Retry { delay_ms: u64 },
    /// 终局失败：句柄应结算为失败并发布失败终态。
    FinalFailure,
    /// 迟到重复失败被忽略：重试仍在途，真实终态会经后续结果帧到达，
    /// 句柄必须保持等待。若结算为失败，之后到达的真实终态将找不到句柄。
    Ignored,
    /// 结果所属派发代数已被放弃（fencing 拒绝）：新一代结果仍在途，
    /// 句柄必须保持等待，不得用本代结果结算。
    Superseded,
    /// 无动作：完成 / 取消已入账、淘汰守卫丢弃、或编排未绑定（降级）。
    /// 后续不会再有任何结果帧，句柄应立即结算。
    #[default]
    NoAction,
}

/// 放置阶段的结果：继续后续阶段（返回任务本体）或本轮结束。
enum PlacementStep {
    /// 任务已有归属（本地执行或待转发）。
    Proceed(Box<TaskDefinition>),
    /// 本轮已处理完毕（延后重排 / 结算失败 / 丢弃）。
    Handled,
}

/// Worker 的进程内事件通道三元组（构造时一次性注入）。
///
/// 把三条通道打包为单一参数：构造器签名保持在 clippy 参数数阈值内，
/// 且新增通道时不必改动所有调用点的参数顺序。
pub struct WorkerChannels {
    /// 观测 tap：Worker 生命周期事件（draining/drained/stopped）。
    pub tap: EventTap,
    /// 任务结果 correctness 通道：TaskStarted 与终态事件发布端。
    pub result_feed: TaskResultFeed,
    /// 入队唤醒信号：与任务队列持有的 `Notify` 是同一实例。
    pub task_notify: Arc<tokio::sync::Notify>,
}

/// 本地执行票据：单池用全局信号量，多池用每池独立信号量。
///
/// 多池模式下票据按池隔离：某池满载时只阻塞该池的任务，其他池仍可继续
/// 取任务执行——单桶会让一个满载池的排队任务阻塞所有池（跨池队头阻塞）。
enum WorkerSlots {
    Global(Arc<tokio::sync::Semaphore>),
    PerPool {
        layout: Arc<PoolLayout>,
        semaphores: std::collections::BTreeMap<String, Arc<tokio::sync::Semaphore>>,
    },
}

impl WorkerSlots {
    fn available(&self) -> usize {
        match self {
            Self::Global(semaphore) => semaphore.available_permits(),
            Self::PerPool { semaphores, .. } => {
                semaphores.values().map(|s| s.available_permits()).sum()
            }
        }
    }
}

impl Worker {
    /// 构造一个未绑定 ActorSystem 的 Worker。
    ///
    /// Builder 随后会通过 `with_*` 方法注入 WorkflowActor id、
    /// FailoverManager 和容量回调。测试也可直接使用该构造器创建最小 Worker。
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: NodeId,
        network: Arc<dyn Transport>,
        channels: WorkerChannels,
        scheduler: Arc<dyn Scheduler>,
        task_dispatcher: Arc<dyn TaskDispatcher>,
        config: &WorkerConfig,
        signing_key: Vec<u8>,
        tokio_handle: tokio::runtime::Handle,
    ) -> Self {
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let (state_tx, _) = tokio::sync::watch::channel(WorkerState::Running);
        let max_concurrent = config.max_concurrent_tasks;
        let submission_tracker = Arc::new(crate::runtime::submission::SubmissionTracker::new());
        let quota_tracker = Arc::new(crate::runtime::quota::QuotaTracker::new(
            config.node_quotas.clone(),
        ));
        Self {
            node_id,
            network,
            signing_key,
            scheduler,
            tap: channels.tap,
            result_feed: channels.result_feed,
            task_notify: channels.task_notify,
            slot_notify: Arc::new(tokio::sync::Notify::new()),
            task_dispatcher,
            actor_system: None,
            workflow_actor_id: None,
            dag_gossip_actor_id: None,
            failover: None,
            route_policy: Arc::new(crate::runtime::workflow::DefaultRoutePolicy),
            orchestrator_ingest: false,
            max_concurrent_tasks: Arc::new(std::sync::atomic::AtomicUsize::new(max_concurrent)),
            task_timeout: Duration::from_millis(config.default_task_timeout_ms),
            crash_failover_max_attempts: config.crash_failover_max_attempts,
            cancel: Arc::new(cancel_tx),
            cancel_rx,
            drain_timeout: Duration::from_secs(config.drain_timeout_secs),
            slots: Arc::new(WorkerSlots::Global(Arc::new(tokio::sync::Semaphore::new(
                max_concurrent,
            )))),
            state: Arc::new(state_tx),
            result_retry_base_delay: Duration::from_millis(config.result_retry_base_delay_ms),
            remote_fallback_delay: Duration::from_millis(config.remote_fallback_delay_ms),
            starvation_timeout: Duration::from_millis(config.starvation_timeout_ms),
            local_labels: Arc::new(parking_lot::RwLock::new(std::collections::BTreeMap::new())),
            role: config.role,
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            defer_state: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            pending_result_channel_capacity: config.pending_result_channel_capacity,
            prefetch_min: config.prefetch_min.max(1),
            prefetch_max: config.prefetch_max.max(config.prefetch_min.max(1)),
            capacity_callback: None,
            tokio_handle,
            cancel_flags: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
            cancelled_tasks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            // `watch::channel` 返回 (Sender, Receiver)，仅保留 Sender；
            // 等待方通过 `subscribe()` 获取自己的 Receiver。
            ready: Arc::new(tokio::sync::watch::channel(false).0),
            submission_tracker,
            quota_tracker,
        }
    }

    /// 本节点命名配额计数器句柄（心跳广播剩余容量）。
    pub fn quota_tracker(&self) -> &Arc<crate::runtime::quota::QuotaTracker> {
        &self.quota_tracker
    }

    /// soft-drain 标志：为 `true` 时本地路由不再选择本节点，在途任务继续完成。
    pub fn is_draining(&self) -> bool {
        self.draining.load(std::sync::atomic::Ordering::Acquire)
    }

    /// 提交进度计数器句柄。
    pub fn submission_tracker(&self) -> &Arc<crate::runtime::submission::SubmissionTracker> {
        &self.submission_tracker
    }

    /// 测试专用：直接改写并发上限（生产走 `WorkerConfig::max_concurrent_tasks`）。
    #[cfg(test)]
    pub fn with_max_concurrent_tasks(mut self, max: usize) -> Self {
        self.max_concurrent_tasks = Arc::new(std::sync::atomic::AtomicUsize::new(max));
        self.slots = Arc::new(WorkerSlots::Global(Arc::new(tokio::sync::Semaphore::new(
            max,
        ))));
        self
    }

    /// 多池模式接线：按 `layout` 的池容量构造每池独立票据。
    ///
    /// 只应由构建器在池数量 > 1 时调用；调用后 Worker 主循环改走 lane
    /// 轮询取任务，避免单池满载阻塞其他池。
    pub(crate) fn with_pool_layout(mut self, layout: Arc<PoolLayout>) -> Self {
        let semaphores = layout
            .capacities()
            .iter()
            .map(|(name, capacity)| {
                (
                    name.clone(),
                    Arc::new(tokio::sync::Semaphore::new(*capacity)),
                )
            })
            .collect();
        self.slots = Arc::new(WorkerSlots::PerPool { layout, semaphores });
        self
    }

    /// 运行时调整最大并发任务数，返回请求是否生效。
    ///
    /// **仅支持扩容**（new_max > 当前值）：通过 `Semaphore::add_permits` 增加可用槽位。
    /// 缩容（new_max <= 当前值）不受支持——Tokio `Semaphore` 不支持减少 permits，
    /// 已运行的在途任务会继续执行直到完成。需要缩容时重启 Worker。
    ///
    /// 多池模式（池数量 > 1）返回 `false`：每池容量在构建期由池声明固定，
    /// 调整总并发无法在池之间分配。
    ///
    /// 调用后立即生效，后续任务可使用新增的槽位。`capacity_callback`（若设置）
    /// 会被触发以通知 failover 层新的容量。
    pub fn set_max_concurrent_tasks(&self, new_max: usize) -> bool {
        use std::sync::atomic::Ordering;
        let semaphore = match self.slots.as_ref() {
            WorkerSlots::Global(semaphore) => semaphore,
            WorkerSlots::PerPool { .. } => {
                tracing::warn!(
                    new_max,
                    "set_max_concurrent_tasks: per-pool capacity is fixed at build time, ignored"
                );
                return false;
            }
        };
        let current = self.max_concurrent_tasks.load(Ordering::Acquire);
        if new_max <= current {
            tracing::warn!(
                new_max,
                current_max = current,
                "set_max_concurrent_tasks: shrink not supported, ignored"
            );
            return false;
        }
        let diff = new_max - current;
        // 先发布新 max 再发放许可：两步间并发读到的 (available, max) 组合
        // 恒满足 available ≤ max（add_permits 之前 available 不变、max 已增大；
        // 反序会有 available > max 的瞬时窗口）。add_permits 之后并发读到
        // available ≤ new_max 同样成立。
        self.max_concurrent_tasks.store(new_max, Ordering::Release);
        semaphore.add_permits(diff);
        tracing::info!(
            added = diff,
            new_max,
            "max_concurrent_tasks expanded via add_permits"
        );
        self.notify_capacity();
        true
    }

    /// Prefetch 批量大小：当前并发上限钳制到 `[prefetch_min, prefetch_max]`。
    ///
    /// 每轮 prefetch 现算（一次原子读）：扩容后批量随之提高，不会被启动时的
    /// 旧上限限制首轮吞吐。`prefetch_max` 构造时已归一化为 >= `prefetch_min`。
    fn prefetch_batch_size(&self) -> usize {
        self.max_concurrent_tasks
            .load(std::sync::atomic::Ordering::Acquire)
            .clamp(self.prefetch_min, self.prefetch_max)
    }

    /// 测试专用：覆盖单任务超时（生产走 `WorkerConfig::default_task_timeout`）。
    #[cfg(test)]
    pub fn with_task_timeout(mut self, timeout: Duration) -> Self {
        self.task_timeout = timeout;
        self
    }

    /// 测试专用：覆盖 drain 超时（生产走 `WorkerConfig::drain_timeout`）。
    #[cfg(test)]
    pub fn with_drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain_timeout = timeout;
        self
    }

    pub(crate) fn with_actor_system(mut self, system: Arc<ActorSystem>) -> Self {
        self.actor_system = Some(system);
        self
    }

    pub(crate) fn with_workflow_actor_id(mut self, id: crate::common::ActorId) -> Self {
        self.workflow_actor_id = Some(id);
        self
    }

    pub(crate) fn with_dag_gossip_actor_id(mut self, id: crate::common::ActorId) -> Self {
        self.dag_gossip_actor_id = Some(id);
        self
    }

    /// 返回 failover 管理器句柄（`peers()` 数据源）。
    pub fn failover_manager(&self) -> Option<Arc<crate::runtime::workflow::FailoverManager>> {
        self.failover.clone()
    }

    /// 开关本地编排回灌桥：仅 Rust 嵌入（无 Python 事件泵）开启。
    /// 详见 [`crate::runtime::builder::RuntimeBuilder::with_orchestrator_ingest`]。
    pub fn with_orchestrator_ingest(mut self, enabled: bool) -> Self {
        self.orchestrator_ingest = enabled;
        self
    }

    /// 注入自定义远端路由策略。未注入时使用内置
    /// [`crate::runtime::workflow::DefaultRoutePolicy`]（心跳新鲜度过滤 + 槽位比较）。
    pub fn with_route_policy(
        mut self,
        policy: Arc<dyn crate::runtime::workflow::RoutePolicy>,
    ) -> Self {
        self.route_policy = policy;
        self
    }

    /// 设置节点拓扑角色；由 `RuntimeBuilder` 在构造期根据 `config.worker.role` 调用。
    pub fn with_role(mut self, role: crate::common::NodeRole) -> Self {
        self.role = role;
        self
    }

    /// 注入本地节点标签。放置求值据此回答任务 `where` 里的 `n.<标签键>`。
    pub fn with_local_labels(self, labels: std::collections::BTreeMap<String, String>) -> Self {
        *self.local_labels.write() = labels;
        self
    }

    /// 应用运行时节点状态更新。
    ///
    /// 标签整表覆盖（超限返回配置错误，不静默丢弃）；配额容量整表覆盖
    /// （在用量按差值保留）；draining 为可逆软停。
    pub fn apply_node_state(&self, update: &crate::common::NodeStateUpdate) -> Result<()> {
        if let Some(labels) = &update.labels {
            if !crate::common::model::node_labels_within_limit(labels) {
                return Err(crate::common::ActantError::Config(format!(
                    "node labels exceed {} bytes",
                    crate::common::model::NODE_LABELS_MAX_BYTES
                )));
            }
            *self.local_labels.write() = labels.clone();
        }
        if let Some(quotas) = &update.quotas {
            self.quota_tracker.set_capacities(quotas.clone());
        }
        if let Some(draining) = update.draining {
            self.draining
                .store(draining, std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }

    pub(crate) fn with_failover_manager(
        mut self,
        manager: Arc<crate::runtime::workflow::FailoverManager>,
    ) -> Self {
        self.failover = Some(manager);
        self
    }

    pub fn with_capacity_callback(mut self, cb: Arc<dyn Fn(u32, u32) + Send + Sync>) -> Self {
        self.capacity_callback = Some(cb);
        self
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// 等待全部在途任务完成（领满并发槽位信号量），受 `drain_timeout` 钳制。
    ///
    /// 排空的公共前置：busy Worker 关闭时必须等在途任务结束再宣告
    /// `WorkerDrained`——不等就宣告会让 failover 侧提前认定节点清空并触发
    /// 工作流接管，与仍在执行的任务形成重复执行窗口。
    async fn wait_running_tasks_drain(&self) {
        let running = self.running_task_count();
        tracing::info!(
            running_tasks = running,
            drain_timeout_ms = self.drain_timeout.as_millis(),
            "worker entering drain mode, waiting for running tasks"
        );
        let drain_result = tokio::time::timeout(self.drain_timeout, async {
            // max_concurrent_tasks 理论上为 usize，semaphore::acquire_many
            // 接收 u32。实际值受 CPU 核数限制不会溢出，但显式截断
            // 比 `as u32` 静默截断更安全——溢出时取 u32::MAX 仍能
            // 正确 drain（等待所有 permit）。
            match self.slots.as_ref() {
                WorkerSlots::Global(semaphore) => {
                    let max = u32::try_from(
                        self.max_concurrent_tasks
                            .load(std::sync::atomic::Ordering::Acquire),
                    )
                    .unwrap_or(u32::MAX);
                    let permit = semaphore.acquire_many(max).await;
                    drop(permit);
                }
                // 逐池领满各自容量：与全局领满语义一致，等所有在途任务归还票据。
                WorkerSlots::PerPool {
                    layout, semaphores, ..
                } => {
                    for (name, capacity) in layout.capacities() {
                        let Some(semaphore) = semaphores.get(name) else {
                            continue;
                        };
                        let permits = u32::try_from(*capacity).unwrap_or(u32::MAX);
                        let permit = semaphore.acquire_many(permits).await;
                        drop(permit);
                    }
                }
            }
        })
        .await;
        if drain_result.is_err() {
            tracing::warn!("drain timeout exceeded, forcing shutdown");
        } else {
            tracing::info!("all running tasks completed, shutting down");
        }
    }

    /// 排空收尾的唯一实现：关闭 scheduler、丢弃排队/inflight 任务（逐个补发
    /// Cancelled 终态通知 origin）、发布 `WorkerDrained`、置 `Stopped`。
    ///
    /// drain 的两条触发路径（loop-top 状态检查 / cancel 监视分支）共用本方法，
    /// 保证 busy 与 idle Worker 的关闭语义一致。
    async fn drain_finalize(
        &self,
        network: &dyn crate::runtime::network::Transport,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
        inflight: &mut std::collections::VecDeque<TaskDefinition>,
    ) {
        // 关闭 scheduler，使新 task 无法入队。
        self.scheduler.close();
        let ctx = DrainNotifyCtx {
            node_id: &self.node_id,
            network,
            result_feed: &self.result_feed,
            pending_results: pending_tx,
            signing_key: &self.signing_key,
        };
        // 排空剩余排队 task — 由于 scheduler 已关闭，新入队会被拒绝，
        // 已排队任务直接丢弃。每个被丢弃任务必须发布 Cancelled 完成事件：
        // 排队任务不会被执行，若不通知 origin，远端提交方会永久等待结果。
        //
        // 整个回传循环受 drain 剩余预算钳制：逐任务直连回传 origin 慢/失联时
        // 无上界会让 Stopped 置位遥遥无期（Runtime::shutdown 等它）。超时后
        // 残余任务放弃回传，交由 origin 的失联接管/租约重投兜底（与
        // pending-result 超限后的语义一致）。
        let drain_deadline = tokio::time::Instant::now() + self.drain_timeout;
        let mut notified = 0usize;
        let mut dropped_unnotified = 0usize;
        while let Some(dropped) = self.try_dequeue_drain().await {
            // 任务已离开队列、不会再被派发：跟踪表必须同步清理，否则
            // 延后 / 弹跳跟踪会随 drain 批次泄漏，且同 id
            // 的新任务会被误判为早已 starvation。
            self.clear_task_tracking(dropped.id.as_str());
            if tokio::time::Instant::now() >= drain_deadline {
                dropped_unnotified += 1;
                continue;
            }
            publish_drained_task_cancellation(dropped, &ctx).await;
            notified += 1;
        }
        // inflight 中已 prefetch 但未 dispatch 的任务同样被丢弃，逐个通知。
        for dropped in inflight.drain(..) {
            self.clear_task_tracking(dropped.id.as_str());
            if tokio::time::Instant::now() >= drain_deadline {
                dropped_unnotified += 1;
                continue;
            }
            publish_drained_task_cancellation(dropped, &ctx).await;
            notified += 1;
        }
        if dropped_unnotified > 0 {
            tracing::warn!(
                node = %self.node_id.as_str(),
                dropped_unnotified,
                notified,
                "drain deadline exceeded; residual drained tasks are left to origin's lease re-dispatch instead of direct cancellation notices"
            );
        }
        self.publish_lifecycle(TapEvent::WorkerDrained {
            node_id: self.node_id.clone(),
        });
        self.mark_stopped();
    }

    /// drain 的统一收尾序列：等在途任务 → 排空队列 → 唤醒子任务退出。
    ///
    /// loop-top 状态检查与 cancel 监视分支共用，保证 busy 与 idle Worker 的
    /// 关闭路径只维护一份顺序。
    async fn finish_drain(
        &self,
        network: &dyn crate::runtime::network::Transport,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
        inflight: &mut std::collections::VecDeque<TaskDefinition>,
    ) -> Result<()> {
        self.wait_running_tasks_drain().await;
        self.drain_finalize(network, pending_tx, inflight).await;
        // 通知子任务（network event loop、retry loop）退出，否则
        // `rt.shutdown_timeout` 会等待完整超时。send 失败仅当所有 receiver
        // 已 drop（子任务已退出），无需处理。
        let _ = self.cancel.send(true);
        Ok(())
    }

    /// drain/关闭路径的出队。
    async fn try_dequeue_drain(&self) -> Option<TaskDefinition> {
        match self.scheduler.try_dequeue().await {
            Ok(task) => task,
            Err(e) => {
                tracing::error!(error = %e, "scheduler try_dequeue failed during drain");
                None
            }
        }
    }

    /// 返回 scheduler 的 `Arc` 克隆，供其他子系统（如 FailoverManager）共享调度入口。
    pub fn scheduler_clone(&self) -> Arc<dyn Scheduler> {
        self.scheduler.clone()
    }

    /// 返回 task dispatcher 的 Arc 克隆，供外部注册 handler。
    pub fn task_dispatcher(&self) -> &Arc<dyn TaskDispatcher> {
        &self.task_dispatcher
    }

    /// 取消任务：运行中则置位其 `cancel_flag`；尚未进入执行则登记「派发前取消」。
    ///
    /// 本地与远端两条取消路径都必须双写（置 flag + 登记注册表），只置 flag 会让
    /// 未进执行的任务被静默漏掉；理由见 `docs/architecture/worker-model.md`
    /// 「取消模型」。
    ///
    /// 返回 `true` 表示存在运行中的任务且已置位取消标志；`false` 表示没有运行中
    /// 的任务（请求可能已登记待派发前拦截，也可能 task_id 不存在——worker 侧不
    /// 持有队列所有权，无法区分；登记条目由 TTL 清理循环兜底）。
    /// 请求取消任务；`force_after_ms > 0` 时把强制清理宽限一并下发到执行进程。
    pub fn cancel_task(&self, task_id: &str, force_after_ms: u32) -> bool {
        cancel::apply_cancel_request(
            &self.cancel_flags,
            &self.cancelled_tasks,
            task_id,
            force_after_ms,
        )
    }

    /// 记录一次重入队弹跳；第 `MAX_REROUTE_BOUNCES + 1` 次（计数 > 上限）时
    /// 清除计数并返回 `true`。
    ///
    /// 返回 `true` 表示调用方应将任务转为 Failed（不再重入队）。
    fn record_reroute_bounce(&self, task_id: &str) -> bool {
        let mut tracked = self.defer_state.lock();
        let state = tracked.entry(task_id.to_string()).or_default();
        state.bounces += 1;
        let exceeded = state.bounces > MAX_REROUTE_BOUNCES;
        if exceeded {
            tracked.remove(task_id);
        }
        exceeded
    }

    /// 配额延后时释放路由目标：路由器选择的目标（`pinned_target=false`）在
    /// 本节点容量耗尽时不是提交方意图，清空后重新参与路由；`submit(target=...)`
    /// 的显式 pin 保持不变，由本地 starvation 语义兜底。
    fn release_routing_target_on_quota_defer(task: &mut TaskDefinition) {
        if !task.pinned_target {
            task.target_node = None;
            task.target_endpoint_addr = None;
        }
    }

    /// 清除任务的跟踪状态（终态出口 / 队列丢弃）。
    ///
    /// 条目以 task_id 为键且没有自动过期：遗留既泄漏内存，也会在 task_id
    /// 复用时把新任务误判为早已 starvation。
    fn clear_task_tracking(&self, task_id: &str) {
        self.defer_state.lock().remove(task_id);
    }

    /// 任务获得放置（本地执行 / 远端转发）时清空延后视图：饥饿起点与原因。
    ///
    /// 弹跳预算保留——它计的是"转发失败"次数，与本次放置成败无关。
    fn clear_defer_state(&self, task_id: &str) {
        let mut tracked = self.defer_state.lock();
        let Some(state) = tracked.get_mut(task_id) else {
            return;
        };
        state.since = None;
        state.reason = None;
        if state.is_idle() {
            tracked.remove(task_id);
        }
    }

    /// 转发成功 / 开始本地执行时清零弹跳预算，让后续失败重新从 1 计数。
    fn clear_reroute_state(&self, task_id: &str) {
        let mut tracked = self.defer_state.lock();
        let Some(state) = tracked.get_mut(task_id) else {
            return;
        };
        state.bounces = 0;
        if state.is_idle() {
            tracked.remove(task_id);
        }
    }

    /// 记录最近一次 `Defer` 的原因（诊断面，随每次延后覆盖）。
    ///
    /// 顺带写入饥饿起点（首次 Defer 时刻），因此只要能看到原因就能给出
    /// 已等时长；`starvation_timeout = 0` 时不判饥饿，但起点仍然有意义。
    fn record_defer_reason(&self, task_id: &str, reason: &str) {
        let mut tracked = self.defer_state.lock();
        let state = tracked.entry(task_id.to_string()).or_default();
        state.since.get_or_insert_with(Instant::now);
        state.reason = Some(reason.to_string());
    }

    /// 返回本节点上该任务最近一次 `Defer` 的原因（无在途延后时为 `None`）。
    ///
    /// 诊断面：`why_pending` 据此回答"为什么没在跑"。原因随每次 Defer 覆盖
    /// 更新，含候选级别的失败明细。只记录本节点 Worker 的延后。
    pub fn last_defer_reason(&self, task_id: &str) -> Option<String> {
        self.defer_state
            .lock()
            .get(task_id)
            .and_then(|state| state.reason.clone())
    }

    /// 本节点处于延后状态的全体任务，按已等时长从长到短排序。
    ///
    /// 诊断面：`Runtime.deferred_tasks()` 的数据源。与 [`Self::last_defer_reason`]
    /// 同源，区别是不需要预先知道 `task_id`——排查"谁在等、等什么、等了多久"
    /// 时先拿这张表。只覆盖本节点 Worker：被转发到对端后才延后的任务记在
    /// 对端账上。任务被放置（本地执行 / 转发）或到达终态后即从快照消失。
    pub fn deferred_tasks(&self) -> Vec<DeferredTask> {
        let now = Instant::now();
        let mut tasks: Vec<DeferredTask> = self
            .defer_state
            .lock()
            .iter()
            .filter_map(|(task_id, state)| {
                let reason = state.reason.as_ref()?;
                Some(DeferredTask {
                    task_id: task_id.clone(),
                    reason: reason.clone(),
                    waited_ms: u64::try_from(
                        state
                            .since
                            .map_or(Duration::ZERO, |since| now.saturating_duration_since(since))
                            .as_millis(),
                    )
                    .unwrap_or(u64::MAX),
                })
            })
            .collect();
        // 等最久的排前面：一眼看出谁最该处理。同毫秒按 id 定序，快照可复现。
        tasks.sort_by(|a, b| {
            b.waited_ms
                .cmp(&a.waited_ms)
                .then_with(|| a.task_id.cmp(&b.task_id))
        });
        tasks
    }

    /// 返回当前 Worker 状态。
    pub fn state(&self) -> WorkerState {
        *self.state.borrow()
    }

    /// 订阅 Worker 状态变化。
    ///
    /// Runtime shutdown 使用该 watch channel 等待 Worker 从 `Draining` 进入
    /// `Stopped`，避免在任务仍在投递结果时关闭网络。
    pub fn subscribe_state(&self) -> tokio::sync::watch::Receiver<WorkerState> {
        self.state.subscribe()
    }

    /// 批量上报本地 flow 任务的终态结果（Python 结果泵按批调用）。
    ///
    /// 整批终态经一次 `ON_TASK_RESULTS_BATCH` actor 调用结算：orchestrator 在
    /// 同一 journal 作用域内推进，事件合并成一次 `append_events`，`SyncMode::Sync`
    /// 下每批只付一次 fsync。返回与输入等长的裁决数组，顺序一一对应。
    ///
    /// `workflow_id` 为空的独立任务不参与编排裁决，对应位置返回
    /// [`TaskReportVerdict::NoAction`]；未绑定 `ActorSystem` 时整批返回无裁决
    /// ——编排是可选能力，缺失不应让任务本身失败。
    ///
    /// # Errors
    ///
    /// 结果编码失败或 actor 调用在传输级重试耗尽（actor 不可达）时返回错误，
    /// 由调用方记录并继续；单个条目的编排错误不影响同批其余结果。
    pub async fn report_task_results_batch(
        &self,
        results: Vec<(WorkflowId, TaskId, TaskOutcome, u32)>,
    ) -> Result<Vec<TaskReportVerdict>> {
        if results.is_empty() {
            return Ok(Vec::new());
        }
        let (Some(actor_system), Some(workflow_actor_id)) =
            (self.actor_system.as_ref(), self.workflow_actor_id.as_ref())
        else {
            tracing::debug!(
                count = results.len(),
                "report_task_results_batch: no workflow actor bound; skipping orchestration ingest"
            );
            return Ok(vec![TaskReportVerdict::NoAction; results.len()]);
        };
        let mut verdicts = vec![TaskReportVerdict::NoAction; results.len()];
        let mut indices = Vec::with_capacity(results.len());
        let mut eligible = Vec::with_capacity(results.len());
        for (index, (workflow_id, task_id, outcome, attempt)) in results.into_iter().enumerate() {
            if workflow_id.as_str().is_empty() {
                continue;
            }
            indices.push(index);
            eligible.push((workflow_id, task_id, outcome, attempt));
        }
        if eligible.is_empty() {
            return Ok(verdicts);
        }
        let raw = ingest_task_results_batch(actor_system, workflow_actor_id, &eligible).await?;
        for (index, verdict) in indices.into_iter().zip(raw) {
            verdicts[index] = self.apply_report_verdict(verdict);
        }
        Ok(verdicts)
    }

    /// 落实单条裁决的副作用（重试延迟入队 / 后继入队），并返回调用方裁决。
    fn apply_report_verdict(&self, verdict: Option<FailureOutcome>) -> TaskReportVerdict {
        let (task, delay_ms) = match verdict {
            // 裁决丢失（空载荷 / 解码失败）或 actor 确定性拒绝：不会再有
            // 结果帧，按无动作处理，句柄由既有事件路径兜底。
            None => return TaskReportVerdict::NoAction,
            Some(FailureOutcome::Retry(task, delay_ms)) => (*task, delay_ms),
            Some(FailureOutcome::Final) => return TaskReportVerdict::FinalFailure,
            // Ignored（迟到重复失败被忽略）：重试在途，真实终态会经后续
            // 结果帧到达，句柄保持等待。
            Some(FailureOutcome::Ignored) => return TaskReportVerdict::Ignored,
            // Superseded（本代已被放弃）：新代结果仍在途，句柄保持等待。
            Some(FailureOutcome::Superseded) => return TaskReportVerdict::Superseded,
            // Settled（淘汰守卫 / 取消入账 / 完成入账）：不会再有结果帧，
            // 句柄必须结算，否则已淘汰工作流的上报会让提交方永久等待。
            Some(FailureOutcome::Settled) => return TaskReportVerdict::NoAction,
            // 整图提交：后继在完成时就已存在，必须由本节点入队（flow 的
            // 增量图此处置空，不会重复派发）。
            Some(FailureOutcome::Successors(tasks)) => {
                let scheduler = self.scheduler.clone();
                let result_feed = self.result_feed.clone();
                self.tokio_handle.spawn(async move {
                    enqueue_with_retry(
                        scheduler,
                        tasks.into_iter().map(|b| *b).collect(),
                        Duration::ZERO,
                        "ready successor tasks (local result report)",
                        &result_feed,
                    )
                    .await;
                });
                return TaskReportVerdict::NoAction;
            }
        };
        let scheduler = self.scheduler.clone();
        let result_feed_for_reenqueue = self.result_feed.clone();
        // 延迟入队由独立 task 承担：调用方（Python 事件泵）不阻塞，句柄等待
        // 语义与旧 worker 层重试一致——重试耗尽前提交方见不到失败。
        //
        // 入队复用 `enqueue_with_retry`：调度器在 drain 或队列满时会拒绝入队，
        // 单次尝试失败即丢任务会让重试裁决凭空消失（句柄永久等待），与远端
        // 结果路径的 3 次退避重试也不一致。
        self.tokio_handle.spawn(async move {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            enqueue_with_retry(
                scheduler,
                vec![task],
                Duration::ZERO,
                "orchestrator-driven retry task (local result report)",
                &result_feed_for_reenqueue,
            )
            .await;
        });
        TaskReportVerdict::Retry { delay_ms }
    }

    /// 运行 Worker 主循环直到收到 shutdown 信号。
    ///
    /// 主循环负责远端取消清理、任务出队、并发槽位控制、本地执行、
    /// 远端转发和结果投递（topic 订阅由 build 期 [`Self::subscribe_topics`]
    /// fail-fast 完成）。该函数通常由 PyO3 `serve()` 或 runtime 后台任务调用。
    ///
    /// # Errors
    ///
    /// 当前实现会尽量把单任务错误转换为 task lifecycle 事件并继续运行；
    /// 只有主循环初始化或不可恢复的运行时错误才会返回 `Err`。
    pub async fn run(&self) -> Result<()> {
        self.notify_capacity();
        self.start_network_event_loop();
        self.start_cancelled_tasks_cleanup_loop();
        let pending_tx = delivery::start_pending_result_loop(
            self.network.clone(),
            self.cancel_rx.clone(),
            self.result_retry_base_delay,
            self.pending_result_channel_capacity,
        );
        // 获取 TaskEnqueued 唤醒信号的 Arc<Notify> 引用。
        // Notify 无队列、无丢弃：notify_waiters() 唤醒所有正在
        // .notified().await 的 Worker。ready 信号前获取确保：
        // serve() 返回后 Python submit() 触发的 notify 不会错过——
        // Worker 进入 run_task_execution_loop 后立即在 notify 上 await。
        let task_enqueued_notify = self.task_notify.clone();
        // 进入任务执行循环前发送就绪信号：``serve()`` 据此返回。
        // ``send_replace`` 写入持久状态，即使等待者晚于 ``run()`` 启动
        // 也能立即观察到 true。返回的旧值无意义（始终是 false）。
        let _ = self.ready.send_replace(true);
        let result = self
            .run_task_execution_loop(&pending_tx, &task_enqueued_notify)
            .await;
        result
    }

    /// 阻塞当前线程直到 Worker 进入任务执行循环（``run()`` 完成初始化）。
    ///
    /// 由 PyO3 ``serve()`` 在 tokio runtime 上 ``block_on`` 调用，
    /// 事件驱动：基于 ``watch`` channel 的状态变更，无轮询、无固定延迟。
    ///
    /// # Errors
    ///
    /// ``run()`` 在设置就绪标志前退出（守护循环无法启动）时返回
    /// [`ActantError::InvalidState`]：此时提交通道仍可接收，但没有任何任务
    /// 执行循环会消费它，调用方必须在启动点显式失败而不是假装就绪。
    pub async fn wait_for_ready(&self) -> Result<()> {
        let mut rx = self.ready.subscribe();
        if *rx.borrow() {
            return Ok(());
        }
        // `changed()` 返回 Err = sender 在就绪前被 drop（run() 未运行到设置标志）。
        rx.changed().await.map_err(|_| {
            ActantError::InvalidState(
                "worker exited before becoming ready; the task execution loop was never started"
                    .into(),
            )
        })
    }

    /// 诊断方法：检查 worker 是否已就绪（ready=true）。供 Rust 嵌入方轮询。
    pub fn is_ready(&self) -> bool {
        *self.ready.borrow()
    }

    /// 订阅本节点全部 P2P topic。
    ///
    /// 由 build 期调用并 fail-fast（与 failover 的 `subscribe_topics` 同一模式）：
    /// 任一 topic 订阅失败都会让本节点永久收不到对应控制面消息（状态同步、
    /// 远端取消），不应静默降级为 warn 后继续运行。
    ///
    /// # Errors
    ///
    /// 任一 topic 订阅失败时原样上抛，build 必须失败。
    pub async fn subscribe_topics(&self) -> Result<()> {
        let topics = [
            Topic::workflow_state_req(),
            Topic::workflow_state_resp(),
            Topic::from(crate::common::wire::constants::TOPIC_CANCEL),
        ];
        for topic in &topics {
            tracing::info!("subscribing to topic: {}", topic);
            self.network.subscribe(topic.as_str()).await?;
        }
        tracing::info!("subscribe_topics completed");
        Ok(())
    }

    fn start_network_event_loop(&self) {
        let router = NetworkEventRouter::new(NetworkEventRouterConfig {
            result_feed: self.result_feed.clone(),
            scheduler: self.scheduler.clone(),
            actor_system: self.actor_system.clone(),
            workflow_actor_id: self.workflow_actor_id.clone(),
            dag_gossip_actor_id: self.dag_gossip_actor_id.clone(),
            failover: self.failover.clone(),
            cancel_flags: self.cancel_flags.clone(),
            cancelled_tasks: self.cancelled_tasks.clone(),
            signing_key: self.signing_key.clone(),
        });
        let network = self.network.clone();
        let mut event_cancel = self.cancel_rx.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = event_cancel.changed() => {
                        tracing::info!("worker event loop shutting down");
                        break;
                    }
                    event = network.recv_event() => {
                        let Some(event) = event else {
                            // 通道关闭（Transport 已释放）：继续 recv 会立即重复返回
                            // None 形成忙等，直接退出事件循环。
                            tracing::info!(
                                "network event channel closed; stopping worker event loop"
                            );
                            break;
                        };
                        router.handle(event).await;
                    }
                }
            }
        });
    }

    fn start_cancelled_tasks_cleanup_loop(&self) {
        cancel::spawn_cancelled_tasks_cleanup_loop(
            &self.tokio_handle,
            self.cancelled_tasks.clone(),
            self.cancel_rx.clone(),
        );
    }

    /// 多池模式：从有空闲票据的池取一个任务，并同步领取该池票据。
    ///
    /// 只对有空闲票据的池出队，因此满载池不会阻塞其他池——这是跨池队头
    /// 阻塞的消除点。返回 `None` 表示当前没有池能立即派发。先消费 inflight
    /// （已出队未派发）再出队，保证任务不会在队列外堆积。
    async fn take_pooled_task(
        &self,
        layout: &PoolLayout,
        semaphores: &std::collections::BTreeMap<String, Arc<tokio::sync::Semaphore>>,
        inflight: &mut std::collections::VecDeque<TaskDefinition>,
        cursor: &mut usize,
    ) -> Option<(TaskDefinition, tokio::sync::OwnedSemaphorePermit)> {
        // 1) inflight：优先派发已出队任务。
        let ready = inflight.iter().position(|task| {
            layout
                .pool_for(task)
                .ok()
                .and_then(|pool| semaphores.get(pool))
                .is_some_and(|semaphore| semaphore.available_permits() > 0)
        });
        if let Some(position) = ready {
            if let Some(task) = inflight.remove(position) {
                let permit = layout
                    .pool_for(&task)
                    .ok()
                    .and_then(|pool| semaphores.get(pool))
                    .and_then(|semaphore| semaphore.clone().try_acquire_owned().ok());
                return match permit {
                    Some(permit) => Some((task, permit)),
                    None => {
                        // 票据在检查与领取之间消失（本循环是唯一领取方，
                        // 属防御分支）：放回队首等下一轮。
                        inflight.push_front(task);
                        None
                    }
                };
            }
        }

        // 2) 各 lane 轮询：从游标位置开始，取第一个既有空票据又有任务的池。
        // 用可克隆迭代器环绕一圈，避免每次取任务都收集一份池名列表。
        let count = layout.len();
        if count == 0 {
            return None;
        }
        let start = *cursor % count;
        let batch_limit = self.prefetch_batch_size();
        for (offset, name) in layout.names().cycle().skip(start).take(count).enumerate() {
            let index = (start + offset) % count;
            let Some(semaphore) = semaphores.get(name) else {
                continue;
            };
            if semaphore.available_permits() == 0 {
                continue;
            }
            let batch = match self
                .scheduler
                .dequeue_batch_for_pool(name, batch_limit)
                .await
            {
                Ok(batch) => batch,
                Err(e) => {
                    tracing::error!(
                        pool = name,
                        error = %e,
                        "scheduler dequeue_batch_for_pool failed; skipping pool this round"
                    );
                    continue;
                }
            };
            let mut batch = batch.into_iter();
            let Some(first) = batch.next() else {
                continue;
            };
            inflight.extend(batch);
            match semaphore.clone().try_acquire_owned() {
                Ok(permit) => {
                    *cursor = (index + 1) % count;
                    return Some((first, permit));
                }
                Err(_) => {
                    inflight.push_front(first);
                    continue;
                }
            }
        }
        None
    }

    async fn run_task_execution_loop(
        &self,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
        task_enqueued_notify: &Arc<tokio::sync::Notify>,
    ) -> Result<()> {
        let node_id = self.node_id.clone();
        let network = self.network.clone();
        let task_dispatcher = self.task_dispatcher.clone();
        let slots = self.slots.clone();
        let slot_notify = self.slot_notify.clone();
        let result_feed = self.result_feed.clone();
        let task_timeout = self.task_timeout;
        let mut task_cancel = self.cancel_rx.clone();
        let state_sender = self.state.clone();
        let cancel_flags = self.cancel_flags.clone();
        let cancelled_tasks = self.cancelled_tasks.clone();

        // 本地 inflight 队列：prefetch 拉取的任务暂存于此，主循环从中取任务 dispatch。
        // 当队列为空时触发下一次 prefetch。这使 dequeue 与 dispatch 解耦：
        // dispatch 一个任务的同时，下一批任务已在 inflight 中等待。
        let mut inflight: std::collections::VecDeque<TaskDefinition> =
            std::collections::VecDeque::with_capacity(self.prefetch_min);

        // 多池模式的 lane 轮询游标：成功取任务后从下一个池开始，保证公平。
        let mut pool_cursor: usize = 0;

        // 循环外复用同一 Receiver：`Sender::subscribe()` 每次都会分配并登记
        // 订阅者，放在每任务路径上属无谓开销。`borrow()` 读取的是当前值，
        // 与每轮新建 Receiver 语义一致。
        let state_rx = self.state.subscribe();

        // 租约扫描的时间门控：检查点仍在循环顶部（有 inflight 持续派发时也
        // 按期检查），但扫描本身至多每 STANDALONE_LEASE_CHECK_INTERVAL 执行
        // 一次——高派发速率下 `take_expired_standalone` 的全量遍历不再是
        // 每任务一次的 O(N)。
        let mut last_lease_scan: Option<std::time::Instant> = None;

        loop {
            if *state_rx.borrow() == WorkerState::Draining {
                // 与 cancel 监视分支同一语义：先等在途任务结束（不等就宣告
                // WorkerDrained 会让 failover 侧提前接管，形成重复执行窗口），
                // 再统一收尾。主循环处于迭代中（在途任务非空）时也会走到这里。
                return self
                    .finish_drain(network.as_ref(), pending_tx, &mut inflight)
                    .await;
            }

            // 直提任务租约检查点：远端执行超时未回结果则重新入队。
            // 放在循环顶部，保证有 inflight 任务持续 dispatch 时也按期检查；
            // 扫描经时间门控限频（见 last_lease_scan）。
            let lease_scan_due =
                last_lease_scan.is_none_or(|t| t.elapsed() >= STANDALONE_LEASE_CHECK_INTERVAL);
            if lease_scan_due {
                self.expire_standalone_leases(&node_id, network.clone(), pending_tx)
                    .await;
                last_lease_scan = Some(std::time::Instant::now());
            }

            // 取下一个任务与本地执行票据。
            //
            // 单池：inflight 优先，空时批量 prefetch 并阻塞等待入队信号；
            // 多池：只从有空闲票据的池出队并同步领取该池票据——满载池不会
            // 阻塞其他池（跨池队头阻塞的消除点）。
            let mut lane_permit: Option<tokio::sync::OwnedSemaphorePermit> = None;
            let task_opt: Option<TaskDefinition> = match slots.as_ref() {
                WorkerSlots::Global(_) => {
                    if let Some(t) = inflight.pop_front() {
                        Some(t)
                    } else {
                        let prefetch_result = tokio::select! {
                            _ = task_cancel.changed() => {
                                // 与 shutdown()/drain() 同源：首次翻转发 Draining 事件。
                                self.mark_draining();
                                // 与 loop-top Draining 分支共用同一收尾（等待 + 排空 +
                                // 宣告），busy 与 idle Worker 的关闭语义一致。
                                return self
                                    .finish_drain(network.as_ref(), pending_tx, &mut inflight)
                                    .await;
                            }
                            batch = prefetch_tasks(
                                &self.scheduler,
                                task_enqueued_notify,
                                self.prefetch_batch_size(),
                            ) => Some(batch),
                            // 空闲时也要周期性回到循环顶部检查租约，避免等待新任务期间
                            // 让已转发任务的在途登记无限期滞留。
                            _ = tokio::time::sleep(STANDALONE_LEASE_CHECK_INTERVAL) => None,
                        };
                        let Some(mut batch) = prefetch_result else {
                            continue;
                        };
                        // prefetch_tasks 返回非空 batch（内部保证）。
                        // 第一个任务作为当前任务，剩余入 inflight 供后续循环快速取用。
                        let first = batch.remove(0);
                        if !batch.is_empty() {
                            inflight.extend(batch);
                        }
                        Some(first)
                    }
                }
                WorkerSlots::PerPool { layout, semaphores } => {
                    match self
                        .take_pooled_task(layout, semaphores, &mut inflight, &mut pool_cursor)
                        .await
                    {
                        Some((task, permit)) => {
                            lane_permit = Some(permit);
                            Some(task)
                        }
                        None => {
                            // 全部池满载或可派发 lane 为空：等待任一唤醒信号
                            // （票据释放 / 新任务入队 / 取消 / 租约 tick）。
                            tokio::select! {
                                _ = task_cancel.changed() => {
                                    self.mark_draining();
                                    return self
                                        .finish_drain(network.as_ref(), pending_tx, &mut inflight)
                                        .await;
                                }
                                _ = slot_notify.notified() => {}
                                _ = task_enqueued_notify.notified() => {}
                                _ = tokio::time::sleep(STANDALONE_LEASE_CHECK_INTERVAL) => {}
                            }
                            None
                        }
                    }
                }
            };
            let Some(task) = task_opt else {
                continue;
            };

            // 派发前复查 WorkerState：迭代期间进入 Draining 时不把手中任务派发
            // 出去（Draining 置位后仍派发会让任务在关闭路径外执行）。任务塞回
            // inflight，由 loop-top 的 drain_finalize 统一补发 Cancelled。
            if *state_rx.borrow() == WorkerState::Draining {
                inflight.push_front(task);
                continue;
            }

            // 租约所有权闸：已让位给对端的工作流不得再派发手中任务（排队中的
            // 已由 `remove_workflow_tasks` 撤销，这里兜住已出队/等槽位的部分）。
            // 不结算、只丢弃，理由与指标见 `docs/architecture/failover.md`「让位」。
            if let (Some(failover), Some(workflow_id)) =
                (self.failover.as_ref(), task.workflow_id.as_ref())
            {
                if !failover.dispatch_permitted(workflow_id) {
                    crate::metrics::inc_task_relinquished();
                    tracing::info!(
                        task_id = %task.id.as_str(),
                        workflow = %workflow_id.as_str(),
                        "dropping task: workflow lease is held by another node"
                    );
                    self.clear_task_tracking(task.id.as_str());
                    continue;
                }
            }
            let mut task = match self
                .apply_placement(task, &node_id, &network, &result_feed, pending_tx)
                .await
            {
                PlacementStep::Proceed(task) => *task,
                PlacementStep::Handled => continue,
            };

            if cancelled_tasks.lock().contains_key(task.id.as_str()) {
                tracing::info!(
                    task_id = %task.id.as_str(),
                    "skipping cancelled task before execution"
                );
                // 记录 cancel latency：从取消注册到任务被拦截（未执行）的耗时。
                {
                    let registry = cancelled_tasks.lock();
                    if let Some(ts) = registry.get(task.id.as_str()) {
                        let latency_ms = ts.elapsed().as_millis() as u64;
                        crate::metrics::observe_cancel_latency_ms(latency_ms);
                    }
                }
                let completion = terminal_cancelled(&task);
                // 走统一完成投递：远端 origin 直连回传 Cancelled，本地任务
                // 发布 `TaskLifecycleEvent::Terminal`（Cancelled），避免远端提交方永久等待。
                publish_task_completion(
                    completion,
                    &task,
                    &node_id,
                    network.as_ref(),
                    &result_feed,
                    pending_tx,
                    &self.signing_key,
                )
                .await;
                // 只有真正摘除条目的一方才递减 gauge：TTL 清理循环可能已在此
                // 期间移除该条目并减过一次，无条件递减会把仪表打成负数。
                if cancelled_tasks.lock().remove(task.id.as_str()).is_some() {
                    crate::metrics::dec_cancelled_tasks_pending();
                }
                self.clear_task_tracking(task.id.as_str());
                continue;
            }

            if let Some(target) = task.target_node.clone() {
                if target != node_id {
                    if task.workflow_id.is_none() {
                        // 直提任务：租约从转发时刻起算（非 0 截止时刻）。远端不
                        // 解释该字段，到期由 origin 的租约检查点负责重投。
                        task.lease_deadline_ms = self.standalone_lease_deadline(&task);
                    }
                    match self.forward_remote_task(&task, &target).await {
                        Ok(()) => {
                            crate::metrics::inc_task_forward_succeeded();
                            // 转发成功：清零弹跳预算，后续失败重新从 1 计。
                            self.clear_reroute_state(task.id.as_str());
                            // 登记"已转发、结果未回"。若目标节点失联，
                            // failover 据此终结该任务，避免提交方永久挂起。
                            if let Some(failover) = self.failover.as_ref() {
                                failover.record_outbound(
                                    &task,
                                    &target,
                                    task.target_endpoint_addr.as_deref(),
                                );
                            }
                            continue;
                        }
                        Err(e) => {
                            crate::metrics::inc_task_forward_failed();
                            crate::metrics::inc_task_forward_reroute();
                            tracing::warn!(
                                "forward task {} to node {} failed ({}), re-enqueueing for re-routing",
                                task.id.as_str(),
                                target.as_str(),
                                e
                            );
                            // 弹跳上限：目标节点持续不可用（转发被拒/网络失败）时
                            // 任务会无限重入队。超过 MAX_REROUTE_BOUNCES 次后转
                            // Failed 并走既有完成投递路径，通知 origin 终止等待。
                            if self.record_reroute_bounce(task.id.as_str()) {
                                crate::metrics::inc_tasks_failed();
                                let completion = terminal_failed(
                                    &task,
                                    format_error_kind(
                                        "network",
                                        &format!(
                                            "task forwarding failed after {} reroute attempts, last error: {}",
                                            MAX_REROUTE_BOUNCES, e
                                        ),
                                    ),
                                );
                                self.publish_terminal(
                                    completion, &task, &node_id, &network, pending_tx,
                                )
                                .await;
                                continue;
                            }
                            // 退避由独立 spawn 触发：延迟 remote_fallback_delay 后
                            // 再 enqueue，主循环不阻塞，可继续处理其他任务。
                            // target_node 已清空，重新入队后由路由器选择新目标。
                            let mut rerouted = task;
                            rerouted.target_node = None;
                            let ctx = self.reenqueue_ctx(&node_id, &network, pending_tx);
                            tokio::spawn(reenqueue_after_delay(
                                self.scheduler.clone(),
                                rerouted,
                                self.remote_fallback_delay,
                                ctx,
                                "task re-route",
                            ));
                            continue;
                        }
                    }
                }
            }

            if self
                .max_concurrent_tasks
                .load(std::sync::atomic::Ordering::Acquire)
                == 0
                && task.target_node.is_none()
            {
                crate::metrics::inc_task_forward_fallback_local();
                tracing::debug!(
                    "submit-only node cannot execute task {} locally, re-enqueueing for re-routing",
                    task.id.as_str()
                );
                // 弹跳上限：submit-only 节点在无远端可用时任务会无限重入队，
                // 处理方式与转发失败路径一致，超过上限转 Failed。
                if self.record_reroute_bounce(task.id.as_str()) {
                    crate::metrics::inc_tasks_failed();
                    let completion = terminal_failed(
                        &task,
                        format_error_kind(
                            "network",
                            &format!(
                                "no local capacity and no remote peer available after {} reroute attempts",
                                MAX_REROUTE_BOUNCES
                            ),
                        ),
                    );
                    self.publish_terminal(completion, &task, &node_id, &network, pending_tx)
                        .await;
                    continue;
                }
                // 同上：退避由独立 spawn 触发，延迟 enqueue 避免主循环阻塞。
                let ctx = self.reenqueue_ctx(&node_id, &network, pending_tx);
                tokio::spawn(reenqueue_after_delay(
                    self.scheduler.clone(),
                    task,
                    self.remote_fallback_delay,
                    ctx,
                    "submit-only task",
                ));
                continue;
            }

            // 任务被接受本地执行：清零弹跳预算。
            self.clear_reroute_state(task.id.as_str());

            let result_feed = result_feed.clone();
            let network = network.clone();
            let pending_results = pending_tx.clone();

            // 并发槽位等待必须在 cancel 监视下：满载且在途任务全部卡死时，
            // 无监视的 acquire 会让主循环无限期阻塞、永不回到 drain 检查
            // （最终只能靠 Runtime::shutdown 的 stop_timeout 强制收尾）。
            // 取消时把手中任务塞回 inflight，loop-top 的 drain_finalize 统一收尾。
            //
            // 多池模式在出队时已领取该池票据（lane_permit），这里直接复用；
            // 单池模式沿用全局信号量阻塞等待。
            let permit = match lane_permit.take() {
                Some(permit) => permit,
                None => {
                    let semaphore = match slots.as_ref() {
                        WorkerSlots::Global(semaphore) => semaphore.clone(),
                        // 多池路径必然携带票据；缺失说明取任务与领取票据脱节。
                        WorkerSlots::PerPool { .. } => {
                            return Err(ActantError::Internal(
                                "pooled worker dequeued a task without an execution slot".into(),
                            ));
                        }
                    };
                    tokio::select! {
                        permit = semaphore.acquire_owned() => {
                            permit.map_err(|_| ActantError::Internal("semaphore closed".into()))?
                        }
                        _ = task_cancel.changed() => {
                            self.mark_draining();
                            inflight.push_front(task);
                            continue;
                        }
                    }
                }
            };

            // permit 后补复查：acquire 等待期间进入 Draining 时任务不得再被
            // spawn（dispatcher 可能已 shutdown，dispatch 会以 Failed 而非
            // Cancelled 结算——spurious 失败会触发 origin 侧无谓的重试裁决）。
            // 任务塞回 inflight，由 loop-top 的 drain_finalize 统一补发 Cancelled。
            if *state_rx.borrow() == WorkerState::Draining {
                drop(permit);
                inflight.push_front(task);
                continue;
            }

            // 命名资源准入（分布式信号量，`needs` 多键）：在拿到并发槽位后、
            // 派发前原子扣减（all-or-nothing）。容量不足时归还槽位并延后重入队
            // ——needs 是"等待"而不是"失败"，与 where 无匹配的 Defer 语义一致；
            // starvation 超时后转 Failed。守卫随 spawn 闭包移动，在所有终态
            // 路径上 Drop 整表归还。
            // 任务级 `Placement.wait_timeout_ms` 覆盖 Worker 全局饥饿上限：
            // `None` 继承、`Some(0)` 不设上限、`Some(ms)` 本任务专用。
            let starve_timeout = self.starvation_timeout_for(&task);
            let quota_guard = match self.quota_tracker.try_acquire_claims(&task.placement.claim) {
                Ok(guard) => guard,
                Err(err) => {
                    crate::metrics::inc_task_deferred();
                    self.record_defer_reason(
                        task.id.as_str(),
                        &format!("no needs capacity for '{}'", err.key()),
                    );
                    tracing::debug!(
                        task_id = task.id.as_str(),
                        quota = err.key(),
                        "needs not satisfiable, deferring task"
                    );
                    if self.starvation_exceeded(task.id.as_str(), starve_timeout) {
                        self.settle_starved_task(
                            &task,
                            &node_id,
                            &network,
                            &result_feed,
                            pending_tx,
                            // 与路由臂同口径带 [actant:quota] 前缀：Python 侧
                            // 异常重建按前缀分派子类，且用户能看到饥饿时长。
                            format_error_kind(
                                "quota",
                                &format!(
                                    "no needs capacity for '{}' after {}ms",
                                    err.key(),
                                    starve_timeout.as_millis(),
                                ),
                            ),
                        )
                        .await;
                        drop(permit);
                        self.notify_capacity();
                        continue;
                    }
                    // 配额是节点级资源：路由器选择的目标（`pinned_target=false`）
                    // 在本节点容量耗尽时不是提交方意图，必须清空以重新参与路由。
                    // 否则任务会一直钉在本节点轮询直到 starvation 失败，即使其他
                    // 节点有空闲容量。`submit(target=...)` 的显式 pin 保持不变，由本地
                    // starvation 语义兜底。
                    let mut retry_task = task;
                    Self::release_routing_target_on_quota_defer(&mut retry_task);
                    let tracker = self.quota_tracker.clone();
                    let scheduler = self.scheduler.clone();
                    let delay = self.remote_fallback_delay;
                    let ctx = self.reenqueue_ctx(&node_id, &network, pending_tx);
                    tokio::spawn(async move {
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = tracker.wait_for_release() => {}
                        }
                        reenqueue_with_retry(scheduler, retry_task, &ctx, "quota-deferred task")
                            .await;
                    });
                    drop(permit);
                    self.notify_capacity();
                    continue;
                }
            };
            self.clear_defer_state(task.id.as_str());

            let cancel_flags = cancel_flags.clone();

            self.notify_capacity();

            let node_id_for_spawn = node_id.clone();
            let task_name = task.name.clone();
            // 崩溃故障转移分支会用原 task 重入队；dispatcher 按引用读取 payload，
            // 不取得所有权，因此 task 在派发后仍然完整，无需预先复制或 take。
            let crash_failover_max = self.crash_failover_max_attempts;
            let dispatcher = task_dispatcher.clone();
            let dispatch_start_ms = crate::common::epoch_millis();
            let capacity_cb = self.capacity_callback.clone();
            let max_concurrent = self
                .max_concurrent_tasks
                .load(std::sync::atomic::Ordering::Acquire);
            let slots_for_cb = slots.clone();
            let slot_notify_for_spawn = slot_notify.clone();
            crate::metrics::inc_running_tasks();

            // 崩溃故障转移用捕获：scheduler（重入队）、崩溃重路由上限与延迟。
            let scheduler_for_failover = self.scheduler.clone();
            // 本地编排回灌桥：仅当开关开启且绑定了 workflow actor。
            // 缺省关闭——Python 绑定层的事件泵承担同职责，双重回灌会产生
            // 重试裁决竞态。
            let orchestrator_bridge = if self.orchestrator_ingest {
                match (self.actor_system.clone(), self.workflow_actor_id.clone()) {
                    (Some(actor_system), Some(workflow_actor_id)) => Some(OrchestratorBridge {
                        result_feed: self.result_feed.clone(),
                        actor_system,
                        workflow_actor_id,
                        scheduler: self.scheduler.clone(),
                        network: self.network.clone(),
                    }),
                    _ => None,
                }
            } else {
                None
            };
            let failover_delay = self.remote_fallback_delay;
            // TaskStarted 进 correctness 通道：与终态同一条 FIFO，Python 结果泵
            // 据此置 running 并发布 started 生命周期事件。
            {
                let wf_id = workflow_id_or_empty(&task);
                self.result_feed.send(TaskLifecycleEvent::TaskStarted {
                    workflow_id: wf_id,
                    task_id: task.id.clone(),
                    task_name: task.name.clone(),
                    attempt: task.attempt,
                });
            }

            // 本地派发状态推进（Running）。必须是同步 `call`，
            // 理由与漏做迁移的后果见 `docs/architecture/worker-model.md`
            // 「本地派发的状态迁移」。
            if let Some(running_wf) = task.workflow_id.clone() {
                if let (Some(system), Some(actor_id)) =
                    (self.actor_system.clone(), self.workflow_actor_id.clone())
                {
                    match encode(&(running_wf, task.id.clone())) {
                        Ok(running_payload) => {
                            match system
                                .call(
                                    &actor_id,
                                    crate::runtime::workflow::workflow_methods::MARK_TASK_RUNNING,
                                    running_payload,
                                )
                                .await
                            {
                                Ok(result) => {
                                    if let Some(err) = result.error {
                                        // 工作流已终态 / 已被淘汰时拒绝推进属正常，
                                        // 不影响任务本身的执行。
                                        tracing::debug!(
                                            task_id = ?task.id,
                                            error = %err,
                                            "workflow actor declined running transition"
                                        );
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        task_id = ?task.id,
                                        error = %e,
                                        "failed to mark task running in workflow actor"
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                task_id = ?task.id,
                                error = %e,
                                "failed to encode task running report"
                            );
                        }
                    }
                }
            }

            // 派发通知。任务被本地接受执行时经 WorkflowActor 把节点状态迁到
            // Running（不追加 journal 事件）；fire-and-forget，失败仅告警。
            if let Some(dispatched_wf) = task.workflow_id.clone() {
                if let (Some(system), Some(actor_id)) =
                    (self.actor_system.clone(), self.workflow_actor_id.clone())
                {
                    match encode(&(dispatched_wf, task.id.clone())) {
                        Ok(payload) => {
                            let msg = crate::common::ActorMessage::new(
                                actor_id.clone(),
                                crate::runtime::workflow::workflow_methods::TASK_DISPATCHED
                                    .to_string(),
                                payload,
                            );
                            // 上限包裹：邮箱满时裸 send 会卡住 worker 主循环
                            // （无法 prefetch、不响应 drain），关停只能靠
                            // stop_timeout 强杀。超时丢弃的只是审计事件。
                            match tokio::time::timeout(
                                std::time::Duration::from_secs(30),
                                system.send(&actor_id, msg),
                            )
                            .await
                            {
                                Ok(Err(send_err)) => {
                                    tracing::warn!(
                                        task_id = ?task.id,
                                        error = %send_err,
                                        "failed to report task dispatch to workflow actor"
                                    );
                                }
                                Ok(Ok(())) => {}
                                Err(_) => {
                                    tracing::warn!(
                                        task_id = ?task.id,
                                        "task dispatch report timed out (mailbox saturated); dropped"
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                task_id = ?task.id,
                                error = %e,
                                "failed to encode task dispatch report"
                            );
                        }
                    }
                }
            }

            if task.enqueued_at_ms > 0 {
                let latency = dispatch_start_ms.saturating_sub(task.enqueued_at_ms);
                crate::metrics::observe_scheduling_latency_ms(latency);
                tracing::trace!(task = ?task.id, latency_ms = latency, "scheduling latency");
            }

            let cancelled_tasks_for_spawn = cancelled_tasks.clone();

            // 预注册 cancel_flag，消除 cancel_task 与 spawn 闭包内注册之间的竞态窗口。
            // cancel_flag 预注册到主循环：消除「主循环检查通过 → 闭包内注册」之间存在的
            // 窗口：cancel_task 查 cancel_flags 返回 false，取消请求丢失，任务继续执行
            // 直到自身超时或正常完成。预注册后 cancel_task 立即生效；若 permit 等待
            // 期间任务被取消，spawn 闭包开始后会检测到并直接走取消完成流程。
            let cancel_flag = new_cancel_flag();
            cancel_flags
                .lock()
                .insert(task.id.to_string(), cancel_flag.clone());

            // 采纳窗口期到达的本地取消：主循环的「派发前取消」检查（见上方
            // `cancelled_tasks` 短路块）发生在取出任务之初，而 cancel_flag 直到
            // 此处才注册。落在两者之间的取消既碰不到检查、也找不到 flag——
            // `Worker::cancel_task` 会把请求登记到 `cancelled_tasks`，此处补一次
            // 采纳：置位刚注册的 flag，spawn 闭包起始处的检查随即走取消完成流程。
            if cancelled_tasks.lock().remove(task.id.as_str()).is_some() {
                cancel_flag.request(0);
                crate::metrics::dec_cancelled_tasks_pending();
                tracing::info!(
                    task_id = %task.id.as_str(),
                    "adopted pre-dispatch cancellation registered during dispatch window"
                );
            }

            let reenqueue_state = state_sender.subscribe();
            // 崩溃故障转移分支在 spawn 闭包内构造 ReenqueueCtx：跟踪表克隆
            // 预先捕获（闭包要求 'static，`self` 引用不能进入闭包）。
            let defer_state_for_reenqueue = self.defer_state.clone();
            let signing_key_for_reenqueue = self.signing_key.clone();
            tokio::spawn(async move {
                let _permit = permit;
                // 配额守卫随任务生命周期存在，闭包内任意 return 都会在 Drop 归还。
                let _quota_guard = quota_guard;
                tracing::debug!(task = ?task.id, name = %task_name, "task executing");

                // Rust Worker 超时：timeout_ms 由 Python @task 装饰器传入。
                // 超时后设置 cancel_flag，dispatch handler 在协作检查点退出。
                // 超时结果为 TaskCompletion::Failed，Python 层映射为 ActantError。
                // `Some(0)` 视为未设置（与工作流 deadline 的 `0 = 无超时` 同一口径）：
                // 否则 dispatcher 的 sleep(0) 立即到期，任务被秒杀。
                let effective_timeout = task
                    .timeout_ms
                    .filter(|ms| *ms > 0)
                    .map(std::time::Duration::from_millis)
                    .unwrap_or(task_timeout);

                // cancel_flag 已在 spawn 前预注册到 cancel_flags，此处直接使用。
                // 任务完成后从注册表移除（无论成功/失败/取消）。
                let task_id_for_cleanup = task.id.clone();
                let cancel_flags_for_cleanup = cancel_flags.clone();
                let cancelled_tasks_for_cleanup = cancelled_tasks_for_spawn.clone();
                let cleanup = || {
                    let mut flags = cancel_flags_for_cleanup.lock();
                    flags.remove(task_id_for_cleanup.as_str());
                    // 与各派发前短路路径同一不变量：gauge == 注册表条目数。
                    // 任务执行期间仍可能有取消登记（远端广播 / 本地取消竞态），
                    // 静默摘除会让 cancelled_tasks_pending 永久偏高。
                    if cancelled_tasks_for_cleanup
                        .lock()
                        .remove(task_id_for_cleanup.as_str())
                        .is_some()
                    {
                        crate::metrics::dec_cancelled_tasks_pending();
                    }
                };
                // 所有派发收尾路径（派发前取消 / 崩溃重路由 / 正常完成）
                // 共用：归还槽位、清理跟踪表、按需归还运行中计数并广播容量。
                let finish_dispatch = |permit: tokio::sync::OwnedSemaphorePermit,
                                       dec_running: bool| {
                    drop(permit);
                    // 唤醒等待空闲票据的主循环（多池模式）。
                    slot_notify_for_spawn.notify_one();
                    cleanup();
                    if dec_running {
                        crate::metrics::dec_running_tasks();
                    }
                    if let Some(ref cb) = capacity_cb {
                        let (available, max) =
                            capacity_pair(slots_for_cb.available(), max_concurrent);
                        cb(available, max);
                    }
                };

                // 检查是否在 permit 等待期间被取消（预注册使 cancel_task 能立即生效）。
                if cancel_flag.is_cancelled() {
                    tracing::info!(task_id = ?task.id, "task cancelled before dispatch");
                    let completion = terminal_cancelled(&task);
                    settle_local_completion(
                        completion,
                        &task,
                        &node_id_for_spawn,
                        network.as_ref(),
                        &result_feed,
                        &pending_results,
                        orchestrator_bridge.as_ref(),
                        &signing_key_for_reenqueue,
                    )
                    .await;
                    // 派发前取消不经过 build_completion，需显式归还运行中计数。
                    finish_dispatch(_permit, true);
                    return;
                }

                tracing::debug!(task_id = ?task.id, "dispatching task");

                // 硬超时由 ProcessTaskDispatcher 内部执行：dispatch 以
                // `effective_timeout` 为硬上限，超时后立即强杀对应 worker 进程
                // 并回收并发槽位（kill_and_replace，不等待取消宽限），返回
                // `Err(ActantError::Timeout)`。Worker 侧不套内层 tokio 超时。
                // 用 catch_unwind 包裹 dispatcher future，避免 spawn 句柄被丢弃后
                // panic 让 workflow 永久挂起。panic 时降级为 TaskCompletion::Failed。
                use futures::future::FutureExt as _;
                let dispatched = std::panic::AssertUnwindSafe(dispatcher.dispatch(
                    &task,
                    cancel_flag.clone(),
                    effective_timeout,
                ))
                .catch_unwind();

                let dispatch_result = dispatched.await;

                // 崩溃故障转移：worker 进程崩溃（非逻辑失败、非硬超时）属于基础设施级失败，
                // 将任务清空 target_node 重新入队，由路由器重选本地或远端节点执行。
                // 受 `crash_failover_max_attempts` 上限约束，防止持久性崩溃无限重路由：
                // 仅在 `attempt + 1 < max` 时重路由（首次执行 attempt=0）；达到上限后
                // 才降级为 TaskCompletion::Failed，让 workflow 按正常失败路径推进。
                if is_worker_crash(&dispatch_result) && task.attempt + 1 < crash_failover_max {
                    crate::metrics::inc_task_forward_reroute();
                    tracing::warn!(
                        task_id = ?task.id,
                        next_attempt = task.attempt + 1,
                        max_attempts = crash_failover_max,
                        "worker crashed while executing task; re-enqueueing for crash failover"
                    );
                    // 崩溃路径不经过 build_completion，需显式归还运行中计数。
                    finish_dispatch(_permit, true);
                    // 退避由独立 spawn 触发，主循环不阻塞。target_node 已清空，
                    // 重新入队后由路由器选择新的执行节点（本地或远端）。
                    let mut rerouted = task;
                    rerouted.attempt += 1;
                    rerouted.target_node = None;
                    let ctx = ReenqueueCtx::new(
                        &node_id_for_spawn,
                        &network,
                        &result_feed,
                        &pending_results,
                        reenqueue_state.clone(),
                        &defer_state_for_reenqueue,
                        signing_key_for_reenqueue,
                    );
                    tokio::spawn(reenqueue_after_delay(
                        scheduler_for_failover.clone(),
                        rerouted,
                        failover_delay,
                        ctx,
                        "crashed task failover",
                    ));
                    return;
                }

                // 四层结果：Ok(Ok(TaskOutcome)) 任务结局 | Ok(Err(e)) 基础设施失败 |
                // Err(panic) dispatcher panic。内核按 TaskOutcome 直接定终态，
                // 不再依赖载荷首字节。
                let completion = build_completion_from_dispatch_result(
                    dispatch_result,
                    &task,
                    dispatch_start_ms,
                    effective_timeout,
                );

                settle_local_completion(
                    completion,
                    &task,
                    &node_id_for_spawn,
                    network.as_ref(),
                    &result_feed,
                    &pending_results,
                    orchestrator_bridge.as_ref(),
                    &signing_key_for_reenqueue,
                )
                .await;

                // 任务完成：归还槽位并从 cancel_flags 注册表移除。
                finish_dispatch(_permit, false);
            });
        }
    }

    /// 请求 Worker 进入 drain 并停止主循环。
    ///
    /// 除广播取消信号外，本方法**还会**关闭任务派发器
    /// （`TaskDispatcher::shutdown` 强杀空闲 worker 进程并回收子进程）。
    /// 它**不**等待在途任务完成——drain 与超时等待由
    /// [`crate::runtime::Runtime::shutdown`] 编排。
    ///
    /// 幂等：`Runtime::shutdown` 之后再次调用是 no-op（`free_workers` 已被取空）。
    /// 将状态置为 `Draining`，首次进入时发布 `WorkerDraining` 生命周期事件。
    ///
    /// 四处 Draining 翻转（`shutdown` / `drain` / 主循环 cancel 分支 /
    /// acquire-cancel 分支）共用：状态与事件必须同源——shutdown 路径只翻状态
    /// 不发事件时，Python 侧等待者会错过 draining（观察到 drained 而无
    /// draining，序列不完整）。`send_replace` 返回的旧值判定首次进入，重复
    /// 翻转幂等不重发。
    fn mark_draining(&self) -> WorkerState {
        let previous = self.state.send_replace(WorkerState::Draining);
        if previous != WorkerState::Draining {
            self.publish_lifecycle(TapEvent::WorkerDraining {
                node_id: self.node_id.clone(),
            });
        }
        previous
    }

    pub fn shutdown(&self) {
        self.mark_draining();
        if let Err(e) = self.cancel.send(true) {
            tracing::warn!("failed to send shutdown signal: {}", e);
        }
        // 关闭任务线程池并等待所有任务线程退出。
        // 确保在 Runtime 关闭前所有任务线程已退出，避免访问已释放的资源。
        self.task_dispatcher.shutdown();
    }

    /// 强制将 worker 状态设为 Stopped。
    ///
    /// 用于 `worker.run()` 异常退出后，确保 `Runtime::shutdown()` 中等待
    /// `WorkerState::Stopped` 不会超时。
    pub fn notify_stopped(&self) {
        self.mark_stopped();
    }

    /// 将状态置为 `Stopped`，首次进入时发布 `WorkerStopped`。
    ///
    /// 执行循环自然退出与 `notify_stopped` 兜底都可能到达此处，故以
    /// `send_replace` 返回的旧值判定是否为首次进入，避免重复发布生命周期事件。
    fn mark_stopped(&self) {
        let previous = self.state.send_replace(WorkerState::Stopped);
        if previous != WorkerState::Stopped {
            self.publish_lifecycle(TapEvent::WorkerStopped {
                node_id: self.node_id.clone(),
            });
        }
    }

    /// Publish a worker lifecycle event（观测 tap，可丢）。
    ///
    /// `publish` 是同步非阻塞的，可在任意线程（含 Python GIL 线程）直接调用。
    fn publish_lifecycle(&self, event: crate::runtime::events::TapEvent) {
        self.tap.publish_lifecycle(event);
    }

    pub fn running_task_count(&self) -> usize {
        self.max_concurrent_tasks
            .load(std::sync::atomic::Ordering::Acquire)
            .saturating_sub(self.slots.available())
    }

    pub fn max_concurrent_tasks(&self) -> usize {
        self.max_concurrent_tasks
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn notify_capacity(&self) {
        if let Some(ref cb) = self.capacity_callback {
            let (available, max) = capacity_pair(
                self.slots.available(),
                self.max_concurrent_tasks
                    .load(std::sync::atomic::Ordering::Acquire),
            );
            cb(available, max);
        }
    }

    /// 构造一次重入队上下文（统一的字段克隆入口）。
    fn reenqueue_ctx(
        &self,
        node_id: &NodeId,
        network: &Arc<dyn Transport>,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
    ) -> ReenqueueCtx {
        ReenqueueCtx::new(
            node_id,
            network,
            &self.result_feed,
            pending_tx,
            self.state.subscribe(),
            &self.defer_state,
            self.signing_key.clone(),
        )
    }

    /// 放置阶段：为任务定目标（本地 / 远端）并做执行节点准入。
    ///
    /// 非法放置声明直接结算为失败，不进入路由或延后。
    ///
    /// 任务已有归属时返回 `Proceed`（带着任务本体继续后续阶段）；延后重排或
    /// 已结算失败时返回 `Handled`，调用方结束本轮。这一段是放置功能的全部
    /// 决策逻辑，抽出来让执行循环只剩"取任务 → 阶段 → 副作用"的骨架。
    async fn apply_placement(
        &self,
        mut task: TaskDefinition,
        node_id: &NodeId,
        network: &Arc<dyn Transport>,
        result_feed: &TaskResultFeed,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
    ) -> PlacementStep {
        if task.target_node.is_none() {
            match self.route_task(&task, node_id) {
                crate::runtime::workflow::RouteDecision::Local => {
                    self.clear_defer_state(task.id.as_str());
                }
                crate::runtime::workflow::RouteDecision::Remote {
                    node_id: target_node,
                    endpoint_addr,
                } => {
                    self.clear_defer_state(task.id.as_str());
                    tracing::debug!(
                        task_id = %task.id.as_str(),
                        target_node = %target_node.as_str(),
                        "routing unrouted task to remote peer"
                    );
                    task.target_node = Some(target_node);
                    task.target_endpoint_addr = Some(endpoint_addr);
                }
                crate::runtime::workflow::RouteDecision::Defer { reason } => {
                    tracing::info!(
                        task_id = %task.id.as_str(),
                        reason = %reason,
                        "deferring task: no eligible node for placement requirements"
                    );
                    return self
                        .defer_placement(task, reason, node_id, network, result_feed, pending_tx)
                        .await;
                }
                crate::runtime::workflow::RouteDecision::Reject { reason } => {
                    // 非法放置声明是配置错误：重试只会重复失败，直接终结。
                    crate::metrics::inc_tasks_failed();
                    tracing::error!(
                        task_id = %task.id.as_str(),
                        reason = %reason,
                        "task rejected: invalid placement declaration"
                    );
                    let completion = terminal_failed(
                        &task,
                        format_error_kind("placement", &format!("invalid placement: {reason}")),
                    );
                    self.publish_terminal(completion, &task, node_id, network, pending_tx)
                        .await;
                    return PlacementStep::Handled;
                }
            }
        } else if task.target_node.as_ref() == Some(node_id) {
            // 执行节点放置准入：只复核 `where`（心跳快照可能过时——路由器
            // 据旧标签转发的任务在这里被拒）。`needs` 不在此检查：资源不足
            // 要落到配额扣减点，走"扣减失败 → 延后 → 归还时唤醒"路径。
            let require = crate::runtime::workflow::route::compiled_require(&task.placement);
            let rejection = self.with_local_placement_view(node_id, |view| {
                crate::runtime::workflow::route::PlacementCheck::new(&task.placement, &require)
                    .where_rejection(view)
            });
            match rejection {
                Ok(None) => {}
                Ok(Some(rejection)) => {
                    if task.pinned_target {
                        // submit(target=...) 的显式指定：改派会给出「跑在指定节点」
                        // 的错误保证，直接失败（fail-fast 语义不变）。
                        crate::metrics::inc_tasks_failed();
                        let completion = terminal_failed(
                            &task,
                            format_error_kind(
                                "routing",
                                &format!(
                                    "target node {} does not satisfy placement: {}",
                                    node_id.as_str(),
                                    rejection
                                ),
                            ),
                        );
                        self.publish_terminal(completion, &task, node_id, network, pending_tx)
                            .await;
                        return PlacementStep::Handled;
                    }
                    // 路由器选择的目标不再合格：清空目标重新参与路由
                    // （与配额延后同规则），计入 starvation。
                    tracing::info!(
                        task_id = %task.id.as_str(),
                        reason = %rejection,
                        "deferring task: target no longer satisfies placement"
                    );
                    return self
                        .defer_placement(task, rejection, node_id, network, result_feed, pending_tx)
                        .await;
                }
                Err(invalid) => {
                    // 非法 where：不可放置也不可重试，立即失败。
                    crate::metrics::inc_tasks_failed();
                    let completion = terminal_failed(
                        &task,
                        format_error_kind("placement", &format!("invalid placement: {invalid}")),
                    );
                    self.publish_terminal(completion, &task, node_id, network, pending_tx)
                        .await;
                    return PlacementStep::Handled;
                }
            }
        }

        PlacementStep::Proceed(Box::new(task))
    }

    /// 放置延后的统一尾部：记录原因与指标，判饥饿则结算，否则退避重排。
    ///
    /// 两条 Defer 来源（路由无候选、目标节点不再合格）共用同一段：饥饿文案、
    /// 重排前的目标清理和退避标签各写一遍，很容易在改动时只修一处。
    async fn defer_placement(
        &self,
        mut task: TaskDefinition,
        reason: String,
        node_id: &NodeId,
        network: &Arc<dyn Transport>,
        result_feed: &TaskResultFeed,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
    ) -> PlacementStep {
        crate::metrics::inc_task_deferred();
        self.record_defer_reason(task.id.as_str(), &reason);
        let starve_timeout = self.starvation_timeout_for(&task);
        if self.starvation_exceeded(task.id.as_str(), starve_timeout) {
            self.settle_starved_task(
                &task,
                node_id,
                network,
                result_feed,
                pending_tx,
                format_error_kind(
                    "routing",
                    &format!(
                        "no node satisfies required placement after {}ms: {}",
                        starve_timeout.as_millis(),
                        reason
                    ),
                ),
            )
            .await;
            return PlacementStep::Handled;
        }
        // 退避重入队：不阻塞主循环，延迟后重新交给路由器（目标必须清空，
        // 否则重排后会直接复用刚被否掉的目标）。重入队失败会重试，
        // drain/耗尽时补发终态。
        task.target_node = None;
        task.target_endpoint_addr = None;
        let ctx = self.reenqueue_ctx(node_id, network, pending_tx);
        tokio::spawn(reenqueue_after_delay(
            self.scheduler.clone(),
            task,
            self.remote_fallback_delay,
            ctx,
            "placement-deferred task",
        ));
        PlacementStep::Handled
    }

    /// starvation 超时后的结算，路由 Defer 与配额耗尽两个分支共用：
    /// defer 等待期间被取消的任务按 Cancelled 结算——以 Failed 结算会触发
    /// origin 侧无谓的重试裁决，且 cancelled_tasks 注册表条目要等 TTL 才清；
    /// 其余按 Failed 结算。两臂都终结任务，调用方随后应结束本轮处理。
    async fn settle_starved_task(
        &self,
        task: &TaskDefinition,
        node_id: &NodeId,
        network: &Arc<dyn Transport>,
        result_feed: &TaskResultFeed,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
        failure_reason: String,
    ) {
        if self
            .cancelled_tasks
            .lock()
            .remove(task.id.as_str())
            .is_some()
        {
            crate::metrics::dec_cancelled_tasks_pending();
            let completion = terminal_cancelled(task);
            publish_task_completion(
                completion,
                task,
                node_id,
                network.as_ref(),
                result_feed,
                pending_tx,
                &self.signing_key,
            )
            .await;
            self.clear_task_tracking(task.id.as_str());
            return;
        }
        crate::metrics::inc_tasks_failed();
        let completion = terminal_failed(task, failure_reason);
        self.publish_terminal(completion, task, node_id, network, pending_tx)
            .await;
    }

    /// 发布任务终态并清理该任务的跟踪表（defer/reroute/cancel 条目）。
    ///
    /// 所有终态出口共用：漏掉清理会让延后 / 弹跳跟踪随失败任务无界增长。
    async fn publish_terminal(
        &self,
        completion: TaskCompletion,
        task: &TaskDefinition,
        node_id: &NodeId,
        network: &Arc<dyn Transport>,
        pending_tx: &tokio::sync::mpsc::Sender<PendingResult>,
    ) {
        self.clear_task_tracking(task.id.as_str());
        publish_task_completion(
            completion,
            task,
            node_id,
            network.as_ref(),
            &self.result_feed,
            pending_tx,
            &self.signing_key,
        )
        .await;
    }

    /// 对未路由任务做放置决策。
    ///
    /// 放置声明本身非法（编译失败 / `needs` 越界）时返回 `Reject`——配置错误
    /// 重试无意义，不进入延后。无 failover 视图（纯内存测试桩）时只能依据本地
    /// 放置：满足则本地执行，否则延后。策略返回 `Local` 时仍复核一次
    /// [`RouteContext::local_fits`]——自定义策略不得绕过"本地放置必须满足"的硬约束。
    fn route_task(
        &self,
        task: &TaskDefinition,
        node_id: &NodeId,
    ) -> crate::runtime::workflow::RouteDecision {
        use crate::runtime::workflow::{route, RouteContext, RouteDecision};

        let failover = self.failover.as_ref();
        let ctx = RouteContext::new(
            node_id.clone(),
            self.role,
            self.draining.load(std::sync::atomic::Ordering::Acquire),
            u32::try_from(self.slots.available()).unwrap_or(u32::MAX),
            u32::try_from(
                self.max_concurrent_tasks
                    .load(std::sync::atomic::Ordering::Acquire),
            )
            .unwrap_or(u32::MAX),
            // 无候选视图时 TTL 不参与任何判定。
            failover.map(|f| f.failure_timeout_ms()).unwrap_or(0),
            self.local_labels.read().clone(),
            self.quota_tracker.available_map(),
            task.placement.clone(),
        );
        // 放置声明本身非法是配置错误：不可放置也不可重试，直接终结任务，
        // 而不是落到 Defer 的 starvation 上界后再报"没有节点满足"。
        if let Some(reason) = ctx.invalid_placement() {
            return RouteDecision::Reject { reason };
        }
        // 本地是否可承接：策略返回 `Local` 后仍要复核一次，自定义策略不得绕过
        // "本地放置必须满足"的硬约束。
        let local_fits = ctx.local_fits();
        let Some(failover) = failover else {
            return if local_fits {
                RouteDecision::Local
            } else {
                RouteDecision::Defer {
                    reason: route::defer_reason(&ctx, &[]),
                }
            };
        };
        let candidates = failover.route_candidates();
        match self.route_policy.select_target(&ctx, candidates.as_slice()) {
            RouteDecision::Local if !local_fits => RouteDecision::Defer {
                reason: route::defer_reason(&ctx, &candidates),
            },
            RouteDecision::Remote {
                node_id,
                endpoint_addr,
            } => {
                // 自定义策略（含 Python callable）不得绕过候选资格：draining /
                // 满槽 / 角色不可执行 / 放置不满足的节点一律降级为 Defer。
                let now_ms = crate::common::epoch_millis();
                let check = ctx.check();
                let eligible = candidates
                    .iter()
                    .find(|candidate| candidate.node_id == node_id)
                    .is_some_and(|candidate| route::is_eligible(&ctx, &check, candidate, now_ms));
                if eligible {
                    RouteDecision::Remote {
                        node_id,
                        endpoint_addr,
                    }
                } else {
                    RouteDecision::Defer {
                        reason: format!(
                            "route policy chose ineligible candidate '{}'",
                            node_id.as_str()
                        ),
                    }
                }
            }
            other => other,
        }
    }

    /// 用本地状态构造放置求值视图并交给 `f`。
    ///
    /// 视图借用标签表与配额快照，只在 `f` 内有效：执行节点准入要的是"此刻"
    /// 的本地状态，不构造 `RouteContext`（那需要任务与 failover 视图）。
    fn with_local_placement_view<R>(
        &self,
        node_id: &NodeId,
        f: impl FnOnce(&crate::common::placement::PlacementView<'_>) -> R,
    ) -> R {
        use crate::common::placement::PlacementView;

        let labels = self.local_labels.read();
        let resources = self.quota_tracker.available_map();
        let view = PlacementView {
            node_id: node_id.as_str(),
            role: self.role,
            draining: self.draining.load(std::sync::atomic::Ordering::Acquire),
            available_slots: u32::try_from(self.slots.available()).unwrap_or(u32::MAX),
            max_slots: u32::try_from(
                self.max_concurrent_tasks
                    .load(std::sync::atomic::Ordering::Acquire),
            )
            .unwrap_or(u32::MAX),
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            labels: &labels,
            resources: &resources,
        };
        f(&view)
    }

    /// 记录首次 `Defer` 时刻并判断是否已超过 starvation 超时。
    ///
    /// `starvation_timeout_ms = 0` 表示不设上限（任务持续等待，直到出现
    /// 匹配节点或配额归还），与 `default_task_timeout_ms = 0` 的"无超时"
    /// 约定一致。
    /// 本任务的放置等待上限：任务级 `Placement.wait_timeout_ms` 覆盖全局值。
    ///
    /// `None` 继承 Worker 配置；`Some(0)` 不设上限；`Some(ms)` 本任务等待 `ms`。
    fn starvation_timeout_for(&self, task: &TaskDefinition) -> Duration {
        match task.placement.wait_timeout_ms {
            Some(ms) => Duration::from_millis(ms),
            None => self.starvation_timeout,
        }
    }

    fn starvation_exceeded(&self, task_id: &str, timeout: Duration) -> bool {
        if timeout.is_zero() {
            return false;
        }
        let mut tracked = self.defer_state.lock();
        let state = tracked.entry(task_id.to_string()).or_default();
        let since = *state.since.get_or_insert_with(Instant::now);
        since.elapsed() >= timeout
    }

    /// 直提任务转发到远端时的租约截止时刻。
    ///
    /// 取任务硬超时 + 节点失联判定窗口：超时后执行侧本应结束，再给一个失联
    /// 判定窗口让迟到结果有机会回来；两者都没有时退化为 30s 宽限。
    fn standalone_lease_deadline(&self, task: &TaskDefinition) -> u64 {
        // `Some(0)` 视为未设置：0 会得到 now+grace 的极短租约，无超时任务
        // 被提前重投。与 worker 硬超时、工作流 deadline 同一口径。
        let timeout_ms = task
            .timeout_ms
            .filter(|ms| *ms > 0)
            .unwrap_or(self.task_timeout.as_millis() as u64);
        let grace_ms = self
            .failover
            .as_ref()
            .map_or(30_000, |failover| failover.failure_timeout_ms());
        epoch_millis()
            .saturating_add(timeout_ms)
            .saturating_add(grace_ms)
    }

    /// 检查直提任务租约：到期未回结果则重新入队，超过重投上限则终结为失败。
    async fn expire_standalone_leases(
        &self,
        node_id: &NodeId,
        network: Arc<dyn Transport>,
        pending_results: &tokio::sync::mpsc::Sender<PendingResult>,
    ) {
        let Some(failover) = self.failover.as_ref() else {
            return;
        };
        let expired = failover.take_expired_standalone(epoch_millis());

        for (task_id, entry) in expired {
            // `take_expired_standalone` 只返回直提任务，且直提任务登记必定
            // 携带完整快照；缺失说明登记被错误构造，丢弃并显式上报。
            let Some(mut task) = entry.task else {
                tracing::error!(
                    task_id = %task_id,
                    "expired standalone lease has no task snapshot; dropping it"
                );
                continue;
            };
            // `take_expired_standalone` 只返回直提任务（`workflow_id` 为 `None`）：
            // 登记已被它移出表，此处若断言失败再 `continue`，编排任务的在途登记
            // 会既不在表里也没被结算。断言把这条不变量钉在失效点上。
            debug_assert!(
                task.workflow_id.is_none(),
                "expired lease queue must only hold standalone tasks"
            );
            if task.workflow_id.is_some() {
                tracing::error!(
                    task_id = %task_id,
                    "orchestrated task surfaced in the standalone lease queue; dropping its in-flight registration"
                );
                continue;
            }
            let next_attempt = task.attempt.saturating_add(1);
            if next_attempt >= self.crash_failover_max_attempts {
                crate::metrics::inc_tasks_failed();
                tracing::warn!(
                    task_id = %task_id,
                    attempt = next_attempt,
                    max_attempts = self.crash_failover_max_attempts,
                    last_target = %entry.target_node.as_str(),
                    "standalone task lease expired; retry budget exhausted"
                );
                let completion = TaskCompletion::Failed {
                    workflow_id: WorkflowId::from(String::new()),
                    task_id: task.id.clone(),
                    task_name: task.name.clone(),
                    error: format_error_kind(
                        "worker",
                        &format!(
                            "task lease expired after {} attempt(s); last executor {} did not \
                             produce a result within the lease window",
                            next_attempt,
                            entry.target_node.as_str()
                        ),
                    ),
                    payload: Vec::new(),
                    target_node: Some(entry.target_node),
                    attempt: task.attempt,
                };
                self.publish_terminal(completion, &task, node_id, &network, pending_results)
                    .await;
                continue;
            }

            crate::metrics::inc_task_forward_reroute();
            tracing::warn!(
                task_id = %task_id,
                attempt = next_attempt,
                last_target = %entry.target_node.as_str(),
                "standalone task lease expired; re-enqueueing for re-dispatch"
            );
            task.attempt = next_attempt;
            task.target_node = None;
            task.target_endpoint_addr = None;
            // 旧租约随重投作废：下一次转发会重新授予。
            task.relinquish_lease();
            // 重入队复用统一重试路径（3 次退避；draining 发 Cancelled、
            // 耗尽发 Failed 终态）：登记已被 take_expired_standalone 移除，
            // 此处失败若静默丢弃，任务既不在队列也不在登记，提交方永久等待。
            let ctx = self.reenqueue_ctx(node_id, &network, pending_results);
            reenqueue_with_retry(
                self.scheduler.clone(),
                task,
                &ctx,
                "lease-expired standalone task",
            )
            .await;
        }
    }

    async fn forward_remote_task(&self, task: &TaskDefinition, target: &NodeId) -> Result<()> {
        // 优先使用 target_endpoint_addr（iroh 公钥），否则回退到 node_id
        let target_addr = task
            .target_endpoint_addr
            .as_deref()
            .unwrap_or(target.as_str());
        let request = crate::runtime::network::DirectRequest::DispatchTask {
            task: Box::new(task.clone()),
        };
        match self
            .network
            .send_direct_request(target_addr, &request)
            .await
        {
            Ok(crate::runtime::network::DirectResponse::DispatchAck { accepted: true }) => Ok(()),
            Ok(crate::runtime::network::DirectResponse::DispatchAck { accepted: false }) => Err(
                ActantError::Network(format!("worker {} rejected task dispatch", target_addr)),
            ),
            Ok(_) => Err(ActantError::Network(format!(
                "unexpected response from worker {}",
                target_addr
            ))),
            Err(e) => Err(ActantError::Network(format!(
                "forward to node {} failed: {}",
                target_addr, e
            ))),
        }
    }
}

/// dispatcher.dispatch 的结果类型别名，避免在 spawn 与测试中长期写嵌套 Result。
///
/// 无 `Elapsed` 外层：硬超时由 `ProcessTaskDispatcher` 内部强杀 worker 后
/// 返回 `Err(ActantError::Timeout)`，不依赖外层 tokio 超时。
mod completion;
use completion::{
    build_completion_from_dispatch_result, enqueue_with_retry, ingest_task_results_batch,
    is_worker_crash, reenqueue_after_delay, reenqueue_with_retry, settle_local_completion,
    terminal_cancelled, terminal_failed, workflow_id_or_empty, OrchestratorBridge, ReenqueueCtx,
};
use completion::{publish_drained_task_cancellation, publish_task_completion, DrainNotifyCtx};

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/workflow/worker.rs"]
mod tests;
