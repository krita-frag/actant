//! 统一运行时上下文。
//!
//! 把所有 Rust 子系统句柄聚合到一个结构中，供 PyO3 层和其他第 1 层代码使用。
//! “统一 Runtime + 薄 PyO3 绑定”架构的核心容器。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::common::wire::{CancelBroadcast, WireMessage, TOPIC_CANCEL};
use crate::common::{ActantConfig, ActantError, ActorId, NodeId, TaskDefinition, TaskId};
use crate::runtime::actor::ActorSystem;
use crate::runtime::capability::CapabilityRuntime;
use crate::runtime::dispatcher::TaskDispatcher;
use crate::runtime::events::{EventTap, TaskLifecycleEvent, TaskResultFeed};
use crate::runtime::network::Transport;
use crate::runtime::state::Store;
use crate::runtime::workflow::{Orchestrator, Worker};

/// 非 Actor 化后台任务的取消句柄集合类型。
///
/// 使用 `parking_lot::Mutex` 而非 `std::sync::Mutex`，避免持锁线程 panic 后
/// 传播 poison 错误导致 `shutdown` 路径也 panic。
type BackgroundCancels = parking_lot::Mutex<Vec<tokio::sync::watch::Sender<bool>>>;

/// 进程级 wire 签名密钥的持有者：最后一个 `Runtime` 句柄释放时注销。
///
/// 密钥注册表是进程级的（见 `common::wire::WireSigningKeys`），必须由
/// `Runtime` 生命周期兜底清理——只依赖显式 `shutdown()` 会在调用方直接
/// drop 时留下永久条目，污染同进程后续 Runtime 的签名行为。
/// `Runtime::clone` 共享同一 `Arc`，因此只有全部句柄释放后才注销。
struct WireKeyOwner {
    node_id: NodeId,
    /// 显式 `shutdown()` 已注销本节点密钥。置位后 `Drop` 不再注销：此时进程级
    /// 注册表里同 node_id 的条目可能已属于后创建的新 Runtime，旧句柄的延迟
    /// Drop（shutdown 失败时由 GC 兜底）不得把新密钥抹掉。
    disarmed: AtomicBool,
}

impl WireKeyOwner {
    fn disarm(&self) {
        self.disarmed.store(true, Ordering::Release);
    }

    fn is_disarmed(&self) -> bool {
        self.disarmed.load(Ordering::Acquire)
    }
}

impl Drop for WireKeyOwner {
    fn drop(&mut self) {
        if !self.is_disarmed() {
            crate::common::register_wire_signing_key(&self.node_id, Vec::new());
        }
    }
}

/// Actant 统一运行时。
///
/// 持有所有核心子系统的 `Arc` 句柄；本身廉价且 `Clone`。
pub struct Runtime {
    node_id: NodeId,
    config: ActantConfig,
    network: Arc<dyn Transport>,
    store: Store,
    actor_system: Arc<ActorSystem>,
    workflow_actor_id: ActorId,
    worker: Option<Arc<Worker>>,
    capability: Arc<CapabilityRuntime>,
    /// 观测事件 tap：可丢、不反压。注入方（builder）创建，与 Worker /
    /// dispatcher / actor 系统共享同一实例。
    tap: EventTap,
    /// 任务结果 correctness 通道发布端：与 Worker / 结果投递 / failover 共享。
    result_feed: TaskResultFeed,
    /// correctness 通道的**唯一**接收端。绑定层事件泵经
    /// [`Self::take_result_receiver`] 一次性取走；二次取取得 `None`。
    result_rx: parking_lot::Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<TaskLifecycleEvent>>>,
    task_dispatcher: Arc<dyn TaskDispatcher>,
    /// 编排器只读句柄（builder 装配后注入）。供绑定层在 actor 之外做
    /// 阻塞式等待点 park，见 [`Runtime::orchestrator_handle`]。
    orchestrator: Option<Orchestrator>,
    /// 非 Actor 化后台任务（如 Failover 心跳 / 故障检测循环）的取消句柄集合。
    background_loop_cancels: Arc<BackgroundCancels>,
    /// 进程级 wire 签名密钥的注销守卫；所有克隆共享同一所有权。
    wire_key: Arc<WireKeyOwner>,
}

impl Clone for Runtime {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id.clone(),
            config: self.config.clone(),
            network: self.network.clone(),
            store: self.store.clone(),
            actor_system: self.actor_system.clone(),
            workflow_actor_id: self.workflow_actor_id.clone(),
            worker: self.worker.clone(),
            capability: self.capability.clone(),
            tap: self.tap.clone(),
            result_feed: self.result_feed.clone(),
            // 接收端不可克隆也不应克隆（单消费者契约）；克隆体上取接收端
            // 恒为 None——只有原始实例能向绑定层交接泵接收端。
            result_rx: parking_lot::Mutex::new(None),
            task_dispatcher: self.task_dispatcher.clone(),
            orchestrator: self.orchestrator.clone(),
            background_loop_cancels: self.background_loop_cancels.clone(),
            wire_key: self.wire_key.clone(),
        }
    }
}

impl Runtime {
    /// 本节点 Worker 的 FailoverManager（故障注入钩子入口）。
    pub fn failover_manager(
        &self,
    ) -> Option<Arc<crate::runtime::workflow::failover::FailoverManager>> {
        self.worker.as_ref().and_then(|w| w.failover_manager())
    }

    /// 运行时更新节点状态：标签 / 配额容量 / draining。
    ///
    /// 标签与 draining 同时写入本地路由视图和心跳广播视图；配额容量更新
    /// 共享的 `QuotaTracker`。任一字段为 `None` 表示保持当前值。
    pub fn update_node_state(
        &self,
        update: &crate::common::NodeStateUpdate,
    ) -> Result<(), ActantError> {
        let worker = self.worker.as_ref().ok_or_else(|| {
            ActantError::InvalidState("runtime has no worker to update node state".into())
        })?;
        worker.apply_node_state(update)?;
        if let Some(failover) = worker.failover_manager() {
            failover.apply_node_state(update);
        }
        Ok(())
    }

    /// 仅供 [`RuntimeBuilder`](crate::runtime::builder::RuntimeBuilder) 装配：
    /// 公开装配路径只有 `RuntimeBuilder::build`。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        node_id: NodeId,
        config: ActantConfig,
        network: Arc<dyn Transport>,
        store: Store,
        actor_system: Arc<ActorSystem>,
        workflow_actor_id: ActorId,
        worker: Option<Arc<Worker>>,
        capability: Arc<CapabilityRuntime>,
        tap: EventTap,
        // correctness 通道（发布端 + 唯一接收端）。builder 创建后分三路：
        // 发布端给 Worker / failover，接收端存入本 Runtime 等待绑定层泵
        // 经 `take_result_receiver` 取走。
        result_feed: TaskResultFeed,
        result_rx: tokio::sync::mpsc::UnboundedReceiver<TaskLifecycleEvent>,
        task_dispatcher: Arc<dyn TaskDispatcher>,
    ) -> Self {
        let wire_key = Arc::new(WireKeyOwner {
            node_id: node_id.clone(),
            disarmed: AtomicBool::new(false),
        });
        Self {
            node_id,
            config,
            network,
            store,
            actor_system,
            workflow_actor_id,
            worker,
            capability,
            tap,
            result_feed,
            result_rx: parking_lot::Mutex::new(Some(result_rx)),
            task_dispatcher,
            orchestrator: None,
            background_loop_cancels: Arc::new(BackgroundCancels::new(Vec::new())),
            wire_key,
        }
    }

    /// 注册一个非 Actor 化后台任务的取消句柄。
    ///
    /// 在 `Runtime::shutdown` 时会向所有已注册句柄发送 `true`，
    /// 确保后台循环与 Actor 子系统一并停止。
    pub fn register_background_loop_cancel(&self, cancel: tokio::sync::watch::Sender<bool>) {
        self.background_loop_cancels.lock().push(cancel);
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub fn network(&self) -> &Arc<dyn Transport> {
        &self.network
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn actor_system(&self) -> &Arc<ActorSystem> {
        &self.actor_system
    }

    pub fn workflow_actor_id(&self) -> &ActorId {
        &self.workflow_actor_id
    }

    pub fn worker(&self) -> Option<&Arc<Worker>> {
        self.worker.as_ref()
    }

    /// 直接提交一个原始任务到本地调度器（Rust 嵌入方的提交入口）。
    ///
    /// 仅接受独立任务（`workflow_id` 必须为 `None`）；工作流节点走
    /// `orchestrator` 的提交入口，混入调度器会让结果找不到对应工作流。
    ///
    /// 只补齐结果路由所需的源节点元数据：`origin_node` 恒为本节点，
    /// `origin_endpoint_addr` 在调用方未指定时取本节点可直连地址（解析失败
    /// 记为 `None` 并告警，与工作流派发同一降级语义）。`payload` 原样透传：
    /// 内核不解释载荷语义，也不负责签名——启用 `payload_signing_key` 的部署
    /// 需由调用方先经 [`crate::common::payload::sign`] 处理。
    ///
    /// 任务经 Worker 的调度器入队，由既有执行循环派发；返回值仅表示**已入队**，
    /// 不代表开始执行。调用前须已按框架契约启动 `Worker::run()`（仅入队不会
    /// 自行启动执行循环）。调度器关闭或队列容量不足时返回错误。
    pub async fn submit_job(&self, mut task: TaskDefinition) -> crate::common::Result<TaskId> {
        let worker = self.worker.as_ref().ok_or_else(|| {
            ActantError::InvalidState("runtime has no worker to accept jobs".into())
        })?;
        if task.workflow_id.is_some() {
            return Err(ActantError::Task(
                "submit_job accepts standalone jobs only; workflow nodes must go through the orchestrator"
                    .into(),
            ));
        }
        task.origin_node = Some(self.node_id.clone());
        if task.origin_endpoint_addr.is_none() {
            task.origin_endpoint_addr = match self.network.listen_addresses() {
                Ok(addresses) => Some(addresses.endpoint_addr),
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "raw job origin endpoint address unavailable; result delivery falls back to node_id"
                    );
                    None
                }
            };
        }
        let task_id = task.id.clone();
        worker.scheduler_clone().enqueue(task).await?;
        // 与 Python 直提路径同一指标口径：成功入队才计数。
        crate::metrics::inc_tasks_submitted();
        Ok(task_id)
    }

    pub(crate) fn set_worker(&mut self, worker: Arc<Worker>) {
        self.worker = Some(worker);
    }

    /// 编排器只读句柄克隆（`Orchestrator: Clone`，内部状态全为共享句柄）。
    ///
    /// 供绑定层在**不经过 actor 消息循环**的前提下做阻塞式 park：actor 消息
    /// 处理是单线程顺序执行的，若把阻塞等待放进 `handle_message`，整个
    /// WorkflowActor（全部工作流）都会停摆。因此等待点 park 必须由调用方
    /// 持有编排器句柄、在 actor 之外阻塞。
    ///
    /// `None` 表示编排器尚未注入（`Runtime::new` 之后、builder 完成装配之前）。
    pub fn orchestrator_handle(&self) -> Option<&Orchestrator> {
        self.orchestrator.as_ref()
    }

    pub(crate) fn set_orchestrator(&mut self, orchestrator: Orchestrator) {
        self.orchestrator = Some(orchestrator);
    }

    pub fn capability(&self) -> &Arc<CapabilityRuntime> {
        &self.capability
    }

    pub fn tap(&self) -> &EventTap {
        &self.tap
    }

    /// 一次性取走 correctness 通道的唯一接收端。
    ///
    /// 绑定层事件泵启动时调用；二次调用返回 `None`（correctness 通道语义上
    /// 只允许一个消费者——多回调 fan-out 由泵内部实现，而不是多接收端）。
    pub fn take_result_receiver(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<TaskLifecycleEvent>> {
        self.result_rx.lock().take()
    }

    /// 只读访问注入的 dispatcher。仅测试构建编译（本 crate 单测或
    /// `test-support` feature）：生产路径经 Worker 持有同一 Arc，无需再暴露。
    #[cfg(any(test, feature = "test-support"))]
    pub fn task_dispatcher(&self) -> &Arc<dyn TaskDispatcher> {
        &self.task_dispatcher
    }

    /// 订阅跨节点任务取消广播话题。
    ///
    /// 应在 worker 启动前调用，确保 ``broadcast_cancel`` 可立即发送。
    pub async fn subscribe_cancel(&self) -> crate::common::Result<()> {
        self.network.subscribe(TOPIC_CANCEL).await
    }

    /// 广播一条跨节点任务取消消息。
    ///
    /// 接收方应监听 ``TOPIC_CANCEL`` 话题并据此取消本地对应任务。
    pub async fn broadcast_cancel(
        &self,
        task_id: &str,
        workflow_id: &str,
    ) -> crate::common::Result<()> {
        // 载荷经 `WireEnvelope` 封装：签名集群下随 MAC 验证，与其他控制面
        // 消息同管线（裸 postcard 旁路可被任意 mesh 成员伪造取消）。
        let bytes =
            crate::common::wire::encode_envelope(WireMessage::CancelBroadcast(CancelBroadcast {
                task_id: task_id.into(),
                workflow_id: workflow_id.into(),
            }))?;
        self.network.broadcast(TOPIC_CANCEL, bytes).await
    }

    /// 优雅关闭 Runtime：停止所有关键 Actor 并等待其实际退出。
    ///
    /// 关闭顺序：后台循环 → Worker → DagGossipActor
    /// → WorkflowActor。每个 `stop` 都会 await Actor 任务结束，确保状态落盘
    /// 与后台循环取消完成（FailoverManager 无 Actor 消息面，由后台循环
    /// 取消兜底，不经 Actor 系统停止）。
    pub async fn shutdown(&self) -> crate::common::Result<()> {
        use crate::common::ActorId;

        // 每个 actor stop 设超时并**中止**卡死任务（`stop_timeout`：超时后
        // abort + await，mailbox 已注销，残留 actor 不会继续消费消息），确保
        // network.shutdown() 总能被执行。超时由 config.actor.stop_timeout_ms
        // 控制；endpoint.close() 使卡在网络调用上的 actor 自然失败。
        let stop_timeout = std::time::Duration::from_millis(self.config.actor.stop_timeout_ms);

        // 0. 先取消非 Actor 化的后台循环（如 Failover 心跳 / 故障检测），
        //    避免在 Actor 系统停止后仍有任务引用 network / store 句柄。
        let cancels: Vec<tokio::sync::watch::Sender<bool>> = self
            .background_loop_cancels
            .lock()
            .iter()
            .cloned()
            .collect();
        for tx in cancels {
            // send 失败仅当子任务已退出 drop 了 cancel receiver，无需通知。
            let _ = tx.send(true);
        }

        // 1. 停止 Worker（取消消费循环）。
        if let Some(worker) = self.worker.as_ref() {
            worker.shutdown();
            // 等待 worker.run() 退出（状态→Stopped）。subscribe_topics 可能阻塞
            // 导致 cancel 不被处理，故设短超时。超时表示 worker 卡死，强行继续
            // 关闭后续组件（网络/actor），由 shutdown_timeout 兜底 drop tokio。
            let mut state_rx = worker.subscribe_state();
            // timeout Err 在此丢弃：卡死的 worker 最终由 tokio runtime drop 收尾。
            let _ = tokio::time::timeout(stop_timeout, async {
                while *state_rx.borrow() != crate::runtime::workflow::WorkerState::Stopped {
                    if state_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        }

        // 2. 停止 DagGossipActor。
        // 超时丢弃：gossip actor 无持久化状态，卡死由 tokio drop 收尾。
        let dag_gossip_id = ActorId::dag_gossip(&self.node_id);
        let _ = self
            .actor_system
            .stop_timeout(&dag_gossip_id, stop_timeout)
            .await;

        // 3. 停止 WorkflowActor（on_stop 取消 timeout/persist 循环）。
        // 超时丢弃：on_stop 已尝试 flush_dirty，超时表示 IO 卡死，由 tokio drop 收尾。
        let _ = self
            .actor_system
            .stop_timeout(&self.workflow_actor_id, stop_timeout)
            .await;

        // 4. 关闭任务分发器（只回收空闲 worker；在途 dispatch 由各自结束
        //    路径发现 shutting_down 后自行终止，不等待、不 join）。
        //    必须在 Actor / 后台循环停止后、网络关闭前执行：分发中的任务
        //    handler 可能访问 network / capability 等共享资源。
        self.task_dispatcher.shutdown();

        // 5. 关闭网络（iroh endpoint.close()）。必须在所有 Actor / 后台循环停止后
        //    执行：否则 Endpoint 被无声 drop 会触发 iroh 的
        //    "Endpoint dropped without calling Endpoint::close. Aborting ungracefully."
        //    警告，并可能中断在途 gossip/直连请求。
        let network_result = self.network.shutdown().await;

        // 6. 释放进程级 wire 签名注册。同进程后续 Runtime 可能禁用签名；
        //    若本 Runtime 的 primary 密钥残留，会强制它们出站带 MAC，
        //    而对端（尤其是独立进程）无法验证，导致消息被丢弃。
        //    只做一次并解除守卫：重复 shutdown 或后续延迟 Drop 不得清掉同
        //    node_id 新 Runtime 已注册的密钥。
        if !self.wire_key.is_disarmed() {
            crate::common::register_wire_signing_key(&self.node_id, Vec::new());
            self.wire_key.disarm();
        }

        network_result
            .map_err(|e| ActantError::Network(format!("failed to shutdown network: {e}")))?;

        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/context.rs"]
mod tests;
