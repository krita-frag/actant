//! Worker 网络事件路由器。
//!
//! Worker 主循环只负责执行任务；所有 topic 分类、wire message 解码、直连请求
//! 分发和事件总线转发都集中在本模块。这样可以把“网络输入如何变成 runtime 事件”
//! 与“任务如何执行”分开阅读和测试。
//!
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use crate::common::{
    NodeId, TaskCompletion, TaskId, TaskOutcome, Topic, WireEnvelope, WireMessage, WorkflowId,
};
use crate::runtime::actor::ActorSystem;
use crate::runtime::dispatcher::CancelFlag;
use crate::runtime::events::{TaskLifecycleEvent, TaskResultFeed};
use crate::runtime::network::{DirectResponseChannel, NetworkEvent};
use crate::runtime::workflow::actor::ResultSource;
use crate::runtime::workflow::messaging::encode;
use crate::runtime::workflow::Scheduler;
use tracing::Instrument;

use super::completion::{enqueue_with_retry, ingest_task_result_verdict};

/// 将传入的网络事件路由到适当的处理程序。
///
/// 封装了主题匹配和反序列化逻辑，使运行时主循环专注于任务执行。
pub(crate) struct NetworkEventRouterConfig {
    /// 任务结果 correctness 通道：远端取消 / 远端结果回灌。
    pub(crate) result_feed: TaskResultFeed,
    pub(crate) scheduler: Arc<dyn Scheduler>,
    pub(crate) actor_system: Option<Arc<ActorSystem>>,
    /// 本地 WorkflowActor 的 id。若存在，远程 TaskResult 会直接路由给它。
    pub(crate) workflow_actor_id: Option<crate::common::ActorId>,
    /// 本地 DagGossipActor 的 id。若存在，工作流状态请求/响应会直接路由给它。
    pub(crate) dag_gossip_actor_id: Option<crate::common::ActorId>,
    /// 故障转移管理器。若存在，入站 Heartbeat / Claim wire 消息会直连分发到
    /// `handle_heartbeat` / `handle_claim`（控制面指令不经过事件通道）。
    pub(crate) failover: Option<Arc<crate::runtime::workflow::FailoverManager>>,
    pub(crate) cancel_flags: Arc<parking_lot::Mutex<HashMap<String, CancelFlag>>>,
    pub(crate) cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>>,
    /// payload 签名密钥：远端 TaskResult 的 Completed 载荷在投递进结果泵
    /// （cloudpickle.loads）前必须验签——被攻破的执行节点 otherwise 可经
    /// 结果帧投递恶意 pickle（框架契约的结果方向承诺）。空 = 禁用验签
    /// （开发模式，已在文档声明任意代码执行风险）。
    pub(crate) signing_key: Vec<u8>,
}

pub(crate) struct NetworkEventRouter {
    result_feed: TaskResultFeed,
    scheduler: Arc<dyn Scheduler>,
    actor_system: Option<Arc<ActorSystem>>,
    workflow_actor_id: Option<crate::common::ActorId>,
    dag_gossip_actor_id: Option<crate::common::ActorId>,
    failover: Option<Arc<crate::runtime::workflow::FailoverManager>>,
    cancel_flags: Arc<parking_lot::Mutex<HashMap<String, CancelFlag>>>,
    cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>>,
    signing_key: Vec<u8>,
}

impl NetworkEventRouter {
    pub(crate) fn new(cfg: NetworkEventRouterConfig) -> Self {
        Self {
            result_feed: cfg.result_feed,
            signing_key: cfg.signing_key,
            scheduler: cfg.scheduler,
            actor_system: cfg.actor_system,
            workflow_actor_id: cfg.workflow_actor_id,
            dag_gossip_actor_id: cfg.dag_gossip_actor_id,
            failover: cfg.failover,
            cancel_flags: cfg.cancel_flags,
            cancelled_tasks: cfg.cancelled_tasks,
        }
    }

    /// 将单个 `NetworkEvent` 分发给适当的处理程序。
    pub(crate) async fn handle(&self, event: NetworkEvent) {
        match event {
            NetworkEvent::Message(msg) => {
                self.handle_message(&msg.topic, &msg.data).await;
            }
            NetworkEvent::PeerConnected { peer_id } => {
                tracing::info!("peer connected: {}", peer_id);
                crate::metrics::inc_connected_peers();
            }
            NetworkEvent::PeerDisconnected { peer_id } => {
                tracing::info!("peer disconnected: {}", peer_id);
                crate::metrics::dec_connected_peers();
            }
            NetworkEvent::DirectRequest {
                peer_id,
                request,
                channel,
            } => {
                self.handle_direct_request(peer_id, *request, channel).await;
            }
        }
    }

    pub(crate) async fn handle_message(&self, topic_str: &str, payload: &[u8]) {
        let topic = Topic::from(topic_str);
        // 解码一次后在整个分发过程中复用。失败时直接返回（避免每个分支重复 decode）。
        // `Cancel` 话题同样走 `WireEnvelope`（签名集群下随 MAC 验证）：取消广播
        // 若绕过 MAC，任意 mesh 成员可伪造 `(task_id, workflow_id)` 取消任意任务。
        let decoded = WireEnvelope::decode(payload);
        if decoded.is_none() {
            // 解码/版本/MAC 失败都意味着这条消息不会进入任何状态机。计数
            // 让它可见：只有 warn 日志时，副本不收敛与网络抖动无法区分。
            crate::metrics::inc_gossip_updates_dropped();
        }
        let traceparent = decoded.as_ref().and_then(|(_, tp)| tp.clone());
        // 解析入站 W3C traceparent，若成功则：
        //   1. 创建 `wire.recv` span，把 traceparent 字符串与解析出的 trace-id/span-id
        //      记录为 span field，便于日志检索与 OTLP 桥接；
        //   2. 通过 `scope_inbound_trace` 把入站 TraceContext 挂到本 task 的
        //      task-local，使分发路径内调用的 `encode_envelope()` 能生成
        //      child traceparent（继承 trace-id、生成新 span-id），实现多跳
        //      链路 trace-id 延续。task-local 随任务绑定线程迁移，无
        //      thread-local 版本的跨线程覆写/丢失问题。
        //
        // 失败时（旧版本节点、不支持 trace 传播或解析错误）创建独立 span，
        // thread-local 保持空，编码路径退化为生成 root trace。
        let parsed_ctx = traceparent
            .as_ref()
            .and_then(|tp| crate::common::wire::TraceContext::parse(tp));

        let span = tracing::info_span!(
            "wire.recv",
            topic = %topic_str,
            wire.traceparent = tracing::field::Empty,
            wire.trace_id = tracing::field::Empty,
            wire.span_id = tracing::field::Empty,
        );
        if let Some(ref tp) = traceparent {
            span.record("wire.traceparent", tp);
        }
        if let Some(ref ctx) = parsed_ctx {
            span.record(
                "wire.trace_id",
                tracing::field::display(crate::common::wire::traceparent::HexDisplay(
                    &ctx.trace_id,
                )),
            );
            span.record(
                "wire.span_id",
                tracing::field::display(crate::common::wire::traceparent::HexDisplay(&ctx.span_id)),
            );
        }
        // 不使用 `span.enter()`：其 guard 若跨 await 持有，await 期间同一线程上
        // 轮询的其他 task 会被错误地归入本 span。改用 `Instrument`：span 只在
        // 分发 future 轮询期间生效，await 挂起时自动退出。入站 trace 同理经
        // `scope_inbound_trace` 以 task-local 作用域包裹分发 future。
        match parsed_ctx {
            Some(ctx) => {
                crate::common::wire::scope_inbound_trace(
                    Some(ctx.clone()),
                    self.dispatch_topic(&topic, decoded, payload),
                )
                .instrument(span)
                .await;
            }
            None => {
                self.dispatch_topic(&topic, decoded, payload)
                    .instrument(span)
                    .await;
            }
        }
    }

    /// 按话题分类分发已解码的 wire message。
    ///
    /// 在调用方 `wire.recv` span 的 `Instrument` 作用域内执行；入站
    /// `parsed_ctx` 由调用方经 `scope_inbound_trace` 挂到本 task 的
    /// task-local，使分发路径中的 `encode_envelope()` 调用延续入站 trace。
    async fn dispatch_topic(
        &self,
        topic: &Topic,
        decoded: Option<(WireMessage, Option<String>)>,
        payload: &[u8],
    ) {
        // 入站 ctx 已由调用方经 `scope_inbound_trace` 挂到本 task 的
        // task-local；此处不再自设 scope（thread-local 版本的 guard 跨 await
        // 会在 work stealing 下写错线程，已被移除）。

        match topic.classify() {
            crate::common::TopicRoute::Heartbeat => {
                if let Some((WireMessage::NodeHeartbeat(hb), _)) = decoded {
                    match &self.failover {
                        Some(failover) => {
                            // 控制面直连：handle_heartbeat 更新 peer 表并随心跳
                            // 刷新容量视图（available/max slots、endpoint），
                            // 驱动远端转发与故障检测/接管选举。
                            failover.handle_heartbeat(&hb);
                        }
                        None => {
                            tracing::warn!(
                                heartbeat_node = %hb.node_id.0,
                                "no failover manager configured; dropping inbound heartbeat"
                            );
                        }
                    }
                } else {
                    tracing::warn!(
                        "heartbeat topic but failed to unwrap envelope, payload len={}",
                        payload.len()
                    );
                }
            }
            crate::common::TopicRoute::Failover => match decoded {
                Some((WireMessage::MacOrchestratorClaim(signed), _)) => match &self.failover {
                    Some(failover) => failover.handle_signed_claim(&signed).await,
                    None => tracing::warn!(
                        claim_node = %signed.claim.node_id.0,
                        workflow_id = %signed.claim.workflow_id.as_str(),
                        "no failover manager configured; dropping inbound claim"
                    ),
                },
                _ => tracing::warn!("failover topic but failed to unwrap claim envelope"),
            },
            crate::common::TopicRoute::Heads => {
                if let Some((WireMessage::HeadsExchange(exchange), _)) = decoded {
                    // 控制面直连：workflow 发现 / adopt / 按需请求全量状态。
                    self.handle_workflow_state_event(
                        crate::runtime::workflow::gossip_methods::HANDLE_HEADS_EXCHANGE,
                        &exchange,
                    )
                    .await;
                }
            }
            crate::common::TopicRoute::WorkflowStateReq => {
                if let Some((WireMessage::WorkflowStateRequest(request), _)) = decoded {
                    self.handle_workflow_state_event(
                        crate::runtime::workflow::gossip_methods::HANDLE_WORKFLOW_STATE_REQUEST,
                        &request,
                    )
                    .await;
                }
            }
            crate::common::TopicRoute::WorkflowStateResp => {
                if let Some((WireMessage::WorkflowStateResponse(response), _)) = decoded {
                    self.handle_workflow_state_event(
                        crate::runtime::workflow::gossip_methods::HANDLE_WORKFLOW_STATE_RESPONSE,
                        &response,
                    )
                    .await;
                }
            }
            crate::common::TopicRoute::Cancel => {
                // 经 envelope 解出（MAC 已在 decode 中校验）；裸 postcard 载荷
                // 是旧旁路格式，一律丢弃。
                let cancel_msg = decoded.as_ref().and_then(|(msg, _)| match msg {
                    WireMessage::CancelBroadcast(m) => Some(m.clone()),
                    _ => None,
                });
                if let Some(msg) = cancel_msg {
                    tracing::info!(
                        task_id = %msg.task_id,
                        workflow_id = %msg.workflow_id,
                        "received remote cancel broadcast"
                    );
                    // 与本地 `Worker::cancel_task` 共用 `apply_cancel_request`：
                    // 两口径（flag 置位 / 派发前登记）由同一实现保证永不漂移。
                    // 取消的终态结算由各执行路径统一承担，此处只做登记。
                    super::apply_cancel_request(
                        &self.cancel_flags,
                        &self.cancelled_tasks,
                        msg.task_id.as_str(),
                        0,
                    );
                    // 请求腿到此为止：取消的**终态结算**由各执行路径统一承担——
                    // 在途任务经 cancel_flag 协作检查点走 publish_task_completion
                    //（远端直连回传 origin / 本地 correctness 通道），排队任务经
                    // cancelled_tasks 注册表被派发前短路后同样补发终态。此处再发
                    // 一条 TaskCancelled 会产生重复终态事件，且 CancelBroadcast
                    // 不携带 task_name（塞 task_id 顶替会污染下游日志）。
                }
            }
            crate::common::TopicRoute::Unknown => {}
        }
    }

    async fn handle_direct_request(
        &self,
        _peer_id: String,
        request: crate::runtime::network::DirectRequest,
        channel: DirectResponseChannel,
    ) {
        match request {
            crate::runtime::network::DirectRequest::DispatchTask { task } => {
                // 先留标识再交出所有权（无需为日志克隆整份 payload）。
                let (task_id_dbg, task_name_dbg) =
                    (task.id.as_str().to_string(), task.name.clone());
                let accepted = match self.scheduler.enqueue(*task).await {
                    Ok(()) => true,
                    Err(e) => {
                        // 直连派发被拒即任务丢弃：以 error 级别记录任务标识，
                        // 便于与提交方的"任务永久等待"告警关联排查。
                        tracing::error!(
                            task_id = %task_id_dbg,
                            task_name = %task_name_dbg,
                            error = %e,
                            "scheduler rejected direct task dispatch; task dropped"
                        );
                        false
                    }
                };
                let response = crate::runtime::network::DirectResponse::DispatchAck { accepted };
                if let Err(e) = channel.send_response(response).await {
                    tracing::warn!("failed to send DispatchAck: {}", e);
                }
            }
            crate::runtime::network::DirectRequest::TaskResult {
                workflow_id,
                task_id,
                task_name,
                outcome,
                worker_node,
                attempt,
            } => {
                let accepted = self
                    .handle_task_result(
                        workflow_id,
                        task_id,
                        task_name,
                        outcome,
                        worker_node,
                        attempt,
                    )
                    .await;
                let response = crate::runtime::network::DirectResponse::TaskResultAck { accepted };
                if let Err(e) = channel.send_response(response).await {
                    tracing::warn!("failed to send TaskResultAck: {}", e);
                }
            }
            crate::runtime::network::DirectRequest::Ping => {
                // 存活探测：无副作用，唯一作用是让探测方区分"对端仍在线"与
                // "对端已失联"。供故障转移的在途转发腿使用（心跳视图不可用时）。
                if let Err(e) = channel
                    .send_response(crate::runtime::network::DirectResponse::Pong)
                    .await
                {
                    tracing::warn!("failed to send Pong: {}", e);
                }
            }
        }
    }

    /// 将工作流状态请求/响应事件路由到本地 DagGossipActor。
    async fn handle_workflow_state_event<T: serde::Serialize>(&self, method: &str, value: &T) {
        let Some(ref actor_system) = self.actor_system else {
            tracing::warn!("no actor system available to handle workflow state event");
            return;
        };
        let Some(ref dag_gossip_actor_id) = self.dag_gossip_actor_id else {
            tracing::warn!("no dag gossip actor configured to handle workflow state event");
            return;
        };

        let payload = match encode(value) {
            Ok(p) => p,
            Err(e) => {
                tracing::error!("failed to encode workflow state event: {}", e);
                return;
            }
        };

        if let Err(e) = actor_system
            .call(dag_gossip_actor_id, method, payload)
            .await
        {
            tracing::error!(
                method = %method,
                error = %e,
                "failed to dispatch workflow state event to dag gossip actor"
            );
        }
    }

    /// 将远程 TaskResult 路由到本地 WorkflowActor。
    ///
    /// 统一经 `ON_TASK_RESULT` 单入口回灌：失败语义（`FailureStrategy`）与
    /// attempt fencing 均由 `WorkflowActor::on_task_result` 裁决，本路径不做
    /// scope 决策。返回值驱动执行节点的重投策略：
    /// - `false`：暂时性失败（actor 不可达 / 调用超时）——执行节点按既有
    ///   背压路径重投；
    /// - `true`：结果已被确定性受理（入账 / 裁决 / 迟到重复丢弃 / 业务拒绝）。
    ///   actor 业务 error envelope（如工作流已删除）是确定性答复，重投只会
    ///   原样再被拒，故同样返回 `true` 终止重投。
    ///
    /// 结果方向完整性归一化：Completed 载荷在配置密钥时验签剥 MAC，失败
    /// 转 Failed（origin 绝不把未验证字节交给 Python 反序列化）。
    fn settle_outcome_integrity(
        &self,
        task_id: &TaskId,
        attempt: u32,
        outcome: TaskOutcome,
    ) -> TaskOutcome {
        match outcome {
            TaskOutcome::Completed(result_payload) => {
                if self.signing_key.is_empty() {
                    TaskOutcome::Completed(result_payload)
                } else {
                    match crate::common::payload::verify(&self.signing_key, result_payload) {
                        Ok(inner) => TaskOutcome::Completed(inner),
                        Err(e) => {
                            tracing::warn!(
                                task_id = %task_id.as_str(),
                                attempt,
                                error = %e,
                                "rejecting result with invalid MAC; settling as failed"
                            );
                            TaskOutcome::Failed {
                                error: format!("result MAC verification failed: {e}"),
                                payload: Vec::new(),
                            }
                        }
                    }
                }
            }
            // 失败载荷同样经过签名：origin 侧绝不把未验证字节交给提交方
            // 反序列化（失败帧内是 pickle 异常，反序列化即可执行代码）。
            TaskOutcome::Failed { error, payload } => {
                if payload.is_empty() || self.signing_key.is_empty() {
                    TaskOutcome::Failed { error, payload }
                } else {
                    match crate::common::payload::verify(&self.signing_key, payload) {
                        Ok(inner) => TaskOutcome::Failed {
                            error,
                            payload: inner,
                        },
                        Err(e) => {
                            tracing::warn!(
                                task_id = %task_id.as_str(),
                                attempt,
                                error = %e,
                                "rejecting failure payload with invalid MAC; keeping error text only"
                            );
                            TaskOutcome::Failed {
                                error: format!("{error} (failure payload rejected: {e})"),
                                payload: Vec::new(),
                            }
                        }
                    }
                }
            }
            TaskOutcome::Cancelled => TaskOutcome::Cancelled,
        }
    }

    pub(super) async fn handle_task_result(
        &self,
        workflow_id: WorkflowId,
        task_id: TaskId,
        task_name: String,
        outcome: TaskOutcome,
        worker_node: NodeId,
        attempt: u32,
    ) -> bool {
        if workflow_id.as_str().is_empty() {
            // 直提任务的结果按 attempt fencing：比登记更旧的迟到结果不得被接受，
            // 也不得移除新 attempt 的在途登记。执行节点崩溃转移会自行推进 attempt，
            // 那种「比登记更新」的结果是当前有效结果，必须接受。
            if let Some(failover) = self.failover.as_ref() {
                let taken = failover.take_outbound_if_not_stale(task_id.as_str(), attempt);
                if taken.is_none() {
                    // None 有两种含义，必须区分处置：
                    // - 登记存在但 attempt 更新（真陈旧）→ 丢弃并确认，当前
                    //   attempt 的在途登记保留；
                    // - 登记根本不存在（转发撕裂/重复投递的残余副本）→ 丢弃
                    //   会让任务永久悬空（无重投触发、无终态发布、句柄等到
                    //   调用方超时）。缺失时接受并发布——它可能是唯一结果
                    //   副本；句柄已不存在的场景由结果泵按无句柄结果回灌
                    //   orchestrator 兜底。
                    if failover.outbound_attempt(task_id.as_str()).is_some() {
                        tracing::warn!(
                            task_id = %task_id.as_str(),
                            attempt,
                            worker = %worker_node.as_str(),
                            "rejecting stale standalone task result"
                        );
                        // 旧 attempt 已作废：确认收到以停止 executor 重试，
                        // 同时保留当前 attempt 的在途登记（不在此清除）。
                        return true;
                    }
                    tracing::warn!(
                        task_id = %task_id.as_str(),
                        attempt,
                        worker = %worker_node.as_str(),
                        "no in-flight registration for standalone result; accepting as the only copy"
                    );
                }
            }
            let outcome = self.settle_outcome_integrity(&task_id, attempt, outcome);
            self.publish_completion(
                &workflow_id,
                &task_id,
                &task_name,
                &outcome,
                &worker_node,
                attempt,
            )
            .await;
            return true;
        }

        // 远端结果按 attempt fencing：早于当前在途登记的旧结果直接确认丢弃
        // （返回 true 以停止 executor 重试），且不得清除当前 attempt 的登记。
        if let Some(failover) = self.failover.as_ref() {
            if failover
                .outbound_attempt(task_id.as_str())
                .is_some_and(|current| current > attempt)
            {
                tracing::warn!(
                    task_id = %task_id.as_str(),
                    attempt,
                    "dropping stale workflow task result (newer attempt in flight)"
                );
                return true;
            }
        }

        let Some(ref actor_system) = self.actor_system else {
            tracing::debug!("no actor system; publishing remote task result to result feed");
            let settled = self.settle_outcome_integrity(&task_id, attempt, outcome);
            self.publish_completion(
                &workflow_id,
                &task_id,
                &task_name,
                &settled,
                &worker_node,
                attempt,
            )
            .await;
            return true;
        };
        let Some(ref workflow_actor_id) = self.workflow_actor_id else {
            tracing::debug!("no workflow actor; publishing remote task result to result feed");
            let settled = self.settle_outcome_integrity(&task_id, attempt, outcome);
            self.publish_completion(
                &workflow_id,
                &task_id,
                &task_name,
                &settled,
                &worker_node,
                attempt,
            )
            .await;
            return true;
        };

        let outcome = self.settle_outcome_integrity(&task_id, attempt, outcome);
        // 回灌与本地发布共用同一份已验签结果；不复制大结果载荷。
        let is_failure = matches!(&outcome, TaskOutcome::Failed { .. });
        // 结果回灌共享核心（encode → actor call 含传输重试 → 裁决解码）。
        let verdict = ingest_task_result_verdict(
            actor_system,
            workflow_actor_id,
            &workflow_id,
            &task_id,
            &outcome,
            attempt,
            ResultSource::Remote,
        )
        .await;

        match verdict {
            // 传输级失败（actor 不可达 / 超时，共享核心已重试 3 次）：在途登记
            // 保留，返回 false 让执行节点按既有背压路径重投。
            Err(e) => {
                tracing::error!(
                    workflow_id = %workflow_id.as_str(),
                    task_id = %task_id.as_str(),
                    error = %e,
                    "failed to deliver task result to workflow actor"
                );
                false
            }
            Ok(verdict) => {
                // 编排入口已确定性受理（含 actor 业务拒绝与裁决丢失）：清除
                // 在途登记。actor 明确报错（如 NotFound / 工作流已删除）是
                // 确定性拒绝，重投只会原样再被拒——与暂时性失败（返回 false
                // 重投）不同，此处返回 true 停止执行节点重投。
                if let Some(failover) = self.failover.as_ref() {
                    failover.take_outbound_if_not_stale(task_id.as_str(), attempt);
                }
                match verdict {
                    Some(crate::runtime::workflow::FailureOutcome::Retry(task, delay_ms)) => {
                        // orchestrator 判定重试：随响应返回重派发任务，由本节点
                        // 调度器延迟入队（远端执行的 flow 任务其编排者在本节点）。
                        let scheduler = self.scheduler.clone();
                        let result_feed = self.result_feed.clone();
                        tokio::spawn(async move {
                            enqueue_with_retry(
                                scheduler,
                                vec![*task],
                                std::time::Duration::from_millis(delay_ms),
                                "orchestrator-driven retry task (remote result)",
                                &result_feed,
                            )
                            .await;
                        });
                    }
                    Some(crate::runtime::workflow::FailureOutcome::Final) => {
                        // 终局结果发布到 correctness 通道，使提交方 `Future`
                        // 解析（远端执行路径若无事件，flow 句柄无法跨节点解析）。
                        self.publish_completion(
                            &workflow_id,
                            &task_id,
                            &task_name,
                            &outcome,
                            &worker_node,
                            attempt,
                        )
                        .await;
                    }
                    Some(crate::runtime::workflow::FailureOutcome::Settled) => {
                        // 失败被守卫丢弃（过期代数 / 淘汰工作流）→ 不发布；
                        // 完成 / 取消入账 → 事件发布是提交方解析的唯一通道。
                        if !is_failure {
                            self.publish_completion(
                                &workflow_id,
                                &task_id,
                                &task_name,
                                &outcome,
                                &worker_node,
                                attempt,
                            )
                            .await;
                        }
                    }
                    Some(crate::runtime::workflow::FailureOutcome::Successors(tasks)) => {
                        // 整图提交的远端任务：后继在本节点（编排者）入队，
                        // 同时照常发布终态——提交方句柄要解析。
                        let scheduler = self.scheduler.clone();
                        let result_feed = self.result_feed.clone();
                        tokio::spawn(async move {
                            enqueue_with_retry(
                                scheduler,
                                tasks.into_iter().map(|b| *b).collect(),
                                std::time::Duration::ZERO,
                                "ready successor tasks (remote result)",
                                &result_feed,
                            )
                            .await;
                        });
                        self.publish_completion(
                            &workflow_id,
                            &task_id,
                            &task_name,
                            &outcome,
                            &worker_node,
                            attempt,
                        )
                        .await;
                    }
                    Some(crate::runtime::workflow::FailureOutcome::Superseded) => {
                        // 本代结果被 fencing 拒绝：新代结果仍在途，任何终态
                        // 发布（成功或失败）都会让提交方拿到陈旧结论。
                        tracing::debug!(
                            workflow_id = %workflow_id.as_str(),
                            task_id = %task_id.as_str(),
                            outcome = ?outcome,
                            "superseded result report ignored; newer attempt still in flight"
                        );
                    }
                    // 迟到重复失败（重试在途 / 已终态）：不发布终态——重投仍
                    // 可能到达，真实终态随后会来。
                    Some(crate::runtime::workflow::FailureOutcome::Ignored) => {
                        tracing::debug!(
                            workflow_id = %workflow_id.as_str(),
                            task_id = %task_id.as_str(),
                            outcome = ?outcome,
                            "ignored duplicate result report; not publishing terminal event"
                        );
                    }
                    // 裁决丢失（空载荷 / 解码失败）或 actor 确定性拒绝：按
                    // outcome 降级。Completed / Cancelled 仍须发布——事件是
                    // 远端结果抵达提交方的唯一通道，终态守卫吸收重复；Failed
                    // 按忽略处理，不发布（真实终态经后续结果帧到达）。
                    None => {
                        if !is_failure {
                            self.publish_completion(
                                &workflow_id,
                                &task_id,
                                &task_name,
                                &outcome,
                                &worker_node,
                                attempt,
                            )
                            .await;
                        }
                    }
                }
                true
            }
        }
    }

    /// 将远程任务结果转换为 `TaskCompletion` 并发布到 correctness 通道。
    ///
    /// 当本地无 `WorkflowActor`（如 Python `@task` 无工作流）时，
    /// 远程任务结果通过事件总线投递给 Python 层订阅者。
    /// 把已过完整性结算（verify→剥 MAC / 转 Failed）的 outcome 投递到
    /// result_feed（无 actor 的结果泵路径）。
    async fn publish_completion(
        &self,
        workflow_id: &WorkflowId,
        task_id: &TaskId,
        task_name: &str,
        outcome: &TaskOutcome,
        worker_node: &NodeId,
        attempt: u32,
    ) {
        let completion = match outcome {
            TaskOutcome::Completed(result) => TaskCompletion::Completed {
                workflow_id: workflow_id.clone(),
                task_id: task_id.clone(),
                task_name: task_name.to_string(),
                result: result.clone(),
                target_node: Some(worker_node.clone()),
                attempt,
            },
            TaskOutcome::Failed { error, payload } => TaskCompletion::Failed {
                workflow_id: workflow_id.clone(),
                task_id: task_id.clone(),
                task_name: task_name.to_string(),
                error: error.clone(),
                payload: payload.clone(),
                target_node: Some(worker_node.clone()),
                attempt,
            },
            TaskOutcome::Cancelled => TaskCompletion::Cancelled {
                workflow_id: workflow_id.clone(),
                task_id: task_id.clone(),
                task_name: task_name.to_string(),
                target_node: Some(worker_node.clone()),
                attempt,
            },
        };
        self.result_feed
            .send(TaskLifecycleEvent::Terminal(completion));
    }
}

#[cfg(test)]
#[path = "../../../../../../tests/rust/unit/runtime/workflow/worker/router.rs"]
mod tests;
