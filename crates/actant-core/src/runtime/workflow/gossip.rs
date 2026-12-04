use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;

use crate::common::{
    ActorId, GossipConfig, HeadsExchange, NodeId, WireMessage, WorkflowHead, WorkflowId,
    WorkflowStateRequest, WorkflowStateResponse, TOPIC_HEADS,
};
use crate::runtime::actor::ActorSystem;
use crate::runtime::network::Transport;
use crate::runtime::workflow::actor::workflow_methods;

/// 未完成的全量状态请求：用于重试与过期清理。
struct StateRequestState {
    target: NodeId,
    sent_at: std::time::Instant,
    attempts: u32,
}

/// 状态副本来源表：`workflow → 提供该副本的节点`。
///
/// 只在 `APPLY_FULL_STATE` 落地后写入（占位符 → 拉全量路径），供故障检测的
/// 第 6 腿判定孤儿；落后补拉不写，否则会把自驱动的工作流记成复制来的。
/// 判据与边界见 `docs/architecture/failover.md`「六条处置腿」第 6 腿。
pub(crate) type ReplicaOrigins = Arc<DashMap<WorkflowId, NodeId>>;

const STATE_REQUEST_RETRY_AFTER: Duration = Duration::from_secs(3);
const STATE_REQUEST_MAX_ATTEMPTS: u32 = 5;

/// 工作流状态复制协调器。
///
/// 只复制**快照**（DAG + 执行状态 + pending），任务结果走直连；heads 只携带
/// 计数标量用于落后判定。复制模型、分区合并与接管前提见
/// `docs/architecture/failover.md`「状态副本：接管的前提」与「分区与快照合并」。
///
/// 传输实现以 `Arc<dyn Transport>` 类型擦除注入，本类型不感知具体实现。
#[derive(Clone)]
pub struct DagGossip {
    network: Arc<dyn Transport>,
    workflow: crate::runtime::workflow::messaging::WorkflowClient,
    node_id: NodeId,
    heads_broadcast_interval: Duration,
    state_requests: Arc<DashMap<WorkflowId, StateRequestState>>,
    /// 副本来源表（与 `FailoverManager` 共享）。`None` 时孤儿判定退回只看心跳。
    replica_origins: Option<ReplicaOrigins>,
}

impl Drop for DagGossip {
    fn drop(&mut self) {
        tracing::debug!("DagGossip::drop");
    }
}

impl DagGossip {
    /// 从任意 [`Transport`] 实现创建一个 `DagGossip`。
    ///
    /// `DagGossip` 不直接持有 `Orchestrator`，而是通过 `actor_system`
    /// 向 `WorkflowActor` 发送消息，使编排器状态完全由 Actor 独占持有。
    pub fn new(
        network: Arc<dyn Transport>,
        actor_system: Arc<ActorSystem>,
        workflow_actor_id: ActorId,
        config: GossipConfig,
    ) -> Self {
        let node_id = network.node_id().clone();
        Self {
            network,
            workflow: crate::runtime::workflow::messaging::WorkflowClient::new(
                actor_system,
                workflow_actor_id,
            ),
            node_id,
            heads_broadcast_interval: Duration::from_millis(config.heads_broadcast_interval_ms),
            state_requests: Arc::new(DashMap::new()),
            replica_origins: None,
        }
    }

    /// 接入副本来源表：每次全量状态落地后记录提供方，供故障检测识别孤儿。
    pub(crate) fn with_replica_origins(mut self, origins: ReplicaOrigins) -> Self {
        self.replica_origins = Some(origins);
        self
    }

    pub fn heads_broadcast_interval(&self) -> Duration {
        self.heads_broadcast_interval
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub fn actor_system(&self) -> &Arc<ActorSystem> {
        self.workflow.system()
    }

    pub async fn broadcast_heads(&self) -> crate::common::Result<()> {
        // 一次 actor 往返取回全部活跃工作流的摘要：逐工作流各调一次时，
        // N 个活跃工作流 ⇒ N 次往返/轮（每 heads_broadcast_interval 一轮）。
        let summaries: Vec<(
            WorkflowId,
            crate::runtime::workflow::orchestrator::queries::WorkflowStateSummary,
        )> = self
            .workflow
            .call_decode(workflow_methods::LIST_STATE_SUMMARIES, ())
            .await?;
        let heads: Vec<WorkflowHead> = summaries
            .into_iter()
            .map(|(workflow_id, summary)| WorkflowHead {
                workflow_id,
                succeeded_count: summary.succeeded_count,
                total_count: summary.total_count,
                task_set_hash: summary.task_set_hash,
            })
            .collect();

        let exchange = HeadsExchange {
            node_id: self.node_id.clone(),
            heads,
        };
        let msg = WireMessage::HeadsExchange(exchange);
        let data = crate::common::wire::encode_envelope(msg)?;

        self.network.broadcast(TOPIC_HEADS, data).await
    }

    pub async fn handle_heads_exchange(
        &self,
        exchange: &HeadsExchange,
    ) -> crate::common::Result<()> {
        if exchange.node_id == self.node_id || exchange.heads.is_empty() {
            return Ok(());
        }

        // 一次 actor 往返取回全部本地摘要（与发送侧 broadcast_heads 同方法），
        // 再按 workflow_id 建索引逐个比对。逐 head 调 GET_STATE_SUMMARY 会让
        // M 节点 × N 活跃 workflow 放大成 M×N 次往返并挤占 DagGossipActor 邮箱。
        let local_summaries: Vec<(
            WorkflowId,
            crate::runtime::workflow::orchestrator::queries::WorkflowStateSummary,
        )> = self
            .workflow
            .call_decode(workflow_methods::LIST_STATE_SUMMARIES, ())
            .await?;
        let local_index: std::collections::HashMap<WorkflowId, (usize, usize, u64)> =
            local_summaries
                .into_iter()
                .map(|(id, summary)| {
                    (
                        id,
                        (
                            summary.total_count,
                            summary.succeeded_count,
                            summary.task_set_hash,
                        ),
                    )
                })
                .collect();

        for remote_head in &exchange.heads {
            // 索引里没有即视为未知工作流（下一轮 heads 重试）。比较只需计数
            // 标量 + 任务集指纹，走 summary 避免全量克隆与 4MiB 解码上限。
            match local_index.get(&remote_head.workflow_id).copied() {
                None => {
                    tracing::info!(
                        "discovered unknown workflow {} from node {}, requesting full state",
                        remote_head.workflow_id.as_str(),
                        exchange.node_id.as_str()
                    );
                    // 单个 head 的 adopt/state_request 失败不得用 `?` 中断本轮：
                    // 剩余 heads 仍需处理；丢失的 adopt 由下一轮周期 heads 广播
                    // 补偿，state_request 失败另有 retry_pending_state_requests 重试腿。
                    if let Err(e) = self
                        .workflow
                        .call_void(workflow_methods::ADOPT_WORKFLOW, &remote_head.workflow_id)
                        .await
                    {
                        tracing::warn!(
                            workflow_id = %remote_head.workflow_id.as_str(),
                            error = %e,
                            "failed to adopt discovered workflow; skipping this head"
                        );
                        continue;
                    }
                    if let Err(e) = self
                        .ensure_state_request(&remote_head.workflow_id, &exchange.node_id)
                        .await
                    {
                        tracing::warn!(
                            workflow_id = %remote_head.workflow_id.as_str(),
                            error = %e,
                            "failed to queue state request; skipping this head"
                        );
                        continue;
                    }
                }
                Some((local_total, local_succeeded, local_hash)) => {
                    // 落后判据必须同时看节点数：flow 增量提交的新节点在它**成功**
                    // 之前不会改变 succeeded_count，只看成功数会让"仍在 Running
                    // 的任务"永远复制不到对端——编排节点失联后接管方手里没有可
                    // 重调度的任务，工作流停摆。
                    // 任务集指纹：计数相同但集合分歧（宿主代码漂移未 bump
                    // version）仅比计数会结构性漏同步，不等即拉全量比对。
                    if remote_head.total_count > local_total
                        || remote_head.succeeded_count > local_succeeded
                        || remote_head.task_set_hash != local_hash
                    {
                        tracing::info!(
                            "workflow {} behind: local {}/{} < remote {}/{}, requesting state",
                            remote_head.workflow_id.as_str(),
                            local_succeeded,
                            local_total,
                            remote_head.succeeded_count,
                            remote_head.total_count
                        );
                        // 与上方 unknown 分支同口径：单个 head 的失败不得用
                        // `?` 中断本轮，剩余 heads 仍需处理；失败的请求由
                        // retry_pending_state_requests 重试腿补偿。
                        if let Err(e) = self
                            .ensure_state_request(&remote_head.workflow_id, &exchange.node_id)
                            .await
                        {
                            tracing::warn!(
                                workflow_id = %remote_head.workflow_id.as_str(),
                                error = %e,
                                "failed to queue state request; skipping this head"
                            );
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// 请求从远程节点获取完整的 DAG 状态（DAG +执行）。
    ///
    /// 请求走全局话题广播，目标节点由载荷里的 [`WorkflowStateRequest::target_node`]
    /// 指定。刻意不用「每节点一个话题」：运行期新建的话题拿不到已连接的邻居，
    /// `broadcast` 会返回成功却无人接收（接管方永远等不到状态副本）。
    pub async fn request_workflow_state(
        &self,
        workflow_id: &WorkflowId,
        target_node: &NodeId,
    ) -> crate::common::Result<()> {
        let request = WorkflowStateRequest {
            workflow_id: workflow_id.clone(),
            requesting_node: self.node_id.clone(),
            target_node: target_node.clone(),
        };
        let msg = WireMessage::WorkflowStateRequest(request);
        let data = crate::common::wire::encode_envelope(msg)?;
        let topic = crate::common::Topic::workflow_state_req();
        let sent = self.network.broadcast(topic.as_str(), data).await;
        let attempts = self
            .state_requests
            .get(workflow_id)
            .map(|entry| entry.attempts.saturating_add(1))
            .unwrap_or(1);
        self.state_requests.insert(
            workflow_id.clone(),
            StateRequestState {
                target: target_node.clone(),
                sent_at: std::time::Instant::now(),
                attempts,
            },
        );
        // 控制面稀有事件（仅在发现未知/落后的工作流时触发），info 级即可观测，
        // 否则跨节点同步一旦静默失败，唯一线索是"本地副本永远不更新"。
        tracing::info!(
            workflow = %workflow_id.as_str(),
            target = %target_node.as_str(),
            ok = sent.is_ok(),
            "sent workflow state request"
        );
        sent
    }

    /// 有界地请求全量状态：同一目标在重试间隔内不重复发送；超过次数后
    /// 清理仍为空的占位符，避免 workflow 永久停在 Loading。
    async fn ensure_state_request(
        &self,
        workflow_id: &WorkflowId,
        target_node: &NodeId,
    ) -> crate::common::Result<()> {
        let now = std::time::Instant::now();
        let should_retry = match self.state_requests.get(workflow_id) {
            Some(entry)
                if entry.target == *target_node
                    && now.duration_since(entry.sent_at) < STATE_REQUEST_RETRY_AFTER =>
            {
                None
            }
            Some(entry) if entry.attempts >= STATE_REQUEST_MAX_ATTEMPTS => Some(false),
            _ => Some(true),
        };
        match should_retry {
            None => Ok(()),
            Some(true) => self.request_workflow_state(workflow_id, target_node).await,
            Some(false) => {
                self.state_requests.remove(workflow_id);
                self.clear_empty_placeholder(workflow_id).await;
                Ok(())
            }
        }
    }

    /// 若 workflow 仍是 `Loading` 占位符，删除它以便后续重新发现。
    ///
    /// 不能用 `GET_STATE` 判 `None`：占位符带一个空 execution，`get_state`
    /// 对它返回 `Some`，旧判定恒为假，耗尽重试次数后占位符永久滞留。
    async fn clear_empty_placeholder(&self, workflow_id: &WorkflowId) {
        let is_placeholder = match self
            .workflow
            .call_decode::<bool, _>(workflow_methods::IS_PLACEHOLDER, workflow_id)
            .await
        {
            Ok(value) => value,
            Err(e) => {
                tracing::debug!(
                    workflow = %workflow_id.as_str(),
                    error = %e,
                    "placeholder check failed; keeping workflow"
                );
                false
            }
        };
        if is_placeholder {
            // 走 DISCARD_PLACEHOLDER 而非 DELETE_WORKFLOW：占位符是"暂时
            // 拉不到状态"的本地假象，写墓碑/合成终态摘要/隐藏 topic 会把
            // 网络抖动升级为本地永久淘汰。
            if let Err(e) = self
                .workflow
                .call_void(workflow_methods::DISCARD_PLACEHOLDER, workflow_id)
                .await
            {
                tracing::warn!(
                    workflow = %workflow_id.as_str(),
                    error = %e,
                    "failed to clear exhausted state-request placeholder"
                );
            }
        }
    }

    /// 周期性重试已超时但未耗尽次数的全量状态请求。
    ///
    /// 次数耗尽的条目在此一并清理并释放占位符：发现循环停止（对端失联、
    /// 不再广播该工作流）时，`ensure_state_request` 不会再次被调用，若不
    /// 在这里收尾，`state_requests` 条目与 `Loading` 占位符会永久滞留。
    pub async fn retry_pending_state_requests(&self) {
        let now = std::time::Instant::now();
        let mut due: Vec<(WorkflowId, NodeId)> = Vec::new();
        let mut exhausted: Vec<WorkflowId> = Vec::new();
        for entry in self.state_requests.iter() {
            if entry.attempts >= STATE_REQUEST_MAX_ATTEMPTS {
                exhausted.push(entry.key().clone());
            } else if now.duration_since(entry.sent_at) >= STATE_REQUEST_RETRY_AFTER {
                due.push((entry.key().clone(), entry.target.clone()));
            }
        }
        for workflow_id in exhausted {
            self.state_requests.remove(&workflow_id);
            self.clear_empty_placeholder(&workflow_id).await;
        }
        for (workflow_id, target) in due {
            if let Err(e) = self.request_workflow_state(&workflow_id, &target).await {
                tracing::warn!(
                    workflow = %workflow_id.as_str(),
                    error = %e,
                    "failed to retry workflow state request"
                );
            }
        }
    }
    /// 处理从远程节点收到的 DAG 状态请求。
    ///
    /// 全局话题上的请求只有目标节点需要响应，其余节点直接丢弃。
    pub async fn handle_workflow_state_request(
        &self,
        request: &WorkflowStateRequest,
    ) -> crate::common::Result<()> {
        if request.target_node != self.node_id {
            return Ok(());
        }
        let (dag_bytes, exec_bytes, pending_bytes, result_bytes) = self
            .workflow
            .call_decode::<Option<(Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>)>, _>(
                workflow_methods::GET_WORKFLOW_STATE_BYTES,
                &request.workflow_id,
            )
            .await?
            .unwrap_or((Vec::new(), Vec::new(), Vec::new(), Vec::new()));

        if dag_bytes.is_empty() && exec_bytes.is_empty() {
            tracing::warn!(
                workflow = %request.workflow_id.as_str(),
                requester = %request.requesting_node.as_str(),
                "no state available for requested workflow; replying nothing"
            );
            return Ok(());
        }
        tracing::info!(
            workflow = %request.workflow_id.as_str(),
            requester = %request.requesting_node.as_str(),
            dag_bytes = dag_bytes.len(),
            exec_bytes = exec_bytes.len(),
            "replying with workflow state snapshot"
        );

        let response = WorkflowStateResponse {
            workflow_id: request.workflow_id.clone(),
            target_node: request.requesting_node.clone(),
            dag: if dag_bytes.is_empty() {
                None
            } else {
                Some(dag_bytes)
            },
            execution: if exec_bytes.is_empty() {
                None
            } else {
                Some(exec_bytes)
            },
            pending: if pending_bytes.is_empty() {
                None
            } else {
                Some(pending_bytes)
            },
            results: if result_bytes.is_empty() {
                None
            } else {
                Some(result_bytes)
            },
        };
        let msg = WireMessage::WorkflowStateResponse(response);
        let data = crate::common::wire::encode_envelope(msg)?;
        let topic = crate::common::Topic::workflow_state_resp();
        let sent = self.network.broadcast(topic.as_str(), data).await;
        tracing::info!(
            workflow = %request.workflow_id.as_str(),
            target = %request.requesting_node.as_str(),
            ok = sent.is_ok(),
            "sent workflow state response"
        );
        sent
    }

    /// 处理从远程节点收到的 DAG 状态响应。
    ///
    /// 全局话题上的响应只有目标节点需要应用，其余节点直接丢弃
    /// （响应可能携带完整的 DAG/执行快照，不应落到无关节点上）。
    pub async fn handle_workflow_state_response(
        &self,
        response: &WorkflowStateResponse,
    ) -> crate::common::Result<()> {
        if response.target_node != self.node_id {
            return Ok(());
        }
        if response.dag.is_none() && response.execution.is_none() {
            tracing::warn!(
                "incomplete state response for workflow {}, cannot restore",
                response.workflow_id.as_str()
            );
            return Ok(());
        }

        // 提供方 = 本次请求的目标节点。只有「占位符 → 拉全量」路径记入来源表
        // （`adopted` 来自 IS_PLACEHOLDER 的调用前探测）；落后补拉不记，理由见
        // `docs/architecture/failover.md`「六条处置腿」第 6 腿。
        let adopted = self
            .workflow
            .call_decode::<bool, _>(workflow_methods::IS_PLACEHOLDER, &response.workflow_id)
            .await
            .unwrap_or(false);
        let provider = self
            .state_requests
            .get(&response.workflow_id)
            .map(|entry| entry.target.clone());
        self.workflow
            .call_void(
                workflow_methods::APPLY_FULL_STATE,
                (
                    &response.workflow_id,
                    response.dag.clone(),
                    response.execution.clone(),
                    response.pending.clone(),
                    response.results.clone(),
                ),
            )
            .await?;
        // `restore_workflow_from_bytes` 对不完整/损坏快照整份拒绝（保留
        // Loading 占位符）。占位符仍是 Loading 时不得记为已恢复：保留
        // `state_requests` 让重试腿继续拉全量，也不写 `replica_origins`
        //（副本并未落地，否则第 6 腿会把它当有效副本）。
        let still_placeholder = self
            .workflow
            .call_decode::<bool, _>(workflow_methods::IS_PLACEHOLDER, &response.workflow_id)
            .await
            .unwrap_or(false);
        if still_placeholder {
            tracing::warn!(
                workflow = %response.workflow_id.as_str(),
                "workflow state response rejected (incomplete or corrupt snapshot); \
                 keeping placeholder and state request for retry"
            );
            return Ok(());
        }
        self.state_requests.remove(&response.workflow_id);
        if let (Some(origins), Some(provider), true) =
            (self.replica_origins.as_ref(), provider, adopted)
        {
            origins.insert(response.workflow_id.clone(), provider);
        }

        tracing::info!(
            "restored workflow {} from remote state response",
            response.workflow_id.as_str()
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/workflow/gossip.rs"]
mod tests;
