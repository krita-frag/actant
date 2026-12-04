//! Workflow 子系统的 Actor 化入口。
//!
//! 工作流核心组件（`Orchestrator` / `Scheduler` / `FailoverManager` /
//! `DagGossip`）均以 Actor 形式运行，享有与其它 Actor 一致的监督、持久化、
//! 远程调用能力。
//!
//! Actor 状态分布：
//! - `WorkflowActor` 独占持有 `Orchestrator`；
//! - `DagGossipActor` 通过 `ActorSystem` 向 `WorkflowActor` 发送消息，
//!   不直接持有 `Orchestrator`；`FailoverManager` 由后台循环直驱，
//!   不经 Actor 消息面。
//!
//! 外部代码通过 `Runtime::actor_system()` + `Runtime::workflow_actor_id()`
//! 与这些 Actor 交互。
//!
//! 任务队列不在此列：它是进程内共享的 `TaskQueue`（见
//! [`crate::runtime::workflow::scheduler`]），不经 Actor 消息协议。

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::common::{
    ActantError, ActorMessage, ActorMessageResult, Result, TaskDefinition, TaskId, TaskOutcome,
    WorkflowId, WorkflowInvocation,
};
use crate::runtime::actor::Actor;
use crate::runtime::workflow::messaging::{decode, encode, ok_result, payload_result};
use crate::runtime::workflow::{Dag, DagGossip, DagNode, Orchestrator, WaitCondition};

/// 可序列化的任务完成响应。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskCompletionResponse {
    pub workflow_terminal: bool,
    pub ready_successors: Vec<TaskDefinition>,
}

pub const WORKFLOW_ACTOR_TYPE: &str = "WorkflowActor";

/// 任务结果回灌的裁决结果（[`WorkflowActor::on_task_result`] 的返回）。
///
/// 调用方据此决定后续动作：本地完成通道取完成响应；结果回灌路径取重试
/// 任务（入队调度器）或终局/忽略标志（是否向提交方发布结果事件）。
enum TaskResultIngest {
    /// 任务完成且未被 fencing 拒绝：本地 `COMPLETE_TASK` 消息通道的响应载荷。
    Completed(TaskCompletionResponse),
    /// orchestrator 驱动重试：调用方须把任务入队调度器（延迟 `1` 毫秒）。
    Retry(Box<TaskDefinition>, u64),
    /// 终局失败：调用方应向提交方发布失败终态。
    FinalFailure,
    /// 忽略的迟到重复失败：不得发布终态、不得结算句柄（结果回灌是
    /// at-least-once，重复失败是常态——与终局的区分见 `FailureOutcome`）。
    Ignored,
    /// 完成 / 取消已入账，或迟到结果被淘汰守卫丢弃：无动作。
    Settled,
    /// 结果所属派发代数已被放弃（fencing 拒绝）：不推进状态，但新一代结果
    /// 仍在途，调用方必须保持提交方句柄等待。
    Superseded,
}

/// 结果回灌来源。仅用于日志与指标，不参与任何状态语义决策——状态推进
/// 只由 `outcome` 与 orchestrator 内部状态（终态守卫、attempt fencing、
/// failure_strategy）决定。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResultSource {
    /// 本节点产生（flow 本地回灌，`COMPLETE_TASK` 消息通道）。
    Local,
    /// 执行节点经 TaskResult 直连回传（router）。
    Remote,
}

/// WorkflowActor 支持的方法名。
pub mod workflow_methods {
    pub const SUBMIT: &str = "submit";
    pub const SUBMIT_WITH_TIMEOUT: &str = "submit_with_timeout";
    /// 整图提交并启动：返回根任务定义（调用方负责入队）。
    ///
    /// 与 `SUBMIT` 的分工：`SUBMIT` 只建空壳（flow 逐节点增量提交的起点），
    /// 本方法接收完整 DAG 并在同一次写入内置 Running。
    pub const SUBMIT_DAG: &str = "submit_dag";
    pub const COMPLETE_TASK: &str = "complete_task";
    /// 增量加入单个节点（flow 提交路径）。
    pub const ADD_NODE: &str = "add_node";
    /// 批量增量加入节点（flow 扇出提交）：一次登记 + 一次 journal 批次。
    ///
    /// 载荷 `(WorkflowId, Vec<(DagNode, Vec<TaskId>)>)`，响应为等长的
    /// `Vec<AddNodeOutcome>`。
    pub const ADD_NODES: &str = "add_nodes";
    /// 取消整个工作流（flow 失败兜底 / 控制面出口）。
    pub const CANCEL_WORKFLOW: &str = "cancel_workflow";
    /// 以 Failed 终态结束工作流并保留错误（flow 函数体异常）。
    pub const FAIL_WORKFLOW: &str = "fail_workflow";
    /// 封口工作流节点集（flow 函数体返回信号）。
    pub const SEAL_WORKFLOW: &str = "seal_workflow";
    /// 单条任务结果回灌入口（远端直连、gossip 与重试路径）。
    ///
    /// 本地结果泵按批走 [`workflow_methods::ON_TASK_RESULTS_BATCH`]，两条入口
    /// 共用同一套裁决与副作用。
    pub const ON_TASK_RESULT: &str = "on_task_result";
    /// 批量任务结果回灌（结果泵合并 K 条终态，一次 actor 调用 + 一次
    /// journal 提交）。载荷为 `Vec<(WorkflowId, TaskId, TaskOutcome, u32,
    /// ResultSource)>`，响应为等长的 `Vec<Option<FailureOutcome>>`；单个条目
    /// 的编排错误不终止整批，对应位置返回 `None`（调用方按无裁决结算）。
    pub const ON_TASK_RESULTS_BATCH: &str = "on_task_results_batch";
    pub const MARK_TASK_RUNNING: &str = "mark_task_running";
    /// 任务被本地 Worker 接受执行（派发事件，Worker fire-and-forget 上报）。
    pub const TASK_DISPATCHED: &str = "task_dispatched";
    pub const GET_STATE: &str = "get_state";
    /// 工作流是否仍是 gossip 恢复期的 `Loading` 占位符。
    pub const IS_PLACEHOLDER: &str = "is_placeholder";
    /// 状态摘要（暴露面）：只含 state/error/计数，不搬任务结果字节。
    pub const GET_STATE_SUMMARY: &str = "get_state_summary";
    /// 全部活跃工作流的状态摘要（heads 交换用，单次往返）。
    pub const LIST_STATE_SUMMARIES: &str = "list_state_summaries";
    /// DAG 结构快照（暴露面）：不含 payload，见
    /// [`crate::runtime::workflow::orchestrator::DagSnapshot`]。
    pub const GET_DAG: &str = "get_dag";
    /// 尚未开始执行的节点及其未满足的上游（诊断面，见
    /// [`crate::runtime::workflow::orchestrator::PendingNode`]）。
    pub const PENDING_NODES: &str = "pending_nodes";
    /// 事件历史读取（审计出口）。
    pub const GET_HISTORY: &str = "get_history";
    pub const ACTIVE_WORKFLOW_IDS: &str = "active_workflow_ids";
    /// 枚举全部（含已完成/历史）工作流（存储遍历 + 活跃并集）。
    pub const ALL_WORKFLOW_IDS: &str = "all_workflow_ids";
    pub const ADOPT_WORKFLOW: &str = "adopt_workflow";
    pub const DELETE_WORKFLOW: &str = "delete_workflow";
    pub const DISCARD_PLACEHOLDER: &str = "discard_placeholder";
    pub const REMOVE_ACTIVE_WORKFLOW: &str = "remove_active_workflow";
    pub const GET_WORKFLOW_STATE_BYTES: &str = "get_workflow_state_bytes";
    pub const APPLY_FULL_STATE: &str = "apply_full_state";
    pub const RESCHEDULE_INCOMPLETE_TASKS: &str = "reschedule_incomplete_tasks";
    /// 注册持久化等待点（signal / timer 条件）。
    pub const REGISTER_WAIT_POINT: &str = "register_wait_point";
    /// 递交信号唤醒等待点（Signals 的 orchestrator 单入口）。
    pub const SIGNAL_WAIT_POINT: &str = "signal_wait_point";
    /// 恢复挂起：唤醒该工作流所有 `Suspend` 等待点（单入口）。
    pub const RESUME_SUSPENDED: &str = "resume_suspended";
    /// 解析（首次记录 / 重放命中）确定性上下文值。
    pub const RESOLVE_CONTEXT_VALUE: &str = "resolve_context_value";
    /// 只读查询已记录的上下文值（`None` = 未记录，不写历史）。
    pub const GET_CONTEXT_VALUE: &str = "get_context_value";
}

/// 封装 `Orchestrator` 的 Actor，负责 DAG 提交、执行推进与状态查询。
///
/// 后台循环（超时监控、定期落盘）由 `on_start` 启动、`on_stop` 取消，
/// Actor 生命周期与后台任务生命周期严格绑定。
pub struct WorkflowActor {
    orchestrator: Orchestrator,
    /// 超时监控的 cancel 句柄。`None` 表示尚未启动或已停止。
    timeout_cancel: Option<tokio::sync::watch::Sender<bool>>,
    /// 定期落盘的 cancel 句柄。
    persist_cancel: Option<tokio::sync::watch::Sender<bool>>,
}

impl WorkflowActor {
    pub fn new(orchestrator: Orchestrator) -> Self {
        Self {
            orchestrator,
            timeout_cancel: None,
            persist_cancel: None,
        }
    }

    /// 任务结果回灌唯一入口。
    ///
    /// 两条路径（本地完成通道 / 远端 TaskResult 直连）全部收敛于此：
    /// attempt fencing、失败语义（`FailureStrategy`）决策、终态推进均在此处
    /// 统一定夺，调用方不再各自决定。gossip 不复制任务结果——它只传工作流
    /// 快照，结果唯一权威来源是执行方的这次回灌。
    ///
    /// - **attempt fencing**：`attempt` 为结果所属派发代数。入口先经
    ///   `Orchestrator::result_attempt_accepted` 做唯一接受决策，过期代数的
    ///   结果直接丢弃（返回 `Settled`，不推进状态、不发事件）。两条回灌路径
    ///   都必须携带派发代数：本地完成通道与 Python 上报取 `TaskDefinition` /
    ///   结果事件的 attempt，远端直连取 `DirectRequest::TaskResult.attempt`。
    ///   入口参数是**必填**的 u32，
    ///   没有「传 None 即放行」的旁路。DAG 写入方法内部的 fencing 校验保留为
    ///   防绕过的最终防线（recover 重放不经本入口，按 `None` 跳过校验）。
    ///
    /// - **失败语义统一裁决**：失败先经 `Orchestrator::handle_task_failure`
    ///   做重试裁决（节点 RetryPolicy 有余量 → 重置任务并返回重派发
    ///   定义）；余量耗尽才按工作流级失败语义处理（`FailureStrategy`），
    ///   最终效果由 `failure_strategy` 决定：
    ///   FailFast → 首个任务失败即工作流 Failed；Continue → 任务标 Failed，
    ///   待全部任务终态且有失败时工作流 Failed。理由：到达 orchestrator 的
    ///   失败已是重试耗尽后的最终结果（flow 任务的 worker 层重试已在派发侧
    ///   剥离，核心不存在绕过工作流失败语义的重试路径）。
    ///
    /// - `source` 仅用于日志与指标，不影响状态语义。
    ///
    /// 返回 `TaskResultIngest::Completed` 仅当 outcome 为 `Completed` 且未被
    /// fencing 拒绝（本地 `COMPLETE_TASK` 消息通道的响应载荷）；重试裁决返回
    /// `Retry`；终局失败返回 `FinalFailure`；被忽略的迟到重复失败返回
    /// `Ignored`；其余（取消入账 / fencing 拒绝 / 淘汰守卫）返回 `Settled`。
    async fn on_task_result(
        &mut self,
        workflow_id: &WorkflowId,
        task_id: &TaskId,
        outcome: TaskOutcome,
        attempt: u32,
        source: ResultSource,
    ) -> Result<TaskResultIngest> {
        tracing::debug!(
            workflow = %workflow_id.as_str(),
            task = %task_id.as_str(),
            source = ?source,
            attempt = ?attempt,
            "task result ingested via unified on_task_result entry"
        );
        // attempt fencing 唯一决策点：过期代数的结果在此丢弃。与「已入账」
        // 区分开——新一代结果仍在途，调用方不得结算句柄。
        if !self
            .orchestrator
            .result_attempt_accepted(workflow_id, task_id, attempt)
        {
            return Ok(TaskResultIngest::Superseded);
        }
        // 迟到结果守卫：工作流已按 retention 淘汰（slot 消失、终态摘要仍在）
        // 时，结果属于已终结的历史——orchestrator 对缺失 slot 一律返回
        // NotFound，若照常上抛，执行侧会把响应归类为「origin 拒绝」进入
        // 重投队列，而重投循环对确定性拒绝没有终结条件（每次重投都是一次
        // origin 直连 + actor 往返的常驻负载）。此处按终局 Settled 处理，
        // 语义对齐 complete_task 内部 can_transition_task 拒绝时的 skipped：
        // 不推进状态、不发事件。「从未存在」的工作流不走此守卫，NotFound
        // 照常上抛以暴露路由错误。
        if !self.orchestrator.has_workflow(workflow_id)
            && self.orchestrator.has_evicted_summary(workflow_id)
        {
            tracing::debug!(
                workflow = %workflow_id.as_str(),
                task = %task_id.as_str(),
                "late result for evicted workflow; settling without state transition"
            );
            return Ok(TaskResultIngest::Settled);
        }
        match outcome {
            TaskOutcome::Completed(result) => {
                // 结果从此处进入编排：转成 `Arc` 后由任务状态与 journal 事件
                // 共享，避免大结果在完成路径上被复制。
                let result = std::sync::Arc::new(result);
                let (ready, workflow_terminal) = self
                    .orchestrator
                    .on_task_completed(workflow_id, task_id, result, Some(attempt))
                    .await?;
                Ok(TaskResultIngest::Completed(TaskCompletionResponse {
                    workflow_terminal,
                    ready_successors: ready,
                }))
            }
            TaskOutcome::Failed { error, .. } => {
                match self
                    .orchestrator
                    .handle_task_failure(workflow_id, task_id, error, Some(attempt))
                    .await?
                {
                    crate::runtime::workflow::FailureOutcome::Retry(task, delay_ms) => {
                        Ok(TaskResultIngest::Retry(task, delay_ms))
                    }
                    crate::runtime::workflow::FailureOutcome::Final => {
                        Ok(TaskResultIngest::FinalFailure)
                    }
                    crate::runtime::workflow::FailureOutcome::Ignored => {
                        Ok(TaskResultIngest::Ignored)
                    }
                    crate::runtime::workflow::FailureOutcome::Settled => {
                        Ok(TaskResultIngest::Settled)
                    }
                    // handle_task_failure 永不返回 Superseded（仅入口 fencing
                    // 产生）；保持映射完整，避免新增裁决变体时静默漏处理。
                    crate::runtime::workflow::FailureOutcome::Superseded => {
                        Ok(TaskResultIngest::Superseded)
                    }
                    // 失败路径不推进后继（FailFast 终结 / Continue 级联取消），
                    // 因此不会产生 Successors。
                    crate::runtime::workflow::FailureOutcome::Successors(_) => {
                        Ok(TaskResultIngest::Settled)
                    }
                }
            }
            TaskOutcome::Cancelled => {
                self.orchestrator.cancel_task(workflow_id, task_id).await?;
                Ok(TaskResultIngest::Settled)
            }
        }
    }

    /// 把内部裁决映射为回传给调用方的线上裁决。
    ///
    /// 单条与批量回灌共用，避免两条路径对 `Completed` 的后继处理出现分歧。
    fn verdict_of(ingest: TaskResultIngest) -> crate::runtime::workflow::FailureOutcome {
        use crate::runtime::workflow::FailureOutcome;
        match ingest {
            TaskResultIngest::Retry(task, delay_ms) => FailureOutcome::Retry(task, delay_ms),
            TaskResultIngest::FinalFailure => FailureOutcome::Final,
            TaskResultIngest::Ignored => FailureOutcome::Ignored,
            TaskResultIngest::Superseded => FailureOutcome::Superseded,
            TaskResultIngest::Completed(response) => {
                // 图在提交时已声明（整图提交）：后继此刻就存在，必须随裁决
                // 返回给调用方入队。flow 的增量图此处恒为空——后继要等 flow
                // 体在下一次 submit 时才登记。
                if response.ready_successors.is_empty() {
                    FailureOutcome::Settled
                } else {
                    FailureOutcome::Successors(
                        response
                            .ready_successors
                            .into_iter()
                            .map(Box::new)
                            .collect(),
                    )
                }
            }
            TaskResultIngest::Settled => FailureOutcome::Settled,
        }
    }
}

#[async_trait]
impl Actor for WorkflowActor {
    fn actor_type(&self) -> &str {
        WORKFLOW_ACTOR_TYPE
    }

    async fn on_start(&mut self) -> Result<()> {
        // 启动超时监控与定期落盘循环。
        // 句柄存入 self，on_stop 时发送 cancel 信号。
        self.timeout_cancel = Some(self.orchestrator.start_time_watcher());
        self.persist_cancel = Some(self.orchestrator.start_persist_flush());
        Ok(())
    }

    async fn on_stop(&mut self) -> Result<()> {
        if let Some(tx) = self.timeout_cancel.take() {
            // send 失败仅当 receiver 已 drop（子任务已退出），无需通知。
            let _ = tx.send(true);
        }
        if let Some(tx) = self.persist_cancel.take() {
            // 同上：子任务已退出时 send 返回 Err，丢弃合理。
            let _ = tx.send(true);
        }
        // 释放 park 中的等待点等待者：`wait_wait_point` 的无限等待语义使等待者
        // 可能永不返回，关停时不唤醒会挂住进程退出（park 方可能是主线程）。
        self.orchestrator.release_all_wait_point_waiters();
        // 停止前同步落盘所有脏状态，确保 graceful shutdown 不丢数据。
        if let Err(e) = self.orchestrator.flush_dirty().await {
            let node = self
                .orchestrator
                .node_id()
                .map(|n| n.as_str().to_string())
                .unwrap_or_else(|| "<unknown>".to_string());
            tracing::warn!(
                node = %node,
                error = %e,
                "WorkflowActor on_stop flush_dirty failed"
            );
        }
        Ok(())
    }

    async fn handle_message(&mut self, msg: ActorMessage) -> Result<ActorMessageResult> {
        let msg_id = msg.id.clone();
        match msg.method.as_str() {
            workflow_methods::SUBMIT => {
                let (workflow_id, dag, invocation): (WorkflowId, Dag, Option<WorkflowInvocation>) =
                    decode(&msg.payload)?;
                // actor 协议只承载「空 DAG 外壳 + 逐节点 ADD_NODE」的增量提交
                // （Python 生产路径）。整图提交是 Rust 嵌入方的直连路径
                // （`Orchestrator::submit_dag`，不经 actor）：此处若静默登记
                // 整图，工作流会停在 Pending 且无人派发、重启后才被 recover
                // 捡起——显式拒绝而非无声空档。
                if dag.node_count() > 0 {
                    return Err(crate::common::ActantError::InvalidState(format!(
                        "actor SUBMIT only accepts an empty workflow shell, workflow {} carries {} node(s); full-DAG submission is the direct-embedder path (Orchestrator::submit_dag)",
                        workflow_id.as_str(),
                        dag.node_count()
                    )));
                }
                self.orchestrator
                    .submit_with_invocation(workflow_id, dag, invocation)
                    .await?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::SUBMIT_WITH_TIMEOUT => {
                let (workflow_id, dag, timeout_ms, invocation): (
                    WorkflowId,
                    Dag,
                    u64,
                    Option<WorkflowInvocation>,
                ) = decode(&msg.payload)?;
                // 与 SUBMIT 同契约：拒绝非空 DAG（见上）。
                if dag.node_count() > 0 {
                    return Err(crate::common::ActantError::InvalidState(format!(
                        "actor SUBMIT_WITH_TIMEOUT only accepts an empty workflow shell, workflow {} carries {} node(s); full-DAG submission is the direct-embedder path (Orchestrator::submit_dag)",
                        workflow_id.as_str(),
                        dag.node_count()
                    )));
                }
                self.orchestrator
                    .submit_with_timeout_and_invocation(workflow_id, dag, timeout_ms, invocation)
                    .await?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::SUBMIT_DAG => {
                // 不带 invocation：声明式 DAG 由内核自己推进，不是 flow
                // 重放目标——带 invocation 会让 `host_flows` 试图用 flow 函数体
                // 重建它，等于对同一张图二次提交节点。
                let (workflow_id, dag, timeout_ms): (WorkflowId, Dag, Option<u64>) =
                    decode(&msg.payload)?;
                // 整图提交 + 启动是一次原子的内核操作：根任务随响应返回，
                // 由绑定层推入与 `submit_task` 相同的调度通道，避免 Python 侧
                // 逐节点增量提交（每节点一次 append）。
                let roots = self
                    .orchestrator
                    .submit_dag(workflow_id, dag, timeout_ms, None)
                    .await?;
                Ok(payload_result(msg_id, encode(&roots)?))
            }
            workflow_methods::COMPLETE_TASK => {
                // 提交侧已对大结果引用化；此处兜底拦截未引用化的超大载荷（如
                // blob store 不可用时），给出可操作错误而非裸解码失败。
                if msg.payload.len() > crate::common::serialization::MAX_DECODE_SIZE {
                    return Err(ActantError::Serialization(format!(
                        "COMPLETE_TASK payload ({} bytes) exceeds the {} byte actor-message \
                         limit; results larger than this must be sent as blob Refs",
                        msg.payload.len(),
                        crate::common::serialization::MAX_DECODE_SIZE
                    )));
                }
                let (workflow_id, task_id, result, attempt): (WorkflowId, TaskId, Vec<u8>, u32) =
                    decode(&msg.payload)?;
                // 本地完成通道：经唯一入口回灌。fencing 拒绝或非完成结果时
                // 返回空响应（与拒绝路径的响应形状一致）。
                let response = match self
                    .on_task_result(
                        &workflow_id,
                        &task_id,
                        TaskOutcome::Completed(result),
                        attempt,
                        ResultSource::Local,
                    )
                    .await?
                {
                    TaskResultIngest::Completed(response) => response,
                    _ => TaskCompletionResponse {
                        workflow_terminal: false,
                        ready_successors: vec![],
                    },
                };
                Ok(payload_result(msg_id, encode(&response)?))
            }
            workflow_methods::ADD_NODE => {
                let (workflow_id, node, deps): (WorkflowId, DagNode, Vec<TaskId>) =
                    decode(&msg.payload)?;
                let outcome = self.orchestrator.add_node(&workflow_id, node, deps).await?;
                Ok(payload_result(msg_id, encode(&outcome)?))
            }
            workflow_methods::ADD_NODES => {
                let (workflow_id, nodes): (WorkflowId, Vec<(DagNode, Vec<TaskId>)>) =
                    decode(&msg.payload)?;
                let outcomes = self.orchestrator.add_nodes(&workflow_id, nodes).await?;
                Ok(payload_result(msg_id, encode(&outcomes)?))
            }
            workflow_methods::CANCEL_WORKFLOW => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                self.orchestrator.cancel(&workflow_id).await?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::FAIL_WORKFLOW => {
                let (workflow_id, error): (WorkflowId, String) = decode(&msg.payload)?;
                self.orchestrator.fail_workflow(&workflow_id, error).await?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::SEAL_WORKFLOW => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                self.orchestrator.seal_workflow(&workflow_id).await?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::ON_TASK_RESULT => {
                let (workflow_id, task_id, outcome, attempt, source): (
                    WorkflowId,
                    TaskId,
                    TaskOutcome,
                    u32,
                    ResultSource,
                ) = decode(&msg.payload)?;
                // 三态裁决随响应返回：Retry 由调用方入队调度器（gossip 路径
                // 忽略——重复失败已在直连/本地路径裁决）；Final 触发终态发布；
                // Ignored / Settled 无发布动作（迟到重复失败不得被当作终局——
                // 结果回灌是 at-least-once）。线上格式直接复用 `FailureOutcome`。
                let verdict = Self::verdict_of(
                    self.on_task_result(&workflow_id, &task_id, outcome, attempt, source)
                        .await?,
                );
                Ok(payload_result(msg_id, encode(&verdict)?))
            }
            workflow_methods::ON_TASK_RESULTS_BATCH => {
                let results: Vec<(WorkflowId, TaskId, TaskOutcome, u32, ResultSource)> =
                    decode(&msg.payload)?;
                // 整批在同一 journal 作用域内推进：逐条结算产生的
                // `TaskCompleted` / 工作流终态事件在出作用域后合并成一次
                // `append_events`，Sync 模式下每批只付一次 fsync。单个条目的
                // 编排错误不影响同批其余结果（对应位置返回 None）。
                let verdicts = crate::runtime::workflow::orchestrator::JOURNAL_BATCH
                    .scope(std::cell::RefCell::new(Vec::new()), async {
                        let mut verdicts = Vec::with_capacity(results.len());
                        for (workflow_id, task_id, outcome, attempt, source) in results {
                            match self
                                .on_task_result(
                                    &workflow_id,
                                    &task_id,
                                    outcome,
                                    attempt,
                                    source,
                                )
                                .await
                            {
                                Ok(ingest) => verdicts.push(Some(Self::verdict_of(ingest))),
                                Err(e) => {
                                    tracing::warn!(
                                        workflow = %workflow_id.as_str(),
                                        task = %task_id.as_str(),
                                        error = %e,
                                        "batched task result ingest failed; no verdict for this entry"
                                    );
                                    verdicts.push(None);
                                }
                            }
                        }
                        self.orchestrator.flush_journal_batch();
                        verdicts
                    })
                    .await;
                Ok(payload_result(msg_id, encode(&verdicts)?))
            }
            workflow_methods::MARK_TASK_RUNNING => {
                let (workflow_id, task_id): (WorkflowId, TaskId) = decode(&msg.payload)?;
                self.orchestrator
                    .mark_task_running(&workflow_id, &task_id)?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::TASK_DISPATCHED => {
                let (workflow_id, task_id): (WorkflowId, TaskId) = decode(&msg.payload)?;
                self.orchestrator
                    .log_task_dispatched(&workflow_id, &task_id);
                Ok(ok_result(msg_id))
            }
            workflow_methods::GET_STATE => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                let state = self.orchestrator.get_state(&workflow_id);
                // 响应载荷经 actor 消息通道的 4MiB 解码上限：总结果超限时提前
                // 拒绝并给出可操作指引，而不是让 Python 侧 `get_workflow_state()`
                // 收到一个不含规避路径的解码错误。
                let encoded = encode(&state)?;
                if encoded.len() > crate::common::serialization::MAX_DECODE_SIZE {
                    return Err(ActantError::Serialization(format!(
                        "workflow {} state ({} bytes) exceeds the {} byte actor-message limit; \
                         query large values via get_task_result / blob Refs instead",
                        workflow_id.as_str(),
                        encoded.len(),
                        crate::common::serialization::MAX_DECODE_SIZE
                    )));
                }
                Ok(payload_result(msg_id, encoded))
            }
            workflow_methods::IS_PLACEHOLDER => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                let placeholder = self.orchestrator.is_placeholder(&workflow_id);
                Ok(payload_result(msg_id, encode(&placeholder)?))
            }
            workflow_methods::GET_STATE_SUMMARY => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                let summary = self.orchestrator.state_summary(&workflow_id);
                Ok(payload_result(msg_id, encode(&summary)?))
            }
            workflow_methods::LIST_STATE_SUMMARIES => {
                let summaries: Vec<(
                    WorkflowId,
                    crate::runtime::workflow::orchestrator::queries::WorkflowStateSummary,
                )> = self
                    .orchestrator
                    .active_workflow_ids()
                    .into_iter()
                    .filter_map(|id| self.orchestrator.state_summary(&id).map(|s| (id, s)))
                    .collect();
                Ok(payload_result(msg_id, encode(&summaries)?))
            }
            workflow_methods::GET_DAG => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                let snapshot = self.orchestrator.dag_snapshot(&workflow_id);
                Ok(payload_result(msg_id, encode(&snapshot)?))
            }
            workflow_methods::PENDING_NODES => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                let pending = self.orchestrator.pending_nodes(&workflow_id);
                Ok(payload_result(msg_id, encode(&pending)?))
            }
            workflow_methods::GET_HISTORY => {
                let (workflow_id, after): (
                    WorkflowId,
                    Option<crate::runtime::state::log::EventId>,
                ) = decode(&msg.payload)?;
                let entries = self.orchestrator.workflow_history(&workflow_id, after);
                // 只回传不透明载荷与 ID；kind/task_id/error 由 PyO3 边界解码，
                // 避免把 LogEntry 布局变成跨语言契约。
                let slim: Vec<(crate::runtime::state::log::EventId, Vec<u8>)> =
                    entries.into_iter().map(|e| (e.id, e.payload)).collect();
                Ok(payload_result(msg_id, encode(&slim)?))
            }
            workflow_methods::ACTIVE_WORKFLOW_IDS => {
                let ids = self.orchestrator.active_workflow_ids();
                Ok(payload_result(msg_id, encode(&ids)?))
            }
            workflow_methods::ALL_WORKFLOW_IDS => {
                let ids = self.orchestrator.all_workflow_ids().await;
                Ok(payload_result(msg_id, encode(&ids)?))
            }
            workflow_methods::ADOPT_WORKFLOW => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                self.orchestrator.adopt_workflow(&workflow_id).await?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::DELETE_WORKFLOW => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                self.orchestrator.delete_workflow(&workflow_id).await;
                Ok(ok_result(msg_id))
            }
            workflow_methods::DISCARD_PLACEHOLDER => {
                // 占位符释放走独立原语：见 Orchestrator::discard_placeholder
                // 与 evict_workflow 的语义差异注释。
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                self.orchestrator.discard_placeholder(&workflow_id).await;
                Ok(ok_result(msg_id))
            }
            workflow_methods::REMOVE_ACTIVE_WORKFLOW => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                self.orchestrator.remove_active_workflow(&workflow_id);
                Ok(ok_result(msg_id))
            }
            workflow_methods::GET_WORKFLOW_STATE_BYTES => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                // 占位符（接管方 adopt 后、副本落地前）不应答复制请求：把
                // 空 Dag/空 execution 序列化出的非空字节应答会被请求方
                // restore_workflow 覆盖占位符为「空 Ready」，既丢数据又使
                // clear_empty_placeholder 永远无法清理。返回错误让请求方
                // 重试其他持有真实副本的对端。
                if self.orchestrator.is_placeholder(&workflow_id) {
                    return Err(ActantError::NotFound(format!(
                        "workflow {} is a takeover placeholder here; state copy not yet received",
                        workflow_id.as_str()
                    )));
                }
                let snapshot = self
                    .orchestrator
                    .get_workflow_state_bytes(&workflow_id)
                    .await;
                // 与 GET_STATE 同款守卫：接管快照（dag+exec+pending+results）
                // 超 actor 消息 4MiB 上限时，远端 decode 必然失败且只表现为
                // 无响应 → 重试耗尽 → 占位符清除，工作流停摆。这里对编码后
                // 的载荷提前拒绝并给出可操作指引，让失败确定性可见。
                let encoded = encode(&snapshot)?;
                if encoded.len() > crate::common::serialization::MAX_DECODE_SIZE {
                    return Err(ActantError::Serialization(format!(
                        "workflow {} takeover snapshot ({} bytes) exceeds the {} byte \
                         actor-message limit; failover cannot hand over this workflow via \
                         gossip; reduce stored results (use blob Refs) or split the workflow",
                        workflow_id.as_str(),
                        encoded.len(),
                        crate::common::serialization::MAX_DECODE_SIZE
                    )));
                }
                Ok(payload_result(msg_id, encoded))
            }
            workflow_methods::APPLY_FULL_STATE => {
                let (workflow_id, dag_bytes, exec_bytes, pending_bytes, results_bytes): (
                    WorkflowId,
                    Option<Vec<u8>>,
                    Option<Vec<u8>>,
                    Option<Vec<u8>>,
                    Option<Vec<u8>>,
                ) = decode(&msg.payload)?;
                self.orchestrator
                    .restore_workflow_from_bytes(
                        &workflow_id,
                        dag_bytes,
                        exec_bytes,
                        pending_bytes,
                        results_bytes,
                    )
                    .await;
                Ok(ok_result(msg_id))
            }
            workflow_methods::RESCHEDULE_INCOMPLETE_TASKS => {
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                let tasks = self
                    .orchestrator
                    .reschedule_incomplete_tasks(&workflow_id)?;
                Ok(payload_result(msg_id, encode(&tasks)?))
            }
            workflow_methods::REGISTER_WAIT_POINT => {
                // 等待点注册经 orchestrator 落事件 + 标记脏，
                // 与"结果回灌唯一入口"同构（双主/分区下无第二写路径）。
                let (workflow_id, wait_key, condition): (WorkflowId, String, WaitCondition) =
                    decode(&msg.payload)?;
                self.orchestrator
                    .register_wait_point(&workflow_id, &wait_key, condition)?;
                Ok(ok_result(msg_id))
            }
            workflow_methods::SIGNAL_WAIT_POINT => {
                // 返回 `Option<Vec<u8>>`：`None` = 无该等待点（信号已入缓冲）；
                // `Some(payload)` = 已唤醒（含"重放体已收到 → 直接返回"的幂等路径）。
                // payload 由递交方提供，随 SignalReceived 进入工作流历史。
                // 上限与 actor 报文一致：信号在已注册 / 缓冲路径上有 2–5 份副本
                // 并整体随历史落盘，64 MiB 级信号在最坏路径会放大到数百 MB
                // 峰值内存。控制面只承载引用——大载荷走 Ref/ValueStore 句柄。
                let (workflow_id, wait_key, payload): (WorkflowId, String, Vec<u8>) = {
                    if msg.payload.len() > crate::common::serialization::MAX_DECODE_SIZE {
                        return Err(ActantError::Config(format!(
                            "signal payload ({} bytes) exceeds the {} byte control-plane                              limit; deliver large payloads as Ref/ValueStore handles",
                            msg.payload.len(),
                            crate::common::serialization::MAX_DECODE_SIZE
                        )));
                    }
                    decode(&msg.payload)?
                };
                let delivered =
                    self.orchestrator
                        .signal_wait_point(&workflow_id, &wait_key, payload)?;
                Ok(payload_result(msg_id, encode(&delivered)?))
            }
            workflow_methods::RESUME_SUSPENDED => {
                // 返回**实际唤醒的挂起点数量**（0 = 当前无挂起中的挂起
                // 点，重复调用幂等）。只匹配 `Suspend` 条件，不冒充业务信号。
                let workflow_id: WorkflowId = decode(&msg.payload)?;
                let resumed = self.orchestrator.resume_suspended(&workflow_id)?;
                Ok(payload_result(msg_id, encode(&resumed)?))
            }
            workflow_methods::RESOLVE_CONTEXT_VALUE => {
                // 返回**记录值**：首次执行等于候选值，重放时等于历史值。
                // 同 key 不同 kind 由 orchestrator 判为 Replay 错误。
                let (workflow_id, key, kind, candidate): (WorkflowId, String, String, Vec<u8>) =
                    decode(&msg.payload)?;
                let value = self.orchestrator.resolve_context_value(
                    &workflow_id,
                    &key,
                    &kind,
                    candidate,
                )?;
                Ok(payload_result(msg_id, encode(&value)?))
            }
            workflow_methods::GET_CONTEXT_VALUE => {
                // 只读：未记录返回 `None`，绝不追加事件（调用方可能是"探测
                // 是否存在续跑携带参数"的重放路径）。
                let (workflow_id, key): (WorkflowId, String) = decode(&msg.payload)?;
                let value = self.orchestrator.get_context_value(&workflow_id, &key)?;
                Ok(payload_result(msg_id, encode(&value)?))
            }
            other => Err(ActantError::Actor(format!(
                "WorkflowActor: unknown method {}",
                other
            ))),
        }
    }
}

// FailoverManager 不经 Actor 消息面驱动：心跳 / 故障检测 / 租约过期由
// `start_background_loops` 的后台循环直接驱动，shutdown 由
// `register_background_loop_cancel` 统一取消。

pub const DAG_GOSSIP_ACTOR_TYPE: &str = "DagGossipActor";

/// DagGossipActor 支持的方法名。
pub mod gossip_methods {
    pub const BROADCAST_HEADS: &str = "broadcast_heads";
    pub const HANDLE_HEADS_EXCHANGE: &str = "handle_heads_exchange";
    pub const HANDLE_WORKFLOW_STATE_REQUEST: &str = "handle_workflow_state_request";
    pub const HANDLE_WORKFLOW_STATE_RESPONSE: &str = "handle_workflow_state_response";
}

/// 封装 [`DagGossip`] 的 Actor：周期性广播 heads、应答全量状态请求、落地对端快照。
pub struct DagGossipActor {
    gossip: DagGossip,
    heads_broadcast_cancel: Option<tokio::sync::watch::Sender<bool>>,
    heads_broadcast_handle: Option<tokio::task::JoinHandle<()>>,
}

impl DagGossipActor {
    pub fn new(gossip: DagGossip) -> Self {
        Self {
            gossip,
            heads_broadcast_cancel: None,
            heads_broadcast_handle: None,
        }
    }
}

#[async_trait]
impl Actor for DagGossipActor {
    fn actor_type(&self) -> &str {
        DAG_GOSSIP_ACTOR_TYPE
    }

    async fn on_start(&mut self) -> Result<()> {
        // 如果之前已经启动过（如 Actor 重启），先清理旧任务。
        if let Some(handle) = self.heads_broadcast_handle.take() {
            handle.abort();
        }

        let interval = self.gossip.heads_broadcast_interval();
        let actor_system = self.gossip.actor_system().clone();
        let actor_id = crate::common::ActorId::dag_gossip(self.gossip.node_id());
        let (cancel_tx, mut cancel_rx) = tokio::sync::watch::channel(false);
        self.heads_broadcast_cancel = Some(cancel_tx);

        self.heads_broadcast_handle = Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            // 第一次 tick 立即触发，让 heads 尽快扩散。
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => break,
                    _ = ticker.tick() => {
                        let msg = crate::common::ActorMessage::new(
                            actor_id.clone(),
                            crate::runtime::workflow::actor::gossip_methods::BROADCAST_HEADS
                                .to_string(),
                            vec![],
                        );
                        if let Err(e) = actor_system.send(&actor_id, msg).await
                        {
                            tracing::warn!(
                                actor_id = %actor_id.as_str(),
                                error = %e,
                                "failed to send periodic heads broadcast"
                            );
                        }
                    }
                }
            }
            tracing::debug!("dag gossip heads broadcast loop stopped");
        }));

        Ok(())
    }

    async fn on_stop(&mut self) -> Result<()> {
        if let Some(tx) = self.heads_broadcast_cancel.take() {
            // send 失败仅当 broadcast task 已退出 drop 了 receiver。
            let _ = tx.send(true);
        }
        if let Some(handle) = self.heads_broadcast_handle.take() {
            handle.abort();
        }
        Ok(())
    }

    async fn handle_message(&mut self, msg: ActorMessage) -> Result<ActorMessageResult> {
        let msg_id = msg.id.clone();
        match msg.method.as_str() {
            gossip_methods::BROADCAST_HEADS => {
                self.gossip.broadcast_heads().await?;
                self.gossip.retry_pending_state_requests().await;
                Ok(ok_result(msg_id))
            }
            gossip_methods::HANDLE_HEADS_EXCHANGE => {
                let exchange: crate::common::HeadsExchange = decode(&msg.payload)?;
                self.gossip.handle_heads_exchange(&exchange).await?;
                Ok(ok_result(msg_id))
            }
            gossip_methods::HANDLE_WORKFLOW_STATE_REQUEST => {
                let request: crate::common::WorkflowStateRequest = decode(&msg.payload)?;
                self.gossip.handle_workflow_state_request(&request).await?;
                Ok(ok_result(msg_id))
            }
            gossip_methods::HANDLE_WORKFLOW_STATE_RESPONSE => {
                let response: crate::common::WorkflowStateResponse = decode(&msg.payload)?;
                self.gossip
                    .handle_workflow_state_response(&response)
                    .await?;
                Ok(ok_result(msg_id))
            }
            other => Err(ActantError::Actor(format!(
                "DagGossipActor: unknown method {}",
                other
            ))),
        }
    }
}

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/workflow/actor.rs"]
mod tests;
