//! Worker 完成结算与结果投递辅助。
//!
//! 本文件承载任务完成路径的纯辅助逻辑：
//! - `is_worker_crash`：dispatcher 结果的崩溃分类；
//! - `build_completion_from_dispatch_result`：派发结果 → `TaskCompletion` 映射
//!   （超时/取消/业务失败的终态归类）；
//! - `settle_local_completion`：本地任务终态结算入口（编排回灌 + 事件发布）；
//! - `OrchestratorBridge`：本地结果 → orchestrator 的回灌桥（仅 Rust 嵌入启用）；
//! - `publish_drained_task_cancellation`：drain 丢弃任务的 Cancelled 通知。
//!
//! 全部为模块级自由函数/类型；Worker 主循环（`worker.rs`）按名调用。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use super::delivery::{enqueue_pending_result, PendingResult};
use crate::common::{
    format_error_kind, ActantError, BlobRef, NodeId, TaskCompletion, TaskDefinition, TaskId,
    TaskOutcome, WorkflowId,
};

/// 派发结果：`Ok(Ok(outcome))` 任务层结局 / `Ok(Err(e))` 基础设施失败或超时 /
/// `Err(panic)` dispatcher 自身 panic。三层区分见 `build_completion_from_dispatch_result`。
pub(crate) type DispatchResult =
    std::result::Result<std::result::Result<crate::common::TaskOutcome, ActantError>, PanicPayload>;
type PanicPayload = Box<dyn std::any::Any + Send>;
use crate::common::backoff::{ExponentialBackoff, REMOTE_CALL_MAX_RETRY_DELAY};
use crate::runtime::events::{TaskLifecycleEvent, TaskResultFeed};
use crate::runtime::network::Transport;
use crate::runtime::workflow::actor::{ResultSource, TaskCompletionResponse};
use crate::runtime::workflow::messaging::{decode, encode};
use crate::runtime::workflow::FailureOutcome;

/// 结果落 blob 的阈值。与 Python `REF_INLINE_THRESHOLD` 一致：超过即只传引用，
/// 使默认 16 MiB 的 wire 帧上限与 4 MiB 的 actor 解码上限都不会被结果正文触发。
/// 结果内联上限：超过即落 blob，控制面只传引用帧。
///
/// 与 Python 提交侧的 `REF_INLINE_THRESHOLD`（`actant/_internal/base.py`）
/// 保持同一数值——两者都是「结果内联还是外置」的边界，分叉会让同一结果在
/// 提交侧与结算侧走不同路径。`tests/python/unit/test_task_helpers.py` 锁定相等。
const RESULT_REF_THRESHOLD: usize = 1024 * 1024;

/// 把超过阈值的结果帧落本节点 blob store，返回引用帧。
///
/// 未超阈值原样返回。blob 原语未启用或写入失败时降级为原样帧（保持既有小
/// 结果行为，并让故障可见）；此时若正文仍超过内联投递上限，返回可诊断错误
/// ——结果无论走本地 `COMPLETE_TASK` 还是远端回传，最终都要进 origin 的
/// actor 报文（上限 [`crate::common::MAX_DECODE_SIZE`]）。静默内联会让回灌
/// 重试耗尽、工作流永久停在 Running，故必须先失败。
async fn tokenize_large_result(
    network: &dyn Transport,
    result: Vec<u8>,
) -> crate::common::Result<Vec<u8>> {
    if result.len() <= RESULT_REF_THRESHOLD {
        return Ok(result);
    }
    if !network.supports_blobs() {
        return inline_result(result);
    }
    let stored = async {
        let address = network.listen_addresses()?.endpoint_addr;
        let hash = network.blob_store(result.clone()).await?;
        crate::common::encode_result_ref(&BlobRef {
            hash,
            node: NodeId::new(address),
        })
    }
    .await;
    match stored {
        Ok(frame) => Ok(frame),
        Err(e) => {
            tracing::warn!(
                result_bytes = result.len(),
                error = %e,
                "failed to store large result as blob ref; falling back to inline frame"
            );
            inline_result(result)
        }
    }
}

/// 无 blob 通道时的内联投递：超过 actor 报文上限即报错（不返回不可投递的帧）。
pub(super) fn inline_result(result: Vec<u8>) -> crate::common::Result<Vec<u8>> {
    let limit = crate::common::MAX_DECODE_SIZE;
    if result.len() > limit {
        return Err(ActantError::Config(format!(
            "task result is {} bytes: exceeds the {limit} byte inline delivery limit and this \
             transport has no blob channel; enable blob support on the transport or return a \
             Ref/ValueStore handle instead of the payload",
            result.len()
        )));
    }
    Ok(result)
}

/// 判定一次派发是否为**进程崩溃**（worker 子进程异常退出），而非业务失败或硬超时。
///
/// `Ok(Err(ActantError::Worker(_)))`：dispatcher 在读取结果帧时读到 EOF / 写入失败 /
/// worker 被强杀，即 worker 进程本身死亡。这是基础设施级失败，区别于
/// `Ok(Err(ActantError::Timeout))`（硬超时）与 Python 内抛出的业务异常（同样以
/// `Ok(Err(_))` 返回但非 `Worker` 变体）。崩溃是该类唯一需要触发「故障转移重路由」
/// 的信号，超时与业务失败保持原有失败语义。
pub(super) fn is_worker_crash(result: &DispatchResult) -> bool {
    matches!(result, Ok(Err(ActantError::Worker(_))))
}

/// 工作流 ID 空缺省：无 `workflow_id` 的独立 `@task` 直调在事件里携带
/// 空 workflow_id（事件消费方据此区分编排任务与直调任务）。
pub(super) fn workflow_id_or_empty(task: &TaskDefinition) -> WorkflowId {
    task.workflow_id
        .clone()
        .unwrap_or_else(|| WorkflowId::from(String::new()))
}

/// 终态 Failed 完成事件构造：主循环各失败出口共用（含 workflow_id 空缺省）。
pub(super) fn terminal_failed(task: &TaskDefinition, error: String) -> TaskCompletion {
    TaskCompletion::Failed {
        workflow_id: workflow_id_or_empty(task),
        task_id: task.id.clone(),
        task_name: task.name.clone(),
        error,
        payload: Vec::new(),
        target_node: task.target_node.clone(),
        attempt: task.attempt,
    }
}

/// 终态 Cancelled 完成事件构造：主循环与 drain / 重入队各取消出口共用。
pub(super) fn terminal_cancelled(task: &TaskDefinition) -> TaskCompletion {
    TaskCompletion::Cancelled {
        workflow_id: workflow_id_or_empty(task),
        task_id: task.id.clone(),
        task_name: task.name.clone(),
        target_node: task.target_node.clone(),
        attempt: task.attempt,
    }
}

/// 结果回灌的传输级重试次数与退避基数。
///
/// 只覆盖传输级失败（actor 不可达）：结果回灌的上游（Python 结果泵 / 本地
/// 编排回灌重试 / 执行节点重投）都已把该事件出队，失败没有第二条路径再送
/// 一次，工作流节点会永久停在 Running。
/// 本文件四处重试共用的退避上限：与 `REMOTE_CALL_MAX_RETRY_DELAY` 同值，
/// 语义是"对端/编排器临时不可达"场景的重试上限。
const RETRY_MAX_DELAY: Duration = REMOTE_CALL_MAX_RETRY_DELAY;
const RESULT_INGEST_MAX_ATTEMPTS: usize = 3;
const RESULT_INGEST_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);

/// 单条结果回灌共享核心：远端直连与重试投递路径
/// （`OrchestratorBridge::ingest_for_retry` / `NetworkEventRouter::handle_task_result`）
/// 共用的「encode ON_TASK_RESULT 载荷 → actor call（含传输级重试）→ 空载荷 /
/// 解码失败降级 → decode 裁决」段。本地结果泵整批走
/// [`ingest_task_results_batch`]，两者共享同一重试与降级口径。
///
/// 返回 `Ok(None)` 表示**编排入口未给出裁决且不会再有裁决帧**，两类：
/// 裁决丢失（响应载荷为空或解码失败——协议被破坏，生产 handler 总是 encode）
/// 与 actor 确定性拒绝（业务 error envelope，如工作流已终态 / 已淘汰 /
/// NotFound）。调用方按各自语义降级，不得把 `None` 当终局裁决。
/// `Err` 仅表示传输级失败（actor 不可达，内部重试耗尽）——暂时性失败，
/// 调用方可重试 / 重投。
///
/// 只重试「actor 不可达」（`Err`）：actor 明确拒绝是确定性答复，重试只会
/// 放大负载。
#[allow(clippy::too_many_arguments)]
pub(super) async fn ingest_task_result_verdict(
    actor_system: &Arc<crate::runtime::actor::ActorSystem>,
    workflow_actor_id: &crate::common::ActorId,
    workflow_id: &WorkflowId,
    task_id: &TaskId,
    outcome: &TaskOutcome,
    attempt: u32,
    source: ResultSource,
) -> crate::common::Result<Option<FailureOutcome>> {
    // 以引用编码：结果载荷可能很大，调用方在回灌后还要用它发布本地事件，
    // 不应为了消息序列化复制整块结果。
    let payload = encode(&(workflow_id, task_id, outcome, attempt, source))?;
    let result = call_task_result_actor(
        actor_system,
        workflow_actor_id,
        crate::runtime::workflow::actor::workflow_methods::ON_TASK_RESULT,
        payload,
        task_id.as_str(),
    )
    .await?;
    if let Some(error) = result.error {
        // actor 明确拒绝（业务 error envelope）是确定性答复：记 error 日志后
        // 按「不会再有裁决帧」返回 `None`。重试或重投只会原样再被拒——
        // 调用方（远端结果路径）据此终止执行节点重投，本地句柄路径据此结算。
        tracing::error!(
            workflow_id = %workflow_id.as_str(),
            task_id = %task_id.as_str(),
            error = %ActantError::from(error.clone()),
            "workflow actor rejected task result; no verdict will follow"
        );
        return Ok(None);
    }
    // 响应载荷是编码后的 `FailureOutcome`。空载荷意味着协议被破坏
    // （生产 handler 总是 encode），显性化「裁决丢失」而不是静默当终局。
    if result.payload.is_empty() {
        tracing::warn!(
            workflow_id = %workflow_id.as_str(),
            task_id = %task_id.as_str(),
            "empty ON_TASK_RESULT response payload; treating verdict as lost"
        );
        return Ok(None);
    }
    match decode(&result.payload) {
        Ok(verdict) => Ok(Some(verdict)),
        Err(e) => {
            tracing::warn!(
                workflow_id = %workflow_id.as_str(),
                task_id = %task_id.as_str(),
                error = %e,
                "failed to decode ON_TASK_RESULT verdict; treating verdict as lost"
            );
            Ok(None)
        }
    }
}

/// 提交一次结果回灌 actor 调用（含传输级重试）。
///
/// 只重试「actor 不可达」（`Err`）：actor 明确拒绝是确定性答复，由调用方
/// 解码 error envelope，重试只会放大负载。
async fn call_task_result_actor(
    actor_system: &Arc<crate::runtime::actor::ActorSystem>,
    workflow_actor_id: &crate::common::ActorId,
    method: &str,
    payload: Vec<u8>,
    subject: &str,
) -> crate::common::Result<crate::common::ActorMessageResult> {
    let mut failures = 1usize;
    loop {
        match actor_system
            .call(workflow_actor_id, method, payload.clone())
            .await
        {
            Ok(result) => return Ok(result),
            Err(e) if failures < RESULT_INGEST_MAX_ATTEMPTS => {
                tracing::warn!(
                    subject,
                    attempt = failures,
                    error = %e,
                    "task result ingest: workflow actor call failed; retrying"
                );
                tokio::time::sleep(
                    ExponentialBackoff::new(RESULT_INGEST_RETRY_BASE_DELAY, RETRY_MAX_DELAY)
                        .delay_for((failures - 1) as u32),
                )
                .await;
                failures += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// 批量结果回灌：一次 actor 调用处理多条终态，响应为等长的裁决数组。
///
/// 返回 `Ok(None)` 的位置表示该条目没有可用裁决（actor 明确拒绝、空载荷或
/// 解码失败），语义与单条路径的 `ingest_task_result_verdict` 一致：调用方
/// 按「不会再有裁决帧」结算，不得当作终局失败。
pub(super) async fn ingest_task_results_batch(
    actor_system: &Arc<crate::runtime::actor::ActorSystem>,
    workflow_actor_id: &crate::common::ActorId,
    results: &[(WorkflowId, TaskId, TaskOutcome, u32)],
) -> crate::common::Result<Vec<Option<FailureOutcome>>> {
    if results.is_empty() {
        return Ok(Vec::new());
    }
    let payloads: Vec<(&WorkflowId, &TaskId, &TaskOutcome, u32, ResultSource)> = results
        .iter()
        .map(|(workflow_id, task_id, outcome, attempt)| {
            (workflow_id, task_id, outcome, *attempt, ResultSource::Local)
        })
        .collect();
    let payload = encode(&payloads)?;
    let result = call_task_result_actor(
        actor_system,
        workflow_actor_id,
        crate::runtime::workflow::actor::workflow_methods::ON_TASK_RESULTS_BATCH,
        payload,
        "batch",
    )
    .await?;
    if let Some(error) = result.error {
        tracing::error!(
            count = results.len(),
            error = %ActantError::from(error),
            "workflow actor rejected task result batch; no verdicts will follow"
        );
        return Ok(vec![None; results.len()]);
    }
    if result.payload.is_empty() {
        tracing::warn!(
            count = results.len(),
            "empty ON_TASK_RESULTS_BATCH response payload; treating verdicts as lost"
        );
        return Ok(vec![None; results.len()]);
    }
    match decode::<Vec<Option<FailureOutcome>>>(&result.payload) {
        Ok(verdicts) if verdicts.len() == results.len() => Ok(verdicts),
        Ok(verdicts) => {
            tracing::warn!(
                expected = results.len(),
                got = verdicts.len(),
                "ON_TASK_RESULTS_BATCH verdict count mismatch; treating verdicts as lost"
            );
            Ok(vec![None; results.len()])
        }
        Err(e) => {
            tracing::warn!(
                count = results.len(),
                error = %e,
                "failed to decode ON_TASK_RESULTS_BATCH verdicts; treating verdicts as lost"
            );
            Ok(vec![None; results.len()])
        }
    }
}

/// 将任务派发结果转换为 ``TaskCompletion``。
///
/// 抽出为纯函数以便覆盖四种结果分支（成功、失败、panic、超时），
/// 无需构造完整 Worker 与后台执行循环。
pub(super) fn build_completion_from_dispatch_result(
    dispatch_result: DispatchResult,
    task: &TaskDefinition,
    dispatch_start_ms: u64,
    effective_timeout: Duration,
) -> TaskCompletion {
    let workflow_id = workflow_id_or_empty(task);
    match dispatch_result {
        Ok(Ok(crate::common::TaskOutcome::Completed(result))) => {
            crate::metrics::inc_tasks_completed();
            crate::metrics::dec_running_tasks();
            crate::metrics::observe_task_duration_ms(
                crate::common::epoch_millis().saturating_sub(dispatch_start_ms),
            );
            TaskCompletion::Completed {
                workflow_id,
                task_id: task.id.clone(),
                task_name: task.name.clone(),
                result,
                target_node: task.target_node.clone(),
                attempt: task.attempt,
            }
        }
        // 任务函数失败：`message` 由 worker 给出，内核不解析载荷即可记录可读
        // 原因；`payload` 原样带给提交方还原异常类型。两者共同保证 Rust 嵌入方
        // 与 Python 宿主获得同一失败语义。
        //
        // `error` **不加** `[actant:kind]` 前缀：kind 是「让 Python 重建异常
        // 子类」的元信息，而业务失败的异常由 `payload` 还原，前缀只会在
        // `TaskLifecycle.error` / 工作流 `error` 等展示面留下噪音。内核自身
        // 失败（超时 / 崩溃 / panic）没有载荷，才需要 kind 前缀。
        Ok(Ok(crate::common::TaskOutcome::Failed { error, payload })) => {
            crate::metrics::inc_tasks_failed();
            crate::metrics::dec_running_tasks();
            crate::metrics::observe_task_duration_ms(
                crate::common::epoch_millis().saturating_sub(dispatch_start_ms),
            );
            TaskCompletion::Failed {
                workflow_id,
                task_id: task.id.clone(),
                task_name: task.name.clone(),
                error,
                payload,
                target_node: task.target_node.clone(),
                attempt: task.attempt,
            }
        }
        Ok(Ok(crate::common::TaskOutcome::Cancelled)) => {
            tracing::info!(
                task_id = %task.id.as_str(),
                "worker observed cancellation and reported Cancelled"
            );
            crate::metrics::dec_running_tasks();
            crate::metrics::observe_task_duration_ms(
                crate::common::epoch_millis().saturating_sub(dispatch_start_ms),
            );
            TaskCompletion::Cancelled {
                workflow_id,
                task_id: task.id.clone(),
                task_name: task.name.clone(),
                target_node: task.target_node.clone(),
                attempt: task.attempt,
            }
        }
        Ok(Err(e)) => {
            // 硬超时由 dispatcher 内部强杀 worker 并回收槽位后返回
            // `ActantError::Timeout`，计入超时指标；取消返回
            // `ActantError::Cancelled`（dispatcher 在宽限期耗尽后强杀并回传），
            // 必须映射为取消终态——**不得**按失败处理：失败会进入重试裁决，
            // 把已取消的任务重新入队执行（取消被"复活"），且在 fail-fast 策略下
            // 把工作流错误地判为 Failed。其余错误按任务失败处理。
            match e {
                ActantError::Timeout(_) => {
                    crate::metrics::inc_tasks_timeout();
                    crate::metrics::dec_running_tasks();
                    crate::metrics::observe_task_duration_ms(
                        crate::common::epoch_millis().saturating_sub(dispatch_start_ms),
                    );
                    TaskCompletion::Failed {
                        workflow_id,
                        task_id: task.id.clone(),
                        task_name: task.name.clone(),
                        error: format_error_kind(
                            "timeout",
                            &format!("task timed out after {}ms", effective_timeout.as_millis()),
                        ),
                        payload: Vec::new(),
                        target_node: task.target_node.clone(),
                        attempt: task.attempt,
                    }
                }
                ActantError::Cancelled(_) => {
                    crate::metrics::dec_running_tasks();
                    crate::metrics::observe_task_duration_ms(
                        crate::common::epoch_millis().saturating_sub(dispatch_start_ms),
                    );
                    TaskCompletion::Cancelled {
                        workflow_id,
                        task_id: task.id.clone(),
                        task_name: task.name.clone(),
                        target_node: task.target_node.clone(),
                        attempt: task.attempt,
                    }
                }
                other => {
                    crate::metrics::inc_tasks_failed();
                    crate::metrics::dec_running_tasks();
                    crate::metrics::observe_task_duration_ms(
                        crate::common::epoch_millis().saturating_sub(dispatch_start_ms),
                    );
                    // kind 决定 Python 侧重建哪个异常子类（`[actant:kind] msg`）。
                    // worker 进程崩溃类失败（`ActantError::Worker`，含崩溃重路由
                    // 预算耗尽）必须保持 `worker`：`fail_outbound_tasks_to` 对
                    // 「执行节点失联」用的也是这个 kind，同一类基础设施失败在
                    // 两条路径上不能给出不同异常类型。
                    let (kind, message) = match &other {
                        ActantError::Worker(msg) => ("worker", msg.clone()),
                        other => ("task", other.to_string()),
                    };
                    TaskCompletion::Failed {
                        workflow_id,
                        task_id: task.id.clone(),
                        task_name: task.name.clone(),
                        error: format_error_kind(kind, &message),
                        payload: Vec::new(),
                        target_node: task.target_node.clone(),
                        attempt: task.attempt,
                    }
                }
            }
        }
        Err(panic_payload) => {
            // dispatcher panic：提取 panic 消息仅用于本地日志（含可能的敏感
            // 路径 / 变量值），**不**透传到 wire —— TaskCompletion::Failed.error
            // 会被序列化为 TaskOutcome::Failed 发往 orchestrator 节点，
            // panic 原文不应跨节点泄露。降级为 Failed 让 workflow 能继续推进而非
            // 永久挂起。
            crate::metrics::inc_tasks_failed();
            crate::metrics::dec_running_tasks();
            crate::metrics::observe_task_duration_ms(
                crate::common::epoch_millis().saturating_sub(dispatch_start_ms),
            );
            let panic_msg = panic_payload
                .downcast_ref::<&'static str>()
                .copied()
                .map(String::from)
                .or_else(|| {
                    panic_payload
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .map(String::from)
                })
                .unwrap_or_else(|| "<non-string panic>".to_string());
            tracing::error!(
                task_id = ?task.id,
                panic = %panic_msg,
                "dispatcher panicked; emitting TaskCompletion::Failed"
            );
            TaskCompletion::Failed {
                workflow_id,
                task_id: task.id.clone(),
                task_name: task.name.clone(),
                error: format_error_kind("internal", "dispatcher panicked"),
                payload: Vec::new(),
                target_node: task.target_node.clone(),
                attempt: task.attempt,
            }
        }
    }
}

/// 为 drain 时被丢弃的排队/inflight 任务发布 Cancelled 完成事件。
///
/// drain 后这些任务不会被执行，复用 [`publish_task_completion`] 走既有投递
/// 路径：远端任务（origin != 本节点）直连回传 Cancelled 结果给 origin 节点，
/// 本地任务发布 `TaskLifecycleEvent::Terminal`（Cancelled）给结果泵。
/// drain 通知所需的共享依赖集合（`publish_drained_task_cancellation` 参数收敛）。
pub(super) struct DrainNotifyCtx<'a> {
    pub(super) node_id: &'a NodeId,
    pub(super) network: &'a dyn crate::runtime::network::Transport,
    pub(super) result_feed: &'a TaskResultFeed,
    pub(super) pending_results: &'a tokio::sync::mpsc::Sender<PendingResult>,
    pub(super) signing_key: &'a [u8],
}

pub(super) async fn publish_drained_task_cancellation(
    task: TaskDefinition,
    ctx: &DrainNotifyCtx<'_>,
) {
    tracing::info!(
        task_id = %task.id.as_str(),
        "dropping queued task during drain, publishing cancellation"
    );
    let completion = terminal_cancelled(&task);
    // drain 丢弃不回灌 orchestrator：任务未执行，Cancelled 经事件路径让
    // 提交方终止（与既有语义一致）；workflow 视图由失联接管路径兜底。
    settle_local_completion(
        completion,
        &task,
        ctx.node_id,
        ctx.network,
        ctx.result_feed,
        ctx.pending_results,
        None,
        ctx.signing_key,
    )
    .await;
}

/// 延迟重入队的共享依赖与终态回退上下文。
///
/// detached 重入队任务不在 drain 的排队/inflight 视野内，需要自带
/// worker 状态与结果投递依赖，才能在 drain 或重试耗尽时补发终态；同时
/// 携带延后/弹跳跟踪表的 Arc 克隆——补发终态时清理对应 task_id，否则
/// 条目永久泄漏，且 task_id 复用会被误判为早已 starvation。
pub(super) struct ReenqueueCtx {
    pub(super) node_id: NodeId,
    pub(super) network: Arc<dyn crate::runtime::network::Transport>,
    pub(super) result_feed: TaskResultFeed,
    pub(super) pending_results: tokio::sync::mpsc::Sender<PendingResult>,
    pub(super) state: tokio::sync::watch::Receiver<super::WorkerState>,
    pub(super) defer_state: Arc<parking_lot::Mutex<HashMap<String, super::DeferState>>>,
    /// detached 重入队路径的结果签名密钥（与 Worker 同源）。
    pub(super) signing_key: Vec<u8>,
}

impl ReenqueueCtx {
    /// 从 Worker 的共享句柄构造重入队上下文，避免每个调用点重复逐字段克隆。
    pub(super) fn new(
        node_id: &NodeId,
        network: &Arc<dyn Transport>,
        result_feed: &TaskResultFeed,
        pending_results: &tokio::sync::mpsc::Sender<PendingResult>,
        state: tokio::sync::watch::Receiver<super::WorkerState>,
        defer_state: &Arc<parking_lot::Mutex<HashMap<String, super::DeferState>>>,
        signing_key: Vec<u8>,
    ) -> Self {
        Self {
            node_id: node_id.clone(),
            network: network.clone(),
            result_feed: result_feed.clone(),
            pending_results: pending_results.clone(),
            state,
            defer_state: defer_state.clone(),
            signing_key,
        }
    }
}

/// 重入队尝试次数与退避基数。
const REENQUEUE_MAX_ATTEMPTS: usize = 3;
const REENQUEUE_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);

/// 延迟后把任务重新入队。
pub(super) async fn reenqueue_after_delay(
    scheduler: Arc<dyn crate::runtime::workflow::Scheduler>,
    task: TaskDefinition,
    delay: Duration,
    ctx: ReenqueueCtx,
    reason: &'static str,
) {
    tokio::time::sleep(delay).await;
    reenqueue_with_retry(scheduler, task, &ctx, reason).await;
}

/// 重新入队并按需补发终态。
///
/// 延迟/配额等待后的重入队是 detached 的：若调度器已关闭或持续拒绝，
/// 任务既不会执行也不会被取消，origin 可能永久等待。这里在 drain 时发
/// Cancelled、重试耗尽时发 Failed，保证任务不会静默丢失。
pub(super) async fn reenqueue_with_retry(
    scheduler: Arc<dyn crate::runtime::workflow::Scheduler>,
    task: TaskDefinition,
    ctx: &ReenqueueCtx,
    reason: &'static str,
) {
    let backoff = ExponentialBackoff::new(REENQUEUE_RETRY_BASE_DELAY, RETRY_MAX_DELAY);
    for attempt in 1..=REENQUEUE_MAX_ATTEMPTS {
        let draining = *ctx.state.borrow() == super::WorkerState::Draining;
        if draining {
            tracing::info!(
                task_id = %task.id.as_str(),
                reason,
                "worker draining; cancelling pending re-enqueue"
            );
            let completion = terminal_cancelled(&task);
            publish_reenqueue_terminal(&task, ctx, completion).await;
            return;
        }
        match scheduler.enqueue(task.clone()).await {
            Ok(()) => return,
            Err(e) if attempt < REENQUEUE_MAX_ATTEMPTS => {
                tracing::warn!(
                    task_id = %task.id.as_str(),
                    attempt,
                    error = %e,
                    reason,
                    "re-enqueue failed; retrying"
                );
                tokio::time::sleep(backoff.delay_for((attempt - 1) as u32)).await;
            }
            Err(e) => {
                tracing::error!(
                    task_id = %task.id.as_str(),
                    attempt,
                    error = %e,
                    reason,
                    "re-enqueue failed after retries; publishing failure"
                );
                let completion = terminal_failed(
                    &task,
                    format_error_kind(
                        "scheduler",
                        &format!(
                            "{reason} re-enqueue failed after {REENQUEUE_MAX_ATTEMPTS} attempts: {e}"
                        ),
                    ),
                );
                publish_reenqueue_terminal(&task, ctx, completion).await;
                return;
            }
        }
    }
}

async fn publish_reenqueue_terminal(
    task: &TaskDefinition,
    ctx: &ReenqueueCtx,
    completion: TaskCompletion,
) {
    // 终态发布前清理跟踪表（与 `Worker::clear_task_tracking` 同一语义）：
    // detached 重入队路径经此补发终态时任务已离开调度循环，遗留条目既泄漏
    // 内存，也会在 task_id 复用时把新任务误判为早已 starvation。
    ctx.defer_state.lock().remove(task.id.as_str());
    settle_local_completion(
        completion,
        task,
        &ctx.node_id,
        ctx.network.as_ref(),
        &ctx.result_feed,
        &ctx.pending_results,
        None,
        &ctx.signing_key,
    )
    .await;
}

/// 本地任务终态结算：**只做事件发布**（[`publish_task_completion`]），不推进
/// 编排状态——编排推进必须由能解析 payload 的 Python 事件泵经
/// [`Worker::report_task_results_batch`] 发起（原因见
/// `docs/architecture/execution-model.md`「结果回灌与裁决」）。
#[allow(clippy::too_many_arguments)]
pub(super) async fn settle_local_completion(
    completion: TaskCompletion,
    task: &TaskDefinition,
    node_id: &NodeId,
    network: &dyn Transport,
    result_feed: &TaskResultFeed,
    pending_results: &tokio::sync::mpsc::Sender<PendingResult>,
    orchestrator_bridge: Option<&OrchestratorBridge>,
    signing_key: &[u8],
) {
    // 本地编排回灌：workflow 任务的完成事件除发布到 correctness 通道外，还回灌
    // orchestrator——Python 路径的后继派发由「提交方阻塞解析依赖 + 事件泵
    // 回灌」驱动，而 Rust 原生 DAG 提交（submit + start）没有事件泵，若不回灌，
    // 依赖推进产出的后继任务无人入队，DAG 永不推进。core 内补齐：Completed 经
    // COMPLETE_TASK 通道取 ready_successors 入队；Failed 经 ON_TASK_RESULT
    // 做重试裁决（bridge.ingest 内部处理）。
    if let Some(bridge) = orchestrator_bridge {
        match bridge.apply(&completion, task).await {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    task_id = %task.id.as_str(),
                    error = %e,
                    "local orchestration ingest failed; retrying in background"
                );
                let bridge = bridge.clone();
                let completion = completion.clone();
                let task = task.clone();
                tokio::spawn(retry_local_orchestration_ingest(bridge, completion, task));
            }
        }
    }

    publish_task_completion(
        completion,
        task,
        node_id,
        network,
        result_feed,
        pending_results,
        signing_key,
    )
    .await;
}

/// 本地编排回灌失败后的后台重试次数与退避基数。
const ORCHESTRATION_INGEST_MAX_ATTEMPTS: usize = 3;
const ORCHESTRATION_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);
/// 本地入队（后继 / 重试任务）的重试次数与退避基数。
const LOCAL_ENQUEUE_MAX_ATTEMPTS: usize = 3;
const LOCAL_ENQUEUE_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);

/// 编排回灌失败后按指数退避重试。
///
/// actor 短暂不可用或消息丢失不应让 workflow 永久停摆；重试耗尽后记录
/// error（workflow 视图由恢复/失联接管兜底）。
async fn retry_local_orchestration_ingest(
    bridge: OrchestratorBridge,
    completion: TaskCompletion,
    task: TaskDefinition,
) {
    let backoff = ExponentialBackoff::new(ORCHESTRATION_RETRY_BASE_DELAY, RETRY_MAX_DELAY);
    for attempt in 1..=ORCHESTRATION_INGEST_MAX_ATTEMPTS {
        tokio::time::sleep(backoff.delay_for((attempt - 1) as u32)).await;
        match bridge.apply(&completion, &task).await {
            Ok(()) => {
                tracing::info!(
                    task_id = %task.id.as_str(),
                    attempt,
                    "local orchestration ingest retry succeeded"
                );
                return;
            }
            Err(e) if attempt < ORCHESTRATION_INGEST_MAX_ATTEMPTS => {
                tracing::warn!(
                    task_id = %task.id.as_str(),
                    attempt,
                    error = %e,
                    "local orchestration ingest retry failed"
                );
            }
            Err(e) => {
                tracing::error!(
                    task_id = %task.id.as_str(),
                    attempt,
                    error = %e,
                    "local orchestration ingest failed after retries; workflow may stall"
                );
                return;
            }
        }
    }
}

/// 入队就绪后继或编排重试任务；失败按指数退避重试。
///
/// `initial_delay` 用于尊重编排器给出的重试延迟。重试耗尽后按 Failed
/// 结算全部任务并发布终态事件，否则提交方句柄停在中间态，重试裁决也无从
/// 观测。
pub(super) async fn enqueue_with_retry(
    scheduler: Arc<dyn crate::runtime::workflow::Scheduler>,
    tasks: Vec<TaskDefinition>,
    initial_delay: Duration,
    description: &'static str,
    result_feed: &TaskResultFeed,
) {
    if !initial_delay.is_zero() {
        tokio::time::sleep(initial_delay).await;
    }
    let backoff = ExponentialBackoff::new(LOCAL_ENQUEUE_RETRY_BASE_DELAY, RETRY_MAX_DELAY);
    let mut pending = tasks;
    if pending.is_empty() {
        return;
    }
    for attempt in 1..=LOCAL_ENQUEUE_MAX_ATTEMPTS {
        // `EnqueueFailure.unconsumed` 是权威的未入队集合：实现可能只入队了
        // 一部分，调用方只重试/结算这部分，避免重复执行或把在途任务标失败。
        // 按值传递：失败时 `unconsumed` 原样返还未入队任务，首次尝试无需为
        // 保留重试副本而整批深拷贝（含 payload 字节）。
        match scheduler.enqueue_batch(pending).await {
            Ok(()) => return,
            Err(failure) => {
                let crate::runtime::workflow::EnqueueFailure { error, unconsumed } = failure;
                pending = unconsumed;
                if pending.is_empty() {
                    // 调度器报告失败但已消费全部任务：没有可重试/结算的对象。
                    tracing::warn!(
                        attempt,
                        error = %error,
                        description,
                        "scheduler reported failure but consumed all tasks; treating as enqueued"
                    );
                    return;
                }
                if attempt < LOCAL_ENQUEUE_MAX_ATTEMPTS {
                    tracing::warn!(
                        attempt,
                        error = %error,
                        description,
                        unconsumed = pending.len(),
                        "failed to enqueue tasks; retrying unconsumed subset"
                    );
                    tokio::time::sleep(backoff.delay_for((attempt - 1) as u32)).await;
                } else {
                    tracing::error!(
                        attempt,
                        error = %error,
                        description,
                        unconsumed = pending.len(),
                        "failed to enqueue tasks after retries; settling unconsumed as failed"
                    );
                    // 终态兜底：未入队任务没有其他推进路径（无在途登记可触发
                    // 租约重投），句柄否则永久等待。Failed 走提交方重试裁决，
                    // 与执行失败的结算语义一致。
                    for task in &pending {
                        let completion = terminal_failed(
                            task,
                            format!("scheduler enqueue failed after {attempt} attempts: {error}"),
                        );
                        result_feed.send(TaskLifecycleEvent::Terminal(completion));
                        crate::metrics::inc_tasks_failed();
                    }
                    return;
                }
            }
        }
    }
}

/// 本地结果 → orchestrator 的回灌桥。
///
/// 持有 ON_TASK_RESULT 通道两端（actor_system + workflow_actor_id）与调度器
/// 引用；`ingest` 返回 [`IngestAction`] 描述需要入队的后继/重试任务。
/// `None` 变体由 `settle_local_completion` 的调用方在 spawn 时按 Worker 内部
/// 状态构造（未绑定 workflow actor 时为 `None`，降级为纯事件结算）。
#[derive(Clone)]
pub(super) struct OrchestratorBridge {
    pub(super) actor_system: Arc<crate::runtime::actor::ActorSystem>,
    pub(super) workflow_actor_id: crate::common::ActorId,
    pub(super) scheduler: Arc<dyn crate::runtime::workflow::Scheduler>,
    /// 大结果引用化：与 Python 结果泵同口径，超过阈值的 result 先落 blob 再以
    /// Ref 编码，避免 COMPLETE_TASK 消息撞 actor 通道 4MiB 解码上限而静默挂起。
    pub(super) network: Arc<dyn crate::runtime::network::Transport>,
    /// 入队耗尽兜底结算的事件出口（Successors/Retry 无句柄，Failed 事件
    /// 供编排器/诊断观测）。
    pub(super) result_feed: TaskResultFeed,
}

/// 编排回灌的结果：需要由调用方入队的任务。
enum IngestAction {
    /// 无需入队（终局或非工作流任务）。
    None,
    /// 依赖推进产出的就绪后继任务。
    Successors(Vec<TaskDefinition>),
    /// 编排器裁决的重试任务及其延迟。
    Retry {
        task: Box<TaskDefinition>,
        delay_ms: u64,
    },
}

impl OrchestratorBridge {
    /// 回灌结果并将就绪后继/重试任务入队。入队失败在内部重试；
    /// `Err` 仅表示回灌本身失败。
    async fn apply(
        &self,
        completion: &TaskCompletion,
        task: &TaskDefinition,
    ) -> crate::common::Result<()> {
        match self.ingest(completion, task).await? {
            IngestAction::None => {}
            IngestAction::Successors(tasks) => {
                enqueue_with_retry(
                    self.scheduler.clone(),
                    tasks,
                    Duration::ZERO,
                    "ready successor tasks",
                    &self.result_feed,
                )
                .await;
            }
            IngestAction::Retry {
                task: retry_task,
                delay_ms,
            } => {
                enqueue_with_retry(
                    self.scheduler.clone(),
                    vec![*retry_task],
                    Duration::from_millis(delay_ms),
                    "orchestrator-driven retry task",
                    &self.result_feed,
                )
                .await;
            }
        }
        Ok(())
    }

    /// 结果单入口回灌。`Err` = 回灌失败（调用方退避重试）。
    async fn ingest(
        &self,
        completion: &TaskCompletion,
        task: &TaskDefinition,
    ) -> crate::common::Result<IngestAction> {
        // 返回需要入队的任务（就绪后继 / 重试裁决），由调用方统一入队。
        let Some(ref workflow_id) = task.workflow_id else {
            return Ok(IngestAction::None);
        };
        if workflow_id.as_str().is_empty() {
            return Ok(IngestAction::None);
        }
        match completion {
            TaskCompletion::Completed { result, .. } => {
                // Completed 走 COMPLETE_TASK 通道：响应是 TaskCompletionResponse
                //（含 ready_successors——Rust 原生 DAG 提交路径的后继派发腿，
                // Python 路径由提交方阻塞解析依赖而无需此腿）。
                // 先按 Python 结果泵同口径引用化大结果：否则 result >4MiB 时
                // COMPLETE_TASK 消息会撞 actor 通道解码上限，回灌重试耗尽后
                // workflow 永久停在 Running。无 blob 通道且超限时这里直接失败，
                // 走与业务失败相同的裁决通道。
                let result =
                    match tokenize_large_result(self.network.as_ref(), result.clone()).await {
                        Ok(result) => result,
                        Err(e) => {
                            tracing::error!(
                                task_id = %task.id.as_str(),
                                error = %e,
                                "task result cannot be delivered to the orchestrator"
                            );
                            return self.ingest_failure(workflow_id, task, e.to_string()).await;
                        }
                    };
                let payload = encode(&(
                    workflow_id.clone(),
                    task.id.clone(),
                    result,
                    Some(task.attempt),
                ))?;
                let response = self
                    .actor_system
                    .call(
                        &self.workflow_actor_id,
                        crate::runtime::workflow::actor::workflow_methods::COMPLETE_TASK,
                        payload,
                    )
                    .await?;
                if let Some(error) = response.error {
                    return Err(ActantError::from(error));
                }
                let parsed: TaskCompletionResponse = if response.payload.is_empty() {
                    tracing::warn!(
                        "empty COMPLETE_TASK response payload; treating as no ready successors"
                    );
                    return Ok(IngestAction::None);
                } else {
                    decode(&response.payload)?
                };
                Ok(IngestAction::Successors(parsed.ready_successors))
            }
            TaskCompletion::Failed { error, .. } => {
                self.ingest_failure(workflow_id, task, error.clone()).await
            }
            // Cancelled：编排侧由 cancel 路径收敛，事件结算即可。
            TaskCompletion::Cancelled { .. } => Ok(IngestAction::None),
        }
    }

    /// 失败结果的裁决通道：重试 / 终局 / 忽略。
    ///
    /// 终局失败由 orchestrator 落定并经本地事件路径发布；迟到重复失败
    /// （`Ignored` / `Settled`）不得再次触发终局动作；`Superseded`（本代被
    /// 放弃）由新代结果接续。失败路径不推进后继。
    async fn ingest_failure(
        &self,
        workflow_id: &crate::common::WorkflowId,
        task: &TaskDefinition,
        error: String,
    ) -> crate::common::Result<IngestAction> {
        let outcome = TaskOutcome::Failed {
            error,
            payload: Vec::new(),
        };
        let verdict = self
            .ingest_for_retry(workflow_id, &task.id, outcome, task.attempt)
            .await?;
        Ok(match verdict {
            crate::runtime::workflow::FailureOutcome::Retry(task, delay_ms) => {
                IngestAction::Retry { task, delay_ms }
            }
            crate::runtime::workflow::FailureOutcome::Final
            | crate::runtime::workflow::FailureOutcome::Ignored
            | crate::runtime::workflow::FailureOutcome::Settled
            | crate::runtime::workflow::FailureOutcome::Superseded
            | crate::runtime::workflow::FailureOutcome::Successors(_) => IngestAction::None,
        })
    }

    /// Failed 结果的重试裁决通道（ON_TASK_RESULT 单入口）。
    ///
    /// 返回裁决：`Retry` → 入队重派发；`Final` → 无入队动作
    /// （失败终态发布由本地事件路径承担）；`Ignored` → 迟到重复失败，
    /// 不得触发任何终局动作；`Settled` → 完成/取消入账或 fencing/淘汰
    /// 守卫丢弃，同样无入队动作。
    async fn ingest_for_retry(
        &self,
        workflow_id: &crate::common::WorkflowId,
        task_id: &crate::common::TaskId,
        outcome: TaskOutcome,
        attempt: u32,
    ) -> crate::common::Result<crate::runtime::workflow::FailureOutcome> {
        let verdict = ingest_task_result_verdict(
            &self.actor_system,
            &self.workflow_actor_id,
            workflow_id,
            task_id,
            &outcome,
            attempt,
            ResultSource::Local,
        )
        .await?;
        // 裁决丢失（空载荷 / 解码失败）：按忽略处理，不把未知裁决当终局。
        Ok(verdict.unwrap_or(FailureOutcome::Ignored))
    }
}

/// 把远端交付失败的结果推入重投队列；队列已关闭（shutdown）时只记录
/// warning——origin 侧的租约重派会补偿，此处无需再报错误。
///
/// `publish_task_completion` 的三个兜底分支（Ack-rejected / 意外响应 /
/// 网络错误）共用同一兜底动作，行为只此一份。
async fn enqueue_or_warn(
    pending_results: &tokio::sync::mpsc::Sender<PendingResult>,
    origin_addr: &str,
    request: crate::runtime::network::DirectRequest,
) {
    if !enqueue_pending_result(pending_results, origin_addr.to_string(), request, 0).await {
        tracing::warn!(
            origin = %origin_addr,
            "result retry queue closed during shutdown; origin will re-dispatch"
        );
    }
}

/// 将任务完成结果发布到事件总线或回传给远端 orchestrator。
///
/// 抽出为独立 async 函数，覆盖本地发布、远程 ``TaskResultAck`` 接受/拒绝、
/// 异常响应、网络错误等路径，无需构造完整 Worker 执行循环。
pub(super) async fn publish_task_completion(
    completion: TaskCompletion,
    task: &TaskDefinition,
    node_id: &NodeId,
    network: &dyn crate::runtime::network::Transport,
    result_feed: &TaskResultFeed,
    pending_results: &tokio::sync::mpsc::Sender<PendingResult>,
    signing_key: &[u8],
) {
    let is_remote_task = task.origin_node.as_ref().is_some_and(|o| o != node_id);

    if is_remote_task {
        let workflow_id = workflow_id_or_empty(task);
        // 字段逐个 move：outcome 可能携带完整结果帧，避免再次复制。
        let (task_id, task_name, outcome) = match completion {
            TaskCompletion::Completed {
                task_id,
                task_name,
                result,
                ..
            } => {
                // 结果方向完整性：Completed 载荷经网络回传时是 origin 侧
                // 将要 cloudpickle.loads 的字节——签名只发生在**远端交付
                // 分支**（is_remote_task 之下已保证），origin 验签剥 MAC
                // 后才反序列化（与派发方向的 sign→verify 对称）。本地任务
                // 的载荷不出节点、直接进 result_feed，不签名。
                //
                // 控制面只承载引用：大结果先落本节点 blob store，wire 只传
                // 引用帧，origin 侧按引用跨节点拉取。避免结果正文撞上 wire
                // 帧上限或 origin actor 的解码上限，导致结果被拒、工作流
                // 永久停留在 Running。
                let outcome = match tokenize_large_result(network, result).await {
                    Ok(result) => crate::common::TaskOutcome::Completed(
                        crate::common::payload::sign(signing_key, result),
                    ),
                    // 结果无法交付（超出内联上限且本节点无 blob 通道）：以失败
                    // 结局回传，让 origin 得到可诊断错误而不是永久等待。
                    Err(e) => {
                        tracing::error!(
                            task_id = %task_id.as_str(),
                            error = %e,
                            "remote task result cannot be delivered to the origin"
                        );
                        crate::common::TaskOutcome::Failed {
                            error: e.to_string(),
                            payload: Vec::new(),
                        }
                    }
                };
                (task_id, task_name, outcome)
            }
            TaskCompletion::Failed {
                task_id,
                task_name,
                error,
                payload,
                ..
            } => {
                // 失败载荷同样签名：origin 侧会把它交给提交方反序列化
                // （pickle 异常），未验证字节不得跨信任边界。
                let payload = if payload.is_empty() {
                    payload
                } else {
                    crate::common::payload::sign(signing_key, payload)
                };
                (
                    task_id,
                    task_name,
                    crate::common::TaskOutcome::Failed { error, payload },
                )
            }
            TaskCompletion::Cancelled {
                task_id, task_name, ..
            } => (task_id, task_name, crate::common::TaskOutcome::Cancelled),
        };

        if let Some(ref origin) = task.origin_node {
            // 优先使用 origin_endpoint_addr（iroh 公钥），否则回退到 node_id
            let origin_addr = task
                .origin_endpoint_addr
                .as_deref()
                .unwrap_or(origin.as_str());
            let request = crate::runtime::network::DirectRequest::TaskResult {
                workflow_id,
                task_id,
                task_name,
                outcome,
                worker_node: node_id.clone(),
                attempt: task.attempt,
            };
            // 尝试一次；失败则入队异步重试
            match network.send_direct_request(origin_addr, &request).await {
                Ok(crate::runtime::network::DirectResponse::TaskResultAck { accepted: true }) => {
                    tracing::debug!(
                        "task result delivered directly to orchestrator {}",
                        origin_addr
                    );
                }
                Ok(crate::runtime::network::DirectResponse::TaskResultAck { accepted: false }) => {
                    tracing::warn!(
                        "orchestrator {} rejected task result, enqueuing for retry",
                        origin_addr
                    );
                    // 队列满时等待（背压）而不是在本地发 TaskFailed——origin
                    // 在远端，本地事件无法终止它的等待。
                    enqueue_or_warn(pending_results, origin_addr, request).await;
                }
                Ok(_) => {
                    tracing::warn!(
                        "unexpected response from {}, enqueuing result for retry",
                        origin_addr
                    );
                    enqueue_or_warn(pending_results, origin_addr, request).await;
                }
                Err(e) => {
                    tracing::warn!(
                        "direct result delivery to {} failed: {}, enqueuing for retry",
                        origin_addr,
                        e
                    );
                    enqueue_or_warn(pending_results, origin_addr, request).await;
                }
            }
        }
    } else {
        // 本地 task 完成：始终发布到 correctness 通道（即使无 workflow_id），
        // 使 Python @task 等非工作流任务也能经结果泵获取结果。
        result_feed.send(TaskLifecycleEvent::Terminal(completion));
    }
}
