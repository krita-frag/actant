//! Orchestrator 的 `persistence` 职责子模块。
//!
//! 负责工作流状态恢复、事件日志记录、后台落盘、工作流迁移与淘汰。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::common::{
    serialization::serialize_rkyv, ActantConfig, Result, TaskId, WorkflowId, STORE_KEY_CONTEXT,
    STORE_KEY_DAG, STORE_KEY_EVENT_SEQ, STORE_KEY_EXEC, STORE_KEY_PENDING, STORE_KEY_SIGNAL_BUF,
    STORE_KEY_WAIT,
};

use crate::runtime::state::log::{EventId, EventLog};
use crate::runtime::state::Store;
use crate::runtime::workflow::{
    Dag, Phase, Terminal, WaitCondition, WaitPoint, WaitPointState, WorkflowExecution,
};

use super::{keys::*, types::*, Orchestrator, WorkflowStateSummary};

tokio::task_local! {
    /// 批量结果结算期间暂存的 journal 事件（见
    /// [`Orchestrator::log_event`] / [`Orchestrator::flush_journal_batch`]）。
    pub(crate) static JOURNAL_BATCH: std::cell::RefCell<Vec<JournalEvent>>;
}

/// 裁剪已被快照吸收的事件历史（留存策略）。
///
/// 必须在**水位成功落盘之后**调用：此时 `up_to` 之前的事件已进快照，删掉它们
/// 只影响审计，不影响恢复。水位**之后**的事件永不裁剪——重放需要它们。
/// `event_log_max_events_per_workflow == 0` 时不做任何事（保守默认）。
///
/// 两条 flush 路径（`start_persist_flush` / `flush_dirty`）共用本函数，
/// 避免留存语义在两条路径上漂移。
pub(crate) fn trim_absorbed_history(
    event_log: Option<&Arc<dyn EventLog>>,
    config: &ActantConfig,
    workflow_id: &WorkflowId,
    watermark: Option<&EventId>,
) {
    let keep = config.workflow.event_log_max_events_per_workflow;
    if keep == 0 {
        return;
    }
    let (Some(log), Some(up_to)) = (event_log, watermark) else {
        return;
    };
    let topic = workflow_topic(workflow_id);
    match log.trim_absorbed(&topic, up_to, keep) {
        Ok(0) => {}
        Ok(n) => tracing::debug!(
            workflow = %workflow_id.as_str(),
            trimmed = n,
            keep,
            "trimmed event history absorbed by snapshot watermark"
        ),
        Err(e) => tracing::warn!(
            workflow = %workflow_id.as_str(),
            error = %e,
            "failed to trim event history"
        ),
    }
}

/// 将工作流事件写入 event_log（若存在），返回事件 ID 供调用方记录事件水位。
///
/// 序列化或追加失败仅记录 warn 日志——事件日志供外部观测，写入失败不阻断
/// 核心状态推进。独立于 `Orchestrator` 实例，供超时 watcher 等仅持有
/// `event_log` 克隆的后台任务复用。返回 `None` 表示事件未成功写入
/// （无 event_log 或追加失败），调用方不得推进水位。
pub(crate) fn append_event(
    event_log: Option<&Arc<dyn EventLog>>,
    payload: JournalEvent,
) -> Option<EventId> {
    let log = event_log?;
    let topic = payload.topic();
    match postcard::to_allocvec(&payload) {
        Ok(bytes) => match log.append(&topic, &bytes) {
            Ok(id) => Some(id),
            Err(e) => {
                tracing::warn!(error = %e, topic = %topic, "failed to append workflow event");
                None
            }
        },
        Err(e) => {
            tracing::warn!(error = %e, topic = %topic, "failed to serialize workflow event");
            None
        }
    }
}

/// 移除一个数据损坏的工作流：墓碑 → 删快照 → 记录 `Recovered{corrupt}` → 隐藏 topic。
///
/// 墓碑必须先于任何删除落盘成功：否则会留下「快照已删、topic 可见、无墓碑」，
/// 下次恢复补建空 slot 并重放旧事件，把已完成的任务重新派发（重复副作用）。
/// 墓碑写失败时保留现场，不清理。
///
/// 三个调用点共用：快照槽位损坏、重放读取失败、重放解码失败。后两者若只
/// 跳过而不清理，`recover` 已把 Running 重置为 Pending，随后的
/// `recover_ready_tasks` 会重新派发这些任务。
async fn discard_corrupt_workflow(
    state: &OrchestratorState,
    store: &Store,
    event_log: Option<&Arc<dyn EventLog>>,
    workflow_id: &WorkflowId,
) {
    if event_log.is_some()
        && append_event(
            event_log,
            JournalEvent::Evicted {
                workflow_id: workflow_id.clone(),
            },
        )
        .is_none()
    {
        tracing::error!(
            workflow = %workflow_id.as_str(),
            "failed to persist eviction marker for corrupt workflow; keeping state intact"
        );
        return;
    }
    state.remove_workflow(workflow_id);
    delete_all_workflow_keys(store, workflow_id).await;
    crate::metrics::inc_workflows_recovered_corrupt();
    tracing::warn!(
        workflow = %workflow_id.as_str(),
        "workflow removed due to corrupt data"
    );
    // 记录损坏恢复事件（corrupt=true）供外部观测。必须在 hide_topic 之前写：
    // append 的「再次追加即恢复可见」语义会把刚隐藏的 topic 重新暴露给扫描。
    Orchestrator::log_recovered_event(event_log.map(|log| log.as_ref()), workflow_id, 0, true);
    if let Some(log) = event_log {
        let topic = workflow_topic(workflow_id);
        if let Err(e) = log.hide_topic(&topic) {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                error = %e,
                "failed to hide corrupt workflow topic from recovery scan"
            );
        }
    }
}

/// 删除一个 workflow 的全部持久化槽位 key。
///
/// `discard_corrupt_workflow` 与 `evict_workflow` 共用：删除清单逐字重复
/// 会让新增槽位时漏删其一，留下孤儿 key。结果分槽数量随完成任务数增长，
/// 按前缀扫描合并进同一个删除事务——逐 key 提交在 `Sync` 模式下会退化为
/// 同等数量的 fsync。
async fn delete_all_workflow_keys(store: &crate::runtime::state::Store, workflow_id: &WorkflowId) {
    let mut keys = vec![
        dag_key(workflow_id),
        exec_key(workflow_id),
        pending_key(workflow_id),
        result_key(workflow_id),
        wait_key(workflow_id),
        signal_buf_key(workflow_id),
        context_key(workflow_id),
        event_seq_key(workflow_id),
    ];
    match store
        .scan_prefix_keys(&task_result_prefix(workflow_id))
        .await
    {
        Ok(slot_keys) => keys.extend(slot_keys),
        Err(e) => tracing::warn!(
            workflow = %workflow_id.as_str(),
            error = %e,
            "failed to scan task result slots for deletion"
        ),
    }
    if let Err(e) = store.delete_batch(&keys).await {
        tracing::warn!(
            workflow = %workflow_id.as_str(),
            count = keys.len(),
            error = %e,
            "failed to delete workflow keys"
        );
    }
}

/// 删除某工作流的全部任务结果分槽（终态打包后或淘汰时调用）。
pub(super) async fn delete_task_result_keys(
    store: &crate::runtime::state::Store,
    workflow_id: &WorkflowId,
) {
    let prefix = task_result_prefix(workflow_id);
    let keys = match store.scan_prefix_keys(&prefix).await {
        Ok(keys) => keys,
        Err(e) => {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                error = %e,
                "failed to scan task result slots for deletion"
            );
            return;
        }
    };
    if let Err(e) = store.delete_batch(&keys).await {
        tracing::warn!(
            workflow = %workflow_id.as_str(),
            count = keys.len(),
            error = %e,
            "failed to delete task result slots"
        );
    }
}

/// 序列化单个持久化槽位；失败时记录日志并返回 `None`。
fn encode_slot<E: std::fmt::Display>(
    slot_name: &str,
    workflow_id: &WorkflowId,
    encoded: std::result::Result<Vec<u8>, E>,
) -> Option<Arc<Vec<u8>>> {
    match encoded {
        Ok(bytes) => Some(Arc::new(bytes)),
        Err(e) => {
            tracing::error!(
                workflow = %workflow_id.as_str(),
                slot = slot_name,
                error = %e,
                "persist: failed to serialize workflow slot"
            );
            None
        }
    }
}

/// 单个工作流一轮落盘的全部槽位，以及该轮**捕获时**的事件水位。
struct SlotSnapshot {
    workflow_id: WorkflowId,
    entries: Vec<(String, Arc<Vec<u8>>)>,
    /// 本轮写入的结果分槽任务 ID。写盘成功后据此清除待写标记。
    result_ids: Vec<TaskId>,
    /// 捕获时的水位。裁剪必须用它（而不是裁剪时刻的实时水位），否则会把
    /// 「捕获之后、落盘之前」新增的事件当成已吸收而删掉。
    watermark: Option<EventId>,
}

/// 单工作流一轮落盘的结果。
enum SlotOutcome {
    /// 全部槽位序列化成功。
    Ready(SlotSnapshot),
    /// 工作流已不在内存（并发淘汰），本无需落盘。
    Gone,
    /// 任一槽位序列化失败——本轮该工作流的槽位一个都不写。
    Failed,
}

/// 收集单个工作流的全部持久化槽位。
///
/// **全成全败**：exec/pending 快照与事件水位若分裂成「一个成功一个失败」，
/// 重启后那段历史已被按水位裁剪，而快照里又没有它，历史不可恢复。因此任一
/// 槽位失败即整体放弃，由调用方重新标脏、下一轮重试。
/// 单次落盘 pass 的公共腿：collect → 写 → 重标脏 → 裁剪。后台循环与
/// `flush_dirty` 共用同一序列，避免两处口径漂移导致双写。
///
/// 写入失败返回 `Err`，且 drained 的工作流已整批重标脏（状态不丢，下一轮
/// flush 重试）；快照序列化全失败不视为错误（重新标脏，下一轮拾取）。
/// 调用方负责持有 `flush_lock` 并先 `drain_dirty`。
async fn run_flush_pass(
    state: &OrchestratorState,
    store: &Store,
    event_log: Option<&Arc<dyn EventLog>>,
    config: &ActantConfig,
    dirty_ids: &[WorkflowId],
) -> Result<()> {
    let plan = FlushPlan::collect(state, dirty_ids);
    if plan.snapshots.is_empty() {
        // 序列化全失败（或工作流已被淘汰）：重新标脏，不当作错误。
        plan.mark_retry(state, false);
        return Ok(());
    }
    if let Err(e) = store.put_batch_shared(&plan.entries()).await {
        plan.mark_retry(state, true);
        return Err(e);
    }
    plan.mark_retry(state, false);
    // 水位已落盘：此刻裁剪"已进快照"的历史才是安全的。
    plan.clear_persisted_results(state);
    plan.trim_persisted(event_log, config);
    Ok(())
}

fn collect_slots(state: &OrchestratorState, workflow_id: &WorkflowId) -> SlotOutcome {
    let (watermark, result_ids, exec_bytes, pending_bytes, dag_bytes) = {
        let Some(slot) = state.lock_slot_read(workflow_id) else {
            return SlotOutcome::Gone;
        };
        // 水位先于快照捕获：保证任何已计入水位的状态变更必然已包含在快照中；
        // 反向窗口（捕获后、序列化前的变更）由重放幂等守卫兜底。
        let watermark = state.event_seq(workflow_id);
        // 待写结果集合只读不清理：写盘成功后才按这些 ID 清除，收集后新完成
        // 的任务留在集合里交给下一轮，不会被误标为已落盘。
        let result_ids = state.pending_result_ids(workflow_id);
        let exec_bytes =
            match encode_slot("execution", workflow_id, serialize_rkyv(&slot.execution)) {
                Some(b) => b,
                None => return SlotOutcome::Failed,
            };
        let pending_bytes = match encode_slot("pending", workflow_id, serialize_rkyv(&slot.pending))
        {
            Some(b) => b,
            None => return SlotOutcome::Failed,
        };
        // dag 与 exec/pending/水位同批捕获：恢复闭合性要求「磁盘四元组
        // {dag, exec, pending, 水位} 恒为同一时刻的一致快照」。若只推进 journal
        // 而不同步写 dag，会出现「水位 ≥ NodeAdded 但 dag 缺节点」的缺口
        // （重放命中检测仅查 dag，缺节点会把已完成任务重建派发）。
        let dag_bytes = match encode_slot("dag", workflow_id, serialize_rkyv(&slot.dag)) {
            Some(b) => b,
            None => return SlotOutcome::Failed,
        };
        (watermark, result_ids, exec_bytes, pending_bytes, dag_bytes)
    };

    let mut entries = vec![
        (dag_key(workflow_id), dag_bytes),
        (exec_key(workflow_id), exec_bytes),
        (pending_key(workflow_id), pending_bytes),
    ];
    if let Some(table) = state.clone_waitpoints(workflow_id) {
        match encode_slot("waitpoints", workflow_id, postcard::to_allocvec(&table)) {
            Some(b) => entries.push((wait_key(workflow_id), b)),
            None => return SlotOutcome::Failed,
        }
    }
    if let Some(buf) = state.clone_pending_signals(workflow_id) {
        match encode_slot("signal buffer", workflow_id, postcard::to_allocvec(&buf)) {
            Some(b) => entries.push((signal_buf_key(workflow_id), b)),
            None => return SlotOutcome::Failed,
        }
    }
    if let Some(id) = watermark {
        match encode_slot("event watermark", workflow_id, postcard::to_allocvec(&id)) {
            Some(b) => entries.push((event_seq_key(workflow_id), b)),
            None => return SlotOutcome::Failed,
        }
    }
    if let Some(table) = state.clone_context_values(workflow_id) {
        match encode_slot("context values", workflow_id, postcard::to_allocvec(&table)) {
            Some(b) => entries.push((context_key(workflow_id), b)),
            None => return SlotOutcome::Failed,
        }
    }

    // 结果分槽：只写本轮新增的完成任务。每个结果只在首次落盘时拷贝一次，
    // 之后不再随执行快照重编码。没有结果字节的待写条目（理论上不可达）保留
    // 在待写集合里，由下一轮继续尝试。
    let mut written_result_ids = Vec::with_capacity(result_ids.len());
    if !result_ids.is_empty() {
        let Some(slot) = state.lock_slot_read(workflow_id) else {
            return SlotOutcome::Gone;
        };
        for task_id in result_ids {
            let Some(result) = slot
                .execution
                .tasks
                .get(&task_id)
                .and_then(|task| task.result.as_ref())
            else {
                tracing::warn!(
                    workflow = %workflow_id.as_str(),
                    task = %task_id.as_str(),
                    "pending task result has no payload in execution; skipping result slot"
                );
                continue;
            };
            // 直接共享 `Arc`：写入线程只借切片，不再复制一份结果字节。
            entries.push((task_result_key(workflow_id, &task_id), Arc::clone(result)));
            written_result_ids.push(task_id);
        }
    }

    SlotOutcome::Ready(SlotSnapshot {
        workflow_id: workflow_id.clone(),
        entries,
        result_ids: written_result_ids,
        watermark,
    })
}

/// 一轮 flush 的产物：可提交的槽位、需要重试的、被淘汰的。
struct FlushPlan {
    snapshots: Vec<SlotSnapshot>,
    retry: Vec<WorkflowId>,
}

impl FlushPlan {
    fn collect(state: &OrchestratorState, dirty_ids: &[WorkflowId]) -> Self {
        let mut snapshots = Vec::with_capacity(dirty_ids.len());
        let mut retry = Vec::new();
        for workflow_id in dirty_ids {
            match collect_slots(state, workflow_id) {
                SlotOutcome::Ready(s) => snapshots.push(s),
                SlotOutcome::Gone => {}
                SlotOutcome::Failed => retry.push(workflow_id.clone()),
            }
        }
        Self { snapshots, retry }
    }

    fn entries(&self) -> Vec<(String, Arc<Vec<u8>>)> {
        self.snapshots
            .iter()
            .flat_map(|s| s.entries.iter().cloned())
            .collect()
    }

    /// 把本轮未写成的工作流重新标脏（序列化失败与写入失败都走这里）。
    ///
    /// 结果分槽标记不在此清理：只有 `put_batch` 成功后才由
    /// [`Self::clear_persisted_results`] 清除，失败时保持待写、下一轮重试。
    fn mark_retry(&self, state: &OrchestratorState, write_failed: bool) {
        for workflow_id in &self.retry {
            state.mark_dirty(workflow_id);
        }
        if write_failed {
            for snapshot in &self.snapshots {
                state.mark_dirty(&snapshot.workflow_id);
            }
        }
    }

    /// 结果分槽与本轮快照同一事务提交成功：清除对应的待写标记。
    fn clear_persisted_results(&self, state: &OrchestratorState) {
        for snapshot in &self.snapshots {
            state.clear_result_dirty(&snapshot.workflow_id, &snapshot.result_ids);
        }
    }

    /// 水位已落盘后裁剪各工作流已被快照吸收的历史。
    fn trim_persisted(&self, event_log: Option<&Arc<dyn EventLog>>, config: &ActantConfig) {
        for snapshot in &self.snapshots {
            trim_absorbed_history(
                event_log,
                config,
                &snapshot.workflow_id,
                snapshot.watermark.as_ref(),
            );
        }
    }
}

/// 从 Store 恢复任务结果（执行快照的 rkyv 布局不携带结果）。
///
/// 优先按任务分槽读取；仍有 Completed 任务缺结果时回退到终态打包结果
/// （终态落盘会删除分槽，二者必有其一）。返回最终仍缺结果的任务 ID。
pub(super) async fn restore_task_results(
    store: &crate::runtime::state::Store,
    workflow_id: &WorkflowId,
    execution: &mut WorkflowExecution,
) -> Vec<TaskId> {
    let prefix = task_result_prefix(workflow_id);
    match store.scan_prefix(&prefix).await {
        Ok(entries) => {
            for (key, bytes) in entries {
                let Some(task_id_str) = key.strip_prefix(&prefix) else {
                    continue;
                };
                let task_id = TaskId::from(task_id_str.to_string());
                if let Some(task) = execution.tasks.get_mut(&task_id) {
                    if task.state == Phase::Completed && task.result.is_none() {
                        task.result = Some(Arc::new(bytes));
                    }
                }
            }
        }
        Err(e) => {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                error = %e,
                "failed to scan task result slots during recovery"
            );
        }
    }

    let missing = |execution: &WorkflowExecution| -> Vec<TaskId> {
        execution
            .tasks
            .iter()
            .filter(|(_, task)| task.state == Phase::Completed && task.result.is_none())
            .map(|(id, _)| id.clone())
            .collect()
    };
    if missing(execution).is_empty() {
        return Vec::new();
    }

    // 终态打包结果：按 task_id 升序包含全部 Completed 结果。
    let packed = match store.get(&result_key(workflow_id)).await {
        Ok(value) => value,
        Err(e) => {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                error = %e,
                "failed to read packed workflow result during recovery"
            );
            None
        }
    };
    if let Some(packed) = packed {
        // 终态结果键只由 `pack_group` 写入（带 TAG_GROUP）。解码失败即数据
        // 损坏，不得把整段字节当作"单结果"塞给某个完成任务——那会把损坏的
        // 组编码静默变成合法结果。保留 missing 让调用方按缺失处理（恢复期
        // 标记 corrupt / 接管期告警）。
        let items = match crate::common::unpack_payload(&packed) {
            Ok(items) => items,
            Err(e) => {
                tracing::error!(
                    workflow = %workflow_id.as_str(),
                    error = %e,
                    "packed result payload is corrupt or unrecognized; \
                     completed tasks will be reported as missing results"
                );
                Vec::new()
            }
        };
        let mut completed: Vec<TaskId> = execution
            .tasks
            .iter()
            .filter(|(_, task)| task.state == Phase::Completed)
            .map(|(id, _)| id.clone())
            .collect();
        completed.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        if completed.len() == items.len() {
            for (task_id, bytes) in completed.into_iter().zip(items) {
                if let Some(task) = execution.tasks.get_mut(&task_id) {
                    task.result = Some(Arc::new(bytes));
                }
            }
        } else {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                completed = completed.len(),
                packed = items.len(),
                "packed result count does not match completed tasks"
            );
        }
    }

    missing(execution)
}

/// 把 gossip 收到的结果分槽应用到执行快照（只填充 Completed 任务）。
fn apply_task_results(execution: &mut WorkflowExecution, results: HashMap<TaskId, Arc<Vec<u8>>>) {
    for (task_id, bytes) in results {
        if let Some(task) = execution.tasks.get_mut(&task_id) {
            if task.state == Phase::Completed {
                task.result = Some(bytes);
            }
        }
    }
}

/// 非终态执行快照的 Running→Pending 重置（recover / adopt / restore 共用）。
///
/// 只重置崩溃或接管时仍在 Running 的任务，attempt 同步递增（重派发推进派发
/// 代数，旧代在途结果被 fencing 丢弃）。Failed 是已裁决的终态（Continue 策略
/// 下工作流可能仍未终态），重置为 Pending 会让失败任务在恢复后绕过重试预算
/// 重跑，故保持终态不动。
fn reset_running_tasks(execution: &mut WorkflowExecution) {
    if execution.is_terminal() {
        return;
    }
    let task_ids: Vec<TaskId> = execution.tasks.keys().cloned().collect();
    for tid in &task_ids {
        if execution
            .tasks
            .get(tid)
            .is_some_and(|task| task.state == Phase::Running)
        {
            execution.reset_task(tid, false, true);
        }
    }
}

/// 缺失 pending 快照时按「未完成前驱数」重建 pending 计数（降级重建）。
///
/// 已终态前驱（Completed/Failed/Cancelled）不应继续挡住后继；用总前驱数兜底
/// 会把已完成前驱仍算作阻塞，恢复后没有任何 ready 任务，工作流停在 Running
/// 永不推进。
/// 由 `(dag, execution)` 重建「还需几个前驱成功」的计数。
///
/// 配额由图语义给出（默认 = 前驱数）：`AnyOf` 只需一个，`Quorum(k)` 需 k 个。
/// 已经成功的前驱直接抵扣配额——否则恢复后的 `AnyOf` 合流会等一个**已经完成**
/// 的前驱再减一次，永远凑不齐。
pub(crate) fn rebuild_pending(dag: &Dag, execution: &WorkflowExecution) -> HashMap<TaskId, usize> {
    let semantics = execution.graph_semantics();
    let mut pending = HashMap::new();
    for node in dag.nodes() {
        let quota = semantics.quorum(dag.predecessor_count(&node.task_id));
        let completed = dag
            .predecessors_of(&node.task_id)
            .into_iter()
            .filter(|pred| {
                execution
                    .tasks
                    .get(&pred.task_id)
                    .is_some_and(|task| task.state == Phase::Completed)
            })
            .count();
        pending.insert(node.task_id.clone(), quota.saturating_sub(completed));
    }
    pending
}

/// gossip 全量合并的单任务裁决：原规则「本地终态 或 incoming 非终态 → 保留
/// 本地」，显式化为函数以便与 attempt fencing 组合阅读。
fn local_terminal_or_fresher(
    local: &crate::runtime::workflow::dag::TaskState,
    incoming: &crate::runtime::workflow::dag::TaskState,
) -> bool {
    local.state.is_terminal() || !incoming.state.is_terminal()
}

impl Orchestrator {
    /// 记录一条工作流事件。
    ///
    /// 在 [`JOURNAL_BATCH`] 作用域内只把事件暂存到批次缓冲，出作用域后由
    /// [`Orchestrator::flush_journal_batch`] 按 topic 合并成一次
    /// `append_events`；作用域外（超时 watcher、单条回灌）仍立即同步追加，
    /// 水位语义与 [`EventLog::append`] 的同步契约一致。
    pub(crate) fn log_event(&self, payload: JournalEvent) {
        let mut pending = Some(payload);
        let buffered = JOURNAL_BATCH.try_with(|batch| {
            if let Some(payload) = pending.take() {
                batch.borrow_mut().push(payload);
            }
        });
        if buffered.is_ok() {
            return;
        }
        let Some(payload) = pending else {
            return;
        };
        let workflow_id = payload.workflow_id().clone();
        if let Some(id) = append_event(self.event_log.as_ref(), payload) {
            // 水位守卫：evict 与结果回灌竞态窗口内（has_workflow 检查之后、
            // 写守卫释放前后），被淘汰工作流的迟到事件会把已清理的水位插回
            // 内存。事件本体仍追加（topic 已隐藏，审计面无害），只有水位
            // 不复活——与 waitpoint / context 位点的 contains_workflow 守卫
            // 同一纪律，下沉到本单点覆盖全部调用方。
            if self.state.contains_workflow(&workflow_id) {
                self.state.record_event_seq(&workflow_id, id);
            }
        } else if self.event_log.is_some() {
            // 封口 / deadline 等「只存在于内存」的状态也经本路径入历史。
            // 写入失败时把工作流标脏，让同步快照至少承载该状态，否则崩溃后
            // 恢复既拿不到快照、也重放不出事件，会永久丢失封口或超时保护。
            // 未配置 event_log 时不标脏：那不是写入失败，无需额外 flush。
            self.state.mark_dirty(&workflow_id);
        }
    }

    /// 提交 [`JOURNAL_BATCH`] 中暂存的全部事件。
    ///
    /// 只在批次作用域内调用，作用域外调用是 no-op。整批事件经
    /// [`EventLog::append_events`] 单事务落盘；成功后才推进各工作流水位
    /// （最后一条事件的 ID），失败则整批把涉及的工作流标脏，避免同步快照
    /// 漏掉只存在于内存的状态。
    pub(crate) fn flush_journal_batch(&self) {
        let Ok(events) = JOURNAL_BATCH.try_with(|batch| std::mem::take(&mut *batch.borrow_mut()))
        else {
            return;
        };
        if events.is_empty() {
            return;
        }
        self.append_journal_events(events);
    }

    fn append_journal_events(&self, events: Vec<JournalEvent>) {
        let Some(log) = self.event_log.as_ref() else {
            return;
        };
        let mut encoded: Vec<(String, Vec<u8>)> = Vec::with_capacity(events.len());
        let mut workflows: Vec<WorkflowId> = Vec::with_capacity(events.len());
        let mut dirty: HashSet<WorkflowId> = HashSet::new();
        for payload in events {
            let workflow_id = payload.workflow_id().clone();
            let topic = payload.topic();
            match postcard::to_allocvec(&payload) {
                Ok(bytes) => {
                    encoded.push((topic, bytes));
                    workflows.push(workflow_id);
                }
                Err(e) => {
                    tracing::warn!(
                        workflow = %workflow_id.as_str(),
                        error = %e,
                        "failed to serialize workflow event in batch; event skipped"
                    );
                    dirty.insert(workflow_id);
                }
            }
        }
        if encoded.is_empty() {
            for workflow_id in dirty {
                self.state.mark_dirty(&workflow_id);
            }
            return;
        }
        let refs: Vec<(&str, &[u8])> = encoded
            .iter()
            .map(|(topic, bytes)| (topic.as_str(), bytes.as_slice()))
            .collect();
        match log.append_events(&refs) {
            Ok(ids) => {
                // 同一工作流可能有多条事件：水位取批次内最后一条。ids 与
                // encoded/workflows 一一对应，按原顺序覆盖即得最后一条。
                let mut last: HashMap<WorkflowId, EventId> = HashMap::new();
                for (workflow_id, id) in workflows.into_iter().zip(ids) {
                    last.insert(workflow_id, id);
                }
                for (workflow_id, id) in last {
                    if self.state.contains_workflow(&workflow_id) {
                        self.state.record_event_seq(&workflow_id, id);
                    }
                }
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    count = encoded.len(),
                    "failed to append batched workflow events"
                );
                dirty.extend(workflows);
            }
        }
        for workflow_id in dirty {
            self.state.mark_dirty(&workflow_id);
        }
    }

    /// 原子记录同一工作流的一批事件。
    ///
    /// journal-first 提交使用：`Submitted` 与全部 `NodeAdded` 必须在同一批
    /// 可见，恢复期才不会重放出半个 DAG。任一条序列化失败则整批不写。
    pub(crate) fn log_events(&self, payloads: &[JournalEvent]) {
        let Some(first) = payloads.first() else {
            return;
        };
        let workflow_id = first.workflow_id().clone();
        let topic = first.topic();
        let Some(log) = self.event_log.as_ref() else {
            return;
        };
        let mut encoded = Vec::with_capacity(payloads.len());
        for payload in payloads {
            match postcard::to_allocvec(payload) {
                Ok(bytes) => encoded.push(bytes),
                Err(e) => {
                    tracing::warn!(
                        workflow = %workflow_id.as_str(),
                        error = %e,
                        "failed to serialize workflow event batch; batch skipped"
                    );
                    self.state.mark_dirty(&workflow_id);
                    return;
                }
            }
        }
        let refs: Vec<(&str, &[u8])> = encoded
            .iter()
            .map(|payload| (topic.as_str(), payload.as_slice()))
            .collect();
        match log.append_events(&refs) {
            Ok(ids) => {
                if let Some(last) = ids.last() {
                    // 与 log_event 同一水位守卫（提交路径 workflow 必在 slot，
                    // 守卫恒真；统一纪律防新调用方在淘汰竞态窗口复用本路径）。
                    if self.state.contains_workflow(&workflow_id) {
                        self.state.record_event_seq(&workflow_id, *last);
                    }
                }
            }
            Err(e) => {
                tracing::warn!(
                    workflow = %workflow_id.as_str(),
                    error = %e,
                    "failed to append workflow event batch"
                );
                // journal-first 提交：整批没写进历史时，同步快照是崩溃后唯一的
                // 恢复凭据，标脏确保 flush 不会把它漏掉。
                self.state.mark_dirty(&workflow_id);
            }
        }
    }

    /// 记录任务派发。由 Worker 在任务被本地接受执行时经 WorkflowActor 调用。
    ///
    /// 只迁移节点状态到 Running，不追加 journal 事件：派发/运行态在快照加载时
    /// 都会重置为 Pending 以便重派发，追加 journal 的同步 fsync 是纯审计成本，
    /// 审计价值由 tracing 承担。
    pub(crate) fn log_task_dispatched(&self, workflow_id: &WorkflowId, task_id: &TaskId) {
        tracing::debug!(
            workflow = %workflow_id.as_str(),
            task = %task_id.as_str(),
            "task dispatched"
        );
    }

    /// 从持久化 [Store] 恢复 orchestrator 状态。
    ///
    /// **recover = 快照 + 其后事件重放，别无第三路。** 快照是 dirty-flush 写入的
    /// 重放加速缓存，事实源是 event_log；两者按 `EventId` 水位对齐。
    ///
    /// 完整语义（快照加载、幂等重放、`Recovered` 事件、损坏 workflow 处理）
    /// 见 `docs/architecture/recovery.md`。
    pub async fn recover(
        store: Store,
        config: ActantConfig,
        event_log: Option<Arc<dyn EventLog>>,
    ) -> Result<Self> {
        config.validate()?;
        let state = Arc::new(OrchestratorState::new());

        // 跟踪所有反序列化失败的 workflow ID。任意一类条目损坏即视为整个 workflow 损坏。
        let mut corrupt: HashSet<WorkflowId> = HashSet::new();

        // 恢复期只看得见内置语义（宿主注册的实现由装配完成后重挂，见
        // `Orchestrator::with_graph_semantics`）；注册表重挂期间不可变，
        // 全部 DAG 共享一份即可。
        let builtin_registry = crate::runtime::workflow::semantics::GraphSemanticsRegistry::new();
        let dag_entries = store.scan_prefix(STORE_KEY_DAG).await?;
        for (key, data) in dag_entries {
            let wf_id_str = key.strip_prefix(STORE_KEY_DAG).unwrap_or(&key);
            let wf_id = WorkflowId::from(wf_id_str.to_string());
            match crate::common::serialization::deserialize_rkyv_value::<Dag>(&data) {
                Ok(dag) => {
                    let task_ids: Vec<TaskId> = dag.nodes().map(|n| n.task_id.clone()).collect();
                    let mut execution = WorkflowExecution::new(wf_id.clone(), task_ids)
                        .with_failure_strategy(dag.failure_strategy);
                    // 语义随 DAG 落盘，恢复时按声明重挂——不能因为重启就把
                    // `AnyOf`/`Quorum` 工作流当 `AllOf` 继续跑。
                    crate::runtime::workflow::semantics::attach_declared_semantics(
                        &builtin_registry,
                        &dag,
                        &mut execution,
                    );
                    let pending = rebuild_pending(&dag, &execution);
                    state.insert_workflow(wf_id, dag, execution, pending);
                }
                Err(e) => {
                    tracing::warn!(
                        workflow = %wf_id_str,
                        error = ?e,
                        "recover: corrupt dag entry, marking workflow as corrupt",
                    );
                    corrupt.insert(wf_id);
                }
            }
        }

        let exec_entries = store.scan_prefix(STORE_KEY_EXEC).await?;
        for (key, data) in exec_entries {
            let wf_id_str = key.strip_prefix(STORE_KEY_EXEC).unwrap_or(&key);
            let wf_id = WorkflowId::from(wf_id_str.to_string());
            match crate::common::serialization::deserialize_rkyv_value::<WorkflowExecution>(&data) {
                Ok(mut execution) => {
                    // 执行快照不含结果：从分槽（或终态打包）补回。缺结果是
                    // 数据损坏——分槽与快照同批写入、打包结果覆盖全部完成
                    // 任务，正常路径不可能出现缺口。
                    let missing = restore_task_results(&store, &wf_id, &mut execution).await;
                    if !missing.is_empty() {
                        tracing::warn!(
                            workflow = %wf_id_str,
                            missing = missing.len(),
                            "recover: completed tasks missing result payload; marking workflow as corrupt"
                        );
                        corrupt.insert(wf_id);
                        continue;
                    }
                    reset_running_tasks(&mut execution);
                    if let Some(mut slot) = state.lock_slot_write(&wf_id) {
                        slot.execution = execution;
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        workflow = %wf_id_str,
                        error = ?e,
                        "recover: corrupt exec entry, marking workflow as corrupt",
                    );
                    corrupt.insert(wf_id);
                }
            }
        }

        let pending_entries = store.scan_prefix(STORE_KEY_PENDING).await?;
        let mut pending_restored: HashSet<WorkflowId> = HashSet::new();
        for (key, data) in pending_entries {
            let wf_id_str = key.strip_prefix(STORE_KEY_PENDING).unwrap_or(&key);
            let wf_id = WorkflowId::from(wf_id_str.to_string());
            match crate::common::serialization::deserialize_rkyv_value::<HashMap<TaskId, usize>>(
                &data,
            ) {
                Ok(pending) => {
                    if let Some(mut slot) = state.lock_slot_write(&wf_id) {
                        slot.pending = pending;
                    }
                    pending_restored.insert(wf_id);
                }
                Err(e) => {
                    tracing::warn!(
                        workflow = %wf_id_str,
                        error = ?e,
                        "recover: corrupt pending entry, marking workflow as corrupt",
                    );
                    corrupt.insert(wf_id);
                }
            }
        }

        // pending 快照缺失的工作流（journal-first 提交后未 flush 即崩溃，或
        // 旧版本数据）：按「未完成前驱数」降级重建，对齐 adopt / restore 的
        // 容错语义。此时 execution 已加载完毕，已完成前驱不再阻塞后继；
        // DAG 阶段的占位 pending（全量前驱数，当时 execution 尚未加载）被覆盖。
        for entry in state.slots.iter() {
            if pending_restored.contains(entry.key()) || corrupt.contains(entry.key()) {
                continue;
            }
            let mut slot = entry.value().write();
            slot.pending = rebuild_pending(&slot.dag, &slot.execution);
        }

        // 等待点快照与事件水位：与 exec/pending 同批落盘的加速缓存。
        let wait_entries = store.scan_prefix(STORE_KEY_WAIT).await?;
        for (key, data) in wait_entries {
            let wf_id_str = key.strip_prefix(STORE_KEY_WAIT).unwrap_or(&key);
            let wf_id = WorkflowId::from(wf_id_str.to_string());
            match postcard::from_bytes::<HashMap<String, WaitPoint>>(&data) {
                Ok(table) => {
                    state.waitpoints.insert(wf_id, table.into_iter().collect());
                }
                Err(e) => {
                    // 等待点缓存损坏不影响任务状态恢复：等待点可由事件重放
                    // 补齐（历史是事实源），此处仅记录告警。
                    tracing::warn!(
                        workflow = %wf_id_str,
                        error = ?e,
                        "recover: corrupt waitpoint snapshot, waitpoints will be rebuilt from events"
                    );
                }
            }
        }

        // 信号缓冲快照：与等待点同批恢复，否则"等待点跨重启
        // 存活、递给它的信号不存活"——缓冲在重启路径上等于失效。
        let sigbuf_entries = store.scan_prefix(STORE_KEY_SIGNAL_BUF).await?;
        for (key, data) in sigbuf_entries {
            let wf_id_str = key.strip_prefix(STORE_KEY_SIGNAL_BUF).unwrap_or(&key);
            let wf_id = WorkflowId::from(wf_id_str.to_string());
            match postcard::from_bytes::<HashMap<String, Vec<u8>>>(&data) {
                Ok(table) => {
                    state
                        .pending_signals
                        .insert(wf_id, table.into_iter().collect());
                }
                Err(e) => {
                    // 缓冲损坏只影响"先到的信号"，不阻塞任务状态恢复；与等待点
                    // 快照同一处理口径：告警后继续。
                    tracing::warn!(
                        workflow = %wf_id_str,
                        error = ?e,
                        "recover: corrupt signal buffer snapshot, buffered signals dropped"
                    );
                }
            }
        }

        // 确定性上下文值快照：与 exec/pending 同批恢复，重放才能返回同一组值。
        let ctx_entries = store.scan_prefix(STORE_KEY_CONTEXT).await?;
        for (key, data) in ctx_entries {
            let wf_id_str = key.strip_prefix(STORE_KEY_CONTEXT).unwrap_or(&key);
            let wf_id = WorkflowId::from(wf_id_str.to_string());
            match postcard::from_bytes::<HashMap<String, ContextEntry>>(&data) {
                Ok(table) => {
                    state
                        .context_values
                        .insert(wf_id, table.into_iter().collect());
                }
                Err(e) => {
                    // 上下文快照损坏：事务状态恢复不受影响（历史是事实源，
                    // 水位后事件会重建；水位前的值已随快照丢失，仅告警）。
                    tracing::warn!(
                        workflow = %wf_id_str,
                        error = ?e,
                        "recover: corrupt context value snapshot, recorded values dropped"
                    );
                }
            }
        }

        // journal-first 提交可能在快照落盘前崩溃：journal 已有
        // Submitted/NodeAdded，但 DAG/exec/pending 三键缺失。仅扫描快照
        // 发现不了这类工作流，需从 event_log 的 topic 列表补建空 slot，
        // 再由下面的重放从事件重建 DAG、任务与 pending。
        // 补建出的工作流只重放**当前代**的事件：同一 workflow_id 被重用后，
        // topic 里仍有上一代的事件，从头重放会把旧节点插入新 DAG。
        let mut generation_starts: HashMap<WorkflowId, EventId> = HashMap::new();
        // 不缓存全量 journal：两个扫描阶段处理的工作流集合互斥（缺快照 vs
        // 有快照但无水位），缓存不会命中；长历史 × 多 topic 时保留全部条目
        // 会把恢复峰值内存推到 journal 总量。逐 topic 读取、算完标记即释放。
        if let Some(log) = event_log.as_deref() {
            match log.list_topics() {
                Ok(topics) => {
                    for topic in topics {
                        let Some(wf_id_str) =
                            topic.strip_prefix(crate::common::WORKFLOW_TOPIC_PREFIX)
                        else {
                            continue;
                        };
                        if wf_id_str.is_empty() {
                            continue;
                        }
                        let wf_id = WorkflowId::from(wf_id_str.to_string());
                        if state.slots.contains_key(&wf_id) || corrupt.contains(&wf_id) {
                            continue;
                        }
                        // 一次扫描同时定位最后一个 Submitted（新一代起点）与
                        // 最后一个 Evicted（淘汰墓碑）的事件序号。
                        let entries = match log.read_after(&topic, None) {
                            Ok(entries) => entries,
                            Err(e) => {
                                tracing::warn!(
                                    workflow = %wf_id_str,
                                    error = %e,
                                    "recover: failed to read journal topic for generation markers"
                                );
                                continue;
                            }
                        };
                        let (last_submitted, last_evicted) = entries.iter().fold(
                            (None, None),
                            |(sub, ev): (Option<EventId>, Option<EventId>), entry| {
                                match postcard::from_bytes::<JournalEvent>(&entry.payload) {
                                    Ok(JournalEvent::Submitted { .. }) => (Some(entry.id), ev),
                                    Ok(JournalEvent::Evicted { .. }) => (sub, Some(entry.id)),
                                    _ => (sub, ev),
                                }
                            },
                        );
                        // 墓碑只代表写下它之前的那一代。若其后又出现新的
                        // Submitted，说明 id 已被重用，必须允许补建。
                        let current_generation_evicted = match (last_evicted, last_submitted) {
                            (Some(ev), Some(sub)) => ev > sub,
                            (Some(_), None) => true,
                            _ => false,
                        };
                        if current_generation_evicted {
                            continue;
                        }
                        if let Some(start) = last_submitted {
                            generation_starts.insert(wf_id.clone(), start);
                        }
                        let execution = WorkflowExecution::new(wf_id.clone(), Vec::new());
                        state.insert_workflow(wf_id, Dag::new(), execution, HashMap::new());
                        tracing::info!(
                            workflow = %wf_id_str,
                            "recover: workflow discovered from journal (snapshot missing)"
                        );
                    }
                }
                Err(e) => tracing::warn!(
                    error = %e,
                    "recover: failed to list event topics; journal-only workflows will not be recovered"
                ),
            }
        }

        let mut watermarks: HashMap<WorkflowId, EventId> = HashMap::new();
        let seq_entries = store.scan_prefix(STORE_KEY_EVENT_SEQ).await?;
        for (key, data) in seq_entries {
            let wf_id_str = key.strip_prefix(STORE_KEY_EVENT_SEQ).unwrap_or(&key);
            let wf_id = WorkflowId::from(wf_id_str.to_string());
            match postcard::from_bytes::<EventId>(&data) {
                Ok(id) => {
                    watermarks.insert(wf_id, id);
                }
                Err(e) => {
                    tracing::warn!(
                        workflow = %wf_id_str,
                        error = ?e,
                        "recover: corrupt event watermark, events after last flush will not be replayed"
                    );
                }
            }
        }

        // 快照缺失的工作流不能信任持久化水位：水位由 flush 与快照同批写入，
        // 但「dag 快照丢失/落后、水位已推进」是完全可能的组合（快照写失败、
        // 或本节点从未成功写过快照却共享 event_log）。用水位当重放起点会跳过
        // 全部 NodeAdded，把工作流恢复成空图——节点与已完成状态一起丢。
        // 这类工作流一律从当前代起点重放。
        for wf in generation_starts.keys() {
            if watermarks.remove(wf).is_some() {
                tracing::warn!(
                    workflow = %wf.as_str(),
                    "recover: snapshot missing, discarding persisted watermark and replaying from generation start"
                );
            }
        }

        // 有快照但事件水位缺失（旧数据，或 submit 后尚未 flush 就崩溃）：
        // 同一 topic 可能混有上一代事件，重放必须从当前代的 Submitted 起，
        // 否则旧代 NodeAdded 会插进新 DAG、旧代结果会提前终结新工作流。
        if let Some(log) = event_log.as_deref() {
            for entry in state.slots.iter() {
                let wf_id = entry.key();
                if watermarks.contains_key(wf_id) || generation_starts.contains_key(wf_id) {
                    continue;
                }
                let topic = workflow_topic(wf_id);
                let entries = match log.read_after(&topic, None) {
                    Ok(entries) => entries,
                    Err(_) => continue,
                };
                if let Some(last) = entries.iter().rev().find(|entry| {
                    postcard::from_bytes::<JournalEvent>(&entry.payload)
                        .is_ok_and(|ev| matches!(ev, JournalEvent::Submitted { .. }))
                }) {
                    generation_starts.insert(wf_id.clone(), last.id);
                }
            }
        }

        // 任何条目损坏的 workflow：移除内存 slot，并删除 store 中的所有快照
        // 条目，避免"exec 数据悬空而 dag 缺失"等不一致状态在后续操作中触发
        // workflow not found。清理语义（墓碑先行等）见 `discard_corrupt_workflow`。
        if !corrupt.is_empty() {
            tracing::warn!(
                corrupt = corrupt.len(),
                "recovery will discard corrupt workflows"
            );
            for wf_id in &corrupt {
                discard_corrupt_workflow(&state, &store, event_log.as_ref(), wf_id).await;
            }
        }

        let orchestrator = Self {
            state,
            config: config.clone(),
            store: Some(store),
            event_log: event_log.clone(),
            node_id: None,
            network: None,
            origin_endpoint_cache: parking_lot::Mutex::new(None),
            // 恢复期只看得见内置语义；宿主注册的实现由
            // `Orchestrator::with_graph_semantics` 在装配完成后重挂。
            graph_semantics: Arc::new(
                crate::runtime::workflow::semantics::GraphSemanticsRegistry::new(),
            ),
        };

        // 快照加载完成后重放其后的事件，恢复语义唯一化（快照 + 事件重放）。
        let unreplayable = orchestrator
            .replay_events_after_watermarks(event_log.as_deref(), &watermarks, &generation_starts)
            .await;
        // 重放不可信的工作流与槽位损坏同口径：整份丢弃。不能带着「快照已把
        // Running 重置为 Pending、历史却未重放」的状态继续运行，否则这些任务
        // 会被 `recover_ready_tasks` 重新派发（重复副作用）。
        if !unreplayable.is_empty() {
            if let Some(store) = orchestrator.store.as_ref() {
                for wf_id in &unreplayable {
                    discard_corrupt_workflow(
                        &orchestrator.state,
                        store,
                        orchestrator.event_log.as_ref(),
                        wf_id,
                    )
                    .await;
                }
            }
        }

        // 为成功恢复的 workflow 记录恢复事件（corrupt=false）。放在重放与丢弃
        // 之后：损坏 / 不可重放的工作流已不在 slots 中，无需再排除。
        for entry in orchestrator.state.slots.iter() {
            let wf_id = entry.key();
            let slot = entry.value().read();
            let task_count = slot.execution.tasks.len();
            Self::log_recovered_event(event_log.as_deref(), wf_id, task_count, false);
        }

        // 重启后重建淘汰顺序：若队列只由运行期的 complete_terminal 填充，
        // 从快照加载的历史终态工作流永远进不了队列，按 N 淘汰的契约在重启后
        // 失效，状态会随每次重启无限累积。
        let retention = config.workflow.completed_retention_count;
        if retention > 0 {
            let terminal_ids: Vec<WorkflowId> = orchestrator
                .state
                .slots
                .iter()
                .filter(|entry| entry.value().read().execution.is_terminal())
                .map(|entry| entry.key().clone())
                .collect();
            let excess = orchestrator
                .state
                .seed_completed_order(terminal_ids, retention);
            for old_id in excess {
                orchestrator.evict_workflow(&old_id).await;
            }
        }

        // 活跃工作流 gauge 播种：恢复出的非终态 slot 在本节点到达终态时
        // complete_terminal 会 dec，此处不播种会负漂移。损坏剔除发生在
        // 本点之前，不会误计。
        for entry in orchestrator.state.slots.iter() {
            if !entry.value().read().execution.is_terminal() {
                crate::metrics::inc_active_workflows();
            }
        }

        Ok(orchestrator)
    }

    /// 重放各工作流水位之后的事件：recover = 快照 + 事件重放。
    ///
    /// 逐类事件的幂等依据、重放期不做哪些副作用、以及返回的「不可信清单」
    /// 必须由调用方丢弃见 `docs/architecture/recovery.md`「事件重放」。
    async fn replay_events_after_watermarks(
        &self,
        event_log: Option<&dyn EventLog>,
        watermarks: &HashMap<WorkflowId, EventId>,
        generation_starts: &HashMap<WorkflowId, EventId>,
    ) -> Vec<WorkflowId> {
        let mut unreplayable: Vec<WorkflowId> = Vec::new();
        let Some(log) = event_log else {
            return unreplayable;
        };
        // 先收集再重放：iter() 持有 DashMap 分片读锁，而 apply_replayed_event
        // 会对同一 workflow 执行 get_mut（同分片写锁）——循环体内直接重放是
        // DashMap 重入死锁。
        // 无水位的 workflow 从头重放（read_after(None) = 全量）——幂等守卫
        // 保证与快照内容去重；有水位则只重放其后增量。
        let targets: Vec<(WorkflowId, Option<EventId>)> = self
            .state
            .slots
            .iter()
            .map(|entry| {
                let wf = entry.key().clone();
                let wm = watermarks.get(&wf).copied();
                // 补建出的工作流没有快照，重放必须从当前代的 Submitted 开始；
                // 若同时存在旧水位，取两者中较新的那个作为起点。
                let start = generation_starts.get(&wf).copied();
                let effective = match (wm, start) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                (wf, effective)
            })
            .collect();
        for (wf_id, watermark) in targets {
            let topic = workflow_topic(&wf_id);
            // 补建出来的工作流（无快照）必须**包含**当前代的 `Submitted` 事件
            // 本身：它携带图语义声明，跳过会让重启后的工作流按默认语义继续跑。
            // 这条路径只在 Dag 快照缺失时走，全量读本代 journal 可接受；其余
            // 工作流仍只读水位之后的增量。
            let from_generation_start = generation_starts.get(&wf_id).copied();
            let read = match from_generation_start {
                Some(start) => log
                    .read_after(&topic, None)
                    .map(|entries| entries.into_iter().filter(|e| e.id >= start).collect()),
                None => log.read_after(&topic, watermark.as_ref()),
            };
            let entries = match read {
                Ok(entries) => entries,
                Err(e) => {
                    tracing::error!(
                        workflow = %wf_id.as_str(),
                        error = %e,
                        "recover: failed to read events after watermark; workflow marked corrupt"
                    );
                    unreplayable.push(wf_id);
                    continue;
                }
            };
            if entries.is_empty() {
                continue;
            }
            let mut replayed = 0usize;
            let mut decode_failed = false;
            for entry in &entries {
                match postcard::from_bytes::<JournalEvent>(&entry.payload) {
                    Ok(payload) => {
                        self.apply_replayed_event(payload).await;
                        replayed += 1;
                    }
                    Err(e) => {
                        // 跳过单条事件会让它的状态变更永久缺失；而 `recover` 已把
                        // Running 重置为 Pending，后续 `recover_ready_tasks` 会把
                        // 这些任务重新派发（重复副作用）。故整个工作流判为不可信。
                        tracing::error!(
                            workflow = %wf_id.as_str(),
                            error = ?e,
                            "recover: undecodable journal event; workflow marked corrupt"
                        );
                        decode_failed = true;
                        break;
                    }
                }
            }
            if decode_failed {
                unreplayable.push(wf_id);
                continue;
            }
            tracing::info!(
                workflow = %wf_id.as_str(),
                replayed,
                "replayed workflow events after snapshot watermark"
            );
        }
        unreplayable
    }

    /// 按事件语义幂等应用单条重放事件。
    ///
    /// 只做内存状态推进（任务/等待点/节点），不追加事件、不落盘（终态除外，
    /// 见 `replay_events_after_watermarks` 文档）。
    pub(crate) async fn apply_replayed_event(&self, payload: JournalEvent) {
        match payload {
            JournalEvent::TaskCompleted {
                workflow_id,
                task_id,
                result,
            } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                // mark_task_completed 内置终态守卫 + attempt fencing：快照已
                // 包含的完成被拒绝，仅水位后的增量真正推进。
                if slot.execution.mark_task_completed(&task_id, result, None) {
                    // 重放出来的结果同样需要分槽落盘：本轮快照不携带结果，
                    // 下一次 flush 的 exec 快照无法承载它。
                    self.state.mark_result_dirty(&workflow_id, &task_id);
                    // 与在线完成路径共用同一 pending 递减实现，保证
                    // recover_ready_tasks 的 "pending == 0 且 Pending" 过滤
                    // 与崩溃前状态一致。
                    if let Err(e) = slot.decrement_pending_for_successors(&task_id) {
                        tracing::warn!(
                            workflow = %workflow_id.as_str(),
                            task = %task_id.as_str(),
                            error = %e,
                            "replay: failed to decrement successor pending counts"
                        );
                    }
                    self.state.mark_dirty(&workflow_id);
                    if slot.execution.is_terminal() {
                        drop(slot);
                        self.persist_terminal_after_replay(&workflow_id).await;
                    }
                }
            }
            JournalEvent::TaskFailed {
                workflow_id,
                task_id,
                error,
            } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                // 与 on_task_result 单入口一致：失败一律按工作流级语义处理。
                // 重组期重放与在线路径共用同一 DAG 层 `fail_task`（Continue
                // 级联取消需要邻接表），故此处必须解构 `WorkflowSlot`——
                // 整体借用 `slot` 无法同时给出 execution（可变）与 dag（只读）。
                if slot.execution.can_transition_task(&task_id) {
                    let crate::runtime::workflow::orchestrator::types::WorkflowSlot {
                        dag,
                        execution,
                        ..
                    } = &mut *slot;
                    execution.fail_task(dag, &task_id, error, None);
                    self.state.mark_dirty(&workflow_id);
                    if slot.execution.is_terminal() {
                        drop(slot);
                        self.persist_terminal_after_replay(&workflow_id).await;
                    }
                }
            }
            JournalEvent::TaskCancelled {
                workflow_id,
                task_id,
            } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                let was_terminal = slot.execution.is_terminal();
                if slot.execution.cancel_task(&task_id) {
                    self.state.mark_dirty(&workflow_id);
                }
                // 取消可终结工作流（末节点被取消）：与 TaskFailed 回放对称，
                // 需在恢复期落盘终态快照，否则重启后工作流状态回退为非终态。
                let became_terminal = !was_terminal && slot.execution.is_terminal();
                if became_terminal {
                    drop(slot);
                    self.persist_terminal_after_replay(&workflow_id).await;
                }
            }
            JournalEvent::NodeAdded {
                workflow_id,
                node,
                deps,
            } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                let task_id = node.task_id.clone();
                if slot.dag.get_node(&task_id).is_none() {
                    if let Err(e) = slot.dag.add_node(node) {
                        tracing::warn!(
                            workflow = %workflow_id.as_str(),
                            task = %task_id.as_str(),
                            error = %e,
                            "replay: failed to rebuild node from journal"
                        );
                        return;
                    }
                    let mut edge_count = 0usize;
                    let mut completed_deps = 0usize;
                    for dep in deps {
                        if dep == task_id || slot.dag.get_node(&dep).is_none() {
                            continue;
                        }
                        if let Err(e) = slot.dag.add_edge(dep.clone(), task_id.clone()) {
                            tracing::warn!(
                                workflow = %workflow_id.as_str(),
                                task = %task_id.as_str(),
                                error = %e,
                                "replay: failed to rebuild edge from journal"
                            );
                            continue;
                        }
                        edge_count += 1;
                        if slot
                            .execution
                            .tasks
                            .get(&dep)
                            .is_some_and(|task| task.state == Phase::Completed)
                        {
                            completed_deps += 1;
                        }
                    }
                    if !slot.execution.tasks.contains_key(&task_id) {
                        slot.execution.register_task(task_id.clone());
                    }
                    // 与在线路径同一口径：配额来自图语义，已成功前驱抵扣配额。
                    let quota = slot.execution.graph_semantics().quorum(edge_count);
                    slot.pending
                        .insert(task_id, quota.saturating_sub(completed_deps));
                    self.state.mark_dirty(&workflow_id);
                }
            }
            JournalEvent::Started { workflow_id } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                if !slot.execution.is_terminal() {
                    slot.execution.mark_running();
                    self.state.mark_dirty(&workflow_id);
                }
            }
            JournalEvent::StartedAt {
                workflow_id,
                started_at_ms,
            } => {
                // 覆盖 mark_running 在恢复期填入的当前时间，使工作流级
                // deadline 仍从原始启动时刻计时。
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                slot.execution.set_started_at_ms(started_at_ms);
                self.state.mark_dirty(&workflow_id);
            }
            JournalEvent::WaitPointRegistered {
                workflow_id,
                wait_key,
                condition,
            } => {
                // 幂等：同 wait_key 已存在（快照已含）则跳过。
                if self
                    .state
                    .waitpoints
                    .get(&workflow_id)
                    .is_some_and(|t| t.contains_key(&wait_key))
                {
                    return;
                }
                // 与 `register_wait_point` 同款：注册时消费缓冲（若信号先到）。
                // 重放顺序里 `SignalReceived` 可能早于 `WaitPointRegistered`
                //（缓冲场景），不消费就会把已收到的信号丢掉。
                let buffered = matches!(condition, WaitCondition::Signal { .. })
                    .then(|| {
                        self.state
                            .pending_signals
                            .get(&workflow_id)
                            .and_then(|buf| buf.remove(&wait_key).map(|(_, p)| p))
                    })
                    .flatten();
                self.state
                    .waitpoints
                    .entry(workflow_id)
                    .or_default()
                    .entry(wait_key)
                    .or_insert_with(|| WaitPoint {
                        condition,
                        state: match buffered {
                            Some(payload) => WaitPointState::Signaled { payload },
                            None => WaitPointState::Waiting,
                        },
                    });
            }
            JournalEvent::SignalReceived {
                workflow_id,
                wait_key,
                payload,
            } => {
                // 一次取表到底，不写成"先判存在、再 get_mut().expect()"——
                // 那两步之间有窗口，并发移除会让 expect panic（先取后验，避免 TOCTOU）。
                // 等待点不存在 ⇒ 信号先到：入缓冲，等后续 `WaitPointRegistered`
                // 重放时消费；直接丢弃会让"缓冲跨重启失效"
                // （缓冲与等待点同批落盘，是保证跨重启一致性的兜底路径）。
                let Some(table) = self.state.waitpoints.get_mut(&workflow_id) else {
                    self.state
                        .pending_signals
                        .entry(workflow_id)
                        .or_default()
                        .entry(wait_key)
                        .or_insert(payload);
                    return;
                };
                let Some(mut wp) = table.get_mut(&wait_key) else {
                    self.state
                        .pending_signals
                        .entry(workflow_id)
                        .or_default()
                        .entry(wait_key)
                        .or_insert(payload);
                    return;
                };
                if wp.state == WaitPointState::Waiting {
                    wp.state = WaitPointState::Signaled { payload };
                }
            }
            JournalEvent::TimerFired {
                workflow_id,
                wait_key,
            } => {
                if let Some(mut wp) = self
                    .state
                    .waitpoints
                    .entry(workflow_id)
                    .or_default()
                    .get_mut(&wait_key)
                {
                    if wp.state == WaitPointState::Waiting {
                        wp.state = WaitPointState::Signaled {
                            payload: Vec::new(),
                        };
                    }
                }
            }
            JournalEvent::ContextValue {
                workflow_id,
                key,
                kind,
                value,
            } => {
                // 幂等：快照已含同 key 则保留快照值（二者应当一致；不一致说明
                // 快照与历史不同代，保留快照是因为水位已确认其被吸收）。
                self.state
                    .context_values
                    .entry(workflow_id)
                    .or_default()
                    .entry(key)
                    .or_insert(ContextEntry { kind, value });
            }
            JournalEvent::NodesSealed { workflow_id } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                slot.execution.seal_nodes();
                self.state.mark_dirty(&workflow_id);
                if slot.execution.is_terminal() {
                    drop(slot);
                    self.persist_terminal_after_replay(&workflow_id).await;
                }
            }
            JournalEvent::DeadlineSet {
                workflow_id,
                timeout_ms,
            } => {
                if let Some(mut slot) = self.state.lock_slot_write(&workflow_id) {
                    if slot.state == SlotState::Ready {
                        slot.execution.set_deadline_ms(timeout_ms);
                        // 与其它有状态变更的重放分支一致：标脏让后台 flush
                        // 把 deadline 并入快照并推进水位，避免每次重启都从头
                        // 全量重放同一段历史。
                        self.state.mark_dirty(&workflow_id);
                    }
                }
            }
            // `Submitted` 对其余状态无增量语义（已完成的结果由快照吸收），
            // 但**图语义**必须在这里落地：Dag 快照缺失时 slot 是从空 Dag
            // 重建的，`Dag::graph_semantics` 无从恢复——不补这一步，一个
            // `any_of` 工作流重启后会静默按 `all_of` 继续跑。
            JournalEvent::Submitted {
                workflow_id,
                semantics,
                ..
            } => {
                let Some(spec) =
                    crate::runtime::workflow::GraphSemanticsSpec::parse(semantics.as_str())
                else {
                    tracing::warn!(
                        workflow = %workflow_id.as_str(),
                        semantics = %semantics,
                        "replay: unrecognised graph semantics in journal; keeping current"
                    );
                    return;
                };
                let Some(mut guard) = self.state.lock_slot_write(&workflow_id) else {
                    return;
                };
                // 借用拆分：`dag` 只读、`execution` 要写，同一结构体的两个字段。
                let slot = &mut *guard;
                if slot.state != SlotState::Ready || slot.dag.graph_semantics == spec {
                    return;
                }
                slot.dag.graph_semantics = spec;
                crate::runtime::workflow::semantics::attach_declared_semantics(
                    self.graph_semantics.as_ref(),
                    &slot.dag,
                    &mut slot.execution,
                );
                // 就绪配额可能变了（`all_of` → `quorum:2`）：按新语义重算，
                // 否则合流节点会按旧配额永远等不齐。
                slot.pending = super::persistence::rebuild_pending(&slot.dag, &slot.execution);
            }
            // 工作流级终态事件必须与在线路径应用同一内存变换：工作流级
            // `cancel` / `fail_workflow` 只写工作流级事件（逐任务状态翻转
            // 不产生 TaskCancelled / TaskFailed 事件），快照缺失的
            // journal-only 重建若在此 no-op，会把已终态的工作流复活为
            // Running 并重派任务——`complete_terminal` 的「journal 也已记录
            // 终态事件」假设要求重放侧闭合该事实。
            JournalEvent::Cancelled { workflow_id } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                if slot.execution.is_terminal() {
                    // 终态守卫（与 `mark_cancelled` 一致）：已终态不回退，
                    // 也不重复落盘。
                    return;
                }
                slot.execution.mark_cancelled();
                self.state.mark_dirty(&workflow_id);
                drop(slot);
                self.persist_terminal_after_replay(&workflow_id).await;
            }
            JournalEvent::Failed { workflow_id, error } => {
                let mut slot = match self.state.lock_slot_write(&workflow_id) {
                    Some(slot) if slot.state == SlotState::Ready => slot,
                    _ => return,
                };
                if slot.execution.is_terminal() {
                    // 终态守卫（与 `mark_workflow_failed` 一致）：更早的终态
                    // 是更准确的事实源，迟到的失败事件不得改写。
                    return;
                }
                // 与在线 `fail_workflow` 同一变换：Running 任务随工作流一并
                // 置 Failed，错误串进入工作流错误摘要（终态快照与摘要读取
                // 面依赖它）。
                slot.execution.mark_workflow_failed(error);
                self.state.mark_dirty(&workflow_id);
                drop(slot);
                self.persist_terminal_after_replay(&workflow_id).await;
            }
            // `Completed` 无需在此应用：任务事件重放（`mark_task_completed` /
            // `seal_nodes` → `check_workflow_completion`）在全部节点终态且
            // 封口时已自动把 phase 推进到终态，工作流级事件只是收尾的记录。
            // Recovered 供外部观测、Evicted 已在补建阶段拦截，均为 no-op。
            JournalEvent::Completed { .. }
            | JournalEvent::Recovered { .. }
            | JournalEvent::Evicted { .. } => {}
        }
    }

    /// 重放导致工作流进入终态时立即同步落盘执行状态（含结果聚合），
    /// 对齐 `complete_terminal` 的崩溃安全语义；不追加事件、不更新指标。
    async fn persist_terminal_after_replay(&self, workflow_id: &WorkflowId) {
        let Some(slot) = self.state.lock_slot_read(workflow_id) else {
            return;
        };
        let exec_snapshot = slot.execution.clone();
        drop(slot);
        // 与在线终态收尾共用同一落盘实现（含 flush 互斥、Completed 聚合结果
        // 与分槽清理），避免两条路径的持久化语义漂移。
        if let Err(e) = self.persist_terminal(workflow_id, &exec_snapshot).await {
            tracing::error!(
                workflow = %workflow_id.as_str(),
                error = %e,
                "replay: failed to persist terminal execution"
            );
            self.state.mark_dirty(workflow_id);
        }
    }

    /// 记录 [`JournalEvent::Recovered`] 事件到 event_log（若存在）。
    ///
    /// 此为 `recover` 内部的辅助函数——`recover` 是关联函数，构造 `Self` 前
    /// 无法调用实例方法 `log_event`，因此直接操作 `event_log` 引用。
    fn log_recovered_event(
        event_log: Option<&dyn EventLog>,
        workflow_id: &WorkflowId,
        task_count: usize,
        corrupt: bool,
    ) {
        let Some(log) = event_log else {
            return;
        };
        let payload = JournalEvent::Recovered {
            workflow_id: workflow_id.clone(),
            task_count,
            corrupt,
        };
        let topic = payload.topic();
        match postcard::to_allocvec(&payload) {
            Ok(bytes) => {
                if let Err(e) = log.append(&topic, &bytes) {
                    tracing::warn!(
                        error = %e,
                        topic = %topic,
                        "recover: failed to append Recovered event",
                    );
                }
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    topic = %topic,
                    "recover: failed to serialize Recovered event",
                );
            }
        }
    }

    pub fn start_persist_flush(&self) -> tokio::sync::watch::Sender<bool> {
        let (cancel_tx, mut cancel_rx) = tokio::sync::watch::channel(false);
        let state = self.state.clone();
        let store = self.store.clone();
        let event_log = self.event_log.clone();
        let config = self.config.clone();
        let flush_interval =
            std::time::Duration::from_millis(self.config.workflow.persist_flush_interval_ms);

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(flush_interval);
            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => break,
                    _ = interval.tick() => {
                        // 与 on_stop 的 flush_dirty 互斥：整段（drain → 写 → 裁剪）
                        // 持锁，否则旧快照可能覆盖新快照并裁掉中间历史。
                        // 无 store 时整个 pass 不可能发生，先短路再 drain——
                        // 否则 drain 出的条目会被无声丢弃。
                        let _flush_guard = state.flush_lock.lock().await;
                        let Some(ref store) = store else {
                            continue;
                        };
                        let dirty_ids = state.drain_dirty();
                        if dirty_ids.is_empty() {
                            continue;
                        }
                        // 后台循环吞错只记日志：drained 的工作流已在
                        // run_flush_pass 内整批重标脏，下一轮 flush 重试。
                        if let Err(e) = run_flush_pass(
                            state.as_ref(),
                            store,
                            event_log.as_ref(),
                            &config,
                            &dirty_ids,
                        )
                        .await
                        {
                            tracing::error!("persist flush failed: {}", e);
                        }
                    }
                }
            }
        });

        cancel_tx
    }

    /// 立即把所有脏工作流状态落盘（测试与优雅关闭使用）。
    pub async fn flush_dirty(&self) -> Result<()> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        // 与定期落盘循环互斥（见 `OrchestratorState::flush_lock`）。
        let _flush_guard = self.state.flush_lock.lock().await;
        let dirty_ids = self.state.drain_dirty();
        if dirty_ids.is_empty() {
            return Ok(());
        }
        // 写入失败整批已重标脏后上抛：drain 把这批移出了脏集合，吞掉会让
        // 它们永久停在「内存最新、磁盘缺失」的状态。
        run_flush_pass(
            self.state.as_ref(),
            store,
            self.event_log.as_ref(),
            &self.config,
            &dirty_ids,
        )
        .await
    }

    pub async fn delete_workflow(&self, workflow_id: &WorkflowId) {
        self.evict_workflow(workflow_id).await;
    }

    /// 释放 gossip 恢复期遗留的 `Loading` 占位符（重试耗尽的本地视图）。
    ///
    /// 与 [`Self::delete_workflow`]/[`Self::evict_workflow`] 的语义差异：
    /// 占位符不代表运行终局，只是"暂时拉不到状态"的本地假象——写墓碑 /
    /// 合成 Cancelled 摘要 / 隐藏 topic 会把网络抖动升级为本地永久淘汰
    /// （对外报假终态、吞迟到结果，直到下一轮 heads 才自愈）。因此只删
    /// 本地 slot 与存储键，让后续 heads 发现按正常路径重新拉取。
    pub async fn discard_placeholder(&self, workflow_id: &WorkflowId) {
        {
            let slot = self.state.lock_slot_read(workflow_id);
            if let Some(slot) = slot {
                if !slot.execution.is_terminal() {
                    crate::metrics::dec_active_workflows();
                }
            }
        }
        self.state.remove_workflow(workflow_id);
        if let Some(ref store) = self.store {
            delete_all_workflow_keys(store, workflow_id).await;
        }
    }

    pub async fn adopt_workflow(&self, workflow_id: &WorkflowId) -> Result<()> {
        if self.state.contains_workflow(workflow_id) {
            return Ok(());
        }

        if let Some(ref store) = self.store {
            if self.adopt_from_local_store(store, workflow_id).await? {
                return Ok(());
            }
        }

        // 无可用本地数据 — 插入占位符以注册 workflow ID。
        // gossip 层会向远程节点请求完整状态，并在数据到达后
        // 调用 restore_workflow 覆盖此占位符（状态从 Loading → Ready）。
        self.state.insert_placeholder(workflow_id.clone());
        crate::metrics::inc_active_workflows();
        Ok(())
    }

    /// 用本地持久化快照接管工作流；返回 `true` 表示已接管。
    ///
    /// 只有 `{dag, exec}` 同时可用才接管：二者由同一事务写入，dag 存在而
    /// exec 缺失/损坏意味着快照不完整。此时合成空执行态会把全部任务重置为
    /// `Pending` 重新派发、产生重复副作用——因此返回 `false`，由调用方插入
    /// `Loading` 占位符，交给 gossip 从持有完整副本的对端拉取。
    ///
    /// Store 读取错误向上传播（可重试），只有数据确实缺失/损坏才返回 `false`。
    async fn adopt_from_local_store(
        &self,
        store: &crate::runtime::state::Store,
        workflow_id: &WorkflowId,
    ) -> Result<bool> {
        let Some(data) = store.get(&dag_key(workflow_id)).await? else {
            return Ok(false);
        };
        let dag = match crate::common::serialization::deserialize_rkyv_value::<Dag>(&data) {
            Ok(dag) => dag,
            Err(e) => {
                tracing::error!(
                    workflow = %workflow_id.as_str(),
                    error = ?e,
                    "adopt: corrupt dag entry; falling back to gossip recovery"
                );
                return Ok(false);
            }
        };
        let Some(exec_data) = store.get(&exec_key(workflow_id)).await? else {
            tracing::error!(
                workflow = %workflow_id.as_str(),
                "adopt: dag entry present but execution snapshot missing; refusing to \
                 rebuild an empty execution (would re-dispatch all tasks), falling back \
                 to gossip recovery"
            );
            return Ok(false);
        };
        let mut execution = match crate::common::serialization::deserialize_rkyv_value::<
            WorkflowExecution,
        >(&exec_data)
        {
            Ok(execution) => execution,
            Err(e) => {
                tracing::error!(
                    workflow = %workflow_id.as_str(),
                    error = ?e,
                    "adopt: corrupt execution snapshot; refusing to rebuild an empty \
                     execution (would re-dispatch all tasks), falling back to gossip recovery"
                );
                return Ok(false);
            }
        };
        // 执行快照不含结果：本地快照接管时同样从分槽/打包结果补回。
        let missing = restore_task_results(store, workflow_id, &mut execution).await;
        if !missing.is_empty() {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                missing = missing.len(),
                "adopted workflow has completed tasks without result payload"
            );
        }
        reset_running_tasks(&mut execution);
        // 接管前先挂语义：`rebuild_pending` 要按配额算，且接管方
        // 必须按 DAG 声明的规则继续跑（不是本地默认规则）。
        crate::runtime::workflow::semantics::attach_declared_semantics(
            self.graph_semantics.as_ref(),
            &dag,
            &mut execution,
        );

        // 优先使用持久化的 pending 计数；缺失时按“未完成前驱数”
        // 重建，避免用总前驱数把已完成前驱仍然算作阻塞。
        let pending = match store.get(&pending_key(workflow_id)).await {
            Ok(Some(bytes)) => crate::common::serialization::deserialize_rkyv_value::<
                HashMap<TaskId, usize>,
            >(&bytes)
            .ok(),
            _ => None,
        }
        .unwrap_or_else(|| rebuild_pending(&dag, &execution));

        self.state
            .insert_workflow(workflow_id.clone(), dag, execution, pending);
        // 本节点成为该工作流的活跃持有者（接管路径）。
        crate::metrics::inc_active_workflows();
        Ok(true)
    }

    /// 从远程同步得到的字节恢复工作流状态。
    ///
    /// `results_bytes` 是任务结果分槽的 postcard 编码
    /// （`HashMap<TaskId, Arc<Vec<u8>>>`）：执行快照不携带结果，接管方必须
    /// 单独收到它们。
    pub async fn restore_workflow_from_bytes(
        &self,
        workflow_id: &WorkflowId,
        dag_bytes: Option<Vec<u8>>,
        exec_bytes: Option<Vec<u8>>,
        pending_bytes: Option<Vec<u8>>,
        results_bytes: Option<Vec<u8>>,
    ) {
        use crate::common::serialization::deserialize_rkyv_value;

        let dag: Option<Dag> = dag_bytes.and_then(|b| deserialize_rkyv_value(&b).ok());
        let execution: Option<WorkflowExecution> =
            exec_bytes.and_then(|b| deserialize_rkyv_value(&b).ok());
        let pending: Option<HashMap<TaskId, usize>> =
            pending_bytes.and_then(|b| deserialize_rkyv_value(&b).ok());
        // results 段损坏时静默吞错会让接管方拿到"已完成任务全部缺结果"的
        // 快照且不可诊断——结果丢失是不可恢复的降级。拒绝整份快照，保留
        // 占位符等待下一次完整状态（gossip 会重试其他持有副本的对端）。
        let results: HashMap<TaskId, Arc<Vec<u8>>> = match results_bytes {
            Some(bytes) => match postcard::from_bytes(&bytes) {
                Ok(results) => results,
                Err(e) => {
                    tracing::error!(
                        workflow = %workflow_id.as_str(),
                        error = %e,
                        "refusing to restore from takeover snapshot: corrupt results segment"
                    );
                    return;
                }
            },
            None => HashMap::new(),
        };

        let (Some(dag), Some(mut exec)) = (dag, execution) else {
            // dag/exec 是同一事务写出的原子快照：缺任一或解码失败都说明
            // 快照不完整。合成空执行态会把全部任务重置为 Pending 重新派发
            // （重复副作用），因此拒绝恢复，保留占位符等待完整状态。
            tracing::error!(
                workflow = %workflow_id.as_str(),
                "refusing to restore from incomplete takeover snapshot: \
                 dag or execution segment missing or corrupt"
            );
            return;
        };
        // 语义随 DAG 传输，接管方按同一套规则继续跑。
        crate::runtime::workflow::semantics::attach_declared_semantics(
            self.graph_semantics.as_ref(),
            &dag,
            &mut exec,
        );
        apply_task_results(&mut exec, results);
        // 与本地恢复同语义：只重置接管时仍在 Running 的任务，
        // Failed 保持终态，避免接管方复活已失败节点。
        reset_running_tasks(&mut exec);
        let pending = pending.unwrap_or_else(|| rebuild_pending(&dag, &exec));
        self.restore_workflow(workflow_id, dag, exec, pending).await;
    }

    /// Restore a workflow from remote state (DAG + execution + pending).
    /// Called by the gossip layer when a WorkflowStateResponse is received.
    ///
    /// 合并语义：本地终态不被回退；双方都非终态时保留本地（避免旧快照把
    /// Running 打回 Pending）；远端终态可以推进本地非终态，**但派发代数
    /// 更旧的终态不得覆盖已推进的本地非终态**（attempt fencing，见合并
    /// 分支注释）。合并后按实际任务状态重算 pending，不信任可能过期的
    /// 远端 pending。
    pub async fn restore_workflow(
        &self,
        workflow_id: &WorkflowId,
        dag: Dag,
        mut execution: WorkflowExecution,
        pending: HashMap<TaskId, usize>,
    ) {
        let (dag, execution, pending) = match self.state.lock_slot_read(workflow_id) {
            Some(existing) if existing.state == SlotState::Ready => {
                if existing.execution.is_terminal() {
                    tracing::debug!(
                        workflow = %workflow_id.as_str(),
                        "ignoring full-state response for terminal workflow"
                    );
                    return;
                }
                if execution.total_count() < existing.execution.total_count()
                    || execution.succeeded_count() < existing.execution.succeeded_count()
                {
                    tracing::warn!(
                        workflow = %workflow_id.as_str(),
                        local = %format!(
                            "{}/{}",
                            existing.execution.succeeded_count(),
                            existing.execution.total_count()
                        ),
                        incoming = %format!(
                            "{}/{}",
                            execution.succeeded_count(),
                            execution.total_count()
                        ),
                        "ignoring stale full-state response"
                    );
                    return;
                }
                let local_tasks = existing.execution.tasks.clone();
                for (tid, local) in local_tasks {
                    match execution.tasks.get_mut(&tid) {
                        Some(incoming) => {
                            // attempt fencing（与结果回灌入口 can_transition_task
                            // 同语义）：本地非终态但派发代数已推进（接管后已以
                            // 更高 attempt 重派）、incoming 终态且代数更旧时
                            // 保留本地——否则 gossip 全量合并会把接管方 gen2
                            // 的 Running 拉回 origin gen1 的 Failed，撤销接管
                            // 决策且放行重复副作用。
                            let incoming_older_terminal = incoming.state.is_terminal()
                                && incoming.attempt() < local.attempt();
                            if local_terminal_or_fresher(&local, incoming)
                                || incoming_older_terminal
                            {
                                *incoming = local;
                            }
                        }
                        None => {
                            execution.tasks.insert(tid, local);
                        }
                    }
                }
                // 合并后按实际任务状态重算 pending：不信任可能过期的远端
                // pending，已完成前驱不应继续挡住后继。
                let merged_pending = rebuild_pending(&dag, &execution);
                (dag, execution, merged_pending)
            }
            _ => (dag, execution, pending),
        };

        // 恢复写与后台 flush 互斥：本函数写入的是合并后的更新状态，若 flush
        // 携带合并前的旧快照在本次写之后提交，会把接管结果回退。锁同时覆盖
        // 内存插入，保证 flush 要么看到插入前的旧 slot、要么看到插入后的新
        // slot，不会出现「读到旧的、写在新的之后」。
        let _flush_guard = self.state.flush_lock.lock().await;
        // 若可用，批量持久化到本地 store（单次事务，减少 fsync）。
        // 三类快照是同一 workflow 的绑定数据：任一序列化失败都放弃整批，
        // 绝不写入「exec 有、dag 无」的半快照——恢复期会把它判为损坏并清空。
        // 结果分槽与快照同批：执行快照不含结果，分槽必须随它一起落地。
        if let Some(ref store) = self.store {
            match (
                serialize_rkyv(&dag),
                serialize_rkyv(&execution),
                serialize_rkyv(&pending),
            ) {
                (Ok(dag_bytes), Ok(exec_bytes), Ok(pending_bytes)) => {
                    let mut batch = vec![
                        (dag_key(workflow_id), Arc::new(dag_bytes)),
                        (exec_key(workflow_id), Arc::new(exec_bytes)),
                        (pending_key(workflow_id), Arc::new(pending_bytes)),
                    ];
                    for (task_id, task) in &execution.tasks {
                        if let Some(result) = task.result.as_ref() {
                            batch.push((task_result_key(workflow_id, task_id), Arc::clone(result)));
                        }
                    }
                    if let Err(e) = store.put_batch_shared(&batch).await {
                        tracing::error!(
                            "failed to persist workflow {} state: {}",
                            workflow_id.as_str(),
                            e
                        );
                    }
                }
                _ => {
                    tracing::error!(
                        workflow = %workflow_id.as_str(),
                        "failed to serialize workflow snapshot; skipping snapshot write \
                         to avoid a partial (corrupt) snapshot"
                    );
                }
            }
        }

        self.state
            .insert_workflow(workflow_id.clone(), dag, execution, pending);
    }

    pub async fn evict_workflow(&self, old_id: &WorkflowId) {
        // 淘汰的墓碑与 hide_topic 必须晚于已暂存的 journal 事件：否则批次里
        // 尚未落盘的 `Completed` 会在 topic 隐藏后追加，重写序号键把已淘汰
        // 工作流重新暴露给恢复扫描。批次作用域外调用是无害的 no-op。
        self.flush_journal_batch();
        // 墓碑是「已淘汰」的唯一凭据，必须在删除任何状态之前写成功。
        // 写入失败时放弃淘汰：否则快照已删而 topic 无墓碑，恢复期会补建空
        // slot，把已完成的任务重建为 Pending 并重新派发（重复副作用）。
        if self.event_log.is_some()
            && append_event(
                self.event_log.as_ref(),
                JournalEvent::Evicted {
                    workflow_id: old_id.clone(),
                },
            )
            .is_none()
        {
            tracing::error!(
                workflow = %old_id.as_str(),
                "failed to persist eviction marker; keeping workflow state intact"
            );
            return;
        }

        // 淘汰前留存终态摘要：轮询方在 slot 消失后仍需判定终态与错误。
        if let Some(slot) = self.state.lock_slot_read(old_id) {
            // 非终态淘汰（运维删除运行中工作流 / 占位符清理）必须 dec：
            // complete_terminal 只 dec 自己结算的路径，此处漏 dec 会让
            // active gauge 单调泄漏。
            let terminal = slot.execution.is_terminal();
            let summary = if terminal {
                WorkflowStateSummary::from_execution(old_id, &slot.execution)
            } else {
                // 非终态淘汰合成 Cancelled 终态摘要。两处约束共同决定：
                // ① 原样留存 Running 会让 state_summary 在删除后永远返回
                //    运行中（幽灵摘要），SSE 等等待终态的轮询永不收敛；
                // ② 摘要又必须存在——迟到结果守卫按 has_evicted_summary
                //    把结果按终局吞掉，若删掉摘要，结果会上抛 NotFound
                //    进入无终结的重投循环。
                WorkflowStateSummary {
                    workflow_id: old_id.as_str().to_string(),
                    state: crate::runtime::workflow::dag::Phase::Cancelled
                        .as_str()
                        .to_string(),
                    failure_strategy: slot.execution.failure_strategy.as_str().to_string(),
                    error: Some(format!(
                        "workflow {} was deleted before completion",
                        old_id.as_str()
                    )),
                    succeeded_count: slot.execution.succeeded_count(),
                    total_count: slot.execution.total_count(),
                    started_at_ms: slot.execution.started_at_ms(),
                    // 终态摘要不参与 heads 分歧检测（已淘汰不会被比较），
                    // 填 0 保持字段完备。
                    task_set_hash: 0,
                }
            };
            if !terminal {
                crate::metrics::dec_active_workflows();
            }
            drop(slot);
            self.state.record_evicted_summary(old_id.clone(), summary);
        }

        // 「移出内存 → 删除存储键」必须在 flush 互斥内完成：后台 flush 可能
        // 在删除前已捕获该工作流的快照，若其写事务在删除之后提交，会把刚删掉
        // 的 dag/exec/pending/分槽整批复活——墓碑挡住了恢复期补建，但挡不住
        // 这种「快照已复活的已淘汰工作流」（它会被当作正常快照加载）。
        {
            let _flush_guard = self.state.flush_lock.lock().await;
            self.state.remove_workflow(old_id);
            if let Some(ref s) = self.store {
                delete_all_workflow_keys(s, old_id).await;
            }
        }
        // 墓碑在函数开头已先行写入（成功才会走到这里）。此处不复用
        // log_event：它会 record_event_seq，在 remove_workflow 清理水位后又把
        // 水位插回，形成永久残留；且失败时无法回滚已删除的快照。
        //
        // 不裁剪该 topic 的历史事件：`get_workflow_journal` 是跨语言消费面，
        // 淘汰工作流后其历史仍应可查。只把 topic 从 `list_topics` 隐藏，
        // 使恢复期不再逐个扫描历史工作流；事件数据保持原样。
        if let Some(log) = self.event_log.as_deref() {
            let topic = workflow_topic(old_id);
            if let Err(e) = log.hide_topic(&topic) {
                // 隐藏失败时 topic 仍会被扫描，但墓碑已写入，补建阶段的
                // 代际判定仍会跳过它，语义不丢。
                tracing::warn!(
                    workflow = %old_id.as_str(),
                    error = %e,
                    "failed to hide evicted workflow topic from recovery scan"
                );
            }
        }
    }
}
