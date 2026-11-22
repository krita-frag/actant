//! Orchestrator 的 `queries` 职责子模块。
//!
//! 负责只读查询：状态快照、DAG 读取、结果聚合、重试信息、过期工作流等。

use crate::common::payload::unpack_payload;
use crate::common::serialization::serialize_rkyv;
use crate::common::{RetryPolicy, TaskId, WorkflowId, STORE_KEY_DAG};
#[cfg(test)]
use crate::runtime::workflow::Dag;
use crate::runtime::workflow::{Phase, WorkflowExecution};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

use super::{keys::*, Orchestrator};

/// DAG 结构快照（Python 暴露面，`get_dag` 的序列化形态）。
///
/// **刻意不含 `payload`**：它是签名的 cloudpickle 字节，对 Rust 完全不透明
///（架构不变量「载荷不透明」），且可能很大——经 actor 通道搬运整份 DAG 不划算。
/// 任务结果经完整状态查询（`get_workflow_state` 的 `tasks[*].result`）获取，
/// 不随本快照搬运。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagSnapshot {
    pub workflow_id: String,
    pub failure_strategy: String,
    /// DAG 级默认重试策略。**必须暴露**：节点 `retry_policy=None` 时生效的是它，
    /// 缺了这一项就无法在 Python 侧复现 `Dag::effective_retry_policy` 的语义。
    pub default_retry_policy: Option<RetryPolicy>,
    pub nodes: Vec<DagNodeSnapshot>,
    pub edges: Vec<DagEdgeSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagNodeSnapshot {
    pub task_id: String,
    pub name: String,
    /// 前驱 task_id 列表（依赖边）。
    pub deps: Vec<String>,
    pub timeout_ms: Option<u64>,
    pub priority: i32,
    pub retry_policy: Option<RetryPolicy>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagEdgeSnapshot {
    pub from: String,
    pub to: String,
}

/// 工作流状态摘要（高频轮询的轻量面）。
///
/// 与 [`Orchestrator::get_state`] 的区别是**不搬任务结果字节**：等待终态的轮询
/// 只需要 `state` / `error` / 计数，而 `tasks[*].result` 可能是 MB 级，
/// 每个轮询周期克隆全部结果会让等待期间的 CPU 与分配随任务数线性增长。
/// 终态判定后需要结果时再调一次完整 `get_workflow_state`。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowStateSummary {
    pub workflow_id: String,
    pub state: String,
    pub failure_strategy: String,
    pub error: Option<String>,
    pub succeeded_count: usize,
    pub total_count: usize,
}

impl WorkflowStateSummary {
    pub(crate) fn from_execution(workflow_id: &WorkflowId, exec: &WorkflowExecution) -> Self {
        Self {
            workflow_id: workflow_id.as_str().to_string(),
            state: exec.state.as_str().to_string(),
            failure_strategy: exec.failure_strategy.as_str().to_string(),
            error: exec.error.clone(),
            succeeded_count: exec.succeeded_count(),
            total_count: exec.total_count(),
        }
    }
}

impl Orchestrator {
    pub fn get_state(&self, workflow_id: &WorkflowId) -> Option<WorkflowExecution> {
        self.state
            .slots
            .get(workflow_id)
            .map(|s| s.execution.clone())
    }

    /// 工作流是否仍是 `adopt_workflow` 插入的 `Loading` 占位符。
    ///
    /// 占位符带一个空 execution，`get_state` / `state_summary` 都会返回
    /// `Some`，无法用 `None` 区分“不存在”与“等待恢复”。gossip 清理耗尽
    /// 重试次数的占位符时必须用本判定，否则占位符会永久滞留。
    pub fn is_placeholder(&self, workflow_id: &WorkflowId) -> bool {
        self.state
            .slots
            .get(workflow_id)
            .is_some_and(|slot| slot.state == super::types::SlotState::Loading)
    }

    /// 摘要读取：只克隆标量与计数，不碰 `tasks`。
    ///
    /// 工作流被淘汰后 slot 消失，回退到淘汰时留存的终态摘要：轮询方据此
    /// 仍能看到 Completed / Failed / Cancelled 与错误，而不是把「已淘汰」
    /// 误判成「不存在」而把失败上报为完成。
    pub fn state_summary(&self, workflow_id: &WorkflowId) -> Option<WorkflowStateSummary> {
        if let Some(slot) = self.state.slots.get(workflow_id) {
            return Some(WorkflowStateSummary::from_execution(
                workflow_id,
                &slot.execution,
            ));
        }
        self.state.evicted_summary(workflow_id)
    }

    /// 返回完整 `Dag`（含 payload）。
    ///
    /// 仅测试断言用：生产读路径（Python `get_dag` 经 `GET_DAG` actor 方法）
    /// 走 [`Self::dag_snapshot`]，gossip 状态同步传输字节快照。以 `cfg(test)`
    /// 收口，避免暴露未接线的全量 clone 面。
    #[cfg(test)]
    pub fn get_dag(&self, workflow_id: &WorkflowId) -> Option<Dag> {
        self.state.slots.get(workflow_id).map(|s| s.dag.clone())
    }

    /// DAG 结构快照：不含 payload 的可序列化形态，供 Python 暴露面使用。
    ///
    /// 与 [`Self::get_dag`] 的区别是**用途**：后者是测试断言用的完整 `Dag`
    /// clone；本方法只做"结构可见"，刻意不搬 payload。
    pub fn dag_snapshot(&self, workflow_id: &WorkflowId) -> Option<DagSnapshot> {
        let slot = self.state.slots.get(workflow_id)?;
        let dag = &slot.dag;
        Some(DagSnapshot {
            workflow_id: workflow_id.as_str().to_string(),
            failure_strategy: dag.failure_strategy.as_str().to_string(),
            default_retry_policy: dag.default_retry_policy.clone(),
            nodes: dag
                .nodes()
                .map(|n| DagNodeSnapshot {
                    task_id: n.task_id.as_str().to_string(),
                    name: n.name.clone(),
                    deps: dag
                        .predecessors_of(&n.task_id)
                        .iter()
                        .map(|p| p.task_id.as_str().to_string())
                        .collect(),
                    timeout_ms: n.timeout_ms,
                    priority: n.priority,
                    retry_policy: n.retry_policy.clone(),
                })
                .collect(),
            edges: dag
                .edges()
                .into_iter()
                .map(|e| DagEdgeSnapshot {
                    from: e.from.as_str().to_string(),
                    to: e.to.as_str().to_string(),
                })
                .collect(),
        })
    }

    /// 读取工作流的事件历史（审计出口）。
    ///
    /// `after = None` 表示从头读取。事件载荷是 postcard 编码的
    /// `JournalEvent`；调用方（PyO3 边界）负责解码出"过滤用字段"
    /// （kind / task_id / error），`payload` 本身对 Python 保持不透明
    ///（`payload` 对 Python 保持不透明，Rust 枚举字段增减不致破坏跨语言契约）。
    ///
    /// 无 event_log 时返回空（历史是**可选**的观测面，缺它不应让查询失败）。
    ///
    /// **不按「工作流是否仍驻留内存」过滤**：淘汰只删快照并隐藏 topic
    ///（见 `evict_workflow`），事件数据保留，历史因此对已淘汰工作流仍可查——
    /// 这正是「journal 是唯一事实源」的落点。未知工作流的 topic 不存在，
    /// `read_after` 自然返回空。
    pub fn workflow_history(
        &self,
        workflow_id: &WorkflowId,
        after: Option<crate::runtime::state::event_log::EventId>,
    ) -> Vec<crate::runtime::state::event_log::LogEntry> {
        let Some(log) = self.event_log.clone() else {
            return Vec::new();
        };
        let topic = format!("workflow:{}", workflow_id.as_str());
        log.read_after(&topic, after.as_ref()).unwrap_or_else(|e| {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                error = %e,
                "workflow_history: failed to read event log"
            );
            Vec::new()
        })
    }

    pub fn active_workflow_ids(&self) -> Vec<WorkflowId> {
        self.state.active_workflow_ids()
    }

    /// 活跃清单共享句柄：心跳/租约经它读取代际缓存，不再每秒全表扫描。
    pub(crate) fn active_inventory_handle(
        &self,
    ) -> std::sync::Arc<crate::runtime::workflow::orchestrator::types::ActiveInventory> {
        std::sync::Arc::clone(&self.state.active_inventory)
    }

    /// 枚举**全部**工作流 ID：内存活跃 + 存储已持久化（含已完成/历史）。
    ///
    /// ``active_workflow_ids`` 只覆盖内存驻留的非终态工作流；已完成并淘汰的工作流
    /// 仍以 ``STORE_KEY_DAG`` 为前缀的键留存于 Store，无遍历接口。本方法以该前缀
    /// 扫描 Store 键集，并与内存活跃集合**取并集**（覆盖尚未落盘的刚提交工作流），
    /// 去重排序后返回。存储枚举失败仅告警并退化为活跃集合——枚举是观测面，
    /// 失败不应破坏控制面。
    pub async fn all_workflow_ids(&self) -> Vec<WorkflowId> {
        /// 单页键数：足够摊薄每次读事务的固定开销，又让峰值内存与工作流
        /// 总量解耦（扫描结果只留 ID，不保留 DAG 字节）。
        const PAGE: usize = 512;

        let mut ids: HashSet<WorkflowId> = self.active_workflow_ids().into_iter().collect();
        if let Some(ref store) = self.store {
            let prefix = STORE_KEY_DAG;
            let mut cursor: Option<String> = None;
            loop {
                let page = match store
                    .scan_prefix_page(prefix, cursor.as_deref(), PAGE)
                    .await
                {
                    Ok(page) => page,
                    Err(e) => {
                        tracing::warn!(error = %e, "all_workflow_ids: store scan failed");
                        break;
                    }
                };
                let Some((last_key, _)) = page.last() else {
                    break;
                };
                for (key, _) in &page {
                    if let Some(id) = key.strip_prefix(prefix) {
                        if !id.is_empty() {
                            ids.insert(WorkflowId::new(id.to_string()));
                        }
                    }
                }
                let next = last_key.clone();
                if page.len() < PAGE || cursor.as_deref() == Some(next.as_str()) {
                    break;
                }
                cursor = Some(next);
            }
        }
        let mut all: Vec<WorkflowId> = ids.into_iter().collect();
        all.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        all
    }

    pub fn has_workflow(&self, workflow_id: &WorkflowId) -> bool {
        self.state.contains_workflow(workflow_id)
    }

    /// 工作流是否在淘汰保留的终态摘要表中（slot 已消失）。
    /// 供 actor 的迟到结果守卫区分「已终结的淘汰历史」与「从未存在」。
    pub fn has_evicted_summary(&self, workflow_id: &WorkflowId) -> bool {
        self.state.evicted_summary(workflow_id).is_some()
    }

    /// 把当前工作流状态（dag / execution / pending / 结果分槽）序列化为
    /// rkyv/postcard 字节。
    ///
    /// 内存中有 slot 时直接序列化；否则回落到 Store 快照。工作流不存在、
    /// 或任一环节序列化/读取失败时返回 `None`——失败已在此记录 warning，
    /// 调用方（状态恢复、跨节点同步）据此区分「不存在」与「状态损坏」。
    pub async fn get_workflow_state_bytes(
        &self,
        workflow_id: &WorkflowId,
    ) -> Option<(Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>)> {
        if let Some(slot) = self.state.slots.get(workflow_id) {
            let dag = serialize_or_warn(&slot.dag, workflow_id, "dag")?;
            let exec = serialize_or_warn(&slot.execution, workflow_id, "execution")?;
            let pending = serialize_or_warn(&slot.pending, workflow_id, "pending")?;
            let results = collect_result_map(&slot.execution);
            let results = postcard::to_allocvec(&results).ok()?;
            return Some((dag, exec, pending, results));
        }
        let store = self.store.as_ref()?;
        let dag = load_or_warn(store, &dag_key(workflow_id), workflow_id, "dag").await?;
        let exec = load_or_warn(store, &exec_key(workflow_id), workflow_id, "exec").await?;
        let pending =
            load_or_warn(store, &pending_key(workflow_id), workflow_id, "pending").await?;
        // 执行快照不含结果：从 Store 分槽/打包结果重建（缺失时按空集合发送，
        // 接管方仍可从 journal 重放补回）。
        let mut execution: WorkflowExecution =
            crate::common::serialization::deserialize_rkyv_value(&exec).ok()?;
        let missing =
            super::persistence::restore_task_results(store, workflow_id, &mut execution).await;
        if !missing.is_empty() {
            tracing::warn!(
                workflow = %workflow_id.as_str(),
                missing = missing.len(),
                "state snapshot has completed tasks without result payload"
            );
        }
        let results = postcard::to_allocvec(&collect_result_map(&execution)).ok()?;
        Some((dag, exec, pending, results))
    }

    pub fn remove_active_workflow(&self, workflow_id: &WorkflowId) {
        self.state.remove_workflow(workflow_id);
    }

    /// 返回指定工作流中处于 `Running` 状态的任务 ID 列表。
    ///
    /// 工作流不存在时返回空列表。用于崩溃故障转移时枚举需要重新调度
    /// 的在途任务（见 `reschedule_incomplete_tasks`）。
    pub fn get_running_task_ids(&self, workflow_id: &WorkflowId) -> Vec<TaskId> {
        if let Some(slot) = self.state.slots.get(workflow_id) {
            slot.execution
                .tasks
                .iter()
                .filter(|(_, ts)| ts.state == Phase::Running)
                .map(|(id, _)| id.clone())
                .collect()
        } else {
            vec![]
        }
    }

    pub async fn get_result(&self, workflow_id: &WorkflowId) -> Option<Vec<u8>> {
        if let Some(ref store) = self.store {
            let key = result_key(workflow_id);
            // 持久化错误不应被静默吞为 "未找到"，记录 warning 以暴露底层故障。
            match store.get(&key).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(
                        workflow_id = %workflow_id.0,
                        "store get result failed: {}",
                        e
                    );
                    None
                }
            }
        } else {
            // 内存路径：与 store 路径一致，将所有已完成任务的结果打包为 group。
            // 使用 collected_results() + pack_group 保证与 store 路径一致。
            let slot = self.state.slots.get(workflow_id)?;
            let results = slot.execution.collected_results();
            if results.is_empty() {
                None
            } else {
                // pack_group 仅在 results.len() 或任一 item.len() 超 u32::MAX 时失败，
                // 内存路径下结果集由本节点收集，不可能接近 u32::MAX，但仍需传播错误。
                match crate::common::pack_group(&results) {
                    Ok(bytes) => Some(bytes),
                    Err(e) => {
                        tracing::warn!(
                            workflow_id = %workflow_id.0,
                            "pack_group in memory path failed: {}",
                            e
                        );
                        None
                    }
                }
            }
        }
    }

    /// Returns unpacked task results for a completed workflow.
    /// Handles both single-result and group-encoded payloads.
    pub async fn get_results(&self, workflow_id: &WorkflowId) -> Option<Vec<Vec<u8>>> {
        let raw = self.get_result(workflow_id).await?;
        match unpack_payload(&raw) {
            Ok(items) => Some(items),
            Err(e) => {
                // 未打包的裸 payload（single 标签或历史直写）是合法兼容输入，
                // 按单结果返回；记录解码原因以便区分兼容路径与损坏数据。
                tracing::debug!(
                    workflow_id = %workflow_id.0,
                    error = %e,
                    "result payload is not a group encoding; treating as a single result"
                );
                Some(vec![raw])
            }
        }
    }
}

/// 收集执行快照中已完成任务的结果（供 gossip 快照携带）。
fn collect_result_map(
    execution: &WorkflowExecution,
) -> std::collections::HashMap<TaskId, std::sync::Arc<Vec<u8>>> {
    execution
        .tasks
        .iter()
        .filter_map(|(task_id, task)| {
            task.result
                .as_ref()
                .map(|result| (task_id.clone(), std::sync::Arc::clone(result)))
        })
        .collect()
}

/// 序列化单个快照分量；失败时记录 warning 并返回 `None`。
///
/// 序列化失败必须显式可见：静默映射为「不存在」会把 rkyv 路径上的 bug
/// 藏进正常的 `None` 分支。
fn serialize_or_warn<T>(value: &T, workflow_id: &WorkflowId, what: &str) -> Option<Vec<u8>>
where
    T: rkyv::Archive,
    for<'a> T: rkyv::Serialize<
        rkyv::api::high::HighSerializer<
            rkyv::util::AlignedVec,
            rkyv::ser::allocator::ArenaHandle<'a>,
            rkyv::rancor::Error,
        >,
    >,
{
    match serialize_rkyv(value) {
        Ok(bytes) => Some(bytes),
        Err(e) => {
            tracing::warn!(
                workflow_id = %workflow_id.0,
                "serialize {what} failed: {e}"
            );
            None
        }
    }
}

/// 读取单个快照分量；读取失败时记录 warning 并返回 `None`。
async fn load_or_warn(
    store: &crate::runtime::state::Store,
    key: &str,
    workflow_id: &WorkflowId,
    what: &str,
) -> Option<Vec<u8>> {
    match store.get(key).await {
        Ok(value) => value,
        Err(e) => {
            tracing::warn!(
                workflow_id = %workflow_id.0,
                "store get {what} failed: {e}"
            );
            None
        }
    }
}
