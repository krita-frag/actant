//! DAG 与工作流执行状态模型。
//!
//! 本模块保存 workflow 的纯数据结构，不持有网络、ActorSystem 或持久化句柄。
//! [`Dag`] 负责节点/边校验与拓扑查询；[`WorkflowExecution`] 负责每个 task 的
//! 运行状态、结果、失败策略和超时信息；[`Phase`] 是 Rust/Python 边界共享的
//! 稳定状态枚举。
//!
//! ## 状态推进
//!
//! - `Pending` 表示任务尚未满足依赖或尚未被调度。
//! - `Running` 表示任务已经被 Worker 接收。
//! - `Completed`、`Failed`、`Cancelled` 是终态。
//!
//! ## 设计边界
//!
//! DAG 只表达结构和状态，不触发调度、不写 store、不发网络消息。编排副作用由
//! `Orchestrator` 和 Worker 层处理。
//!
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use rkyv::Archive;
use serde::{Deserialize, Serialize};

use crate::common::{Result, RetryPolicy, TaskId, WorkflowId};

use super::semantics::{GraphSemantics, GraphSemanticsSpec, GraphView, TerminalSummary};

// journal 载荷与 DAG 结构共用同一份语言无关定义。
pub use crate::common::{DagNode, WaitCondition};

/// task_id 进入存储键的长度预算。
///
/// 唯一携带 task_id 的键是 `task_result_key`
/// （`orch:task_result:{wf字节数}:{workflow_id}:{task_id}`）：按
/// [`crate::runtime::state::MAX_KEY_BYTES`] 减去前缀、长度位数（workflow_id
/// 上限 [`crate::common::MAX_WORKFLOW_ID_LEN`] = 247，十进制最多 3 位）、
/// 两个分隔符，以及按上限预留的 workflow_id 得出。workflow_id 按最大值预留
/// 使任意 (workflow_id, task_id) 组合都安全，代价是短 workflow_id 下 task_id
/// 的实际余量被低估——统一预算换来的是无需按工作流解释的差异上限。
const MAX_TASK_ID_LEN: usize = crate::runtime::state::MAX_KEY_BYTES
    - crate::common::STORE_KEY_TASK_RESULT.len()
    - 3
    - 1
    - crate::common::MAX_WORKFLOW_ID_LEN
    - 1;

/// [`Phase`] 变体的稳定字符串标识符。
///
/// Rust↔Python 状态映射的唯一真实来源。[`Phase::as_str`] 和 Python 端的
/// 解析都引用这些常量，确保两个方向永远不会出现不一致。
pub mod phase_str {
    pub const PENDING: &str = "Pending";
    pub const RUNNING: &str = "Running";
    pub const COMPLETED: &str = "Completed";
    pub const FAILED: &str = "Failed";
    pub const CANCELLED: &str = "Cancelled";
}

/// 工作流和任务的统一生命周期阶段。
///
/// 单一的 `Phase` 类型为工作流与任务提供共享的生命周期阶段词汇表，
/// 包含它的结构体（`WorkflowExecution` 或 `TaskState`）提供语义上下文。
///
/// 变体名称是稳定的；[`Phase::as_str`] 返回在 PyO3 边界使用的规范字符串
/// 表示，因此重命名变体不会破坏与 Python 的约定。
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
    Default,
)]
#[rkyv(bytecheck())]
pub enum Phase {
    #[default]
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl Phase {
    /// PyO3 边界使用的稳定字符串表示。
    ///
    /// 返回 [`phase_str`] 常量中的一个 —— 从不返回字面值字符串。
    pub fn as_str(&self) -> &'static str {
        match self {
            Phase::Pending => phase_str::PENDING,
            Phase::Running => phase_str::RUNNING,
            Phase::Completed => phase_str::COMPLETED,
            Phase::Failed => phase_str::FAILED,
            Phase::Cancelled => phase_str::CANCELLED,
        }
    }

    /// 从其稳定字符串表示解析 [`Phase`] 变体。
    ///
    /// 对比 [`phase_str`] 常量进行大小写不敏感的比较。
    /// 返回未知字符串的 `None` 。
    pub fn parse(s: &str) -> Option<Self> {
        let lower = s.to_ascii_lowercase();
        let ok = |c: &'static str| lower == c.to_ascii_lowercase();
        if ok(phase_str::PENDING) {
            Some(Phase::Pending)
        } else if ok(phase_str::RUNNING) {
            Some(Phase::Running)
        } else if ok(phase_str::COMPLETED) {
            Some(Phase::Completed)
        } else if ok(phase_str::FAILED) {
            Some(Phase::Failed)
        } else if ok(phase_str::CANCELLED) {
            Some(Phase::Cancelled)
        } else {
            None
        }
    }
}

/// 终端状态类型 trait。
///
/// 中心化 [`Phase`]、 [`TaskState`] 和 [`WorkflowExecution`] 定义的"终端"状态。
pub trait Terminal {
    /// 如果没有进一步的状态转换，则返回 `true` 。
    fn is_terminal(&self) -> bool;
}

impl Terminal for Phase {
    fn is_terminal(&self) -> bool {
        matches!(self, Phase::Completed | Phase::Failed | Phase::Cancelled)
    }
}

/// 工作流在任务失败时的反应策略。
///
/// 使用枚举使得策略可穷尽匹配，防止拼写错误的字符串比较。
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
    Default,
)]
#[rkyv(bytecheck())]
#[non_exhaustive]
pub enum FailureStrategy {
    /// 任何任务失败都立即标记工作流为失败。
    #[default]
    FailFast,
    /// 任务失败后，工作流继续执行，直到所有任务都达到终端状态且至少有一个任务失败。
    Continue,
}

impl FailureStrategy {
    /// PyO3 边界使用的稳定字符串表示。
    pub fn as_str(&self) -> &'static str {
        match self {
            FailureStrategy::FailFast => "fail_fast",
            FailureStrategy::Continue => "continue",
        }
    }

    /// 从其稳定字符串表示解析 [`FailureStrategy`] 变体。
    ///
    /// 只接受两个文档承诺值（Python 侧 `_VALID_FAILURE_STRATEGIES` 同源），
    /// 其余返回 `None` 由调用方以配置错误拒绝。
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "fail_fast" => Some(FailureStrategy::FailFast),
            "continue" => Some(FailureStrategy::Continue),
            _ => None,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize,
)]
#[rkyv(bytecheck())]
pub struct TaskState {
    pub task_id: TaskId,
    pub state: Phase,
    /// 任务结果。`Arc` 让状态与 journal 事件共享同一份字节，避免大结果
    /// 在完成路径上被复制多次。
    ///
    /// rkyv 快照**不包含**结果（`Skip`）：结果随处理分槽落盘到
    /// `task_result:` 键，执行快照的体积与结果大小无关，dirty flush 不会
    /// 因已完成结果反复重编码。serde 路径（完整状态查询 `GET_STATE`）
    /// 仍携带结果。
    #[rkyv(with = rkyv::with::Skip)]
    pub result: Option<Arc<Vec<u8>>>,
    /// 任务进入 `Failed` 状态时捕获的错误消息。
    pub error: Option<String>,
    retry_count: u32,
    /// 任务派发代数（dispatch generation）：每次重派发/重试（`reset_task`
    /// 的 `increment_attempt`）递增一次，并随 TaskDefinition 带上派发。
    /// 用于结果接受侧的 attempt fencing——过期代数的结果必须被丢弃。
    attempt: u32,
}

impl TaskState {
    pub fn retry_count(&self) -> u32 {
        self.retry_count
    }

    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    pub(crate) fn increment_retry_count(&mut self) {
        self.retry_count += 1;
    }

    pub(crate) fn increment_attempt(&mut self) {
        self.attempt += 1;
    }
}

/// 任务重置的公共字段收口：`reset_task` 与 `begin_orchestrated_retry` 共用。
///
/// 重置即新代开始：上次失败的 error 不得跨代残留——重试成功后任务状态为
/// Completed，error 与 Completed 并存会污染查询视图（`Existing { error }`
/// 回传依赖「终态与 error 一致」）。
fn reset_task_fields(task: &mut TaskState) {
    task.state = Phase::Pending;
    task.result = None;
    task.error = None;
}

impl Terminal for TaskState {
    fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(bytecheck())]
pub struct WorkflowExecution {
    pub workflow_id: WorkflowId,
    pub state: Phase,
    pub tasks: HashMap<TaskId, TaskState>,
    /// 已成功完成的任务数量。
    succeeded_count: usize,
    total_count: usize,
    deadline_ms: Option<u64>,
    started_at_ms: Option<u64>,
    /// 工作流在任务失败时的反应策略。
    pub failure_strategy: FailureStrategy,
    /// 工作流进入 `Failed` 状态时捕获的错误消息。
    pub error: Option<String>,
    /// 节点集是否封口：整图提交（`submit`）立即封口；flow 增量提交
    /// 在函数体返回后经 `seal_workflow` 封口。未封口时全部已知节点终态
    /// 不代表提交序列结束，`check_workflow_completion` 不做终态判定。
    nodes_sealed: bool,
    /// 解析后的图语义实现。
    ///
    /// 不进快照：实现是编译期注入的 trait object，无法序列化。恢复/接管时由
    /// `Orchestrator` 按 [`Dag::graph_semantics`] 重新解析并
    /// [`Self::attach_graph_semantics`]；`None` 表示默认
    /// [`super::semantics::AllOfSemantics`]（与抽取前的硬编码等价）。
    #[rkyv(with = rkyv::with::Skip)]
    #[serde(skip)]
    semantics: Option<Arc<dyn GraphSemantics>>,
}

impl WorkflowExecution {
    /// 已成功完成的任务数量。
    pub fn succeeded_count(&self) -> usize {
        self.succeeded_count
    }

    /// 按任务 ID 升序收集已完成任务的结果。
    ///
    /// 已完成任务的结果切片，按 `task_id` 升序。
    ///
    /// `tasks` 是 `HashMap`，迭代顺序未定义；按 `task_id` 排序保证结果顺序
    /// 确定性。store 路径与内存路径共用此方法，确保两条路径返回一致的结果。
    ///
    /// 返回借用而非克隆：终态落盘与内存读取都直接把这些切片写进
    /// [`crate::common::pack_group`] 的同一个缓冲区，避免「先克隆全部结果、
    /// 再复制进组编码」的两倍峰值。
    pub fn collected_result_slices(&self) -> Vec<&[u8]> {
        let mut entries: Vec<(&str, &[u8])> = self
            .tasks
            .iter()
            .filter_map(|(id, ts)| ts.result.as_deref().map(|r| (id.0.as_str(), r.as_slice())))
            .collect();
        entries.sort_by_key(|(id, _)| *id);
        entries.into_iter().map(|(_, r)| r).collect()
    }

    pub fn total_count(&self) -> usize {
        self.total_count
    }

    pub fn started_at_ms(&self) -> Option<u64> {
        self.started_at_ms
    }

    /// 用 journal 里记录的原始启动时刻覆盖 `mark_running` 在恢复期填入的
    /// 当前时间，保证工作流级 deadline 跨重启仍按原始起点计时。
    pub(crate) fn set_started_at_ms(&mut self, started_at_ms: u64) {
        self.started_at_ms = Some(started_at_ms);
    }

    pub(crate) fn set_deadline_ms(&mut self, deadline: u64) {
        self.deadline_ms = Some(deadline);
    }

    pub fn new(workflow_id: WorkflowId, task_ids: Vec<TaskId>) -> Self {
        let total = task_ids.len();
        let tasks = task_ids
            .into_iter()
            .map(|id| {
                (
                    id.clone(),
                    TaskState {
                        task_id: id,
                        state: Phase::Pending,
                        result: None,
                        error: None,
                        retry_count: 0,
                        attempt: 0,
                    },
                )
            })
            .collect();
        Self {
            workflow_id,
            state: Phase::Pending,
            tasks,
            succeeded_count: 0,
            total_count: total,
            deadline_ms: None,
            started_at_ms: None,
            failure_strategy: FailureStrategy::default(),
            error: None,
            nodes_sealed: false,
            // 默认 `AllOf`：与抽取前的硬编码等价。需要别的语义时由
            // `Orchestrator` 按 `Dag::graph_semantics` 解析后 attach。
            semantics: None,
        }
    }

    /// 挂上解析后的图语义实现（提交、恢复、接管共用）。
    pub(crate) fn attach_graph_semantics(&mut self, semantics: Option<Arc<dyn GraphSemantics>>) {
        self.semantics = semantics;
    }

    /// 当前生效的图语义；未 attach 时回落到 [`super::semantics::AllOfSemantics`]。
    pub fn graph_semantics(&self) -> &dyn GraphSemantics {
        static DEFAULT_SEMANTICS: super::semantics::AllOfSemantics =
            super::semantics::AllOfSemantics;
        match self.semantics.as_deref() {
            Some(semantics) => semantics,
            None => &DEFAULT_SEMANTICS,
        }
    }

    /// 封口节点集（flow 增量提交的"函数体返回"信号）。
    ///
    /// 封口即重跑终态判定：增量提交期间 `check_workflow_completion` 因未封口
    /// 早退，fire-and-forget flow 的全部节点可能在封口前已终态，封口时点是
    /// 它们唯一的终态判定时机。
    pub(crate) fn seal_nodes(&mut self) {
        self.nodes_sealed = true;
        self.check_workflow_completion();
    }

    /// 节点集是否已封口（终态判定与失败防御的前置条件）。
    pub(crate) fn nodes_sealed(&self) -> bool {
        self.nodes_sealed
    }

    pub fn with_failure_strategy(mut self, strategy: FailureStrategy) -> Self {
        self.failure_strategy = strategy;
        self
    }

    pub fn mark_running(&mut self) {
        // 终态守卫：START/恢复路径不得把 Completed/Failed/Cancelled 工作流
        // 复活为 Running——终态是事实源，复活会让终态守卫与恢复路径全部失准。
        if self.state.is_terminal() {
            return;
        }
        self.state = Phase::Running;
        if self.started_at_ms.is_none() {
            self.started_at_ms = Some(crate::common::epoch_millis());
        }
    }

    /// 注册一个增量加入的任务（flow 增量提交）。
    ///
    /// 与 [`Self::new`] 的整批构造不同，此方法在节点写入点单独登记
    /// Pending 状态并推进 `total_count`——工作流终态判定
    /// （`check_workflow_completion`）以 `total_count` 为准，增量节点
    /// 必须计入，否则全部任务终态后工作流永远无法到达终态。
    pub(crate) fn register_task(&mut self, task_id: TaskId) {
        self.tasks.insert(
            task_id.clone(),
            TaskState {
                task_id,
                state: Phase::Pending,
                result: None,
                error: None,
                retry_count: 0,
                attempt: 0,
            },
        );
        self.total_count += 1;
    }

    pub fn is_expired(&self) -> bool {
        if let (Some(deadline), Some(started)) = (self.deadline_ms, self.started_at_ms) {
            let now_ms = crate::common::epoch_millis();
            // 边界归属：恰等于 deadline 的时刻不判超时（严格大于）。到期靠
            // timeout watcher 轮询发现，粒度为 `state_poll_interval_ms`（默认
            // 500ms），边界差异至多一个周期内收敛；重放经同一函数，口径一致。
            // 用饱和减法避免 `started + deadline` 溢出：超大 timeout_ms 下
            // 在 debug 构建里 panic、release 构建里回绕成「立即过期」。
            now_ms.saturating_sub(started) > deadline
        } else {
            false
        }
    }

    pub fn mark_task_running(&mut self, task_id: &TaskId) {
        if let Some(task) = self.tasks.get_mut(task_id) {
            task.state = Phase::Running;
        }
    }

    /// 标记任务为 Completed。
    ///
    /// 返回 `true` 表示状态实际发生推进；`false` 表示被守卫拒绝：
    /// - 终态守卫（[`Self::can_transition_task`]）：工作流已终态，或任务已处于
    ///   任意终态——迟到的重复完成结果不得改写 `Cancelled` / `Failed` 等终态，
    ///   也不得把已终态工作流"复活"为 Completed；
    /// - attempt fencing（`Self::attempt_fencing_passes`）：结果所属派发代数
    ///   落后于任务当前记录的代数——重派发/重试后旧代在途执行的迟到结果被丢弃。
    ///
    /// `result_attempt` 为 `None` 只在 journal 重放时出现：历史事件不记录派发
    /// 代数，而重放是在重建状态、不存在「迟到结果」，必须放行。在线写入路径
    /// 一律携带具体代数。
    pub fn mark_task_completed(
        &mut self,
        task_id: &TaskId,
        result: impl Into<Arc<Vec<u8>>>,
        result_attempt: Option<u32>,
    ) -> bool {
        if !self.can_transition_task(task_id)
            || !self.attempt_fencing_passes(task_id, result_attempt)
        {
            return false;
        }
        if let Some(task) = self.tasks.get_mut(task_id) {
            task.state = Phase::Completed;
            task.result = Some(result.into());
            self.succeeded_count += 1;
        }
        self.check_workflow_completion();
        true
    }

    /// attempt fencing：判定结果所属派发代数是否仍可被接受。
    ///
    /// 结果的 attempt 必须 ≥ 任务当前记录的 attempt（同代重复投递或更新代均
    /// 放行）。派发侧保证每次重派发/重试（`reset_task` 的 `increment_attempt`）
    /// 递增 [`TaskState::attempt`] 并随 TaskDefinition 携带，因此小于当前值的
    /// result_attempt 一定是过期代数在途执行的迟到结果。
    ///
    /// 与 [`Self::can_transition_task`] 互补：fencing 校验派发代际，
    /// 终态守卫校验状态机合法性。任务不存在时放行（NotFound 由上层处理）。
    ///
    /// `pub(crate)`：`WorkflowActor::on_task_result` 在回灌前用它做唯一的
    /// 代数裁决；DAG 写入方法内部保留同一次校验作为绕行写入的防线。四条
    /// 在线回灌路径都携带具体代数，`None` 仅由 journal 重放传入。
    pub(crate) fn attempt_fencing_passes(
        &self,
        task_id: &TaskId,
        result_attempt: Option<u32>,
    ) -> bool {
        let Some(result_attempt) = result_attempt else {
            return true;
        };
        let Some(task) = self.tasks.get(task_id) else {
            return true;
        };
        let current_attempt = task.attempt();
        if result_attempt < current_attempt {
            tracing::debug!(
                task = %task_id.as_str(),
                result_attempt,
                current_attempt,
                "dropping stale result: dispatch generation older than current attempt"
            );
            return false;
        }
        true
    }

    /// 集中式终态守卫：判断任务是否允许被推进（Completed / Failed 等写入）。
    ///
    /// 合法迁移要求同时满足：
    /// - 工作流未处于终态（终态工作流不可被任何任务事件改写）；
    /// - 任务存在且未处于终态（终态任务不可被覆盖）。
    ///
    /// 所有任务状态写入路径（`mark_task_completed` / `fail_task` /
    /// orchestrator 的 `complete_task`）都应经由本守卫判断，避免守卫口径
    /// 分散后出现遗漏。
    pub fn can_transition_task(&self, task_id: &TaskId) -> bool {
        if self.state.is_terminal() {
            return false;
        }
        self.tasks
            .get(task_id)
            .is_some_and(|t| !t.state.is_terminal())
    }

    /// 检查工作流是否已到达终态。
    ///
    /// 判定口径：封口后**全部节点终态**即工作流终态；终态类别由
    /// [`GraphSemantics::terminal`] 决定（默认 `all_of` 实现给出
    /// `Failed` > `Cancelled` > `Completed`）。
    ///
    /// - `Failed`：存在失败节点。fail-fast 的即时置败在 `fail_task` 内完成，
    ///   此分支覆盖 continue 策略与重试耗尽后的收尾。
    /// - `Cancelled`：无失败但存在被取消节点——工作流被取消，结果不全不得当
    ///   作成功。
    /// - `Completed`：全部节点为 Completed。
    ///
    /// 默认语义**不能只按 `succeeded == total` 走 Completed**：
    /// fail-fast（默认）下「全部节点被取消」（succeeded=0）既不满足和式、又不进
    /// `Continue` 分支，工作流会永久停在 `Running`——flow 的终态轮询
    /// （`_wait_terminal_and_emit`）因此永不返回。故「无失败但存在被取消节点」
    /// 显式判为 `Cancelled`。`any_of` / `quorum:k` 的收尾规则不同，见
    /// [`crate::runtime::workflow::graph_semantics`]。
    fn check_workflow_completion(&mut self) {
        // 终态工作流不可被改写：已终态（如 Cancelled / Failed）后到达的
        // 任务事件不得把状态翻转为 Completed。
        if self.state.is_terminal() {
            return;
        }
        // 节点集未封口（flow 增量提交进行中）：后续还会有新节点加入，
        // 全部已知节点终态不代表提交序列结束，终态判定延迟到封口后。
        if !self.nodes_sealed {
            return;
        }
        // 尚有非终态节点（Pending / Running）→ 工作流未结束。
        let mut summary = TerminalSummary {
            total: self.tasks.len(),
            completed: 0,
            failed: 0,
            cancelled: 0,
        };
        for task in self.tasks.values() {
            if !task.state.is_terminal() {
                return;
            }
            match task.state {
                Phase::Completed => summary.completed += 1,
                Phase::Failed => summary.failed += 1,
                Phase::Cancelled => summary.cancelled += 1,
                Phase::Pending | Phase::Running => unreachable!("checked above"),
            }
        }
        // 结局由语义决定：默认实现给出 `Failed > Cancelled > Completed`；
        // `AnyOf` 把被剪掉的竞争分支视为放弃的尝试（有成功节点即 `Completed`），
        // `Quorum` 则把任何取消都视为配额契约未兑现（报 `Failed`）。
        match self.graph_semantics().terminal(&summary) {
            Phase::Failed => {
                // 语义可以判失败而无任何 Failed 任务（`Quorum` 在配额凑不齐时
                // 剪掉合流，任务侧只留下 Cancelled）。此时给一句可诊断的说明，
                // 而不是把空字符串写进 `error`。
                let mut msg = self.collect_failed_summary();
                if msg.is_empty() {
                    msg = format!(
                        "workflow failed under graph semantics {:?}: declared join was never satisfiable",
                        self.graph_semantics().name()
                    );
                }
                self.set_failed(msg);
            }
            outcome => {
                debug_assert!(
                    outcome.is_terminal(),
                    "graph semantics returned non-terminal workflow phase: {outcome:?}"
                );
                self.state = outcome;
            }
        }
    }

    /// 进入工作流 `Failed` 状态并记录错误。
    fn set_failed(&mut self, error: String) {
        self.error = Some(error);
        self.state = Phase::Failed;
    }

    /// Mark a task as failed.
    ///
    /// Applies workflow-level failure semantics based on `failure_strategy`:
    /// - `FailFast`: the entire workflow is marked as failed immediately.
    /// - `Continue`: the workflow is marked failed only when all
    ///   tasks have reached a terminal state and at least one has failed.
    ///
    /// Idempotency: skips if the task is already Completed or Failed, or if
    /// the workflow is already in a terminal state.
    ///
    /// `result_attempt` 语义与 [`Self::mark_task_completed`] 相同：过期派发
    /// 代数的失败报告同样会被 attempt fencing 丢弃。
    ///
    /// `dag` 提供 Continue 策略下级联取消所需的邻接表（失败任务的传递后继
    /// 按「不可达 = 取消」处置，见 `Self::cancel_doomed_descendants`）。
    pub fn fail_task(
        &mut self,
        dag: &Dag,
        task_id: &TaskId,
        error: String,
        result_attempt: Option<u32>,
    ) {
        // 幂等性：workflow 已处于终态、任务已处任意终态（含 Cancelled——迟到的失败
        // 事件不得把已取消任务改写为 Failed 并参与 fail-fast 计数）则跳过。
        if !self.can_transition_task(task_id)
            || !self.attempt_fencing_passes(task_id, result_attempt)
        {
            return;
        }
        if let Some(task) = self.tasks.get_mut(task_id) {
            task.state = Phase::Failed;
            task.error = Some(error.clone());
        }

        if self.failure_strategy == FailureStrategy::FailFast {
            self.set_failed(error);
        } else {
            // Continue：失败任务的下游不可达（前驱计数门控保证其必为
            // Pending、永不派发）——按「下游不可达 = 取消」级联处置，
            // 否则其 pending 计数永不递减，工作流停在 Running 永不
            // 终态（无任何定时器/推进者可推动它）。级联是 DAG 结构 +
            // 失败位置的纯函数，journal 重放经同一 fail_task 路径
            // 确定性重建，无需单独事件。随后终态判定按
            // Failed > Cancelled 收敛（任一失败即工作流 Failed）。
            self.cancel_doomed_descendants(dag, task_id);
            // 终态判定与完成路径同一封口约束（增量提交
            // 进行中不得因已知节点终态而提前终态化）。
            self.check_workflow_completion();
        }
    }

    /// 把 `root` 的传递后继中**已不可能就绪**且仍处 `Pending` 的节点置为
    /// `Cancelled`，返回被取消的任务 id。
    ///
    /// 「是否已不可能就绪」由图语义回答（[`GraphSemantics::is_doomed`]）：
    /// 默认语义下任一前驱失败即整条下游锥不可达；`AnyOf` / `Quorum` 下只有
    /// 配额再也凑不齐的后继才被剪掉，其余仍等其它前驱。剪枝是 DAG 结构 +
    /// 当前状态的纯函数，journal 重放经同一路径确定性重建，无需单独事件。
    ///
    /// 仅取消 Pending：前驱门控下不可达的后继不可能已在执行；若防御性
    /// 场景中出现 Running 后继，让它自然终态、其下游已被取消，工作流仍可
    /// 收敛。BFS 走 `dag` 的邻接表，visited 集合防环（DAG 无环，此为对重复
    /// 边/数据损坏的防御）。
    fn cancel_doomed_descendants(&mut self, dag: &Dag, root: &TaskId) -> Vec<TaskId> {
        let mut cancelled = Vec::new();
        let mut stack = vec![root.clone()];
        let mut visited = std::collections::HashSet::new();
        visited.insert(root.clone());
        while let Some(id) = stack.pop() {
            for succ in dag.successor_ids(&id) {
                if !visited.insert(succ.clone()) {
                    continue;
                }
                // 借用只在判断内：`is_doomed` 读状态，随后本函数要写状态。
                // 每轮重新取视图，使本层刚取消的节点对下层判断可见
                // （取消会改变「还有几个前驱可能成功」）。
                let doomed = {
                    let view = GraphView::new(dag, self);
                    self.graph_semantics().is_doomed(&view, &succ)
                };
                if !doomed {
                    // 尚有活路：不剪这条边，也不再向下游传播本次失败。
                    continue;
                }
                if let Some(task) = self.tasks.get_mut(&succ) {
                    if task.state == Phase::Pending {
                        task.state = Phase::Cancelled;
                        cancelled.push(succ.clone());
                    }
                }
                stack.push(succ);
            }
        }
        cancelled
    }

    /// 为工作流错误消息构建失败任务摘要。
    fn collect_failed_summary(&self) -> String {
        const MAX_FAILED_SUMMARY_ENTRIES: usize = 10;
        const MAX_FAILED_ERROR_LEN: usize = 200;

        // HashMap 迭代顺序未定义；按 task_id 排序，保证失败摘要（会进入
        // Failed 事件与终态快照）在同一失败场景下是确定的字节。
        let mut failed_tasks: Vec<(&TaskId, &TaskState)> = self.tasks.iter().collect();
        failed_tasks.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));

        let mut failed: Vec<String> = Vec::new();
        for (id, t) in failed_tasks {
            if t.state == Phase::Failed {
                let e = t.error.as_deref().unwrap_or("");
                let truncated = if e.len() > MAX_FAILED_ERROR_LEN {
                    // 按字节切片会 panic：若第 MAX_FAILED_ERROR_LEN 字节落在多字节
                    // UTF-8 字符（中文/emoji）中间，&e[..MAX_FAILED_ERROR_LEN] 会
                    // 触发 "byte index is not a char boundary"。回退到最近的字符
                    // 边界，保证不 panic 且不超过字节上限。
                    let mut end = MAX_FAILED_ERROR_LEN;
                    while !e.is_char_boundary(end) {
                        end -= 1;
                    }
                    format!("{}…", &e[..end])
                } else {
                    e.to_string()
                };
                failed.push(format!("{}: {}", id.0, truncated));
                if failed.len() >= MAX_FAILED_SUMMARY_ENTRIES {
                    break;
                }
            }
        }
        let total_failed = self
            .tasks
            .values()
            .filter(|t| t.state == Phase::Failed)
            .count();
        if total_failed > MAX_FAILED_SUMMARY_ENTRIES {
            format!(
                "failed tasks ({} of {}): [{}]",
                MAX_FAILED_SUMMARY_ENTRIES,
                total_failed,
                failed.join(", ")
            )
        } else {
            format!("failed tasks: [{}]", failed.join(", "))
        }
    }

    /// 重置任务为 Pending 状态，用于重试或重新调度。
    ///
    /// 只有处于 Running 或 Failed 状态的任务会被重置 —— Completed 或
    /// Cancelled 状态的任务保持不变。
    ///
    /// 当 `increment_retry` 为 true 时，任务的 retry 计数器会递增
    /// （用于失败后的正常任务重试）。
    /// 当 `increment_attempt` 为 true 时，任务的 attempt 计数器会递增
    /// （用于 orchestrator 故障转移后的重新调度）。
    pub fn reset_task(&mut self, task_id: &TaskId, increment_retry: bool, increment_attempt: bool) {
        if let Some(task) = self.tasks.get_mut(task_id) {
            if increment_retry {
                if !matches!(task.state, Phase::Failed) {
                    return;
                }
                task.increment_retry_count();
            } else {
                if !matches!(task.state, Phase::Pending | Phase::Running | Phase::Failed) {
                    return;
                }
            }
            if increment_attempt {
                task.increment_attempt();
            }
            reset_task_fields(task);
        }
    }

    /// 启动一次 orchestrator 驱动的节点重试。
    ///
    /// 与 `reset_task(increment_retry=true)` 的差异：不要求任务先经过 Failed
    /// 状态——重试裁决在失败结果到达入口时同步完成，直接从 Running 转回
    /// Pending（attempt 同步递增，fencing 前提），避免失败与重置
    /// 之间的状态往返。返回 `false` 表示任务不可重置（已终态或不存在）。
    pub(crate) fn begin_orchestrated_retry(&mut self, task_id: &TaskId) -> bool {
        if !self.can_transition_task(task_id) {
            return false;
        }
        let Some(task) = self.tasks.get_mut(task_id) else {
            return false;
        };
        if !matches!(task.state, Phase::Running | Phase::Pending | Phase::Failed) {
            return false;
        }
        task.increment_retry_count();
        task.increment_attempt();
        reset_task_fields(task);
        true
    }

    pub fn mark_workflow_failed(&mut self, error: String) {
        // 终态守卫（与 `mark_cancelled` 对称）：已终态的工作流不可被迟到的
        // 失败上报改写。flow 函数体在工作流级取消后会被唤醒并抛
        // `WorkflowCancelledError`，驱动器随后按「函数体异常」上报失败——
        // 若不拦截，取消会被记成 Failed；同样的竞态也会用驱动器拼的错误串
        // 覆盖更准确的终态原因（如 deadline 的 `workflow timeout exceeded`）。
        if self.state.is_terminal() {
            return;
        }
        for task in self.tasks.values_mut() {
            if task.state == Phase::Running {
                task.state = Phase::Failed;
                task.error = Some(error.clone());
            }
        }
        self.set_failed(error);
    }

    pub fn mark_cancelled(&mut self) {
        // 终态守卫：已终态（Failed/Completed/Cancelled）的工作流不可被
        // 兜底取消改写——flow 失败路径的 cancel_workflow 与 fail-fast 的
        // Failed 终态竞态时，Failed 是更准确的事实源。
        if self.state.is_terminal() {
            return;
        }
        // Running 与 Pending 一并取消：Pending 不可取消会让取消后仍被派发
        // 执行（副作用照做、结果再被终态守卫丢弃）——同一论据适用于
        // `cancel_task`（其注释已论证），工作流级取消必须同口径。
        for task in self.tasks.values_mut() {
            if matches!(task.state, Phase::Running | Phase::Pending) {
                task.state = Phase::Cancelled;
            }
        }
        self.state = Phase::Cancelled;
    }

    /// 取消指定 ID 的任务。
    ///
    /// Running 与 Pending 任务均可取消（flow 增量提交后，排队的编排节点
    /// 同样可被取消指令命中；Pending 不可取消会让取消后仍被派发执行）。
    /// 如果任务已处于终态，返回 false。
    ///
    /// 取消后**重跑终态判定**：最后一个在途节点被取消即工作流终态，不能等到
    /// 下一次封口或结果回灌——取消可能发生在封口之后（例如 flow 函数体返回后
    /// 仍有在途任务被取消），那时再无别的判定时机。未封口时
    /// `check_workflow_completion` 自行早退，语义不变。
    pub fn cancel_task(&mut self, task_id: &TaskId) -> bool {
        // 终态守卫（与 `mark_cancelled` / `mark_workflow_failed` 对称）：
        // 已终态工作流上的迟到取消不得改写任务状态。fail-fast 的 Failed
        // 工作流仍含 Pending 兄弟，若不拦截，迟到的 Cancelled 结果会把它们
        // 翻成 Cancelled 并写入 `TaskCancelled` 事件——终态快照里出现
        // 「Failed 工作流 + Cancelled 任务」，与「失败是更准确的事实源」相悖。
        //
        // 不复用 `can_transition_task`：该守卫放行 Failed 任务，而 Failed 是
        // 必须保留的终态事实（`fail_task` 同样拒绝把 Cancelled 改写为 Failed）。
        if self.state.is_terminal() {
            return false;
        }
        let cancelled = self.flip_task_cancelled(task_id);
        if cancelled {
            self.check_workflow_completion();
        }
        cancelled
    }

    /// 取消任务及其全部传递后继中仍为 `Pending` 的节点。
    ///
    /// 单任务取消必须级联：后继的前驱门控永远等不到目标完成，不级联时它们
    /// 永久停在 Pending，工作流永远无法收敛到终态。返回实际取消的任务 id
    /// （含目标本身），调用方据此逐条记录 `TaskCancelled` 事件——重放按事件
    /// 逐条回放，与在线路径保持同一事实源。
    ///
    /// 目标已终态时返回空集合（幂等，不产生重复事件）。
    pub fn cancel_task_cascade(&mut self, dag: &Dag, task_id: &TaskId) -> Vec<TaskId> {
        if self.state.is_terminal() || !self.flip_task_cancelled(task_id) {
            return Vec::new();
        }
        let mut cancelled = vec![task_id.clone()];
        cancelled.extend(self.cancel_doomed_descendants(dag, task_id));
        self.check_workflow_completion();
        cancelled
    }

    fn flip_task_cancelled(&mut self, task_id: &TaskId) -> bool {
        match self.tasks.get_mut(task_id) {
            Some(task) if matches!(task.state, Phase::Running | Phase::Pending) => {
                task.state = Phase::Cancelled;
                true
            }
            _ => false,
        }
    }
}

impl Terminal for WorkflowExecution {
    fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }
}

/// 等待点当前状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum WaitPointState {
    /// 等待条件满足。
    Waiting,
    /// 已被唤醒（signal 递交或 timer 到期），携带唤醒时附带的 payload。
    Signaled { payload: Vec<u8> },
}

/// 单个持久化等待点：`(workflow_id, wait_key)` 唯一标识，条件 + 状态。
///
/// 事实源是 `workflow:{id}` topic 的等待点事件（WaitPointRegistered /
/// SignalReceived / TimerFired）；随快照落盘的等待点条目（`orch:wait:{id}`）
/// 是重放加速缓存，与 exec/pending 快照同批写入。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitPoint {
    pub condition: WaitCondition,
    pub state: WaitPointState,
}

#[derive(Debug, Clone, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(bytecheck())]
/// 与 [`DagNode`] 同为 DAG 的结构元素，故同等可见：`Dag::edges()` 需要它。
pub struct DagEdge {
    pub from: TaskId,
    pub to: TaskId,
}

#[derive(Debug, Clone, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(bytecheck())]
pub struct Dag {
    nodes: HashMap<TaskId, DagNode>,
    predecessors: HashMap<TaskId, Vec<TaskId>>,
    successors: HashMap<TaskId, Vec<TaskId>>,
    /// 默认重试策略，应用于未指定自己重试策略的任务。
    pub default_retry_policy: Option<RetryPolicy>,
    /// 如何处理任务失败。
    pub failure_strategy: FailureStrategy,
    /// 图语义：就绪判据、失败剪枝与终态判定。
    ///
    /// 随 DAG 持久化并跨节点传输——推进规则属于**工作流**，故障转移到另一台
    /// 机器后必须按同一套规则继续跑。缺省 [`GraphSemanticsSpec::AllOf`] 与
    /// 抽取前的硬编码等价。
    pub graph_semantics: GraphSemanticsSpec,
}

impl Dag {
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
            predecessors: HashMap::new(),
            successors: HashMap::new(),
            default_retry_policy: None,
            failure_strategy: FailureStrategy::default(),
            graph_semantics: GraphSemanticsSpec::default(),
        }
    }

    /// 登记节点。
    ///
    /// 放置声明与标识符长度在此校验（`where` 的结构/类型 + `needs` 的规模与
    /// 取值 + task_id 的键长预算）：本方法是提交、flow 增量提交与重放的唯一
    /// 入口，非法树必须在落盘与派发之前失败，而不是拖到路由期以 Defer 等
    /// 满 `starvation_timeout_ms` 才暴露——更不能拖到 flush 期，键长超限会让
    /// 写整批失败并按重试节奏无限循环，工作流永久停摆。
    pub fn add_node(&mut self, node: DagNode) -> Result<()> {
        node.placement.validate_claim()?;
        if let Some(require) = node.placement.require.as_ref() {
            crate::common::placement::compile(require)?;
        }
        if node.task_id.as_str().len() > MAX_TASK_ID_LEN {
            return Err(crate::common::ActantError::Workflow(format!(
                "task_id is {} bytes, exceeding the {MAX_TASK_ID_LEN}-byte key budget \
                 (workflow_id is reserved at its maximum of {} bytes)",
                node.task_id.as_str().len(),
                crate::common::MAX_WORKFLOW_ID_LEN,
            )));
        }
        let id = node.task_id.clone();
        if self.nodes.contains_key(&id) {
            return Err(crate::common::ActantError::Workflow(format!(
                "node {} already exists",
                id.as_str()
            )));
        }
        self.nodes.insert(id.clone(), node);
        self.predecessors.entry(id.clone()).or_default();
        self.successors.entry(id).or_default();
        Ok(())
    }

    pub fn add_edge(&mut self, from: TaskId, to: TaskId) -> Result<()> {
        if !self.nodes.contains_key(&from) {
            return Err(crate::common::ActantError::Workflow(format!(
                "node {} not found",
                from.as_str()
            )));
        }
        if !self.nodes.contains_key(&to) {
            return Err(crate::common::ActantError::Workflow(format!(
                "node {} not found",
                to.as_str()
            )));
        }

        // 重复边拒绝：邻接表是边的唯一事实源，重复条目会让 predecessor 计数
        // 与快照 deps 膨胀。按出邻接表判定为 O(out-degree)，避免全边表扫描。
        // 放在环检测之前：已存在的边不可能构成新环，无需为其跑一次 BFS。
        if self
            .successors
            .get(&from)
            .is_some_and(|to_ids| to_ids.contains(&to))
        {
            return Ok(());
        }

        // 环检测：`add_node` 为每个节点预置了（可能为空的）出邻接表，因此
        // 「有无出边」不能用 `contains_key` 判断（恒为真）。真正让此处在生产
        // 路径上退化为 O(1) 的是空出邻接表——`path_exists` 首轮弹出 `to` 后
        // 无可遍历邻居，立即返回 false；外部手工建图仍走完整 BFS。
        if from == to || self.path_exists(&to, &from) {
            return Err(crate::common::ActantError::Workflow(
                "adding edge would create a cycle".into(),
            ));
        }

        self.successors
            .entry(from.clone())
            .or_default()
            .push(to.clone());
        self.predecessors.entry(to).or_default().push(from);

        Ok(())
    }

    fn path_exists(&self, source: &TaskId, target: &TaskId) -> bool {
        let mut visited = HashSet::new();
        let mut queue = VecDeque::new();
        queue.push_back(source);
        while let Some(current) = queue.pop_front() {
            if current == target {
                return true;
            }
            if !visited.insert(current.clone()) {
                continue;
            }
            if let Some(succs) = self.successors.get(current) {
                for succ in succs {
                    if !visited.contains(succ) {
                        queue.push_back(succ);
                    }
                }
            }
        }
        false
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn get_node(&self, id: &TaskId) -> Option<&DagNode> {
        self.nodes.get(id)
    }

    pub fn predecessors_of(&self, id: &TaskId) -> Vec<&DagNode> {
        self.predecessors
            .get(id)
            .map(|ids| ids.iter().filter_map(|i| self.nodes.get(i)).collect())
            .unwrap_or_default()
    }

    pub fn predecessor_count(&self, id: &TaskId) -> usize {
        self.predecessors.get(id).map(|p| p.len()).unwrap_or(0)
    }

    pub fn successor_ids(&self, id: &TaskId) -> Vec<TaskId> {
        self.successors.get(id).cloned().unwrap_or_default()
    }

    /// 根节点（无前驱）。按 `task_id` 排序返回：`HashMap` 迭代序不稳定，
    /// 排序使同一 DAG 的根任务派发顺序与 journal 内节点记录顺序可复现。
    pub fn roots(&self) -> Vec<&DagNode> {
        let mut roots: Vec<&DagNode> = self
            .nodes
            .keys()
            .filter(|id| {
                self.predecessors
                    .get(id)
                    .map(|p| p.is_empty())
                    .unwrap_or(true)
            })
            .filter_map(|id| self.nodes.get(id))
            .collect();
        roots.sort_by(|a, b| a.task_id.as_str().cmp(b.task_id.as_str()));
        roots
    }

    pub fn topological_sort(&self) -> Result<Vec<&DagNode>> {
        let mut in_degree: HashMap<&TaskId, usize> = HashMap::new();
        for id in self.nodes.keys() {
            in_degree.insert(id, self.predecessors.get(id).map(|p| p.len()).unwrap_or(0));
        }

        // 初始队列按 task_id 排序后入队：HashMap 迭代序不稳定会带来同 DAG
        // 多次提交的拓扑序漂移（journal 内 NodeAdded 顺序随之漂移）；排序后
        // 多根 DAG 的执行顺序可复现，与 flow 重放的确定性基调一致。
        let mut initial: Vec<&TaskId> = in_degree
            .iter()
            .filter(|(_, &deg)| deg == 0)
            .map(|(id, _)| *id)
            .collect();
        initial.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        let mut queue: VecDeque<&TaskId> = initial.into();

        let mut sorted = Vec::new();

        while let Some(id) = queue.pop_front() {
            let node = self.nodes.get(id).ok_or_else(|| {
                crate::common::ActantError::Internal(format!("node {} not found", id.as_str()))
            })?;
            sorted.push(node);
            if let Some(succs) = self.successors.get(id) {
                for succ in succs {
                    if let Some(deg) = in_degree.get_mut(succ) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push_back(succ);
                        }
                    }
                }
            }
        }

        if sorted.len() != self.nodes.len() {
            return Err(crate::common::ActantError::Workflow(
                "graph has a cycle".into(),
            ));
        }

        Ok(sorted)
    }

    pub fn nodes(&self) -> impl Iterator<Item = &DagNode> {
        self.nodes.values()
    }

    /// 全部有向边（由邻接表派生的只读视图）。
    ///
    /// 按 `(from, to)` 排序，保证同一 DAG 的结构快照顺序可复现；调用点只在
    /// 观测面（`get_dag` / 快照），不在每任务热路径。
    pub fn edges(&self) -> Vec<DagEdge> {
        let mut edges: Vec<DagEdge> = self
            .successors
            .iter()
            .flat_map(|(from, to_ids)| {
                to_ids.iter().map(move |to| DagEdge {
                    from: from.clone(),
                    to: to.clone(),
                })
            })
            .collect();
        edges.sort_by(|a, b| {
            a.from
                .as_str()
                .cmp(b.from.as_str())
                .then_with(|| a.to.as_str().cmp(b.to.as_str()))
        });
        edges
    }

    /// 返回节点的有效重试策略：
    /// 如果节点设置了自己的重试策略，则返回该策略；否则返回 DAG 级默认重试策略。
    /// 如果节点不存在或未设置任何重试策略，则返回 None。
    pub fn effective_retry_policy(&self, task_id: &TaskId) -> Option<RetryPolicy> {
        let node = self.nodes.get(task_id)?;
        node.retry_policy
            .clone()
            .or_else(|| self.default_retry_policy.clone())
    }
}

impl Default for Dag {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/workflow/dag.rs"]
mod tests;
