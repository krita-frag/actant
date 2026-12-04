//! 图语义：决定「何时一个节点可派发」「前驱失败如何剪枝」「工作流如何收尾」。
//!
//! 默认语义只覆盖一种图：就绪判据是「前驱计数归零」、失败是「级联取消全部
//! Pending 传递后继」、终态是「Failed > Cancelled > Completed」，即每个节点
//! 都必须等到**全部**前驱成功。换一种图（或语义）不应修改内核。
//!
//! 本模块把三者抽成 [`GraphSemantics`]：默认实现 [`AllOfSemantics`] 保持上述
//! 行为，其它实现在不改内核的前提下换掉整张图的推进规则。journal、failover、
//! gossip、LMDB、worker 池、取消结算全部复用。
//!
//! ## 为什么是「纯函数 + 只读视图」
//!
//! 实现不得持有「已派发集合」这类状态：那东西必须进快照、还要在重放时重建，
//! 等于给每个实现加一份持久化负担。内核持有推进状态（`pending` 计数），
//! 实现只回答「此刻该是什么」。
//!
//! ## 边界
//!
//! 语义**不是**任意代码注入点：它拿不到网络、调度器或 store，也不能创建节点。
//! 它只回答关于既有图的三个问题。

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use crate::common::TaskId;

use super::dag::{Dag, Phase, Terminal, WorkflowExecution};

/// 图语义的稳定标识，随 [`Dag`] 一起持久化与跨节点传输。
///
/// 工作流的推进规则属于**工作流**而不是节点：故障转移到另一台机器后必须
/// 按同一套规则继续跑，否则同一份定义会得到不同结果。故选择随 DAG 走，
/// 而不是停留在节点本地配置里。
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Default,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
#[rkyv(bytecheck())]
pub enum GraphSemanticsSpec {
    /// 全部前驱成功才就绪；前驱失败即级联取消下游（默认）。
    #[default]
    AllOf,
    /// 任一前驱成功即就绪；其余分支按「已不可能被选中」剪枝。
    ///
    /// 这是 Airflow 的 `one_success`、Prefect 的 `any_successful` 形态。
    AnyOf,
    /// 前驱中成功 `quorum` 个即就绪（`quorum` 大于前驱数时退化为全部）。
    Quorum { quorum: u32 },
    /// 由宿主注册的具名实现（`Orchestrator::with_graph_semantics`）。
    ///
    /// 只有名字进持久化：实现是编译期注入的，不在运行期加载。
    Named(String),
}

impl GraphSemanticsSpec {
    /// 稳定字符串表示：`all_of` / `any_of` / `quorum:2` / `named:my_semantics`。
    pub fn as_str(&self) -> String {
        match self {
            GraphSemanticsSpec::AllOf => "all_of".into(),
            GraphSemanticsSpec::AnyOf => "any_of".into(),
            GraphSemanticsSpec::Quorum { quorum } => format!("quorum:{quorum}"),
            GraphSemanticsSpec::Named(name) => format!("named:{name}"),
        }
    }

    /// 从稳定字符串解析；未知取值返回 `None`，由调用方以配置错误拒绝。
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "all_of" => Some(GraphSemanticsSpec::AllOf),
            "any_of" => Some(GraphSemanticsSpec::AnyOf),
            other => {
                if let Some(rest) = other.strip_prefix("quorum:") {
                    // 0 与超大值都无意义：0 会让节点在前驱全部未完成时就被派发，
                    // 超大值等价于 `all_of`。只接受 1..=u32::MAX 的显式配额。
                    return rest
                        .parse::<u32>()
                        .ok()
                        .filter(|k| *k > 0)
                        .map(|quorum| GraphSemanticsSpec::Quorum { quorum });
                }
                other
                    .strip_prefix("named:")
                    .filter(|name| !name.is_empty())
                    .map(|name| GraphSemanticsSpec::Named(name.to_string()))
            }
        }
    }
}

/// 只读图视图：语义实现能看到的一切。
///
/// 不提供 `&mut`，也不暴露 slot 的其它字段——实现只能「读图并回答」，
/// 状态推进仍由内核完成。这也是重放确定性的前提：同一份 `(dag, execution)`
/// 必须得出同一结论。
#[derive(Clone, Copy)]
pub struct GraphView<'a> {
    pub dag: &'a Dag,
    pub execution: &'a WorkflowExecution,
}

impl<'a> GraphView<'a> {
    pub fn new(dag: &'a Dag, execution: &'a WorkflowExecution) -> Self {
        Self { dag, execution }
    }

    /// 节点当前状态；节点不在执行快照中时返回 `None`。
    pub fn phase(&self, node: &TaskId) -> Option<Phase> {
        self.execution.tasks.get(node).map(|t| t.state)
    }

    /// 前驱统计：总数、已成功数、仍在跑（非终态）数。
    ///
    /// 「已成功」只算 `Completed`——失败与取消都不兑现配额，这与「前驱计数
    /// 只在完成时递减」的在线路径同源。
    pub fn predecessor_stats(&self, node: &TaskId) -> PredecessorStats {
        let preds = self.dag.predecessors_of(node);
        let mut stats = PredecessorStats {
            total: preds.len(),
            completed: 0,
            live: 0,
        };
        for pred in preds {
            match self.phase(&pred.task_id) {
                Some(Phase::Completed) => stats.completed += 1,
                Some(phase) if phase.is_terminal() => {}
                // 快照里没有该前驱（重放中途、或外部依赖被过滤）时按「仍在跑」
                // 处理：宁可少剪一条边，也不要误判成不可达。
                _ => stats.live += 1,
            }
        }
        stats
    }
}

/// 前驱统计，见 [`GraphView::predecessor_stats`]。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PredecessorStats {
    pub total: usize,
    pub completed: usize,
    pub live: usize,
}

/// 终态判定输入：全部已知节点都已终态时的分类计数。
///
/// 由内核统计后交给语义实现，避免实现自己去遍历 `tasks`（那是 O(N) 且
/// 容易与终态守卫的判据漂移）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminalSummary {
    pub total: usize,
    pub completed: usize,
    pub failed: usize,
    pub cancelled: usize,
}

/// 图语义：三个问题的答案共同定义「这张图怎么跑」。
///
/// 实现必须是纯函数（除自身不可变字段外不持有状态），且 `Send + Sync`：
/// 同一实例会被多个工作流并发借用。
/// `Debug` 约束供 `WorkflowExecution` / `GraphSemanticsRegistry` 的
/// `#[derive(Debug)]` 使用（诊断输出里的语义实现标识），不是死约束。
pub trait GraphSemantics: fmt::Debug + Send + Sync + 'static {
    /// 稳定标识，与 [`GraphSemanticsSpec::as_str`] 对应。
    ///
    /// 用于日志与「解析出的实现是否符合声明」的校验，不参与路由。
    fn name(&self) -> &str;

    /// 解锁一个节点所需的**成功前驱**数量（配额）。
    ///
    /// 内核用它初始化「还需几个前驱完成」的计数，每有一个前驱完成减一。
    /// 返回值大于 `predecessors` 时按 `predecessors` 处理（否则节点永远不
    /// 就绪）。
    fn quorum(&self, predecessors: usize) -> usize;

    /// 前驱 `node` 失败或取消后，某个传递后继是否已**不可能就绪**。
    ///
    /// 返回 `true` 的后继会被置为 `Cancelled`（`Phase` 没有 `Skipped`，
    /// 「本分支不参与」的事实用取消表达）。默认语义恒为 `true`——任一前驱
    /// 失败即整条下游锥不可达。
    fn is_doomed(&self, view: &GraphView<'_>, node: &TaskId) -> bool;

    /// 全部已知节点终态后的工作流结局。
    ///
    /// 只在节点集封口（提交序列结束）且无 Pending/Running 节点时调用。
    fn terminal(&self, summary: &TerminalSummary) -> Phase;
}

/// 默认语义：全部前驱成功，任一前驱失败即剪掉整条下游锥。
///
/// 判据：`quorum = 前驱数`、`is_doomed = true`、终态
/// `Failed > Cancelled > Completed`。
#[derive(Debug, Default, Clone, Copy)]
pub struct AllOfSemantics;

impl GraphSemantics for AllOfSemantics {
    fn name(&self) -> &str {
        "all_of"
    }

    fn quorum(&self, predecessors: usize) -> usize {
        predecessors
    }

    fn is_doomed(&self, _view: &GraphView<'_>, _node: &TaskId) -> bool {
        true
    }

    fn terminal(&self, summary: &TerminalSummary) -> Phase {
        if summary.failed > 0 {
            Phase::Failed
        } else if summary.cancelled > 0 {
            Phase::Cancelled
        } else {
            Phase::Completed
        }
    }
}

/// 任一前驱成功即就绪（OR-join / 竞速）。
///
/// 与 [`AllOfSemantics`] 的两处差别：
///
/// - **就绪**：配额 1，第一个成功的前驱即可解锁；
/// - **剪枝**：只有「既无成功前驱、也无在跑前驱」的后继才被视为不可达——
///   一个分支失败不影响另一个分支仍可能满足合流；
/// - **收尾**：只要有节点成功就报告 `Completed`，被剪掉的分支视为**放弃的
///   尝试**而不是失败。这正是「对冲请求 / 冗余计算」要的语义。
#[derive(Debug, Default, Clone, Copy)]
pub struct AnyOfSemantics;

impl GraphSemantics for AnyOfSemantics {
    fn name(&self) -> &str {
        "any_of"
    }

    fn quorum(&self, predecessors: usize) -> usize {
        usize::from(predecessors > 0)
    }

    fn is_doomed(&self, view: &GraphView<'_>, node: &TaskId) -> bool {
        let stats = view.predecessor_stats(node);
        stats.total > 0 && stats.completed == 0 && stats.live == 0
    }

    fn terminal(&self, summary: &TerminalSummary) -> Phase {
        if summary.completed > 0 {
            Phase::Completed
        } else if summary.failed > 0 {
            Phase::Failed
        } else {
            Phase::Cancelled
        }
    }
}

/// 前驱中成功 `k` 个即就绪（k-of-n 合流）。
///
/// `k == 1` 与 [`AnyOfSemantics`] 等价；`k >= 前驱数` 与 [`AllOfSemantics`]
/// 等价。中间取值用于「三副本取二」「多数派投票」这类图。
#[derive(Debug, Clone, Copy)]
pub struct QuorumSemantics {
    quorum: usize,
}

impl QuorumSemantics {
    /// `quorum` 为 0 时按 1 处理：0 会让节点在前驱全部未完成时就被派发。
    pub fn new(quorum: u32) -> Self {
        Self {
            quorum: (quorum as usize).max(1),
        }
    }
}

impl GraphSemantics for QuorumSemantics {
    fn name(&self) -> &str {
        "quorum"
    }

    fn quorum(&self, predecessors: usize) -> usize {
        self.quorum.min(predecessors)
    }

    fn is_doomed(&self, view: &GraphView<'_>, node: &TaskId) -> bool {
        let stats = view.predecessor_stats(node);
        // 还能凑够配额的唯一可能是「已成功 + 仍在跑」达到 k。
        stats.completed + stats.live < self.quorum.min(stats.total)
    }

    fn terminal(&self, summary: &TerminalSummary) -> Phase {
        // 与 `AnyOf` 的关键差别：k-of-n 里只要有节点被取消就视为**契约未
        // 兑现**，不能因为别的分支成功就报 `Completed`。取消有两种来源——
        // 配额再也凑不齐而被本语义剪掉，或调用方显式取消某节点；终态统计
        // 只有计数、不区分来源，因此两者同判（显式取消在 k-of-n 图里同样
        // 意味着这张图没有按声明跑完）。
        if summary.completed == 0 {
            if summary.failed > 0 {
                Phase::Failed
            } else {
                Phase::Cancelled
            }
        } else if summary.cancelled > 0 {
            Phase::Failed
        } else {
            Phase::Completed
        }
    }
}

/// 具名语义的注册表：把 [`GraphSemanticsSpec`] 解析成实现。
///
/// 内置三种由 `resolve` 直接构造；第三方实现经
/// `Orchestrator::with_graph_semantics(name, impl)` 注册。注册发生在装配期
/// （builder），不是运行期插件加载——热路径上只有一次 `HashMap` 查表。
#[derive(Debug, Clone, Default)]
pub struct GraphSemanticsRegistry {
    named: HashMap<String, Arc<dyn GraphSemantics>>,
}

impl GraphSemanticsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册具名实现。名字与内置值（`all_of` / `any_of` / `quorum`）冲突时拒绝：
    /// 否则同一份 DAG 在不同节点上会解析到不同实现，而 DAG 里只记录了一个名字。
    pub fn register(
        &mut self,
        name: impl Into<String>,
        semantics: Arc<dyn GraphSemantics>,
    ) -> crate::common::Result<()> {
        let name = name.into();
        if matches!(name.as_str(), "all_of" | "any_of" | "quorum") {
            return Err(crate::common::ActantError::Config(format!(
                "graph semantics name {name:?} is reserved for the built-in implementation"
            )));
        }
        if name.is_empty() {
            return Err(crate::common::ActantError::Config(
                "graph semantics name must not be empty".into(),
            ));
        }
        if self.named.contains_key(&name) {
            return Err(crate::common::ActantError::Config(format!(
                "graph semantics {name:?} is already registered"
            )));
        }
        self.named.insert(name, semantics);
        Ok(())
    }

    /// 按声明解析实现；未知名字返回 `None`（调用方以配置错误拒绝，不静默降级）。
    pub fn resolve(&self, spec: &GraphSemanticsSpec) -> Option<Arc<dyn GraphSemantics>> {
        match spec {
            GraphSemanticsSpec::AllOf => Some(Arc::new(AllOfSemantics)),
            GraphSemanticsSpec::AnyOf => Some(Arc::new(AnyOfSemantics)),
            GraphSemanticsSpec::Quorum { quorum } => Some(Arc::new(QuorumSemantics::new(*quorum))),
            GraphSemanticsSpec::Named(name) => self.named.get(name).cloned(),
        }
    }
}

/// 把 `dag` 声明的语义解析并挂到 `execution` 上。
///
/// 注册表是装配期注入的，而恢复可能早于注入（`Orchestrator::recover` 只看得见
/// 内置实现）。未注册的具名实现先回落到 `AllOf` 并记 warn，等
/// `Orchestrator::with_graph_semantics` 注册后重挂——不静默、也不在恢复期
/// 因为「插件还没装配」而拒绝启动。
pub(crate) fn attach_declared_semantics(
    registry: &GraphSemanticsRegistry,
    dag: &Dag,
    execution: &mut WorkflowExecution,
) {
    let resolved = registry.resolve(&dag.graph_semantics);
    if resolved.is_none() {
        tracing::warn!(
            workflow = %execution.workflow_id.as_str(),
            semantics = %dag.graph_semantics.as_str(),
            "graph semantics not registered on this node; falling back to all_of"
        );
    }
    execution.attach_graph_semantics(resolved);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_round_trips_through_string() {
        for spec in [
            GraphSemanticsSpec::AllOf,
            GraphSemanticsSpec::AnyOf,
            GraphSemanticsSpec::Quorum { quorum: 2 },
            GraphSemanticsSpec::Named("custom".into()),
        ] {
            let text = spec.as_str();
            assert_eq!(
                GraphSemanticsSpec::parse(&text),
                Some(spec.clone()),
                "{text}"
            );
        }
    }

    #[test]
    fn spec_rejects_nonsense() {
        for bad in ["", "quorum:0", "quorum:", "quorum:x", "named:", "all_of2"] {
            assert_eq!(GraphSemanticsSpec::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn quorum_never_exceeds_predecessors() {
        // 配额大于前驱数时必须退化，否则节点永远不就绪（静默停摆）。
        assert_eq!(QuorumSemantics::new(5).quorum(3), 3);
        assert_eq!(AnyOfSemantics.quorum(0), 0);
        assert_eq!(AnyOfSemantics.quorum(3), 1);
        assert_eq!(AllOfSemantics.quorum(0), 0);
    }

    fn node(id: &str) -> super::super::dag::DagNode {
        super::super::dag::DagNode {
            task_id: TaskId::from(id.to_string()),
            name: id.to_string(),
            payload: Vec::new(),
            retry_policy: None,
            timeout_ms: None,
            priority: 0,
            placement: Default::default(),
            inputs: Vec::new(),
        }
    }

    /// 三个前驱的合流图：`a`、`b`、`c` → `join`。
    fn diamond() -> (Dag, WorkflowExecution) {
        let mut dag = Dag::new();
        for id in ["a", "b", "c", "join"] {
            dag.add_node(node(id)).unwrap();
        }
        for pred in ["a", "b", "c"] {
            dag.add_edge(
                TaskId::from(pred.to_string()),
                TaskId::from("join".to_string()),
            )
            .unwrap();
        }
        let mut exec = WorkflowExecution::new(
            crate::common::WorkflowId::from("wf-semantics"),
            ["a", "b", "c", "join"]
                .into_iter()
                .map(|id| TaskId::from(id.to_string()))
                .collect(),
        )
        .with_failure_strategy(super::super::dag::FailureStrategy::Continue);
        exec.seal_nodes();
        (dag, exec)
    }

    fn phase(exec: &WorkflowExecution, id: &str) -> Phase {
        exec.tasks[&TaskId::from(id.to_string())].state
    }

    /// 失败剪枝的三种口径，跑在同一张图上。
    ///
    /// 这是「图语义真的改变了运行时形态」的最小证据：同一份 `(dag, 失败位置)`，
    /// 只换实现，后继的存亡就不同。
    #[test]
    fn failure_pruning_differs_per_semantics() {
        // 默认（AllOf）：任一前驱失败 ⇒ 合流不可达，被取消。
        let (dag, mut all_of) = diamond();
        all_of.fail_task(&dag, &TaskId::from("b".to_string()), "boom".into(), None);
        assert_eq!(phase(&all_of, "join"), Phase::Cancelled);

        // AnyOf：还有两个前驱可能成功 ⇒ 合流留着。
        let (dag, mut any_of) = diamond();
        any_of.attach_graph_semantics(Some(Arc::new(AnyOfSemantics)));
        any_of.fail_task(&dag, &TaskId::from("b".to_string()), "boom".into(), None);
        assert_eq!(phase(&any_of, "join"), Phase::Pending);

        // Quorum(2)：三个前驱里还剩两个活的 ⇒ 配额仍可兑现。
        let (dag, mut quorum) = diamond();
        quorum.attach_graph_semantics(Some(Arc::new(QuorumSemantics::new(2))));
        quorum.fail_task(&dag, &TaskId::from("b".to_string()), "boom".into(), None);
        assert_eq!(phase(&quorum, "join"), Phase::Pending);

        // 同一实现、再失败一个 ⇒ 只剩一个活前驱，配额凑不齐 ⇒ 剪掉。
        quorum.fail_task(&dag, &TaskId::from("c".to_string()), "boom".into(), None);
        assert_eq!(phase(&quorum, "join"), Phase::Cancelled);
    }

    /// 终态聚合：`AnyOf` 吸收被放弃的竞争分支，`AllOf` 不吸收。
    #[test]
    fn terminal_outcome_differs_per_semantics() {
        let (_, mut any_of) = diamond();
        any_of.attach_graph_semantics(Some(Arc::new(AnyOfSemantics)));
        // a 成功、b 失败、join 被主动取消、c 成功。
        any_of.mark_task_completed(&TaskId::from("a".to_string()), b"r".to_vec(), None);
        any_of.fail_task(
            &Dag::new(),
            &TaskId::from("b".to_string()),
            "boom".into(),
            None,
        );
        any_of.cancel_task(&TaskId::from("join".to_string()));
        any_of.mark_task_completed(&TaskId::from("c".to_string()), b"r".to_vec(), None);
        assert_eq!(any_of.state, Phase::Completed, "AnyOf 吸收了放弃的分支");

        let (_, mut all_of) = diamond();
        all_of.mark_task_completed(&TaskId::from("a".to_string()), b"r".to_vec(), None);
        all_of.fail_task(
            &Dag::new(),
            &TaskId::from("b".to_string()),
            "boom".into(),
            None,
        );
        all_of.cancel_task(&TaskId::from("join".to_string()));
        all_of.mark_task_completed(&TaskId::from("c".to_string()), b"r".to_vec(), None);
        assert_eq!(all_of.state, Phase::Failed, "默认语义里失败压过完成");
    }

    #[test]
    fn reserved_names_cannot_be_registered() {
        let mut registry = GraphSemanticsRegistry::new();
        for name in ["all_of", "any_of", "quorum", ""] {
            assert!(
                registry.register(name, Arc::new(AllOfSemantics)).is_err(),
                "{name}"
            );
        }
        assert!(registry
            .register("custom", Arc::new(AllOfSemantics))
            .is_ok());
        assert!(registry
            .register("custom", Arc::new(AllOfSemantics))
            .is_err());
        assert!(registry
            .resolve(&GraphSemanticsSpec::Named("custom".into()))
            .is_some());
        assert!(registry
            .resolve(&GraphSemanticsSpec::Named("missing".into()))
            .is_none());
    }
}
