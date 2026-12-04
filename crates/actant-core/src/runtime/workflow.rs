//! Workflow 编排：DAG 提交、执行与完成追踪。
//!
//! `Orchestrator` 协调工作流生命周期：提交 → 执行 → 完成 → 恢复 → 淘汰。
//!
//! 子模块职责见 `docs/architecture/overview.md`；恢复与淘汰语义见
//! `docs/architecture/recovery.md`。

pub mod actor;
pub mod dag;
pub mod failover;
pub mod gossip;
pub mod messaging;
pub mod orchestrator;
pub mod route;
pub mod scheduler;
pub mod semantics;
pub mod worker;

pub use actor::{
    gossip_methods, workflow_methods, DagGossipActor, TaskCompletionResponse, WorkflowActor,
    DAG_GOSSIP_ACTOR_TYPE, WORKFLOW_ACTOR_TYPE,
};
pub use dag::WorkflowExecution;
pub use dag::{
    Dag, DagEdge, DagNode, FailureStrategy, Phase, TaskState, Terminal, WaitCondition, WaitPoint,
    WaitPointState,
};
pub use failover::{FailoverManager, PeerInfo};
pub use gossip::DagGossip;
pub use semantics::{
    AllOfSemantics, GraphSemantics, GraphSemanticsRegistry, GraphSemanticsSpec, GraphView,
    TerminalSummary,
};
// 该 re-export 的唯一消费者是绑定层（`src/py/runtime.rs`）——core 内部
// （`orchestrator/execution.rs`）经 `super::types::*` 直接取用，不经过此处。
pub use orchestrator::types::AddNodeOutcome;
pub use orchestrator::FailureOutcome;
pub(crate) use orchestrator::Orchestrator;
pub use route::{
    DefaultRoutePolicy, LabelAffinityRoutePolicy, RouteCandidate, RouteContext, RouteDecision,
    RoutePolicy,
};
pub use scheduler::{
    settle_unconsumed, EnqueueFailure, Scheduler, TaskQueue, DEFAULT_MAX_QUEUED_TASKS,
};
pub use worker::{Worker, WorkerState};
