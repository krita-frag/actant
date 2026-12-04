//! Actant 统一运行时。
//!
//! 本模块是 Rust 核心的主入口，组织 Actor、State、Capability、Network 与
//! Workflow 五个子系统。对外通常只需要 [`Runtime`]；构造过程由
//! [`builder::RuntimeBuilder`] 负责，运行时持有关系由 [`context::Runtime`] 表达。
//!
//! ## 组件关系
//!
//! - [`actor`] 提供所有后台组件的执行容器。
//! - [`state`] 提供持久化与时间戳基础设施。
//! - [`capability`] 承载 Python 侧 `perform("Store", ...)` 的 Rust 数据面执行器。
//! - [`network`] 封装 iroh P2P 传输。
//! - [`blobs`] 提供内容寻址 blob 存取与流式传输原语。
//! - [`workflow`] 在上述基础上实现 DAG 编排、Worker 执行、调度与 failover。
//! - [`dispatcher`] 是 Worker 调用本地任务 handler 的最后一跳。
//! - [`pool`] 按任务放置声明把执行分发路由到多个本地执行池。
//! - [`events`] 提供任务结果 correctness 通道（`TaskResultFeed`）与观测 tap（`EventTap`）。

pub mod actor;
pub mod blobs;
pub mod builder;
pub mod capability;
pub mod context;
pub mod dispatcher;
pub mod events;
pub mod layout;
pub mod network;
pub mod pool;
pub mod quota;
pub mod state;
pub mod submission;
pub mod workflow;

pub use context::Runtime;
