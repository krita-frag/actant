//! # Actant Core（框架主体）
//!
//! Actor 运行时、DAG 编排状态机、数据面 `Store` 执行器、iroh 网络与持久化。
//! **不含任何 Python 语义**——载荷为不透明字节，PyO3 绑定位于 workspace
//! 门面 crate `actant` 的 `src/py` 模块。
//!
//! 模块职责表、嵌入路径与边界约束见 `docs/architecture/overview.md`；
//! 注入缝契约见 `docs/architecture/framework-contract.md`；验收示例见
//! `examples/rust_embed.rs`。

/// 共享类型层 re-export：框架用户经 `actant_core::common` 访问，
/// 模块路径（`common::model` / `common::wire` / ...）与单 crate 时期一致。
pub use actant_common::common;

pub mod metrics;
pub mod observability;
pub mod runtime;

/// 框架测试支撑：内存假件（MockTransport / MockScheduler 等）。
/// 仅在 `test-support` feature（或 crate 内测试）下编译。
///
/// 源文件必须留在 `src/` 下：发布包只带 `src/`，放在 `tests/` 里会让
/// 「第三方启用 `test-support` 后可直接调用契约测试」这条承诺在发布形态下
/// 编译失败。
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
