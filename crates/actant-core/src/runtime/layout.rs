//! `data_dir` 与备份目录的文件名约定。
//!
//! 这些名字是 Rust 核心、PyO3 备份实现与 CLI 诊断共同依赖的持久化布局。
//! 集中定义后，新增/调整布局只需改这里，避免 Python CLI 与核心各自硬编码。

/// 主 Store 的 LMDB 环境目录（相对 `data_dir`）。
pub const STORE_DIR: &str = "store";
/// Orchestrator Store 的 LMDB 环境目录（相对 `data_dir`）。
pub const ORCHESTRATOR_DIR: &str = "orchestrator";
/// LMDB 数据文件名（位于 Store 环境目录内）。
pub const LMDB_DATA_FILE: &str = "data.mdb";
/// 节点身份密钥文件名（相对 `data_dir`）。
pub const IDENTITY_KEY_FILE: &str = "identity.key";
/// `backup_data_dir` 输出中的主 Store 备份文件名。
pub const BACKUP_STORE_FILE: &str = "store.mdb";
/// `backup_data_dir` 输出中的 Orchestrator Store 备份文件名。
pub const BACKUP_ORCHESTRATOR_FILE: &str = "orchestrator.mdb";
