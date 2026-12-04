//! State 持久化层 — Rust 核心四盒之一。
//!
//! State 统一封装 EventLog + Snapshot。
//! 本模块是 Actant 唯一的持久化入口，包含：
//! - `Store`: 对外公开的异步 LMDB/Heed 键值存储
//! - `LmdbStore`: 底层同步 LMDB 原语（crate 内部使用）
//! - `HybridLogicalClock`: 混合逻辑时钟
//! - `EventLog`: 按 topic 分区的事件溯源抽象

pub mod log;

pub use crate::common::{HlcTimestamp, HybridLogicalClock};

use std::fs;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use heed::types::{Bytes, Str};
use heed::{Database, Env, EnvOpenOptions};

use crate::common::{ActantError, Result, StoreConfig};
use crate::runtime::layout::LMDB_DATA_FILE;

pub(crate) struct LmdbStore {
    env: Arc<Env>,
    default_db: Database<Str, Bytes>,
    /// 打开时配置的 mmap 上限，仅用于错误信息与容量告警。
    map_size: usize,
}

/// store 格式版本 meta key。独立于任何业务键前缀（`orch:` / `event:` /
/// `ckpt:` 等），仅由打开路径读写。
const STORE_FMT_VERSION_KEY: &str = "meta:fmt_version";
/// 当前 store 持久化格式版本。破坏性布局变更（如 rkyv 结构体字段增删）时递增。
const STORE_FMT_VERSION: u64 = 2;

/// LMDB 读事务槽位上限。
///
/// 与 Tokio blocking 池的默认上限（512）对齐：每个并发读事务占一个
/// reader 槽位，默认 126 在突发并发读下会触发 `MDB_READERS_FULL`。
const MAX_READERS: u32 = 512;

/// map_size 使用率告警阈值。
const MAP_USAGE_WARN_RATIO: f64 = 0.75;

/// LMDB 默认最大键长（字节）。heed 未启用 `longer-keys` feature。
///
/// `pub(crate)` 供 `dag.rs` 的 `MAX_TASK_ID_LEN` 预算推导引用：键长校验的
/// 执行点在 [`validate_key`]，但标识符的预算必须在入图边界就完成。
pub(crate) const MAX_KEY_BYTES: usize = 511;

/// 将 heed 错误映射为语义化 [`ActantError`]。
///
/// `MapFull` / `ReadersFull` 是长期运行最可能遇到的容量错误，直接透传
/// 会让运维看到裸 LMDB 错误而无法判断处置方式，故显式转换为带建议的
/// `Storage` 错误。
fn map_storage_error(err: heed::Error, map_size: usize) -> ActantError {
    match err {
        heed::Error::Mdb(heed::MdbError::MapFull) => {
            crate::metrics::record_store_capacity_error();
            ActantError::Storage(format!(
                "LMDB map is full (map_size = {map_size} bytes); \
                 raise store.map_size and restart the node"
            ))
        }
        heed::Error::Mdb(heed::MdbError::ReadersFull) => {
            crate::metrics::record_store_capacity_error();
            ActantError::Storage(
                "LMDB reader slots are exhausted; reduce concurrent reads or clear stale readers"
                    .into(),
            )
        }
        // 其余 LMDB 错误（IO / 损坏 / 参数类）：kind 归 `storage`，与容量
        // 错误同落 Python `StorageError`；原始错误文本保留在消息里。
        other => ActantError::Storage(format!("LMDB error: {other}")),
    }
}

/// 读取一次容量快照。统计失败由调用方决定是否降级处理。
fn read_storage_stats(env: &Env, db: &Database<Str, Bytes>) -> Result<StorageStats> {
    let info = env.info();
    let stat = env.stat();
    let used_bytes = env
        .non_free_pages_size()
        .map_err(|e| map_storage_error(e, info.map_size))?;
    // 页号 0 基：实际文件占用是「最后一页号 + 1」页，少算一页会让
    // utilization 与告警阈值系统性低估。
    let file_bytes =
        (info.last_page_number.saturating_add(1) as u64).saturating_mul(stat.page_size as u64);
    let rtxn = env
        .read_txn()
        .map_err(|e| map_storage_error(e, info.map_size))?;
    let db_entries = db
        .stat(&rtxn)
        .map_err(|e| map_storage_error(e, info.map_size))?
        .entries;
    Ok(StorageStats {
        map_size: info.map_size as u64,
        used_bytes,
        file_bytes,
        entries: db_entries,
        readers: info.number_of_readers,
        max_readers: info.maximum_number_of_readers,
    })
}

fn record_storage_metrics(stats: &StorageStats) {
    crate::metrics::set_store_stats(
        stats.map_size,
        stats.used_bytes,
        stats.file_bytes,
        stats.readers as u64,
        stats.max_readers as u64,
    );
}

/// 在进入 LMDB 前校验 key 长度，避免底层返回难以理解的 `BadValSize`。
fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() {
        return Err(ActantError::Storage("store key must not be empty".into()));
    }
    if key.len() > MAX_KEY_BYTES {
        return Err(ActantError::Storage(format!(
            "store key is {} bytes, exceeding LMDB's {MAX_KEY_BYTES}-byte limit",
            key.len()
        )));
    }
    Ok(())
}

/// 计算按键序紧邻前缀之后的最小字符串。
///
/// 将所有以 `prefix` 开头的键都小于该上界：从末尾向前找到第一个
/// 小于 `0xFF` 的字节并加一，丢弃其后的字节。前缀全是 `0xFF`
/// 或加一后不是合法 UTF-8 时返回 `None`，调用方退回线性扫描。
fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut bytes = prefix.as_bytes().to_vec();
    while let Some(last) = bytes.pop() {
        if last < u8::MAX {
            bytes.push(last + 1);
            return String::from_utf8(bytes).ok();
        }
    }
    None
}

/// 校验（或首次创建时写入）store 格式版本 meta 条目。
///
/// - 无 meta 条目且 store 为空 → 首次创建，写入当前版本；
/// - 无 meta 条目但 store 已有数据 → 拒绝启动。0.x 不承诺向后兼容，也没有
///   迁移路径：把未知布局当作当前版本读，只会在恢复期以「workflow 被当作
///   corrupt 整体清除」的形式丢数据，且现场已被删掉；
/// - 条目与当前版本匹配 → 放行；
/// - 条目存在但不匹配 → 返回语义化 [`ActantError::Storage`]，拒绝启动。
fn ensure_fmt_version(db: &Database<Str, Bytes>, env: &Env) -> Result<()> {
    let expected = STORE_FMT_VERSION.to_le_bytes();
    let current = {
        let rtxn = env
            .read_txn()
            .map_err(|e| map_storage_error(e, env.info().map_size))?;
        db.get(&rtxn, STORE_FMT_VERSION_KEY)
            .map_err(|e| map_storage_error(e, env.info().map_size))?
            .map(|b| b.to_vec())
    };
    match current {
        None => {
            let existing_entries = {
                let rtxn = env
                    .read_txn()
                    .map_err(|e| map_storage_error(e, env.info().map_size))?;
                db.stat(&rtxn)
                    .map_err(|e| map_storage_error(e, env.info().map_size))?
                    .entries
            };
            if existing_entries > 0 {
                return Err(ActantError::Storage(format!(
                    "store at this path has {existing_entries} entries but no format \
                     version meta: it was written by a build that predates format \
                     versioning (or by a different tool). This build requires v{STORE_FMT_VERSION} \
                     and has no migration path; use a fresh data directory"
                )));
            }
            let mut wtxn = env
                .write_txn()
                .map_err(|e| map_storage_error(e, env.info().map_size))?;
            db.put(&mut wtxn, STORE_FMT_VERSION_KEY, &expected)
                .map_err(|e| map_storage_error(e, env.info().map_size))?;
            wtxn.commit()
                .map_err(|e| map_storage_error(e, env.info().map_size))?;
        }
        Some(bytes) if bytes == expected => {}
        Some(bytes) => {
            let found = match <[u8; 8]>::try_from(bytes.as_slice()) {
                Ok(raw) => u64::from_le_bytes(raw),
                Err(_) => 0,
            };
            return Err(ActantError::Storage(format!(
                "store format version mismatch: data was written by format v{found}, \
                 but this build requires v{STORE_FMT_VERSION}; refusing to open a \
                 store written by an incompatible version"
            )));
        }
    }
    Ok(())
}

impl LmdbStore {
    /// 默认配置打开（测试便捷入口；生产路径一律经 [`Self::open_with_config`]）。
    #[cfg(test)]
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_config(path, &StoreConfig::default())
    }

    pub fn open_with_config(path: &Path, config: &StoreConfig) -> Result<Self> {
        fs_err::create_dir_all(path)?;

        // 显式收紧目录权限至 0o700：仅属主可访问。
        // 持久化目录内含 LMDB 数据文件（actor 状态、检查点、WAL 偏移、工作流状态），
        // 默认 0o755 会让同机其他用户遍历目录并通过 LMDB mmap 读取敏感状态。
        // 在 Unix 上 set_permissions 覆盖 umask；非 Unix 平台（Windows）权限模型
        // 不同，跳过——Windows 上 LMDB 文件 ACL 继承自父目录的默认 DACL。
        restrict_dir_permissions(path)?;

        // 不要使用 NO_LOCK — LMDB 内置的读写锁可防止多进程打开同一 data_dir 时的静默数据损坏。
        // 若另一进程持有锁，LMDB 将在打开时返回错误。
        //
        // SAFETY: `EnvOpenOptions::open` 内部调用 LMDB 的 `mdb_env_open` FFI,
        // 该函数要求 `path` 指向由兼容文件系统支持的目录。此处已通过
        // `fs_err::create_dir_all(path)` 确保目录存在；macOS/Linux/Windows 的
        // 本地文件系统均满足 LMDB 的 mmap 兼容性要求。`config.map_size` 与
        // `config.max_dbs` 均为来自已验证 `ActantConfig` 的有限正值，不触发
        // LMDB 的整数溢出路径。LMDB 自身的内部锁保证多线程安全访问 env 句柄。
        //
        // `NoSync` 设置 `MDB_NOSYNC`（跳过全部 fsync）；`NoMetaSync` 设置
        // `MDB_NOMETASYNC`（数据页仍 fsync，仅 meta 页异步刷盘）。两者都是
        // LMDB 官方支持的运行时配置，不影响 mmap 内存布局或多线程安全性，
        // 仅改变持久性语义（丢失窗口为 OS 崩溃/断电级别，进程崩溃不丢）。
        let env = unsafe {
            let mut opts = EnvOpenOptions::new();
            opts.max_dbs(config.max_dbs)
                .map_size(config.map_size)
                .max_readers(MAX_READERS);
            match config.sync_mode {
                crate::common::SyncMode::Sync => {}
                crate::common::SyncMode::NoMetaSync => {
                    opts.flags(heed::EnvFlags::NO_META_SYNC);
                }
                crate::common::SyncMode::NoSync => {
                    opts.flags(heed::EnvFlags::NO_SYNC);
                }
            }
            opts.open(path)
                .map_err(|e| map_storage_error(e, config.map_size))?
        };

        // 清理上次进程异常退出遗留的 reader 槽位，避免其被长期占用后
        // 触发 MDB_READERS_FULL。失败仅告警：reader 表清理不是打开的必要条件。
        match env.clear_stale_readers() {
            Ok(0) => {}
            Ok(cleared) => {
                tracing::warn!(
                    cleared,
                    "cleared stale LMDB reader slots left by a previous process"
                );
            }
            Err(e) => {
                tracing::warn!(error = %e, "failed to clear stale LMDB readers");
            }
        }

        let mut wtxn = env
            .write_txn()
            .map_err(|e| map_storage_error(e, config.map_size))?;
        let default_db = env
            .create_database(&mut wtxn, Some("default"))
            .map_err(|e| map_storage_error(e, config.map_size))?;
        wtxn.commit()
            .map_err(|e| map_storage_error(e, config.map_size))?;

        // 打开时校验（或首次创建时写入）store 格式版本，不匹配即拒绝启动。
        ensure_fmt_version(&default_db, &env)?;

        // LMDB 在 env.open 时以默认模式（受 umask 影响）创建 data.mdb / lock.mdb。
        // 此处显式收紧至 0o600，防止同机其他用户读取 actor 状态 / 检查点等敏感数据。
        // 仅对已存在的文件操作——若 LMDB 使用了非默认文件名（未来扩展），跳过。
        restrict_file_permissions(&path.join(LMDB_DATA_FILE))?;
        restrict_file_permissions(&path.join("lock.mdb"))?;

        // 容量水位：last_page_number 是已使用的最高页号，乘以页大小即
        // 当前数据文件实际占用的上限。LMDB 写满后只会返回 MapFull，
        // 提前告警给运维留出停机扩容窗口。
        match read_storage_stats(&env, &default_db) {
            Ok(stats) => {
                tracing::info!(
                    path = ?path,
                    map_size = stats.map_size,
                    used_bytes = stats.used_bytes,
                    file_bytes = stats.file_bytes,
                    util = stats.utilization(),
                    readers = stats.readers,
                    max_readers = stats.max_readers,
                    entries = stats.entries,
                    sync_mode = ?config.sync_mode,
                    "Store opened with process-level locking enabled"
                );
                record_storage_metrics(&stats);
                if stats.utilization() >= MAP_USAGE_WARN_RATIO {
                    tracing::warn!(
                        path = ?path,
                        map_size = stats.map_size,
                        file_bytes = stats.file_bytes,
                        util = stats.utilization(),
                        "LMDB map usage is above the warning threshold; \
                         raise store.map_size before writes start failing"
                    );
                }
            }
            Err(e) => {
                // 统计失败不阻止打开：容量数据只是运维辅助信息。
                tracing::warn!(path = ?path, error = %e, "failed to read store capacity stats");
            }
        }

        Ok(Self {
            env: Arc::new(env),
            default_db,
            map_size: config.map_size,
        })
    }

    /// 将 heed 错误转换为带容量处置建议的 [`ActantError`]。
    fn storage_error(&self, err: heed::Error) -> ActantError {
        map_storage_error(err, self.map_size)
    }

    #[tracing::instrument(level = "trace", skip(self, value), fields(len = value.len()))]
    pub fn put(&self, key: &str, value: &[u8]) -> Result<()> {
        validate_key(key)?;
        let mut wtxn = self.env.write_txn().map_err(|e| self.storage_error(e))?;
        self.default_db
            .put(&mut wtxn, key, value)
            .map_err(|e| self.storage_error(e))?;
        wtxn.commit().map_err(|e| self.storage_error(e))?;
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip(self))]
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        validate_key(key)?;
        let rtxn = self.env.read_txn().map_err(|e| self.storage_error(e))?;
        let result = self
            .default_db
            .get(&rtxn, key)
            .map_err(|e| self.storage_error(e))?;
        Ok(result.map(|b| b.to_vec()))
    }

    #[tracing::instrument(level = "trace", skip(self))]
    pub fn delete(&self, key: &str) -> Result<bool> {
        validate_key(key)?;
        let mut wtxn = self.env.write_txn().map_err(|e| self.storage_error(e))?;
        let existed = self
            .default_db
            .delete(&mut wtxn, key)
            .map_err(|e| self.storage_error(e))?;
        wtxn.commit().map_err(|e| self.storage_error(e))?;
        Ok(existed)
    }

    /// 批量写入的唯一实现：校验与写事务只在这里维护一次。
    ///
    /// 键校验在写事务内完成；校验失败时事务未提交，等价于“整批拒绝”。
    fn put_batch_raw<'a>(
        &self,
        entries: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    ) -> Result<()> {
        let mut wtxn = self.env.write_txn().map_err(|e| self.storage_error(e))?;
        for (key, value) in entries {
            validate_key(key)?;
            self.default_db
                .put(&mut wtxn, key, value)
                .map_err(|e| self.storage_error(e))?;
        }
        wtxn.commit().map_err(|e| self.storage_error(e))?;
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip(self, entries), fields(count = entries.len()))]
    pub fn put_batch(&self, entries: &[(String, Vec<u8>)]) -> Result<()> {
        self.put_batch_raw(
            entries
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_slice())),
        )
    }

    /// 批量删除：所有键在同一写事务提交。
    ///
    /// 终态清理与淘汰会一次删除数十个键（结果分槽随完成任务数增长），逐 key
    /// 提交在 `SyncMode::Sync` 下等价于同等数量的 fsync。清理路径不依赖单键
    /// 是否存在，故不返回删除结果。
    #[tracing::instrument(level = "trace", skip(self, keys), fields(count = keys.len()))]
    pub fn delete_batch(&self, keys: &[String]) -> Result<()> {
        for key in keys {
            validate_key(key)?;
        }
        if keys.is_empty() {
            return Ok(());
        }
        let mut wtxn = self.env.write_txn().map_err(|e| self.storage_error(e))?;
        for key in keys {
            self.default_db
                .delete(&mut wtxn, key.as_str())
                .map_err(|e| self.storage_error(e))?;
        }
        wtxn.commit().map_err(|e| self.storage_error(e))?;
        Ok(())
    }

    /// 批量写入共享字节：值由 `Arc` 持有，写入时只借切片，不再复制一份。
    ///
    /// 调用方（快照 flush / 终态落盘 / 接管恢复）的结果字节本就以 `Arc`
    /// 共享，用本方法可省掉「`Arc` → 临时 `Vec`」的一次全量拷贝。
    #[tracing::instrument(level = "trace", skip(self, entries), fields(count = entries.len()))]
    pub fn put_batch_shared(&self, entries: &[(String, Arc<Vec<u8>>)]) -> Result<()> {
        self.put_batch_raw(
            entries
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_slice())),
        )
    }

    pub fn scan_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let rtxn = self.env.read_txn().map_err(|e| self.storage_error(e))?;
        let mut results = Vec::new();
        let iter = self
            .default_db
            .prefix_iter(&rtxn, prefix)
            .map_err(|e| self.storage_error(e))?;
        for item in iter {
            let (key, value) = item.map_err(|e| self.storage_error(e))?;
            results.push((key.to_string(), value.to_vec()));
        }
        Ok(results)
    }

    /// keys-only 前缀扫描：只取键名，不读值。
    ///
    /// 删除路径（`delete_all_workflow_keys` / `delete_task_result_keys`）用
    /// 它收集待删键：结果分槽的值可达 MB 级/条，keys-only 避免为取键名把
    /// 全部值拷入内存。
    pub fn scan_prefix_keys(&self, prefix: &str) -> Result<Vec<String>> {
        self.collect_prefix_keys(prefix, None, usize::MAX)
    }

    /// keys-only 分页扫描：从 `start_after` 之后继续，单次读事务最多 `limit` 条。
    ///
    /// 事件计数与历史裁剪只需要键序；值可能是 MB 级事件载荷，分页 + 不读值
    /// 避免把整段前缀的载荷搬进内存。
    pub(crate) fn scan_prefix_keys_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        self.collect_prefix_keys(prefix, start_after, limit)
    }

    /// [`Self::scan_prefix_keys`] / [`Self::scan_prefix_keys_page`] 的唯一实现。
    ///
    /// `limit == usize::MAX` 表示单事务扫描全量（调用方无需分页重试）。
    fn collect_prefix_keys(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rtxn = self.env.read_txn().map_err(|e| self.storage_error(e))?;
        let start = match start_after {
            Some(key) => Bound::Excluded(key),
            None => Bound::Included(prefix),
        };
        let upper = prefix_upper_bound(prefix);
        let end = match upper.as_deref() {
            Some(upper) => Bound::Excluded(upper),
            None => Bound::Unbounded,
        };

        let mut results = Vec::with_capacity(limit.min(256));
        for item in self
            .default_db
            .range(&rtxn, &(start, end))
            .map_err(|e| self.storage_error(e))?
        {
            let (key, _value) = item.map_err(|e| self.storage_error(e))?;
            if !key.starts_with(prefix) {
                // 上界无法构造时（前缀全为 0xFF）退化为无界扫描：
                // 键有序，一旦越过前缀区间即可停止。
                if upper.is_none() && key > prefix {
                    break;
                }
                continue;
            }
            results.push(key.to_string());
            if results.len() >= limit {
                break;
            }
        }
        Ok(results)
    }

    /// 分页扫描前缀：最多返回 `limit` 条，从 `start_after` 之后继续。
    ///
    /// 与 [`Self::scan_prefix`] 的区别是一次读事务只覆盖一页，调用方
    /// 循环读取即可避免长读事务与全量内存物化。
    pub fn scan_prefix_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rtxn = self.env.read_txn().map_err(|e| self.storage_error(e))?;
        let start = match start_after {
            Some(key) => Bound::Excluded(key),
            None => Bound::Included(prefix),
        };
        let upper = prefix_upper_bound(prefix);
        let end = match upper.as_deref() {
            Some(upper) => Bound::Excluded(upper),
            None => Bound::Unbounded,
        };

        let mut results = Vec::with_capacity(limit.min(256));
        for item in self
            .default_db
            .range(&rtxn, &(start, end))
            .map_err(|e| self.storage_error(e))?
        {
            let (key, value) = item.map_err(|e| self.storage_error(e))?;
            if !key.starts_with(prefix) {
                // 上界无法构造时（前缀全为 0xFF）退化为无界扫描：
                // 键有序，一旦越过前缀区间即可停止。
                if upper.is_none() && key > prefix {
                    break;
                }
                continue;
            }
            results.push((key.to_string(), value.to_vec()));
            if results.len() >= limit {
                break;
            }
        }
        Ok(results)
    }

    /// 仅返回按键序匹配前缀的最后一条记录。
    ///
    /// 通过前缀上界 + 反向 range 直接定位最后一条，避免遍历整段前缀。
    pub fn scan_prefix_last(&self, prefix: &str) -> Result<Option<(String, Vec<u8>)>> {
        let rtxn = self.env.read_txn().map_err(|e| self.storage_error(e))?;
        if let Some(upper) = prefix_upper_bound(prefix) {
            let bounds = (Bound::Included(prefix), Bound::Excluded(upper.as_str()));
            let mut iter = self
                .default_db
                .rev_range(&rtxn, &bounds)
                .map_err(|e| self.storage_error(e))?;
            return match iter.next() {
                Some(item) => {
                    let (key, value) = item.map_err(|e| self.storage_error(e))?;
                    Ok(Some((key.to_string(), value.to_vec())))
                }
                None => Ok(None),
            };
        }

        // 无法构造上界的极端前缀（全部字节为 0xFF）：回退到前向遍历。
        let iter = self
            .default_db
            .prefix_iter(&rtxn, prefix)
            .map_err(|e| self.storage_error(e))?;
        let mut last = None;
        for item in iter {
            let (key, value) = item.map_err(|e| self.storage_error(e))?;
            last = Some((key.to_string(), value.to_vec()));
        }
        Ok(last)
    }

    /// 在单个写事务内删除闭区间 `[start, end_inclusive]` 的所有键。
    ///
    /// 用于事件日志裁剪：逐 key 删除会为每条记录触发一次事务与 fsync，
    /// 批量区间删除只提交一次。
    pub fn delete_range(&self, start: &str, end_inclusive: &str) -> Result<usize> {
        let mut wtxn = self.env.write_txn().map_err(|e| self.storage_error(e))?;
        let bounds = (Bound::Included(start), Bound::Included(end_inclusive));
        let removed = self
            .default_db
            .delete_range(&mut wtxn, &bounds)
            .map_err(|e| self.storage_error(e))?;
        wtxn.commit().map_err(|e| self.storage_error(e))?;
        Ok(removed)
    }

    /// 当前存储容量与使用情况快照。
    ///
    /// `used_bytes` 是不含空闲页的实际数据占用；`file_bytes` 是数据文件
    /// 高水位（含尚可复用的空闲页）。容量判断应使用 `file_bytes / map_size`，
    /// 因为 LMDB 写满取决于高水位而非逻辑数据量。
    pub fn storage_stats(&self) -> Result<StorageStats> {
        let stats = read_storage_stats(&self.env, &self.default_db)?;
        record_storage_metrics(&stats);
        if stats.utilization() >= MAP_USAGE_WARN_RATIO {
            tracing::warn!(
                map_size = stats.map_size,
                file_bytes = stats.file_bytes,
                util = stats.utilization(),
                "LMDB map usage is above the warning threshold; \
                 raise store.map_size before writes start failing"
            );
        }
        Ok(stats)
    }

    /// 在线热备份到指定文件。
    ///
    /// 启用 compaction：备份会重建 B-tree，顺带回收长期运行积累的空闲页。
    /// 返回备份文件字节数。
    pub fn backup_to(&self, path: &Path) -> Result<u64> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                ActantError::Storage(format!("failed to create backup directory: {e}"))
            })?;
        }
        let file = self
            .env
            .copy_to_path(path, heed::CompactionOption::Enabled)
            .map_err(|e| self.storage_error(e))?;
        let size = file
            .metadata()
            .map_err(|e| ActantError::Storage(format!("failed to stat backup file: {e}")))?
            .len();
        Ok(size)
    }
}

impl Clone for LmdbStore {
    fn clone(&self) -> Self {
        Self {
            env: self.env.clone(),
            default_db: self.default_db,
            map_size: self.map_size,
        }
    }
}

/// 存储容量与使用情况快照。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageStats {
    /// 配置的 mmap 上限（虚拟地址预留）。
    pub map_size: u64,
    /// 不含空闲页的实际数据占用。
    pub used_bytes: u64,
    /// 数据文件高水位（含可复用空闲页），写满判断以此为准。
    pub file_bytes: u64,
    pub entries: usize,
    pub readers: u32,
    pub max_readers: u32,
}

impl StorageStats {
    /// 数据文件高水位占 mmap 上限的比例。
    pub fn utilization(&self) -> f64 {
        if self.map_size == 0 {
            0.0
        } else {
            self.file_bytes as f64 / self.map_size as f64
        }
    }
}

/// 异步 LMDB 键值存储。所有 IO 操作都委托给 `tokio::task::spawn_blocking`，
/// 避免在 Tokio 工作线程上执行同步 mmap/磁盘 IO。
#[derive(Clone)]
pub struct Store {
    inner: LmdbStore,
}

impl Store {
    pub(crate) fn new(inner: LmdbStore) -> Self {
        Self { inner }
    }

    /// 异步打开给定路径的 LMDB 存储（默认配置）。
    ///
    /// 仅测试便捷入口；生产路径一律经 [`Self::open_with_config`] 显式给配置。
    #[cfg(test)]
    pub async fn open(path: &Path) -> Result<Self> {
        let path = path.to_path_buf();
        let store = tokio::task::spawn_blocking(move || LmdbStore::open(&path))
            .await
            .map_err(|e| ActantError::Storage(format!("store open task panicked: {e}")))??;
        Ok(Self::new(store))
    }

    /// 使用自定义配置异步打开 LMDB 存储。
    ///
    /// `config.sync_mode` 由 `LmdbStore::open_with_config` 消费：
    /// - `Sync`：每次 `put` / `delete` 独立事务 + fsync（默认）。
    /// - `NoSync`：LMDB 以 `MDB_NOSYNC` 打开，commit 不 fsync。
    pub async fn open_with_config(path: &Path, config: StoreConfig) -> Result<Self> {
        let path = path.to_path_buf();
        let store =
            tokio::task::spawn_blocking(move || LmdbStore::open_with_config(&path, &config))
                .await
                .map_err(|e| ActantError::Storage(format!("store open task panicked: {e}")))??;
        Ok(Self::new(store))
    }

    /// 异步写入单个 key-value。
    ///
    /// # 同步模式行为
    ///
    /// - [`crate::common::SyncMode::Sync`]：独占写事务 + commit + fsync（~2.9ms）。
    /// - [`crate::common::SyncMode::NoSync`]：独占写事务 + commit（无 fsync，~50µs）。
    ///
    /// 批量写入场景应使用 [`Store::put_batch`]，后者始终单事务批量提交。
    pub async fn put(&self, key: &str, value: &[u8]) -> Result<()> {
        // 与同步路径同口径：非法键先拒绝，调用方无需等到事务提交才发现。
        validate_key(key)?;
        let store = self.inner.clone();
        let key = key.to_string();
        let value = value.to_vec();
        tokio::task::spawn_blocking(move || store.put(&key, &value))
            .await
            .map_err(|e| ActantError::Storage(format!("store put task panicked: {e}")))?
    }

    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let store = self.inner.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || store.get(&key))
            .await
            .map_err(|e| ActantError::Storage(format!("store get task panicked: {e}")))?
    }

    /// 异步删除单个 key。
    pub async fn delete(&self, key: &str) -> Result<()> {
        validate_key(key)?;
        let store = self.inner.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || store.delete(&key).map(|_| ()))
            .await
            .map_err(|e| ActantError::Storage(format!("store delete task panicked: {e}")))?
    }

    /// 批量删除（单事务直接提交）。
    pub async fn delete_batch(&self, keys: &[String]) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let store = self.inner.clone();
        let keys: Vec<String> = keys.to_vec();
        tokio::task::spawn_blocking(move || store.delete_batch(&keys))
            .await
            .map_err(|e| ActantError::Storage(format!("store delete_batch task panicked: {e}")))?
    }

    pub async fn put_batch(&self, entries: &[(String, Vec<u8>)]) -> Result<()> {
        // 批量写入通常对应关键持久化点（如 workflow submit），
        // 单事务 + fsync（除非 NoSync）。
        let store = self.inner.clone();
        let entries: Vec<(String, Vec<u8>)> = entries
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        tokio::task::spawn_blocking(move || store.put_batch(&entries))
            .await
            .map_err(|e| ActantError::Storage(format!("store put_batch task panicked: {e}")))?
    }

    /// 批量写入共享字节（值以 `Arc` 持有，只在写入线程内借切片）。
    ///
    /// 与 [`Self::put_batch`] 同为单事务直接提交；区别是不把每个值再复制成
    /// 一个 `Vec` 搬进阻塞线程——快照里的结果字节本就是 `Arc`。
    pub async fn put_batch_shared(&self, entries: &[(String, Arc<Vec<u8>>)]) -> Result<()> {
        let store = self.inner.clone();
        let entries: Vec<(String, Arc<Vec<u8>>)> = entries
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        tokio::task::spawn_blocking(move || store.put_batch_shared(&entries))
            .await
            .map_err(|e| {
                ActantError::Storage(format!("store put_batch_shared task panicked: {e}"))
            })?
    }

    pub async fn scan_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let store = self.inner.clone();
        let prefix = prefix.to_string();
        tokio::task::spawn_blocking(move || store.scan_prefix(&prefix))
            .await
            .map_err(|e| ActantError::Storage(format!("store scan_prefix task panicked: {e}")))?
    }

    /// keys-only 前缀扫描（异步包装，见内层 [`Self::scan_prefix_keys`]）。
    pub async fn scan_prefix_keys(&self, prefix: &str) -> Result<Vec<String>> {
        let store = self.inner.clone();
        let prefix = prefix.to_string();
        tokio::task::spawn_blocking(move || store.scan_prefix_keys(&prefix))
            .await
            .map_err(|e| {
                ActantError::Storage(format!("store scan_prefix_keys task panicked: {e}"))
            })?
    }

    /// keys-only 分页扫描（异步包装，见内层 [`Store::scan_prefix_keys_page`]）。
    pub(crate) async fn scan_prefix_keys_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        let store = self.inner.clone();
        let prefix = prefix.to_string();
        let start_after = start_after.map(str::to_string);
        tokio::task::spawn_blocking(move || {
            store.scan_prefix_keys_page(&prefix, start_after.as_deref(), limit)
        })
        .await
        .map_err(|e| {
            ActantError::Storage(format!("store scan_prefix_keys_page task panicked: {e}"))
        })?
    }

    pub async fn scan_prefix_last(&self, prefix: &str) -> Result<Option<(String, Vec<u8>)>> {
        let store = self.inner.clone();
        let prefix = prefix.to_string();
        tokio::task::spawn_blocking(move || store.scan_prefix_last(&prefix))
            .await
            .map_err(|e| {
                ActantError::Storage(format!("store scan_prefix_last task panicked: {e}"))
            })?
    }

    /// 分页读取前缀匹配的键值，最多 `limit` 条，从 `start_after` 之后继续。
    pub async fn scan_prefix_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let store = self.inner.clone();
        let prefix = prefix.to_string();
        let start_after = start_after.map(str::to_string);
        tokio::task::spawn_blocking(move || {
            store.scan_prefix_page(&prefix, start_after.as_deref(), limit)
        })
        .await
        .map_err(|e| ActantError::Storage(format!("store scan_prefix_page task panicked: {e}")))?
    }

    /// 在单个写事务内删除闭区间 `[start, end_inclusive]` 的所有键。
    ///
    /// 仅测试用（生产路径的区间删除走同步 `LmdbStore::delete_range`，见
    /// `log`），以 `cfg(test)` 收口避免暴露未接线的 API。
    #[cfg(test)]
    pub async fn delete_range(&self, start: &str, end_inclusive: &str) -> Result<usize> {
        let store = self.inner.clone();
        let start = start.to_string();
        let end_inclusive = end_inclusive.to_string();
        tokio::task::spawn_blocking(move || store.delete_range(&start, &end_inclusive))
            .await
            .map_err(|e| ActantError::Storage(format!("store delete_range task panicked: {e}")))?
    }

    /// 读取当前存储容量与使用情况，并刷新存储指标。
    ///
    /// 长期运行节点可周期性调用本方法刷新
    /// `actant.store.*` 指标；每次调用会打开一次短读事务。
    pub async fn storage_stats(&self) -> Result<StorageStats> {
        let store = self.inner.clone();
        tokio::task::spawn_blocking(move || store.storage_stats())
            .await
            .map_err(|e| ActantError::Storage(format!("store storage_stats task panicked: {e}")))?
    }

    /// 在线热备份到指定文件，返回备份文件字节数。
    ///
    /// 备份启用 compaction，会重建 B-tree 并回收长期运行积累的空闲页。
    /// 恢复时停止节点，用备份文件替换目标环境的 `data.mdb` 后重启。
    pub async fn backup_to(&self, path: impl AsRef<Path>) -> Result<u64> {
        let store = self.inner.clone();
        let path = path.as_ref().to_path_buf();
        tokio::task::spawn_blocking(move || store.backup_to(&path))
            .await
            .map_err(|e| ActantError::Storage(format!("store backup task panicked: {e}")))?
    }
}

#[cfg(unix)]
const FILE_MODE: u32 = 0o600;
#[cfg(unix)]
const DIR_MODE: u32 = 0o700;

/// 收紧目录权限至 0o700（仅属主可访问）。
///
/// 调用方负责确保目录已创建。失败仅记日志而非传播错误——权限收紧是
/// 加固措施，不应因权限设置失败（如只读文件系统、容器环境）阻止 Store 打开，
/// 后者会导致整个 Runtime 无法启动；用户应通过日志察觉权限异常。
#[cfg(unix)]
fn restrict_dir_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    match fs::set_permissions(path, fs::Permissions::from_mode(DIR_MODE)) {
        Ok(()) => Ok(()),
        Err(e) => {
            tracing::warn!(
                path = ?path,
                error = %e,
                "failed to restrict directory permissions to 0o700; \
                 persisted data may be accessible to other local users"
            );
            Ok(())
        }
    }
}

#[cfg(not(unix))]
fn restrict_dir_permissions(_path: &Path) -> Result<()> {
    Ok(())
}

/// 收紧文件权限至 0o600（仅属主可读写）。
///
/// 文件不存在时静默返回 Ok——调用方可能在不存在的文件路径上调用此函数
/// （如 LMDB 未使用默认文件名）。其他失败仅记日志，不阻止 Store 打开。
#[cfg(unix)]
fn restrict_file_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if !path.exists() {
        return Ok(());
    }
    match fs::set_permissions(path, fs::Permissions::from_mode(FILE_MODE)) {
        Ok(()) => Ok(()),
        Err(e) => {
            tracing::warn!(
                path = ?path,
                error = %e,
                "failed to restrict file permissions to 0o600; \
                 persisted data may be accessible to other local users"
            );
            Ok(())
        }
    }
}

#[cfg(not(unix))]
fn restrict_file_permissions(_path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/state.rs"]
mod tests;
