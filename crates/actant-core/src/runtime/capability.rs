//! 数据面 `Store` capability。
//!
//! Rust 核心只承载一个运行期解析的 capability：`Store`。Python 侧发起
//! `perform("Store", ...)` 且没有 Python handler 时，经 PyO3 落入
//! [`CapabilityRuntime::perform_store`]，直接读写本节点 LMDB。
//!
//! `ValueStore` / `TaskLifecycle` / `WorkflowLifecycle` 都是 Python 侧实现：
//! Rust 不持有它们的 handler、编解码器或 Actor。Rust 热路径（Worker /
//! Orchestrator）直接读写 LMDB，不经过本模块。

use parking_lot::RwLock;

use crate::common::ActantError;
use crate::runtime::state::LmdbStore;

/// `Store` capability 的请求。
#[derive(Debug, Clone)]
pub enum StoreReq {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Get {
        key: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    /// 单事务批量写入。用于把多条记录合并为一次 commit（一次 fsync），
    /// 避免逐条写入在高吞吐路径上产生写放大。
    PutBatch {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    },
}

/// `Store` capability 的 Rust 执行器。
///
/// 只持有一个构建期安装的 LMDB 句柄；运行期没有注册表查表、编解码或
/// Actor 邮箱往返。
#[derive(Default)]
pub struct CapabilityRuntime {
    store: RwLock<Option<LmdbStore>>,
}

impl CapabilityRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    /// 安装本节点 LMDB 句柄。构建期调用一次。
    pub(crate) fn install_store(&self, store: LmdbStore) {
        *self.store.write() = Some(store);
    }

    /// 执行一次 `Store` 请求。
    ///
    /// 返回 `Ok(None)` 表示 put/delete 成功，`Ok(Some(bytes))` 为 get 结果。
    /// 未安装 store（独立构造的测试用 runtime）时返回 [`ActantError::InvalidState`]。
    pub async fn perform_store(&self, req: StoreReq) -> Result<Option<Vec<u8>>, ActantError> {
        let store =
            self.store.read().clone().ok_or_else(|| {
                ActantError::InvalidState("Store capability is not installed".into())
            })?;
        // LMDB 事务是同步阻塞调用（`Sync` 模式下每次提交都 fsync）。直接在
        // async fn 里做会让一个 tokio worker 全程停在磁盘 IO 上，因此整体挪到
        // 阻塞线程池；用 `spawn_blocking` 而不是自建线程，才能复用池化的
        // 线程与取消语义。
        tokio::task::spawn_blocking(move || {
            // 键以严格 UTF-8 校验而非 lossy 改写：from_utf8_lossy 会把非法
            // 字节替换成 U+FFFD，写入与读取各自改写后落在被篡改的键上，
            // 造成静默数据错位；此处显式拒绝，由调用方修正键。
            let key = |bytes: &[u8]| -> Result<String, ActantError> {
                String::from_utf8(bytes.to_vec()).map_err(|_| {
                    ActantError::Config(format!(
                        "store key is not valid UTF-8 ({} bytes)",
                        bytes.len()
                    ))
                })
            };
            match req {
                StoreReq::Put { key: k, value } => {
                    let k = key(&k)?;
                    store.put(&k, &value).map(|_| None)
                }
                StoreReq::Get { key: k } => {
                    let k = key(&k)?;
                    store.get(&k)
                }
                StoreReq::Delete { key: k } => {
                    let k = key(&k)?;
                    store.delete(&k).map(|_| None)
                }
                StoreReq::PutBatch { entries } => {
                    let mut converted: Vec<(String, Vec<u8>)> = Vec::with_capacity(entries.len());
                    for (k, v) in entries {
                        converted.push((key(&k)?, v));
                    }
                    store.put_batch(&converted).map(|_| None)
                }
            }
        })
        .await
        // 阻塞任务 panic 说明 LMDB 封装层出错，按内部错误上抛而不是让
        // capability 调用悬挂。
        .map_err(|e| ActantError::Internal(format!("store handler task failed: {e}")))?
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/capability.rs"]
mod tests;
