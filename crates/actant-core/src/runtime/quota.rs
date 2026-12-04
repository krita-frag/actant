//! 命名配额（分布式信号量）的本地准入器：多维 `needs` 资源申请的扣减点。
//!
//! 每个节点按配置声明若干**命名资源**的容量（如 `gpu: 2`），任务经
//! `Placement::claim` 申请若干键的若干单元（如 `{gpu: 1, license: 2}`）。
//! 执行前在同一把锁内先查后扣（all-or-nothing，不会部分扣减）；容量不足时
//! 任务延后重入队（归还时唤醒等待者，并保留固定间隔兜底），直到配置的
//! `starvation_timeout_ms` 耗尽才转 Failed。心跳广播每个键的**剩余**容量，
//! 路由侧据此避免把任务转发到已满节点。
//!
//! ## 语义边界
//!
//! - 核心只做「命名计数」，不解释键的业务含义（GPU、许可证、并发连接都只是
//!   字符串键）；CPU/mem 等连续量的多维资源准入不在核心，属第 3 层
//!   （见 `docs/architecture/framework-contract.md` 「语义中性通用原语」）。
//! - 准入是**本地硬约束 + 全局最终一致**：心跳视图可能过时，因此执行节点始终
//!   重新扣减；路由只是尽力避免无效转发。
//! - 守卫（[`QuotaGuard`]）在 `Drop` 时整表归还，覆盖成功/失败/取消/panic 路径；
//!   归还同时广播 [`QuotaTracker::wait_for_release`] 信号，唤醒延后的任务。
//! - `starvation_timeout_ms = 0` 表示不设上限（任务可持续等待配额）。

use std::collections::BTreeMap;

use parking_lot::Mutex;

/// 配额准入失败原因。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuotaAcquireError {
    /// 本节点未声明该配额（或容量为 0）。
    Unavailable(String),
    /// 该配额剩余容量为 0。
    Exhausted(String),
}

/// 本地命名配额计数器。
#[derive(Debug)]
pub struct QuotaTracker {
    /// 可运行时替换的容量表。运行中扩容/缩容由
    /// [`Self::set_capacities`] 整表覆盖，在用量按差值保留。
    capacities: Mutex<BTreeMap<String, u32>>,
    remaining: Mutex<BTreeMap<String, u32>>,
    /// 配额归还信号：容量耗尽而延后的任务据此提前唤醒，
    /// 而不是固定间隔轮询（容量为 1 时固定轮询会把吞吐压到 `1/delay`）。
    released: tokio::sync::Notify,
}

impl QuotaTracker {
    /// 按容量表构造；容量为 0 的键保留在容量表中，`try_acquire_claims`
    /// 对其恒报 `Exhausted`（不可用与耗尽是两类判定，见 `ClaimShortfall`）。
    pub fn new(capacities: BTreeMap<String, u32>) -> Self {
        Self {
            remaining: Mutex::new(capacities.clone()),
            capacities: Mutex::new(capacities),
            released: tokio::sync::Notify::new(),
        }
    }

    /// 等待任一配额单元归还。
    ///
    /// 与 [`Self::try_acquire_claims`] 配合使用：延后的任务在 `select!` 中同时等待
    /// 此信号与兜底超时，释放方无需知道有多少任务在等待。信号是广播语义
    /// （`notify_waiters`），不缓存许可；错过信号的等待者由兜底超时覆盖。
    pub async fn wait_for_release(&self) {
        self.released.notified().await;
    }

    /// 当前每个配额的剩余容量快照（用于心跳广播）。
    pub fn available_map(&self) -> BTreeMap<String, u32> {
        self.remaining.lock().clone()
    }

    /// 运行时整表替换配额容量。
    ///
    /// 已在用的单元按旧容量与旧剩余量之差保留：扩容立刻增加可用量，缩容
    /// 不会把在用量算成负值（新剩余量饱和到 0）。移除的键从剩余表中消失，
    /// 新增的键从满容量开始。完成后唤醒等待配额的任务。
    ///
    /// 已知边界：「移除 → 在途守卫仍持单元 → 重新加入」序列下，重新加入的
    /// 键按满容量恢复，在途单元不计入，最坏瞬时超出 ≤ 移除前的在用量；
    /// 归还侧 `.min(capacity)` 钳制保证最终一致。运行中动态缩容又扩容同一
    /// 配额且恰有在途任务的组合是罕见运维动作，为此引入在途旁表不值得，
    /// 以文档明示。
    ///
    /// 锁顺序固定为 `capacities` → `remaining`，与 `Self::release` 一致。
    pub fn set_capacities(&self, capacities: BTreeMap<String, u32>) {
        let mut caps = self.capacities.lock();
        let mut remaining = self.remaining.lock();
        let mut next = BTreeMap::new();
        for (key, capacity) in &capacities {
            let old_capacity = caps.get(key).copied().unwrap_or(0);
            let old_remaining = remaining.get(key).copied().unwrap_or(0);
            let in_use = old_capacity.saturating_sub(old_remaining);
            next.insert(key.clone(), capacity.saturating_sub(in_use));
        }
        *caps = capacities;
        *remaining = next;
        drop(remaining);
        drop(caps);
        self.released.notify_waiters();
    }

    /// 尝试按 `claims` 申请资源单元（键 → 数量）。
    ///
    /// 同一把 `remaining` 锁内先查后扣：任一键缺失或不足即整体失败并保持
    /// 计数不变（all-or-nothing）。空申请返回 `Ok(None)`。成功返回的守卫
    /// 在 `Drop` 时整表归还。
    pub fn try_acquire_claims(
        self: &std::sync::Arc<Self>,
        claims: &BTreeMap<String, u32>,
    ) -> Result<Option<QuotaGuard>, QuotaAcquireError> {
        if claims.is_empty() {
            return Ok(None);
        }
        let mut remaining = self.remaining.lock();
        for (key, need) in claims {
            match remaining.get(key) {
                None => return Err(QuotaAcquireError::Unavailable(key.clone())),
                Some(&have) if have < *need => {
                    return Err(QuotaAcquireError::Exhausted(key.clone()))
                }
                _ => {}
            }
        }
        for (key, need) in claims {
            if let Some(slot) = remaining.get_mut(key) {
                *slot = slot.saturating_sub(*need);
            } else {
                // 不可达：上一循环已在同一把锁内校验过键存在。防御性失败，
                // 不静默扣减。
                return Err(QuotaAcquireError::Unavailable(key.clone()));
            }
        }
        Ok(Some(QuotaGuard {
            tracker: std::sync::Arc::clone(self),
            claimed: claims.clone(),
        }))
    }

    /// 归还若干资源单元（由 [`QuotaGuard`] 调用）。
    fn release(&self, key: &str, amount: u32) {
        {
            // 与 set_capacities 保持同一锁顺序，且**同时持有**两把锁：capacity
            // 快照与 remaining 更新必须原子，否则中途扩容会被旧容量上限钳回去，
            // 一次「归还」反而减少可用配额。
            let caps = self.capacities.lock();
            let capacity = caps.get(key).copied().unwrap_or(u32::MAX);
            let mut remaining = self.remaining.lock();
            if let Some(slot) = remaining.get_mut(key) {
                *slot = slot.saturating_add(amount).min(capacity);
            }
        }
        // 锁外唤醒：等待者被唤醒后会再次尝试获取 `remaining`。
        self.released.notify_waiters();
    }
}

/// 配额持有守卫：`Drop` 时整表归还。
#[derive(Debug)]
pub struct QuotaGuard {
    tracker: std::sync::Arc<QuotaTracker>,
    claimed: BTreeMap<String, u32>,
}

impl QuotaAcquireError {
    /// 供日志/失败信息使用的配额键。
    pub fn key(&self) -> &str {
        match self {
            Self::Unavailable(key) | Self::Exhausted(key) => key,
        }
    }
}

impl Drop for QuotaGuard {
    fn drop(&mut self) {
        for (key, amount) in std::mem::take(&mut self.claimed) {
            self.tracker.release(&key, amount);
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/quota.rs"]
mod tests;
