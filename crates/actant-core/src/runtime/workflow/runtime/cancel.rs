//! Worker 远端取消标记的 TTL 清理。
//!
//! 本模块只维护“远端 cancel gossip 已到达但任务尚未进入本地运行态”的短期可见性。
//! 运行中任务的协作式取消由 [`CancelFlag`](crate::runtime::dispatcher::CancelFlag)
//! 注册表处理；Python 侧排队任务的预取消状态也不在这里维护。
//!
use std::collections::HashMap;

use crate::runtime::dispatcher::CancelFlag;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 已取消任务的 TTL：超过此时间的条目将被定期清理，防止集合无界增长。
/// 5 分钟足够覆盖任务在调度队列中的最长停留时间（默认超时 30s）。
const CANCELLED_TASKS_TTL: Duration = Duration::from_secs(300);

/// 清理间隔：每 60 秒执行一次 TTL 清理。
const CANCELLED_TASKS_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

/// 取消登记单点：本地 `Worker::cancel_task` 与远端 `TopicRoute::Cancel`
/// 共用同一实现，保证两套登记口径（flag 置位 / 派发前登记）永不漂移。
///
/// 运行中的任务只需置位 flag（终态由协作检查点结算）；仅当没有运行中的
/// flag 时才登记「派发前取消」条目——无条件登记会让在途任务的条目滞留到
/// cleanup / TTL，并让 pending gauge 与实际待拦截取消数脱节。
///
/// 返回任务是否**在运行中**（flag 命中）：与原 `Worker::cancel_task` 的
/// 返回语义一致——登记型取消（任务尚未派发）对调用方返回 `false`。
/// task_id 不存在的取消请求不计入指标，避免取消计数 ≥ 实际取消数的乐观偏差。
pub(crate) fn apply_cancel_request(
    cancel_flags: &Arc<parking_lot::Mutex<HashMap<String, CancelFlag>>>,
    cancelled_tasks: &Arc<parking_lot::Mutex<HashMap<String, Instant>>>,
    task_id: &str,
    force_after_ms: u32,
) -> bool {
    let running = {
        let flags = cancel_flags.lock();
        match flags.get(task_id) {
            Some(flag) => {
                flag.request(force_after_ms);
                true
            }
            None => false,
        }
    };
    let mut registered_new = false;
    if !running {
        let mut pending = cancelled_tasks.lock();
        // 仅新插入时增加 pending 计数；已存在的条目为重复取消，不重复计数。
        registered_new = pending
            .insert(task_id.to_string(), Instant::now())
            .is_none();
        if registered_new {
            crate::metrics::inc_cancelled_tasks_pending();
        }
    }
    // 指标口径是「确认的取消」：flag 命中或登记新插入。
    if running || registered_new {
        crate::metrics::inc_tasks_cancelled();
    }
    running
}

/// 清理过期取消条目，返回移除数量。
///
/// 抽出为独立函数以便单元测试覆盖 TTL 逻辑，不依赖 60 秒清理间隔。
fn cleanup_expired_cancelled_tasks(
    cancelled_tasks: &mut HashMap<String, Instant>,
    now: Instant,
    ttl: Duration,
) -> usize {
    let before = cancelled_tasks.len();
    cancelled_tasks.retain(|_, ts| now.duration_since(*ts) < ttl);
    let removed = before - cancelled_tasks.len();
    if removed > 0 {
        tracing::debug!(
            removed = removed,
            remaining = cancelled_tasks.len(),
            "cleaned up expired cancelled_tasks entries"
        );
        // 同步递减 pending gauge，保持指标与实际集合大小一致。
        crate::metrics::dec_cancelled_tasks_pending_by(removed as i64);
    }
    removed
}

/// 在 tokio 后台 spawn 远端取消标记的 TTL 清理循环。
///
/// 定期移除超过 ``CANCELLED_TASKS_TTL`` 的条目，防止集合无界增长。
/// 清理在 Worker shutdown 时自动退出。
pub(super) fn spawn_cancelled_tasks_cleanup_loop(
    tokio_handle: &tokio::runtime::Handle,
    cancelled_tasks: Arc<parking_lot::Mutex<HashMap<String, Instant>>>,
    cancel_rx: tokio::sync::watch::Receiver<bool>,
) {
    let mut cleanup_cancel = cancel_rx;

    tokio_handle.spawn(async move {
        loop {
            tokio::select! {
                _ = cleanup_cancel.changed() => {
                    tracing::debug!("cancelled_tasks cleanup loop shutting down");
                    break;
                }
                _ = tokio::time::sleep(CANCELLED_TASKS_CLEANUP_INTERVAL) => {
                    let now = Instant::now();
                    let mut registry = cancelled_tasks.lock();
                    cleanup_expired_cancelled_tasks(&mut registry, now, CANCELLED_TASKS_TTL);
                }
            }
        }
    });
}

#[cfg(test)]
#[path = "../../../../../../tests/rust/unit/runtime/workflow/runtime/cancel.rs"]
mod tests;
