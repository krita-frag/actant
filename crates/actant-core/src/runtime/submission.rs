//! Submission 逐项进度原语。
//!
//! 一组任务共享 `submission_id`，核心只维护「每项终态计数」这一语义中性事实，
//! 不解释 submission 的业务含义（帧序列、matrix 行、测试场景都只是 task 集合）。
//!
//! 进度由任务终态完成事件驱动：任务进入 Completed/Failed/Cancelled
//! 之一时调用 [`SubmissionTracker::record_terminal`]，计数只增不减；同一 `task_id`
//! 的重复终态事件（重试/重放）被幂等忽略。`pending` 由总数减去已结算项推导，
//! 因此不存在「完成数超过总数」的竞态。全员终态的提交保留最近
//! `MAX_TERMINAL_SUBMISSIONS` 个（按结算顺序逐出最旧），使轮询方始终能读到
//! 最后一次 finished 快照而条目总量有界。
//!
//! 该原语不落盘：submission 进度是可重建的观测状态，进程重启后由重新提交方
//! 重新注册。需要持久化审计的部署应由第 3 层消费事件自行落库。

use std::collections::VecDeque;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;

#[cfg(test)]
use crate::common::TaskCompletion;
use crate::common::TaskId;

/// 终态提交保留数：结算完成后提交仍可查询进度，最多保留最近 64 个，
/// 超限按结算顺序逐出最旧。进行中提交不受影响。
const MAX_TERMINAL_SUBMISSIONS: usize = 64;

/// 单个 submission 项的终态类别。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmissionItemState {
    Completed,
    Failed,
    Cancelled,
}

impl SubmissionItemState {
    /// 从任务终态完成事件映射；`None` 表示该完成事件不是终态。
    #[cfg(test)]
    pub fn from_completion(completion: &TaskCompletion) -> Option<Self> {
        match completion {
            TaskCompletion::Completed { .. } => Some(Self::Completed),
            TaskCompletion::Failed { .. } => Some(Self::Failed),
            TaskCompletion::Cancelled { .. } => Some(Self::Cancelled),
        }
    }
}

/// submission 进度快照。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmissionProgress {
    pub submission_id: String,
    pub total: u32,
    pub completed: u32,
    pub failed: u32,
    pub cancelled: u32,
    /// 尚未结算的项数（含仍在运行与尚未出队的任务）。
    pub pending: u32,
}

impl SubmissionProgress {
    /// 所有项均已结算（无论成功或失败）。
    ///
    /// `total > 0` 前置：register 先建空状态再写成员并累加 total，该窗口内
    /// `pending == 0` 恒成立——不加前置会让窗口内到达的终态把半初始化的
    /// submission 当作已完结自动移除，随后 total 累加重建条目，成员索引已摘除
    /// 永不再计数，submission 永久卡在 pending=N。
    pub fn finished(&self) -> bool {
        self.total > 0 && self.pending == 0
    }
}

#[derive(Default)]
struct SubmissionState {
    total: u32,
    completed: u32,
    failed: u32,
    cancelled: u32,
}

/// submission 注册表与进度计数器。
///
/// 由 [`Worker`](crate::runtime::workflow::Worker) 持有，任务终态结算时更新；
/// 绑定层通过 `Worker::submission_tracker` 注册 submission 并查询进度。
#[derive(Default)]
pub struct SubmissionTracker {
    submissions: DashMap<String, SubmissionState>,
    /// task_id → submission_id。`register` 时写入，终态结算后移除（保证幂等）。
    members: DashMap<TaskId, String>,
    /// 全员终态提交的结算顺序（FIFO）。终态提交保留至多
    /// [`MAX_TERMINAL_SUBMISSIONS`] 个，超限逐出队首（最旧）；提交经增量注册
    /// 重新出现未结算项或被显式 `remove` 时撤出队列。
    terminal_order: parking_lot::Mutex<VecDeque<String>>,
}

impl SubmissionTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册一组任务。返回该 submission 的进度快照。
    ///
    /// 同一 `submission_id` 重复注册会累加新成员（用于增量提交）；已在其它
    /// submission 中的 `task_id` 不会被重复计数（记录一条 warning，避免静默丢失）。
    /// 成员写入使用 DashMap 的原子 entry，注册与并发注册之间不存在
    /// check-then-insert 竞态。
    pub fn register<I>(&self, submission_id: &str, task_ids: I) -> SubmissionProgress
    where
        I: IntoIterator<Item = TaskId>,
    {
        let mut added = 0u32;
        // 先建立 submission 状态，再写成员索引：终态结算由 members 查到 submission_id
        // 后必须能找到对应状态，否则注册与终态并发时事件会丢失且不可重试。
        drop(
            self.submissions
                .entry(submission_id.to_string())
                .or_default(),
        );
        for task_id in task_ids {
            match self.members.entry(task_id) {
                Entry::Vacant(slot) => {
                    slot.insert(submission_id.to_string());
                    added = added.saturating_add(1);
                }
                Entry::Occupied(existing) => {
                    // 同一 submission 的重复注册是合法的幂等操作；跨 submission 冲突才
                    // 值得告警（该任务只会结算到先注册的 submission）。
                    if existing.get() != submission_id {
                        tracing::warn!(
                            task_id = %existing.key().as_str(),
                            submission = submission_id,
                            existing_submission = %existing.get(),
                            "task already belongs to another submission; not re-registered"
                        );
                    }
                }
            }
        }

        let progress = {
            let mut state = self
                .submissions
                .entry(submission_id.to_string())
                .or_default();
            state.total = state.total.saturating_add(added);
            progress_from(submission_id, &state)
        };
        if added > 0 {
            // 增量注册让已终态提交重新出现未结算项：撤出终态保留队列，
            // 恢复「进行中」身份（不参与超限逐出）。
            self.terminal_order.lock().retain(|b| b != submission_id);
        }
        progress
    }

    /// 记录一个任务终态。非 submission 成员或重复终态返回 `None`。
    pub fn record_terminal(
        &self,
        task_id: &TaskId,
        state: SubmissionItemState,
    ) -> Option<SubmissionProgress> {
        let (_, submission_id) = self.members.remove(task_id)?;

        let progress = {
            let Some(mut submission) = self.submissions.get_mut(&submission_id) else {
                // submission 状态不存在 = 已被 `remove(submission_id)` 清理。`register` 先建
                // submission 状态再写成员索引，故不存在「成员已建、状态未建」的窗口；
                // 回插成员只会让 remove 之后的索引永久残留。提交已终结，迟到
                // 终态直接丢弃。
                return None;
            };
            match state {
                SubmissionItemState::Completed => {
                    submission.completed = submission.completed.saturating_add(1)
                }
                SubmissionItemState::Failed => {
                    submission.failed = submission.failed.saturating_add(1)
                }
                SubmissionItemState::Cancelled => {
                    submission.cancelled = submission.cancelled.saturating_add(1)
                }
            }
            progress_from(&submission_id, &submission)
        };
        // 不在全员终态时立即删除：终态瞬间删条目会让 `progress()` 失去最后
        // 一次可读快照（轮询方永远看不到 finished）。因此进入有界保留区，
        // 超限按结算顺序逐出最旧。
        if progress.finished() {
            self.retain_terminal_submission(&submission_id);
        }
        Some(progress)
    }

    /// 把已全员终态的提交记入保留队列，超限逐出最旧。
    ///
    /// 调用方不得持有 `submissions` 的分片锁：逐出会对同一 DashMap 再加锁。
    fn retain_terminal_submission(&self, submission_id: &str) {
        let mut order = self.terminal_order.lock();
        if !order.iter().any(|b| b == submission_id) {
            order.push_back(submission_id.to_string());
        }
        while order.len() > MAX_TERMINAL_SUBMISSIONS {
            let Some(oldest) = order.pop_front() else {
                break;
            };
            self.submissions.remove(&oldest);
        }
    }

    /// 查询 submission 进度；未注册（含已被逐出）的 submission 返回 `None`。
    pub fn progress(&self, submission_id: &str) -> Option<SubmissionProgress> {
        self.submissions
            .get(submission_id)
            .map(|state| progress_from(submission_id, &state))
    }

    /// 移除 submission 及其成员索引（回滚路径；终态提交另受有界保留管理）。
    pub fn remove(&self, submission_id: &str) -> bool {
        self.members.retain(|_, bid| bid != submission_id);
        self.terminal_order.lock().retain(|b| b != submission_id);
        self.submissions.remove(submission_id).is_some()
    }
}

/// 由计数推导含 `pending` 的快照。
fn progress_from(submission_id: &str, state: &SubmissionState) -> SubmissionProgress {
    let settled = state
        .completed
        .saturating_add(state.failed)
        .saturating_add(state.cancelled);
    SubmissionProgress {
        submission_id: submission_id.to_string(),
        total: state.total,
        completed: state.completed,
        failed: state.failed,
        cancelled: state.cancelled,
        pending: state.total.saturating_sub(settled),
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/submission.rs"]
mod tests;
