//! 工作流 journal：语言无关的事件契约。
//!
//! journal 是工作流历史的**唯一事实源**：恢复 = 快照 + 其后事件重放，导出与
//! 重放读同一份记录。事件按 `workflow:{workflow_id}` topic 追加，载荷用
//! postcard 编码；Rust 之外的语言按 [`JournalEvent`] 的字段形状与
//! [`JournalEvent::kind`] 的稳定字符串对齐，不依赖 Rust 内部类型。
//!
//! 设计约束：
//! - 除 [`JournalEvent::TaskCompleted`] 携带结果字节（重放需要恢复结果）与
//!   [`JournalEvent::NodeAdded`] 携带节点定义及前驱（journal 可独立重建
//!   DAG 边与 pending）外，不携带完整 DAG / Execution，避免事件体积过大。
//! - `payload` / `args` / `result` 一律是上层序列化的不透明字节，Rust 不解析。
//! - 尾部追加新变体只需同步 `kind()`；**不兼容**的字段或语义变更要求重建
//!   data_dir（见 `docs/architecture/recovery.md`），不做运行时版本协商。

use serde::{Deserialize, Serialize};

use super::model::{DagNode, TaskId, WaitCondition, WorkflowId, WorkflowInvocation};

/// 工作流级别事件，写入 `EventLog` 的 `workflow:{workflow_id}` topic。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JournalEvent {
    /// 工作流被提交。`invocation` 记录定义名、版本与入参，供任意节点重建
    /// “这是什么工作流”；旧记录或非 flow 提交路径可能为 `None`。
    Submitted {
        workflow_id: WorkflowId,
        invocation: Option<WorkflowInvocation>,
    },
    /// 节点进入 DAG。
    ///
    /// 携带完整节点定义与前驱 `deps`，使 journal 单独即可重建 DAG 边、
    /// execution 任务与 pending 计数。
    NodeAdded {
        workflow_id: WorkflowId,
        node: DagNode,
        deps: Vec<TaskId>,
    },
    /// 任务由 Worker 接受本地执行（派发确认）。
    /// 核心不再写入（重放 no-op + 纯审计 fsync 成本）；变体保留以兼容
    /// 旧 journal 数据的重放解码。
    TaskDispatched {
        workflow_id: WorkflowId,
        task_id: TaskId,
    },
    Started {
        workflow_id: WorkflowId,
    },
    /// 同 [`JournalEvent::TaskDispatched`]：核心不再写入，保留变体兼容旧数据。
    TaskRunning {
        workflow_id: WorkflowId,
        task_id: TaskId,
    },
    /// 任务完成。携带结果字节：历史是结果的事实源（重放“已完成返回
    /// 记录结果”、回灌均读同一历史）。
    ///
    /// `result` 用 `Arc` 共享：在线完成路径上状态与事件持有同一份字节，
    /// 大结果不会在写入状态与序列化事件之间再复制一次。postcard 编码格式
    /// 不变（仍是字节序列）。
    TaskCompleted {
        workflow_id: WorkflowId,
        task_id: TaskId,
        result: std::sync::Arc<Vec<u8>>,
    },
    TaskFailed {
        workflow_id: WorkflowId,
        task_id: TaskId,
        error: String,
    },
    TaskCancelled {
        workflow_id: WorkflowId,
        task_id: TaskId,
    },
    Completed {
        workflow_id: WorkflowId,
    },
    Failed {
        workflow_id: WorkflowId,
        error: String,
    },
    /// 工作流以取消收尾（全部节点终态且无失败、存在被取消节点）。
    ///
    /// 与节点级 [`Self::TaskCancelled`] 区分：后者是单个节点的取消记录，
    /// 本变体是工作流终态事件，由 `complete_terminal` 在终态收尾时追加。
    Cancelled {
        workflow_id: WorkflowId,
    },
    /// 等待点注册。幂等：同 wait_key 重复注册不追加此事件。
    WaitPointRegistered {
        workflow_id: WorkflowId,
        wait_key: String,
        condition: WaitCondition,
    },
    /// 等待点被**外部满足**而唤醒。
    ///
    /// 覆盖两种来源，由对应 `WaitPointRegistered` 的 condition 区分：
    /// `Signal` 条件 ← `signal_wait_point` 递交业务信号；`Suspend` 条件 ←
    /// `resume_suspended` 的操作员恢复指令。payload 预留给 Signals
    /// capability 携带信号数据；当前两条路径都递交空 payload。
    SignalReceived {
        workflow_id: WorkflowId,
        wait_key: String,
        payload: Vec<u8>,
    },
    /// 定时等待点到期唤醒。
    TimerFired {
        workflow_id: WorkflowId,
        wait_key: String,
    },
    /// 确定性上下文值（flow 体的 wall-clock / 随机数 / UUID）。
    ///
    /// flow 体重放时按 `key` 取回记录值而不是重新生成，故“第 n 次 ctx 调用”
    /// 必须与历史同序同位；`kind` 参与一致性校验——同 `key` 记录成另一种
    /// `kind` 说明提交序列已漂移，重放显式失败。
    ContextValue {
        workflow_id: WorkflowId,
        key: String,
        kind: String,
        value: Vec<u8>,
    },
    /// 节点重启后从持久化存储恢复工作流时发出。
    ///
    /// `task_count` 为恢复后 slot 中的任务总数（含已完成与待执行）。
    /// `corrupt` 为 true 表示此 workflow 因数据损坏被整体移除（slot 已清理）。
    /// 此事件供外部观测恢复进度，不驱动任何核心状态变迁。
    Recovered {
        workflow_id: WorkflowId,
        task_count: usize,
        corrupt: bool,
    },
    /// 节点集封口：整图提交完成或 flow 函数体返回时写入。
    ///
    /// 封口状态经本事件写入 journal：journal-only 恢复（快照落盘前崩溃）
    /// 也能判定提交已完成，`check_workflow_completion` 不再因此永久早退。
    NodesSealed {
        workflow_id: WorkflowId,
    },
    /// 工作流级 deadline。deadline 晚于 `submit` 的同步落盘，若不入历史，
    /// 后台 flush 前崩溃会让恢复后的工作流失去超时保护。
    DeadlineSet {
        workflow_id: WorkflowId,
        timeout_ms: u64,
    },
    /// 工作流已被淘汰（`completed_retention_count` 或运维删除）。
    ///
    /// 淘汰只删快照，journal topic 仍存在；恢复期据此把 topic 与「快照缺失的
    /// 崩溃窗口」区分开，避免已终态/已删除工作流被补建空 slot 后重新派发任务。
    Evicted {
        workflow_id: WorkflowId,
    },
    /// 工作流启动时刻（epoch 毫秒）。
    ///
    /// `Started` 本身不携带时刻，重放时用当前时间填充 `started_at_ms`，会让
    /// 工作流级 deadline 从重启时刻重新计时，反复重启可令硬超时永不触发。
    /// 此事件把原始启动时刻变成历史事实。
    StartedAt {
        workflow_id: WorkflowId,
        started_at_ms: u64,
    },
}

impl JournalEvent {
    pub fn workflow_id(&self) -> &WorkflowId {
        match self {
            Self::Submitted { workflow_id, .. }
            | Self::NodeAdded { workflow_id, .. }
            | Self::TaskDispatched { workflow_id, .. }
            | Self::Started { workflow_id }
            | Self::TaskRunning { workflow_id, .. }
            | Self::TaskCompleted { workflow_id, .. }
            | Self::TaskFailed { workflow_id, .. }
            | Self::TaskCancelled { workflow_id, .. }
            | Self::Completed { workflow_id }
            | Self::Failed { workflow_id, .. }
            | Self::Cancelled { workflow_id }
            | Self::WaitPointRegistered { workflow_id, .. }
            | Self::SignalReceived { workflow_id, .. }
            | Self::TimerFired { workflow_id, .. }
            | Self::ContextValue { workflow_id, .. }
            | Self::Recovered { workflow_id, .. }
            | Self::NodesSealed { workflow_id }
            | Self::DeadlineSet { workflow_id, .. }
            | Self::Evicted { workflow_id }
            | Self::StartedAt { workflow_id, .. } => workflow_id,
        }
    }

    pub fn topic(&self) -> String {
        format!("workflow:{}", self.workflow_id().as_str())
    }

    /// 事件的稳定类型名（导出面 `kind` 字段），与 Rust 变体名一致。
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Submitted { .. } => "submitted",
            Self::NodeAdded { .. } => "node_added",
            Self::TaskDispatched { .. } => "task_dispatched",
            Self::Started { .. } => "started",
            Self::TaskRunning { .. } => "task_running",
            Self::TaskCompleted { .. } => "task_completed",
            Self::TaskFailed { .. } => "task_failed",
            Self::TaskCancelled { .. } => "task_cancelled",
            Self::Completed { .. } => "completed",
            Self::Failed { .. } => "failed",
            Self::Cancelled { .. } => "cancelled",
            Self::WaitPointRegistered { .. } => "wait_point_registered",
            Self::SignalReceived { .. } => "signal_received",
            Self::TimerFired { .. } => "timer_fired",
            Self::ContextValue { .. } => "context_value",
            Self::Recovered { .. } => "recovered",
            Self::NodesSealed { .. } => "nodes_sealed",
            Self::DeadlineSet { .. } => "deadline_set",
            Self::Evicted { .. } => "evicted",
            Self::StartedAt { .. } => "started_at",
        }
    }

    /// 变体名的 PascalCase 形态（Python 导出面的 `kind` 字段）。
    ///
    /// 与 [`Self::kind`]（snake_case）同源穷举：新增变体时两处会在同一
    /// match 内由编译器强制同步，不允许 py 壳另抄一份。
    pub fn kind_pascal(&self) -> &'static str {
        match self {
            Self::Submitted { .. } => "Submitted",
            Self::NodeAdded { .. } => "NodeAdded",
            Self::TaskDispatched { .. } => "TaskDispatched",
            Self::Started { .. } => "Started",
            Self::TaskRunning { .. } => "TaskRunning",
            Self::TaskCompleted { .. } => "TaskCompleted",
            Self::TaskFailed { .. } => "TaskFailed",
            Self::TaskCancelled { .. } => "TaskCancelled",
            Self::Completed { .. } => "Completed",
            Self::Failed { .. } => "Failed",
            Self::Cancelled { .. } => "Cancelled",
            Self::WaitPointRegistered { .. } => "WaitPointRegistered",
            Self::SignalReceived { .. } => "SignalReceived",
            Self::TimerFired { .. } => "TimerFired",
            Self::ContextValue { .. } => "ContextValue",
            Self::Recovered { .. } => "Recovered",
            Self::NodesSealed { .. } => "NodesSealed",
            Self::DeadlineSet { .. } => "DeadlineSet",
            Self::Evicted { .. } => "Evicted",
            Self::StartedAt { .. } => "StartedAt",
        }
    }

    /// 事件携带的任务 id（任务生命周期变体之外为 `None`）。
    pub fn task_id(&self) -> Option<&str> {
        match self {
            Self::TaskDispatched { task_id, .. }
            | Self::TaskRunning { task_id, .. }
            | Self::TaskCompleted { task_id, .. }
            | Self::TaskFailed { task_id, .. }
            | Self::TaskCancelled { task_id, .. } => Some(task_id.as_str()),
            _ => None,
        }
    }

    /// 事件携带的错误文本（`Failed` / `TaskFailed` 之外为 `None`）。
    pub fn error(&self) -> Option<&str> {
        match self {
            Self::Failed { error, .. } | Self::TaskFailed { error, .. } => Some(error.as_str()),
            _ => None,
        }
    }

    /// 事件关联的等待点 key（等待点三变体之外为 `None`）。
    pub fn wait_key(&self) -> Option<&str> {
        match self {
            Self::WaitPointRegistered { wait_key, .. }
            | Self::SignalReceived { wait_key, .. }
            | Self::TimerFired { wait_key, .. } => Some(wait_key.as_str()),
            _ => None,
        }
    }

    /// 事件携带的不透明业务字节：节点入参、任务结果、信号载荷、上下文值。
    /// 重放与导出都需要它们，故 journal 视为可消费数据而非仅元数据。
    pub fn payload_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Submitted {
                invocation: Some(inv),
                ..
            } => Some(&inv.args),
            Self::NodeAdded { node, .. } => Some(&node.payload),
            Self::TaskCompleted { result, .. } => Some(result),
            Self::SignalReceived { payload, .. } => Some(payload),
            Self::ContextValue { value, .. } => Some(value),
            _ => None,
        }
    }

    /// 等待点注册事件的条件（其余变体为 `None`）。
    pub fn condition(&self) -> Option<&WaitCondition> {
        match self {
            Self::WaitPointRegistered { condition, .. } => Some(condition),
            _ => None,
        }
    }
}

/// 等待条件的稳定字符串标签（``signal:<name>`` / ``timer:<deadline_ms>`` /
/// ``suspend``），供导出面跨语言消费；完整条件以 [`JournalEvent`] 为准。
pub fn wait_condition_label(condition: &WaitCondition) -> String {
    match condition {
        WaitCondition::Signal { name } => format!("signal:{name}"),
        WaitCondition::Timer { deadline_ms } => format!("timer:{deadline_ms}"),
        WaitCondition::Suspend => "suspend".to_string(),
    }
}

/// journal 的一条记录：事件 + 其在 `EventLog` 中的位置。
///
/// `seq` / `timestamp_ns` 来自 `EventId`（HLC），跨节点单调；导出 API 直接
/// 返回本结构，调用方无需理解 `EventLog` 内部游标。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalRecord {
    pub seq: u64,
    /// HLC 墙钟时间，**纳秒**（与 `EventId` 内部量纲一致，不做单位换算）。
    pub timestamp_ns: u64,
    pub event: JournalEvent,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_event_kind_and_topic_are_stable() {
        let wf = WorkflowId::new("wf-1".to_string());
        let event = JournalEvent::Started {
            workflow_id: wf.clone(),
        };
        assert_eq!(event.kind(), "started");
        assert_eq!(event.topic(), "workflow:wf-1");
        assert_eq!(event.workflow_id(), &wf);
    }

    #[test]
    fn journal_record_roundtrips_postcard() {
        let record = JournalRecord {
            seq: 7,
            timestamp_ns: 1_700_000_000_000_000_000,
            event: JournalEvent::Failed {
                workflow_id: WorkflowId::new("wf-2".to_string()),
                error: "boom".to_string(),
            },
        };
        let bytes = postcard::to_allocvec(&record).expect("encode");
        let decoded: JournalRecord = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded.seq, record.seq);
        assert_eq!(decoded.event.kind(), "failed");
    }

    #[test]
    fn invocation_is_carried_by_submitted_event() {
        let invocation = WorkflowInvocation {
            workflow_id: WorkflowId::new("wf-3".to_string()),
            name: "render_frame".to_string(),
            version: 2,
            args: vec![1, 2, 3],
        };
        let event = JournalEvent::Submitted {
            workflow_id: invocation.workflow_id.clone(),
            invocation: Some(invocation.clone()),
        };
        let bytes = postcard::to_allocvec(&event).expect("encode");
        let decoded: JournalEvent = postcard::from_bytes(&bytes).expect("decode");
        match decoded {
            JournalEvent::Submitted {
                invocation: Some(got),
                ..
            } => {
                assert_eq!(got, invocation);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
}
