//! Store key 生成与 task payload 签名。
//!
//! 这些纯函数将 workflow_id 映射为 Store key，并把 Python 提交侧构造的
//! task payload 包成带 MAC 签名的信封。

use crate::common::{
    TaskId, WorkflowId, STORE_KEY_CONTEXT, STORE_KEY_DAG, STORE_KEY_EVENT_SEQ, STORE_KEY_EXEC,
    STORE_KEY_PENDING, STORE_KEY_RESULT, STORE_KEY_SIGNAL_BUF, STORE_KEY_TASK_RESULT,
    STORE_KEY_WAIT,
};

/// 把 `<prefix><workflow_id>` 拼成 Store key。
///
/// 所有 per-workflow 键共用同一拼法：前缀常量 + 原始 id 字符串。集中于此
/// 避免八处重复的 `format!` 各自漂移（前缀用错在运行期表现为读不到快照，
/// 不会编译报错）。
fn with_prefix(prefix: &str, wf_id: &WorkflowId) -> String {
    format!("{}{}", prefix, wf_id.as_str())
}

pub(super) fn dag_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_DAG, wf_id)
}

pub(super) fn exec_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_EXEC, wf_id)
}

pub(super) fn pending_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_PENDING, wf_id)
}

pub(super) fn result_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_RESULT, wf_id)
}

/// 单任务结果分槽键：`{TASK_RESULT}{wf 字节数}:{workflow_id}:{task_id}`。
///
/// workflow_id 带长度前缀，见 [`task_result_prefix`]：任务的取值空间里没有
/// 分隔符约定，仅靠尾部 `:` 分隔时 `wf = "a"` 的扫描前缀会命中 `wf = "a:b"`
/// 的记录（字符串前缀包含）。
pub(super) fn task_result_key(wf_id: &WorkflowId, task_id: &TaskId) -> String {
    format!(
        "{}{}:{}:{}",
        STORE_KEY_TASK_RESULT,
        wf_id.as_str().len(),
        wf_id.as_str(),
        task_id.as_str()
    )
}

/// 某工作流全部结果分槽的扫描前缀（带 workflow_id 长度，避免前缀互相包含）。
pub(super) fn task_result_prefix(wf_id: &WorkflowId) -> String {
    format!(
        "{}{}:{}:",
        STORE_KEY_TASK_RESULT,
        wf_id.as_str().len(),
        wf_id.as_str()
    )
}

pub(super) fn wait_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_WAIT, wf_id)
}

/// 信号缓冲快照键：与 [`wait_key`] 同批落盘 / 同批删除。
pub(super) fn signal_buf_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_SIGNAL_BUF, wf_id)
}

/// 确定性上下文值快照键：与 exec/pending 同批落盘。
pub(super) fn context_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_CONTEXT, wf_id)
}

pub(super) fn event_seq_key(wf_id: &WorkflowId) -> String {
    with_prefix(STORE_KEY_EVENT_SEQ, wf_id)
}

/// 工作流 journal topic：`workflow:{id}`。
///
/// 前缀取自 [`crate::common::WORKFLOW_TOPIC_PREFIX`]：`workflow_id` 的长度预算
///（[`crate::common::MAX_WORKFLOW_ID_LEN`]）按同一常量计算，两处各写字面量时
/// 前缀一改，预算校验就会与实际 topic 脱节。topic 构造收敛在 keys.rs，
/// 与 Store key 拼法同属「按 workflow_id 定位持久化数据」的单一事实源。
pub(super) fn workflow_topic(wf_id: &WorkflowId) -> String {
    format!("{}{}", crate::common::WORKFLOW_TOPIC_PREFIX, wf_id.as_str())
}
