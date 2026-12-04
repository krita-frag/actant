pub mod backoff;
pub mod config;
pub mod error;
pub mod frames;
pub mod journal;
pub mod model;
pub mod payload;
pub mod placement;
pub mod serialization;
pub mod wire;

/// 返回 UNIX 纪元起的当前时间（毫秒）。
pub fn epoch_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// 基于候选节点 ID 排序列表的一致性哈希，判断本地节点是否应声明给定工作流 ID。
///
/// 此函数是声明决策逻辑的唯一真相来源，由 Rust 侧 `FailoverManager` 使用。
/// 当 `workflow_key` 的一致性哈希映射到 `my_node_id` 时返回 `true`。
/// 调用方须保证 `candidate_ids` 已排序且无重复：编排循环对每个孤儿工作流调用
/// 本函数，候选集在当前存活节点集合内不变，排序外提可把 O(F·N log N) 降到 O(F)。
pub fn should_claim_workflow(
    workflow_key: &str,
    my_node_id: &str,
    candidate_ids: &[String],
) -> bool {
    if candidate_ids.is_empty() {
        return false;
    }
    debug_assert!(candidate_ids.windows(2).all(|w| w[0] <= w[1]));

    use std::hash::{Hash, Hasher};
    use xxhash_rust::xxh3::Xxh3;
    let mut hasher = Xxh3::new();
    workflow_key.hash(&mut hasher);
    let idx = hasher.finish() as usize % candidate_ids.len();
    candidate_ids[idx] == my_node_id
}

pub use backoff::{ExponentialBackoff, REMOTE_CALL_MAX_RETRY_DELAY};
pub use config::{
    discovery_mode, scheduler_kind, ActantConfig, ActorConfig, DiscoveryMode, FailoverConfig,
    GossipConfig, NetworkConfig, NodeRole, SchedulerKind, StoreConfig, SyncMode, WorkerConfig,
    WorkerPoolSpec, WorkflowConfig, DEFAULT_WORKER_POOL,
};
pub use error::{format_error_kind, ActantError, Result};
pub use wire::TopicRoute;
// 领域类型 — 公共 API
pub use journal::{JournalEvent, JournalRecord};
pub use model::{
    node_labels_within_limit, ActorErrorEnvelope, ActorErrorKind, ActorId, ActorMessage,
    ActorMessageResult, ActorStatus, BlobHash, DagNode, HlcTimestamp, HybridLogicalClock,
    MessageId, NodeId, NodeStateUpdate, PlatformInfo, RetryPolicy, TaskCompletion, TaskDefinition,
    TaskId, TaskOutcome, WaitCondition, WorkflowId, WorkflowInvocation, NODE_LABELS_MAX_BYTES,
};
// 协议类型 — 由核心与绑定层使用，不对外部嵌入方承诺稳定
pub use wire::{
    encode_envelope, OrchestratorClaim, Topic, TOPIC_FAILOVER, TOPIC_HEADS, TOPIC_HEARTBEAT,
    TOPIC_WORKFLOW_STATE_REQ,
};
// LMDB 存储键前缀：内部面（键布局是存储实现细节），路径不变、docs 面隐藏。
#[doc(hidden)]
pub use wire::{
    STORE_KEY_CONTEXT, STORE_KEY_DAG, STORE_KEY_EVENT_SEQ, STORE_KEY_EXEC, STORE_KEY_LEASE,
    STORE_KEY_PENDING, STORE_KEY_RESULT, STORE_KEY_SIGNAL_BUF, STORE_KEY_TASK_RESULT,
    STORE_KEY_WAIT,
};
// 请求-响应协议所需类型（公共 API）
pub use payload::{
    decode_blob_ref, decode_result_ref, encode_blob_ref, encode_result_ref, member_record_mac,
    pack_group, sign, unpack_payload, verify, verify_member_record_mac, BlobRef, RESULT_REF_TAG,
};
// 放置声明是 `TaskDefinition` / `DagNode` 的公开字段类型，也是
// `RouteContext::new` 的入参；嵌入方需要能构造与校验它。求值原语（`eval` /
// `glob_match` / `render`）只在核心内部使用，不在此再导出。
pub use placement::{compile, Placement, PlacementError, PlacementView, Sexp};
pub use serialization::MAX_DECODE_SIZE;
pub use serialization::{
    decode_postcard, decode_postcard_with_limit, deserialize_rkyv_value, encode_postcard,
    serialize_rkyv,
};
pub use wire::register_wire_signing_key;
pub use wire::scope_inbound_trace;
#[cfg(test)]
pub use wire::scope_inbound_trace_sync;
#[cfg(any(test, feature = "test-support"))]
pub use wire::wire_signing_key_registered;
pub use wire::TraceContext;

// wire 协议类型 — 不属于稳定公共 API（核心与绑定层的传输契约，
// `#[doc(hidden)]` 仅表示不出现在 rustdoc 导航，非「测试专用」）
#[doc(hidden)]
pub use wire::{
    HeadsExchange, MacOrchestratorClaim, NodeHeartbeat, WireEnvelope, WireMessage, WorkflowHead,
    WorkflowStateRequest, WorkflowStateResponse, MAX_WORKFLOW_ID_LEN, TOPIC_WORKFLOW_STATE_RESP,
    WIRE_PROTOCOL_VERSION, WORKFLOW_TOPIC_PREFIX,
};
