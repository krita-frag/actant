//! Actor 消息序列化辅助工具。
//!
//! 提供 `ActorSystem::call` 交互所需的编码/解码/结果构建函数，
//! 供 Workflow / Failover / DagGossip 三个 Actor 客户端复用。

use std::sync::Arc;
use std::time::Instant;

use crate::common::{ActantError, ActorId, ActorMessageResult, Result};
use crate::runtime::actor::ActorSystem;

/// 将值序列化为 postcard 字节。
pub fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    let t0 = Instant::now();
    let result =
        postcard::to_allocvec(value).map_err(|e| ActantError::Serialization(e.to_string()));
    crate::metrics::observe_payload_serialize_ms(t0.elapsed().as_millis() as u64);
    result
}

/// 从 postcard 字节反序列化为目标类型。
///
/// 走 `decode_postcard` 校验大小上限，因为 Actor 消息可能来自远端节点。
pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let t0 = Instant::now();
    let result = crate::common::decode_postcard(bytes);
    crate::metrics::observe_payload_deserialize_ms(t0.elapsed().as_millis() as u64);
    result
}

/// 向指定 actor 发起调用（encode → `ActorSystem::call` → 错误映射）。
pub async fn call_actor<T: serde::Serialize>(
    system: &Arc<ActorSystem>,
    actor_id: &ActorId,
    method: &str,
    payload: &T,
) -> Result<ActorMessageResult> {
    let bytes = encode(payload)?;
    system
        .call(actor_id, method, bytes)
        .await
        .map_err(|e| ActantError::Actor(e.to_string()))
}

/// WorkflowActor 客户端。
///
/// FailoverManager 与 DagGossip 都只需"向 workflow actor 发一条消息"。把
/// encode → call → 错误映射的样板收在这里，避免两份实现漂移。
#[derive(Clone)]
pub struct WorkflowClient {
    system: Arc<ActorSystem>,
    actor: ActorId,
}

impl WorkflowClient {
    pub fn new(system: Arc<ActorSystem>, actor: ActorId) -> Self {
        Self { system, actor }
    }

    pub fn system(&self) -> &Arc<ActorSystem> {
        &self.system
    }

    pub async fn call<T: serde::Serialize>(
        &self,
        method: &str,
        payload: T,
    ) -> Result<ActorMessageResult> {
        call_actor(&self.system, &self.actor, method, &payload).await
    }

    pub async fn call_void<T: serde::Serialize>(&self, method: &str, payload: T) -> Result<()> {
        let result = self.call(method, payload).await?;
        match result.error {
            Some(err) => Err(ActantError::from(err)),
            None => Ok(()),
        }
    }

    /// 调用并解码响应载荷。
    ///
    /// 先看 `error` 再解码：actor 侧返回业务错误时 `payload` 为空，直接
    /// `decode` 会把"工作流不存在"之类的真实原因替换成一条解码失败。
    pub async fn call_decode<R, T>(&self, method: &str, payload: T) -> Result<R>
    where
        R: serde::de::DeserializeOwned,
        T: serde::Serialize,
    {
        let result = self.call(method, payload).await?;
        if let Some(err) = result.error {
            return Err(ActantError::from(err));
        }
        decode(&result.payload)
    }
}

/// 构造成功（空 payload）的 [`ActorMessageResult`]。
pub(crate) fn ok_result(msg_id: crate::common::MessageId) -> ActorMessageResult {
    ActorMessageResult {
        message_id: msg_id,
        payload: vec![],
        error: None,
    }
}

/// 构造带 payload 的 [`ActorMessageResult`]。
pub(crate) fn payload_result(
    msg_id: crate::common::MessageId,
    payload: Vec<u8>,
) -> ActorMessageResult {
    ActorMessageResult {
        message_id: msg_id,
        payload,
        error: None,
    }
}
