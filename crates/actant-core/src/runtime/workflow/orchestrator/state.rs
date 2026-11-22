//! Orchestrator 的 `state` 职责子模块。
//!
//! 负责持有 `Orchestrator` 结构体定义、构造器、克隆实现以及字段访问器。
//! 所有业务方法分布在 `persistence` / `execution` / `queries` 三个子模块中，
//! 通过 `pub(crate)` 字段共享内部状态。

use std::sync::Arc;

use crate::common::{ActantConfig, ActantError, NodeId, Result, WorkflowId};
use crate::runtime::network::Transport;
use crate::runtime::state::event_log::EventLog;
use crate::runtime::state::Store;

use super::types::{OrchestratorState, SlotState, WorkflowSlot};

pub struct Orchestrator {
    pub(crate) state: Arc<OrchestratorState>,
    pub(crate) config: ActantConfig,
    pub(crate) store: Option<Store>,
    pub(crate) event_log: Option<Arc<dyn EventLog>>,
    pub(crate) node_id: Option<NodeId>,
    /// 网络传输层。`None` 时（如单元测试或无网络场景）超时监控仅标记工作流
    /// 失败，不取消任何在途任务；`Some` 时（生产运行时）超时监控对每个运行中
    /// 任务做**两件事**：
    ///
    /// 1. 经 gossip topic ``actant:cancel`` 广播 `CancelBroadcast`——覆盖
    ///    **远端**节点上执行的任务；
    /// 2. 经 [`Transport::inject_local_event`] 把同一份字节自投递回本节点事件
    ///    通道——覆盖**本节点**执行的任务。
    ///
    /// 第 2 条曾经是想当然的：gossip 广播只投递给邻居、**不发回发送者**，所以
    /// 只做广播时本节点自己的在途任务不会被取消（工作流已 `Failed`，而阻塞在
    /// 任务等待上的 flow 体永久挂起）。自投递后本地与远端走同一段路由代码。
    ///
    /// [`Transport::inject_local_event`]: crate::runtime::network::Transport::inject_local_event
    pub(crate) network: Option<Arc<dyn Transport>>,
    /// 本节点 endpoint addr 的懒缓存（`Some(addr)` 已解析；`None` 未解析或
    /// 解析失败）。iroh endpoint 启动后地址不变；`task_definition` 在每任务
    /// 热路径上读取，逐次 `listen_addresses()`（postcard 序列化 + HEXLOWER
    /// 编码）是纯浪费。解析失败不缓存（网络就绪前失败属正常，成功后写入）。
    pub(crate) origin_endpoint_cache: parking_lot::Mutex<Option<String>>,
}

impl Clone for Orchestrator {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            config: self.config.clone(),
            store: self.store.clone(),
            event_log: self.event_log.clone(),
            node_id: self.node_id.clone(),
            network: self.network.clone(),
            origin_endpoint_cache: parking_lot::Mutex::new(
                self.origin_endpoint_cache.lock().clone(),
            ),
        }
    }
}

impl Orchestrator {
    pub fn new() -> Self {
        Self {
            state: Arc::new(OrchestratorState::new()),
            config: ActantConfig::default(),
            store: None,
            event_log: None,
            node_id: None,
            network: None,
            origin_endpoint_cache: parking_lot::Mutex::new(None),
        }
    }

    pub fn with_node_id(mut self, node_id: NodeId) -> Self {
        self.node_id = Some(node_id);
        self
    }

    /// 测试专用：注入 payload 签名密钥。
    #[cfg(test)]
    pub fn with_signing_key(mut self, key: Vec<u8>) -> Self {
        self.config.payload_signing_key = key;
        self
    }

    pub fn with_config(mut self, config: ActantConfig) -> Self {
        self.config = config;
        self
    }

    /// 测试专用：注入持久化 Store（生产路径由 `recover` 构造）。
    #[cfg(test)]
    pub fn with_store(mut self, store: Store) -> Self {
        self.store = Some(store);
        self
    }

    pub fn with_event_log(mut self, event_log: Arc<dyn EventLog>) -> Self {
        self.event_log = Some(event_log);
        self
    }

    /// 注入网络传输层，启用工作流级硬超时的主动取消能力。
    ///
    /// 未注入时：超时监控仅将工作流标记为失败，运行中的任务继续执行至完成或自身超时。
    /// 注入后：超时监控在标记失败前，对所有运行中任务广播 `CancelBroadcast`，
    /// 触发本地与远端 Worker 协作式取消。
    pub fn with_network(mut self, network: Arc<dyn Transport>) -> Self {
        self.network = Some(network);
        self
    }

    pub fn node_id(&self) -> Option<&NodeId> {
        self.node_id.as_ref()
    }

    pub fn store(&self) -> &Option<Store> {
        &self.store
    }
}

impl Default for Orchestrator {
    fn default() -> Self {
        Self::new()
    }
}

impl Orchestrator {
    /// 取得处于 `Ready` 的工作流 slot；缺失或占位符分别返回
    /// `NotFound` / `InvalidState`。
    ///
    /// 九处业务入口共用同一守卫，避免「缺失」与「仍在加载」的判定口径
    /// 各自漂移（加载态判定以本函数为唯一写法，不得用 `!= Ready` 等价
    /// 形式另写）。
    pub(super) fn ready_slot(
        &self,
        workflow_id: &WorkflowId,
        action: &str,
    ) -> Result<dashmap::mapref::one::Ref<'_, WorkflowId, WorkflowSlot>> {
        let slot = self.state.slots.get(workflow_id).ok_or_else(|| {
            ActantError::NotFound(format!("workflow {} not found", workflow_id.as_str()))
        })?;
        if slot.state != SlotState::Ready {
            return Err(ActantError::InvalidState(format!(
                "workflow {} is still loading (placeholder), cannot {action}",
                workflow_id.as_str()
            )));
        }
        Ok(slot)
    }

    /// [`Self::ready_slot`] 的可变版本。
    pub(super) fn ready_slot_mut(
        &self,
        workflow_id: &WorkflowId,
        action: &str,
    ) -> Result<dashmap::mapref::one::RefMut<'_, WorkflowId, WorkflowSlot>> {
        let slot = self.state.slots.get_mut(workflow_id).ok_or_else(|| {
            ActantError::NotFound(format!("workflow {} not found", workflow_id.as_str()))
        })?;
        if slot.state != SlotState::Ready {
            return Err(ActantError::InvalidState(format!(
                "workflow {} is still loading (placeholder), cannot {action}",
                workflow_id.as_str()
            )));
        }
        Ok(slot)
    }
}
