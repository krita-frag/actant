//! Orchestrator 的 `state` 职责子模块。
//!
//! 负责持有 `Orchestrator` 结构体定义、构造器、克隆实现以及字段访问器。
//! 所有业务方法分布在 `persistence` / `execution` / `queries` 三个子模块中，
//! 通过 `pub(crate)` 字段共享内部状态。

use std::sync::Arc;

use crate::common::{ActantConfig, ActantError, NodeId, Result, WorkflowId};
use crate::runtime::network::Transport;
use crate::runtime::state::log::EventLog;
use crate::runtime::state::Store;

use super::types::{OrchestratorState, SlotState, WorkflowSlot};
use crate::runtime::workflow::semantics::{
    GraphSemantics, GraphSemanticsRegistry, GraphSemanticsSpec,
};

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
    /// gossip 广播只投递给邻居、**不发回发送者**；因此第 2 条自投递不可省略，
    /// 否则本节点自己的在途任务不会被取消（工作流已 `Failed`，而阻塞在任务
    /// 等待上的 flow 体永久挂起）。自投递让本地与远端走同一段路由代码。
    ///
    /// [`Transport::inject_local_event`]: crate::runtime::network::Transport::inject_local_event
    pub(crate) network: Option<Arc<dyn Transport>>,
    /// 本节点 endpoint addr 的懒缓存（`Some(addr)` 已解析；`None` 未解析或
    /// 解析失败）。iroh endpoint 启动后地址不变；`task_definition` 在每任务
    /// 热路径上读取，逐次 `listen_addresses()`（postcard 序列化 + HEXLOWER
    /// 编码）是纯浪费。解析失败不缓存（网络就绪前失败属正常，成功后写入）。
    pub(crate) origin_endpoint_cache: parking_lot::Mutex<Option<String>>,
    /// 具名图语义注册表（装配期注入，热路径只做一次查表）。
    ///
    /// 内置三种由 `resolve` 直接构造，本表只放宿主注册的实现；工作流经
    /// `Dag::graph_semantics` 选择，跟着 DAG 一起跨节点传输。
    pub(crate) graph_semantics: Arc<GraphSemanticsRegistry>,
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
            graph_semantics: self.graph_semantics.clone(),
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
            graph_semantics: Arc::new(GraphSemanticsRegistry::new()),
        }
    }

    /// 注册一个具名图语义实现，供 `Dag::graph_semantics = Named(..)` 选择。
    pub fn with_graph_semantics(
        mut self,
        name: impl Into<String>,
        semantics: Arc<dyn GraphSemantics>,
    ) -> Result<Self> {
        Arc::make_mut(&mut self.graph_semantics).register(name, semantics)?;
        // 恢复先于装配（`Orchestrator::recover` 早于 builder 注入），已加载的
        // 工作流此刻挂的还是回落实现。注册后重挂一遍，并按新配额重建就绪
        // 计数——`Quorum(2)` 与 `AllOf` 的 `pending` 初值不同，只换实现不换
        // 计数会让合流节点永远等不齐。
        for entry in self.state.slots.iter() {
            let mut slot = entry.value().write();
            if slot.state != SlotState::Ready || slot.dag.nodes().next().is_none() {
                continue;
            }
            let spec = slot.dag.graph_semantics.clone();
            let Some(resolved) = self.graph_semantics.resolve(&spec) else {
                tracing::warn!(
                    workflow = %slot.execution.workflow_id.as_str(),
                    semantics = %spec.as_str(),
                    "graph semantics still unregistered after injection"
                );
                continue;
            };
            slot.execution.attach_graph_semantics(Some(resolved));
            slot.pending = super::persistence::rebuild_pending(&slot.dag, &slot.execution);
        }
        Ok(self)
    }

    /// 按 DAG 声明的语义解析实现。
    ///
    /// 未知名字是**配置错误**，不是「回落到默认」：静默降级会让同一份 DAG
    /// 在不同节点上跑出不同结果，而故障转移恰恰会把 DAG 送到另一台机器。
    pub(crate) fn resolve_graph_semantics(
        &self,
        spec: &GraphSemanticsSpec,
    ) -> Result<Arc<dyn GraphSemantics>> {
        if let Some(semantics) = self.graph_semantics.resolve(spec) {
            return Ok(semantics);
        }
        Err(ActantError::Config(format!(
            "graph semantics {:?} is not registered on this node; \
             register it with `with_graph_semantics` before submitting",
            spec.as_str()
        )))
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
    ) -> Result<impl std::ops::Deref<Target = WorkflowSlot>> {
        let slot = self.state.lock_slot_read(workflow_id).ok_or_else(|| {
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
    ) -> Result<impl std::ops::DerefMut<Target = WorkflowSlot>> {
        let slot = self.state.lock_slot_write(workflow_id).ok_or_else(|| {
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
