//! 多执行池：布局、调度路由与池内票据。
//!
//! 每个池是一个独立的 [`TaskDispatcher`]（通常是各自的进程池），任务按
//! `placement.claim` 中的池名键选中执行池。池名同时是节点配额键：Python
//! 绑定层在显式声明 `pool=` 时注入 `claim[池名] = 1`，因此路由与容量来自
//! 同一份声明（核心不引入第二套选择字段）。
//!
//! [`PoolLayout`] 是池名 → 容量与「任务属于哪个池」的唯一事实源，调度器
//! lane、Worker 票据与 dispatcher 路由都复用它。
//!
//! 选择规则：
//! - claim 中恰好命中一个已注册池名 → 该池；
//! - claim 中没有命中任何池名 → [`DEFAULT_POOL_NAME`]；
//! - claim 命中多个池名 → 配置错误（同一任务无法在多个池执行）。
//!
//! 未显式声明 pool 的普通任务不注入任何池名 claim，落到 `default` 池——
//! 与单池部署的行为一致。

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::common::{ActantError, TaskDefinition, WorkerPoolSpec};
use crate::runtime::dispatcher::{CancelFlag, TaskDispatcher};

/// 缺省执行池名。普通任务（未声明 `pool=`）路由到此池。
///
/// 单一来源是 `actant-common` 的 [`crate::common::DEFAULT_WORKER_POOL`]；
/// 名称同时是节点配额键与任务 claim 键。
pub use crate::common::DEFAULT_WORKER_POOL as DEFAULT_POOL_NAME;

/// 执行池布局：池名、容量与任务选池规则。
///
/// 构造后不可变；池容量与 `WorkerPoolSpec.workers` 一致，总和等于节点的
/// `max_concurrent_tasks`。
#[derive(Debug, Clone)]
pub struct PoolLayout {
    default_pool: String,
    capacities: BTreeMap<String, usize>,
}

impl PoolLayout {
    /// 由归一化后的池声明构造布局。
    pub fn from_specs(specs: &[WorkerPoolSpec]) -> Result<Self, ActantError> {
        let capacities = specs
            .iter()
            .map(|spec| (spec.name.clone(), spec.workers))
            .collect();
        Self::new(DEFAULT_POOL_NAME, capacities)
    }

    /// 校验并构造布局。池名唯一由 `BTreeMap` 保证；`default` 必须存在。
    pub fn new(
        default_pool: impl Into<String>,
        capacities: BTreeMap<String, usize>,
    ) -> Result<Self, ActantError> {
        let default_pool = default_pool.into();
        if capacities.is_empty() {
            return Err(ActantError::Config(
                "at least one worker pool must be configured".into(),
            ));
        }
        if !capacities.contains_key(&default_pool) {
            return Err(ActantError::Config(format!(
                "worker pools must include a '{default_pool}' pool: plain tasks (no pool=) route there"
            )));
        }
        if let Some((name, _)) = capacities.iter().find(|(_, workers)| **workers == 0) {
            return Err(ActantError::Config(format!(
                "worker pool '{name}' must have at least one worker"
            )));
        }
        Ok(Self {
            default_pool,
            capacities,
        })
    }

    /// 缺省池名。
    pub fn default_pool(&self) -> &str {
        &self.default_pool
    }

    /// 池名 → 容量。
    pub fn capacities(&self) -> &BTreeMap<String, usize> {
        &self.capacities
    }

    /// 池数量。
    pub fn len(&self) -> usize {
        self.capacities.len()
    }

    /// 是否没有池（构造保证不会为真，保留以配合 `len` 的惯用检查）。
    pub fn is_empty(&self) -> bool {
        self.capacities.is_empty()
    }

    /// 所有池容量之和（即节点总并发槽位）。
    pub fn total(&self) -> usize {
        self.capacities.values().sum()
    }

    /// 按字典序返回池名，供调度轮询使用。
    ///
    /// 迭代器可克隆：多池轮询可不分配地做「从游标开始、环绕一圈」。
    pub fn names(&self) -> impl Iterator<Item = &str> + Clone {
        self.capacities.keys().map(String::as_str)
    }

    /// 指定池的容量。
    pub fn capacity(&self, pool: &str) -> Option<usize> {
        self.capacities.get(pool).copied()
    }

    /// 解析任务的目标池。
    pub fn pool_for<'a>(&'a self, task: &'a TaskDefinition) -> Result<&'a str, ActantError> {
        let mut selected: Option<&str> = None;
        for key in task.placement.claim.keys() {
            if !self.capacities.contains_key(key) {
                continue;
            }
            let pool_name = key.as_str();
            if let Some(previous) = selected {
                return Err(ActantError::Config(format!(
                    "task '{}' claims multiple worker pools '{previous}' and '{pool_name}': \
                     a task executes in exactly one pool",
                    task.id
                )));
            }
            selected = Some(pool_name);
        }
        Ok(selected.unwrap_or(self.default_pool.as_str()))
    }
}

/// 按任务放置声明分发到对应执行池。
pub struct PooledTaskDispatcher {
    layout: Arc<PoolLayout>,
    pools: BTreeMap<String, Arc<dyn TaskDispatcher>>,
}

impl PooledTaskDispatcher {
    /// 构造池路由分发器。布局与 dispatcher 集合必须在池名/数量上一致。
    pub fn new(
        layout: Arc<PoolLayout>,
        pools: BTreeMap<String, Arc<dyn TaskDispatcher>>,
    ) -> Result<Self, ActantError> {
        if layout.capacities().len() != pools.len() {
            return Err(ActantError::Config(
                "worker pool layout and dispatcher set do not match".into(),
            ));
        }
        if let Some(name) = layout.names().find(|name| !pools.contains_key(*name)) {
            return Err(ActantError::Config(format!(
                "worker pool '{name}' has no dispatcher"
            )));
        }
        Ok(Self { layout, pools })
    }

    /// 解析任务的目标池并取对应 dispatcher。
    fn resolve(&self, task: &TaskDefinition) -> Result<&Arc<dyn TaskDispatcher>, ActantError> {
        let name = self.layout.pool_for(task)?;
        self.pools
            .get(name)
            .ok_or_else(|| ActantError::Internal(format!("worker pool '{name}' missing")))
    }
}

#[async_trait::async_trait]
impl TaskDispatcher for PooledTaskDispatcher {
    async fn dispatch(
        &self,
        task: &TaskDefinition,
        cancel_flag: CancelFlag,
        timeout: Duration,
    ) -> crate::common::Result<crate::common::TaskOutcome> {
        self.resolve(task)?
            .dispatch(task, cancel_flag, timeout)
            .await
    }

    fn shutdown(&self) {
        for dispatcher in self.pools.values() {
            dispatcher.shutdown();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{Placement, TaskId, TaskOutcome};
    use parking_lot::Mutex;

    /// 记录收到的任务 id，便于断言路由结果。
    struct RecordingDispatcher {
        name: &'static str,
        seen: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl TaskDispatcher for RecordingDispatcher {
        async fn dispatch(
            &self,
            task: &TaskDefinition,
            _cancel_flag: CancelFlag,
            _timeout: Duration,
        ) -> crate::common::Result<TaskOutcome> {
            self.seen.lock().push(format!("{}:{}", self.name, task.id));
            Ok(TaskOutcome::Completed(Vec::new()))
        }
    }

    fn task_with_claims(claims: &[(&str, u32)]) -> TaskDefinition {
        let mut placement = Placement::default();
        for (key, value) in claims {
            placement.claim.insert((*key).to_string(), *value);
        }
        TaskDefinition {
            id: TaskId::new("t-1".into()),
            name: "t".into(),
            payload: Vec::new(),
            workflow_id: None,
            target_node: None,
            origin_node: None,
            retry_policy: None,
            priority: 0,
            timeout_ms: None,
            attempt: 0,
            lease_deadline_ms: TaskDefinition::NO_LEASE,
            enqueued_at_ms: 0,
            target_endpoint_addr: None,
            origin_endpoint_addr: None,
            placement,
            pinned_target: false,
        }
    }

    fn layout() -> Arc<PoolLayout> {
        Arc::new(
            PoolLayout::new(
                DEFAULT_POOL_NAME,
                BTreeMap::from([(DEFAULT_POOL_NAME.to_string(), 1), ("gpu".to_string(), 1)]),
            )
            .unwrap(),
        )
    }

    fn dispatcher() -> (PooledTaskDispatcher, Arc<Mutex<Vec<String>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut pools: BTreeMap<String, Arc<dyn TaskDispatcher>> = BTreeMap::new();
        for name in [DEFAULT_POOL_NAME, "gpu"] {
            pools.insert(
                name.to_string(),
                Arc::new(RecordingDispatcher {
                    name: if name == DEFAULT_POOL_NAME {
                        "default"
                    } else {
                        "gpu"
                    },
                    seen: seen.clone(),
                }),
            );
        }
        (PooledTaskDispatcher::new(layout(), pools).unwrap(), seen)
    }

    #[tokio::test]
    async fn plain_task_routes_to_default_pool() {
        let (dispatcher, seen) = dispatcher();
        let task = task_with_claims(&[]);
        dispatcher
            .dispatch(&task, CancelFlag::new(), Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(&*seen.lock(), &["default:t-1"]);
    }

    #[tokio::test]
    async fn pool_claim_routes_to_named_pool() {
        let (dispatcher, seen) = dispatcher();
        let task = task_with_claims(&[("gpu", 1)]);
        dispatcher
            .dispatch(&task, CancelFlag::new(), Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(&*seen.lock(), &["gpu:t-1"]);
    }

    #[tokio::test]
    async fn non_pool_claim_key_is_ignored() {
        let (dispatcher, seen) = dispatcher();
        let task = task_with_claims(&[("disk", 2)]);
        dispatcher
            .dispatch(&task, CancelFlag::new(), Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(&*seen.lock(), &["default:t-1"]);
    }

    #[tokio::test]
    async fn multiple_pool_claims_are_rejected() {
        let (dispatcher, _seen) = dispatcher();
        let task = task_with_claims(&[(DEFAULT_POOL_NAME, 1), ("gpu", 1)]);
        let err = dispatcher
            .dispatch(&task, CancelFlag::new(), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(matches!(err, ActantError::Config(_)));
    }

    #[test]
    fn rejects_layout_without_default() {
        let capacities = BTreeMap::from([("gpu".to_string(), 1)]);
        assert!(PoolLayout::new(DEFAULT_POOL_NAME, capacities).is_err());
    }

    #[test]
    fn rejects_dispatcher_set_not_matching_layout() {
        let pools: BTreeMap<String, Arc<dyn TaskDispatcher>> = BTreeMap::from([(
            "gpu".to_string(),
            Arc::new(RecordingDispatcher {
                name: "gpu",
                seen: Arc::new(Mutex::new(Vec::new())),
            }) as Arc<dyn TaskDispatcher>,
        )]);
        assert!(PooledTaskDispatcher::new(layout(), pools).is_err());
    }
}
