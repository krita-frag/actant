//! PyO3 运行时核心与回调桥（轻量边界层）。
//!
//! 引擎实现位于 `actant-core`；此处保留：
//! - `PyRuntimeCore`：对 `runtime::Runtime` 的薄 PyO3 包装，供 Python 层持有
//! - 结果回调泵、提交通道与测试钩子等跨边界胶水

use super::error::actant_error_to_pyerr;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use pyo3::prelude::*;

use actant_core::common::{
    decode_blob_ref, encode_blob_ref, ActantConfig, ActantError, BlobRef, JournalRecord, NodeId,
    NodeStateUpdate, RetryPolicy, TaskCompletion, TaskDefinition, TaskId, WorkflowId,
    WorkflowInvocation,
};
use actant_core::runtime::builder::RuntimeBuilder;
use actant_core::runtime::events::{TapEvent, TaskLifecycleEvent, TaskResultFeed};
use tokio::sync::broadcast;

/// 结果泵的活体句柄：后续注册经它把回调追加进同一泵的 fan-out 列表。
type TaskPumpHandle =
    Option<tokio::sync::mpsc::UnboundedSender<std::sync::Arc<pyo3::Py<pyo3::PyAny>>>>;

/// 泵的 Python 回调并发上限：GIL 全局串行化使更高并发不增吞吐，只会放大
/// 持有回调载荷的内存；permits 经 spawn_blocking 闭包 Drop 归还。
const PUMP_BLOCKING_PERMITS: usize = 64;
use actant_core::common::TaskOutcome;
use actant_core::runtime::workflow::messaging::{decode, encode};
use actant_core::runtime::workflow::orchestrator::types::JournalEvent;
use actant_core::runtime::workflow::orchestrator::{
    DagSnapshot, PendingNode, WorkflowStateSummary,
};
use actant_core::runtime::workflow::worker::TaskReportVerdict;
use actant_core::runtime::workflow::{
    dag::phase_str, workflow_methods, AddNodeOutcome, Dag, DagNode, FailureStrategy, WaitCondition,
    WorkflowExecution,
};

use super::capability::PyCapabilityRuntime;

/// submit 通道容量（单条与批量共用）：满载即对提交方显式背压报错，
/// 而不是把突发提交无界堆积在内存里（OOM 放大器）。
const SUBMIT_CHANNEL_CAPACITY: usize = 4096;

/// submit 通道满载时的统一背压错误（单条与批量共用一份文案）。
fn submit_backpressure_err(bulk: bool) -> PyErr {
    let path = if bulk {
        "bulk submit queue"
    } else {
        "submit queue"
    };
    pyo3::exceptions::PyRuntimeError::new_err(format!(
        "{path} full (capacity {SUBMIT_CHANNEL_CAPACITY}); worker is backpressured — retry or raise concurrency"
    ))
}

/// 后台入队失败时把调度器**未消费**的任务结算为 Failed 终态。
///
/// 结算实现由 `actant-core` 的 `settle_unconsumed` 单点提供（与 Rust 嵌入方
/// 同一口径）；本包装只负责日志。单条与批量两个后台投递循环共用，避免一处
/// 修好、另一处漂移。
fn settle_failed(
    failure: actant_core::runtime::workflow::EnqueueFailure,
    result_feed: &TaskResultFeed,
) {
    let unconsumed = failure.unconsumed.len();
    tracing::error!(
        unconsumed,
        error = %failure.error,
        "background task enqueue failed; settling unconsumed"
    );
    actant_core::runtime::workflow::settle_unconsumed(failure, result_feed);
}

/// 结果泵的结算分片数。
///
/// Python 回调受 GIL 全局串行，分片并不增加 Python 侧吞吐；收益来自与**已释放
/// GIL 的 Rust 段**（orchestrator actor 往返、blob 落盘、ValueStore 拉取）重叠，
/// 并消除单条慢结算对所有工作流的队头阻塞。分片键优先取 `workflow_id`
/// （见 [`result_shard_key`]）：同一工作流的结果同片，可分片线程排空合并成
/// 一批；独立任务（空 workflow_id）退化为 `task_id`。同一任务的 Started 与
/// 终态恒定同片，correctness 通道的任务级 FIFO 不被破坏。
const RESULT_PUMP_SHARDS: usize = 4;

/// 每个分片的投递队列容量。分片数 × 容量与旧单泵容量同阶（256），
/// 在途结果载荷的内存上界不因分片放大。
const RESULT_PUMP_SHARD_CAPACITY: usize = 64;

/// 结果泵单个分片一次结算的最大事件数。
///
/// 分片线程在拿到首条事件后继续尝试取走队列中已到达的事件，合并成一批交给
/// Python 回调——同一批终态只做一次 orchestrator 往返与一次 journal 提交。
/// 上限与分片队列容量一致，在途结果载荷的内存上界不因合并放大。
const RESULT_PUMP_SHARD_BATCH: usize = RESULT_PUMP_SHARD_CAPACITY;

/// 结果分片键：优先 `workflow_id`，独立任务（空 workflow_id）退化为 `task_id`。
///
/// 同一工作流的全部结果落同一分片：它们在同一时段完成，合并成批后只付一次
/// fsync；同一任务的 Started 与终态也恒定同片，任务级 FIFO 不被破坏。
fn result_shard_key(workflow_id: &str, task_id: &str) -> usize {
    result_shard(if workflow_id.is_empty() {
        task_id
    } else {
        workflow_id
    })
}

/// 结果泵分片选择：FNV-1a（稳定、无额外依赖），同一 `task_id` 恒定同片。
fn result_shard(task_id: &str) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in task_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash % RESULT_PUMP_SHARDS as u64) as usize
}

use super::routing::PyRoutePolicy;
use super::types::{
    bytes_response, future_into_py_iter, PyDagNode, PyListenAddresses, PyStoreStats,
    PyTaskCompletion, PyTaskDef,
};

/// `_RuntimeCore.report_task_results_batch` 的单条输入（Python dict）。
#[derive(pyo3::FromPyObject)]
#[pyo3(from_item_all)]
struct PyTaskResultReport {
    workflow_id: String,
    task_id: String,
    state: String,
    attempt: u32,
    #[pyo3(default)]
    result: Option<Vec<u8>>,
    #[pyo3(default)]
    error: Option<String>,
}

/// 把 Python 侧的终态字符串映射为编排器可消费的 [`TaskOutcome`]。
///
/// 单条与批量上报共用，避免两条入口对非法状态给出不同的错误口径。
/// `Completed` 必须携带结果字节（空结果也要显式传 `b""`）：静默补空会让
/// "调用方漏传结果"表现为"成功的空结果"，掩盖缺陷并丢失真实载荷。
fn task_outcome_from_state(
    state: &str,
    result: Option<Vec<u8>>,
    error: Option<String>,
) -> PyResult<TaskOutcome> {
    match state {
        "Completed" => match result {
            Some(result) => Ok(TaskOutcome::Completed(result)),
            None => Err(pyo3::exceptions::PyValueError::new_err(
                "Completed report requires a result payload (pass b\"\" for empty results)",
            )),
        },
        // 编排裁决只需要可读原因；异常载荷由本地句柄持有，不经此通道。
        "Failed" => Ok(TaskOutcome::Failed {
            error: error.unwrap_or_else(|| "task failed (no detail reported)".to_string()),
            payload: Vec::new(),
        }),
        "Cancelled" => Ok(TaskOutcome::Cancelled),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown task state {other:?}: expected one of: Completed, Failed, Cancelled"
        ))),
    }
}

/// 把 Rust 裁决映射为 Python 侧字典的 `(verdict, delay_ms)`。
fn verdict_to_py(verdict: TaskReportVerdict) -> (&'static str, u64) {
    match verdict {
        TaskReportVerdict::Retry { delay_ms } => ("retry", delay_ms),
        TaskReportVerdict::FinalFailure => ("final", 0),
        // 迟到重复失败被忽略：重试在途，句柄保持等待等真实终态。
        TaskReportVerdict::Ignored => ("ignored", 0),
        // 本代结果被 fencing 拒绝：新代结果仍在途，句柄保持等待。
        TaskReportVerdict::Superseded => ("superseded", 0),
        // 淘汰守卫 / 入账类：不会再有结果帧，句柄须结算。
        TaskReportVerdict::NoAction => ("none", 0),
    }
}

/// 进程级共享 tokio runtime。
///
/// 避免一个 Python 进程内创建多个 `_RuntimeCore` 时产生多个 tokio 线程池。
/// 首个 `_RuntimeCore` 初始化时创建；后续实例复用同一 runtime，
/// 直到最后一个 `_RuntimeCore` 调用 `shutdown()` 才关闭。
///
/// 使用 `OnceLock<Result<_, String>>` 而非 `expect()`：`tokio::runtime::Runtime::new()`
/// 在 OS 资源耗尽（线程上限/OOM）时会失败，此时应将错误传播给调用方而非 panic。
/// `String` 实现了 `Clone`，使 `Result::clone()` 可用，保证 `get_or_init` 的并发安全语义。
static GLOBAL_TOKIO: OnceLock<Result<Arc<tokio::runtime::Runtime>, String>> = OnceLock::new();

fn shared_tokio_runtime() -> PyResult<Arc<tokio::runtime::Runtime>> {
    GLOBAL_TOKIO
        .get_or_init(|| {
            tokio::runtime::Runtime::new()
                .map(Arc::new)
                .map_err(|e| format!("failed to create shared tokio runtime: {e}"))
        })
        .clone()
        .map_err(ActantError::Internal)
        .map_err(actant_error_to_pyerr)
}

/// 取本节点 FailoverManager（故障注入钩子入口）。
///
/// 返回 `Result` 的 PyO3 方法不能直接返回 `Arc<FailoverManager>`（非 Python 对象），
/// 故以自由函数形式在内部使用。
#[cfg(feature = "test-support")]
fn fault_injection_target(
    runtime: Option<&Arc<actant_core::runtime::Runtime>>,
) -> PyResult<Arc<actant_core::runtime::workflow::failover::FailoverManager>> {
    runtime
        .and_then(|rt| rt.failover_manager())
        .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("runtime has no failover manager"))
}

/// 按名称解析内置远端路由策略。
///
/// `None` / `"default"` 使用 Worker 内置 [`DefaultRoutePolicy`]；
/// `"label_affinity"` 使用 [`LabelAffinityRoutePolicy`]（本地满足诉求即本地执行，
/// 否则转发标签匹配且槽位最多的 peer）。未知名称在启动时拒绝，避免静默回退。
fn route_policy_by_name(
    name: Option<&str>,
) -> PyResult<Option<Arc<dyn actant_core::runtime::workflow::RoutePolicy>>> {
    use actant_core::runtime::workflow::LabelAffinityRoutePolicy;

    match name {
        None | Some("") | Some("default") => Ok(None),
        Some("label_affinity") => Ok(Some(Arc::new(LabelAffinityRoutePolicy))),
        Some(other) => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown route_policy '{other}': expected 'default' or 'label_affinity'"
        ))),
    }
}

/// 解析 `route_policy` 参数：字符串走内置策略名，callable 走 Python 桥。
///
/// 两者都不匹配时报 `TypeError` 而不是静默回退——静默回退会让用户的策略
/// 「看起来生效了但实际没跑」，是路由问题里最难排查的一类。
fn resolve_route_policy(
    py: Python<'_>,
    value: Option<Py<PyAny>>,
) -> PyResult<Option<Arc<dyn actant_core::runtime::workflow::RoutePolicy>>> {
    use actant_core::runtime::workflow::DefaultRoutePolicy;

    let Some(value) = value else {
        return Ok(None);
    };
    let bound = value.bind(py);
    if bound.is_none() {
        return Ok(None);
    }
    if let Ok(name) = bound.extract::<String>() {
        return route_policy_by_name(Some(&name));
    }
    if bound.is_callable() {
        // 回退策略与「不注入」时 Worker 使用的内置默认一致。
        let fallback: Arc<dyn actant_core::runtime::workflow::RoutePolicy> =
            Arc::new(DefaultRoutePolicy);
        return Ok(Some(Arc::new(PyRoutePolicy::new(
            value.clone_ref(py),
            fallback,
        ))));
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "route_policy must be a string ('default' / 'label_affinity') \
         or a callable (ctx, candidates) -> decision",
    ))
}

// ---------------------------------------------------------------------------
// 统一 Runtime 核心：Python 层对 Rust `runtime::Runtime` 的薄包装
// ---------------------------------------------------------------------------

/// Python 层统一运行时核心。
///
/// 仅持有一个 `Arc<runtime::Runtime>` 与共享的 tokio runtime，所有子系统访问
/// 都通过 Rust 侧 `Runtime` 完成。capability 视图通过 `capability_runtime()` 获取，
/// 保证 `_CapabilityRuntime` 复用同一套运行时句柄。
#[pyclass(name = "_RuntimeCore")]
pub struct PyRuntimeCore {
    /// `Option` 以便 Drop 时 take 出来，在释放 GIL 的状态下显式 drop。
    /// 否则 PyRuntimeCore drop 时 GIL 被持有，iroh router / actor system 的
    /// Drop 可能阻塞等待 tokio worker，而 worker 的 pyo3_log 回调需要 GIL → 死锁。
    runtime: Option<Arc<actant_core::runtime::Runtime>>,
    tokio: Mutex<Option<Arc<tokio::runtime::Runtime>>>,
    /// `serve()` spawn 的 worker.run() 任务句柄。shutdown 时先 abort 它，
    /// 避免 worker 循环仍在使用 network 时 endpoint.close() 被调用。
    worker_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// 缓存的 endpoint_addr：节点启动后 iroh endpoint 不会变，
    /// 避免每次 submit_task 都重新执行 listen_addresses()（hex + postcard 编码）。
    /// 第一次 submit 时 lazy 计算；后续直接 clone。
    endpoint_addr_cache: parking_lot::Mutex<Option<String>>,
    /// submit_task 的后台投递通道：Python submit 只把 TaskDef 推到 channel 立即返回，
    /// 后台 tokio task 拉取并调用 `scheduler.enqueue().await`，避免每次 submit 都
    /// `tokio.block_on` 跨 GIL 同步阻塞（实测单次 block_on ~12ms）。
    /// `None` 表示 runtime 已 shutdown 或尚未 serve。
    submit_tx: parking_lot::Mutex<Option<tokio::sync::mpsc::Sender<TaskDefinition>>>,
    /// submit_tasks 的后台投递通道。
    /// 与 `submit_tx` 分离避免单条 submit 与批量 submit 互相阻塞；
    /// 后台 task 批量调用 `scheduler.enqueue_batch().await`，减少 actor 往返次数。
    submit_tasks_tx: parking_lot::Mutex<Option<tokio::sync::mpsc::Sender<Vec<TaskDefinition>>>>,
    /// submit 后台 task 句柄；shutdown 时先 close channel 再 await 它。
    submit_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// submit_tasks 后台 task 句柄；shutdown 时先 close channel 再 await 它。
    submit_tasks_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// `register_task_result_callback` spawn 的事件消费 task 句柄列表。
    ///
    /// 每次调用 `register_task_result_callback` 都会 spawn 一个独立的 tokio
    /// task 消费任务结果 correctness 通道并回调 Python callable。
    /// 句柄必须跟踪至 shutdown：abort + 限时 await，
    /// 1. shutdown 时这些 task 仍持有 `Py<PyAny>` callback 引用，阻止 Python
    ///    端对象 GC，直到 tokio runtime 关闭强制 abort。
    /// 2. 多次注册产生多个孤儿 task 同时回调同一事件，行为难以预测。
    /// 3. correctness 通道关闭后 recv 返回 None 才退出，但 callback Arc 引用
    ///    在 task 内部循环，无法被释放。
    ///
    /// shutdown 时统一 abort + 短超时 await，确保 callback 引用及时释放。
    task_result_callback_handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// shutdown 已执行：endpoint 已 close（iroh Endpoint 不可复用），serve()
    /// 不再允许重新拉起——否则得到一个 serve 返回 Ok 但永远不健康的节点。
    has_shutdown: std::sync::atomic::AtomicBool,
    /// enqueue_task_defs 溢出 drain task 的句柄：shutdown 时 abort，Drop 兜底。
    drain_handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// 结果泵的追加通道与唤醒信号。`Some` = 泵已启动；后续
    /// `register_task_result_callback` 经该通道把回调追加进同一泵的
    /// fan-out 列表（correctness 通道单消费者契约：一个泵，多回调）。
    task_result_pumps: Mutex<TaskPumpHandle>,
    /// 共享的 GIL worker 线程，用于把异步结果设置到 Python awaitable/Future。
    /// 在 `_RuntimeCore` 生命周期内保持存活，避免每次跨语言调用都重新竞争 GIL。
    gil_thread: super::thread::GilThread,
    /// payload 签名密钥（来自 `ActantConfig::payload_signing_key`）。
    ///
    /// 直接 `@task` 提交不经过 orchestrator，须在此处签名，否则
    /// `ProcessTaskDispatcher` 在启用签名时会拒绝未签名载荷。
    payload_signing_key: Vec<u8>,
}

/// 按配置的共享密钥签名任务 payload。
///
/// 空密钥时 `sign` 原样返回（禁用签名，开发/测试场景）。
fn sign_payload(key: &[u8], payload: Vec<u8>) -> Vec<u8> {
    // 按值传入：空密钥（禁用签名）时零拷贝返回，不再多一次全量复制。
    actant_core::common::payload::sign(key, payload)
}

/// `PyTaskDef` → `TaskDefinition` 的单点转换。
///
/// 独立任务的重试由 payload 头部 retries 驱动，`TaskDefinition.retry_policy`
/// 只属于编排节点；这里固定 `None`。签名在 PyO3 边界完成（直接提交不经过
/// orchestrator，启用 payload 签名的 Worker 会拒绝未签名载荷）。
fn task_def_from_py(
    task: PyTaskDef,
    node_id: &NodeId,
    endpoint_addr: String,
    signing_key: &[u8],
) -> TaskDefinition {
    TaskDefinition {
        id: TaskId::new(task.task_id),
        name: task.name,
        payload: sign_payload(signing_key, task.payload),
        workflow_id: task.workflow_id.map(WorkflowId::from),
        target_node: task.target_node.map(NodeId::new),
        origin_node: Some(node_id.clone()),
        retry_policy: None,
        priority: task.priority,
        timeout_ms: task.timeout_ms,
        attempt: 0,
        lease_deadline_ms: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: task.target_endpoint_addr,
        origin_endpoint_addr: Some(endpoint_addr),
        placement: task.placement,
        pinned_target: task.pinned_target,
    }
}

impl PyRuntimeCore {
    /// 取已启动的运行时；未启动时返回 Python `RuntimeError`。
    fn core(&self) -> PyResult<&Arc<actant_core::runtime::Runtime>> {
        self.runtime
            .as_ref()
            .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("runtime not started"))
    }

    /// 取进程级 tokio runtime 句柄；不可用时返回 Python `RuntimeError`。
    fn tokio_handle(&self) -> PyResult<Arc<tokio::runtime::Runtime>> {
        self.tokio
            .lock()
            .clone()
            .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("tokio runtime unavailable"))
    }

    /// 取已初始化的 Worker；未初始化时返回 Python `RuntimeError`。
    ///
    /// 全部 Worker 入口的单点提取：错误文案只此一份，不再分裂为
    /// "worker not initialized" / "worker not available" 两种。
    fn worker(&self) -> PyResult<&Arc<actant_core::runtime::workflow::worker::Worker>> {
        self.core()?
            .worker()
            .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("worker not initialized"))
    }

    /// `core()? + tokio 句柄 + 释放 GIL block_on` 的公共前奏。
    ///
    /// storage_stats / backup_to / backup_data_dir / dial / add_gossip_peer /
    /// discover_peers 六个入口共用：闭包在 GIL 释放状态下执行
    /// `tokio.block_on`，避免 tokio worker 的 pyo3_log 回调与持 GIL 的调用方
    /// 互等死锁。需要更大差异的入口（如 actor 往返）不强行套用本 helper。
    fn with_tokio<T, F>(&self, py: Python<'_>, f: F) -> PyResult<T>
    where
        F: FnOnce(Arc<tokio::runtime::Runtime>) -> PyResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let tokio = self.tokio_handle()?;
        py.detach(move || f(tokio))
    }
}

#[pymethods]
impl PyRuntimeCore {
    /// 启动统一运行时。
    ///
    /// 参数：
    /// - `name`: 节点 ID 字符串，省略时解析/创建 `data_dir` 下的持久
    ///   endpoint 身份（`resolve_node_id`）。
    /// - `data_dir`: 持久化目录；`None` 时回退到 `config.store.data_dir`，
    ///   二者都为空则报错（Python `Runtime` 总会传入已解析的目录）。
    /// - `config`: 配置对象（`PyActantConfig`），省略时使用默认配置。
    #[new]
    #[pyo3(signature = (name=None, data_dir=None, config=None, route_policy=None))]
    fn new(
        py: Python<'_>,
        name: Option<String>,
        data_dir: Option<String>,
        config: Option<super::config::PyActantConfig>,
        route_policy: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        let t0 = std::time::Instant::now();
        tracing::info!("PyRuntimeCore::new: start");

        // 初始化可观测性子系统：tracing subscriber（受 ACTANT_TRACING 控制）
        // 与 metrics 管道（Prometheus exporter + 可选 OTLP）。
        // 两者均为幂等：进程内首次成功初始化生效，多次调用（如一个进程创建
        // 多个 _RuntimeCore）不重建管道。
        // 失败不阻断 Runtime 构造——metrics/tracing 不可用不应使节点无法启动；
        // 错误经 tracing::error! 上报，调用方可通过 RUST_LOG=actant=error 观察。
        actant_core::observability::init();
        if let Err(e) = actant_core::metrics::init() {
            tracing::error!(error = %e, "metrics::init() failed; Prometheus /metrics endpoint will be empty");
        }

        // 使用进程级共享 tokio runtime，避免多个 `_RuntimeCore` 实例产生冗余线程池。
        let tokio = shared_tokio_runtime()?;
        tracing::info!(
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "shared tokio runtime acquired"
        );

        // 在释放 GIL 前完成 PyActantConfig → ActantConfig 转换（需访问 Python 对象）。
        let rust_config: ActantConfig = match config {
            Some(c) => ActantConfig::try_from(&c)
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?,
            None => ActantConfig::default(),
        };
        tracing::info!(
            discovery_mode = %rust_config.network.discovery_mode.as_str(),
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "config resolved"
        );
        let route_policy = resolve_route_policy(py, route_policy)?;
        let payload_signing_key = rust_config.payload_signing_key.clone();
        // 优先级由 core 的 `resolve_data_dir` 单点维护：显式 `data_dir` >
        // `config.store.data_dir`。此处提前解析是因为 `node_id` 默认值取自
        // data_dir 中的持久身份。
        let data_dir = actant_core::runtime::builder::resolve_data_dir(data_dir, &rust_config)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        // 未显式命名时用持久身份的 endpoint id：固定默认名会让集群内所有
        // 未命名节点共享同一 node_id，互相覆盖 peer 视图并串号任务。
        let node_id = match name {
            Some(n) => NodeId::new(n),
            None => actant_core::runtime::builder::resolve_node_id(&data_dir)
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?,
        };

        // 关键：释放 GIL 后再 block_on，否则 tokio worker 线程的 pyo3_log 回调
        // 需要 GIL，而 MainThread 阻塞在 block_on 持有 GIL → 死锁。
        // 这是 pytest 环境 hang 的根因（pytest 激活 DEBUG 日志使回调更频繁）。
        let t_build = std::time::Instant::now();
        tracing::info!("PyRuntimeCore::new: entering block_on(build) [GIL released]");
        let tokio_for_build = tokio.clone();
        let runtime = py
            .detach(move || {
                tokio_for_build.block_on(async {
                    let mut builder =
                        RuntimeBuilder::new(node_id, rust_config).with_data_dir(data_dir);
                    if let Some(policy) = route_policy {
                        builder = builder.with_route_policy(policy);
                    }
                    builder.build().await
                })
            })
            .map_err(actant_error_to_pyerr)?;
        tracing::info!(
            build_ms = t_build.elapsed().as_millis() as u64,
            total_ms = t0.elapsed().as_millis() as u64,
            "PyRuntimeCore::new: block_on(build) returned"
        );

        Ok(Self {
            runtime: Some(runtime),
            tokio: Mutex::new(Some(tokio)),
            worker_handle: Mutex::new(None),
            endpoint_addr_cache: parking_lot::Mutex::new(None),
            submit_tx: parking_lot::Mutex::new(None),
            submit_tasks_tx: parking_lot::Mutex::new(None),
            submit_handle: Mutex::new(None),
            submit_tasks_handle: Mutex::new(None),
            task_result_callback_handles: Mutex::new(Vec::new()),
            drain_handles: Mutex::new(Vec::new()),
            has_shutdown: std::sync::atomic::AtomicBool::new(false),
            task_result_pumps: Mutex::new(TaskPumpHandle::default()),
            gil_thread: super::thread::GilThread::new(),
            payload_signing_key,
        })
    }

    /// 返回 capability runtime 视图，与当前核心共享 tokio 与 capability 句柄。
    #[tracing::instrument(name = "py.capability_runtime", level = "debug", skip(self))]
    fn capability_runtime(&self) -> PyResult<PyCapabilityRuntime> {
        let tokio = self
            .tokio
            .lock()
            .clone()
            .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("runtime shut down"))?;
        let runtime = self.core()?;
        let r = PyCapabilityRuntime::from_runtime(runtime, tokio, self.gil_thread.clone());
        Ok(r)
    }

    /// 返回节点 ID（Actant 内部标识，可能是用户提供的 name）。
    fn node_id(&self) -> PyResult<String> {
        let runtime = self.core()?;
        Ok(runtime.node_id().to_string())
    }

    /// 返回 Worker 状态：``healthy`` / ``draining`` / ``stopped``。
    fn worker_state(&self) -> PyResult<String> {
        let runtime = self.core()?;
        Ok(runtime
            .worker()
            .map(|w| w.state().as_str().to_string())
            .unwrap_or_else(|| "stopped".to_string()))
    }

    /// 返回 iroh P2P peer ID（公钥 hex），用于 `add_gossip_peer` 与跨节点通信。
    ///
    /// 与 ``node_id`` 的区别：``node_id`` 是 Actant 内部标识，
    /// ``peer_id`` 是 iroh 网络层的公钥标识，传给对端 ``add_gossip_peer``。
    fn peer_id(&self) -> PyResult<String> {
        let runtime = self.core()?;
        Ok(runtime.network().local_peer_id().to_string())
    }

    /// 返回本节点的监听地址（用于其他节点 dial）。
    ///
    /// ``endpoint_addr`` 是完整的 iroh NodeAddr 编码（hex postcard），
    /// 传给对端 ``dial(endpoint_addr)`` 即可建立连接。
    fn listen_addresses(&self) -> PyResult<PyListenAddresses> {
        let runtime = self.core()?;
        let addrs = runtime
            .network()
            .listen_addresses()
            .map_err(actant_error_to_pyerr)?;
        Ok(PyListenAddresses::from(addrs))
    }

    /// 返回本地存储容量与使用情况快照。
    ///
    /// 供运维周期性采样；启动时已同步上报一次 ``actant.store.*`` 指标。
    fn storage_stats(&self, py: Python<'_>) -> PyResult<PyStoreStats> {
        let store = self.core()?.store().clone();
        self.with_tokio(py, move |tokio| {
            let stats = tokio
                .block_on(store.storage_stats())
                .map_err(actant_error_to_pyerr)?;
            Ok(PyStoreStats::from(stats))
        })
    }

    /// 在线备份主 Store 与 orchestrator Store 到目录，返回总字节数。
    ///
    /// 两个 LMDB 都通过各自的 backup API 复制（带 compaction），可在运行中
    /// 调用。``data_dir/blobs`` 不在本方法范围内：内容寻址目录必须停机后做
    /// 文件系统快照，在线逐文件复制可能得到半写 blob。
    #[pyo3(signature = (dest_dir))]
    fn backup_data_dir(&self, py: Python<'_>, dest_dir: String) -> PyResult<u64> {
        let runtime = self.core()?;
        let store = runtime.store().clone();
        let orchestrator_store = runtime
            .orchestrator_handle()
            .and_then(|orchestrator| orchestrator.store().clone());
        let dest = std::path::PathBuf::from(dest_dir);
        self.with_tokio(py, move |tokio| {
            tokio
                .block_on(async move {
                    std::fs::create_dir_all(&dest).map_err(|e| {
                        actant_core::common::ActantError::Storage(format!(
                            "failed to create backup directory: {e}"
                        ))
                    })?;
                    let mut total = store
                        .backup_to(dest.join(actant_core::runtime::layout::BACKUP_STORE_FILE))
                        .await?;
                    if let Some(orchestrator_store) = orchestrator_store {
                        total += orchestrator_store
                            .backup_to(
                                dest.join(actant_core::runtime::layout::BACKUP_ORCHESTRATOR_FILE),
                            )
                            .await?;
                    }
                    Ok::<u64, actant_core::common::ActantError>(total)
                })
                .map_err(actant_error_to_pyerr)
        })
    }

    /// 拨号远端节点建立直连，并自动将其加入 gossip 网络。
    ///
    /// ``addr`` 为对端 ``listen_addresses()["endpoint_addr"]`` 返回的 hex 字符串。
    /// 连接建立后，本节点会自动加入对端的 gossip topic，开始接收 P2P 消息。
    #[tracing::instrument(name = "py.dial", level = "info", skip(self, py))]
    fn dial(&self, py: Python<'_>, addr: String) -> PyResult<()> {
        let network = self.core()?.network().clone();
        self.with_tokio(py, move |tokio| {
            tokio
                .block_on(async move { network.dial(&addr).await })
                .map_err(actant_error_to_pyerr)
        })
    }

    /// 将远端节点加入 gossip 网络（仅 peer_id，不建立直连）。
    ///
    /// 用于 dial() 之后对端尚未自动加入 gossip topic 时的补充。
    /// ``peer_id`` 为对端 ``peer_id()`` 返回的 iroh 公钥 z32 字符串——
    /// **不是** ``node_id()``：显式命名节点的 node_id（如 ``"alice"``）无法
    /// 解析为 endpoint id，会得到 `invalid endpoint id` 错误。
    #[tracing::instrument(name = "py.add_gossip_peer", level = "info", skip(self, py))]
    fn add_gossip_peer(&self, py: Python<'_>, peer_id: String) -> PyResult<()> {
        let network = self.core()?.network().clone();
        self.with_tokio(py, move |tokio| {
            tokio
                .block_on(async move { network.add_gossip_peer(&peer_id).await })
                .map_err(actant_error_to_pyerr)
        })
    }

    /// 返回当前已知对等节点列表（已建立 gossip 邻居关系的节点）。
    fn discover_peers(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let network = self.core()?.network().clone();
        self.with_tokio(py, move |tokio| {
            tokio
                .block_on(async move { network.discover_peers().await })
                .map(|peers| peers.into_iter().map(|p| p.0.to_string()).collect())
                .map_err(actant_error_to_pyerr)
        })
    }

    /// 广播跨节点任务取消消息（P2P 取消广播发送端）。
    ///
    /// 通过 Iroh Gossip topic ``actant:cancel`` 广播；远端 Worker 收到后把
    /// 对应任务的 cancel_flag 置位，运行中的任务在下一个协作检查点退出。
    /// 本地取消的协作检查路径见 ``cancel_task``。
    #[tracing::instrument(name = "py.broadcast_cancel", level = "info", skip(self, py))]
    fn broadcast_cancel(
        &self,
        py: Python<'_>,
        task_id: String,
        workflow_id: String,
    ) -> PyResult<()> {
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let runtime = runtime.clone();
        let task_id_for_log = task_id.clone();
        let workflow_id_for_log = workflow_id.clone();
        py.detach(move || {
            // 取消广播是 fire-and-forget：网络层故障不应阻塞 Python 调用方，
            // cancel_flag 已在本地置位，远端任务最终会通过下次心跳感知。
            // 语义保留，但失败路径必须可观测——否则远端节点收不到取消只能
            // 等待心跳租约过期，排查时无从下手。
            let result = tokio.block_on(async move {
                // 幂等：未订阅时先订阅，确保广播可送达。subscribe 失败
                // （如 gossip actor 已 shutdown）则跳过订阅直接广播。
                if let Err(e) = runtime.subscribe_cancel().await {
                    tracing::debug!(
                        error = %e,
                        task_id = %task_id,
                        "subscribe_cancel failed before cancel broadcast; broadcasting without subscription"
                    );
                }
                runtime.broadcast_cancel(&task_id, &workflow_id).await
            });
            if let Err(e) = result {
                tracing::warn!(
                    error = %e,
                    task_id = %task_id_for_log,
                    workflow_id = %workflow_id_for_log,
                    "cancel broadcast failed; remote nodes will not observe this cancellation until the next heartbeat/lease expiry"
                );
            }
        });
        Ok(())
    }

    /// 取消指定任务：将运行中任务的 cancel_flag 置为 true。
    ///
    /// 若任务正在运行，dispatch handler 会在下次协作检查点检测到取消并退出；
    /// 若任务尚未入队或已完成，返回 ``false``。
    /// `force_after_ms` 随 Cancel 帧下发到执行进程，由子进程的
    /// `TaskContext` 在宽限到期后调用清理钩子；父进程无法代劳。
    #[pyo3(signature = (task_id, force_after_ms=0))]
    #[tracing::instrument(name = "py.cancel_task", level = "info", skip(self))]
    fn cancel_task(&self, task_id: String, force_after_ms: u32) -> PyResult<bool> {
        let worker = self.worker()?;
        Ok(worker.cancel_task(&task_id, force_after_ms))
    }

    /// 运行时更新节点状态：标签 / 配额容量 / draining。
    ///
    /// 任一参数为 ``None`` 表示保持当前值。标签随下一次心跳广播给集群；
    /// ``draining=True`` 停止接纳新任务并让远端路由跳过本节点，在途任务
    /// 继续完成；``draining=False`` 恢复。
    #[pyo3(signature = (labels=None, quotas=None, draining=None))]
    fn update_node_state(
        &self,
        labels: Option<BTreeMap<String, String>>,
        quotas: Option<BTreeMap<String, u32>>,
        draining: Option<bool>,
    ) -> PyResult<()> {
        let runtime = self.core()?;
        let update = NodeStateUpdate {
            labels,
            quotas,
            draining,
        };
        runtime
            .update_node_state(&update)
            .map_err(actant_error_to_pyerr)
    }

    /// 运行时调整 Worker 最大并发任务数（仅支持扩容），返回是否生效。
    ///
    /// Tokio Semaphore 不支持减少 permits，缩容请求返回 `False` 并记录警告。
    /// 需要缩容时重启 Worker。
    fn set_max_concurrent_tasks(&self, new_max: usize) -> PyResult<bool> {
        let worker = self.worker()?;
        Ok(worker.set_max_concurrent_tasks(new_max))
    }

    /// 返回 Worker 当前最大并发任务数。
    fn max_concurrent_tasks(&self) -> PyResult<usize> {
        let worker = self.worker()?;
        Ok(worker.max_concurrent_tasks())
    }

    /// 本节点是否处于 soft-drain（不再接收本地路由，在途任务继续完成）。
    fn is_draining(&self) -> PyResult<bool> {
        let worker = self.worker()?;
        Ok(worker.is_draining())
    }

    /// 将字节存入本节点内容寻址 blob 存储，返回 `BlobRef` wire 编码。
    ///
    /// `BlobRef.node` 记为本节点 endpoint_addr，供跨节点 [`Self::value_fetch`]
    /// 寻址。经 `ValueStore` capability 的默认 handler 调用。
    #[tracing::instrument(name = "py.value_store", level = "debug", skip(self, py, data))]
    fn value_store<'py>(&self, py: Python<'py>, data: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let network = runtime.network().clone();
        let node = self.local_endpoint_addr(py)?;
        let encoded = py
            .detach(move || {
                tokio.block_on(async move {
                    let hash = network.blob_store(data).await?;
                    encode_blob_ref(&BlobRef {
                        hash,
                        node: NodeId::new(node),
                    })
                })
            })
            .map_err(actant_error_to_pyerr)?;
        // 直接在当前 GIL 上构建 PyBytes，避免 pyo3 对返回值再做一次全量拷贝。
        bytes_response(py, encoded)
    }

    /// 按 `BlobRef` wire 编码取回值字节。
    ///
    /// 解析顺序：先本地 blob store（内容寻址下本地命中即真——Ref 在 blob 所属
    /// 节点上解析零网络；本地未命中的 `get_bytes` Err 是预期的未命中探测，
    /// 不是吞错误），未命中再按 `ref.node` 跨节点流式拉取（逐 leaf 已校验）。
    #[tracing::instrument(name = "py.value_fetch", level = "debug", skip(self, py, ref_bytes))]
    fn value_fetch<'py>(&self, py: Python<'py>, ref_bytes: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        let r = decode_blob_ref(&ref_bytes).map_err(actant_error_to_pyerr)?;
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let network = runtime.network().clone();
        let data = py
            .detach(move || {
                tokio.block_on(async move {
                    // 本地优先 + 跨节点兜底的解析逻辑只有一份实现（core 的
                    // `blobs::fetch_blob_bytes`），Rust 嵌入方与绑定层共用，
                    // 避免两侧各写一遍「先查本地再拉远端」而语义漂移。
                    actant_core::runtime::blobs::fetch_blob_bytes(network.as_ref(), &r).await
                })
            })
            .map_err(actant_error_to_pyerr)?;
        // 结果可达 MB 级：直接在当前 GIL 上构建 PyBytes，省掉 pyo3 对
        // `Vec<u8>` 返回值的第二次全量拷贝。
        bytes_response(py, data)
    }

    /// 解码 `BlobRef` wire 编码为 ``(hash_hex, node)``。
    ///
    /// 供 Python `Ref.hash` / `.node` 展示使用，避免在 Python 侧引入 postcard
    /// 解码器。
    fn value_ref_parts(&self, ref_bytes: Vec<u8>) -> PyResult<(String, String)> {
        let r = decode_blob_ref(&ref_bytes).map_err(actant_error_to_pyerr)?;
        Ok((r.hash.to_string(), r.node.as_str().to_string()))
    }

    /// 提交任务到本地 Worker 调度器执行（分布式任务提交入口）。
    ///
    /// 将 ``_TaskDef`` 转换为 Rust ``TaskDefinition`` 并入队到 Worker 的调度器。
    /// 任务由 Worker 的执行循环拉取并调用 ``task_dispatcher.dispatch()`` 执行。
    /// 完成结果通过 correctness 通道发布，Python 层通过 ``register_task_result_callback``
    /// 注册的回调接收。
    ///
    /// ``origin_node`` 自动设为本节点 ID，使远程结果投递能找到本节点。
    ///
    /// 性能路径：submit 把 `TaskDefinition` 推到后台 task 的 mpsc channel
    /// 后立即返回，避免 `block_on(scheduler.enqueue())` 跨 GIL 阻塞。
    /// `endpoint_addr` 在首次调用时 lazy 缓存（iroh endpoint 启动后不变）。
    #[tracing::instrument(name = "py.submit_task", level = "debug", skip(self, py, task), fields(task_id = %task.task_id))]
    fn submit_task(&self, py: Python<'_>, task: PyTaskDef) -> PyResult<()> {
        let runtime = self.core()?;
        let node_id = runtime.node_id().clone();

        // endpoint_addr lazy 缓存：节点启动后 iroh endpoint 不会变。
        let endpoint_addr = self.local_endpoint_addr(py)?;
        let task_def = task_def_from_py(task, &node_id, endpoint_addr, &self.payload_signing_key);

        // 通过 unbounded channel 投递给后台 task，避免 block_on 跨 GIL 同步阻塞。
        // 后台 task 在 serve() 中 spawn，调用 `scheduler.enqueue().await` 完成 actor 往返。
        let tx_guard = self.submit_tx.lock();
        let tx = tx_guard
            .as_ref()
            .ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err(
                    "submit channel not started; call serve() first",
                )
            })?
            .clone();
        // clone sender 后立即释放 lock。
        drop(tx_guard);
        tx.try_send(task_def).map_err(|e| match e {
            tokio::sync::mpsc::error::TrySendError::Full(_) => submit_backpressure_err(false),
            _ => pyo3::exceptions::PyRuntimeError::new_err(
                "submit channel closed; runtime may have shut down",
            ),
        })?;
        // 计数在入队成功后：未启动 / 转换失败 / 背压 / 关闭都不算 submitted，
        // 指标才与实际入队量一致。
        actant_core::metrics::inc_tasks_submitted();
        Ok(())
    }

    /// 批量提交任务到本地 Worker 调度器（性能优化路径）。
    ///
    /// 一次性投递多个 `TaskDefinition`，比循环调用 `submit_task` 快 10-50×。
    /// 内部通过专用 channel 把 `Vec<TaskDefinition>` 推到后台 task 异步执行
    /// `scheduler.enqueue_batch().await`，避免 `tokio.block_on` 跨 GIL 同步阻塞。
    /// 仅在批量场景下使用（如 `task.map()`）。
    #[tracing::instrument(name = "py.submit_tasks", level = "debug", skip(self, py, tasks), fields(n = tasks.len()))]
    fn submit_tasks(&self, py: Python<'_>, tasks: Vec<PyTaskDef>) -> PyResult<()> {
        let n = tasks.len();
        let runtime = self.core()?;
        let node_id = runtime.node_id().clone();
        let endpoint_addr = self.local_endpoint_addr(py)?;
        let task_defs: Vec<TaskDefinition> = tasks
            .into_iter()
            .map(|t| {
                Ok(task_def_from_py(
                    t,
                    &node_id,
                    endpoint_addr.clone(),
                    &self.payload_signing_key,
                ))
            })
            .collect::<PyResult<Vec<TaskDefinition>>>()?;
        // 通过 channel 投递给后台 task，避免 block_on 跨 GIL 同步阻塞。
        // 后台 task 在 serve() 中 spawn，调用 `scheduler.enqueue_batch().await`。
        let tx_guard = self.submit_tasks_tx.lock();
        let tx = tx_guard
            .as_ref()
            .ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err(
                    "submit tasks channel not started; call serve() first",
                )
            })?
            .clone();
        drop(tx_guard);
        tx.try_send(task_defs).map_err(|e| match e {
            tokio::sync::mpsc::error::TrySendError::Full(_) => submit_backpressure_err(true),
            _ => pyo3::exceptions::PyRuntimeError::new_err(
                "submit tasks channel closed; runtime may have shut down",
            ),
        })?;
        // 批量投递是整批一条消息：入队成功即全部 n 个入队，按实际入队数计数。
        actant_core::metrics::inc_tasks_submitted_by(n as u64);
        Ok(())
    }

    /// 创建（或重置为）一个空的持久化工作流外壳（flow 提交路径第一步）。
    ///
    /// flow 函数体的首次 `task.submit()` 前调用：以空 DAG `submit` 持久化
    /// 工作流，后续节点经 [`Self::add_workflow_node`] 增量加入。
    /// ``timeout_ms > 0`` 时经 `submit_with_timeout` 设置工作流级 deadline。
    /// ``failure_strategy`` 为 ``"fail_fast"``（默认）或 ``"continue"``。
    #[pyo3(signature = (workflow_id, failure_strategy=None, timeout_ms=0, name=None, version=0, args=None))]
    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(
        name = "py.submit_workflow",
        level = "info",
        skip(self, py),
        fields(workflow_id = %workflow_id, timeout_ms)
    )]
    fn submit_workflow(
        &self,
        py: Python<'_>,
        workflow_id: String,
        failure_strategy: Option<String>,
        timeout_ms: u64,
        name: Option<String>,
        version: u32,
        args: Option<Vec<u8>>,
    ) -> PyResult<()> {
        let mut dag = Dag::new();
        dag.failure_strategy = parse_failure_strategy(failure_strategy.as_deref())?;
        let wf = WorkflowId::from(workflow_id);
        // 提交计数由 core 的 `Orchestrator::submit` 单点递增；这里重复自增
        // 会让 Python 提交的每个工作流计两次。
        // 只有 flow 提交路径会给出 name；其余路径留空，journal 仍记录
        // “没有调用描述”，而不是伪造一个。
        let invocation = name.map(|name| WorkflowInvocation {
            workflow_id: wf.clone(),
            name,
            version,
            args: args.unwrap_or_default(),
        });
        if timeout_ms > 0 {
            let payload =
                encode(&(wf, dag, timeout_ms, invocation)).map_err(actant_error_to_pyerr)?;
            self.call_workflow_actor::<()>(py, workflow_methods::SUBMIT_WITH_TIMEOUT, payload)?;
        } else {
            let payload = encode(&(wf, dag, invocation)).map_err(actant_error_to_pyerr)?;
            self.call_workflow_actor::<()>(py, workflow_methods::SUBMIT, payload)?;
        }
        Ok(())
    }

    /// 增量加入单个 DAG 节点（flow 提交路径核心）：登记、建边、先持久化再派发，
    /// 并对重放命中返回历史状态。
    ///
    /// 三种结局（新节点 / 重放命中 / 指纹不一致抛 `FlowReplayError`）与返回
    /// dict 的字段含义见 `actant/actant.pyi` 的同名声明（生成的 API 参考页即
    /// 以此为源）。
    #[pyo3(signature = (workflow_id, node, deps))]
    #[tracing::instrument(
        name = "py.add_workflow_node",
        level = "debug",
        skip(self, py, node, deps),
        fields(workflow_id = %workflow_id, task_id = %node.task_id)
    )]
    fn add_workflow_node(
        &self,
        py: Python<'_>,
        workflow_id: String,
        node: PyDagNode,
        deps: Vec<String>,
    ) -> PyResult<Py<PyAny>> {
        // add_workflow_node 与 submit_dag 共用同一 PyDagNode 转换。
        let dag_node = dag_node_from_py(node);
        let deps: Vec<TaskId> = deps.into_iter().map(TaskId::new).collect();
        let payload = encode(&(WorkflowId::from(workflow_id), dag_node, deps))
            .map_err(actant_error_to_pyerr)?;
        let outcome: AddNodeOutcome =
            self.call_workflow_actor(py, workflow_methods::ADD_NODE, payload)?;
        let dict = pyo3::types::PyDict::new(py);
        match outcome {
            AddNodeOutcome::Created { ready } => {
                // 依赖已满足的新节点：与整图提交共用同一入队通道。
                self.enqueue_task_defs(ready.into_iter().map(|b| *b).collect())?;
                dict.set_item("created", true)?;
                dict.set_item("state", Option::<String>::None)?;
                dict.set_item("result", Option::<Vec<u8>>::None)?;
                dict.set_item("error", Option::<String>::None)?;
            }
            AddNodeOutcome::Existing {
                state,
                result,
                error,
            } => {
                dict.set_item("created", false)?;
                dict.set_item("state", state.as_str())?;
                dict.set_item("result", result)?;
                dict.set_item("error", error)?;
            }
        }
        Ok(dict.into_any().unbind())
    }

    /// 批量增量加入 DAG 节点（flow 扇出提交）。
    ///
    /// 与 :meth:`add_workflow_node` 语义一致（重放命中返回历史状态、指纹不一致
    /// 报错），但本次调用只做一次 actor 来回与一次 journal 批次——`Sync` 模式下
    /// 该批节点只付一次 fsync。返回与输入等长的 dict 列表，就绪任务定义由本
    /// 方法统一入队调度器。
    ///
    /// ``nodes`` 与 ``deps`` 必须等长且一一对应；长度不一致抛 ``ValueError``。
    /// 超过 actor 报文上限的节点集由 Python 调用方切块后多次调用。
    #[pyo3(signature = (workflow_id, nodes, deps))]
    #[tracing::instrument(
        name = "py.add_workflow_nodes",
        level = "debug",
        skip(self, py, nodes, deps),
        fields(workflow_id = %workflow_id, nodes = nodes.len())
    )]
    fn add_workflow_nodes(
        &self,
        py: Python<'_>,
        workflow_id: String,
        nodes: Vec<PyDagNode>,
        deps: Vec<Vec<String>>,
    ) -> PyResult<Py<PyAny>> {
        if nodes.len() != deps.len() {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "add_workflow_nodes: nodes ({}) and deps ({}) length mismatch",
                nodes.len(),
                deps.len()
            )));
        }
        let batch: Vec<(DagNode, Vec<TaskId>)> = nodes
            .into_iter()
            .zip(deps)
            .map(|(node, deps)| {
                (
                    dag_node_from_py(node),
                    deps.into_iter().map(TaskId::new).collect(),
                )
            })
            .collect();
        let payload =
            encode(&(WorkflowId::from(workflow_id), batch)).map_err(actant_error_to_pyerr)?;
        let outcomes: Vec<AddNodeOutcome> =
            self.call_workflow_actor(py, workflow_methods::ADD_NODES, payload)?;
        let list = pyo3::types::PyList::empty(py);
        let mut ready = Vec::new();
        for outcome in outcomes {
            let dict = pyo3::types::PyDict::new(py);
            match outcome {
                AddNodeOutcome::Created { ready: definition } => {
                    if let Some(definition) = definition {
                        ready.push(*definition);
                    }
                    dict.set_item("created", true)?;
                    dict.set_item("state", Option::<String>::None)?;
                    dict.set_item("result", Option::<Vec<u8>>::None)?;
                    dict.set_item("error", Option::<String>::None)?;
                }
                AddNodeOutcome::Existing {
                    state,
                    result,
                    error,
                } => {
                    dict.set_item("created", false)?;
                    dict.set_item("state", state.as_str())?;
                    dict.set_item("result", result)?;
                    dict.set_item("error", error)?;
                }
            }
            list.append(dict)?;
        }
        // journal-first：整批已在 actor 内落盘，才把就绪任务交给调度器。
        self.enqueue_task_defs(ready)?;
        Ok(list.into_any().unbind())
    }

    /// 整图提交并启动：一次写入内完成登记、封口、置 Running，并把根任务入队。
    ///
    /// 与「``submit_workflow`` + 逐节点 ``add_workflow_node``」的区别：
    ///
    /// - journal 只有一个批次，N 节点图恒为一次 ``append_events``（不再逐节点
    ///   一次 fsync）；
    /// - 图在执行前完整可见（取消/可视化/静态 DAG 调度）；
    /// - 崩溃窗口不存在「已登记未启动」的中间态：要么没提交，要么按
    ///   Running + Pending 重派发。
    ///
    /// ``nodes`` 是 ``_DagNode`` 列表，``edges`` 为 ``(from, to)`` 依赖边。
    /// 节点 id 与边必须自洽（重复 id、未知端点都会报错）；载荷由调用方构造，
    /// 内核不解析——需要按 task 与参数生成载荷时用 ``actant.workflow.DagNodeSpec``。
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (workflow_id, nodes, edges, failure_strategy=None, timeout_ms=0, semantics=None))]
    #[tracing::instrument(
        name = "py.submit_dag",
        level = "debug",
        skip(self, py, nodes),
        fields(workflow_id = %workflow_id, nodes = nodes.len(), edges = edges.len())
    )]
    fn submit_dag(
        &self,
        py: Python<'_>,
        workflow_id: String,
        nodes: Vec<PyDagNode>,
        edges: Vec<(String, String)>,
        failure_strategy: Option<String>,
        timeout_ms: u64,
        semantics: Option<String>,
    ) -> PyResult<()> {
        let mut dag = Dag::new();
        dag.failure_strategy = parse_failure_strategy(failure_strategy.as_deref())?;
        dag.graph_semantics = match semantics.as_deref() {
            None => actant_core::runtime::workflow::GraphSemanticsSpec::default(),
            Some(spec) => actant_core::runtime::workflow::GraphSemanticsSpec::parse(spec)
                .ok_or_else(|| {
                    pyo3::exceptions::PyValueError::new_err(format!(
                        "invalid graph semantics {spec:?}: expected \"all_of\", \"any_of\", \
                         \"quorum:<k>\" or \"named:<name>\""
                    ))
                })?,
        };
        for node in nodes {
            dag.add_node(dag_node_from_py(node))
                .map_err(actant_error_to_pyerr)?;
        }
        for (from, to) in edges {
            dag.add_edge(TaskId::new(from), TaskId::new(to))
                .map_err(actant_error_to_pyerr)?;
        }

        let wf = WorkflowId::from(workflow_id);
        // 0 表示无工作流级 deadline（与 `submit_workflow` 同语义）。
        let timeout = (timeout_ms > 0).then_some(timeout_ms);
        let request = encode(&(wf, dag, timeout)).map_err(actant_error_to_pyerr)?;
        // actor 报文受 `MAX_DECODE_SIZE` 限制：超限会在 actor 解码阶段被拒，
        // 错误信息不指向「图太大」。在提交侧提前给出可操作提示。
        if request.len() > actant_core::common::MAX_DECODE_SIZE {
            return Err(actant_error_to_pyerr(ActantError::Config(format!(
                "declared DAG serializes to {} bytes, exceeding the {} byte actor message \
                 limit; split it into several workflows or use the incremental flow API",
                request.len(),
                actant_core::common::MAX_DECODE_SIZE
            ))));
        }
        let roots: Vec<TaskDefinition> =
            self.call_workflow_actor(py, workflow_methods::SUBMIT_DAG, request)?;
        self.enqueue_task_defs(roots)
    }

    /// 取消整个工作流（flow 失败兜底路径）。
    ///
    /// 将工作流及运行中任务置为 Cancelled 终态；已终态的工作流为幂等 no-op。
    #[tracing::instrument(name = "py.cancel_workflow", level = "info", skip(self, py), fields(workflow_id = %workflow_id))]
    fn cancel_workflow(&self, py: Python<'_>, workflow_id: String) -> PyResult<()> {
        let payload = encode(&WorkflowId::from(workflow_id)).map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor::<()>(py, workflow_methods::CANCEL_WORKFLOW, payload)?;
        Ok(())
    }

    /// 以 Failed 终态结束工作流并保留错误（flow 函数体异常收尾）。
    ///
    /// 与 ``cancel_workflow`` 的区别：失败保留真实错误串，不把业务异常
    /// 伪装成取消。已终态的工作流为幂等 no-op。
    #[tracing::instrument(name = "py.fail_workflow", level = "info", skip(self, py), fields(workflow_id = %workflow_id))]
    fn fail_workflow(&self, py: Python<'_>, workflow_id: String, error: String) -> PyResult<()> {
        let payload =
            encode(&(WorkflowId::from(workflow_id), error)).map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor::<()>(py, workflow_methods::FAIL_WORKFLOW, payload)?;
        Ok(())
    }

    /// 删除工作流（运维清理）。
    ///
    /// 从内存与持久化存储中移除该工作流的全部状态（DAG/execution/pending/
    /// 结果/等待点/信号缓冲/事件水位）。与 `completed_retention_count` 的
    /// 自动淘汰互补，供手动清理已完成/孤儿工作流。幂等：工作流不存在时为
    /// no-op。注意：运行中的工作流删除后其任务结果将不可恢复。
    #[tracing::instrument(name = "py.delete_workflow", level = "info", skip(self, py), fields(workflow_id = %workflow_id))]
    fn delete_workflow(&self, py: Python<'_>, workflow_id: String) -> PyResult<()> {
        let payload = encode(&WorkflowId::from(workflow_id)).map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor::<()>(py, workflow_methods::DELETE_WORKFLOW, payload)?;
        Ok(())
    }

    /// 注册持久化等待点：把 `(workflow_id, wait_key, 条件)` 写入历史/快照，
    /// 条件满足时追加唤醒事件。幂等：同 `wait_key` 重复注册为 no-op。
    ///
    /// 各 `kind` 的参数要求与异常见 `actant/actant.pyi` 的同名声明。
    #[pyo3(signature = (workflow_id, wait_key, kind, name=None, deadline_ms=0))]
    #[tracing::instrument(
        name = "py.register_wait_point",
        level = "debug",
        skip(self, py),
        fields(workflow_id = %workflow_id, wait_key = %wait_key, kind = %kind)
    )]
    fn register_wait_point(
        &self,
        py: Python<'_>,
        workflow_id: String,
        wait_key: String,
        kind: String,
        name: Option<String>,
        deadline_ms: u64,
    ) -> PyResult<()> {
        let condition = match kind.as_str() {
            "signal" => WaitCondition::Signal {
                name: name.unwrap_or_else(|| wait_key.clone()),
            },
            "timer" => {
                if deadline_ms == 0 {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "register_wait_point: kind=\"timer\" requires deadline_ms > 0 \
                         (absolute epoch milliseconds)",
                    ));
                }
                WaitCondition::Timer { deadline_ms }
            }
            // 挂起条件。等待显式恢复（`resume_suspended`），与 `signal` 的区别是
            // 语义来源——signal 等业务事件，suspend 等操作员的恢复指令。
            "suspend" => WaitCondition::Suspend,
            other => {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "register_wait_point: unknown kind {other:?}: expected \"signal\", \
                     \"timer\" or \"suspend\""
                )))
            }
        };
        let payload = encode(&(WorkflowId::from(workflow_id), wait_key, condition))
            .map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor::<()>(py, workflow_methods::REGISTER_WAIT_POINT, payload)?;
        Ok(())
    }

    /// 递交信号唤醒 `wait_key` 对应的等待点（Signals 出口）。
    ///
    /// 返回值语义（`bytes` / `None`）、缓冲的闩锁行为与终态不报错的理由见
    /// `actant/actant.pyi` 的同名声明。`payload` 的 `None` 与空 `bytes` 等价
    /// （`unwrap_or_default` 归一为空），与 `.pyi` 声明的默认值 ``b""`` 一致。
    #[tracing::instrument(
        name = "py.signal_wait_point",
        level = "debug",
        skip(self, py, payload),
        fields(workflow_id = %workflow_id, wait_key = %wait_key)
    )]
    #[pyo3(signature = (workflow_id, wait_key, payload=None))]
    fn signal_wait_point(
        &self,
        py: Python<'_>,
        workflow_id: String,
        wait_key: String,
        payload: Option<Vec<u8>>,
    ) -> PyResult<Option<Vec<u8>>> {
        let frame = encode(&(
            WorkflowId::from(workflow_id),
            wait_key,
            payload.unwrap_or_default(),
        ))
        .map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor(py, workflow_methods::SIGNAL_WAIT_POINT, frame)
    }

    /// 恢复挂起：唤醒该工作流所有 `kind="suspend"` 且仍在等待的等待点，返回
    /// 唤醒数量（重复调用返回 0）。
    ///
    /// 只唤醒 `Suspend` 条件，不触碰 `signal` / `timer`——恢复指令不得冒名顶替
    /// 业务信号；按 `workflow_id` 而非按键唤醒，调用方无需知道挂起点的内部键。
    /// 语义见 `actant/actant.pyi` 的同名声明。
    #[tracing::instrument(
        name = "py.resume_suspended",
        level = "info",
        skip(self, py),
        fields(workflow_id = %workflow_id)
    )]
    fn resume_suspended(&self, py: Python<'_>, workflow_id: String) -> PyResult<usize> {
        let payload = encode(&WorkflowId::from(workflow_id)).map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor(py, workflow_methods::RESUME_SUSPENDED, payload)
    }

    /// 解析（首次记录 / 重放命中）确定性上下文值：首次返回 `candidate` 并写历史，
    /// 重放返回历史值；同 `key` 的历史记录是另一种 `kind` 时抛 `FlowReplayError`。
    ///
    /// 参数与返回见 `actant/actant.pyi` 的同名声明。
    #[pyo3(signature = (workflow_id, key, kind, candidate))]
    #[tracing::instrument(
        name = "py.resolve_context_value",
        level = "debug",
        skip(self, py, candidate),
        fields(workflow_id = %workflow_id, key = %key, kind = %kind)
    )]
    fn resolve_context_value(
        &self,
        py: Python<'_>,
        workflow_id: String,
        key: String,
        kind: String,
        candidate: Vec<u8>,
    ) -> PyResult<Vec<u8>> {
        let payload = encode(&(WorkflowId::from(workflow_id), key, kind, candidate))
            .map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor(py, workflow_methods::RESOLVE_CONTEXT_VALUE, payload)
    }

    /// 只读查询已记录的上下文值：未记录返回 `None` 且**不写历史**（用于探测
    /// 可能不存在的记录，对比 `resolve_context_value`）。
    #[pyo3(signature = (workflow_id, key))]
    #[tracing::instrument(
        name = "py.get_context_value",
        level = "debug",
        skip(self, py),
        fields(workflow_id = %workflow_id, key = %key)
    )]
    fn get_context_value(
        &self,
        py: Python<'_>,
        workflow_id: String,
        key: String,
    ) -> PyResult<Option<Vec<u8>>> {
        let payload =
            encode(&(WorkflowId::from(workflow_id), key)).map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor(py, workflow_methods::GET_CONTEXT_VALUE, payload)
    }

    /// 阻塞等待等待点条件满足（flow 体 park 原语）。
    ///
    /// 本方法**不经 actor 消息循环**：actor 单线程顺序处理消息，在
    /// `handle_message` 内阻塞会让整个 WorkflowActor 停摆；这里改持编排器只读
    /// 句柄（与 actor 共享同一份状态）在 actor 之外 park。
    ///
    /// 调用方必须先 `register_wait_point`（本方法只负责 park）。语义与返回值见
    /// `actant/actant.pyi` 的同名声明。
    #[pyo3(signature = (workflow_id, wait_key, timeout_ms=0))]
    #[tracing::instrument(
        name = "py.wait_wait_point",
        level = "debug",
        skip(self, py),
        fields(workflow_id = %workflow_id, wait_key = %wait_key, timeout_ms)
    )]
    fn wait_wait_point(
        &self,
        py: Python<'_>,
        workflow_id: String,
        wait_key: String,
        timeout_ms: u64,
    ) -> PyResult<Option<Vec<u8>>> {
        let runtime = self.core()?;
        let Some(orchestrator) = runtime.orchestrator_handle().cloned() else {
            return Ok(None);
        };
        let tokio = self.tokio_handle()?;
        let wf = WorkflowId::from(workflow_id);
        let rx = orchestrator.register_wait_point_waiter(wf, &wait_key);
        // 阻塞期间释放 GIL：否则 tokio worker 的 pyo3_log 回调会与持 GIL 的
        // 调用方互等（与 call_workflow_actor / report_task_results_batch 同一考量）。
        let outcome = py.detach(move || {
            tokio.block_on(async move {
                if timeout_ms == 0 {
                    rx.await.ok()
                } else {
                    match tokio::time::timeout(std::time::Duration::from_millis(timeout_ms), rx)
                        .await
                    {
                        Ok(Ok(payload)) => Some(payload),
                        // 超时，或等待者被移除（sender 提前 drop）→ 无可交付结果。
                        _ => None,
                    }
                }
            })
        });
        Ok(outcome)
    }

    /// 非阻塞等待等待点条件满足（asyncio 版本）：返回解析为 `bytes` 或 `None`
    /// 的 awaitable，等待期间不占线程、不阻塞 event loop，等待者仍在 actor 之外
    /// 注册。语义与 `wait_wait_point` 一致。
    ///
    /// 取消语义：Python 侧放弃等待（``cancel()``，含 ``wait_for`` 超时）时，
    /// Future 终态回调立即结束底层等待 future 并 drop waiter 接收端。等待点
    /// 注册表无法主动移除该注册项，但注册项随残留 sender 的 closed 状态被
    /// crates 侧惰性回收：下次同键注册直接替换残留条目，signal/timer 触发时
    /// fire 移除，工作流删除/淘汰与运行时关停时整体清理——等待项生命周期
    /// 严格随工作流，取消后不泄漏，也不阻塞同键的后续等待（见
    /// `WaiterRegistry::register` 的残留条目替换）。
    #[pyo3(signature = (workflow_id, wait_key, timeout_ms=0))]
    #[tracing::instrument(
        name = "py.wait_wait_point_async",
        level = "debug",
        skip(self, py),
        fields(workflow_id = %workflow_id, wait_key = %wait_key, timeout_ms)
    )]
    fn wait_wait_point_async<'py>(
        &self,
        py: Python<'py>,
        workflow_id: String,
        wait_key: String,
        timeout_ms: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let handle = tokio.handle().clone();
        // Python 侧放弃等待的信令：Future 终态回调发送一次，等待 future 的
        // 取消臂据此立即结束并释放 waiter 注册。
        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
        let Some(orchestrator) = runtime.orchestrator_handle().cloned() else {
            // 无编排器：无可等待对象，立即以 `None` resolve（行为不变）。
            return future_into_py_iter(
                py,
                handle,
                &self.gil_thread,
                std::future::ready(None),
                encode_wait_payload,
                Some(cancel_tx),
            );
        };
        let wf = WorkflowId::from(workflow_id);
        let rx = orchestrator.register_wait_point_waiter(wf, &wait_key);
        let fut = async move {
            // 取消臂：`Ok(())` = Python 侧已放弃等待；`Err(_)` = 发送端被丢弃
            // （同步回退路径没有可观察的取消面）→ 本臂永久挂起，退化为纯等待。
            let cancel_wait = async {
                match cancel_rx.await {
                    Ok(()) => {}
                    Err(_) => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                payload = async {
                    if timeout_ms == 0 {
                        rx.await.ok()
                    } else {
                        match tokio::time::timeout(
                            std::time::Duration::from_millis(timeout_ms),
                            rx,
                        )
                        .await
                        {
                            Ok(Ok(payload)) => Some(payload),
                            // 超时，或等待者被移除（sender 提前 drop）→ 无可交付结果。
                            _ => None,
                        }
                    }
                } => payload,
                // Python 侧已放弃等待：立即结束。rx 随落选的等待分支一并 drop，
                // 注册表残留条目按方法 docstring 所述惰性回收；输出 `None` 由
                // Future 的 done 守卫丢弃，不会写回已取消 Future。
                _ = cancel_wait => None,
            }
        };
        future_into_py_iter(
            py,
            handle,
            &self.gil_thread,
            fut,
            encode_wait_payload,
            Some(cancel_tx),
        )
    }

    /// 封口工作流节点集（flow 函数体返回信号）。
    ///
    /// 封口后 orchestrator 才允许工作流终态判定；全部任务已终态时立即收尾。
    #[tracing::instrument(name = "py.seal_workflow", level = "debug", skip(self, py), fields(workflow_id = %workflow_id))]
    fn seal_workflow(&self, py: Python<'_>, workflow_id: String) -> PyResult<()> {
        let payload = encode(&WorkflowId::from(workflow_id)).map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor::<()>(py, workflow_methods::SEAL_WORKFLOW, payload)?;
        Ok(())
    }

    /// 批量上报本地 flow 任务的终态结果（由 Python 结果泵按批调用）。
    ///
    /// 一次 actor 调用结算整批终态：orchestrator 在同一 journal 作用域内推进，
    /// 事件合并成一次 `append_events`，`Sync` 模式下每批只付一次 fsync。
    /// 返回与输入等长的 ``[{"verdict", "delay_ms"}]``，顺序一一对应；某条
    /// 结果上报失败时该位置为 ``"none"``（无裁决，调用方按无后续帧结算）。
    ///
    /// 每个字典的字段为：
    /// ``workflow_id`` / ``task_id`` / ``state`` / ``attempt`` / ``result`` /
    /// ``error``。
    ///
    /// Raises:
    ///     ValueError: 任一条目的 ``state`` 不是已知终态，或 ``Completed``
    ///         未携带 ``result``（fail-fast）。
    ///     RuntimeError: Runtime 未启动或 Worker 未初始化。
    #[tracing::instrument(
        name = "py.report_task_results_batch",
        level = "debug",
        skip(self, py, reports),
        fields(count = reports.len())
    )]
    fn report_task_results_batch(
        &self,
        py: Python<'_>,
        reports: Vec<PyTaskResultReport>,
    ) -> PyResult<Py<PyAny>> {
        let worker = self.worker()?.clone();
        let tokio = self.tokio_handle()?;
        let mut results = Vec::with_capacity(reports.len());
        for report in reports {
            let outcome = task_outcome_from_state(&report.state, report.result, report.error)?;
            results.push((
                WorkflowId::from(report.workflow_id),
                TaskId::new(report.task_id),
                outcome,
                report.attempt,
            ));
        }
        let verdicts = py
            .detach(move || tokio.block_on(worker.report_task_results_batch(results)))
            .map_err(actant_error_to_pyerr)?;
        let list = pyo3::types::PyList::empty(py);
        for verdict in verdicts {
            let (verdict_str, delay_ms) = verdict_to_py(verdict);
            let dict = pyo3::types::PyDict::new(py);
            dict.set_item("verdict", verdict_str)?;
            dict.set_item("delay_ms", delay_ms)?;
            list.append(dict)?;
        }
        Ok(list.into_any().unbind())
    }

    /// 查询指定工作流的持久化执行状态。
    ///
    /// 返回 dict（``workflow_id``/``state``/``tasks``/``succeeded_count``/
    /// ``total_count``/``failure_strategy``/``error``）或 ``None``（工作流不存在）。
    /// ``tasks`` 为 ``{task_id: {state, result, error, retry_count, attempt}}``。
    #[tracing::instrument(name = "py.get_workflow_state", level = "debug", skip(self, py), fields(workflow_id = %workflow_id))]
    fn get_workflow_state(&self, py: Python<'_>, workflow_id: String) -> PyResult<Py<PyAny>> {
        let payload =
            encode(&WorkflowId::from(workflow_id.clone())).map_err(actant_error_to_pyerr)?;
        let state: Option<WorkflowExecution> =
            self.call_workflow_actor(py, workflow_methods::GET_STATE, payload)?;
        let Some(exec) = state else {
            return Ok(py.None());
        };
        let dict = pyo3::types::PyDict::new(py);
        dict.set_item("workflow_id", exec.workflow_id.as_str())?;
        dict.set_item("state", exec.state.as_str())?;
        let tasks = pyo3::types::PyDict::new(py);
        for (tid, ts) in &exec.tasks {
            let task = pyo3::types::PyDict::new(py);
            task.set_item("state", ts.state.as_str())?;
            task.set_item("result", ts.result.as_deref().cloned())?;
            task.set_item("error", ts.error.clone())?;
            task.set_item("retry_count", ts.retry_count())?;
            task.set_item("attempt", ts.attempt())?;
            tasks.set_item(tid.as_str(), task)?;
        }
        dict.set_item("tasks", tasks)?;
        dict.set_item("succeeded_count", exec.succeeded_count())?;
        dict.set_item("total_count", exec.total_count())?;
        dict.set_item("failure_strategy", exec.failure_strategy.as_str())?;
        dict.set_item("error", exec.error.clone())?;
        Ok(dict.into_any().unbind())
    }

    /// 查询工作流状态**摘要**（不含任务结果），供轮询终态使用。
    ///
    /// 两个查询面的分工与轮询成本见 `docs/architecture/execution-model.md`
    /// 「状态查询的两个面」；返回字段见 `actant/actant.pyi` 的同名声明。
    #[tracing::instrument(name = "py.get_workflow_state_summary", level = "debug", skip(self, py), fields(workflow_id = %workflow_id))]
    fn get_workflow_state_summary(
        &self,
        py: Python<'_>,
        workflow_id: String,
    ) -> PyResult<Py<PyAny>> {
        let payload =
            encode(&WorkflowId::from(workflow_id.clone())).map_err(actant_error_to_pyerr)?;
        let summary: Option<WorkflowStateSummary> =
            self.call_workflow_actor(py, workflow_methods::GET_STATE_SUMMARY, payload)?;
        let Some(summary) = summary else {
            return Ok(py.None());
        };
        let dict = pyo3::types::PyDict::new(py);
        dict.set_item("workflow_id", summary.workflow_id)?;
        dict.set_item("state", summary.state)?;
        dict.set_item("failure_strategy", summary.failure_strategy)?;
        dict.set_item("error", summary.error)?;
        dict.set_item("succeeded_count", summary.succeeded_count)?;
        dict.set_item("total_count", summary.total_count)?;
        Ok(dict.into_any().unbind())
    }

    /// 查询指定工作流的 DAG **结构**（节点 / 边 / 重试策略，不含 payload）。
    ///
    /// 字段与「为何一并暴露 `default_retry_policy`」见 `actant/actant.pyi` 的同名
    /// 声明；需要任务结果用 `get_workflow_state`。
    #[tracing::instrument(name = "py.get_dag", level = "debug", skip(self, py), fields(workflow_id = %workflow_id))]
    fn get_dag(&self, py: Python<'_>, workflow_id: String) -> PyResult<Py<PyAny>> {
        let payload = encode(&WorkflowId::from(workflow_id)).map_err(actant_error_to_pyerr)?;
        let snapshot: Option<DagSnapshot> =
            self.call_workflow_actor(py, workflow_methods::GET_DAG, payload)?;
        let Some(snap) = snapshot else {
            return Ok(py.None());
        };
        let dict = pyo3::types::PyDict::new(py);
        dict.set_item("workflow_id", snap.workflow_id)?;
        dict.set_item("failure_strategy", snap.failure_strategy)?;
        dict.set_item(
            "default_retry_policy",
            retry_policy_to_py(py, snap.default_retry_policy.as_ref())?,
        )?;
        let nodes = pyo3::types::PyList::new(py, [] as [Py<PyAny>; 0])?;
        for n in &snap.nodes {
            let node = pyo3::types::PyDict::new(py);
            node.set_item("task_id", &n.task_id)?;
            node.set_item("name", &n.name)?;
            node.set_item("deps", &n.deps)?;
            node.set_item("timeout_ms", n.timeout_ms)?;
            node.set_item("priority", n.priority)?;
            node.set_item(
                "retry_policy",
                retry_policy_to_py(py, n.retry_policy.as_ref())?,
            )?;
            nodes.append(node)?;
        }
        dict.set_item("nodes", nodes)?;
        let edges = pyo3::types::PyList::new(py, [] as [Py<PyAny>; 0])?;
        for e in &snap.edges {
            let edge = pyo3::types::PyDict::new(py);
            edge.set_item("from", &e.from)?;
            edge.set_item("to", &e.to)?;
            edges.append(edge)?;
        }
        dict.set_item("edges", edges)?;
        Ok(dict.into_any().unbind())
    }

    /// 读取工作流的事件历史（审计出口）：`kind` / `task_id` / `error` 由 Rust
    /// 解出供筛选，`payload` 保持不透明原始字节。
    ///
    /// 游标 `after` 的精确续读方式与「无 event_log 时返回空列表」见
    /// `actant/actant.pyi` 的同名声明。
    #[tracing::instrument(name = "py.get_workflow_history", level = "debug", skip(self, py), fields(workflow_id = %workflow_id))]
    // 显式签名：`after` 必须**可选且仅关键字**，与 `actant.pyi` 的声明一致
    // （缺省时 PyO3 会把它变成必填位置参数，存根因此撒谎）。
    #[pyo3(signature = (workflow_id, *, after=None))]
    fn get_workflow_history(
        &self,
        py: Python<'_>,
        workflow_id: String,
        after: Option<(u64, u64, u32)>,
    ) -> PyResult<Py<PyAny>> {
        let entries = self.fetch_journal_entries(py, workflow_id, after)?;

        let list = pyo3::types::PyList::new(py, [] as [Py<PyAny>; 0])?;
        for (id, raw) in &entries {
            let item = pyo3::types::PyDict::new(py);
            item.set_item("sequence", id.sequence)?;
            item.set_item("timestamp_ns", id.timestamp.wall_time())?;
            item.set_item("logical", id.timestamp.logical())?;
            item.set_item("payload", pyo3::types::PyBytes::new(py, raw))?;
            match postcard::from_bytes::<JournalEvent>(raw) {
                Ok(ev) => {
                    item.set_item("kind", ev.kind_pascal())?;
                    item.set_item("task_id", ev.task_id().map(|t| t.to_string()))?;
                    item.set_item("error", ev.error().map(|s| s.to_string()))?;
                }
                Err(_) => {
                    // 解码失败（历史格式变更）仍回传字节，但观测字段为 None。
                    item.set_item("kind", py.None())?;
                    item.set_item("task_id", py.None())?;
                    item.set_item("error", py.None())?;
                }
            }
            list.append(item)?;
        }
        Ok(list.into_any().unbind())
    }

    /// 返回工作流的稳定 journal（跨语言消费面）：每项含固定字段，并按事件类型
    /// 附带 `condition` / `invocation`。
    ///
    /// `limit = Some(n)` 时取返回集的**尾部 n 条**（最近的事件；事件日志按
    /// HLC + sequence 升序回读），`None` 全量——诊断端点据此避免对每个工作流
    /// 全量拉取 journal 造成内存尖峰。字段清单、未知 kind 的容忍要求与
    /// `evicted` 的非末位性质见 `actant/actant.pyi` 的同名声明。
    #[pyo3(signature = (workflow_id, *, after=None, limit=None))]
    fn get_workflow_journal(
        &self,
        py: Python<'_>,
        workflow_id: String,
        after: Option<(u64, u64, u32)>,
        limit: Option<usize>,
    ) -> PyResult<Py<PyAny>> {
        let mut entries = self.fetch_journal_entries(py, workflow_id, after)?;
        if let Some(limit) = limit {
            // 尾部截断：`after` 游标先行生效，`limit` 作用于其后的读取结果。
            let skip = entries.len().saturating_sub(limit);
            entries.drain(..skip);
        }

        let list = pyo3::types::PyList::new(py, [] as [Py<PyAny>; 0])?;
        for (id, raw) in &entries {
            let item = pyo3::types::PyDict::new(py);
            item.set_item("seq", id.sequence)?;
            item.set_item("timestamp_ns", id.timestamp.wall_time())?;
            item.set_item("logical", id.timestamp.logical())?;
            match postcard::from_bytes::<JournalEvent>(raw) {
                Ok(ev) => {
                    let record = JournalRecord {
                        seq: id.sequence,
                        timestamp_ns: id.timestamp.wall_time(),
                        event: ev,
                    };
                    let ev = &record.event;
                    item.set_item("kind", ev.kind())?;
                    item.set_item("workflow_id", ev.workflow_id().as_str())?;
                    item.set_item("task_id", ev.task_id())?;
                    item.set_item("wait_key", ev.wait_key())?;
                    item.set_item("error", ev.error())?;
                    item.set_item(
                        "payload",
                        ev.payload_bytes().map(|b| pyo3::types::PyBytes::new(py, b)),
                    )?;
                    item.set_item(
                        "condition",
                        ev.condition()
                            .map(actant_core::common::journal::wait_condition_label),
                    )?;
                    match ev {
                        JournalEvent::Submitted {
                            invocation: Some(inv),
                            ..
                        } => item.set_item("invocation", invocation_to_py(py, inv)?)?,
                        _ => item.set_item("invocation", py.None())?,
                    }
                }
                Err(e) => {
                    // 历史格式变更时保留位置但标记不可解码，避免静默跳过。
                    item.set_item("kind", "undecodable")?;
                    item.set_item("workflow_id", py.None())?;
                    item.set_item("task_id", py.None())?;
                    item.set_item("wait_key", py.None())?;
                    item.set_item("error", e.to_string())?;
                    item.set_item("payload", py.None())?;
                    item.set_item("condition", py.None())?;
                    item.set_item("invocation", py.None())?;
                }
            }
            list.append(item)?;
        }
        Ok(list.into_any().unbind())
    }

    /// 返回工作流的提交描述（`JournalEvent::Submitted` 中的 invocation）。
    ///
    /// 无 invocation（旧记录或非 flow 提交）时返回 ``None``。
    fn get_workflow_invocation(&self, py: Python<'_>, workflow_id: String) -> PyResult<Py<PyAny>> {
        let entries = self.fetch_journal_entries(py, workflow_id, None)?;
        for (_, raw) in &entries {
            if let Ok(JournalEvent::Submitted {
                invocation: Some(inv),
                ..
            }) = postcard::from_bytes::<JournalEvent>(raw)
            {
                return invocation_to_py(py, &inv);
            }
        }
        Ok(py.None())
    }

    /// 返回工作流 ID 列表。
    ///
    /// `include_archived=False` 仅返回内存中活跃（已提交未淘汰）的工作流；
    /// `True` 额外遍历存储（``STORE_KEY_DAG`` 前缀），含已完成/历史工作流。
    #[tracing::instrument(name = "py.list_workflows", level = "debug", skip(self, py))]
    #[pyo3(signature = (include_archived = false))]
    fn list_workflows(&self, py: Python<'_>, include_archived: bool) -> PyResult<Vec<String>> {
        let method = if include_archived {
            workflow_methods::ALL_WORKFLOW_IDS
        } else {
            workflow_methods::ACTIVE_WORKFLOW_IDS
        };
        let ids: Vec<WorkflowId> = self.call_workflow_actor(py, method, Vec::new())?;
        Ok(ids.into_iter().map(|id| id.as_str().to_string()).collect())
    }

    /// 枚举当前在线的 peer 节点（节点可见性）。
    ///
    /// 返回 dict 列表，每项为 ``node_id`` / ``endpoint`` / ``available_slots`` /
    /// ``max_slots`` / ``labels`` / ``platform`` / ``last_heartbeat_ms`` /
    /// ``role`` / ``draining`` / ``available_quotas``。在线判定复用心跳新鲜度
    /// 语义；供面板与资源核算采样（核心不内置调度策略）。
    #[tracing::instrument(name = "py.peers", level = "debug", skip(self, py))]
    fn peers(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        let Some(worker) = self.runtime.as_ref().and_then(|rt| rt.worker()) else {
            return Ok(Vec::new());
        };
        let Some(failover) = worker.failover_manager() else {
            return Ok(Vec::new());
        };
        let infos = failover.peers();
        let mut out = Vec::with_capacity(infos.len());
        for info in infos {
            let dict = pyo3::types::PyDict::new(py);
            dict.set_item("node_id", info.node_id.as_str())?;
            dict.set_item("endpoint", info.endpoint_addr.clone())?;
            dict.set_item("available_slots", info.available_slots)?;
            dict.set_item("max_slots", info.max_slots)?;
            dict.set_item("labels", info.labels.clone())?;
            dict.set_item("role", info.role.as_str())?;
            dict.set_item("draining", info.draining)?;
            dict.set_item("available_quotas", info.available_quotas.clone())?;
            dict.set_item(
                "platform",
                crate::py::types::platform_to_py(py, info.platform.as_ref())?,
            )?;
            dict.set_item("last_heartbeat_ms", info.last_heartbeat_ms)?;
            out.push(dict.into_any().unbind());
        }
        Ok(out)
    }

    /// 当前在线 peer 数量。
    ///
    /// 与 `peers()` 同源，但只取长度，避免健康探针为了一个计数构造完整的
    /// dict 列表。
    #[tracing::instrument(name = "py.peer_count", level = "debug", skip(self))]
    fn peer_count(&self) -> usize {
        let Some(worker) = self.runtime.as_ref().and_then(|rt| rt.worker()) else {
            return 0;
        };
        let Some(failover) = worker.failover_manager() else {
            return 0;
        };
        failover.peer_count()
    }

    /// 返回任务最近一次 `Defer` 的原因（无在途延后时为 ``None``）。
    ///
    /// 诊断面：``why_pending`` 的数据源。任务被放置、转发或到达终态后
    /// 即返回 ``None``。
    #[tracing::instrument(name = "py.last_defer_reason", level = "debug", skip(self))]
    fn last_defer_reason(&self, task_id: String) -> Option<String> {
        let worker = self.runtime.as_ref().and_then(|rt| rt.worker())?;
        worker.last_defer_reason(&task_id)
    }

    /// 当前处于延后状态的任务快照（按已等时长降序）。
    ///
    /// 诊断面：`last_defer_reason` 的批量形式，无需预先知道 task_id。
    /// 每项为 ``{task_id, reason, waited_ms}``；任务被放置或到达终态后即从
    /// 快照消失。
    #[tracing::instrument(name = "py.deferred_tasks", level = "debug", skip(self, py))]
    fn deferred_tasks(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        let tasks = self
            .runtime
            .as_ref()
            .and_then(|rt| rt.worker())
            .map(|worker| worker.deferred_tasks())
            .unwrap_or_default();
        let mut out = Vec::with_capacity(tasks.len());
        for task in tasks {
            let dict = pyo3::types::PyDict::new(py);
            dict.set_item("task_id", task.task_id)?;
            dict.set_item("reason", task.reason)?;
            dict.set_item("waited_ms", task.waited_ms)?;
            out.push(dict.into_any().unbind());
        }
        Ok(out)
    }

    /// 尚未开始执行的节点及其未满足的上游（诊断面，`pending_nodes` 的数据源）。
    ///
    /// 只读阶段，不搬任务结果；工作流不存在时返回 ``None``。
    #[tracing::instrument(name = "py.pending_nodes", level = "debug", skip(self, py), fields(workflow_id = %workflow_id))]
    fn _pending_nodes(&self, py: Python<'_>, workflow_id: String) -> PyResult<Py<PyAny>> {
        let payload = encode(&WorkflowId::from(workflow_id)).map_err(actant_error_to_pyerr)?;
        let pending: Option<Vec<PendingNode>> =
            self.call_workflow_actor(py, workflow_methods::PENDING_NODES, payload)?;
        let Some(nodes) = pending else {
            return Ok(py.None());
        };
        let list = pyo3::types::PyList::new(py, [] as [Py<PyAny>; 0])?;
        for node in nodes {
            let item = pyo3::types::PyDict::new(py);
            item.set_item("task_id", node.task_id)?;
            item.set_item("name", node.name)?;
            let waiting = pyo3::types::PyList::new(py, [] as [Py<PyAny>; 0])?;
            for (dep_id, phase) in node.waiting_on {
                let dep = pyo3::types::PyDict::new(py);
                dep.set_item("task_id", dep_id)?;
                dep.set_item("state", phase)?;
                waiting.append(dep)?;
            }
            item.set_item("waiting_on", waiting)?;
            list.append(item)?;
        }
        Ok(list.into_any().unbind())
    }

    /// 测试专用故障注入：模拟本节点到 `target` 的单向网络分区。
    ///
    /// 仅供 `actant.testkit` 使用；以 `_test_` 前缀从公开 API 面隔离。
    #[cfg(feature = "test-support")]
    fn _test_close_peer(&self, target: String) -> PyResult<()> {
        let failover = fault_injection_target(self.runtime.as_ref())?;
        failover.block_peer(&actant_core::common::NodeId::from(target));
        Ok(())
    }

    /// 测试专用故障注入：解除对 `target` 的分区模拟。
    #[cfg(feature = "test-support")]
    fn _test_reopen_peer(&self, target: String) -> PyResult<()> {
        let failover = fault_injection_target(self.runtime.as_ref())?;
        failover.unblock_peer(&actant_core::common::NodeId::from(target));
        Ok(())
    }

    /// 测试专用故障注入：在接下来 `ms` 毫秒内不广播心跳（0 立即恢复）。
    #[cfg(feature = "test-support")]
    fn _test_delay_heartbeat(&self, ms: u64) -> PyResult<()> {
        fault_injection_target(self.runtime.as_ref())?.pause_heartbeat_for_ms(ms);
        Ok(())
    }

    /// 注册一次提交，返回初始进度快照。
    ///
    /// `submission_id` 由调用方生成（Python 层用 uuid）；`task_ids` 为本次
    /// 提交的任务 id。同一 id 重复注册累加成员；终态由 Python 结果泵在解析
    /// payload 后经 `record_submission_terminals` 上报——Rust 结果通道无法区分
    /// 「协议成功」与「业务失败」，不能自行结算。
    fn register_submission(
        &self,
        py: Python<'_>,
        submission_id: String,
        task_ids: Vec<String>,
    ) -> PyResult<Py<PyAny>> {
        let worker = self.worker()?;
        let progress = worker
            .submission_tracker()
            .register(&submission_id, task_ids.into_iter().map(TaskId::from));
        submission_progress_to_py(py, &progress)
    }

    /// 查询一次提交的进度；未注册返回 `None`。
    fn submission_progress(
        &self,
        py: Python<'_>,
        submission_id: String,
    ) -> PyResult<Option<Py<PyAny>>> {
        let worker = self.worker()?;
        match worker.submission_tracker().progress(&submission_id) {
            Some(progress) => Ok(Some(submission_progress_to_py(py, &progress)?)),
            None => Ok(None),
        }
    }

    /// 批量记录提交成员终态（整批一次 Python→Rust 穿越）。
    fn record_submission_terminals(&self, entries: Vec<(String, String)>) -> PyResult<()> {
        let worker = self.worker()?;
        for (task_id, state) in entries {
            let state = parse_submission_state(&state)?;
            drop(
                worker
                    .submission_tracker()
                    .record_terminal(&TaskId::from(task_id), state),
            );
        }
        Ok(())
    }

    /// 移除提交注册与成员索引。
    fn remove_submission(&self, submission_id: String) -> PyResult<bool> {
        let worker = self.worker()?;
        Ok(worker.submission_tracker().remove(&submission_id))
    }

    /// 注册 Python 任务结果回调（批量契约）。
    ///
    /// 从 correctness 通道一次性取走唯一接收端（`take_result_receiver`），
    /// 启动事件泵：按 `task_id` 分片把一批 `_TaskCompletion` 合并后调用
    /// ``callback([py_task_completion, ...])``。回调在分片阻塞线程执行，通过
    /// ``Python::attach`` 获取 GIL。
    ///
    /// 批量投递让 Python 侧一次处理多条终态并只做一次 orchestrator 往返
    /// （见 [`RESULT_PUMP_SHARD_BATCH`]）。correctness 通道语义上只允许一个消费者
    /// ——多次调用本方法时，后续回调加入**同一泵**的 fan-out 列表（与
    /// fan-out 消费者语义一致），不会出现双泵拆流导致的终态事件错分。事件
    /// 按 `workflow_id` 分片（见 [`result_shard_key`]，独立任务退化为
    /// `task_id`）：同一工作流的结果同片、可分片排空合并；同一任务的 Started
    /// 与终态恒定同片，任务级 FIFO 保序。
    #[tracing::instrument(
        name = "py.register_task_result_callback",
        level = "info",
        skip(self, callback)
    )]
    fn register_task_result_callback(&self, callback: Py<PyAny>) -> PyResult<()> {
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let callback = Arc::new(callback);

        // 泵已存在：经追加通道把回调交给泵循环——泵在其本地回调列表上
        // push（select! 的 add_rx 臂），追加对后续事件投递即时生效。
        {
            if let Some(tx) = self.task_result_pumps.lock().as_ref() {
                tx.send(callback.clone()).map_err(|_| {
                    pyo3::exceptions::PyRuntimeError::new_err(
                        "result pump loop has exited; cannot register callback",
                    )
                })?;
                return Ok(());
            }
        }
        let Some(mut rx) = runtime.take_result_receiver() else {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "task result receiver already taken; result pump can only be started once",
            ));
        };

        // fan-out 注册表：首次注册的回调由分片线程共享，后续注册经 mpsc 追加。
        let (add_tx, mut add_rx) = tokio::sync::mpsc::unbounded_channel::<Arc<Py<PyAny>>>();
        let callbacks = Arc::new(Mutex::new(vec![callback]));
        // 泵对追加通道接收端的句柄在闭包内持有；发布端存入 pumps.active，
        // 后续注册经它追加（recv 唤醒即时生效，无需额外 notify）。
        *self.task_result_pumps.lock() = Some(add_tx.clone());

        // 结算分片：每个分片一个阻塞线程 + 有界队列。回调必须离开 tokio
        // worker（可能长时间持 GIL 做反序列化），但不需要每事件
        // spawn_blocking + join——后者每次约十几微秒，在高吞吐下直接吃掉调度
        // 时延。分片键是 workflow_id（见 [`result_shard_key`]）：同一工作流的
        // 结果同片且几乎同时到达，分片线程首次出队后继续排空队列，合并成一
        // 批交给 Python——每批只做一次 orchestrator 往返与一次 journal 提交。
        // 同一任务的 Started 与终态仍恒定同片，任务级 FIFO 不变。
        let mut deliver_txs = Vec::with_capacity(RESULT_PUMP_SHARDS);
        let mut deliver_handles = Vec::with_capacity(RESULT_PUMP_SHARDS);
        for _ in 0..RESULT_PUMP_SHARDS {
            let (deliver_tx, mut deliver_rx) =
                tokio::sync::mpsc::channel::<PyTaskCompletion>(RESULT_PUMP_SHARD_CAPACITY);
            deliver_txs.push(deliver_tx);
            let callbacks = callbacks.clone();
            deliver_handles.push(tokio.spawn_blocking(move || {
                while let Some(first) = deliver_rx.blocking_recv() {
                    // 排空当前已到达的同片事件：前一批结算的 fsync 期间到达的
                    // 结果在此合并，只付一次落盘。上限与队列容量一致。
                    let mut completions = Vec::with_capacity(RESULT_PUMP_SHARD_BATCH);
                    completions.push(first);
                    let mut disconnected = false;
                    while completions.len() < RESULT_PUMP_SHARD_BATCH {
                        match deliver_rx.try_recv() {
                            Ok(completion) => completions.push(completion),
                            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
                            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                                disconnected = true;
                                break;
                            }
                        }
                    }
                    let cbs = callbacks.lock().clone();
                    // 解释器进入收尾时 attach 会 abort 进程；try_attach 返回 None
                    // 即放弃本次回调（进程正在退出，回调引用会被回收）。
                    if Python::try_attach(|py| {
                        let t0 = std::time::Instant::now();
                        let last = cbs.len().saturating_sub(1);
                        for (index, cb) in cbs.iter().enumerate() {
                            // 单回调（常态）直接移动，避免为每批复制结果正文。
                            let batch = if index == last {
                                std::mem::take(&mut completions)
                            } else {
                                completions.clone()
                            };
                            let cb_ref = cb.clone_ref(py);
                            let list = pyo3::types::PyList::empty(py);
                            for completion in batch {
                                match Py::new(py, completion) {
                                    Ok(obj) => {
                                        if let Err(e) = list.append(obj) {
                                            tracing::warn!(
                                                "failed to build task result batch: {}",
                                                e
                                            );
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        tracing::warn!(
                                            "failed to allocate task result object: {}",
                                            e
                                        );
                                    }
                                }
                            }
                            if let Err(e) = cb_ref.call1(py, (list,)) {
                                tracing::warn!("task result callback error: {}", e);
                            }
                        }
                        actant_core::metrics::observe_event_bridge_ms(
                            t0.elapsed().as_millis() as u64
                        );
                    })
                    .is_none()
                    {
                        tracing::warn!("task result callback dropped: interpreter unavailable");
                        break;
                    }
                    if disconnected {
                        break;
                    }
                }
            }));
        }

        let handle = tokio.spawn(async move {
            loop {
                tokio::select! {
                    event = rx.recv() => {
                        let Some(event) = event else {
                            break;
                        };
                        let (shard, py_completion) = match event {
                            TaskLifecycleEvent::TaskStarted {
                                workflow_id,
                                task_id,
                                task_name,
                                attempt,
                            } => {
                                // 分片键在转换前取：同一工作流的 Started 与
                                // 终态恒定同片。
                                let shard =
                                    result_shard_key(workflow_id.as_str(), task_id.as_str());
                                (
                                    shard,
                                    PyTaskCompletion {
                                        workflow_id: workflow_id.as_str().to_string(),
                                        task_id: task_id.as_str().to_string(),
                                        task_name,
                                        state: "Running".to_string(),
                                        result: None,
                                        payload: None,
                                        error: None,
                                        target_node: None,
                                        attempt,
                                    },
                                )
                            }
                            TaskLifecycleEvent::Terminal(c) => {
                                let shard = result_shard_key(
                                    c.workflow_id().as_str(),
                                    c.task_id().as_str(),
                                );
                                (shard, task_completion_to_py(c))
                            }
                        };
                        // 有界通道形成背压：分片消费侧卡住时泵停止取事件，
                        // 事件留在 correctness 队列，不另建无界缓冲。
                        if deliver_txs[shard].send(py_completion).await.is_err() {
                            tracing::warn!(
                                "task result delivery channel closed; event dropped"
                            );
                            break;
                        }
                    }
                    added = add_rx.recv() => {
                        match added {
                            Some(cb) => callbacks.lock().push(cb),
                            // 泵持有者已 drop（不可能：self 持有句柄）——保守退出。
                            None => break,
                        }
                    }
                }
            }
        });
        // 跟踪 spawned task 句柄：shutdown 时对 async 泵任务 abort（select!
        // 立即退出）+ 限时 await；spawn_blocking 分片线程不响应 abort（对
        // blocking 任务 abort 是 no-op），其退出依赖泵被 abort 后持有的
        // deliver_tx 随之 drop → blocking_recv 返回 None 自然收尾。两者都不
        // 留孤儿 task 持有 Py<PyAny> callback 引用阻止 GC（参见字段文档）。
        {
            let mut handles = self.task_result_callback_handles.lock();
            handles.push(handle);
            handles.extend(deliver_handles);
        }
        Ok(())
    }

    /// 注册任务日志回调。
    ///
    /// 订阅观测 tap 的任务日志流（可丢、不反压），收到事件时调用
    /// ``callback(dict)``，dict 为 ``{task_id, level, message}``。指定
    /// ``task_id`` 时由泵内过滤，只回调该任务的日志；省略时回调所有日志。
    /// 回调在 tokio 后台线程执行，通过 ``Python::attach`` 获取 GIL。
    #[tracing::instrument(
        name = "py.register_task_log_callback",
        level = "info",
        skip(self, callback)
    )]
    #[pyo3(signature = (callback, task_id=None))]
    fn register_task_log_callback(
        &self,
        callback: Py<PyAny>,
        task_id: Option<String>,
    ) -> PyResult<()> {
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let tap = runtime.tap().clone();
        let callback = Arc::new(callback);
        let task_id_filter = task_id.clone();
        let mut rx = tap.subscribe();
        let blocking_permits = Arc::new(tokio::sync::Semaphore::new(PUMP_BLOCKING_PERMITS));

        let handle = tokio.spawn(async move {
            loop {
                let event = match rx.recv().await {
                    Ok(event) => event,
                    // 慢消费者跳过被丢弃的最旧事件：tap 语义内建，计数后继续。
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        actant_core::metrics::inc_tap_lagged(n);
                        continue;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                };
                let TapEvent::TaskLog {
                    task_id,
                    level,
                    message,
                } = event
                else {
                    continue;
                };
                if let Some(filter) = &task_id_filter {
                    if filter != task_id.as_str() {
                        continue;
                    }
                }
                let cb = callback.clone();
                let (task_id, level, message) = (
                    task_id.as_str().to_string(),
                    level.to_string(),
                    message.to_string(),
                );
                // 并发上限同结果泵（日志事件量级更高，GIL 串行化下无上限纯堆内存）。
                let Ok(permit) = blocking_permits.clone().acquire_owned().await else {
                    // 同结果泵：permits close 仅剩关停竞态，泵退出。
                    break;
                };
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    if Python::try_attach(|py| {
                        let dict = pyo3::types::PyDict::new(py);
                        if dict.set_item("task_id", task_id).is_err()
                            || dict.set_item("level", level).is_err()
                            || dict.set_item("message", message).is_err()
                        {
                            // dict 构造失败意味着事件载荷无法交付，不能静默丢弃。
                            tracing::warn!("task log event dict build failed; event dropped");
                            return;
                        }
                        let cb_ref = cb.clone_ref(py);
                        if let Err(e) = cb_ref.call1(py, (dict,)) {
                            tracing::warn!("task log callback error: {}", e);
                        }
                    })
                    .is_none()
                    {
                        tracing::warn!("task log callback dropped: interpreter unavailable");
                    }
                });
            }
        });
        self.task_result_callback_handles.lock().push(handle);
        Ok(())
    }

    /// 注册 Worker 状态回调。
    ///
    /// 订阅观测 tap 的 Worker 生命周期流（draining/drained/stopped），
    /// 收到事件时调用 ``callback(dict)``，dict 为 ``{state, node_id}``。
    /// broadcast 单接收端保序；回调串行执行，保证 drained 先于 stopped 送达。
    #[tracing::instrument(
        name = "py.register_worker_state_callback",
        level = "info",
        skip(self, callback)
    )]
    fn register_worker_state_callback(&self, callback: Py<PyAny>) -> PyResult<()> {
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let tap = runtime.tap().clone();
        let callback = Arc::new(callback);
        // 独立生命周期通道：与通用 tap（日志洪泛源）隔离，draining/drained/
        // stopped 不会被 Lagged 挤掉；通道内保序 + 串行回调 = 严格序送达。
        let mut rx = tap.subscribe_lifecycle();

        let handle = tokio.spawn(async move {
            loop {
                let event = match rx.recv().await {
                    Ok(event) => event,
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        actant_core::metrics::inc_tap_lagged(n);
                        continue;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                };
                let (state, node_id) = match &event {
                    TapEvent::WorkerDraining { node_id } => ("draining", node_id),
                    TapEvent::WorkerDrained { node_id } => ("drained", node_id),
                    TapEvent::WorkerStopped { node_id } => ("stopped", node_id),
                    _ => continue,
                };
                let state = state.to_string();
                let node_id = node_id.clone();
                let cb = callback.clone();
                let task = tokio::task::spawn_blocking(move || {
                    if Python::try_attach(|py| {
                        let t0 = std::time::Instant::now();
                        let dict = pyo3::types::PyDict::new(py);
                        if dict.set_item("state", state).is_err()
                            || dict.set_item("node_id", node_id.as_str()).is_err()
                        {
                            // dict 构造失败意味着事件载荷无法交付，不能静默丢弃。
                            tracing::warn!("worker state event dict build failed; event dropped");
                            return;
                        }
                        let cb_ref = cb.clone_ref(py);
                        if let Err(e) = cb_ref.call1(py, (dict,)) {
                            tracing::warn!("worker state callback error: {}", e);
                        }
                        actant_core::metrics::observe_event_bridge_ms(
                            t0.elapsed().as_millis() as u64
                        );
                    })
                    .is_none()
                    {
                        tracing::warn!("worker state callback dropped: interpreter unavailable");
                    }
                });
                // 生命周期回调必须按事件顺序送达：broadcast 通道本身保序，但每个事件
                // 各起一个 spawn_blocking 后回调会并发执行，可能出现 stopped
                // 先于 drained 的乱序。这里串行等待，代价是低频事件各等一次。
                if let Err(e) = task.await {
                    tracing::warn!("worker state callback task failed: {}", e);
                }
            }
        });
        self.task_result_callback_handles.lock().push(handle);
        Ok(())
    }

    /// 启动 Worker 守护循环（订阅 P2P topic + 任务执行循环）。
    ///
    /// 非阻塞：`worker.run()` 在 tokio runtime 后台 spawn，直到 `shutdown()` 取消。
    /// 用于 CLI `actant worker` 命令——使节点作为后台任务执行器常驻。
    /// 若 worker 未初始化则返回错误。
    #[tracing::instrument(name = "py.serve", level = "info", skip(self, py))]
    fn serve(&self, py: Python<'_>) -> PyResult<()> {
        // 幂等 + 并发安全：检查与占位在同一次锁持有内完成（check-and-set）。
        // 从检查到 spawn 之间无 await（tokio.spawn 同步返回句柄），持锁安全；
        // 并发 serve() 只有一个能通过，避免两个 worker.run() 循环并行消费
        // 同一队列。以「句柄在册」作为已启动判据，`shutdown` 会清空它，
        // shutdown 后 has_shutdown 置位，serve() 显式拒绝（endpoint 不可重开）。
        if self.has_shutdown.load(std::sync::atomic::Ordering::Acquire) {
            // shutdown 已 close iroh endpoint（不可复用）：重新 serve 会得到
            // "返回 Ok 但永远不健康"的节点。显式报错而非静默降级。
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "runtime has been shut down; the transport endpoint cannot be reopened — create a new Runtime instead",
            ));
        }
        let mut worker_guard = self.worker_handle.lock();
        if worker_guard.is_some() {
            tracing::debug!("serve() ignored: worker daemon loop already running");
            return Ok(());
        }
        // `core()?` 的启动校验由 `self.worker()` 内部完成。
        let tokio = self.tokio_handle()?;
        let worker = self.worker()?.clone();
        let worker_for_wait = worker.clone();
        let handle = tokio.spawn(async move {
            tracing::info!("worker daemon loop started");
            if let Err(e) = worker.run().await {
                tracing::error!(error = %e, "worker daemon loop exited with error");
            }
            // 无论 run() 成功或失败（如 subscribe_topics 被 cancel），
            // 都确保状态设为 Stopped，使 Runtime::shutdown() 的等待不会超时。
            worker.notify_stopped();
            tracing::info!("worker daemon loop exited");
        });
        *worker_guard = Some(handle);
        drop(worker_guard);

        // 启动 submit_task 后台投递 task。
        //
        // 关键优化：submit_task 把 TaskDefinition 推到有界 mpsc channel（容量
        // SUBMIT_CHANNEL_CAPACITY）立即返回，避免 `tokio.block_on(scheduler.enqueue())`
        // 跨 GIL 同步阻塞（实测 ~12ms/op）。后台 task 在 tokio runtime 上拉取
        // 并调用 `scheduler.enqueue_batch().await`（actor 消息往返）。
        //
        // 错误处理：入队失败（worker 已 shutdown / 队列满）经 `unconsumed` 把
        // 任务结算为 Failed——只记日志会让句柄永久 Pending；调度队列默认上限
        // 10_000，突发提交命中上限并非异常路径。
        let scheduler_for_submit = self.worker()?.scheduler_clone();
        let result_feed_for_submit = self.worker()?.result_feed.clone();
        // 有界 submit 通道：突发提交（万级大参数批量 map）时显式背压——
        // 无界通道 + 无界调度队列会让上游突发内存无上界增长（OOM 放大器）。
        // 满载时 submit_task 向调用方显式报错而非堆积。
        let (submit_tx, mut submit_rx) =
            tokio::sync::mpsc::channel::<TaskDefinition>(SUBMIT_CHANNEL_CAPACITY);
        let submit_handle = tokio.spawn(async move {
            while let Some(task_def) = submit_rx.recv().await {
                // 单条投递走 `enqueue_batch`：`enqueue` 失败时会丢弃任务本体，
                // 没有 `unconsumed` 可结算。失败必须结算，否则句柄永久 Pending
                // （调度队列默认上限 10_000，突发提交命中上限并非异常路径）。
                if let Err(failure) = scheduler_for_submit.enqueue_batch(vec![task_def]).await {
                    settle_failed(failure, &result_feed_for_submit);
                }
            }
        });
        *self.submit_tx.lock() = Some(submit_tx);
        *self.submit_handle.lock() = Some(submit_handle);

        // 启动 submit_tasks 后台投递 task。
        //
        // 与单条 submit 分离，避免批量提交阻塞单条路径。
        // 后台 task 在 tokio runtime 上拉取 `Vec<TaskDefinition>` 并调用
        // `scheduler.enqueue_batch().await`（一次 actor 往返处理多任务）。
        let worker = self.worker()?;
        let scheduler_for_tasks = worker.scheduler_clone();
        // 结果通道：后台入队失败时对 `unconsumed` 任务下发终态结算——
        // scheduler 契约要求"调用方只重试/结算 unconsumed"；只记日志会让
        // 句柄永久 Pending（result(timeout) 只能靠超时感知）。
        let result_feed = worker.result_feed.clone();
        let (tasks_tx, mut tasks_rx) =
            tokio::sync::mpsc::channel::<Vec<TaskDefinition>>(SUBMIT_CHANNEL_CAPACITY);
        let tasks_handle = tokio.spawn(async move {
            while let Some(task_defs) = tasks_rx.recv().await {
                if let Err(failure) = scheduler_for_tasks.enqueue_batch(task_defs).await {
                    settle_failed(failure, &result_feed);
                }
            }
        });
        *self.submit_tasks_tx.lock() = Some(tasks_tx);
        *self.submit_tasks_handle.lock() = Some(tasks_handle);

        // 事件驱动等待 Worker 进入任务执行循环（``run()`` 完成初始化）。
        // ``wait_for_ready`` 基于 ``watch`` channel 的状态变更，
        // 无轮询、无固定延迟；当 ``run()`` 设就绪标志后立即返回。
        // 释放 GIL 以避免与 tokio worker 的 pyo3_log 回调死锁。
        //
        // 就绪前 Worker 退出意味着任务执行循环永远启动不了：submit 通道仍可
        // 接收，任务却无人消费。必须在 serve() 显式失败，不能让调用方把
        // 一个不会执行任务的节点当成已就绪。
        let ready = py.detach(move || {
            tokio
                .block_on(worker_for_wait.wait_for_ready())
                .map_err(|e| {
                    tracing::error!(error = %e, "worker did not become ready");
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "worker did not become ready: {e}"
                    ))
                })
        });
        ready?;
        Ok(())
    }

    /// 停止运行时，触发后台任务优雅退出。
    ///
    /// 关闭顺序：
    /// 1. 关闭 submit / submit_tasks channel，等待后台 task 退出；
    /// 2. 在 tokio runtime 上执行 `Runtime::shutdown()`（停止 Actor 并
    ///    关闭 iroh endpoint，避免 `Endpoint` 被无声 drop 触发 iroh 的
    ///    "Aborting ungracefully" 警告），整体 15s 软超时。
    /// tokio runtime 是进程级全局共享的（`GLOBAL_TOKIO` 持有强引用），
    /// 本实例无法也无需显式关闭它，随进程结束自然回收。重复调用为幂等。
    #[tracing::instrument(name = "py.shutdown", level = "info", skip(self, py))]
    fn shutdown(&self, py: Python<'_>) -> PyResult<()> {
        self.has_shutdown
            .store(true, std::sync::atomic::Ordering::Release);
        let t0 = std::time::Instant::now();
        let mut shutdown_error: Option<ActantError> = None;
        // 先关闭 submit channel：drop sender 让后台 task 退出 recv 循环。
        if let Some(tx) = self.submit_tx.lock().take() {
            drop(tx);
        }
        // 关闭 submit_tasks channel：同样 drop sender 让后台 task 退出。
        if let Some(tx) = self.submit_tasks_tx.lock().take() {
            drop(tx);
        }
        // 在 tokio runtime 上等待 submit 后台 task 退出（最多 500ms）。
        if let Some(handle) = self.submit_handle.lock().take() {
            let tokio_opt = self.tokio.lock().clone();
            if let Some(tokio) = tokio_opt {
                py.detach(move || {
                    tokio.block_on(async {
                        tokio::pin!(handle);
                        if tokio::time::timeout(std::time::Duration::from_millis(500), &mut handle)
                            .await
                            .is_err()
                        {
                            tracing::warn!("submit task did not stop within 500ms");
                            // 超时分支必须 abort：drop 等于 detach，卡死的泵会
                            // 脱离跟踪直到进程退出。abort 归属回 shutdown。
                            handle.abort();
                        }
                    });
                });
            }
        }
        // 等待 submit_tasks 后台 task 退出（最多 500ms）。
        if let Some(handle) = self.submit_tasks_handle.lock().take() {
            let tokio_opt = self.tokio.lock().clone();
            if let Some(tokio) = tokio_opt {
                py.detach(move || {
                    tokio.block_on(async {
                        tokio::pin!(handle);
                        if tokio::time::timeout(std::time::Duration::from_millis(500), &mut handle)
                            .await
                            .is_err()
                        {
                            tracing::warn!("submit_tasks task did not stop within 500ms");
                            handle.abort();
                        }
                    });
                });
            }
        }
        // 溢出 drain task：句柄在册，shutdown 时 abort（节点已持久化，
        // journal 重放兜底派发）。
        for handle in self.drain_handles.lock().drain(..) {
            handle.abort();
        }
        // 清理 register_task_result_callback spawn 的事件消费 task 放到
        // Runtime::shutdown() 之后执行：shutdown 会发布 WorkerStopped 等终态
        // 事件，提前 abort 订阅循环会让这批事件永远送不到 Python 回调。
        let tokio_opt = self.tokio.lock().take();
        if let Some(tokio) = tokio_opt {
            // 1. 在 tokio runtime 上执行 ActantRuntime::shutdown()：停止 Actor
            //    并关闭 iroh endpoint（endpoint.close()）。必须在 tokio runtime
            //    关闭前完成，否则 close 无 reactor 可用 → Endpoint 被无声 drop。
            if let Some(rt) = self.runtime.as_ref() {
                let rt = rt.clone();
                let tokio_for_shutdown = tokio.clone();
                // 释放 GIL：shutdown 内 Actor 停止 / endpoint.close 可能触发
                // tokio worker 的 pyo3_log 回调（需 GIL），MainThread 阻塞在
                // block_on 持有 GIL 会死锁。
                // Runtime::shutdown() 内部会先 worker.shutdown()（发 cancel），
                // 等 worker.run() 循环退出（状态→Stopped）再 network.shutdown()
                // （endpoint.close）。serve() spawn 的 worker.run() 任务会在
                // cancel 信号下优雅退出。
                let result = py.detach(move || {
                    tokio_for_shutdown.block_on(async {
                        // 15s 软超时：超时表示 shutdown 流程卡住（如远端 actor
                        // 未响应或 iroh endpoint.close 阻塞）。超时不再吞掉结果，
                        // 而是转成可诊断错误交给 Python 侧 stop() 统一上报。
                        match tokio::time::timeout(
                            std::time::Duration::from_secs(15),
                            rt.shutdown(),
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(_) => {
                                tracing::warn!(
                                    "runtime shutdown exceeded 15s; giving up gracefully"
                                );
                                Err(ActantError::Timeout(
                                    "runtime shutdown exceeded 15s".to_string(),
                                ))
                            }
                        }
                    })
                });
                if let Err(error) = result {
                    shutdown_error = Some(error);
                }
            }
            // 清理 register_task_result_callback spawn 的事件消费 task：
            // abort 让 async 泵任务的 select! 立即退出；spawn_blocking 交付
            // 任务不响应 abort（对 blocking 任务 abort 是 no-op），靠泵持有的
            // deliver_tx 随泵退出而 drop → blocking_recv 返回 None 自然收尾。
            // 短超时 await 确保任务真正结束（释放 callback Arc 引用），timeout
            // 防止回调中阻塞的 spawn_blocking 拖住 shutdown。
            // 放在 Runtime::shutdown() 之后，使 shutdown 期间发布的终态事件
            // （如 WorkerStopped）先送达 Python 回调再停止订阅循环。
            let callback_handles: Vec<_> =
                self.task_result_callback_handles.lock().drain(..).collect();
            if !callback_handles.is_empty() {
                // 回调任务可能经 GilThread 获取 GIL；等待前必须释放 GIL，
                // 否则会与回调线程互等直到超时。
                let tokio_for_callbacks = tokio.clone();
                let timed_out = py.detach(move || {
                    tokio_for_callbacks.block_on(async {
                        let results = futures::future::join_all(
                            callback_handles
                                .into_iter()
                                .map(|h| async move {
                                    h.abort();
                                    tokio::time::timeout(std::time::Duration::from_millis(500), h)
                                        .await
                                        .is_err()
                                })
                                .collect::<Vec<_>>(),
                        )
                        .await;
                        results.into_iter().filter(|timed_out| *timed_out).count()
                    })
                });
                if timed_out > 0 {
                    tracing::warn!(
                        timed_out,
                        "task result callback task(s) did not stop within 500ms"
                    );
                }
            }
            // tokio runtime 进程级共享（GLOBAL_TOKIO 持有强引用），本实例
            // 不持有唯一所有权，不做显式关闭，随进程结束自然回收。
            drop(tokio);
        }
        // 清空 serve 的在册句柄：Runtime::shutdown 已等待 worker 进入 Stopped，
        // 该任务不会再被 join；留着会阻止后续 serve() 重新拉起（幂等判据）。
        drop(self.worker_handle.lock().take());
        tracing::info!(
            shutdown_ms = t0.elapsed().as_millis() as u64,
            "PyRuntimeCore::shutdown done"
        );
        if let Some(error) = shutdown_error {
            return Err(actant_error_to_pyerr(error));
        }
        Ok(())
    }
}

impl PyRuntimeCore {
    /// 返回本节点的 endpoint_addr（hex postcard 编码），lazy 缓存。
    ///
    /// 节点启动后 iroh endpoint 不会变：首次调用计算并缓存，后续直接 clone。
    fn local_endpoint_addr(&self, _py: Python<'_>) -> PyResult<String> {
        let runtime = self.core()?;
        let mut cache = self.endpoint_addr_cache.lock();
        if let Some(addr) = cache.as_ref() {
            return Ok(addr.clone());
        }
        let addrs = runtime
            .network()
            .listen_addresses()
            .map_err(actant_error_to_pyerr)?;
        *cache = Some(addrs.endpoint_addr.clone());
        Ok(addrs.endpoint_addr)
    }

    /// 调用本地 `WorkflowActor` 的方法并解码返回 payload。
    ///
    /// GIL 在 `block_on` 期间释放（与其它网络/actor 调用一致），避免
    /// tokio worker 的 pyo3_log 回调与主线程在持有 GIL 时 block_on 死锁。
    fn call_workflow_actor<T: serde::de::DeserializeOwned>(
        &self,
        py: Python<'_>,
        method: &str,
        payload: Vec<u8>,
    ) -> PyResult<T> {
        let runtime = self.core()?;
        let tokio = self.tokio_handle()?;
        let system = runtime.actor_system().clone();
        let actor_id = runtime.workflow_actor_id().clone();
        let method = method.to_string();
        let result = py
            .detach(move || {
                tokio.block_on(async move { system.call(&actor_id, &method, payload).await })
            })
            .map_err(actant_error_to_pyerr)?;
        if let Some(err) = result.error {
            return Err(actant_error_to_pyerr(ActantError::from(err)));
        }
        decode(&result.payload).map_err(actant_error_to_pyerr)
    }

    /// 读取工作流 journal（GET_HISTORY）并返回原始事件字节。
    ///
    /// `get_workflow_history` / `get_workflow_journal` / `get_workflow_invocation`
    /// 共用的取数前奏：游标编码 + actor 调用，解码与字段投影由各消费面自定。
    fn fetch_journal_entries(
        &self,
        py: Python<'_>,
        workflow_id: String,
        after: Option<(u64, u64, u32)>,
    ) -> PyResult<Vec<(actant_core::runtime::state::log::EventId, Vec<u8>)>> {
        use actant_core::runtime::state::log::EventId;
        use actant_core::runtime::state::HlcTimestamp;

        let cursor = after.map(|(sequence, timestamp_ns, logical)| EventId {
            timestamp: HlcTimestamp::from_parts(timestamp_ns, logical),
            sequence,
        });
        let payload =
            encode(&(WorkflowId::from(workflow_id), cursor)).map_err(actant_error_to_pyerr)?;
        self.call_workflow_actor(py, workflow_methods::GET_HISTORY, payload)
    }
}

impl PyRuntimeCore {
    /// 把已落盘的工作流节点推入后台调度通道（与 `submit_task` 共用）。
    ///
    /// 节点在 actor 内已先持久化，因此派发失败**不得**把调用方挡回去：调用方
    /// 重试只会拿到 `Existing`，节点将永远停在 Pending。通道满时异步入队等待
    /// 容量，不阻塞持 GIL 的调用方；通道已关闭只可能是运行期收尾，届时节点已
    /// 落盘，下次启动由 journal 重放 + auto_resume 重新派发。
    fn enqueue_task_defs(&self, defs: Vec<TaskDefinition>) -> PyResult<()> {
        if defs.is_empty() {
            return Ok(());
        }
        let tx = {
            let guard = self.submit_tx.lock();
            guard.as_ref().cloned().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err(
                    "submit channel not started; call serve() first",
                )
            })?
        };
        // 先尽力入队，收集满载溢出项。溢出项聚合到**一个**后台 drain task
        // 循环 send().await：逐项 spawn 会让"每溢出一个节点"变成一个持有完整
        // payload 的未跟踪任务——大图提交 + worker 停滞时 spawn 数与节点数线性
        // 放大，恰是 SUBMIT_CHANNEL_CAPACITY 注释要防的 OOM 放大器。节点在此
        // 路径已持久化，等待只影响派发时机，不影响正确性。
        let mut overflow: Vec<TaskDefinition> = Vec::new();
        for task_def in defs {
            match tx.try_send(task_def) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Full(task_def)) => {
                    overflow.push(task_def);
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    return Err(pyo3::exceptions::PyRuntimeError::new_err(
                        "submit channel closed; runtime may have shut down",
                    ));
                }
            }
        }
        if !overflow.is_empty() {
            let tokio = self.tokio_handle()?;
            let count = overflow.len();
            let drain_handle = tokio.spawn(async move {
                for task_def in overflow {
                    if let Err(e) = tx.send(task_def).await {
                        tracing::warn!(
                            error = %e,
                            "failed to enqueue persisted workflow node after backpressure"
                        );
                        // 通道关闭即运行期收尾：节点已落盘，重启由 journal
                        // 重放 + auto_resume 重新派发，无需在此重试。
                        break;
                    }
                }
            });
            self.drain_handles.lock().push(drain_handle);
            tracing::debug!(
                count,
                "submit channel saturated; overflow nodes queued for async drain"
            );
        }
        Ok(())
    }
}

impl Drop for PyRuntimeCore {
    fn drop(&mut self) {
        tracing::debug!("PyRuntimeCore dropped");
        // 兜底收尾：正常路径是 Python 层 stop()（完整 shutdown 序列）；本
        // Drop 覆盖"忘调 stop"的最坏时刻——不做任何收尾会把 worker 任务、
        // 进程池子进程、iroh endpoint、failover 心跳全部泄漏在进程级 tokio
        // 上，且泄漏节点继续用已注销的 wire 密钥发消息（对端拒收的僵尸）。
        // 这里至少：关闭提交通道（泵随之退出）、abort 泵与回调任务。引擎
        // facade（Arc<Runtime>）随后 drop，内部 Arc 引用计数归零释放 env
        // 与 endpoint。
        if let Some(tx) = self.submit_tx.lock().take() {
            drop(tx);
        }
        if let Some(tx) = self.submit_tasks_tx.lock().take() {
            drop(tx);
        }
        // 解释器收尾期（Python::try_attach 返回 None）不能进入 GIL 通道：
        // abi3-py310 下 PyGILState_Ensure during finalization 可能崩溃
        // CPython（pyo3 0.29 仅 Py_3_13 检查 Py_IsFinalizing）。进程即将
        // 退出，跳过重资源 drop 只留日志——泄漏无害于进程语义。
        let attached = Python::try_attach(|py| {
            for handle in self.task_result_callback_handles.lock().drain(..) {
                handle.abort();
            }
            if let Some(handle) = self.submit_handle.lock().take() {
                handle.abort();
            }
            if let Some(handle) = self.submit_tasks_handle.lock().take() {
                handle.abort();
            }
            for handle in self.drain_handles.lock().drain(..) {
                handle.abort();
            }
            py.detach(move || {
                if let Some(runtime) = self.runtime.take() {
                    drop(runtime);
                }
            });
        });
        if attached.is_none() {
            tracing::error!(
                "interpreter is finalizing; PyRuntimeCore dropped without cleanup (engine resources leak until process exit)"
            );
        }
    }
}

/// 等待点 payload（纯 Rust 字节）→ Python 对象：`Some` 编码为 `bytes`，
/// `None` 保持 `None`。
///
/// 在 `future_into_py_iter` 的 send_or_run 闭包内执行（已在 GIL 上），
/// 等待 future 内不出现 GIL 附加。
fn encode_wait_payload(py: Python<'_>, payload: Option<Vec<u8>>) -> PyResult<Py<PyAny>> {
    match payload {
        Some(bytes) => Ok(pyo3::types::PyBytes::new(py, &bytes).unbind().into_any()),
        None => Ok(py.None()),
    }
}

fn invocation_to_py(py: Python<'_>, inv: &WorkflowInvocation) -> PyResult<Py<PyAny>> {
    let item = pyo3::types::PyDict::new(py);
    item.set_item("workflow_id", inv.workflow_id.as_str())?;
    item.set_item("name", &inv.name)?;
    item.set_item("version", inv.version)?;
    item.set_item("args", pyo3::types::PyBytes::new(py, &inv.args))?;
    Ok(item.into_any().unbind())
}
/// get_dag 返回的 retry_policy 以 dict 暴露；字段集合必须与
/// `_RetryPolicy` 构造器保持一致，避免同一结构两处构造漂移。
fn retry_policy_to_py(py: Python<'_>, policy: Option<&RetryPolicy>) -> PyResult<Py<PyAny>> {
    let Some(p) = policy else {
        return Ok(py.None());
    };
    let d = pyo3::types::PyDict::new(py);
    d.set_item("max_retries", p.max_retries)?;
    d.set_item("delay_ms", p.delay_ms)?;
    d.set_item("backoff_multiplier", p.backoff_multiplier)?;
    d.set_item("max_delay_ms", p.max_delay_ms)?;
    Ok(d.into_any().unbind())
}

fn parse_submission_state(
    state: &str,
) -> PyResult<actant_core::runtime::submission::SubmissionItemState> {
    use actant_core::runtime::submission::SubmissionItemState;

    match state.to_ascii_lowercase().as_str() {
        "completed" => Ok(SubmissionItemState::Completed),
        "failed" => Ok(SubmissionItemState::Failed),
        "cancelled" => Ok(SubmissionItemState::Cancelled),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown submission terminal state '{other}'"
        ))),
    }
}

fn submission_progress_to_py(
    py: Python<'_>,
    progress: &actant_core::runtime::submission::SubmissionProgress,
) -> PyResult<Py<PyAny>> {
    let d = pyo3::types::PyDict::new(py);
    d.set_item("submission_id", &progress.submission_id)?;
    d.set_item("total", progress.total)?;
    d.set_item("completed", progress.completed)?;
    d.set_item("failed", progress.failed)?;
    d.set_item("cancelled", progress.cancelled)?;
    d.set_item("pending", progress.pending)?;
    d.set_item("finished", progress.finished())?;
    Ok(d.into_any().unbind())
}

/// 把 Rust 任务终态转为 Python 事件对象。
///
/// 按值接收：结果字节（可达帧上限 256MB）直接从事件 move 进
/// `PyTaskCompletion`，不再为每条完成事件复制一份。
fn task_completion_to_py(completion: TaskCompletion) -> PyTaskCompletion {
    match completion {
        TaskCompletion::Completed {
            workflow_id,
            task_id,
            task_name,
            result,
            target_node,
            attempt,
        } => PyTaskCompletion {
            workflow_id: workflow_id.as_str().to_string(),
            task_id: task_id.as_str().to_string(),
            task_name,
            state: "Completed".to_string(),
            result: Some(result),
            payload: None,
            error: None,
            target_node: target_node.as_ref().map(|n| n.as_str().to_string()),
            attempt,
        },
        TaskCompletion::Failed {
            workflow_id,
            task_id,
            task_name,
            error,
            payload,
            target_node,
            attempt,
        } => PyTaskCompletion {
            workflow_id: workflow_id.as_str().to_string(),
            task_id: task_id.as_str().to_string(),
            task_name,
            state: "Failed".to_string(),
            result: None,
            payload: if payload.is_empty() {
                None
            } else {
                Some(payload)
            },
            error: Some(error),
            target_node: target_node.as_ref().map(|n| n.as_str().to_string()),
            attempt,
        },
        TaskCompletion::Cancelled {
            workflow_id,
            task_id,
            task_name,
            target_node,
            attempt,
        } => PyTaskCompletion {
            workflow_id: workflow_id.as_str().to_string(),
            task_id: task_id.as_str().to_string(),
            task_name,
            state: "Cancelled".to_string(),
            result: None,
            payload: None,
            error: None,
            target_node: target_node.as_ref().map(|n| n.as_str().to_string()),
            attempt,
        },
    }
}

/// 在 Python 模块上注册 runtime 数据类型与核心。
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyRuntimeCore>()?;
    m.add_function(pyo3::wrap_pyfunction!(metrics_text, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(_record_capability_invocation, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(_record_capability_invocations, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(_ensure_identity, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(_identity_peer_id, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(_storage_layout, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(_core_enums, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(_protocol_limits, m)?)?;
    Ok(())
}

/// 返回核心枚举与生命周期阶段的稳定字符串集合。
///
/// CLI 与 Python 配置校验从这里取角色 / 发现模式 / 调度器候选值，
/// Python 的 `TASK_STATE_*` / `WORKFLOW_STATE_*` 也从 `phases` 派生，
/// 避免与核心枚举各自维护一份列表。
#[pyfunction]
fn _core_enums(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let dict = pyo3::types::PyDict::new(py);
    dict.set_item(
        "node_roles",
        [
            actant_core::common::NodeRole::Both.as_str(),
            actant_core::common::NodeRole::Orchestrator.as_str(),
            actant_core::common::NodeRole::Worker.as_str(),
        ],
    )?;
    dict.set_item(
        "discovery_modes",
        [
            actant_core::common::discovery_mode::NONE,
            actant_core::common::discovery_mode::LOCAL,
            actant_core::common::discovery_mode::DNS,
        ],
    )?;
    dict.set_item(
        "scheduler_kinds",
        [
            actant_core::common::scheduler_kind::PRIORITY,
            actant_core::common::scheduler_kind::FIFO,
        ],
    )?;
    // 生命周期阶段字符串的唯一来源。Python 侧 `TASK_STATE_*` / `WORKFLOW_STATE_*`
    // 从这里派生，避免两处各写一份字面量后漂移。
    let phases = pyo3::types::PyDict::new(py);
    phases.set_item("pending", phase_str::PENDING)?;
    phases.set_item("running", phase_str::RUNNING)?;
    phases.set_item("completed", phase_str::COMPLETED)?;
    phases.set_item("failed", phase_str::FAILED)?;
    phases.set_item("cancelled", phase_str::CANCELLED)?;
    dict.set_item("phases", phases)?;
    dict.set_item(
        "terminal_phases",
        [
            phase_str::COMPLETED,
            phase_str::FAILED,
            phase_str::CANCELLED,
        ],
    )?;
    Ok(dict.into_any().unbind())
}

/// 返回跨进程协议的数值上限（唯一来源）。
///
/// Python worker 侧的帧长度校验必须与 Rust 编码器使用同一上限；硬编码在
/// 两处会在调参时静默漂移，故由这里统一导出。
#[pyfunction]
fn _protocol_limits(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let dict = pyo3::types::PyDict::new(py);
    dict.set_item(
        "max_frame_bytes",
        actant_core::common::frames::MAX_FRAME_BYTES,
    )?;
    Ok(dict.into_any().unbind())
}

/// 返回持久化布局与备份文件名的只读快照。
///
/// Python CLI 的备份校验 / 恢复不再各自硬编码目录名，而是读取本函数返回的
/// 单一来源；调整布局只需改 `actant-core::runtime::layout`。
#[pyfunction]
fn _storage_layout(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let dict = pyo3::types::PyDict::new(py);
    dict.set_item("store_dir", actant_core::runtime::layout::STORE_DIR)?;
    dict.set_item(
        "orchestrator_dir",
        actant_core::runtime::layout::ORCHESTRATOR_DIR,
    )?;
    dict.set_item(
        "lmdb_data_file",
        actant_core::runtime::layout::LMDB_DATA_FILE,
    )?;
    dict.set_item(
        "identity_key_file",
        actant_core::runtime::layout::IDENTITY_KEY_FILE,
    )?;
    dict.set_item(
        "backup_store_file",
        actant_core::runtime::layout::BACKUP_STORE_FILE,
    )?;
    dict.set_item(
        "backup_orchestrator_file",
        actant_core::runtime::layout::BACKUP_ORCHESTRATOR_FILE,
    )?;
    Ok(dict.into_any().unbind())
}

/// 确保 `data_dir` 中存在持久身份并返回其 endpoint id。
///
/// 不存在时创建目录与 `identity.key`。供 `actant identity init` 在部署前
/// 生成端点身份并登记 `allowed_peer_ids`；不启动网络。
#[pyfunction]
fn _ensure_identity(data_dir: &str) -> PyResult<String> {
    actant_core::runtime::builder::resolve_node_id(data_dir)
        .map(|id| id.as_str().to_string())
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}

/// 只读返回已持久化身份的 endpoint id；`identity.key` 不存在时返回 ``None``。
#[pyfunction]
fn _identity_peer_id(data_dir: &str) -> PyResult<Option<String>> {
    actant_core::runtime::builder::read_node_id(data_dir)
        .map(|id| id.map(|node_id| node_id.as_str().to_string()))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}

/// 返回所有已注册指标的 Prometheus exposition format 文本。
///
/// 用于 `actant worker --metrics-port` 启动的 HTTP 端点抓取，或供
/// 用户在自己的 HTTP 服务器中直接暴露。若未调用 `metrics::init()`
/// （如纯 Python 测试场景），返回空字符串。
#[pyfunction]
fn metrics_text() -> String {
    actant_core::metrics::prometheus_text()
}

/// 记录一次 capability effect 调用（Python 分发层内部指标埋点）。
///
/// 仅统计 Python 侧 `actant.ask/perform/emit` 入口；`_` 前缀使其
/// 停留在 internal 稳定性级别，不进入公开参考页。不依赖任何 Runtime 实例，
/// 故为模块级函数——Runtime 未启动时指标管道缺失，计数仍安全。
#[pyfunction]
fn _record_capability_invocation(capability: String, effect: String) {
    actant_core::metrics::inc_capability_invocation(&capability, &effect);
}

/// 批量记录 capability effect 调用（Python 分发层内部指标埋点）。
///
/// 与 [`_record_capability_invocation`] 语义相同，但整批只发生一次
/// Python→Rust 边界穿越，供 `actant.perform_batch` 保持批量快路径的单次穿越特性。
#[pyfunction]
fn _record_capability_invocations(entries: Vec<(String, String)>) {
    for (capability, effect) in entries {
        actant_core::metrics::inc_capability_invocation(&capability, &effect);
    }
}

/// 解析 `failure_strategy` 字符串（PyO3 层唯一入口）。
///
/// `submit_workflow` 与 `submit_dag` 共用；错误文案只此一份。
fn parse_failure_strategy(value: Option<&str>) -> PyResult<FailureStrategy> {
    match value {
        None => Ok(FailureStrategy::default()),
        Some(s) => FailureStrategy::parse(s).ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err(format!(
                "invalid failure_strategy {s:?}: expected \"fail_fast\" or \"continue\""
            ))
        }),
    }
}

/// `PyDagNode` → `DagNode` 的唯一转换（`add_workflow_node` 与 `submit_dag`
/// 共用；新增字段只需改这里）。
fn dag_node_from_py(node: PyDagNode) -> DagNode {
    DagNode {
        task_id: TaskId::new(node.task_id),
        name: node.name,
        payload: node.payload,
        retry_policy: node.retry.map(RetryPolicy::from),
        timeout_ms: node.timeout_ms,
        priority: node.priority.unwrap_or(0),
        placement: node.placement,
        inputs: node.inputs.into_iter().map(TaskId::new).collect(),
    }
}
