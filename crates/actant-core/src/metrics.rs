//! 基于 OpenTelemetry 的 Actant 运行时指标。
//!
//! 所有指标以类型化的 OpenTelemetry instrument 定义，通过兼容 Prometheus 的注册表导出。
//!
//! # 架构
//!
//! ```text
//! Rust 核心 ──(OTel API)──► SdkMeterProvider ─┬─(PrometheusExporter)─► prometheus::Registry
//!                                              │                            │
//!                                              │                            ▼
//!                                              │                  Python HTTP 服务器
//!                                              │
//!                                              └─(OTLP gRPC Exporter)─► OTel Collector / Tempo / Mimir
//!                                                 (条件启用：环境变量
//!                                                  OTEL_EXPORTER_OTLP_ENDPOINT 非空)
//! ```
//!
//! 指标完全在 Rust 内流转，无 FFI 回调到 Python。

use std::sync::{Arc, OnceLock};

use opentelemetry::metrics::{Counter, Gauge, Histogram, UpDownCounter};
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use parking_lot::Mutex;
use prometheus::{Registry, TextEncoder};

/// 所有 Actant 指标的类型化 OTel instrument。
struct Instruments {
    // -- 任务计数器 --
    tasks_submitted: Counter<u64>,
    tasks_completed: Counter<u64>,
    tasks_failed: Counter<u64>,
    tasks_timeout: Counter<u64>,
    tasks_retried: Counter<u64>,
    tasks_cancelled: Counter<u64>,

    // -- 工作流计数器 --
    workflows_submitted: Counter<u64>,
    workflows_completed: Counter<u64>,
    workflows_failed: Counter<u64>,
    workflows_cancelled: Counter<u64>,
    workflow_timeouts: Counter<u64>,
    workflows_recovered_corrupt: Counter<u64>,
    retry_scheduled: Counter<u64>,
    /// 各 capability 的 effect 调用次数，带 `capability` / `effect` 标签。
    capability_invocations: Counter<u64>,

    // -- Gossip 计数器 --
    gossip_updates_dropped: Counter<u64>,
    self_injected_events_dropped: Counter<u64>,

    // -- 故障转移计数器 --
    heartbeats_sent: Counter<u64>,
    failover_claims: Counter<u64>,
    failover_reschedules: Counter<u64>,
    /// 因执行节点失联而被终结的在途任务数（失联扫描补腿）。
    failover_node_lost_tasks: Counter<u64>,
    /// 因让位（对端 claim 胜出）而撤销的本地排队任务数。
    failover_relinquished_tasks: Counter<u64>,

    // -- Actor 计数器 --
    actors_spawned: Counter<u64>,
    actors_stopped: Counter<u64>,
    actors_failed: Counter<u64>,

    // -- Worker 进程池计数器 --
    /// worker 进程因崩溃 / 探活失败 / 超时 / 取消被回收的次数，带 `reason` 标签。
    worker_process_lost: Counter<u64>,
    /// worker 替补 spawn 失败次数（进程池收缩）。
    worker_replacement_failed: Counter<u64>,

    // -- Python 路由策略计数器 --
    /// Python `route_policy` 回调的决策结果，带 `outcome` 标签。
    route_policy_python_decisions: Counter<u64>,

    // -- 网络 / 事件总线计数器 --
    /// Tap 订阅者被跳过的累计事件数（订阅者通道满时丢弃计数的总和）。
    /// 无标签（全 topic 汇总）。名称不带 `_total` 后缀——OTel→Prometheus
    /// exporter 会对单调计数器统一追加 `_total`，自带后缀会导出成
    /// `..._total_total`。用于预警订阅者消费停滞。
    tap_lagged: Counter<u64>,

    // -- 存储 gauges --
    store_map_size_bytes: Gauge<u64>,
    store_used_bytes: Gauge<u64>,
    store_file_bytes: Gauge<u64>,
    store_utilization_ratio: Gauge<f64>,
    store_readers: Gauge<u64>,
    store_max_readers: Gauge<u64>,
    /// LMDB 容量类错误（MapFull / ReadersFull）累计次数。
    store_capacity_errors: Counter<u64>,

    // -- 任务转发计数器 --
    task_forward_succeeded: Counter<u64>,
    task_forward_failed: Counter<u64>,
    task_forward_fallback_local: Counter<u64>,
    task_forward_reroute: Counter<u64>,
    /// 因无匹配节点被延后（`Defer`）的任务次数。
    task_deferred: Counter<u64>,
    /// 因工作流已让位给对端而丢弃的已出队任务数。
    task_relinquished: Counter<u64>,

    // -- UpDownCounter（可增可减的仪表）--
    running_tasks: UpDownCounter<i64>,
    active_workflows: UpDownCounter<i64>,
    active_actors: UpDownCounter<i64>,
    connected_peers: UpDownCounter<i64>,
    cancelled_tasks_pending: UpDownCounter<i64>,

    // -- 直方图 --
    task_duration_ms: Histogram<u64>,
    cancel_latency_ms: Histogram<u64>,
    workflow_duration_ms: Histogram<u64>,
    scheduling_latency_ms: Histogram<u64>,
    payload_serialize_ms: Histogram<u64>,
    payload_deserialize_ms: Histogram<u64>,
    task_handler_ms: Histogram<u64>,
    event_bridge_ms: Histogram<u64>,
    actor_handle_message_ms: Histogram<u64>,
    direct_request_ms: Histogram<u64>,
}

impl Instruments {
    fn from_meter(meter: &opentelemetry::metrics::Meter) -> Self {
        Self {
            // -- 任务计数器 --
            tasks_submitted: meter
                .u64_counter("actant.tasks.submitted")
                .with_description("Total tasks submitted")
                .build(),
            tasks_completed: meter
                .u64_counter("actant.tasks.completed")
                .with_description("Total tasks completed")
                .build(),
            tasks_failed: meter
                .u64_counter("actant.tasks.failed")
                .with_description("Total tasks failed")
                .build(),
            tasks_timeout: meter
                .u64_counter("actant.tasks.timeout")
                .with_description("Total tasks timed out")
                .build(),
            tasks_retried: meter
                .u64_counter("actant.tasks.retried")
                .with_description("Total tasks retried")
                .build(),
            tasks_cancelled: meter
                .u64_counter("actant.tasks.cancelled")
                .with_description("Total tasks cancelled")
                .build(),

            // -- 工作流计数器 --
            workflows_submitted: meter
                .u64_counter("actant.workflows.submitted")
                .with_description("Total workflows submitted")
                .build(),
            workflows_completed: meter
                .u64_counter("actant.workflows.completed")
                .with_description("Total workflows completed")
                .build(),
            workflows_failed: meter
                .u64_counter("actant.workflows.failed")
                .with_description("Total workflows failed")
                .build(),
            workflows_cancelled: meter
                .u64_counter("actant.workflows.cancelled")
                .with_description("Total workflows terminated as cancelled")
                .build(),
            workflow_timeouts: meter
                .u64_counter("actant.workflows.timeouts")
                .with_description("Workflows timed out")
                .build(),
            workflows_recovered_corrupt: meter
                .u64_counter("actant.workflows.recovered_corrupt")
                .with_description("Workflows dropped during recovery due to corrupt persisted data")
                .build(),
            retry_scheduled: meter
                .u64_counter("actant.retry.scheduled")
                .with_description("Retry tasks scheduled")
                .build(),
            capability_invocations: meter
                .u64_counter("actant.capability.invocations")
                .with_description("Capability effect invocations by capability and effect kind")
                .build(),

            // -- Gossip 计数器 --
            gossip_updates_dropped: meter
                .u64_counter("actant.gossip.updates.dropped")
                .with_description(
                    "Gossip updates dropped (stale, oversized, unauthorized, or lagged)",
                )
                .build(),
            self_injected_events_dropped: meter
                .u64_counter("actant.network.self_injected.dropped")
                .with_description(
                    "Self-injected events dropped because the network event channel was full",
                )
                .build(),

            // -- 故障转移计数器 --
            heartbeats_sent: meter
                .u64_counter("actant.failover.heartbeats.sent")
                .with_description("Heartbeats sent")
                .build(),
            failover_claims: meter
                .u64_counter("actant.failover.claims")
                .with_description("Failover claims made")
                .build(),
            failover_reschedules: meter
                .u64_counter("actant.failover.reschedules")
                .with_description("Failover task reschedules")
                .build(),
            failover_relinquished_tasks: meter
                .u64_counter("actant.failover.relinquished_tasks")
                .with_description("Queued tasks dropped because another node claimed the workflow")
                .build(),
            failover_node_lost_tasks: meter
                .u64_counter("actant.failover.node_lost_tasks")
                .with_description(
                    "In-flight tasks settled as failed because their executor node was lost",
                )
                .build(),

            // -- Actor 计数器 --
            actors_spawned: meter
                .u64_counter("actant.actors.spawned")
                .with_description("Total actors spawned")
                .build(),
            actors_stopped: meter
                .u64_counter("actant.actors.stopped")
                .with_description("Total actors stopped")
                .build(),
            actors_failed: meter
                .u64_counter("actant.actors.failed")
                .with_description("Total actors failed")
                .build(),

            // -- Worker 进程池计数器 --
            worker_process_lost: meter
                .u64_counter("actant.workers.process_lost")
                .with_description("Worker processes lost or recycled, by reason")
                .build(),
            worker_replacement_failed: meter
                .u64_counter("actant.workers.replacement_failed")
                .with_description("Worker replacement spawn failures")
                .build(),

            // -- Python 路由策略计数器 --
            route_policy_python_decisions: meter
                .u64_counter("actant.route_policy.python_decisions")
                .with_description(
                    "Python route policy outcomes (applied/abstain/error/gil_unavailable)",
                )
                .build(),

            // -- 网络 / 事件总线计数器 --
            tap_lagged: meter
                .u64_counter("actant.tap.lagged")
                .with_description("Tap events skipped by lagged subscribers")
                .build(),

            // -- 存储 gauges --
            store_map_size_bytes: meter
                .u64_gauge("actant.store.map_size_bytes")
                .with_description("Configured LMDB mmap limit (virtual address reservation)")
                .build(),
            store_used_bytes: meter
                .u64_gauge("actant.store.used_bytes")
                .with_description("Bytes occupied by live data, excluding free pages")
                .build(),
            store_file_bytes: meter
                .u64_gauge("actant.store.file_bytes")
                .with_description("Data file high-water mark including reusable free pages")
                .build(),
            store_utilization_ratio: meter
                .f64_gauge("actant.store.utilization_ratio")
                .with_description("Data file high-water mark divided by the configured map size")
                .build(),
            store_readers: meter
                .u64_gauge("actant.store.readers")
                .with_description("Currently active LMDB reader slots")
                .build(),
            store_max_readers: meter
                .u64_gauge("actant.store.max_readers")
                .with_description("Configured LMDB reader slot limit")
                .build(),
            store_capacity_errors: meter
                .u64_counter("actant.store.capacity_errors")
                .with_description("LMDB MapFull / ReadersFull errors")
                .build(),

            // -- 任务转发计数器 --
            task_forward_succeeded: meter
                .u64_counter("actant.tasks.forward.succeeded")
                .with_description("Tasks successfully forwarded to remote nodes")
                .build(),
            task_forward_failed: meter
                .u64_counter("actant.tasks.forward.failed")
                .with_description("Task forwarding attempts that failed")
                .build(),
            task_forward_fallback_local: meter
                .u64_counter("actant.tasks.forward.fallback_local")
                .with_description("Tasks that fell back to local execution after forwarding failed")
                .build(),
            task_forward_reroute: meter
                .u64_counter("actant.tasks.forward.reroute")
                .with_description("Tasks re-routed to a different node")
                .build(),
            task_deferred: meter
                .u64_counter("actant.tasks.deferred")
                .with_description("Tasks deferred because no node satisfies placement requirements")
                .build(),
            task_relinquished: meter
                .u64_counter("actant.tasks.relinquished")
                .with_description(
                    "Dequeued tasks dropped because another node holds the workflow lease",
                )
                .build(),

            // -- UpDownCounter --
            running_tasks: meter
                .i64_up_down_counter("actant.tasks.running")
                .with_description("Currently running tasks")
                .build(),
            active_workflows: meter
                .i64_up_down_counter("actant.workflows.active")
                .with_description("Currently active workflows")
                .build(),
            active_actors: meter
                .i64_up_down_counter("actant.actors.active")
                .with_description("Currently active actors")
                .build(),
            connected_peers: meter
                .i64_up_down_counter("actant.network.connected_peers")
                .with_description("Connected peer count")
                .build(),
            cancelled_tasks_pending: meter
                .i64_up_down_counter("actant.tasks.cancelled_pending")
                .with_description(
                    "Currently pending cancelled tasks (registered but not yet resolved)",
                )
                .build(),

            // -- 直方图 --
            task_duration_ms: meter
                .u64_histogram("actant.tasks.duration_ms")
                .with_description("Task duration in ms")
                .build(),
            cancel_latency_ms: meter
                .u64_histogram("actant.tasks.cancel_latency_ms")
                .with_description("Time from cancel request to task termination in ms")
                .build(),
            workflow_duration_ms: meter
                .u64_histogram("actant.workflows.duration_ms")
                .with_description("Workflow duration in ms")
                .build(),
            scheduling_latency_ms: meter
                .u64_histogram("actant.scheduler.latency_ms")
                .with_description("Scheduling latency in ms")
                .build(),
            payload_serialize_ms: meter
                .u64_histogram("actant.payload.serialize_ms")
                .with_description("Payload serialization latency in ms")
                .build(),
            payload_deserialize_ms: meter
                .u64_histogram("actant.payload.deserialize_ms")
                .with_description("Payload deserialization latency in ms")
                .build(),
            task_handler_ms: meter
                .u64_histogram("actant.tasks.handler_ms")
                .with_description("Task handler execution latency in ms")
                .build(),
            event_bridge_ms: meter
                .u64_histogram("actant.event_bridge.latency_ms")
                .with_description(
                    "Event bridge conversion and callback latency per delivered batch in ms",
                )
                .build(),
            actor_handle_message_ms: meter
                .u64_histogram("actant.actor.handle_message_ms")
                .with_description("Actor handle_message latency in ms")
                .build(),
            direct_request_ms: meter
                .u64_histogram("actant.network.direct_request_ms")
                .with_description("Direct request round-trip latency in ms")
                .build(),
        }
    }
}

/// 包装为 `Arc`，使 `Instruments` 句柄可从锁中克隆并在不持有锁的情况下使用。
/// OTel instrument 句柄克隆开销很小。
static INSTRUMENTS: parking_lot::RwLock<Option<Arc<Instruments>>> = parking_lot::RwLock::new(None);
static REGISTRY: Mutex<Option<Arc<Registry>>> = Mutex::new(None);
/// `init()` 的互斥：并发调用只允许一个构建 provider，其余等待后直接复用。
static INIT_LOCK: Mutex<()> = Mutex::new(());

static NOOP_INSTRUMENTS: OnceLock<Arc<Instruments>> = OnceLock::new();

fn instruments() -> Arc<Instruments> {
    // 读快路径无锁：任务结算热路径（每任务 ≥2 次指标调用）不再过全局互斥。
    if let Some(inst) = INSTRUMENTS.read().clone() {
        return inst;
    }
    // 未初始化：返回共享的 no-op 缓存，绝不写入全局槽位——写槽位会让后续
    // `init()` 误判“已初始化”提前返回，Prometheus registry 永远为空。
    // no-op 缓存避免未 init 的嵌入方在任务结算热路径上每次调用重建
    // ~30 个 OTel instrument；no-op instrument 的调用是无害计数。
    NOOP_INSTRUMENTS
        .get_or_init(|| {
            let meter = opentelemetry::global::meter("actant");
            Arc::new(Instruments::from_meter(&meter))
        })
        .clone()
}

/// 初始化带 Prometheus exporter 的 OpenTelemetry 指标管道，可选启用 OTLP gRPC exporter。
///
/// # OTLP gRPC exporter 启用条件
///
/// 当环境变量 `OTEL_EXPORTER_OTLP_ENDPOINT` 非空时，自动挂载 OTLP gRPC
/// exporter，将周期性 metric export 到指定 OTel Collector
/// （例如 `http://localhost:4317`。当前 feature 集未启用 TLS，
/// `https://` endpoint 会在启动时报错——需要 TLS 时为 opentelemetry-otlp
/// 追加 `tls-ring` feature）。
/// 遵循 OTel 规范的环境变量约定，便于在 K8s 中通过 Sidecar 注入 Collector 地址。
///
/// 认证头遵循 OTel 规范的 `OTEL_EXPORTER_OTLP_HEADERS`
/// （`key=value,key=value`）与 signal 专属变量约定，由 opentelemetry-otlp
/// 内建解析（支持 URL 解码）——本模块不做二次解析，避免两种语义并存。
///
/// 若环境变量未设置或为空，仅使用 Prometheus exporter（未配置 OTLP 时的默认形态）。
///
/// # 多 reader 协同
///
/// `SdkMeterProvider` 支持同时挂载多个 reader：Prometheus exporter（pull 模型）
/// 与 OTLP exporter（push 模型）共存，所有 instrument 都会同时报告到两端。
///
/// 由 `PyRuntimeCore::start()` 调用。幂等：同一进程内首次成功初始化生效，
/// 后续调用直接返回——指标管道是进程级资源（全局 provider + OTLP 周期导出
/// 线程），重复初始化不会替换也不重建任何 provider。
///
/// 返回 `Err` 而非 panic，使调用方能在指标管道无法构建时以适当的错误类型
/// 上报（映射为 `ActantError::Metrics` → `MetricsError`）。初始化失败时
/// `INSTRUMENTS` 保持 `None`，后续调用可重试。
pub fn init() -> Result<(), crate::common::ActantError> {
    let _init_guard = INIT_LOCK.lock();
    if REGISTRY.lock().is_some() {
        tracing::debug!("metrics pipeline already initialized; skipping re-init");
        return Ok(());
    }
    let registry = Registry::new();
    let prom_exporter = opentelemetry_prometheus::exporter()
        .with_registry(registry.clone())
        .build()
        .map_err(|e| {
            crate::common::ActantError::Metrics(format!("failed to build Prometheus exporter: {e}"))
        })?;

    let mut provider_builder = SdkMeterProvider::builder().with_reader(prom_exporter);

    // 条件启用 OTLP gRPC exporter：环境变量非空时挂载。
    if let Ok(endpoint) = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT") {
        if !endpoint.trim().is_empty() {
            use opentelemetry_otlp::{MetricExporter, WithExportConfig};

            let mut builder = MetricExporter::builder().with_tonic();

            // 设置 endpoint（HasExportConfig trait 提供）。
            builder = builder.with_endpoint(endpoint.clone());

            // 仅导出 metrics（traces 通过 tracing pipeline 单独处理）。
            let exporter = builder.build().map_err(|e| {
                crate::common::ActantError::Metrics(format!(
                    "failed to build OTLP metric exporter for endpoint '{endpoint}': {e}"
                ))
            })?;
            // 包装为 PeriodicReader：默认 60s 间隔，后台线程周期性 export。
            // 间隔可通过 OTEL_METRIC_EXPORT_INTERVAL 环境变量覆盖（毫秒）。
            let periodic_reader =
                opentelemetry_sdk::metrics::PeriodicReader::builder(exporter).build();
            tracing::info!(endpoint = %endpoint, "OTLP gRPC metric exporter enabled");
            provider_builder = provider_builder.with_reader(periodic_reader);
        }
    }

    let provider = provider_builder.build();

    opentelemetry::global::set_meter_provider(provider);

    // 从已配置的 provider 创建所有 instrument。
    let meter = opentelemetry::global::meter("actant");
    *INSTRUMENTS.write() = Some(Arc::new(Instruments::from_meter(&meter)));
    *REGISTRY.lock() = Some(Arc::new(registry));
    Ok(())
}

/// 生成所有已注册指标的 Prometheus 文本展示格式。
///
/// 若未调用 `init()`，返回空字符串。编码失败（理论上仅 fmt 错误）记录 warn
/// 并返回空字符串，不把错误静默吞掉。
pub fn prometheus_text() -> String {
    let guard = REGISTRY.lock();
    match guard.as_ref() {
        Some(registry) => {
            let encoder = TextEncoder::new();
            let metric_families = registry.gather();
            match encoder.encode_to_string(&metric_families) {
                Ok(text) => text,
                Err(e) => {
                    tracing::warn!(error = %e, "failed to encode Prometheus metrics text");
                    String::new()
                }
            }
        }
        None => String::new(),
    }
}

pub fn inc_tasks_submitted() {
    instruments().tasks_submitted.add(1, &[]);
}

/// 批量 submit 时的计数器累加（避免循环调用 inc_tasks_submitted 的开销）。
pub fn inc_tasks_submitted_by(n: u64) {
    if n == 0 {
        return;
    }
    instruments().tasks_submitted.add(n, &[]);
}

pub fn inc_tasks_completed() {
    instruments().tasks_completed.add(1, &[]);
}

pub fn inc_tasks_failed() {
    instruments().tasks_failed.add(1, &[]);
}

pub fn inc_tasks_timeout() {
    instruments().tasks_timeout.add(1, &[]);
}

pub fn inc_tasks_retried() {
    instruments().tasks_retried.add(1, &[]);
}

pub fn inc_tasks_cancelled() {
    instruments().tasks_cancelled.add(1, &[]);
}

pub fn inc_workflows_submitted() {
    instruments().workflows_submitted.add(1, &[]);
}

pub fn inc_workflows_completed() {
    instruments().workflows_completed.add(1, &[]);
}

pub fn inc_workflows_failed() {
    instruments().workflows_failed.add(1, &[]);
}

/// 以取消收尾（全部节点终态、无失败、存在被取消节点）的工作流计数。
pub fn inc_workflows_cancelled() {
    instruments().workflows_cancelled.add(1, &[]);
}

pub fn inc_workflow_timeouts() {
    instruments().workflow_timeouts.add(1, &[]);
}

/// 因持久化数据损坏而在恢复期间被整体丢弃的 workflow 计数。
pub fn inc_workflows_recovered_corrupt() {
    instruments().workflows_recovered_corrupt.add(1, &[]);
}

pub fn inc_retry_scheduled() {
    instruments().retry_scheduled.add(1, &[]);
}

/// 记录一次 capability effect 调用。
///
/// `effect` 为 `ask` / `perform` / `emit`；标签基数由用户注册的 capability
/// 数量决定。该计数覆盖 Python 侧 `actant.ask/perform/perform_batch/emit`
/// 公共入口；Rust 内部分派（如 Worker 执行任务）以及框架内部的
/// Store / ValueStore 读写都不经此处。
pub fn inc_capability_invocation(capability: &str, effect: &str) {
    let labels = [
        KeyValue::new("capability", capability.to_string()),
        KeyValue::new("effect", effect.to_string()),
    ];
    instruments().capability_invocations.add(1, &labels);
}

pub fn inc_gossip_updates_dropped() {
    instruments().gossip_updates_dropped.add(1, &[]);
}

/// 本地注入事件（超时取消回环）因事件通道满而被丢弃的计数。
pub fn inc_self_injected_events_dropped() {
    instruments().self_injected_events_dropped.add(1, &[]);
}

pub fn inc_heartbeats_sent() {
    instruments().heartbeats_sent.add(1, &[]);
}

pub fn inc_failover_claims() {
    instruments().failover_claims.add(1, &[]);
}

pub fn inc_failover_reschedules() {
    instruments().failover_reschedules.add(1, &[]);
}

pub fn inc_failover_relinquished_tasks(count: u64) {
    if count > 0 {
        instruments().failover_relinquished_tasks.add(count, &[]);
    }
}

pub fn inc_failover_node_lost_tasks() {
    instruments().failover_node_lost_tasks.add(1, &[]);
}

pub fn inc_actors_spawned() {
    instruments().actors_spawned.add(1, &[]);
}

pub fn inc_actors_stopped() {
    instruments().actors_stopped.add(1, &[]);
}

pub fn inc_actors_failed() {
    instruments().actors_failed.add(1, &[]);
}

/// 记录一次 worker 进程回收。
///
/// `reason` 是固定枚举（`exited` / `probe_failed` / `dispatch_write_failed` /
/// `result_read_error` / `cancel_race` / `cancel_grace_exceeded` /
/// `hard_timeout` / `eof`），保证标签基数有界。
pub fn inc_worker_process_lost(reason: &'static str) {
    instruments()
        .worker_process_lost
        .add(1, &[KeyValue::new("reason", reason)]);
}

/// 记录一次 worker 替补 spawn 失败（进程池收缩）。
pub fn inc_worker_replacement_failed() {
    instruments().worker_replacement_failed.add(1, &[]);
}

/// 记录一次 Python `route_policy` 回调结果。
///
/// `outcome` 是固定枚举（`applied` / `abstain` / `error` /
/// `gil_unavailable`），用于区分策略生效、弃权、异常回退与 GIL 不可用降级。
pub fn inc_route_policy_python_decision(outcome: &'static str) {
    instruments()
        .route_policy_python_decisions
        .add(1, &[KeyValue::new("outcome", outcome)]);
}

pub fn inc_tap_lagged(n: u64) {
    instruments().tap_lagged.add(n, &[]);
}

/// 记录一次存储容量快照。
///
/// 由 `Store::storage_stats` 在读取后调用：打开节点时至少记录一次，
/// 运维侧可周期性调用 `storage_stats` 刷新。
pub fn set_store_stats(
    map_size: u64,
    used_bytes: u64,
    file_bytes: u64,
    readers: u64,
    max_readers: u64,
) {
    let instr = instruments();
    instr.store_map_size_bytes.record(map_size, &[]);
    instr.store_used_bytes.record(used_bytes, &[]);
    instr.store_file_bytes.record(file_bytes, &[]);
    instr.store_readers.record(readers, &[]);
    instr.store_max_readers.record(max_readers, &[]);

    let ratio = if map_size == 0 {
        0.0
    } else {
        file_bytes as f64 / map_size as f64
    };
    instr.store_utilization_ratio.record(ratio, &[]);
}

/// 记录一次 LMDB 容量类错误（`MapFull` / `ReadersFull`）。
pub fn record_store_capacity_error() {
    instruments().store_capacity_errors.add(1, &[]);
}

pub fn inc_task_forward_succeeded() {
    instruments().task_forward_succeeded.add(1, &[]);
}

pub fn inc_task_forward_failed() {
    instruments().task_forward_failed.add(1, &[]);
}

pub fn inc_task_forward_fallback_local() {
    instruments().task_forward_fallback_local.add(1, &[]);
}

pub fn inc_task_forward_reroute() {
    instruments().task_forward_reroute.add(1, &[]);
}

/// 记录一次因工作流让位（对端 claim 胜出）而丢弃的已出队任务。
pub fn inc_task_relinquished() {
    instruments().task_relinquished.add(1, &[]);
}

pub fn inc_task_deferred() {
    instruments().task_deferred.add(1, &[]);
}

pub fn inc_running_tasks() {
    instruments().running_tasks.add(1, &[]);
}

pub fn dec_running_tasks() {
    instruments().running_tasks.add(-1, &[]);
}

pub fn inc_active_workflows() {
    instruments().active_workflows.add(1, &[]);
}

pub fn dec_active_workflows() {
    instruments().active_workflows.add(-1, &[]);
}

pub fn inc_active_actors() {
    instruments().active_actors.add(1, &[]);
}

pub fn dec_active_actors() {
    instruments().active_actors.add(-1, &[]);
}

pub fn inc_connected_peers() {
    instruments().connected_peers.add(1, &[]);
}

pub fn dec_connected_peers() {
    instruments().connected_peers.add(-1, &[]);
}

pub fn inc_cancelled_tasks_pending() {
    instruments().cancelled_tasks_pending.add(1, &[]);
}

pub fn dec_cancelled_tasks_pending() {
    instruments().cancelled_tasks_pending.add(-1, &[]);
}

pub fn dec_cancelled_tasks_pending_by(n: i64) {
    instruments().cancelled_tasks_pending.add(-n, &[]);
}

pub fn observe_task_duration_ms(value: u64) {
    instruments().task_duration_ms.record(value, &[]);
}

pub fn observe_cancel_latency_ms(value: u64) {
    instruments().cancel_latency_ms.record(value, &[]);
}

pub fn observe_workflow_duration_ms(value: u64) {
    instruments().workflow_duration_ms.record(value, &[]);
}

pub fn observe_scheduling_latency_ms(value: u64) {
    instruments().scheduling_latency_ms.record(value, &[]);
}

pub fn observe_payload_serialize_ms(value: u64) {
    instruments().payload_serialize_ms.record(value, &[]);
}

pub fn observe_payload_deserialize_ms(value: u64) {
    instruments().payload_deserialize_ms.record(value, &[]);
}

pub fn observe_task_handler_ms(value: u64) {
    instruments().task_handler_ms.record(value, &[]);
}

pub fn observe_event_bridge_ms(value: u64) {
    instruments().event_bridge_ms.record(value, &[]);
}

pub fn observe_actor_handle_message_ms(value: u64) {
    instruments().actor_handle_message_ms.record(value, &[]);
}

pub fn observe_direct_request_ms(value: u64) {
    instruments().direct_request_ms.record(value, &[]);
}

#[cfg(test)]
#[path = "../../../tests/rust/unit/metrics.rs"]
mod tests;
