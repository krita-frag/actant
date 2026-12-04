//! PyO3 边界的数据类型、转换原语与异步桥接。

use std::sync::{atomic, OnceLock};

use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::py::thread::GilThread;
use actant_core::common::{Placement, PlatformInfo};
use actant_core::runtime::capability::StoreReq;
use actant_core::runtime::state::StorageStats;

use super::config::PyRetryPolicy;
use super::placement::placement_from_py;

/// `PlatformInfo` → Python dict / None。
///
/// `peers()` 与 `route_policy` 候选共用同一形状；两处各写一遍时新增字段
/// 必然漏一处，观测面就会出现两个不一致的 platform 视图。
pub(crate) fn platform_to_py(
    py: Python<'_>,
    platform: Option<&PlatformInfo>,
) -> PyResult<Py<PyAny>> {
    match platform {
        Some(info) => {
            let dict = PyDict::new(py);
            dict.set_item("os", &info.os)?;
            dict.set_item("arch", &info.arch)?;
            dict.set_item("actant_version", &info.actant_version)?;
            dict.set_item("host_runtime", info.host_runtime.clone())?;
            Ok(dict.into_any().unbind())
        }
        None => Ok(py.None()),
    }
}

/// 缓存高频属性名的 interned PyString，避免每次 getattr 都新建 Python 字符串对象。
///
/// 仅覆盖 `StoreReq` 解码用到的字段名。
fn intern_attr<'py>(py: Python<'py>, name: &str) -> Bound<'py, pyo3::types::PyString> {
    match name {
        "key" => pyo3::intern!(py, "key").clone(),
        "op" => pyo3::intern!(py, "op").clone(),
        "value" => pyo3::intern!(py, "value").clone(),
        "entries" => pyo3::intern!(py, "entries").clone(),
        _ => pyo3::types::PyString::new(py, name),
    }
}

fn get_string<'py, D>(ob: D, name: &str) -> PyResult<String>
where
    D: AsRef<Bound<'py, PyAny>>,
{
    let ob = ob.as_ref();
    let py = ob.py();
    ob.getattr(intern_attr(py, name))?.extract()
}

fn get_bytes<'py, D>(ob: D, name: &str) -> PyResult<Vec<u8>>
where
    D: AsRef<Bound<'py, PyAny>>,
{
    let ob = ob.as_ref();
    let py = ob.py();
    ob.getattr(intern_attr(py, name))?.extract()
}

pub(crate) fn bytes_response<'py>(
    py: Python<'py>,
    data: impl AsRef<[u8]>,
) -> PyResult<Bound<'py, PyAny>> {
    use pyo3::types::PyBytes;
    Ok(PyBytes::new(py, data.as_ref()).into_any())
}

/// 孤儿规则禁止跨 crate 实现 `FromPyObject`——PyO3 桥直接调用本函数完成
/// `StoreReq` 解码。Python 侧仍使用 dataclass，无需同步修改。
pub(crate) fn extract_storereq(ob: &Bound<'_, PyAny>) -> PyResult<StoreReq> {
    let op: String = get_string(ob, "op")?;
    match op.as_str() {
        "put" => Ok(StoreReq::Put {
            key: get_bytes(ob, "key")?,
            value: get_bytes(ob, "value")?,
        }),
        "get" => Ok(StoreReq::Get {
            key: get_bytes(ob, "key")?,
        }),
        "delete" => Ok(StoreReq::Delete {
            key: get_bytes(ob, "key")?,
        }),
        "put_batch" => {
            let entries: Vec<(Vec<u8>, Vec<u8>)> =
                ob.getattr(intern_attr(ob.py(), "entries"))?.extract()?;
            Ok(StoreReq::PutBatch { entries })
        }
        _ => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown StoreReq op: {}",
            op
        ))),
    }
}

pub(crate) enum FutureResultToPy {
    Value(Py<PyAny>),
    Err(PyErr),
}

/// 状态机：0 = Pending，1 = Completed
const STATE_PENDING: u8 = 0;
const STATE_COMPLETED: u8 = 1;

/// 自定义 awaitable，用于没有 asyncio running loop 的同步上下文。
/// 在异步上下文中优先返回标准 asyncio.Future。
#[pyclass(frozen, freelist = 128, module = "actant.actant")]
pub(crate) struct PyAsyncAwaitable {
    state: atomic::AtomicU8,
    result: OnceLock<FutureResultToPy>,
}

impl PyAsyncAwaitable {
    pub(crate) fn new() -> Self {
        Self {
            state: atomic::AtomicU8::new(STATE_PENDING),
            result: OnceLock::new(),
        }
    }

    pub(crate) fn set_result(pyself: Py<Self>, py: Python, result: FutureResultToPy) {
        let rself = pyself.get();
        match rself.result.set(result) {
            Ok(_) => {}
            Err(_) => {
                tracing::warn!("set_result: result already set (duplicate completion)");
            }
        }
        rself
            .state
            .store(STATE_COMPLETED, atomic::Ordering::Release);
        pyself.drop_ref(py);
    }
}

#[pymethods]
impl PyAsyncAwaitable {
    fn __await__(pyself: PyRef<'_, Self>) -> PyRef<'_, Self> {
        pyself
    }

    fn __iter__(pyself: PyRef<'_, Self>) -> PyRef<'_, Self> {
        pyself
    }

    fn __next__(&self, py: Python) -> PyResult<Option<Py<PyAny>>> {
        if self.state.load(atomic::Ordering::Acquire) == STATE_COMPLETED {
            let result = self.result.get().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err(
                    "awaitable completed but result is missing (internal invariant violated)",
                )
            })?;
            return match result {
                FutureResultToPy::Value(v) => Err(PyStopIteration::new_err(v.clone_ref(py))),
                FutureResultToPy::Err(e) => Err(e.clone_ref(py)),
            };
        }

        Ok(Some(py.None()))
    }
}

/// 进程级缓存的 `asyncio` 模块引用。
///
/// `py.import("asyncio")` 每次调用都会在 `sys.modules` 中做 dict 查找
/// （~200ns-1μs）。在 `future_into_py_iter` 等热路径中缓存 `Py<PyModule>`
/// 可省去 dict 查找，直接 `.bind(py)` 借用（~10ns）。
///
/// `OnceLock` 保证只初始化一次；`Py<PyModule>` 是 `Send + Sync`，
/// 可安全存储在 `static` 中。初始化在持 GIL 状态下完成（由 `Python` token 保证）。
static ASYNCIO_MODULE: OnceLock<Py<pyo3::types::PyModule>> = OnceLock::new();

/// 获取缓存的 `asyncio` 模块（首次调用时 import，后续直接 bind）。
///
/// 返回 `Bound<'py, PyModule>`（owned），需要一次 `clone_ref`（atomic ++）
/// 但省去了 `sys.modules` dict 查找 + `__import__` 路径，净收益在热路径显著。
fn get_asyncio<'py>(py: Python<'py>) -> PyResult<Bound<'py, pyo3::types::PyModule>> {
    if let Some(cached) = ASYNCIO_MODULE.get() {
        // 已缓存：clone_ref 取 owned Bound。比 py.import 少了 dict 查找。
        return Ok(cached.clone_ref(py).into_bound(py));
    }
    // 首次：import 并缓存。unbind 转为 Py<PyModule>（不持 GIL 生命周期）。
    // 重复 set 仅首胜、返回 Err 被丢弃无害——并发首次调用时后者取到的是
    // 同一 asyncio 模块，谁进缓存语义一致。
    let module = py.import("asyncio")?;
    let _ = ASYNCIO_MODULE.set(module.clone().unbind());
    Ok(module)
}

/// asyncio.Future 的终态回调桥：Future 进入终态（含 ``cancel()``）时向
/// tokio 侧发送一次取消信号。
///
/// 仅由 [`future_into_py_iter`] 在装配取消信令时创建。正常完成路径同样会
/// 触发本回调，彼时接收端已随等待 future 结束，发送返回 `Err` 属预期。
#[pyclass(module = "actant.actant")]
pub(crate) struct PyFutureDoneNote {
    /// `Option` 包裹：信令只发一次，发送后即失效；`Mutex` 提供同步访问
    /// （oneshot `Sender` 非 `Sync`）。
    tx: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl PyFutureDoneNote {
    fn new(tx: tokio::sync::oneshot::Sender<()>) -> Self {
        Self {
            tx: parking_lot::Mutex::new(Some(tx)),
        }
    }
}

#[pymethods]
impl PyFutureDoneNote {
    /// Future 终态回调（loop 线程执行）。
    fn __call__(&self) {
        let Some(tx) = self.tx.lock().take() else {
            // 信令只发一次：done 回调不会对同一 Future 重复触发，重复进入
            // 直接忽略。
            return;
        };
        // 发送失败仅出现在正常完成路径：等待 future 已结束、接收端已 drop，
        // 取消已无对象——确无需处理（每次完成都会走到，不记录日志避免噪音）。
        let _ = tx.send(());
    }
}

/// loop 线程回调：把 tokio 侧产出的结果写入 asyncio.Future。
///
/// ``done()`` 检查与 ``set_result`` / ``set_exception`` 的属性访问全部在
/// 本回调内（loop 线程）完成：检查与写入同线程后，Python 侧 cancel 与
/// 结果写入之间不存在跨线程竞态窗口，不会对已取消 Future 调
/// ``set_result`` 而在 loop 内抛未处理 `InvalidStateError`。与 Python 侧
/// `_set_aio_result` 的守卫语义一致。
#[pyclass(module = "actant.actant")]
pub(crate) struct PyFutureResultSetter {
    fut: Py<PyAny>,
    /// `take()` 保证结果只写一次；`Mutex` 提供内部可变性（pyclass 方法
    /// 只有 `&self` 视图，且 pyclass 要求整体 `Sync`）。回调由 loop 串行
    /// 执行，锁无竞争。
    result: parking_lot::Mutex<Option<FutureResultToPy>>,
}

#[pymethods]
impl PyFutureResultSetter {
    fn __call__(pyself: PyRef<'_, Self>, py: Python<'_>) -> PyResult<()> {
        let fut = pyself.fut.bind(py);
        let fut_done = fut.getattr("done")?.call0()?.extract::<bool>()?;
        if fut_done {
            return Ok(());
        }
        match pyself.result.lock().take() {
            Some(FutureResultToPy::Value(v)) => {
                fut.call_method1("set_result", (v,))?;
            }
            Some(FutureResultToPy::Err(e)) => {
                fut.call_method1("set_exception", (e,))?;
            }
            // done=false 但结果已被取走：重复回调防御，无事可做。
            None => {}
        }
        Ok(())
        // 异常向外传播到 loop 的回调处理器（call_exception_handler），
        // 由 asyncio 记录，不静默吞掉。
    }
}

/// 把纯 Rust 结果的 tokio future 桥接为 Python awaitable。
///
/// - future 只产出 Rust 数据（`V`）；Python 对象编码由 `encode` 闭包在
///   `send_or_run` 已持 GIL 的执行点完成——tokio future 内零 `Python::attach`，
///   解释器收尾期 attach 会 abort 进程（见 `thread.rs` 的 `try_attach`），
///   且 GIL 被长持有时不会挂起整个 tokio worker。
/// - 批量调用方在 `encode` 内一次 GIL 获取完成全部编码与组装（无 N+1 次
///   GIL 往返）。
/// - `cancel`：可选的 Python 侧放弃等待信令。`Some` 时给 asyncio.Future 装
///   done 回调（[`PyFutureDoneNote`]），Future 进入终态（含 ``cancel()``）即
///   发送一次信号；等待 future 可用 `tokio::select!` 挂取消臂释放底层资源。
///   同步回退路径（无 running loop）没有可观察的取消面，发送端被丢弃，
///   接收端得到 `Err`（取消臂据此退化为纯等待）。
pub(crate) fn future_into_py_iter<'py, F, V, Enc>(
    py: Python<'py>,
    handle: tokio::runtime::Handle,
    gil_thread: &GilThread,
    fut: F,
    encode: Enc,
    cancel: Option<tokio::sync::oneshot::Sender<()>>,
) -> PyResult<Bound<'py, PyAny>>
where
    F: std::future::Future<Output = V> + Send + 'static,
    V: Send + 'static,
    Enc: FnOnce(Python<'_>, V) -> PyResult<Py<PyAny>> + Send + 'static,
{
    let asyncio = get_asyncio(py)?;

    // 优先使用 asyncio.Future：在 async 上下文中有 running loop，
    // 通过 loop.call_soon_threadsafe 从 tokio 任务线程安全设置结果。
    // 失败时回退到自定义 PyAsyncAwaitable，兼容同步/非 asyncio 上下文。
    let loop_obj: Option<Bound<'py, PyAny>> = match asyncio.call_method0("get_running_loop") {
        Ok(loop_obj) => Some(loop_obj),
        Err(e) => {
            tracing::debug!(
                error = %e,
                "no asyncio running loop, falling back to PyAsyncAwaitable"
            );
            None
        }
    };

    if let Some(loop_obj) = loop_obj {
        let py_fut = loop_obj.call_method0("create_future")?;

        // 取消信令装配（必须在 awaitable 返回给 Python 之前完成）：Future
        // 进入终态（含 cancel()）即触发 done 回调发送一次信号，等待 future
        // 据此立即释放底层等待资源。add_done_callback 在 loop 线程调用
        //（本函数持有 GIL 且 running loop 存在），此时 Future 不可能已 done。
        if let Some(cancel_tx) = cancel {
            let note = Py::new(py, PyFutureDoneNote::new(cancel_tx))?;
            py_fut.call_method1("add_done_callback", (note,))?;
        }

        let loop_ref = loop_obj.clone().unbind();
        let fut_ref = py_fut.clone().unbind();

        let gw = gil_thread.clone();
        handle.spawn(async move {
            let result = fut.await;
            // 使用 send_or_run 而非 send：bounded channel 满时降级为
            // 当前 tokio 线程直接 attach 同步执行。这里闭包只做结果编码与
            // 投递（µs 级），降级阻塞可接受；避免无界堆积内存。
            gw.send_or_run(move |py| {
                // Python 对象编码在此完成（已在 GIL 上）：tokio future 内
                // 不出现任何 Python::attach / with_gil。
                let result = match encode(py, result) {
                    Ok(v) => FutureResultToPy::Value(v),
                    Err(e) => FutureResultToPy::Err(e),
                };
                // done() 检查与 set_result 都在回调内（loop 线程）完成：
                // 本闭包的执行线程（gil thread / 降级 tokio 线程）只负责投递，
                // 消除「cancel 发生在检查之后、set_result 执行之前」的跨线程
                // 竞态窗口。
                let setter = Py::new(
                    py,
                    PyFutureResultSetter {
                        fut: fut_ref,
                        result: parking_lot::Mutex::new(Some(result)),
                    },
                );
                let setter = match setter {
                    Ok(setter) => setter,
                    // 构造失败仅可能出现在解释器收尾期：Future 永不 resolve，
                    // 但进程正在退出，Future 会被 GC 回收。
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "failed to build future setter; Future will not resolve"
                        );
                        return;
                    }
                };
                // call_soon_threadsafe 失败通常表示 event loop 已关闭
                // （Python 解释器关闭中）。此时 Future 永远不会 resolve，
                // 但程序正在退出，Future 会被 GC 回收。记录 warning 使问题
                // 可观测，避免静默挂起。
                if let Err(e) = loop_ref
                    .bind(py)
                    .call_method1("call_soon_threadsafe", (setter,))
                {
                    tracing::warn!(
                        error = %e,
                        "call_soon_threadsafe(set_result) failed; \
                         event loop may be closed; Future will not resolve"
                    );
                }
            });
        });

        return Ok(py_fut);
    }

    // 同步回退：PyAsyncAwaitable 没有可观察的取消面，丢弃取消信令发送端
    // （接收端得到 Err，等待 future 侧的取消臂据此退化为纯等待）。
    drop(cancel);

    // Fallback：无 running loop 时使用自定义 awaitable。
    let aw = Py::new(py, PyAsyncAwaitable::new())?;
    let py_fut = aw.clone_ref(py);

    let gw = gil_thread.clone();
    handle.spawn(async move {
        let result = fut.await;
        // 同上：send_or_run 在 bounded channel 满时降级同步执行。
        gw.send_or_run(move |py| {
            let result = match encode(py, result) {
                Ok(v) => FutureResultToPy::Value(v),
                Err(e) => FutureResultToPy::Err(e),
            };
            PyAsyncAwaitable::set_result(aw, py, result);
        });
    });

    Ok(py_fut.into_any().into_bound(py))
}

#[pyclass(name = "_TaskCompletion", skip_from_py_object)]
#[derive(Clone)]
pub struct PyTaskCompletion {
    #[pyo3(get)]
    pub workflow_id: String,
    #[pyo3(get)]
    pub task_id: String,
    #[pyo3(get)]
    pub task_name: String,
    #[pyo3(get)]
    pub state: String,
    #[pyo3(get)]
    pub result: Option<Vec<u8>>,
    /// 失败任务的异常帧（宿主编码），供 `result()` / `exception()` 还原原异常
    /// 类型。仅本地结算携带；跨节点失败只有 `error` 文本。
    #[pyo3(get)]
    pub payload: Option<Vec<u8>>,
    #[pyo3(get)]
    pub error: Option<String>,
    #[pyo3(get)]
    pub target_node: Option<String>,
    /// 产出该结果的派发代数。结果上报（`report_task_results_batch`）必须原样带回，
    /// 编排器据此丢弃被放弃那次执行的迟到结果。
    #[pyo3(get)]
    pub attempt: u32,
}

/// 本地存储容量快照（PyO3 视图，对应 Rust `StorageStats`）。
///
/// 由 `_RuntimeCore.storage_stats()` 返回，供运维监控与容量规划使用。
#[pyclass(name = "_StoreStats", frozen, module = "actant.actant")]
pub struct PyStoreStats {
    /// 配置的 mmap 上限（虚拟地址预留，不是磁盘预分配）。
    #[pyo3(get)]
    pub map_size: u64,
    /// 不含空闲页的实际数据占用。
    #[pyo3(get)]
    pub used_bytes: u64,
    /// 数据文件高水位（含可复用空闲页）；写满判断以此为准。
    #[pyo3(get)]
    pub file_bytes: u64,
    /// 默认子数据库中的条目数。
    #[pyo3(get)]
    pub entries: usize,
    /// 当前活跃读事务槽位数。
    #[pyo3(get)]
    pub readers: u32,
    /// 读事务槽位上限。
    #[pyo3(get)]
    pub max_readers: u32,
}

#[pymethods]
impl PyStoreStats {
    /// 数据文件高水位占 mmap 上限的比例（`file_bytes / map_size`）。
    ///
    /// advanced 观测辅助：供容量巡检使用，不构成稳定性承诺。
    #[getter]
    fn utilization_ratio(&self) -> f64 {
        if self.map_size == 0 {
            0.0
        } else {
            self.file_bytes as f64 / self.map_size as f64
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "_StoreStats(map_size={}, used_bytes={}, file_bytes={}, entries={}, \
             readers={}/{})",
            self.map_size,
            self.used_bytes,
            self.file_bytes,
            self.entries,
            self.readers,
            self.max_readers
        )
    }
}

impl From<StorageStats> for PyStoreStats {
    fn from(s: StorageStats) -> Self {
        Self {
            map_size: s.map_size,
            used_bytes: s.used_bytes,
            file_bytes: s.file_bytes,
            entries: s.entries,
            readers: s.readers,
            max_readers: s.max_readers,
        }
    }
}

// ---------------------------------------------------------------------------
// 跨 PyO3 边界的 typed struct
// ---------------------------------------------------------------------------

/// DAG 节点定义（`_DagNode`）。字段语义见 `actant/actant.pyi` 的同名类。
#[pyclass(name = "_DagNode", from_py_object)]
#[derive(Clone)]
pub struct PyDagNode {
    #[pyo3(get, set)]
    pub task_id: String,
    #[pyo3(get, set)]
    pub name: String,
    #[pyo3(get, set)]
    pub payload: Vec<u8>,
    #[pyo3(get, set)]
    pub retry: Option<PyRetryPolicy>,
    #[pyo3(get, set)]
    pub timeout_ms: Option<u64>,
    #[pyo3(get, set)]
    pub priority: Option<i32>,
    /// 任务放置声明（`where` 条件 + `needs` 资源申请），映射到
    /// `DagNode::placement`。
    ///
    /// `Placement` 不是 Python 可见类型：由构造器的 `where` / `needs` 参数
    /// 在边界编译而来，不暴露 getter/setter。
    pub placement: Placement,
    /// 数据依赖的任务 id（顺序即载荷里 `_DeferredInput` 的下标）。
    ///
    /// 由 `DagNodeSpec` 的 `DependsOn` 参数推导，不手工构造；置空表示载荷
    /// 完全内联（默认行为）。
    #[pyo3(get, set)]
    pub inputs: Vec<String>,
}

#[pymethods]
impl PyDagNode {
    #[new]
    #[pyo3(signature = (task_id, name, payload, timeout_ms=None, priority=None, r#where=None, needs=None, placement_wait_ms=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        task_id: String,
        name: String,
        payload: Vec<u8>,
        timeout_ms: Option<u64>,
        priority: Option<i32>,
        #[allow(non_snake_case)] r#where: Option<&Bound<'_, PyAny>>,
        needs: Option<&Bound<'_, PyDict>>,
        placement_wait_ms: Option<u64>,
    ) -> PyResult<Self> {
        Ok(Self {
            task_id,
            name,
            payload,
            retry: None,
            timeout_ms,
            priority,
            placement: placement_from_py(r#where, needs, placement_wait_ms)?,
            inputs: Vec::new(),
        })
    }

    fn __repr__(&self) -> String {
        format!("_DagNode(task_id={:?}, name={:?})", self.task_id, self.name)
    }
}

/// 任务定义 wire 格式，跨边界传递已就绪/路由后的任务。
#[pyclass(name = "_TaskDef", from_py_object)]
#[derive(Clone)]
pub struct PyTaskDef {
    #[pyo3(get, set)]
    pub task_id: String,
    #[pyo3(get, set)]
    pub name: String,
    #[pyo3(get, set)]
    pub payload: Vec<u8>,
    #[pyo3(get, set)]
    pub workflow_id: Option<String>,
    #[pyo3(get, set)]
    pub target_node: Option<String>,
    #[pyo3(get, set)]
    pub target_endpoint_addr: Option<String>,
    #[pyo3(get, set)]
    pub timeout_ms: Option<u64>,
    /// 任务放置声明（`where` 条件 + `needs` 资源申请），映射到
    /// `TaskDefinition::placement`。
    ///
    /// `Placement` 不是 Python 可见类型：由构造器的 `where` / `needs` 参数
    /// 在边界编译而来，不暴露 getter/setter。
    pub placement: Placement,
    /// 任务优先级（越大越优先），映射到 `TaskDefinition::priority`。
    #[pyo3(get, set)]
    pub priority: i32,
    /// `target_node` 是否为调用方的持久指定（`submit(target=...)` 路径）。
    ///
    /// 构造时由 `target_node` 推断，只读：运行期修改 `target_node`
    /// （如路由器选择）不应改变调用方的放置语义。仅 Rust 内部构造期
    /// 消费（`task_def_from_py`），不暴露给 Python。
    pub pinned_target: bool,
}

#[pymethods]
impl PyTaskDef {
    #[new]
    #[pyo3(signature = (task_id, name, payload, workflow_id=None, target_node=None, target_endpoint_addr=None, timeout_ms=None, r#where=None, needs=None, priority=None, placement_wait_ms=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        task_id: String,
        name: String,
        payload: Vec<u8>,
        workflow_id: Option<String>,
        target_node: Option<String>,
        target_endpoint_addr: Option<String>,
        timeout_ms: Option<u64>,
        r#where: Option<&Bound<'_, PyAny>>,
        needs: Option<&Bound<'_, PyDict>>,
        priority: Option<i32>,
        placement_wait_ms: Option<u64>,
    ) -> PyResult<Self> {
        // Python 层传入的 `target_node` 只来自 `Task.submit(target=...)` / 显式
        // `target_node` 参数，语义是调用方持久指定；路由器选择的目标不经过
        // 此构造器。
        let pinned_target = target_node.is_some();
        Ok(Self {
            task_id,
            name,
            payload,
            workflow_id,
            target_node,
            target_endpoint_addr,
            timeout_ms,
            placement: placement_from_py(r#where, needs, placement_wait_ms)?,
            priority: priority.unwrap_or(0),
            pinned_target,
        })
    }

    fn __repr__(&self) -> String {
        format!("_TaskDef(task_id={:?}, name={:?})", self.task_id, self.name)
    }
}

/// 节点监听地址信息（PyO3 暴露给 Python）。
///
/// 由 ``_RuntimeCore.listen_addresses()`` 返回，用于跨节点 dial。
#[pyclass(name = "_ListenAddresses")]
pub struct PyListenAddresses {
    #[pyo3(get)]
    pub endpoint_id: String,
    #[pyo3(get)]
    pub relay_url: Option<String>,
    #[pyo3(get)]
    pub direct_addrs: Vec<String>,
    #[pyo3(get)]
    pub endpoint_addr: String,
}

impl From<actant_core::runtime::network::ListenAddresses> for PyListenAddresses {
    fn from(a: actant_core::runtime::network::ListenAddresses) -> Self {
        Self {
            endpoint_id: a.endpoint_id,
            relay_url: a.relay_url,
            direct_addrs: a.direct_addrs,
            endpoint_addr: a.endpoint_addr,
        }
    }
}

/// 在 Python 模块上注册 `types.rs` 中所有 PyO3 类型。
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyDagNode>()?;
    m.add_class::<PyTaskDef>()?;
    m.add_class::<PyListenAddresses>()?;
    m.add_class::<PyStoreStats>()?;
    m.add_class::<PyTaskCompletion>()?;
    // `.pyi` 声明了本类：无 asyncio loop 时异步方法返回该回退对象，
    // 用户可对其 isinstance 判断，必须真实注册。
    m.add_class::<PyAsyncAwaitable>()?;
    Ok(())
}
