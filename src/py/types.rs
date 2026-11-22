//! PyO3 <-> Rust 类型转换与辅助原语统一入口。

use std::sync::{atomic, OnceLock};

use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;

use crate::py::gil_thread::GilThread;
use actant_core::runtime::capability::StoreReq;
use actant_core::runtime::state::StorageStats;

/// 缓存高频属性名的 interned PyString，避免每次 getattr 都新建 Python 字符串对象。
///
/// 仅覆盖 `StoreReq` 解码用到的字段名。
fn intern_attr<'py>(py: Python<'py>, name: &str) -> Bound<'py, pyo3::types::PyString> {
    match name {
        "key" => pyo3::intern!(py, "key").clone(),
        "op" => pyo3::intern!(py, "op").clone(),
        "value" => pyo3::intern!(py, "value").clone(),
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
            let entries: Vec<(Vec<u8>, Vec<u8>)> = ob.getattr("entries")?.extract()?;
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

pub(crate) fn future_into_py_iter<'py, F>(
    py: Python<'py>,
    handle: tokio::runtime::Handle,
    gil_thread: &GilThread,
    fut: F,
) -> PyResult<Bound<'py, PyAny>>
where
    F: std::future::Future<Output = FutureResultToPy> + Send + 'static,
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
        let loop_ref = loop_obj.clone().unbind();
        let fut_ref = py_fut.clone().unbind();

        let gw = gil_thread.clone();
        handle.spawn(async move {
            let result = fut.await;
            // 使用 send_or_run 而非 send：bounded channel 满时降级为
            // 当前 tokio 线程直接 Python::attach 同步执行。这里闭包只设置
            // Future 结果（µs 级），降级阻塞可接受；避免无界堆积内存。
            gw.send_or_run(move |py| {
                let loop_obj = loop_ref.bind(py);
                let fut = fut_ref.bind(py);
                // 调用方可能已通过 wait_for / cancel 取消等待：此时 Future 已 done，
                // set_result / set_exception 会在 loop 线程抛 InvalidStateError。
                // 与 Python 侧 `_set_aio_result` 的守卫保持一致。
                let fut_done = fut
                    .getattr("done")
                    .and_then(|done| done.call0())
                    .and_then(|value| value.extract::<bool>())
                    .unwrap_or(false);
                if fut_done {
                    return;
                }
                let set_result = fut.getattr("set_result").ok();
                let set_exception = fut.getattr("set_exception").ok();
                match result {
                    FutureResultToPy::Value(v) => {
                        if let Some(cb) = set_result {
                            // call_soon_threadsafe 失败通常表示 event loop 已关闭
                            // （Python 解释器关闭中）。此时 Future 永远不会 resolve，
                            // 但程序正在退出，Future 会被 GC 回收。
                            // 记录 warning 使问题可观测，避免静默挂起。
                            if let Err(e) = loop_obj.call_method1("call_soon_threadsafe", (cb, v)) {
                                tracing::warn!(
                                    error = %e,
                                    "call_soon_threadsafe(set_result) failed; \
                                     event loop may be closed; Future will not resolve"
                                );
                            }
                        }
                    }
                    FutureResultToPy::Err(e) => {
                        if let Some(cb) = set_exception {
                            if let Err(err) = loop_obj.call_method1("call_soon_threadsafe", (cb, e))
                            {
                                tracing::warn!(
                                    error = %err,
                                    "call_soon_threadsafe(set_exception) failed; \
                                     event loop may be closed; Future will not resolve"
                                );
                            }
                        }
                    }
                }
            });
        });

        return Ok(py_fut);
    }

    // Fallback：无 running loop 时使用自定义 awaitable。
    let aw = Py::new(py, PyAsyncAwaitable::new())?;
    let py_fut = aw.clone_ref(py);

    let gw = gil_thread.clone();
    handle.spawn(async move {
        let result = fut.await;
        // 同上：send_or_run 在 bounded channel 满时降级同步执行。
        gw.send_or_run(move |py| {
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
    #[pyo3(get)]
    pub error: Option<String>,
    #[pyo3(get)]
    pub target_node: Option<String>,
    /// 产出该结果的派发代数。结果上报（`report_task_result`）必须原样带回，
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

/// 在 Python 模块上注册 `types.rs` 中所有 PyO3 类型。
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyStoreStats>()?;
    m.add_class::<PyTaskCompletion>()?;
    // `.pyi` 声明了本类：无 asyncio loop 时异步方法返回该回退对象，
    // 用户可对其 isinstance 判断，必须真实注册。
    m.add_class::<PyAsyncAwaitable>()?;
    Ok(())
}
