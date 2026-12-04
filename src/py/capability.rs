//! PyO3 桥接：将 Rust 数据面 `Store` 执行器暴露给 Python。
//!
//! Python 侧通过 `actant._internal.runtime.Runtime` 包装此 `PyCapabilityRuntime`：
//! Python handler 链未覆盖 `Store` 时，`perform("Store", ...)` 落入
//! [`CapabilityRuntime::perform_store`] 直接读写本节点 LMDB。
//!
//! 其余内置 capability 都是 Python 侧实现：`ValueStore` 由 Python 默认 handler
//! 提供，`TaskLifecycle` / `WorkflowLifecycle` 由 Python 引擎 `emit`。Rust 桥
//! 不设 `emit` 入口。

use std::sync::Arc;
use std::time::Instant;

use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyList;
use pyo3::Bound;

use actant_core::common::ActantError;
use actant_core::runtime::capability::{CapabilityRuntime, StoreReq};

use super::error::actant_error_to_pyerr;
use super::thread::GilThread;
use super::types::{bytes_response, extract_storereq, future_into_py_iter};

const STORE: &str = "Store";

/// 解码 Rust 数据面唯一支持的 capability 请求。
fn decode_store_request(name: &str, request: &Bound<'_, PyAny>) -> PyResult<StoreReq> {
    if name != STORE {
        return Err(PyValueError::new_err(format!(
            "perform capability {name} not supported by Rust runtime"
        )));
    }
    extract_storereq(request)
}

/// 编码 `Store` 响应：put/delete → `None`，get → `bytes`。
fn encode_store_response<'py>(
    py: Python<'py>,
    response: Result<Option<Vec<u8>>, ActantError>,
) -> PyResult<Bound<'py, PyAny>> {
    match response {
        Ok(None) => Ok(py.None().into_bound(py)),
        Ok(Some(data)) => bytes_response(py, data),
        Err(e) => Err(actant_error_to_pyerr(e)),
    }
}

/// Rust `CapabilityRuntime` 的 PyO3 包装。
#[pyclass(name = "_CapabilityRuntime")]
pub struct PyCapabilityRuntime {
    pub(crate) inner: Arc<CapabilityRuntime>,
    pub(crate) tokio: Arc<tokio::runtime::Runtime>,
    /// 用于异步入口的 GIL 线程池，将 tokio 任务结果安全地回调到
    /// Python asyncio loop。
    gil_thread: GilThread,
}

impl PyCapabilityRuntime {
    /// 从已存在的统一 Runtime 构造 capability 视图。
    pub(crate) fn from_runtime(
        runtime: &actant_core::runtime::Runtime,
        tokio: Arc<tokio::runtime::Runtime>,
        gil_thread: GilThread,
    ) -> Self {
        let inner = runtime.capability().clone();
        Self {
            inner,
            tokio,
            gil_thread,
        }
    }
}

#[pymethods]
impl PyCapabilityRuntime {
    /// 测试用：创建独立的 capability runtime（未安装 store，无共享 Runtime）。
    #[new]
    fn new() -> PyResult<Self> {
        let tokio = Arc::new(tokio::runtime::Runtime::new().map_err(|e| {
            PyRuntimeError::new_err(format!(
                "failed to create tokio runtime for capability bridge: {e}"
            ))
        })?);
        Ok(Self {
            inner: Arc::new(CapabilityRuntime::new()),
            tokio,
            gil_thread: GilThread::new(),
        })
    }

    /// `Store` 同步 perform。
    #[pyo3(signature = (name, request))]
    fn perform<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        request: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let req = decode_store_request(name, request)?;
        let inner = self.inner.clone();
        let tokio = self.tokio.clone();
        // 释放 GIL 期间 block_on：避免 tokio worker pyo3_log 回调死锁。
        let response = py.detach(move || tokio.block_on(inner.perform_store(req)));
        encode_store_response(py, response)
    }

    /// `Store` 异步 perform：返回 `asyncio.Future`，不阻塞 Python 主线程。
    ///
    /// future 只产出纯 Rust 字节结果；`PyBytes` 编码由 `future_into_py_iter`
    /// 的 encode 闭包在已持 GIL 的执行点完成——tokio future 内零
    /// `Python::attach`（解释器收尾期 attach 会 abort 进程，且长持 GIL 会
    /// 挂起整个 tokio worker）。
    #[pyo3(signature = (name, request))]
    fn perform_async<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        request: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let req = decode_store_request(name, request)?;
        let inner = self.inner.clone();
        let tokio_handle = self.tokio.handle().clone();
        future_into_py_iter(
            py,
            tokio_handle,
            &self.gil_thread,
            async move {
                let _t = Instant::now();
                let response = inner.perform_store(req).await;
                tracing::trace!(
                    cap = STORE,
                    ms = _t.elapsed().as_millis() as u64,
                    "dispatch_perform_async"
                );
                response
            },
            |py, response| encode_store_response(py, response).map(|v| v.unbind()),
            None,
        )
    }

    /// 批量 `Store` 异步 perform：返回 resolve 为结果列表的 `asyncio.Future`。
    ///
    /// 单次 Python→Rust 边界穿越 + tokio `join_all` 并发执行；单个失败不中断
    /// 批量，失败项在结果列表对应位置为 `Exception` 实例。列表组装在 encode
    /// 闭包内一次 GIL 获取完成（逐项 attach 会产生 N+1 次 GIL 往返）。
    #[pyo3(signature = (items))]
    fn perform_batch_async<'py>(
        &self,
        py: Python<'py>,
        items: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let list: Bound<'py, PyList> = items.extract().map_err(|_| {
            PyTypeError::new_err(
                "perform_batch_async: items must be a list of (name, request) tuples",
            )
        })?;
        let mut requests = Vec::with_capacity(list.len());
        for item in list.iter() {
            let pair: Bound<'_, pyo3::types::PyTuple> = item.extract().map_err(|_| {
                PyTypeError::new_err(
                    "perform_batch_async: each item must be a (name, request) tuple",
                )
            })?;
            if pair.len() != 2 {
                return Err(PyTypeError::new_err(
                    "perform_batch_async: each tuple must have exactly 2 elements (name, request)",
                ));
            }
            let name: String = pair.get_item(0)?.extract()?;
            requests.push(decode_store_request(&name, &pair.get_item(1)?)?);
        }

        let inner = self.inner.clone();
        let tokio_handle = self.tokio.handle().clone();
        future_into_py_iter(
            py,
            tokio_handle,
            &self.gil_thread,
            async move {
                // 逐项只产出纯 Rust 字节结果，join_all 并发执行。
                let futures = requests.into_iter().map(|req| {
                    let inner = inner.clone();
                    async move {
                        let _t = Instant::now();
                        let response = inner.perform_store(req).await;
                        tracing::trace!(
                            cap = STORE,
                            ms = _t.elapsed().as_millis() as u64,
                            "dispatch_perform_batch_async item"
                        );
                        response
                    }
                });
                futures::future::join_all(futures).await
            },
            |py, results| {
                let out = PyList::empty(py);
                for result in results {
                    match result {
                        Ok(None) => out.append(py.None().into_bound(py))?,
                        Ok(Some(data)) => out.append(bytes_response(py, data)?)?,
                        Err(e) => {
                            let exc = actant_error_to_pyerr(e).value(py).clone();
                            out.append(&exc)?;
                        }
                    }
                }
                Ok(out.into_any().unbind())
            },
            None,
        )
    }
}

/// 注册 PyO3 类到模块。
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyCapabilityRuntime>()?;
    Ok(())
}
