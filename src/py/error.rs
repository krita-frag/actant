use pyo3::exceptions::{PyBaseException, PyRuntimeError};
use pyo3::prelude::*;

use actant_core::common::ActantError;
use parking_lot::RwLock;

// 缓存 Python 端异常类对象（在 register_exceptions 中初始化）。
//
// Python 异常类对象经 RwLock 缓存（而非 create_exception! 派生独立类型），
// 使 Python 定义的类只有一条继承链，Rust 抛出的异常可被
// `except actant.ActantError` 捕获。缓存 Python 端的类对象，使
// `actant_error_to_pyerr` 抛出的就是 Python 端的类。
//
// 用可覆盖的 RwLock 而非 OnceLock：模块被删除后重新导入时，Python 会创建
// 一批新的异常类；此时必须用新类覆盖旧缓存，否则 Rust 抛出的实例与
// `actant.exceptions.X` 不再是同一个类，`except` 会漏接。

/// 用缓存的 Python 异常类构造 `PyErr`。
///
/// 若缓存未初始化（`register_exceptions` 未调用）或构造失败，
/// 回退到 `PyRuntimeError`，保证不 panic。
fn make_pyerr(cls: &RwLock<Option<Py<PyAny>>>, message: &str) -> PyErr {
    Python::attach(|py| {
        // 在持锁期间只克隆引用，拿到 owned 句柄后立即释放读锁，
        // 不在持锁时执行任何 Python 代码。
        let Some(cls) = cls.read().as_ref().map(|c| c.clone_ref(py)) else {
            return PyRuntimeError::new_err(message.to_string());
        };
        let cls_bound = cls.bind(py);
        match cls_bound.call1((message,)) {
            Ok(instance) => match instance.cast_into::<PyBaseException>() {
                // PyO3 0.29: `cast_into` 消耗 self 返回 owned Bound<PyBaseException>，
                // 通过 `into_any()` upcast 到 Bound<PyAny> 后交给 PyErr::from_value。
                Ok(exc) => PyErr::from_value(exc.into_any()),
                Err(_) => PyRuntimeError::new_err(message.to_string()),
            },
            Err(_) => PyRuntimeError::new_err(message.to_string()),
        }
    })
}

/// 单个异常类的装载：一份给缓存（覆盖语义：模块重新导入后新类必须替换
/// 旧缓存），一份注册到模块。
///
/// 定义在模块级而非 `register_exceptions` 内：`exception_bridge!` 生成的
/// 函数体里不能再嵌套含 `$metavar` 的宏定义（外层宏会把内层匹配器里的
/// `$lock` 当成自己的重复变量）。宏体对局部变量是卫生的，`py` / `exc_mod` /
/// `m` 因此显式作参数传入。
macro_rules! reg {
    ($py:ident, $exc_mod:ident, $m:ident, $lock:ident, $name:literal) => {{
        let cls: Py<PyAny> = $exc_mod.getattr(pyo3::intern!($py, $name))?.into();
        // `Py<T>` 不直接 impl Clone；通过 `clone_ref(py)`
        // 显式克隆引用，一份给缓存，一份注册到模块。
        *$lock.write() = Some(cls.clone_ref($py));
        $m.add($name, cls)?;
    }};
}

/// `ActantError` 变体 → Python 异常类的单一映射表。
///
/// 宏从本表同时生成三份产物：类缓存 static、[`actant_error_to_pyerr`] 的
/// match 臂与 [`register_exceptions`] 的注册调用。单一表避免人工同步；新增
/// 映射只改表内一处，漏登记会直接编译失败。表必须覆盖全部 `ActantError`
/// 变体：新增变体未登记时 `actant_error_to_pyerr` 直接编译失败（non-exhaustive
/// patterns），比运行期 catch-all + warning 更强——catch-all 在完备表下不可达，
/// 无法在零告警构建中存活。
macro_rules! exception_bridge {
    (
        $(
            $lock:ident , $name:literal :
                $( $variant:ident(_) ),+ $(,)?
            ;
        )+ $(;)?
    ) => {
        $(
            // `Py<T>` 可跨线程共享；覆盖语义由 register_exceptions 维护。
            static $lock: RwLock<Option<Py<PyAny>>> = RwLock::new(None);
        )+

        /// 将 Rust `ActantError` 转换为对应的 Python 异常类型。
        ///
        /// 使用 `register_exceptions` 中缓存的 Python 端异常类构造 `PyErr`，
        /// 确保 Rust 抛出的异常与 Python 用户 `except` 的类是同一个，
        /// 跨语言边界保留错误类型信息。
        /// 孤儿规则禁止在绑定层为外部的 `ActantError` 实现
        /// `From<ActantError> for PyErr`，故以自由函数形式提供类型保留转换。
        pub fn actant_error_to_pyerr(err: ActantError) -> PyErr {
            let message = err.to_string();
            // 表完备性由编译器强制：新增 `ActantError` 变体未登记时本 match
            // 非 exhaust，编译失败（见 `exception_bridge!` 文档）。
            match &err {
                $(
                    // 一个 Python 类可承接多个相近变体（如 Storage 系列）；
                    // or-pattern 合为一条臂，映射关系以类为单位对齐。
                    $( ActantError::$variant(_) )|* => make_pyerr(&$lock, &message),
                )+
            }
        }

        /// 在 Python 模块上注册所有异常类。
        ///
        /// 从 `actant.exceptions` 导入 Python 端定义的异常类（而非用 `create_exception!`
        /// 创建独立类），确保 Rust 抛出的异常与 Python 用户 `except` 的类是同一个。
        /// 每次调用都会覆盖类缓存，使模块重新导入后缓存与新类保持一致。
        pub fn register_exceptions(m: &Bound<'_, PyModule>) -> PyResult<()> {
            let py = m.py();
            let exc_mod = py.import(pyo3::intern!(py, "actant.exceptions"))?;

            $( reg!(py, exc_mod, m, $lock, $name); )+

            // 额外注册 Python 端独有的异常类（无对应 Rust ActantError 变体）。
            m.add(
                "PayloadTooLargeError",
                exc_mod.getattr(pyo3::intern!(py, "PayloadTooLargeError"))?,
            )?;
            m.add(
                "WorkflowFailedError",
                exc_mod.getattr(pyo3::intern!(py, "WorkflowFailedError"))?,
            )?;
            m.add(
                "WorkflowCancelledError",
                exc_mod.getattr(pyo3::intern!(py, "WorkflowCancelledError"))?,
            )?;

            Ok(())
        }
    };
}

exception_bridge! {
    EXC_ACTANT, "ActantError":
        Unauthorized(_);
    EXC_STORAGE, "StorageError":
        Storage(_), StorageIo(_);
    EXC_NETWORK, "NetworkError":
        Network(_);
    EXC_SERIALIZATION, "SerializationError":
        Serialization(_);
    EXC_ACTOR, "ActorError":
        Actor(_);
    EXC_WORKFLOW, "WorkflowError":
        Workflow(_);
    EXC_TASK, "TaskError":
        Task(_);
    EXC_WORKER, "WorkerError":
        Worker(_);
    EXC_CONFIG, "ConfigError":
        Config(_);
    EXC_METRICS, "MetricsError":
        Metrics(_);
    EXC_NOT_FOUND, "NotFoundError":
        NotFound(_);
    EXC_ALREADY_EXISTS, "AlreadyExistsError":
        AlreadyExists(_);
    EXC_TIMEOUT, "ActantTimeoutError":
        Timeout(_);
    EXC_CANCELLED, "TaskCancelledError":
        Cancelled(_);
    EXC_INVALID_STATE, "InvalidStateError":
        InvalidState(_);
    EXC_REPLAY, "FlowReplayError":
        Replay(_);
    EXC_INTERNAL, "InternalError":
        Internal(_);
}
