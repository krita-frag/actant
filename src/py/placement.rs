//! `where` / `needs` 放置声明的 PyO3 边界转换。
//!
//! 负责把 Python 嵌套列表与 `needs` 字典编译成线上 [`Placement`]，并提供
//! 装饰期校验与调试渲染入口。核心求值与准入逻辑在 `actant-core`。

use pyo3::prelude::*;
use pyo3::types::PyDict;

use actant_core::common::{Placement, Sexp};

/// Python 嵌套列表/字面量 → 线上 s-表达式（[`Sexp`]）。
///
/// 接受 `list`/`tuple`（递归）、`str`、`int`、`bool`；bool 须先于 int 判定
/// （bool 是 int 的子类）。其余形状在提交边界抛 `TypeError`。
pub(crate) fn sexp_from_py(value: &Bound<'_, PyAny>) -> PyResult<Sexp> {
    if value.is_instance_of::<pyo3::types::PyBool>() {
        return Ok(Sexp::Bool(value.extract::<bool>()?));
    }
    if value.is_instance_of::<pyo3::types::PyString>() {
        return Ok(Sexp::Str(value.extract::<String>()?));
    }
    if value.is_instance_of::<pyo3::types::PyList>()
        || value.is_instance_of::<pyo3::types::PyTuple>()
    {
        let seq = value.try_iter()?;
        let mut items = Vec::new();
        for item in seq {
            items.push(sexp_from_py(&item?)?);
        }
        return Ok(Sexp::List(items));
    }
    if value.is_instance_of::<pyo3::types::PyInt>() {
        return Ok(Sexp::Int(value.extract::<i64>()?));
    }
    Err(pyo3::exceptions::PyTypeError::new_err(format!(
        "placement expression must be nested lists of str / int / bool, got {}: {:?}",
        value.get_type().name()?,
        value
    )))
}

/// `where` 条件 + `needs` 资源申请 + 放置等待上限 → 线上 [`Placement`]。
///
/// 在构造边界完成编译校验与 needs 规模校验：非法树在这里以 `ValueError`
/// 暴露（写错即报错），不进入热路径。`wait_timeout_ms` 为 `None` 时继承
/// Worker 全局饥饿超时。
pub(crate) fn placement_from_py(
    where_value: Option<&Bound<'_, PyAny>>,
    needs: Option<&Bound<'_, PyDict>>,
    wait_timeout_ms: Option<u64>,
) -> PyResult<Placement> {
    let mut placement = Placement {
        wait_timeout_ms,
        ..Placement::default()
    };
    if let Some(where_value) = where_value.filter(|v| !v.is_none()) {
        let require = sexp_from_py(where_value)?;
        actant_core::common::compile(&require)
            .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))?;
        placement.require = Some(require);
    }
    if let Some(needs) = needs {
        if !needs.is_empty() {
            for (key, value) in needs.iter() {
                let key: String = key.extract()?;
                let amount: u32 = value.extract()?;
                placement.claim.insert(key, amount);
            }
            placement
                .validate_claim()
                .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))?;
        }
    }
    Ok(placement)
}

/// 校验 `where` 放置表达式（嵌套列表形式的 s-表达式）。
///
/// 装饰期校验入口：``actant._internal.placement`` 编译器在 ``@task`` /
/// ``@flow`` 装饰时调用，非法树在此以 ``ValueError`` / ``TypeError`` 暴露
/// （写错即报错），不进入提交与热路径。
#[pyfunction]
pub(crate) fn _validate_placement(r#where: &Bound<'_, PyAny>) -> PyResult<()> {
    let expr = sexp_from_py(r#where)?;
    actant_core::common::compile(&expr)
        .map(|_| ())
        .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))
}

/// 渲染 `where` 放置表达式为紧凑单行文本。
///
/// `actant.ext.explain` 的唯一实现：与 wire / 日志里的同一份数据、同一个渲染器
/// 输出，避免 Python 侧再写一套引号与转义规则（两套实现必然在边角字符上分叉）。
#[pyfunction]
pub(crate) fn _render_placement(r#where: &Bound<'_, PyAny>) -> PyResult<String> {
    let expr = sexp_from_py(r#where)?;
    Ok(actant_core::common::placement::render(&expr))
}
