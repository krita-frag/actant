//! 可观测性入口：环境变量驱动的 tracing / tokio-console 初始化。
//!
//! 默认不安装任何 subscriber，避免干扰 pyo3-log 桥接与 Python 侧日志配置。
//! 在 `_Node.start()` 之前调用 [`init()`]。
//!
//! # 环境变量
//!
//! - `ACTANT_TRACING` — 设为非 `0` 值（惯例 `1`）时安装
//!   `tracing-subscriber`（带 `env-filter`）；设 `0` 或不设置则关闭。
//! - `ACTANT_TOKIO_CONSOLE` — 设为非 `0` 值（惯例 `1`）时启用
//!   `console-subscriber`（需 `tokio-console` feature）。

use tracing_subscriber::layer::Layer as _;
use tracing_subscriber::layer::SubscriberExt;

/// 初始化可观测性子系统。幂等：重复调用无额外副作用。
///
/// 两个环境变量同时设置时，console subscriber 需要在同一个全局 dispatcher 上
/// 与 fmt layer 组合；分开初始化会让先安装的 subscriber 独占 dispatcher，
/// 后一个环境变量静默失效。
pub fn init() {
    #[cfg(feature = "tokio-console")]
    {
        if console_requested() {
            init_console_subscriber();
        } else {
            init_tracing();
        }
    }
    #[cfg(not(feature = "tokio-console"))]
    init_tracing();
}

fn tracing_requested() -> bool {
    std::env::var_os("ACTANT_TRACING").is_some_and(|v| v != "0")
}

#[cfg(feature = "tokio-console")]
fn console_requested() -> bool {
    std::env::var_os("ACTANT_TOKIO_CONSOLE").is_some_and(|v| v != "0")
}

/// 构造 fmt + env-filter subscriber；两个 init 入口共用同一构造。
///
/// 基于 `registry()` 组合而非 `fmt().finish()`：registry 实现了
/// `LookupSpan`，返回类型显式声明该 bound 后 `tokio-console` feature 的
/// console layer 才能与本 subscriber 叠加（`Layer::with` 要求
/// `S: Subscriber + for<'a> LookupSpan<'a>`）。
fn build_subscriber() -> impl tracing::Subscriber
       + for<'a> tracing_subscriber::registry::LookupSpan<'a>
       + Send
       + Sync
       + 'static {
    tracing_subscriber::registry().with(
        tracing_subscriber::fmt::layer().with_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        ),
    )
}

fn init_tracing() {
    if !tracing_requested() {
        return;
    }

    // 若环境中已存在 tracing subscriber，避免重复安装导致 panic。
    if tracing::dispatcher::has_been_set() {
        return;
    }

    // set_global_default 在进程生命周期内只能成功一次；后续调用返回 Err 是
    // 已被初始化的正常情况（如多 Runtime 实例依次调用 init_logger）。
    if let Err(e) = tracing::subscriber::set_global_default(build_subscriber()) {
        tracing::debug!(error = %e, "tracing subscriber already installed");
    }
}

#[cfg(feature = "tokio-console")]
fn init_console_subscriber() {
    if tracing::dispatcher::has_been_set() {
        return;
    }

    let console_layer = console_subscriber::spawn();
    let layered = build_subscriber().with(console_layer);

    // set_global_default 在进程生命周期内只能成功一次；后续调用返回 Err 是
    // 已被初始化的正常情况（如多 Runtime 实例依次调用 init_logger）。
    if let Err(e) = tracing::subscriber::set_global_default(layered) {
        tracing::debug!(error = %e, "tracing subscriber already installed");
    }
}

#[cfg(test)]
#[path = "../../../tests/rust/unit/observability.rs"]
mod tests;
