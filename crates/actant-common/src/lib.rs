//! Actant 共享类型层：协议、ID、配置、wire message、journal 与错误类型。
//!
//! 依赖图的根，不依赖任何其他 actant crate。全部类型位于 [`common`]
//! 模块下：`actant_common::common::{backoff, config, error,
//! journal, model, payload, placement, serialization, wire, frames}`。

pub mod common;
