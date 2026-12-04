# ERH 扩展模型

ERH 描述 `resolution=runtime` 的执行域：数据面与观测面由 Python 侧发起，经 handler 链解析。
Rust 引擎的每任务 / 每消息路径不使用 ERH——它们在构造期定稿为 trait 句柄
（`resolution=build_time`）。统一的是词汇与边界，不是分发机制；
Rust 侧的注入缝见[框架契约](framework-contract.md)。

数据面与观测面的扩展点统一建模为：

- **Capability**：能力声明。
- **Handler**：能力实现。
- **Layer**：handler 组合。
- **Effect**：请求能力。

## 三种 effect

`ask` / `perform` / `emit` 的语义与调用顺序见[能力扩展指南](../guide/capabilities.md)；后注册的 handler 优先级更高。

## 内置 capability

内置 4 个 capability（`Store` / `ValueStore` / `TaskLifecycle` /
`WorkflowLifecycle`），均有引擎发射点或默认 handler。权威描述见
[核心概念](../start/concepts.md)；登记与接线由
`tests/python/unit/test_capability_wiring.py` 的生产发射点扫描共同约束。
自定义 capability 的 payload 归调用方所有，核心不预置业务语义类型。

## 放置类策略不是 capability

路由、调度、重试**不是**内置 capability：它们由 Rust `RoutePolicy` /
`Scheduler` 或第 3 层外部调度器承担，避免进程内闭包在 workflow failover 后
失效。边界裁决见[框架契约](framework-contract.md)，此处不复述。

## 双分发规则

Python 侧先走 handler 链，缺失时仅 `RUST_BACKED_CAPABILITIES`（当前只有
`Store`）回退 Rust 数据面；Rust 内部不咨询 Python `_layers`。逐条契约以
[框架契约](framework-contract.md)「双分发规则（关键契约）」为权威源，此处
不复述。要改 Rust 内部行为，只能用 Rust `RuntimeBuilder` 的注入缝，不能靠
`layer().chain()`。

## 相关页面

- [能力扩展指南](../guide/capabilities.md)
- [框架契约](framework-contract.md)：Rust 注入缝与两个执行域
