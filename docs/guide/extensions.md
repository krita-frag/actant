# 扩展作者指南

本页面向用 Python 编写 Actant 扩展的开发者。它只说明**通用契约与装配方式**；
扩展缝的完整边界、注入入口与执行域裁决以[框架契约](../architecture/framework-contract.md)为唯一权威源。

## 定位

`actant.ext` 是稳定、类型化、可测试的便利契约：只做类型适配与配置构造，不新增
Rust 缝，也不做插件自动发现或热插拔。完整边界见[框架契约](../architecture/framework-contract.md)。

## 选择扩展点

按顺序选择，能组合就不新增抽象：

1. **任务/工作流**：能否表达为一个 `@task` 或 `@flow`？
2. **标签与配额**：能否用现有放置词汇表达节点诉求？
3. **capability handler**：是否需要新的 `ask` / `perform` / `emit`？
4. **`route_policy`**：是否需要自定义候选排序/选择？
5. **Rust 宿主**：以上都无法满足且不改 `actant-core` 时，才在独立 Rust 宿主实现 trait。

## 类型化放置策略

`route_policy` 的 callable 接收裸 `dict`。用 `actant.ext` 获得稳定类型：

```python
from actant import Runtime
from actant.ext import (
    PlacementContext,
    PlacementDecision,
    NodeView,
    bind_placement_policy,
)


def prefer_least_loaded(
    ctx: PlacementContext, nodes: list[NodeView]
) -> PlacementDecision:
    if ctx.local_draining or not nodes:
        return PlacementDecision.defer("local draining or no candidates")
    target = max(nodes, key=lambda node: node.available_slots)
    return PlacementDecision.remote(target.node_id)


rt = Runtime(route_policy=bind_placement_policy(prefer_least_loaded))
```

约束：

- 标签与配额是 Rust 侧的基础约束；放置策略只做优化，**正确性不能依赖它**。
- Rust 热路径拿不到 GIL 时返回 `Defer`（不静默替换用户意图）；策略抛异常或返回非法值时才回退内置策略。
- `PlacementDecision` 只表达 `auto` / `local` / `remote` / `defer`，与 Rust 决策一一对应。

## 公共配置构建器

避免直接依赖 `_ActantConfig` / `_NetworkConfig`：

```python
from actant.ext import runtime_config

cfg = (
    runtime_config()
    .role("worker")
    .labels({"pool": "a"})
    .quotas({"slot": 4})
    .network(preset="none", listen_port=41000)
    .worker(max_concurrent_tasks=4)
    .build()
)
```

构建器只包装现有字段并做早失败校验；不新增运行时语义。

## 内网组网参考实现

`actant.ext.PeerBeacon` / `actant.ext.Dialer` 是纯公开 API 组合而成的局域网发现与直连
参考实现（UDP 组播广播心跳 → 心跳解析出 endpoint 后按需拨号），不引入新的核心缝。
用法见 `examples/lan_discovery.py`。发现策略由 `config.network.discovery_mode`
在内置实现中选择（见[框架契约](../architecture/framework-contract.md)）：
自定义发现语义当前没有 Rust 注入缝，用 `PeerBeacon`/`Dialer` 组合实现，
出现真实嵌入需求时再以「缝 + 接线测试」重新引入。

## 边界与版本

- `actant.ext` 是便利契约，不是新的核心扩展缝；真正的缝见[框架契约](../architecture/framework-contract.md)。
- 扩展应显式声明依赖的 `actant` 版本（如 ``actant-engine>=0.3.0``）并做启动检查。
- 配置构造走 `actant.ext.config` 构建器；构建器未覆盖的高级字段（failover 间隔、
  饥饿超时、进程数等）允许直接使用 `_ActantConfig` 族——这是官方认可的构造面，
  字段与核心配置同步演进。除此之外不要依赖其它下划线符号。
- 一致性测试建议复用 `act-ext-testkit`，覆盖装配顺序、事件可见性与多后端语义。
