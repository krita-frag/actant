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
5. **进程启动形态**：需要独立容量或容器 / namespace 包装 worker 时，用
   执行池（`runtime_config().pools(Pool.default(...), Pool.cpu("name", launcher=(...)))`，
   `default` 池必选），不新增核心缝。
6. **外部控制面 / 读模型**：用 `get_workflow_state` 建基线 + journal 游标增量
   投影；不替换 `Store` 后端。
7. **长期服务**：用 async flow + waitpoint 承载命令与状态；不新增用户级 Actor。
8. **运行中改图**：用增量 `submit` / `continue_as_new` / 新 `workflow_id`
   表达；不提供删节点、改边 API。
9. **Rust 宿主**：以上都无法满足且不改 `actant-core` 时，才在独立 Rust 宿主实现 trait。

哪些扩展点可以用 Python、哪些必须 Rust，以及 failover 后的可用性，见
[框架契约](../architecture/framework-contract.md)的「扩展点能力矩阵（Python / Rust）」。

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

- 放置声明（`where` / `needs`）是 Rust 侧的基础约束；放置策略只做优化，**正确性不能依赖它**。
- Rust 热路径拿不到 GIL 时返回 `Defer`（不静默替换用户意图）；策略抛异常或返回非法值时才回退内置策略。
- `PlacementDecision` 只表达策略可决定的 `auto` / `local` / `remote` / `defer`；
  Rust 另有引擎内部的 `Reject`（非法放置声明，直接失败），策略无法产生。

## 公共配置构建器

避免直接依赖 `_ActantConfig` / `_NetworkConfig`：

```python
from actant.ext import Pool, runtime_config

cfg = (
    runtime_config()
    .role("worker")
    .labels({"pool": "a"})
    .quotas({"slot": 4})
    .network(preset="none", listen_port=41000)
    .pools(Pool.default(workers=4))
    .build()
)
```

构建器只包装现有字段并做早失败校验；不新增运行时语义。

## 定义作用域（多租户 / 插件宿主）

`@flow` 默认登记到进程级 `FLOW_REGISTRY`。需要隔离同名 flow 时，显式传入
自己的 `FlowRegistry`。二者是扩展层的显式别名（不在 `actant.workflow.__all__`
中），只作为定义作用域的注入契约：

```python
from actant import Runtime, flow
from actant.workflow import FlowRegistry

registry = FlowRegistry()

@flow(name="nightly", version=1, registry=registry)
def nightly() -> None: ...

rt = Runtime(definition_provider=registry)
rt.start()
rt.start_flow("nightly")      # 提交与 host 都查这个 registry
rt.host_flows()               # 默认取 rt.definition_provider
```

- `start_flow(..., provider=...)` / `host_flows(provider=...)` 可逐次覆盖；
- `ServiceServer` 默认用目标 Runtime 的 `definition_provider` 构造
  `DefinitionResolver`，因此 service 的版本/指纹校验与 host 重放共用同一作用域；
- 没有自动发现：registry 必须显式交给 Runtime。

## 扩展生命周期

需要后台线程/连接的扩展实现 `install(runtime)` / `close()`，交给
`Runtime.install` 管理；关闭按安装逆序执行，单个失败不阻断其余：

```python
from act_ext_service import ServiceServer

server = ServiceServer(rt)
rt.install(server)   # 启动
...
rt.stop()            # 逆序 close：server.stop()
```

`actant.ext.Extension` 是结构协议（`name` + 两个方法），不要求继承。没有
自动发现、没有配置驱动的加载顺序。

## 内网组网参考实现

`actant.ext.PeerBeacon` / `actant.ext.Dialer` 是纯公开 API 组合而成的局域网发现与直连
参考实现（UDP 组播广播心跳 → 心跳解析出 endpoint 后按需拨号），不引入新的核心缝。
用法见 `examples/lan_discovery.py`。发现策略由 `config.network.discovery_mode`
在内置实现中选择（见[框架契约](../architecture/framework-contract.md)）：
自定义发现语义当前没有 Rust 注入缝，用 `PeerBeacon`/`Dialer` 组合实现，
出现真实嵌入需求时再以「缝 + 接线测试」重新引入。若目标不是"补一种发现"而是
"整层换掉"（内存总线、消息队列、自研 P2P），用 `RuntimeBuilder::with_transport`：
`Transport` 覆盖 gossip、直连请求-响应、地址与发现，fabric 自带发现语义；
验收示例 `crates/actant-core/examples/memory_fabric.rs`。

## 边界与版本

- `actant.ext` 是便利契约，不是新的核心扩展缝；真正的缝见[框架契约](../architecture/framework-contract.md)。
- 扩展应显式声明依赖的 `actant` 版本（如 ``actant-engine>=0.3.0``）并做启动检查。
- 配置构造走 `actant.ext.config` 构建器；构建器未覆盖的高级字段（failover 间隔、
  饥饿超时、进程数等）允许直接使用 `_ActantConfig` 族——这是官方认可的构造面，
  字段与核心配置同步演进。除此之外不要依赖其它下划线符号。
- 一致性测试复用 `act-ext-testkit`：
  `assert_definition_provider_contract` / `assert_placement_policy_contract`
  校验自定义定义表与放置策略的结构契约；Rust `Scheduler` / `Transport` /
  `EventLog` 的实现可直接调用 `actant_core::test_support` 中的
  `assert_*_contract`。
