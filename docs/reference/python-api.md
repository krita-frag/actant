# Python API

本页由源码 docstring 自动生成。公共入口以 `actant.__all__` 为准。

其他参考页：[PyO3 绑定 API](pyo3-api.md) · [配置项](configuration.md) · [CLI](cli.md) · [Rust API](rust-api.md)。

## 顶层与子命名空间

`actant.__all__` 只保留 18 个最常用入口，其余 API 按职责放在子命名空间：

| 用途 | 导入路径 | 名字 |
| --- | --- | --- |
| 运行时 | `actant` | `Runtime` `use_runtime` `get_current_runtime` |
| 任务 | `actant` / `actant.tasks` | 顶层 `task` `Future` `Ref` `gather`；`actant.tasks.Task` `TaskContext` `TaskState` `Submission` `SubmissionProgress` `get_task_context` |
| 工作流 | `actant` / `actant.workflow` | 顶层 `flow` `start_flow` `host_flows` `FlowHandle`；`actant.workflow.sleep_until` `wait_signal` `suspend` `continue_as_new` `patched` `current_workflow_id` `flow_ctx` `DagNodeSpec` `DependsOn` `FlowDefinition` `DefinitionProvider` `AsyncFlowContext` |
| Effect | `actant` / `actant.effects` | 顶层 `ask` `emit` `perform` `perform_batch`；`actant.effects.impossible` |
| 能力与事件 | `actant.capabilities` | `CapabilityMeta` `EffectKind` `StoreReq` `ValueStoreReq` `TaskEvent` `WorkflowEvent` |
| 顶层异常与版本 | `actant` | `ActantError` `__version__` |
| 异常 | `actant.exceptions` | 全部具名异常与 `raise_for_kind` |
| 观测 | `actant` | `metrics_text`（Prometheus exposition 文本） |
| 备份与恢复 | `actant` | `Runtime.verify_backup` `Runtime.restore_backup`（离线，恢复前停止节点） |
| 扩展契约 | `actant.ext` | `NodeView` `PlacementContext` `PlacementDecision` `PlacementPolicy` `Pool` `bind_placement_policy` `Extension` `explain` `runtime_config` `RuntimeConfigBuilder` `PeerBeacon` `Dialer` |
| 测试台 | `actant.testkit` | `close_peer` `reopen_peer` `delay_heartbeat` `stop_node` |

流程只有一个 `@flow` 装饰器：函数写成 `def` 走阻塞重放，写成 `async def`
自动走协程重放。顶层 `ask` / `perform` / `perform_batch` / `gather` 按当前
上下文自适应：同步上下文直接返回结果，async 上下文返回协程供 `await`。不提供
额外后缀变体；个别底层入口仍带 `_async`（如 PyO3 绑定层的 `perform_async` /
`perform_batch_async` 与 `Runtime` 内部的 `_wait_wait_point_async`），它们不是用户入口。
跨边界的 `Future` 同步读 `result()`、异步 `await`；在 event loop 上调用
阻塞读会立即抛 `BlockingInEventLoopError`，而不是冻结循环。

```python
from actant import Runtime, ask, flow, task
from actant.workflow import patched, wait_signal
```

`from actant import *` 只导入 `actant.__all__` 里的 18 个名字（含 `__version__`：虽以下划线开头，但显式列入 `__all__` 因而同样被导出）。其余名字不在顶层导出，例如 `from actant import Task` 会直接 `ImportError`，不提供兼容垫片。

## 结果读取路径

五条读取路径对应不同数据层，优先用最靠近调用现场的一条：

| 场景 | 入口 | 返回 | 数据来源 |
| --- | --- | --- | --- |
| 本进程持有句柄（首选） | `Future.result()` / `FlowHandle.result()` | 值；失败重抛异常 | 内存完成 future |
| 本进程按 `task_id` 查询 | `Runtime.get_task_result(task_id)` | 值；缺失抛 `NotFoundError` | 持久化 Store（LMDB） |
| 跨进程/重启取 flow 返回值 | `Runtime.get_workflow_result(workflow_id)` | 值；缺失抛 `NotFoundError` | 持久化 Store（LMDB） |
| 查看流程编排进度 | `Runtime.get_workflow_state(workflow_id)` | 状态 dict 或 `None` | Orchestrator 快照 |
| 查看 run 状态视图 | `Future.run_state()` / `FlowHandle.run_state()` | `RunState`（flow 缺失时 `None`） | 事件 / 状态快照投影 |

- 句柄路径包含等待与异常重抛；其余四条都是**非阻塞读取**：`get_task_result` /
  `get_workflow_result` 在缺失记录时抛 `NotFoundError`；`get_workflow_state` 与
  `FlowHandle.run_state` 在缺失时返回 `None`；`Future.run_state` 读的是本进程
  句柄状态，始终返回 `RunState`。
- `get_workflow_state` 看的是节点/等待点进度，不返回 flow 函数体返回值。
- `get_workflow_journal(workflow_id)` 返回规范化事件视图；`get_workflow_history(workflow_id, after=...)` 返回底层事件历史，用于审计而非取结果。
- `RunState` 是只读投影（`type` / `name` / `attempt` / `message` / `is_final`），不新增引擎状态或持久化；节点级视图用 `Runtime.get_workflow_node_run_states(workflow_id)`。`Paused` 不是独立引擎状态：`suspend()` 表现为 `running` + 活动等待点。

::: actant
    options:
      members: true
      show_if_no_docstring: false

## 任务与工作流模块

::: actant.tasks

::: actant.workflow

## 扩展与观测

::: actant.effects

::: actant.ext

## 测试台

::: actant.testkit

## 可选扩展包

进程边界（HTTP/JSON + SSE 服务协议）不在核心包内，见 `extensions/act-service`
（模块名 `act_ext_service`）与[服务层](../architecture/service-layer.md)。
