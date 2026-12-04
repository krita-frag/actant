"""Actant - 基于 Actor 模型的跨平台通用分布式任务编排引擎。

采用 Effect-Resource-Handler 统一扩展架构：数据面与观测面扩展点
（Store、ValueStore、TaskLifecycle、WorkflowLifecycle）统一为 `Capability`
（能力声明）+ `Handler`（能力实现）+ `Layer`（handler 组合）+
`Effect`（请求能力）。

路由、调度、重试等放置类策略不属于 ERH 数据面：它们由 Rust
`RoutePolicy` / `Scheduler` 或第 3 层外部调度器承担，避免进程内 Python
闭包在 workflow failover 后失效。

典型用法::

    import actant

    rt = actant.Runtime()
    rt.layer("TaskLifecycle").chain(lambda e: print(f"task {e.kind}: {e.task_id}"))
    rt.start()

    # 在 handler 中请求 capability：
    actant.emit("TaskLifecycle", task_event)

顶层只保留最常用的入口。``ask`` / ``perform`` / ``perform_batch`` / ``gather``
按当前上下文自适应：同步上下文直接返回结果，async 上下文返回协程。``@flow``
同时接受 ``def`` 与 ``async def``，无需第二个装饰器。其余 API 按职责放在子命名
空间：

- ``actant.tasks``：任务对象、上下文与状态；
- ``actant.workflow``：等待点、续代、版本控制与流程定义注册表；
- ``actant.effects``：effect 动词与 ``impossible``；
- ``actant.capabilities``：能力类型、事件与 handler 协议；
- ``actant.exceptions``：异常层级。

进程边界（HTTP/JSON + SSE 服务协议）不随核心包发布，见 ``extensions/act-service``。
"""

from __future__ import annotations

import importlib
from typing import Any

from actant import workflow  # noqa: F401  注册常用子命名空间属性
from actant._internal.context import get_current_runtime, use_runtime
from actant._internal.flow import FlowHandle, flow, host_flows, start_flow
from actant._internal.runtime import Runtime
from actant.actant import get_version as _get_version
from actant.actant import metrics_text
from actant.effects import ask, emit, perform, perform_batch
from actant.exceptions import ActantError
from actant.tasks import Future, Ref, gather, task

__version__ = _get_version()


def __getattr__(name: str) -> Any:
    """按需加载非核心子命名空间，避免 `import actant` 拉起 socket/测试台。"""
    if name in {"ext", "testkit"}:
        module = importlib.import_module(f"actant.{name}")
        globals()[name] = module
        return module
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "ActantError",
    "FlowHandle",
    "Future",
    "Ref",
    "Runtime",
    "__version__",
    "ask",
    "emit",
    "flow",
    "gather",
    "get_current_runtime",
    "host_flows",
    "metrics_text",
    "perform",
    "perform_batch",
    "start_flow",
    "task",
    "use_runtime",
]
