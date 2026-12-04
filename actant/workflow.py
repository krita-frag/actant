"""工作流公开命名空间。

``@flow`` 的函数体里除顶层入口外还需要更细的原语时，从这里导入::

    from actant.workflow import patched, sleep_until, wait_signal

顶层 ``actant`` 只保留 ``flow`` / ``start_flow`` / ``host_flows`` / ``FlowHandle``
四个常用入口。``async def`` flow 体首个参数的类型
:class:`AsyncFlowContext` 也在这里导出；effect 动词见 ``actant.effects``。
等待点、续代、版本控制与定义注册表按职责放在本模块，避免顶层命名空间继续膨胀。
"""

from __future__ import annotations

from actant._internal.dag import DagNodeSpec, DependsOn
from actant._internal.flow import (
    # 扩展层（act-service）仍需要类型与构造入口；不进 __all__、文档与稳定性
    # 分级，因此不构成公开契约。显式同名别名避免被当作未使用导入。
    FLOW_REGISTRY as FLOW_REGISTRY,
)
from actant._internal.flow import (
    AsyncFlowContext,
    DefinitionProvider,
    FlowDefinition,
    FlowHandle,
    continue_as_new,
    current_workflow_id,
    flow,
    host_flows,
    patched,
    sleep_until,
    start_flow,
    suspend,
    wait_signal,
)
from actant._internal.flow import (
    FlowRegistry as FlowRegistry,
)
from actant._internal.flow import ctx as flow_ctx

__all__ = [
    "AsyncFlowContext",
    "DagNodeSpec",
    "DefinitionProvider",
    "DependsOn",
    "FlowDefinition",
    "FlowHandle",
    "continue_as_new",
    "current_workflow_id",
    "flow",
    "flow_ctx",
    "host_flows",
    "patched",
    "sleep_until",
    "start_flow",
    "suspend",
    "wait_signal",
]
