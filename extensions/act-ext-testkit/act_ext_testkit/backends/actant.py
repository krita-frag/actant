"""Actant 后端：把 ``actant`` 运行时适配到 testkit 契约。

只有后端与节点运行时接入点（本模块、``_node_runner``、``node`` /
``nat`` / ``adversary`` 的运行时调用处）导入 ``actant``；契约、编排、
断言与报告代码不导入。因此其他项目可以注册自己的后端，衍生应用也可以
只复用 testkit 的隔离、拓扑与报告能力。
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from ..contract import (
    PROCESS_FAULTS,
    SEMANTIC_FAULTS,
    BackendCapabilities,
    BackendError,
    BackendUnavailable,
    ClockMode,
    EventCodec,
    IsolationLevel,
    LaunchContext,
    NetworkFidelity,
    NodeHandle,
    NodeSpec,
    task_event_fields,
)
from ..node import InProcessNode, NodeConfig, ProcessNode


class ActantEventCodec:
    """把 Actant 生命周期/日志/Worker 事件归一化为 trace 字典。"""

    def lifecycle(self, raw: Any) -> dict[str, Any] | None:
        data = task_event_fields(raw, drop_payload=True)
        data.setdefault("kind", "")
        data.setdefault("task_id", "")
        data.setdefault("workflow_id", "")
        return data

    def log(self, raw: Any) -> dict[str, Any] | None:
        data = raw if isinstance(raw, dict) else {}
        return {
            "kind": "log",
            "task_id": str(data.get("task_id", "")),
            "data": {
                "level": str(data.get("level", "")),
                "message": str(data.get("message", "")),
            },
        }

    def worker(self, raw: Any) -> dict[str, Any] | None:
        data = raw if isinstance(raw, dict) else {}
        return {
            "kind": "worker",
            "data": {
                "state": str(data.get("state", "")),
                "node_id": str(data.get("node_id", "")),
            },
        }


class ActantBackend:
    """基于 ``actant.Runtime`` 的默认后端。"""

    name = "actant"

    def __init__(self) -> None:
        self._codec = ActantEventCodec()

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            isolation=IsolationLevel.PROCESS,
            network=NetworkFidelity.SEMANTIC,
            clock=ClockMode.HLC,
            faults=PROCESS_FAULTS,
            resources=True,
            black_box=True,
        )

    def capabilities_for(self, specs: list[NodeSpec]) -> BackendCapabilities:
        """按实际节点模式收敛能力声明，避免夸大隔离等级。"""
        modes = {spec.mode for spec in specs}
        if not modes or "in-process" in modes:
            return replace(
                self.capabilities,
                isolation=IsolationLevel.NONE,
                faults=SEMANTIC_FAULTS,
                resources=False,
            )
        return self.capabilities

    def codec(self) -> EventCodec:
        return self._codec

    def launch(self, spec: NodeSpec, context: LaunchContext) -> NodeHandle:
        config = self._resolve_config(spec, context)
        if spec.mode == "in-process":
            return self._launch_in_process(spec, context, config)
        if spec.mode == "process":
            return self._launch_process(spec, context, config)
        raise BackendError(f"unknown Actant node mode: {spec.mode!r}")

    # ------------------------------------------------------------------
    # 配置解析
    # ------------------------------------------------------------------

    def _resolve_config(self, spec: NodeSpec, context: LaunchContext) -> NodeConfig:
        defaults = context.defaults
        if isinstance(spec.config, NodeConfig):
            config = replace(spec.config)
        else:
            config = NodeConfig(
                discovery=str(defaults.get("discovery", "local")),
                heartbeat_interval_ms=int(defaults.get("heartbeat_interval_ms", 500)),
                failure_timeout_ms=int(defaults.get("failure_timeout_ms", 3_000)),
                starvation_timeout_ms=int(defaults.get("starvation_timeout_ms", 5_000)),
            )
        config.labels = dict(spec.labels) or dict(config.labels)
        if spec.max_concurrent_tasks is not None:
            config.max_concurrent_tasks = spec.max_concurrent_tasks
        return config

    # ------------------------------------------------------------------
    # 启动
    # ------------------------------------------------------------------

    def _launch_in_process(
        self,
        spec: NodeSpec,
        context: LaunchContext,
        config: NodeConfig,
    ) -> NodeHandle:
        try:
            from actant import Runtime
        except ImportError as exc:  # pragma: no cover - 依赖缺失时的明确报错
            raise BackendUnavailable(
                "the 'actant' package is required for the default backend; "
                "install act-ext-testkit[actant] or register another backend"
            ) from exc
        if spec.resources is not None and not spec.resources.is_empty():
            raise BackendError(
                "resource limits require mode='process'; "
                "in-process nodes share the pytest process"
            )
        if spec.command is not None or spec.env:
            raise BackendError(
                "command/env require mode='process'; "
                "in-process nodes share the pytest environment"
            )
        runtime = Runtime(
            name=context.runtime_name,
            data_dir=str(context.data_dir),
            config=config.to_actant_config(),
            route_policy=config.route_policy,
        )
        runtime.start()
        return InProcessNode(spec.name, runtime, codec=self._codec)

    def _launch_process(
        self,
        spec: NodeSpec,
        context: LaunchContext,
        config: NodeConfig,
    ) -> NodeHandle:
        return ProcessNode(
            spec.name,
            runtime_name=context.runtime_name,
            data_dir=context.data_dir,
            config=config,
            env=context.sandbox.child_env(extra=spec.env),
            stderr_path=context.sandbox.log_path(spec.name),
            codec=self._codec,
            resources=spec.resources,
            cwd=spec.options.get("cwd"),
            command=spec.command,
        )
