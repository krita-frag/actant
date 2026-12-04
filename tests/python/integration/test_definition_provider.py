"""注入 ``DefinitionProvider``：提交、host 与 service 共用同一作用域。

回归背景：``@flow`` 曾只登记进程级 ``FLOW_REGISTRY``，``start_flow`` /
``host_flows`` 也只查它——多租户或插件宿主无法隔离同名 flow，service 的
可注入 resolver 与 host 实际使用的定义也可能不是同一份。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from actant import Runtime, flow, host_flows, start_flow, use_runtime
from actant.exceptions import NotFoundError
from actant.workflow import FlowRegistry

_SCOPED = FlowRegistry()


@flow(name="provider-scoped", version=7, registry=_SCOPED)
def _scoped(value: int) -> int:
    return value + 1


def test_runtime_provider_scopes_start_and_host(tmp_path: Path) -> None:
    runtime = Runtime(definition_provider=_SCOPED, data_dir=str(tmp_path))
    runtime.start()
    try:
        handle = runtime.start_flow("provider-scoped", 41)
        with use_runtime(runtime):
            runtime.host_flows()
        assert runtime.get_workflow_result(handle.workflow_id) == 42
    finally:
        runtime.stop()


def test_scoped_flow_is_invisible_to_default_provider(tmp_path: Path) -> None:
    runtime = Runtime(data_dir=str(tmp_path))
    runtime.start()
    try:
        with pytest.raises(NotFoundError, match="provider-scoped"):
            runtime.start_flow("provider-scoped")
    finally:
        runtime.stop()


def test_module_entrypoints_accept_explicit_provider(tmp_path: Path) -> None:
    runtime = Runtime(data_dir=str(tmp_path))
    runtime.start()
    try:
        handle = start_flow("provider-scoped", 1, runtime=runtime, provider=_SCOPED)
        with use_runtime(runtime):
            host_flows(provider=_SCOPED)
        assert runtime.get_workflow_result(handle.workflow_id) == 2
    finally:
        runtime.stop()
