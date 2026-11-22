"""集成测试：Rust `Store` 数据面经 PyO3 暴露给 Python。

这些测试直接操作 `actant.actant._CapabilityRuntime`，验证：
1. Rust 数据面只承载 `Store`；lifecycle capability 是 Python-only。
2. `_CapabilityRuntime()` 无参构造时未安装 store，`perform("Store")` 返回清晰错误。
3. Rust 桥不设 `emit` / `ask` 入口（lifecycle 是纯 Python，ask 是纯 Python 决策）。

它们不依赖 Python `Runtime` 的 handler 注册表，因此是 Rust-Python
边界的端到端测试。
"""

from __future__ import annotations

import pytest

from actant import Runtime
from actant.actant import _CapabilityRuntime
from actant.capabilities import PYTHON_ONLY_CAPABILITIES, StoreReq


@pytest.fixture
def cap_rt() -> _CapabilityRuntime:
    """每个测试使用独立的 Rust capability runtime（未安装 store）。"""
    return _CapabilityRuntime()


class TestCapabilityMetadata:
    """Rust 暴露面只剩 `Store`；其余内置 capability 全部 Python-only。"""

    def test_rust_backed_capabilities_is_store_only(self) -> None:
        rt = Runtime()
        names = set(rt.capabilities) - set(PYTHON_ONLY_CAPABILITIES)
        assert names == {"Store"}
        assert set(PYTHON_ONLY_CAPABILITIES) == {
            "ValueStore",
            "TaskLifecycle",
            "WorkflowLifecycle",
        }
        # 放置类策略不在注册集合中
        assert "Routing" not in names
        assert "Scheduling" not in names
        assert "RetryPolicy" not in names

    def test_builtin_capability_kinds(self) -> None:
        rt = Runtime()
        assert rt.capability_meta("Store").kind == "perform"
        assert rt.capability_meta("ValueStore").kind == "perform"
        assert rt.capability_meta("TaskLifecycle").kind == "emit"
        assert rt.capability_meta("WorkflowLifecycle").kind == "emit"


class TestBridgeEntrypoints:
    """Rust 桥只有 perform 三个入口，没有 ask / emit。"""

    def test_bridge_has_no_ask_or_emit_entry(self, cap_rt: _CapabilityRuntime) -> None:
        assert hasattr(cap_rt, "perform")
        assert hasattr(cap_rt, "perform_async")
        assert hasattr(cap_rt, "perform_batch_async")
        assert not hasattr(cap_rt, "ask")
        assert not hasattr(cap_rt, "emit")


class TestPerformDispatch:
    """独立构造的 runtime 未安装 store 时返回清晰错误。"""

    def test_store_perform_without_store_raises(self, cap_rt: _CapabilityRuntime) -> None:
        with pytest.raises(RuntimeError, match="not installed"):
            cap_rt.perform("Store", StoreReq(op="get", key=b"k"))

    def test_unsupported_perform_raises(self, cap_rt: _CapabilityRuntime) -> None:
        with pytest.raises(ValueError, match="perform capability Unknown not supported"):
            cap_rt.perform("Unknown", StoreReq(op="get", key=b"k"))

    def test_lifecycle_is_not_performable_by_rust(self, cap_rt: _CapabilityRuntime) -> None:
        with pytest.raises(ValueError, match="perform capability TaskLifecycle not supported"):
            cap_rt.perform("TaskLifecycle", object())
