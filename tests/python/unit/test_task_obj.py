"""``actant._internal.tasks.task`` 单元测试（不启动 Runtime）。"""
from __future__ import annotations

import pytest

from actant.exceptions import InvalidStateError
from actant.tasks import Future, Task, task


class _CapturingCore:
    def __init__(self) -> None:
        self.submitted: object | None = None

    def submit_task(self, task_def: object) -> None:
        self.submitted = task_def


class _FakeRuntime:
    def __init__(self) -> None:
        self._rust_core = _CapturingCore()
        self.registered: dict[str, Future] = {}

    def _register_task(self, task_id: str, handle: Future) -> None:
        self.registered[task_id] = handle

    def _unregister_task(self, task_id: str) -> None:
        self.registered.pop(task_id, None)


def test_task_call_runs_original_function() -> None:
    @task
    def add(a: int, b: int) -> int:
        return a + b

    assert add(1, 2) == 3


def test_task_preserves_name_and_doc() -> None:
    @task
    def sample() -> int:
        """docstring"""
        return 1

    assert sample.__name__ == "sample"
    assert sample.__doc__ == "docstring"
    assert isinstance(sample, Task)


def test_task_name_defaults_to_qualified_name() -> None:
    @task
    def sample() -> None:
        return None

    assert "test_task_obj" in sample.name
    assert "sample" in sample.name


def test_task_name_override() -> None:
    @task(name="custom-name")  # type: ignore[untyped-decorator]
    def sample() -> None:
        return None

    assert sample.name == "custom-name"


def test_task_repr() -> None:
    @task
    def sample() -> None:
        return None

    assert "Task" in repr(sample)
    assert "sample" in repr(sample)


def test_task_submit_requires_runtime() -> None:
    @task
    def sample() -> None:
        return None

    with pytest.raises(InvalidStateError):
        sample.submit()


def test_task_submit_sets_remote_target(monkeypatch: pytest.MonkeyPatch) -> None:
    import actant._internal.context as context_mod

    fake_runtime = _FakeRuntime()
    monkeypatch.setattr(context_mod, "get_current_runtime", lambda: fake_runtime)

    @task
    def add(a: int, b: int) -> int:
        return a + b

    handle = add.submit(1, 2, target="worker-node", target_endpoint="peer-id")
    submitted = fake_runtime._rust_core.submitted

    assert isinstance(handle, Future)
    assert submitted is not None
    assert submitted.target_node == "worker-node"
    assert submitted.target_endpoint_addr == "peer-id"


def test_task_submit_inside_flow_rejects_target(monkeypatch: pytest.MonkeyPatch) -> None:
    """flow 节点没有 pin 字段：静默忽略 target 会给出错误的放置保证。"""
    import actant._internal.context as context_mod
    from actant._internal import flow as flow_mod

    monkeypatch.setattr(context_mod, "get_current_runtime", lambda: _FakeRuntime())
    monkeypatch.setattr(flow_mod, "_current_flow_state", lambda: object())

    @task
    def add(a: int, b: int) -> int:
        return a + b

    with pytest.raises(InvalidStateError, match="submit\\(target"):
        add.submit(1, 2, target="worker-node")


def test_target_endpoint_requires_target() -> None:
    @task
    def add(a: int, b: int) -> int:
        return a + b

    with pytest.raises(ValueError, match="target_endpoint requires target"):
        add.submit(1, 2, target_endpoint="peer-id")

    with pytest.raises(ValueError, match="target_endpoint requires target"):
        add.map([1], target_endpoint="peer-id")


def test_task_options_preserved() -> None:
    @task(timeout_ms=1000, retries=2, retry_delay_ms=500, where={"io": ''}, priority=5)  # type: ignore[untyped-decorator]
    def sample() -> None:
        return None

    assert sample._timeout_ms == 1000
    assert sample._retries == 2
    assert sample._retry_delay_ms == 500
    # 字典形态是等值语义：{"io": ""} 即标签为空或不存在（缺失读作 ""）。
    assert sample._where_expr == ["=", ["label", "io"], ""]
    assert sample._needs is None
    assert sample._priority == 5
