"""``actant._internal.runtime`` 杂项单元测试（网络方法错误路径、repr、layer 操作）。"""
from __future__ import annotations

import pytest

from actant import Runtime
from actant.exceptions import InvalidStateError
from actant.tasks import Future


def test_serve_before_start_raises() -> None:
    rt = Runtime()
    with pytest.raises(InvalidStateError):
        rt._serve()


def test_network_methods_before_start_raise() -> None:
    rt = Runtime()
    with pytest.raises(InvalidStateError):
        _ = rt.node_id
    with pytest.raises(InvalidStateError):
        _ = rt.peer_id
    with pytest.raises(InvalidStateError):
        rt.listen_addresses()
    with pytest.raises(InvalidStateError):
        rt.dial("addr")
    with pytest.raises(InvalidStateError):
        rt.add_gossip_peer("peer")
    with pytest.raises(InvalidStateError):
        rt.discover_peers()
    with pytest.raises(InvalidStateError):
        rt.set_max_concurrent_tasks(10)
    with pytest.raises(InvalidStateError):
        _ = rt.max_concurrent_tasks


def test_repr_started_and_stopped() -> None:
    rt = Runtime()
    assert "started=False" in repr(rt)
    with Runtime() as rt2:
        r = repr(rt2)
        assert "started=True" in r
        assert "node_id" in r


def test_cancel_task_after_completion() -> None:
    with Runtime() as rt:
        handle = Future("t1")
        handle._set_result(1)
        rt._register_task("t1", handle)
        assert rt.cancel_task("t1") is False


def test_cancel_task_already_cancelled() -> None:
    with Runtime() as rt:
        handle = Future("t1")
        handle._set_cancelled()
        rt._register_task("t1", handle)
        assert rt.cancel_task("t1") is True


def test_max_concurrent_tasks_reports_whether_applied() -> None:
    with Runtime() as rt:
        current = rt.max_concurrent_tasks
        assert rt.set_max_concurrent_tasks(current + 1) is True
        assert rt.max_concurrent_tasks == current + 1
        # 缩容不支持：返回 False 而不是静默 no-op。
        assert rt.set_max_concurrent_tasks(current) is False
        assert rt.max_concurrent_tasks == current + 1


def test_layer_chain_rejects_non_callable() -> None:
    with Runtime() as rt:
        layer = rt.layer("MyCap", "ask")
        with pytest.raises(TypeError):
            layer.chain("not-callable")  # type: ignore[arg-type]


def test_layer_name_and_kind() -> None:
    with Runtime() as rt:
        layer = rt.layer("MyCap", "ask")
        assert layer.name == "MyCap"
        assert str(layer.kind) == "ask"


def test_batch_report_keeps_known_verdicts_when_count_mismatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """裁决数量少于结果数时保留已知前缀，只把缺失尾部标为 unavailable。

    整批覆盖会把前面已排定的重试误判为终局，导致提交方永久等待。
    """

    class _FakeCore:
        @staticmethod
        def report_task_results_batch(chunk: list[dict[str, object]]) -> list[dict[str, str]]:
            return [{"verdict": "retry"}]

    rt = Runtime()
    monkeypatch.setattr(rt, "_require_core", lambda: _FakeCore())
    verdicts = rt._report_task_results_batch([{"result": b"a"}, {"result": b"b"}])
    assert verdicts == ["retry", "unavailable"]


def test_report_completed_without_result_is_rejected() -> None:
    """Completed 必须显式携带 result；静默补空会掩盖调用方漏传。"""
    with Runtime() as rt:
        core = rt._rust_core
        assert core is not None
        with pytest.raises(ValueError, match="requires a result payload"):
            core.report_task_results_batch(
                [
                    {
                        "workflow_id": "wf-no-result",
                        "task_id": "t1",
                        "state": "Completed",
                        "attempt": 0,
                    }
                ]
            )
