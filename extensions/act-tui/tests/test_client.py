"""FleetClient / JournalPump 单测：外部协议以注入的 fake 实现模拟。

覆盖正常路径之外的关键分支：单行失败降级、元数据缓存命中、SSE 断流后
按游标续传重连、终态收尾、重跑的 invocation 复用与定义解析。
线程时序用 threading.Event + deadline 轮询；泵线程回调只收集结果。
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from typing import Any

import cloudpickle
import pytest
from act_ext_service.definitions import DefinitionRef
from act_ext_tui.client import FleetClient, JournalPump
from act_ext_tui.model import JournalLine

from actant.exceptions import NetworkError, NotFoundError

pytestmark = pytest.mark.unit


class _FakeService:
    """ServiceClient 的 duck-typing 替身：按脚本回放响应与异常。"""

    def __init__(
        self,
        *,
        workflow_ids: list[str] | None = None,
        summaries: dict[str, dict[str, Any]] | None = None,
        journals: dict[str, list[dict[str, Any]]] | None = None,
        subscribe_script: list[Any] | None = None,
        state_script: list[str] | None = None,
        definitions: list[DefinitionRef] | None = None,
        submit_returns: str = "wf_new",
    ) -> None:
        self.workflow_ids = workflow_ids or []
        self.summaries = summaries or {}
        self.journals = journals or {}
        self.subscribe_script = list(subscribe_script or [])
        self.state_script = list(state_script or [])
        self.definitions_list = definitions or []
        self.submit_returns = submit_returns
        self.submit_calls: list[tuple[DefinitionRef, tuple[Any, ...], dict[str, Any]]] = []
        self.journal_calls = 0

    def list_workflows(self, *, include_archived: bool = False) -> list[str]:
        return self.workflow_ids

    def list_workflows_summaries(
        self, *, include_archived: bool = False
    ) -> tuple[list[str], dict[str, dict[str, Any]]]:
        return self.workflow_ids, self.summaries

    def definitions(self) -> list[DefinitionRef]:
        return self.definitions_list

    def submit(self, ref: DefinitionRef, *args: Any, **kwargs: Any) -> str:
        self.submit_calls.append((ref, args, kwargs))
        return self.submit_returns

    def state(self, workflow_id: str) -> dict[str, Any] | None:
        if self.state_script:
            step = self.state_script.pop(0)
            return {"state": step}
        return self.summaries.get(workflow_id)

    def journal(self, workflow_id: str, *, raw: bool = False) -> list[dict[str, Any]]:
        self.journal_calls += 1
        return self.journals.get(workflow_id, [])

    def result(self, workflow_id: str) -> Any:
        return None

    def cancel(self, workflow_id: str) -> None:
        return None

    def signal(self, workflow_id: str, key: str, payload: bytes = b"") -> bytes | None:
        return None

    def subscribe(
        self,
        workflow_id: str,
        *,
        after_seq: int = 0,
        stop_event: threading.Event | None = None,
        poll_s: float = 4.0,
    ) -> Iterator[dict[str, Any]]:
        script = self.subscribe_script
        if script:
            step = script.pop(0)
            if isinstance(step, Exception):
                raise step
            return iter(step)
        return iter([])


def _submitted_event(seq: int = 1, name: str = "flow-a") -> dict[str, Any]:
    return {
        "seq": seq,
        "timestamp_ns": 1_000,
        "kind": "submitted",
        "invocation": {"workflow_id": "wf_1", "name": name, "version": 1, "args": b""},
    }


class TestFetchFleet:
    def test_rows_projected_from_summaries(self) -> None:
        client = FleetClient("http://x")
        client._client = _FakeService(
            workflow_ids=["wf_1"],
            summaries={
                "wf_1": {
                    "workflow_id": "wf_1",
                    "state": "Running",
                    "succeeded_count": 1,
                    "total_count": 3,
                }
            },
            journals={"wf_1": [_submitted_event()]},
        )
        rows = client.fetch_fleet()
        assert len(rows) == 1
        assert rows[0].flow_name == "flow-a"
        assert rows[0].state == "running"
        assert rows[0].submitted_ns == 1_000
        assert rows[0].succeeded == 1
        assert rows[0].total == 3

    def test_missing_summary_degrades_to_error_row(self) -> None:
        client = FleetClient("http://x")
        fake = _FakeService(workflow_ids=["wf_evicted"], journals={"wf_evicted": []})
        client._client = fake
        rows = client.fetch_fleet()
        assert rows[0].fetch_error == "state unavailable"
        assert rows[0].state == "unknown"

    def test_summary_list_failure_propagates(self) -> None:
        client = FleetClient("http://x")

        class _Boom(_FakeService):
            def list_workflows_summaries(
                self, *, include_archived: bool = False
            ) -> tuple[list[str], dict[str, dict[str, Any]]]:
                raise NetworkError("connection refused")

        client._client = _Boom()
        with pytest.raises(NetworkError):
            client.fetch_fleet()

    def test_meta_cache_hits_journal_only_once(self) -> None:
        client = FleetClient("http://x")
        fake = _FakeService(
            workflow_ids=["wf_1"],
            summaries={"wf_1": {"state": "Running"}},
            journals={"wf_1": [_submitted_event()]},
        )
        client._client = fake
        client.fetch_fleet()
        calls_after_first = fake.journal_calls
        client.fetch_fleet()
        assert fake.journal_calls == calls_after_first  # 缓存命中零请求


class TestResubmit:
    def test_reuses_invocation_args_and_resolves_definition(self) -> None:
        args_bytes = cloudpickle.dumps(((7,), {"step": 1}))
        journal = [
            {
                "seq": 1,
                "kind": "submitted",
                "invocation": {
                    "workflow_id": "wf_1",
                    "name": "flow-a",
                    "version": 2,
                    "args": args_bytes,
                },
            }
        ]
        ref = DefinitionRef(name="flow-a", version=2, hash="h" * 64)
        fake = _FakeService(
            journals={"wf_1": journal},
            definitions=[ref, DefinitionRef(name="other", version=1, hash="x" * 64)],
        )
        client = FleetClient("http://x")
        client._client = fake
        new_id = client.resubmit("wf_1")
        assert new_id == "wf_new"
        assert fake.submit_calls == [(ref, (7,), {"step": 1})]

    def test_missing_invocation_raises(self) -> None:
        fake = _FakeService(journals={"wf_x": [{"seq": 1, "kind": "started"}]})
        client = FleetClient("http://x")
        client._client = fake
        with pytest.raises(NotFoundError, match="invocation"):
            client.resubmit("wf_x")

    def test_unregistered_definition_raises(self) -> None:
        args_bytes = cloudpickle.dumps(((), {}))
        fake = _FakeService(
            journals={
                "wf_1": [
                    {
                        "seq": 1,
                        "kind": "submitted",
                        "invocation": {
                            "workflow_id": "wf_1",
                            "name": "gone-flow",
                            "version": 9,
                            "args": args_bytes,
                        },
                    }
                ]
            },
            definitions=[],
        )
        client = FleetClient("http://x")
        client._client = fake
        with pytest.raises(NotFoundError, match="未登记"):
            client.resubmit("wf_1")


class TestJournalPump:
    def _wait(self, cond, timeout_s: float = 5.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if cond():
                return
            time.sleep(0.02)
        raise AssertionError("condition not met")

    def _patch_sleep_off(self) -> None:
        """泵的重连退避从秒级压到零，测试只验证逻辑不等待真实时间。"""
        import act_ext_tui.client as client_mod

        client_mod.time.sleep = lambda _s: None  # type: ignore[assignment]

    def test_stream_events_and_terminal_end(self) -> None:
        received: list[JournalLine] = []
        ends: list[str] = []
        lost: list[str] = []
        fake = _FakeService(
            state_script=["Completed"],
            subscribe_script=[[{"seq": 5, "timestamp_ns": 2, "kind": "completed"}]],
        )
        pump = JournalPump(
            "http://x",
            "wf_1",
            on_event=received.append,
            on_end=ends.append,
            on_lost=lost.append,
            after_seq=0,
        )
        pump._client = fake
        pump.start()
        self._wait(lambda: bool(ends))
        pump.close()
        assert [line.seq for line in received] == [5]
        assert received[0].kind == "completed"
        assert ends == ["completed"] and not lost

    def test_reconnect_resumes_from_cursor(self) -> None:
        received: list[JournalLine] = []
        ends: list[str] = []
        lost: list[str] = []
        # 第一次订阅断流（state 仍 Running → 不收尾），续传拿到 seq=8 的事件，
        # 随后 state 转 Completed 收尾。
        fake = _FakeService(
            state_script=["Running", "Completed"],
            subscribe_script=[
                NetworkError("stream broken"),
                [{"seq": 8, "timestamp_ns": 3, "kind": "task_completed"}],
            ],
        )
        pump = JournalPump(
            "http://x",
            "wf_1",
            on_event=received.append,
            on_end=ends.append,
            on_lost=lost.append,
            after_seq=0,
            max_retries=3,
        )
        pump._client = fake
        self._patch_sleep_off()
        pump.start()
        self._wait(lambda: bool(ends), timeout_s=5.0)
        pump.close()
        assert [line.seq for line in received] == [8]
        assert ends == ["completed"]
        assert not lost
        assert pump._cursor == 8

    def test_retry_budget_resets_on_successful_stream(self) -> None:
        """重试预算按「连续断流」计：成功收到事件后预算重置。

        回归：旧实现累计断流次数，长会话多次瞬时断流会误报 stream lost。
        """
        received: list[JournalLine] = []
        ends: list[str] = []
        lost: list[str] = []
        fake = _FakeService(
            state_script=["Running", "Running", "Running", "Completed"],
            subscribe_script=[
                NetworkError("break 1"),
                [{"seq": 4, "timestamp_ns": 2, "kind": "task_completed"}],
                NetworkError("break 2"),
                [{"seq": 6, "timestamp_ns": 3, "kind": "task_completed"}],
                NetworkError("break 3"),
            ],
        )
        pump = JournalPump(
            "http://x",
            "wf_1",
            on_event=received.append,
            on_end=ends.append,
            on_lost=lost.append,
            max_retries=3,
        )
        pump._client = fake
        self._patch_sleep_off()
        pump.start()
        self._wait(lambda: bool(ends) or bool(lost), timeout_s=5.0)
        pump.close()
        assert lost == [], lost  # 非连续断流（成功流分隔）不应累计 lost
        assert ends == ["completed"]
        assert [line.seq for line in received] == [4, 6]

    def test_not_found_ends_as_unknown_without_retry(self) -> None:
        received: list[JournalLine] = []
        ends: list[str] = []
        lost: list[str] = []

        class _Gone(_FakeService):
            def subscribe(
                self,
                workflow_id: str,
                *,
                after_seq: int = 0,
                stop_event: threading.Event | None = None,
                poll_s: float = 4.0,
            ) -> Iterator[dict[str, Any]]:
                raise NotFoundError("gone")

        pump = JournalPump(
            "http://x",
            "wf_gone",
            on_event=received.append,
            on_end=ends.append,
            on_lost=lost.append,
        )
        pump._client = _Gone()
        pump.start()
        self._wait(lambda: bool(ends) or bool(lost))
        pump.close()
        assert ends == ["unknown"]
        assert not lost and not received
