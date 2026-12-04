"""在线诊断命令（health / inspect / journal / pending / deferred / why / doctor）。"""
from __future__ import annotations

import json
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from actant.cli import _build_parser, main


class _FakeClient:
    """只实现诊断命令用到的方法，避免测试拉起 act-service。"""

    def __init__(
        self,
        *,
        state: dict[str, Any] | None = None,
        workflows: list[str] | None = None,
        summaries: dict[str, dict[str, Any]] | None = None,
        events: list[dict[str, Any]] | None = None,
        pending: list[dict[str, Any]] | None = None,
        deferred: list[dict[str, Any]] | None = None,
        reason: str | None = None,
        definitions: list[Any] | None = None,
        submit_returns: str = "wf-new",
        result_value: Any = None,
    ) -> None:
        self._state = state
        self._workflows = workflows or []
        self._summaries = summaries or {
            workflow_id: {"state": "Running"} for workflow_id in self._workflows
        }
        self._events = events or []
        self._pending = pending or []
        self._deferred = deferred or []
        self._reason = reason
        self._definitions = definitions or []
        self.submit_returns = submit_returns
        self.result_value = result_value
        self.summaries_calls: list[bool] = []
        self.cancel_calls: list[str] = []
        self.signal_calls: list[tuple[str, str, bytes]] = []
        self.draining_calls: list[bool] = []
        self.submit_calls: list[tuple[Any, tuple[Any, ...], dict[str, Any]]] = []
        self.resubmit_calls: list[str] = []

    def health(self) -> dict[str, Any]:
        return {
            "node_id": "node-a",
            "worker_state": "healthy",
            "ready": True,
            "draining": False,
            "peer_count": 0,
            "lifecycle_dropped": 0,
            "store": {"utilization_ratio": 0.1},
        }

    def nodes(self) -> dict[str, Any]:
        return {
            "self": {"node_id": "node-a", "role": "both", "tasks": []},
            "peers": [{"peer_id": "peer-b", "role": "worker"}],
        }

    def state(self, workflow_id: str) -> dict[str, Any] | None:
        if self._state is not None and self._state.get("workflow_id") == workflow_id:
            return self._state
        return None

    def task(
        self,
        task_id: str,
        *,
        workflow_id: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any] | None:
        candidates = (
            [workflow_id] if workflow_id else self._workflows[:limit]
        )
        for candidate in candidates:
            state = self.state(candidate)
            tasks = state.get("tasks") if isinstance(state, dict) else None
            if not isinstance(tasks, dict) or task_id not in tasks:
                continue
            payload = tasks[task_id] if isinstance(tasks[task_id], dict) else {}
            result = payload.get("result")
            return {
                "task_id": task_id,
                "workflow_id": candidate,
                "state": payload.get("state"),
                "error": payload.get("error"),
                "retry_count": payload.get("retry_count"),
                "attempt": payload.get("attempt"),
                "has_result": result is not None,
                "result_bytes": (
                    len(result)
                    if isinstance(result, (bytes, bytearray, memoryview))
                    else 0
                ),
            }
        return None

    def list_workflows(self, *, include_archived: bool = False) -> list[str]:
        return self._workflows

    def list_workflows_summaries(
        self, *, include_archived: bool = False
    ) -> tuple[list[str], dict[str, dict[str, Any]]]:
        self.summaries_calls.append(include_archived)
        return self._workflows, self._summaries

    def cancel(self, workflow_id: str) -> None:
        self.cancel_calls.append(workflow_id)

    def signal(
        self, workflow_id: str, key: str, payload: bytes = b""
    ) -> bytes | None:
        self.signal_calls.append((workflow_id, key, payload))
        return payload

    def set_draining(self, draining: bool) -> dict[str, Any]:
        self.draining_calls.append(draining)
        return {"node_id": "node-a", "draining": draining}

    def definitions(self) -> list[Any]:
        return self._definitions

    def submit(self, ref: Any, *args: Any, **kwargs: Any) -> str:
        self.submit_calls.append((ref, args, kwargs))
        return self.submit_returns

    def resubmit_with_definition(self, workflow_id: str) -> tuple[str, Any]:
        from actant.exceptions import NotFoundError

        self.resubmit_calls.append(workflow_id)
        if not any(event.get("kind") == "submitted" for event in self._events):
            raise NotFoundError(f"workflow {workflow_id!r} has no invocation record")
        return self.submit_returns, self._definitions[0]

    def result(self, workflow_id: str) -> Any:
        return self.result_value

    def journal(
        self,
        workflow_id: str,
        *,
        raw: bool = False,
        after: tuple[int, int, int] | None = None,
    ) -> list[dict[str, Any]]:
        return self._events

    def pending(self, workflow_id: str) -> list[dict[str, Any]]:
        return self._pending

    def deferred(self) -> list[dict[str, Any]]:
        return self._deferred

    def why(self, task_id: str) -> str | None:
        return self._reason

    def bundle(self, *, workflows: int = 20, events: int = 50) -> dict[str, Any]:
        now_ns = time.time_ns()
        return {
            "schema_version": 1,
            "manifest": {"workflow_count": 1, "workflows_included": 1},
            "health": {"ready": True},
            "workflows": [
                {
                    "workflow_id": "wf-1",
                    "journal_tail": [
                        {"seq": 1, "timestamp_ns": now_ns},
                        {"seq": 2, "timestamp_ns": 0},
                    ],
                }
            ],
        }


def _use_client(monkeypatch: pytest.MonkeyPatch, client: _FakeClient) -> None:
    monkeypatch.setattr("actant.cli._open_service_client", lambda args: client)


def _run_json(capsys: pytest.CaptureFixture[str], argv: list[str]) -> dict[str, Any]:
    assert main(argv) == 0
    return json.loads(capsys.readouterr().out)


def _definition(name: str = "flow-a", version: int = 1) -> SimpleNamespace:
    return SimpleNamespace(name=name, version=version, hash="abc123")


def test_health_json(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    _use_client(monkeypatch, _FakeClient())
    payload = _run_json(capsys, ["health", "--service-url", "http://x", "--json"])
    assert payload["kind"] == "actant.health"
    assert payload["data"]["ready"] is True


def test_inspect_node_json(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    _use_client(monkeypatch, _FakeClient())
    payload = _run_json(capsys, ["inspect", "node", "--service-url", "http://x", "--json"])
    assert payload["kind"] == "actant.inspect.node"
    assert payload["data"]["self"]["node_id"] == "node-a"
    assert payload["data"]["peers"][0]["peer_id"] == "peer-b"


def test_inspect_workflow_summarizes_and_bounds_tasks(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    state = {
        "workflow_id": "wf-1",
        "state": "Completed",
        "failure_strategy": "fail_fast",
        "error": None,
        "succeeded_count": 1,
        "total_count": 1,
        "tasks": {
            "t-1": {
                "state": "Completed",
                "result": b"x" * 10,
                "error": None,
                "retry_count": 0,
                "attempt": 1,
            }
        },
    }
    _use_client(monkeypatch, _FakeClient(state=state))
    payload = _run_json(
        capsys, ["inspect", "workflow", "wf-1", "--service-url", "http://x", "--json"]
    )
    assert payload["data"]["task_count"] == 1
    row = payload["data"]["tasks"][0]
    assert row["task_id"] == "t-1"
    assert row["has_result"] is True
    assert row["result_bytes"] == 10
    assert "result" not in row


def test_inspect_workflow_not_found(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _use_client(monkeypatch, _FakeClient())
    assert (
        main(["inspect", "workflow", "missing", "--service-url", "http://x", "--json"])
        == 3
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "workflow_not_found"


def test_inspect_task_with_workflow(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    state = {
        "workflow_id": "wf-1",
        "tasks": {"t-1": {"state": "Failed", "error": "boom", "retry_count": 1, "attempt": 2}},
    }
    _use_client(monkeypatch, _FakeClient(state=state))
    payload = _run_json(
        capsys,
        ["inspect", "task", "t-1", "--workflow", "wf-1", "--service-url", "http://x", "--json"],
    )
    assert payload["data"]["workflow_id"] == "wf-1"
    assert payload["data"]["state"] == "Failed"
    assert payload["data"]["error"] == "boom"


def test_inspect_task_not_found(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    state = {"workflow_id": "wf-1", "tasks": {}}
    _use_client(monkeypatch, _FakeClient(state=state))
    assert (
        main(
            [
                "inspect",
                "task",
                "t-x",
                "--workflow",
                "wf-1",
                "--service-url",
                "http://x",
                "--json",
            ]
        )
        == 3
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "task_not_found"


def test_journal_json_limit_and_truncation(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    events = [
        {"seq": 1, "kind": "submitted", "timestamp_ns": 1, "logical": 0},
        {"seq": 2, "kind": "task_completed", "timestamp_ns": 2, "logical": 0},
        {"seq": 3, "kind": "completed", "timestamp_ns": 3, "logical": 0},
    ]
    _use_client(monkeypatch, _FakeClient(events=events))
    payload = _run_json(
        capsys,
        ["journal", "wf-1", "--limit", "2", "--service-url", "http://x", "--json"],
    )
    assert payload["data"]["count"] == 2
    assert payload["data"]["truncated"] is True
    assert [event["seq"] for event in payload["data"]["events"]] == [1, 2]


def test_journal_ndjson(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    events = [{"seq": 1, "kind": "submitted", "timestamp_ns": 1, "logical": 0}]
    _use_client(monkeypatch, _FakeClient(events=events))
    assert (
        main(["journal", "wf-1", "--ndjson", "--service-url", "http://x"]) == 0
    )
    lines = [line for line in capsys.readouterr().out.splitlines() if line]
    assert json.loads(lines[0])["seq"] == 1


def test_pending_ndjson(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [{"task_id": "t-1", "name": "step-a", "reason": None, "waited_ms": 5}]
    _use_client(monkeypatch, _FakeClient(pending=rows))
    assert main(["pending", "wf-1", "--ndjson", "--service-url", "http://x"]) == 0
    lines = [line for line in capsys.readouterr().out.splitlines() if line]
    assert json.loads(lines[0])["task_id"] == "t-1"


def test_pending_json(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [{"task_id": "t-1", "name": "step-a", "reason": None, "waited_ms": 5}]
    _use_client(monkeypatch, _FakeClient(pending=rows))
    payload = _run_json(capsys, ["pending", "wf-1", "--service-url", "http://x", "--json"])
    assert payload["kind"] == "actant.pending"
    assert payload["data"]["count"] == 1
    assert payload["data"]["pending"][0]["task_id"] == "t-1"


def test_deferred_json(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [{"task_id": "t-1", "reason": "no matching node", "waited_ms": 9}]
    _use_client(monkeypatch, _FakeClient(deferred=rows))
    payload = _run_json(capsys, ["deferred", "--service-url", "http://x", "--json"])
    assert payload["data"]["count"] == 1
    assert payload["data"]["deferred"][0]["reason"] == "no matching node"


def test_why_json(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    _use_client(monkeypatch, _FakeClient(reason="quota exhausted"))
    payload = _run_json(capsys, ["why", "t-1", "--service-url", "http://x", "--json"])
    assert payload["data"] == {"task_id": "t-1", "reason": "quota exhausted"}


def test_list_json_respects_limit_and_archived(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    summaries = {
        "wf-1": {
            "state": "Running",
            "succeeded_count": 1,
            "total_count": 2,
            "started_at_ms": 10,
        },
        "wf-2": {
            "state": "Completed",
            "succeeded_count": 2,
            "total_count": 2,
            "started_at_ms": 20,
        },
    }
    client = _FakeClient(workflows=["wf-1", "wf-2"], summaries=summaries)
    _use_client(monkeypatch, client)
    payload = _run_json(
        capsys,
        [
            "inspect",
            "workflows",
            "--limit",
            "1",
            "--archived",
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert payload["kind"] == "actant.list"
    assert payload["data"]["total"] == 2
    assert payload["data"]["truncated"] is True
    assert [row["workflow_id"] for row in payload["data"]["workflows"]] == ["wf-1"]
    assert payload["data"]["workflows"][0]["state"] == "Running"
    assert client.summaries_calls == [True]


def test_list_ndjson(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _use_client(monkeypatch, _FakeClient(workflows=["wf-1", "wf-2"]))
    assert (
        main(["inspect", "workflows", "--ndjson", "--service-url", "http://x"]) == 0
    )
    rows = [
        json.loads(line) for line in capsys.readouterr().out.splitlines() if line
    ]
    assert [row["workflow_id"] for row in rows] == ["wf-1", "wf-2"]


def test_cancel_requires_yes_then_requests_cancel(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient()
    _use_client(monkeypatch, client)
    assert (
        main(["cancel", "wf-1", "--service-url", "http://x", "--json"]) == 6
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "confirmation_required"
    assert client.cancel_calls == []

    payload = _run_json(
        capsys,
        ["cancel", "wf-1", "--yes", "--service-url", "http://x", "--json"],
    )
    assert payload["data"] == {"workflow_id": "wf-1", "requested": True}
    assert client.cancel_calls == ["wf-1"]


def test_signal_text_and_base64_payload(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient()
    _use_client(monkeypatch, client)
    payload = _run_json(
        capsys,
        [
            "signal",
            "wf-1",
            "gate",
            "--payload",
            "ok",
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert payload["data"]["delivered"] is True
    assert client.signal_calls == [("wf-1", "gate", b"ok")]

    _run_json(
        capsys,
        [
            "signal",
            "wf-1",
            "gate",
            "--payload",
            "base64:b2s=",
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert client.signal_calls[-1] == ("wf-1", "gate", b"ok")


def test_signal_payload_file(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    payload_file = tmp_path / "payload.bin"
    payload_file.write_bytes(b"\x00\x01")
    client = _FakeClient()
    _use_client(monkeypatch, client)
    _run_json(
        capsys,
        [
            "signal",
            "wf-1",
            "gate",
            "--payload-file",
            str(payload_file),
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert client.signal_calls == [("wf-1", "gate", b"\x00\x01")]


def test_signal_invalid_base64_is_usage_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient()
    _use_client(monkeypatch, client)
    assert (
        main(
            [
                "signal",
                "wf-1",
                "gate",
                "--payload",
                "base64:!!!",
                "--service-url",
                "http://x",
                "--json",
            ]
        )
        == 2
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "invalid_payload"
    assert client.signal_calls == []


def test_drain_requires_yes_and_supports_resume(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient()
    _use_client(monkeypatch, client)
    assert main(["drain", "--service-url", "http://x", "--json"]) == 6
    assert client.draining_calls == []
    capsys.readouterr()  # 丢弃上面确认错误的输出，避免与成功响应混读

    payload = _run_json(
        capsys, ["drain", "--yes", "--service-url", "http://x", "--json"]
    )
    assert payload["data"] == {"node_id": "node-a", "draining": True}
    assert client.draining_calls == [True]

    payload = _run_json(
        capsys,
        ["drain", "--resume", "--yes", "--service-url", "http://x", "--json"],
    )
    assert payload["data"] == {"node_id": "node-a", "draining": False}
    assert client.draining_calls == [True, False]


def test_submit_positional_args_and_options(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient(
        definitions=[_definition("flow-a", 1)], submit_returns="wf-9"
    )
    _use_client(monkeypatch, client)
    payload = _run_json(
        capsys,
        [
            "submit",
            "flow-a@1",
            "--args",
            '[7, "x"]',
            "--timeout-ms",
            "1500",
            "--failure-strategy",
            "continue",
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert payload["kind"] == "actant.submit"
    assert payload["data"]["workflow_id"] == "wf-9"
    assert payload["data"]["definition"] == {
        "name": "flow-a",
        "version": 1,
        "hash": "abc123",
    }
    ref, args, kwargs = client.submit_calls[0]
    assert (ref.name, ref.version) == ("flow-a", 1)
    assert args == (7, "x")
    assert kwargs == {"timeout_ms": 1500, "failure_strategy": "continue"}


def test_submit_object_args(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient(definitions=[_definition("flow-a", 1)])
    _use_client(monkeypatch, client)
    _run_json(
        capsys,
        [
            "submit",
            "flow-a",
            "--args",
            '{"step": 1}',
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert client.submit_calls[0][1] == ()
    assert client.submit_calls[0][2] == {"step": 1}


def test_submit_args_file(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    args_file = tmp_path / "args.json"
    args_file.write_text("[1, 2]", encoding="utf-8")
    client = _FakeClient(definitions=[_definition("flow-a", 1)])
    _use_client(monkeypatch, client)
    _run_json(
        capsys,
        [
            "submit",
            "flow-a",
            "--args-file",
            str(args_file),
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert client.submit_calls[0][1] == (1, 2)


def test_submit_ambiguous_definition(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient(
        definitions=[_definition("flow-a", 1), _definition("flow-a", 2)]
    )
    _use_client(monkeypatch, client)
    assert (
        main(["submit", "flow-a", "--service-url", "http://x", "--json"]) == 2
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "definition_ambiguous"
    assert client.submit_calls == []


def test_submit_definition_not_found(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient()
    _use_client(monkeypatch, client)
    assert (
        main(["submit", "missing", "--service-url", "http://x", "--json"]) == 3
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "definition_not_found"


def test_submit_invalid_json_arguments(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient(definitions=[_definition("flow-a", 1)])
    _use_client(monkeypatch, client)
    assert (
        main(
            [
                "submit",
                "flow-a",
                "--args",
                "not-json",
                "--service-url",
                "http://x",
                "--json",
            ]
        )
        == 2
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "invalid_arguments"
    assert client.submit_calls == []


def test_resubmit_delegates_and_reports_definition(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient(
        events=[{"kind": "submitted"}],
        definitions=[_definition("flow-a", 1)],
        submit_returns="wf-2",
    )
    _use_client(monkeypatch, client)
    payload = _run_json(
        capsys, ["resubmit", "wf-1", "--service-url", "http://x", "--json"]
    )
    assert payload["kind"] == "actant.resubmit"
    assert payload["data"]["workflow_id"] == "wf-2"
    assert payload["data"]["resubmitted_from"] == "wf-1"
    assert payload["data"]["definition"] == {
        "name": "flow-a",
        "version": 1,
        "hash": "abc123",
    }
    assert client.resubmit_calls == ["wf-1"]


def test_resubmit_without_invocation(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient(events=[{"kind": "started"}])
    _use_client(monkeypatch, client)
    assert (
        main(["resubmit", "wf-1", "--service-url", "http://x", "--json"]) == 3
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "invocation_not_found"


def test_result_json_encodes_bytes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _use_client(monkeypatch, _FakeClient(result_value=b"abc"))
    payload = _run_json(
        capsys, ["inspect", "result", "wf-1", "--service-url", "http://x", "--json"]
    )
    assert payload["kind"] == "actant.result"
    assert payload["data"]["workflow_id"] == "wf-1"
    assert payload["data"]["result"] == {"$bytes": "YWJj"}


def test_result_text_previews_bytes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _use_client(monkeypatch, _FakeClient(result_value=b"abc"))
    assert main(["inspect", "result", "wf-1", "--service-url", "http://x"]) == 0
    assert "3 bytes" in capsys.readouterr().out


def test_definitions_json(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _FakeClient(
        definitions=[_definition("flow-a", 1), _definition("flow-b", 2)]
    )
    _use_client(monkeypatch, client)
    payload = _run_json(
        capsys,
        ["inspect", "definitions", "--limit", "1", "--service-url", "http://x", "--json"],
    )
    assert payload["kind"] == "actant.definitions"
    assert payload["data"]["count"] == 1
    assert payload["data"]["truncated"] is True
    assert payload["data"]["definitions"][0] == {
        "name": "flow-a",
        "version": 1,
        "hash": "abc123",
    }


def test_wait_points_active_only(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    events = [
        {"seq": 1, "kind": "wait_point_registered", "wait_key": "gate"},
        {"seq": 2, "kind": "wait_point_registered", "wait_key": "tick"},
        {"seq": 3, "kind": "signal_received", "wait_key": "tick"},
    ]
    _use_client(monkeypatch, _FakeClient(events=events))
    payload = _run_json(
        capsys,
        [
            "inspect",
            "wait-points",
            "wf-1",
            "--active-only",
            "--service-url",
            "http://x",
            "--json",
        ],
    )
    assert payload["kind"] == "actant.wait-points"
    assert payload["data"]["wait_points"] == [{"key": "gate", "active": True}]


def test_service_url_missing_is_usage_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ACTANT_SERVICE_URL", raising=False)
    assert main(["health", "--json"]) == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "service_url_missing"


def test_service_unreachable_maps_to_exit_4(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from actant.exceptions import NetworkError

    def _boom(args: Any) -> Any:
        raise NetworkError("connection refused")

    monkeypatch.setattr("actant.cli._open_service_client", _boom)
    assert main(["health", "--service-url", "http://x", "--json"]) == 4
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "service_unreachable"


def test_service_timeout_maps_to_exit_5(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def _boom(args: Any) -> Any:
        raise TimeoutError("request timed out")

    monkeypatch.setattr("actant.cli._open_service_client", _boom)
    assert main(["health", "--service-url", "http://x", "--json"]) == 5
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "timeout"


def test_doctor_json_without_service(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ACTANT_SERVICE_URL", raising=False)
    monkeypatch.delenv("ACTANT_PAYLOAD_KEY", raising=False)
    assert main(["doctor", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["ok"] is True
    names = {check["name"] for check in payload["data"]["checks"]}
    assert {
        "python",
        "actant",
        "platform",
        "temp_dir",
        "data_dir",
        "identity",
        "config",
        "payload_key",
        "service_auth",
        "service",
    } <= names


def test_doctor_invalid_config_fails(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.delenv("ACTANT_SERVICE_URL", raising=False)
    config_path = tmp_path / "bad.json"
    config_path.write_text(json.dumps({"network": {"nope": 1}}), encoding="utf-8")
    assert main(["doctor", "--config", str(config_path), "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    config_check = next(
        check for check in payload["data"]["checks"] if check["name"] == "config"
    )
    assert config_check["status"] == "fail"


def test_bundle_writes_file_and_emits_summary(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    _use_client(monkeypatch, _FakeClient())
    output = tmp_path / "bundle.json"
    assert (
        main(
            [
                "bundle",
                "--output",
                str(output),
                "--service-url",
                "http://x",
                "--json",
            ]
        )
        == 0
    )
    summary = json.loads(capsys.readouterr().out)
    assert summary["kind"] == "actant.bundle"
    assert summary["data"]["bytes"] > 0
    assert summary["data"]["workflows"] == 1
    bundle = json.loads(output.read_text(encoding="utf-8"))
    assert bundle["schema_version"] == 1
    assert bundle["workflows"][0]["workflow_id"] == "wf-1"


def test_bundle_stdout_and_since_filter(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _use_client(monkeypatch, _FakeClient())
    assert (
        main(
            [
                "bundle",
                "--output",
                "-",
                "--since",
                "1h",
                "--service-url",
                "http://x",
            ]
        )
        == 0
    )
    bundle = json.loads(capsys.readouterr().out)
    tail = bundle["workflows"][0]["journal_tail"]
    assert [event["seq"] for event in tail] == [1]


def test_bundle_stdout_rejects_json(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _use_client(monkeypatch, _FakeClient())
    assert (
        main(
            [
                "bundle",
                "--output",
                "-",
                "--service-url",
                "http://x",
                "--json",
            ]
        )
        == 2
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "invalid_output"


def test_backup_verify_missing_path(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    missing = tmp_path / "no-backup"
    assert main(["backup", "verify", str(missing), "--json"]) == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "backup_not_found"


def test_tui_parser_registration() -> None:
    args = _build_parser().parse_args(
        ["tui", "--service-url", "http://x", "--refresh-s", "5", "--archived"]
    )
    assert args.func.__name__ == "cmd_tui"
    assert args.refresh_s == 5
    assert args.archived is True


def test_backup_restore_requires_yes(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    backup = tmp_path / "backup"
    backup.mkdir()
    target = tmp_path / "target"
    assert (
        main(
            [
                "backup",
                "restore",
                str(backup),
                "--data-dir",
                str(target),
                "--json",
            ]
        )
        == 6
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "confirmation_required"
    assert not target.exists()
