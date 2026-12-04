"""客户端共享辅助函数与 resubmit 语义测试。"""

from __future__ import annotations

import base64
from typing import Any

import cloudpickle
import pytest
from act_ext_service.contracts import (
    TERMINAL_STATE_TYPES,
    TERMINAL_STATES,
    decode_signal_payload,
    is_terminal,
    normalize_state,
    parse_definition_spec,
    parse_submit_args,
    progress_counts,
    workflow_view,
)
from act_ext_service.definitions import DefinitionNotFoundError, DefinitionRef
from act_ext_service.protocol import ServiceClient

from actant.exceptions import NotFoundError, SerializationError

pytestmark = pytest.mark.unit


def test_terminal_state_sets_are_consistent() -> None:
    assert frozenset({"completed", "failed", "cancelled"}) == TERMINAL_STATE_TYPES
    assert {normalize_state(item) for item in TERMINAL_STATES} == TERMINAL_STATE_TYPES


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Completed", "completed"),
        ("FAILED", "failed"),
        ("  Cancelled ", "cancelled"),
        ("", "unknown"),
        (None, "unknown"),
    ],
)
def test_normalize_state(raw: Any, expected: str) -> None:
    assert normalize_state(raw) == expected


def test_is_terminal_accepts_protocol_case() -> None:
    assert is_terminal("Completed") is True
    assert is_terminal("running") is False
    assert is_terminal(None) is False


def test_progress_counts_falls_back_to_tasks() -> None:
    summary = {
        "tasks": {
            "a": {"state": "Completed"},
            "b": {"state": "Failed"},
        }
    }
    assert progress_counts(summary) == (1, 2)


def test_workflow_view_preserves_raw_state_and_normalizes() -> None:
    view = workflow_view(
        {
            "workflow_id": "wf-1",
            "state": "Completed",
            "succeeded_count": 2,
            "total_count": 2,
            "error": None,
            "started_at_ms": 10,
        }
    )
    assert view["state"] == "Completed"
    assert view["state_type"] == "completed"
    assert view["terminal"] is True
    assert view["started_at_ms"] == 10
    assert view["error"] == ""


def test_parse_submit_args_shapes() -> None:
    assert parse_submit_args("") == ((), {})
    assert parse_submit_args("[1, 2]") == ((1, 2), {})
    assert parse_submit_args('{"step": 1}') == ((), {"step": 1})
    assert parse_submit_args('"x"') == (("x",), {})
    with pytest.raises(ValueError):
        parse_submit_args("not-json")


def test_decode_signal_payload() -> None:
    assert decode_signal_payload("") == b""
    assert decode_signal_payload("ok") == b"ok"
    assert decode_signal_payload("base64:b2s=") == b"ok"
    assert decode_signal_payload("base64:" + base64.b64encode(b"\x00\x01").decode()) == b"\x00\x01"
    with pytest.raises(ValueError):
        decode_signal_payload("base64:!!!")


def test_parse_definition_spec() -> None:
    assert parse_definition_spec("flow-a") == ("flow-a", None)
    assert parse_definition_spec("flow-a@2") == ("flow-a", 2)
    with pytest.raises(ValueError):
        parse_definition_spec("@1")
    with pytest.raises(ValueError):
        parse_definition_spec("flow-a@")
    with pytest.raises(ValueError):
        parse_definition_spec("flow-a@x")


class _FakeServiceClient(ServiceClient):
    """绕过网络：只实现 resubmit 依赖的三个方法。"""

    def __init__(
        self,
        *,
        journal: list[dict[str, Any]],
        definitions: list[DefinitionRef],
        submit_returns: str = "wf-new",
    ) -> None:
        self._journal = journal
        self._definitions = definitions
        self.submit_returns = submit_returns
        self.submit_calls: list[tuple[DefinitionRef, tuple[Any, ...], dict[str, Any]]] = []

    def journal(
        self,
        workflow_id: str,
        *,
        raw: bool = False,
        after: tuple[int, int, int] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        return self._journal

    def definitions(self) -> list[DefinitionRef]:
        return self._definitions

    def submit(self, ref: DefinitionRef, *args: Any, **kwargs: Any) -> str:
        self.submit_calls.append((ref, args, kwargs))
        return self.submit_returns


def _submitted(args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
    return {
        "kind": "submitted",
        "invocation": {
            "name": "flow-a",
            "version": 2,
            "args": cloudpickle.dumps((args, kwargs)),
        },
    }


def test_resubmit_reuses_args_and_returns_definition() -> None:
    ref = DefinitionRef(name="flow-a", version=2, hash="h" * 64)
    client = _FakeServiceClient(
        journal=[_submitted((7,), {"step": 1})],
        definitions=[ref],
    )
    new_id, resolved = client.resubmit_with_definition("wf-1")
    assert new_id == "wf-new"
    assert resolved is ref
    assert client.submit_calls == [(ref, (7,), {"step": 1})]
    assert client.resubmit("wf-1") == "wf-new"


def test_resubmit_without_invocation_raises() -> None:
    client = _FakeServiceClient(journal=[{"kind": "started"}], definitions=[])
    with pytest.raises(NotFoundError, match="invocation"):
        client.resubmit("wf-1")


def test_resubmit_unregistered_definition_raises() -> None:
    client = _FakeServiceClient(
        journal=[_submitted((), {})],
        definitions=[DefinitionRef(name="other", version=1, hash="x" * 64)],
    )
    with pytest.raises(DefinitionNotFoundError, match="flow-a"):
        client.resubmit("wf-1")


def test_resubmit_invalid_args_raises_serialization_error() -> None:
    client = _FakeServiceClient(
        journal=[{"kind": "submitted", "invocation": {"name": "flow-a", "version": 2, "args": b"junk"}}],
        definitions=[DefinitionRef(name="flow-a", version=2, hash="h" * 64)],
    )
    with pytest.raises(SerializationError, match="decode"):
        client.resubmit("wf-1")


def test_resubmit_unexpected_args_shape_raises_serialization_error() -> None:
    client = _FakeServiceClient(
        journal=[
            {
                "kind": "submitted",
                "invocation": {
                    "name": "flow-a",
                    "version": 2,
                    "args": cloudpickle.dumps("not-pair"),
                },
            }
        ],
        definitions=[DefinitionRef(name="flow-a", version=2, hash="h" * 64)],
    )
    with pytest.raises(SerializationError, match="unexpected shape"):
        client.resubmit("wf-1")
