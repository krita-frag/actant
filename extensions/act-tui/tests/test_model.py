"""model.py 纯投影单测：字段容忍、未知 kind、状态映射与锚定。"""

from __future__ import annotations

import time
from typing import Any

import pytest
from act_ext_tui.model import (
    JournalLine,
    NodeRow,
    TaskRow,
    WorkflowRow,
    cluster_node_rows,
    compute_anchor_index,
    decode_signal_payload,
    discover_wait_points,
    error_headline,
    format_duration,
    payload_preview,
    progress_text,
    state_glyph,
    state_label,
    state_severity,
    state_style,
    state_type,
    timeline_positions,
)

pytestmark = pytest.mark.unit


class TestStateProjection:
    def test_phase_strings_normalize(self) -> None:
        assert state_type("Completed") == "completed"
        assert state_type("  Failed ") == "failed"
        assert state_type(None) == "unknown"
        assert state_type("") == "unknown"

    def test_unknown_state_degrades_without_raising(self) -> None:
        # kind/phase 是开放集合：未知值原样降级，绝不抛错。
        assert state_label("HyperNapped") == "Hypernapped"
        assert state_glyph("quantum") == "?"
        assert state_style("quantum") == "magenta"
        assert state_severity("quantum") == state_severity("anything-unknown")

    def test_severity_orders_problems_first(self) -> None:
        order = ["failed", "cancelled", "running", "pending", "completed"]
        severities = [state_severity(s) for s in order]
        assert severities == sorted(severities)
        assert state_severity("failed") < state_severity("running")


class TestFormatting:
    def test_duration(self) -> None:
        assert format_duration(None, 5) == "—"
        assert format_duration(0, None) == "—"
        assert format_duration(0, 0) == "00:00:00"
        assert format_duration(0, 3_723 * 1_000_000_000) == "01:02:03"
        assert format_duration(100, 50) == "—"  # 逆向区间防御

    def test_error_headline_folds_and_truncates(self) -> None:
        assert error_headline(None) == ""
        assert error_headline("a\nbb\r\n c") == "a bb c"
        assert len(error_headline("x" * 100, width=10)) == 10
        assert error_headline("x" * 100, width=10).endswith("…")

    def test_payload_preview(self) -> None:
        assert payload_preview(None) == ""
        assert payload_preview(b"") == "0B"
        assert payload_preview(b"\x01\x02") == "2B 0102"
        assert payload_preview("中文").startswith("str ")

    def test_progress_text(self) -> None:
        assert progress_text(3, 7) == "3/7"
        assert progress_text(None, 7) == "?/7"
        assert progress_text(3, None) == "3/?"
        assert progress_text("x", True) == "?/?"  # bool 不是计数


class TestSignalPayload:
    def test_plain_and_empty(self) -> None:
        assert decode_signal_payload("") == b""
        assert decode_signal_payload("ok") == b"ok"
        assert decode_signal_payload("中文") == "中文".encode()

    def test_base64_prefix(self) -> None:
        assert decode_signal_payload("base64:YQ==") == b"a"
        assert decode_signal_payload("base64:") == b""

    def test_invalid_base64_raises(self) -> None:
        import pytest

        with pytest.raises(ValueError):
            decode_signal_payload("base64:!!!not-base64!!!")


class TestTimelinePositions:
    def _line(self, seq: int, ts: int) -> JournalLine:
        return JournalLine(seq=seq, ts_ns=ts, kind="submitted")

    def test_empty_and_single(self) -> None:
        assert timeline_positions([], 80) == []
        rows = timeline_positions([self._line(1, 1_000)], 80)
        assert rows == [("".join(["#1", "  ", "★", "  ", "submitted"]), 0)]

    def test_proportional_columns_and_clamp(self) -> None:
        lines = [self._line(1, 0), self._line(2, 500), self._line(3, 1_000)]
        rows = timeline_positions(lines, 101)
        assert [column for _, column in rows] == [0, 50, 100]
        # 越界时间（now 之后）clamp 到界内
        rows = timeline_positions(lines, 101, now_ns=1_000)
        assert rows[-1][1] == 100

    def test_now_extends_active_span(self) -> None:
        lines = [self._line(1, 0), self._line(2, 1_000)]
        rows = timeline_positions(lines, 201, now_ns=2_000)
        assert rows[0][1] == 0
        assert rows[1][1] == 100  # 中点事件按比例落位


class TestJournalLine:
    def test_full_event_projection(self) -> None:
        line = JournalLine.from_event(
            {
                "seq": 7,
                "timestamp_ns": 1_000,
                "kind": "task_completed",
                "task_id": "t3",
                "wait_key": None,
                "error": None,
                "payload": b"\xde\xad",
                "condition": None,
            }
        )
        assert line.known_kind
        assert line.payload_size == 2
        assert "task=t3" in line.render() and "bytes=2" in line.render()

    def test_unknown_kind_and_missing_fields_tolerated(self) -> None:
        # 协议契约：消费方须容忍未知 kind 与缺失字段。
        line = JournalLine.from_event({"kind": "warp_engaged"})
        assert not line.known_kind
        assert line.style == "dim"
        assert "warp_engaged" in line.render()
        assert line.payload_size == -1

    def test_missing_kind_renders_undecoded(self) -> None:
        line = JournalLine.from_event({})
        assert line.kind == "<undecoded>"
        assert not line.known_kind

    def test_error_and_wait_key_rendered(self) -> None:
        line = JournalLine.from_event(
            {"kind": "task_failed", "task_id": "t1", "error": "boom\nbang"}
        )
        text = line.render()
        assert "err=boom bang" in text and "task=t1" in text


class TestWaitPointDiscovery:
    def test_registered_then_signaled_is_resolved(self) -> None:
        events = [
            {"seq": 1, "kind": "wait_point_registered", "wait_key": "gate"},
            {"seq": 2, "kind": "signal_received", "wait_key": "gate"},
        ]
        found = discover_wait_points(events)
        assert found == [{"key": "gate", "active": ""}]

    def test_registered_only_is_active(self) -> None:
        events = [
            {"seq": 1, "kind": "submitted", "wait_key": None},
            {"seq": 2, "kind": "wait_point_registered", "wait_key": "approval"},
            {"seq": 3, "kind": "task_completed", "task_id": "t1"},
        ]
        found = discover_wait_points(events)
        assert found == [{"key": "approval", "active": "1"}]

    def test_re_register_after_signal_reactivates(self) -> None:
        events = [
            {"seq": 1, "kind": "wait_point_registered", "wait_key": "tick"},
            {"seq": 2, "kind": "signal_received", "wait_key": "tick"},
            {"seq": 3, "kind": "wait_point_registered", "wait_key": "tick"},
        ]
        assert discover_wait_points(events) == [{"key": "tick", "active": "1"}]

    def test_order_and_noise_tolerance(self) -> None:
        events = [
            {"seq": 1, "kind": "wait_point_registered", "wait_key": "b"},
            {"seq": 2, "kind": "wait_point_registered", "wait_key": "a"},
            {"seq": 3, "kind": "timer_fired"},  # 无 wait_key，忽略
            {"seq": 4, "kind": "signal_received", "wait_key": "b"},
        ]
        found = discover_wait_points(events)
        assert [item["key"] for item in found] == ["b", "a"]
        assert found[0]["active"] == "" and found[1]["active"] == "1"


class TestTaskRow:
    def test_retrying_and_crashed_substates(self) -> None:
        retrying = TaskRow.from_task("t1", {"state": "Running", "retry_count": 2})
        assert retrying.state == "Retrying"
        crashed = TaskRow.from_task("t2", {"state": "Failed", "error": "[actant:worker] dead"})
        assert crashed.state == "Crashed"
        failed = TaskRow.from_task("t3", {"state": "Failed", "error": "ValueError"})
        assert failed.state == "Failed"

    def test_missing_fields_tolerated(self) -> None:
        row = TaskRow.from_task("t9", {})
        # 缺 state 不臆造子态，诚实降级为 Unknown。
        assert row.state == "Unknown" and row.attempt == 0


class TestNodeRow:
    def test_self_node_projection_and_detail_rows(self) -> None:
        node = {
            "node_id": "n1",
            "peer_id": "p1",
            "name": "n1",
            "role": "both",
            "worker_state": "healthy",
            "ready": True,
            "draining": False,
            "peer_count": 2,
            "max_concurrent_tasks": 8,
            "tasks": [
                {
                    "task_id": "t1",
                    "workflow_id": "w1",
                    "state": "running",
                    "name": "Running",
                    "attempt": 1,
                }
            ],
            "listen_addresses": {
                "endpoint_id": "ep",
                "relay_url": None,
                "direct_addrs": ["1.2.3.4:1"],
            },
            "store": {"entries": 3, "used_bytes": 1024, "map_size": 2048},
        }
        row = NodeRow.from_node(node, is_self=True)
        assert row.state == "Ready" and row.capacity == "8"
        assert row.tasks == "1"
        assert row.heartbeat == "self" and row.glyph == "●"
        assert row.style == "green"

        rows = dict(cluster_node_rows(node, is_self=True))
        assert rows["peer_id"] == "p1" and rows["peer_count"] == "2"
        assert rows["capacity"] == "8"
        assert "entries=3" in rows["store"]
        assert rows["endpoint_id"] == "ep"
        assert rows["direct_addrs"] == "1.2.3.4:1"
        assert rows["relay_url"] == "—"

    def test_peer_projection_and_draining_state(self) -> None:
        peer = {
            "node_id": "n2",
            "role": "worker",
            "available_slots": 3,
            "max_slots": 5,
            "draining": False,
            "last_heartbeat_ms": int(time.time() * 1000) - 1500,
            "labels": {"os": "linux"},
            "platform": {
                "os": "linux",
                "arch": "arm64",
                "actant_version": "0.5.0",
                "host_runtime": "docker",
            },
            "available_quotas": {"gpu": 1},
        }
        row = NodeRow.from_node(peer, is_self=False)
        assert row.state == "Ready" and row.capacity == "3/5"
        assert row.tasks == "—"
        assert row.heartbeat.endswith("s")
        assert row.labels == "os=linux" and row.quotas == "gpu=1"
        assert row.platform == "linux/arm64 · 0.5.0 · docker"
        assert row.glyph == "○" and row.style == "cyan"

        peer_rows = dict(
            cluster_node_rows({**peer, "endpoint": "addr-1"}, is_self=False)
        )
        assert peer_rows["endpoint"] == "addr-1"
        assert peer_rows["capacity"] == "3/5"

        drained = NodeRow.from_node({**peer, "draining": True}, is_self=False)
        assert drained.state == "Draining"
        assert drained.glyph == "⊘" and drained.style == "yellow"

    def test_missing_fields_degrade_without_raising(self) -> None:
        row = NodeRow.from_node({}, is_self=False)
        assert row.node_id == "—" and row.state == "Ready"
        assert row.capacity == "?/?" and row.heartbeat == "—"
        assert row.labels == "—" and row.platform == "—"
        assert row.tasks == "—"
        assert len(row.cells()) == 10


class TestAnchor:
    def test_keeps_selected_id_position(self) -> None:
        assert compute_anchor_index(["a", "b", "c"], ["x", "b", "y"], "b") == 1

    def test_falls_back_to_row_index_when_id_gone(self) -> None:
        assert compute_anchor_index(["a", "b", "c"], ["x", "y"], "b") == 1
        assert compute_anchor_index(["a", "b", "c"], ["x"], "c") == 0

    def test_empty_and_none(self) -> None:
        assert compute_anchor_index([], ["a"], None) == 0
        assert compute_anchor_index(["a"], [], "a") == 0


class TestWorkflowRowCells:
    def test_cells_order_and_terminal_duration(self) -> None:
        row = WorkflowRow(
            id="wf_1",
            state="failed",
            flow_name="train",
            succeeded=2,
            total=5,
            submitted_ns=0,
            last_ns=65 * 10**9,
            error="timeout",
            terminal=True,
        )
        cells = row.cells()
        assert cells[0] == "✗" and cells[3] == "Failed"
        assert cells[4] == "2/5" and cells[5] == "00:01:05"
        assert cells[6] == "timeout"

    def test_active_row_duration_uses_epoch_clock(self) -> None:
        # 回归：duration 的"现在"必须用 epoch 口径与 submitted_ns 相减，
        # 误用单调时钟会使区间恒为负、时长永远显示 "—"。
        row = WorkflowRow(id="wf_live", state="running", submitted_ns=0, terminal=False)
        cells = row.cells()
        assert cells[5] != "—"
        assert cells[5].count(":") == 2  # HH:MM:SS 形态（小时数可为多位）

    def test_unknown_state_row(self) -> None:
        row = WorkflowRow(id="wf_2", fetch_error="connect refused")
        cells = row.cells()
        assert cells[3] == "Unknown" and cells[6] == "connect refused"


class TestPendingReason:
    """详情页 ``why`` 列的投影：延后原因优先，其次上游依赖。"""

    def test_projection(self) -> None:
        from act_ext_tui.screens.detail import _pending_reason

        assert _pending_reason(None) == "—"
        assert (
            _pending_reason({"reason": "needs gpu=1, 0 available", "waited_ms": 1200})
            == "needs gpu=1, 0 available (1200ms)"
        )
        assert (
            _pending_reason({"waiting_on": [{"task_id": "a"}, {"task_id": "b"}]})
            == "waiting on a, b"
        )
        assert _pending_reason({"waiting_on": []}) == "—"


class TestClusterDelta:
    """nodes 屏的本地快照/签名/差分：纯协议客户端不依赖核心进程内视图。"""

    def _peer(self, node_id: str, **overrides: Any) -> dict[str, Any]:
        base: dict[str, Any] = {
            "node_id": node_id,
            "available_slots": 2,
            "max_slots": 4,
            "draining": False,
            "role": "orchestrator",
            "endpoint": f"addr-{node_id}",
            "labels": {"zone": "a"},
            "available_quotas": {"gpu": 1},
        }
        base.update(overrides)
        return base

    def test_delta_counts_joined_left_changed(self) -> None:
        from act_ext_tui.screens.nodes import _cluster_delta, _cluster_snapshot

        old = _cluster_snapshot([self._peer("a"), self._peer("b")])
        new = _cluster_snapshot(
            [
                self._peer("a", available_slots=1),  # changed
                self._peer("c"),  # joined
            ]
        )
        joined, left, changed = _cluster_delta(new, old)
        assert (joined, left, changed) == (1, 1, 1)

    def test_signature_field_set_matches_route_visibility(self) -> None:
        """签名只比较影响路由/展示的字段：改 labels/quotas/draining/role/
        endpoint/容量算 changed；改 last_heartbeat_ms 不算。"""
        from act_ext_tui.screens.nodes import _node_signature

        base = self._peer("a")
        sig0 = _node_signature(base)
        assert _node_signature(self._peer("a", last_heartbeat_ms=12345)) == sig0
        for field, value in (
            ("available_slots", 3),
            ("max_slots", 8),
            ("draining", True),
            ("role", "worker"),
            ("endpoint", "addr-x"),
            ("labels", {"zone": "b"}),
            ("available_quotas", {"gpu": 9}),
        ):
            assert _node_signature(self._peer("a", **{field: value})) != sig0, field

    def test_snapshot_ignores_malformed_entries(self) -> None:
        from act_ext_tui.screens.nodes import _cluster_snapshot

        view = _cluster_snapshot([self._peer("a"), "not-a-dict", 42])
        assert set(view) == {"a"}
