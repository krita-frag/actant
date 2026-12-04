"""扩展契约断言的自测：真实 provider / placement policy 通过，坏实现必须红。"""

from __future__ import annotations

from typing import Any

import pytest
from act_ext_testkit.extension import (
    assert_definition_provider_contract,
    assert_placement_policy_contract,
)

from actant.ext import NodeView, PlacementContext, PlacementDecision
from actant.workflow import FlowDefinition, FlowRegistry


class _BrokenProvider:
    def names(self) -> list[str]:
        return ["ghost"]

    def get(self, name: str) -> Any:
        return None


def test_definition_provider_contract() -> None:
    registry = FlowRegistry()
    registry.register(FlowDefinition(name="contract-flow", func=lambda: None))
    assert_definition_provider_contract(registry)

    with pytest.raises(AssertionError):
        assert_definition_provider_contract(_BrokenProvider())


def test_placement_policy_contract() -> None:
    ctx = PlacementContext(
        local_role="both",
        local_draining=False,
        local_available_slots=1,
        heartbeat_ttl_ms=1000,
    )
    nodes = [NodeView(node_id="n1"), NodeView(node_id="n2")]

    def choose_first(_ctx: Any, candidates: list[NodeView]) -> PlacementDecision | None:
        return PlacementDecision.remote(candidates[0].node_id) if candidates else None

    def choose_missing(_ctx: Any, candidates: list[NodeView]) -> PlacementDecision | None:
        return PlacementDecision.remote("missing") if candidates else None

    assert_placement_policy_contract(lambda _ctx, _nodes: None, ctx, nodes)
    assert_placement_policy_contract(choose_first, ctx, nodes)
    with pytest.raises(AssertionError):
        assert_placement_policy_contract(choose_missing, ctx, nodes)
