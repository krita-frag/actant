"""扩展作者可复用的契约断言（纯 Python，不依赖具体运行时）。

这些断言只检查**结构契约**，不预设业务策略：第三方实现
``DefinitionProvider`` / ``PlacementPolicy`` 时可直接调用，把「名字与 get
一致」「决策形状合法」变成测试。语义正确性（选哪个节点、路由是否最优）仍由
实现方自己的测试覆盖。
"""

from __future__ import annotations

from typing import Any

__all__ = [
    "assert_definition_provider_contract",
    "assert_placement_policy_contract",
]

_ALLOWED_DECISION_KINDS = frozenset({"auto", "local", "remote", "defer"})


def assert_definition_provider_contract(provider: Any) -> None:
    """``DefinitionProvider`` 契约：``names`` 有序唯一，``get`` 与名字自洽。"""
    names = list(provider.names())
    assert names == sorted(set(names)), "provider.names() must be sorted and unique"
    for name in names:
        definition = provider.get(name)
        assert definition is not None, f"provider.names() listed {name!r} but get() returned None"
        assert getattr(definition, "name", None) == name, (
            f"provider.get({name!r}) returned a definition named "
            f"{getattr(definition, 'name', None)!r}"
        )
        assert provider.get(name) is definition, "provider.get() must be stable for the same name"
    assert provider.get("__contract_missing__") is None, (
        "provider.get() must return None for an unknown name"
    )


def assert_placement_policy_contract(
    policy: Any,
    ctx: Any,
    nodes: list[Any],
) -> None:
    """``PlacementPolicy`` 契约：返回 ``None`` 或形状合法的决策。

    - ``remote`` 必须指向候选集合中的 ``node_id``；
    - ``kind`` 只能是 ``auto`` / ``local`` / ``remote`` / ``defer``；
    - 空候选与有候选各调用一次，确保实现不因空集合崩溃。
    """
    _check_decision(policy(ctx, list(nodes)), nodes)
    _check_decision(policy(ctx, []), [])


def _check_decision(decision: Any, nodes: list[Any]) -> None:
    if decision is None:
        return
    kind = getattr(decision, "kind", None)
    assert kind in _ALLOWED_DECISION_KINDS, f"unknown placement decision kind {kind!r}"
    if kind == "remote":
        node_id = getattr(decision, "node_id", None)
        candidates = {getattr(node, "node_id", None) for node in nodes}
        assert node_id in candidates, (
            f"remote decision targets {node_id!r}, which is not in the candidate set"
        )
