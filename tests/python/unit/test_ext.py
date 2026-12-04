"""``actant.ext`` 通用扩展契约单元测试。"""

from __future__ import annotations

from typing import Any

import pytest

from actant.exceptions import ConfigError
from actant.ext import (
    NodeView,
    PlacementContext,
    PlacementDecision,
    Pool,
    bind_placement_policy,
    runtime_config,
)


def test_node_view_from_peer_and_candidate() -> None:
    peer = {
        "node_id": "n1",
        "labels": {"pool": "a"},
        "available_slots": 3,
        "max_slots": 8,
        # peers() 的真实形状：platform 是子对象，os / arch 从它展开。
        "platform": {"os": "linux", "arch": "aarch64"},
        "last_heartbeat_ms": 123,
        "endpoint": "abc",
        "role": "worker",
        "draining": True,
        "available_quotas": {"slot": 1},
    }
    view = NodeView.from_peer(peer)
    assert view.node_id == "n1"
    assert view.labels["pool"] == "a"
    assert view.available_slots == 3
    assert view.max_slots == 8
    assert view.os == "linux"
    assert view.arch == "aarch64"
    assert view.endpoint == "abc"
    assert view.role == "worker"
    assert view.draining is True
    assert view.available_quotas["slot"] == 1

    candidate = {
        "node_id": "n2",
        "labels": {"pool": "b"},
        "available_slots": 2,
        "max_slots": 4,
        "role": "worker",
        "draining": True,
        "endpoint_addr": "def",
        "available_quotas": {"slot": 2},
    }
    candidate_view = NodeView.from_route_candidate(candidate)
    assert candidate_view.role == "worker"
    assert candidate_view.draining is True
    assert candidate_view.endpoint == "def"
    assert candidate_view.available_quotas["slot"] == 2


def test_placement_context_from_route_context() -> None:
    ctx = PlacementContext.from_route_context(
        {
            "local_node_id": "n1",
            "local_role": "worker",
            "local_draining": False,
            "local_available_slots": 2,
            "heartbeat_ttl_ms": 5000,
            "local_labels": {"pool": "a"},
            "local_available_quotas": {"slot": 1},
        }
    )
    assert ctx.local_node_id == "n1"
    assert ctx.local_role == "worker"
    assert ctx.local_available_slots == 2
    assert ctx.local_labels["pool"] == "a"


def test_placement_decision_replies() -> None:
    assert PlacementDecision.auto().to_route_reply() is None
    assert PlacementDecision.local().to_route_reply() == "local"
    assert PlacementDecision.remote("n1").to_route_reply() == ("remote", "n1")
    assert PlacementDecision.defer("busy").to_route_reply() == ("defer", "busy")
    with pytest.raises(ValueError):
        PlacementDecision("remote")
    with pytest.raises(ValueError):
        PlacementDecision("bogus")  # type: ignore[arg-type]


def test_bind_placement_policy_translates_context_and_decision() -> None:
    seen: dict[str, Any] = {}

    def policy(ctx: PlacementContext, nodes: list[NodeView]) -> PlacementDecision:
        seen["ctx"] = ctx
        seen["nodes"] = nodes
        return PlacementDecision.remote(nodes[0].node_id)

    route = bind_placement_policy(policy)
    reply = route(
        {"local_node_id": "n1", "local_role": "worker"},
        [{"node_id": "n1", "labels": {"pool": "a"}, "available_slots": 2}],
    )
    assert reply == ("remote", "n1")
    assert seen["ctx"].local_node_id == "n1"
    assert seen["nodes"][0].labels["pool"] == "a"

    with pytest.raises(TypeError):
        bind_placement_policy(lambda ctx, nodes: "not-a-decision")({}, [{"node_id": "n1"}])
    with pytest.raises(TypeError):
        bind_placement_policy("not-callable")  # type: ignore[arg-type]


def test_runtime_config_builder_builds_network_and_role() -> None:
    config = (
        runtime_config()
        .role("worker")
        .labels({"pool": "a"})
        .quotas({"slot": 2})
        .network(preset="none", listen_ip="127.0.0.1", listen_port=41000)
        .pools(Pool.default(workers=2))
        .build()
    )
    assert config.role == "worker"
    assert config.node_labels == {"pool": "a"}
    assert config.node_quotas == {"slot": 2}
    assert config.network.preset == "none"
    assert config.network.listen_ip == "127.0.0.1"
    assert config.network.listen_port == 41000
    assert config.worker_pools == [("default", 2, [], {})]


def test_runtime_config_builder_submit_only() -> None:
    config = runtime_config().submit_only().build()
    assert config.max_concurrent_tasks == 0
    assert config.worker_pools == []
    with pytest.raises(ValueError, match="submit_only"):
        runtime_config().submit_only().pools(Pool.default()).build()


def test_runtime_config_builder_pools() -> None:
    config = (
        runtime_config()
        .pools(
            Pool.default(workers=1),
            Pool.gpu(0, workers=2, launcher=("nsjail", "-Mo", "--"), env={"CUDA": "0"}),
        )
        .build()
    )
    assert config.worker_pools == [
        ("default", 1, [], {}),
        ("gpu0", 2, ["nsjail", "-Mo", "--"], {"CUDA": "0"}),
    ]


def test_runtime_config_builder_validation() -> None:
    with pytest.raises(ValueError):
        runtime_config().role("bogus")
    with pytest.raises(ValueError):
        runtime_config().scheduler("bogus")
    with pytest.raises(ValueError):
        runtime_config().quotas({"slot": -1})
    with pytest.raises(ValueError):
        runtime_config().pools()
    with pytest.raises(ValueError):
        runtime_config().pools(Pool.default(workers=0))
    # 必须包含 default 池：普通任务在那里执行。
    with pytest.raises(ValueError):
        runtime_config().pools(Pool.cpu("batch"))
    with pytest.raises(ValueError):
        runtime_config().pools(Pool.default(), Pool.default())
    with pytest.raises(ValueError):
        runtime_config().starvation_timeout(-1).build()
    with pytest.raises(ValueError):
        runtime_config().crash_failover(-1).build()
    # 开启生产约束（required=True）后与 Runtime.production() 共用同一份
    # 生产安全硬约束：signing key / allowlist / 节点记录签名逐一校验。
    with pytest.raises(ConfigError, match="payload_signing_key"):
        runtime_config().signing("", required=True).build()
    with pytest.raises(ConfigError, match="allowed_peer_ids"):
        runtime_config().signing("secret", required=True).build()
    # 生产约束下与 Runtime.production() 同口径：网络配置会被自动升级为
    # require_signed_records=True，不要求调用方重复声明。
    config = (
        runtime_config()
        .signing("secret", required=True)
        .network(allowed_peer_ids=["node-a"])
        .build()
    )
    assert config.payload_signing_key == "secret"
    assert config.network.allowed_peer_ids == ["node-a"]
    assert config.network.require_signed_records is True


def test_node_view_supports_copy_and_pickle() -> None:
    """`__getattr__` 的标签回落不得吞掉 dunder：视图要能复制与序列化。

    回归：回落对任意名字返回 ``""``，``copy.copy`` / ``deepcopy`` / ``pickle``
    探测钩子时拿到字符串而不是 ``AttributeError``，分别以 RecursionError /
    TypeError 崩掉。
    """
    import copy
    import pickle

    view = NodeView(node_id="n1", labels={"gpu": "a100"}, available_slots=1, max_slots=2)
    assert copy.copy(view).gpu == "a100"
    assert copy.deepcopy(view).labels["gpu"] == "a100"
    assert pickle.loads(pickle.dumps(view)).node_id == "n1"
    # 标签回落仍然生效；但拼错的内置属性名照旧回落到标签（缺失读作空串）。
    assert view.gpu == "a100"
    assert view.typo == ""
    assert not hasattr(view, "__no_such_hook__")
