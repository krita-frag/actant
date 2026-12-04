"""Runtime 配置的唯一装配入口。

所有 Python 侧配置路径（``Runtime`` 便捷参数、``Runtime.production``、CLI、
``actant.ext.runtime_config``）都在这里构造 ``_ActantConfig``，避免默认值、
生产约束与字段映射在多处漂移。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from actant._internal.pool import Pool
from actant.actant import (
    _ActantConfig,
    _core_enums,
    _FailoverConfig,
    _GossipConfig,
    _NetworkConfig,
    _StoreConfig,
)
from actant.exceptions import ConfigError

_ENUMS = _core_enums()

#: 核心认可的角色 / 发现模式 / 调度器名称；CLI 参数 choices 与配置校验共用。
NODE_ROLES: tuple[str, ...] = tuple(_ENUMS["node_roles"])
DISCOVERY_MODES: tuple[str, ...] = tuple(_ENUMS["discovery_modes"])
SCHEDULER_KINDS: tuple[str, ...] = tuple(_ENUMS["scheduler_kinds"])

DEFAULT_NODE_ROLE = NODE_ROLES[0]

_VALID_ROLES = frozenset(NODE_ROLES)
_VALID_SCHEDULERS = frozenset(SCHEDULER_KINDS)


def validate_role(role: str) -> str:
    """校验节点角色名，返回原值。"""
    if role not in _VALID_ROLES:
        raise ValueError(f"unknown role {role!r}: expected one of {sorted(_VALID_ROLES)}")
    return role


def validate_scheduler(name: str) -> str:
    """校验内置调度器名，返回原值。"""
    if name not in _VALID_SCHEDULERS:
        raise ValueError(
            f"unknown scheduler {name!r}: expected one of {sorted(_VALID_SCHEDULERS)}"
        )
    return name


def validate_quotas(quotas: Mapping[str, int]) -> dict[str, int]:
    """归一化并校验命名配额容量。"""
    copied = {str(key): int(value) for key, value in quotas.items()}
    if any(value < 0 for value in copied.values()):
        raise ValueError("quota values must be non-negative")
    return copied


def _normalize_pool_tuples(
    pools: Sequence[Pool | tuple[str, int, Sequence[str], Mapping[str, str]]] | None,
) -> list[tuple[str, int, list[str], dict[str, str]]] | None:
    """把池声明归一化为 PyO3 边界接受的元组列表。

    接受 ``Pool`` 或同形的四元组；名字/容量在这里做基本校验，池集合的
    唯一性与 ``default`` 约束由 Rust ``build`` 统一判定。
    """
    if pools is None:
        return None
    normalized: list[tuple[str, int, list[str], dict[str, str]]] = []
    for entry in pools:
        name: Any
        workers: Any
        launcher: Any
        env: Any
        if isinstance(entry, Pool):
            name, workers, launcher, env = (
                entry.name,
                entry.workers,
                list(entry.launcher),
                dict(entry.env),
            )
        else:
            name, workers, launcher, env = entry
        if not str(name).strip():
            raise ValueError("worker pool name must not be empty")
        if int(workers) < 1:
            raise ValueError(f"worker pool {name!r} must have at least one worker")
        normalized.append(
            (
                str(name),
                int(workers),
                [str(part) for part in launcher],
                {str(key): str(value) for key, value in env.items()},
            )
        )
    return normalized


def validate_production_safety(
    payload_signing_key: str,
    *,
    allowed_peer_ids: Any,
    require_signed_records: bool,
) -> None:
    """生产安全硬约束的唯一校验实现。

    - ``payload_signing_key`` 非空：空密钥会静默禁用 payload 完整性保护；
    - ``allowed_peer_ids`` 非空：空 allowlist = 任意 iroh 节点都能加入集群
      gossip 视图，开放成员身份不属于生产语义；
    - ``require_signed_records`` 为真：心跳与 claim 以集群共享密钥计算 MAC，
      未持密钥的对端无法伪造记录加入集群视图。

    Raises:
        ConfigError: 任一约束不满足（配置语义错误，镜像 Rust
            ``ActantError::Config``）。
    """
    if not payload_signing_key:
        raise ConfigError(
            "production payload safety requires a non-empty payload_signing_key: "
            "payload integrity protection must be enabled in production"
        )
    if not allowed_peer_ids:
        raise ConfigError(
            "production payload safety requires a non-empty network.allowed_peer_ids — "
            "open membership is not safe for production. Pass "
            "_NetworkConfig(allowed_peer_ids=['node-a', ...], require_signed_records=True) "
            "to restrict membership to known peers; query each node's endpoint id "
            "via its peer_id."
        )
    if not require_signed_records:
        raise ConfigError(
            "production payload safety requires network.require_signed_records=True: "
            "node records must be MACed with the cluster shared secret"
        )


def build_actant_config(
    *,
    payload_signing_key: str = "",
    network: _NetworkConfig | None = None,
    failover: _FailoverConfig | None = None,
    gossip: _GossipConfig | None = None,
    store: _StoreConfig | None = None,
    max_concurrent_tasks: int | None = None,
    starvation_timeout_ms: int | None = None,
    crash_failover_max_attempts: int | None = None,
    default_task_timeout_ms: int | None = None,
    drain_timeout_secs: int | None = None,
    remote_fallback_delay_ms: int | None = None,
    scheduler: str | None = None,
    require_payload_signing: bool = False,
    role: str | None = None,
    labels: Mapping[str, str] | None = None,
    quotas: Mapping[str, int] | None = None,
    worker_pools: Sequence[
        Pool | tuple[str, int, Sequence[str], Mapping[str, str]]
    ]
    | None = None,
    production: bool = False,
) -> _ActantConfig:
    """构造 ``_ActantConfig``；``production=True`` 时套用生产硬约束。"""
    if production:
        effective_network = (
            network if network is not None else _NetworkConfig(preset="local")
        )
        # 取副本，不就地改写调用方传入的对象：同一份 _NetworkConfig 可能被
        # 多个 Runtime 共用，就地置位会永久改变其语义。
        effective_network = effective_network.with_required_signatures()
        validate_production_safety(
            payload_signing_key,
            allowed_peer_ids=effective_network.allowed_peer_ids,
            require_signed_records=effective_network.require_signed_records,
        )
        network = effective_network
        require_payload_signing = True

    if scheduler is not None:
        validate_scheduler(scheduler)
    if role is not None:
        validate_role(role)
    if quotas is not None:
        quotas = validate_quotas(quotas)
    if max_concurrent_tasks is not None and max_concurrent_tasks < 0:
        raise ValueError("max_concurrent_tasks must be non-negative")
    pools = _normalize_pool_tuples(worker_pools)
    if starvation_timeout_ms is not None and starvation_timeout_ms < 0:
        raise ValueError("starvation_timeout_ms must be non-negative")
    if crash_failover_max_attempts is not None and crash_failover_max_attempts < 0:
        raise ValueError("crash_failover_max_attempts must be non-negative")

    return _ActantConfig(
        payload_signing_key,
        network=network,
        failover=failover,
        gossip=gossip,
        store=store,
        max_concurrent_tasks=max_concurrent_tasks,
        starvation_timeout_ms=starvation_timeout_ms,
        crash_failover_max_attempts=crash_failover_max_attempts,
        default_task_timeout_ms=default_task_timeout_ms,
        drain_timeout_secs=drain_timeout_secs,
        remote_fallback_delay_ms=remote_fallback_delay_ms,
        scheduler=scheduler,
        require_payload_signing=require_payload_signing,
        node_labels=dict(labels) if labels is not None else None,
        node_quotas=dict(quotas) if quotas is not None else None,
        role=role,
        worker_pools=pools,
    )
