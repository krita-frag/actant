"""公共 Runtime 配置构建器。

只覆盖常用字段，避免扩展作者直接依赖下划线配置类；高级字段仍可直接使用
``_ActantConfig``。所有字段与校验最终汇聚到
``actant._internal.config.build_actant_config``，本模块只做链式收集。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from actant._internal.config import (
    build_actant_config,
    validate_quotas,
    validate_role,
    validate_scheduler,
)
from actant._internal.pool import Pool, validate_pools
from actant.actant import _ActantConfig, _FailoverConfig, _NetworkConfig, _StoreConfig


class RuntimeConfigBuilder:
    """流式构建 ``_ActantConfig``。"""

    def __init__(self) -> None:
        self._payload_signing_key = ""
        self._require_payload_signing = False
        self._production = False
        self._role: str | None = None
        self._labels: dict[str, str] | None = None
        self._quotas: dict[str, int] | None = None
        self._network: dict[str, Any] | None = None
        self._failover: dict[str, Any] | None = None
        self._store: dict[str, Any] | None = None
        self._pools: tuple[Pool, ...] | None = None
        self._submit_only = False
        self._starvation_timeout_ms: int | None = None
        self._crash_failover_max_attempts: int | None = None
        self._scheduler: str | None = None

    def signing(self, key: str, *, required: bool = False) -> RuntimeConfigBuilder:
        """设置 payload 签名密钥；``required=True`` 套用生产硬约束
        （等价 ``Runtime.production()``：成员 allowlist、记录 MAC 必开）。

        只想要核心侧「密钥必须非空」这一条校验时，用
        :meth:`require_payload_signing`。
        """
        self._payload_signing_key = str(key)
        if required:
            self._require_payload_signing = True
            self._production = True
        return self

    def require_payload_signing(self) -> RuntimeConfigBuilder:
        """强制要求非空 payload 签名密钥（核心侧校验），不附带生产成员约束。"""
        self._require_payload_signing = True
        return self

    def role(self, role: str) -> RuntimeConfigBuilder:
        """设置节点角色：``both`` / ``orchestrator`` / ``worker``。"""
        self._role = validate_role(role)
        return self

    def labels(self, labels: Mapping[str, str]) -> RuntimeConfigBuilder:
        """设置节点标签（整表覆盖）。"""
        self._labels = {str(key): str(value) for key, value in labels.items()}
        return self

    def quotas(self, quotas: Mapping[str, int]) -> RuntimeConfigBuilder:
        """设置节点命名配额容量（整表覆盖）。"""
        self._quotas = validate_quotas(quotas)
        return self

    def network(self, **kwargs: Any) -> RuntimeConfigBuilder:
        """设置网络配置；参数与 ``_NetworkConfig`` 构造签名一致。"""
        self._network = dict(kwargs)
        return self

    def failover(self, **kwargs: Any) -> RuntimeConfigBuilder:
        """设置 failover 配置；参数与 ``_FailoverConfig`` 构造签名一致
        （心跳间隔、故障判定超时等）。"""
        self._failover = dict(kwargs)
        return self

    def store(self, **kwargs: Any) -> RuntimeConfigBuilder:
        """设置本地存储配置；参数与 ``_StoreConfig`` 构造签名一致（如 ``data_dir``）。"""
        self._store = dict(kwargs)
        return self

    def pools(self, *pools: Pool) -> RuntimeConfigBuilder:
        """声明本地执行池（整组覆盖）。

        每个池是一个独立的进程池；池名同时是节点配额键，任务通过
        ``submit(..., pool=...)`` 选中执行池。必须包含
        :meth:`Pool.default`——未声明 ``pool=`` 的任务在那里执行。
        """
        self._pools = validate_pools(pools)
        return self

    def submit_only(self) -> RuntimeConfigBuilder:
        """声明纯提交节点：不执行本地任务（``max_concurrent_tasks = 0``）。

        与 :meth:`pools` 互斥；需要本地执行时用
        ``pools(Pool.default(workers=N))``。
        """
        self._submit_only = True
        return self

    def starvation_timeout(self, timeout_ms: int) -> RuntimeConfigBuilder:
        """设置放置请求的饥饿超时（毫秒）；超时后该任务按路由语义失败。"""
        self._starvation_timeout_ms = timeout_ms
        return self

    def crash_failover(self, max_attempts: int) -> RuntimeConfigBuilder:
        """设置崩溃工作流被其他节点接管的尝试上限。"""
        self._crash_failover_max_attempts = max_attempts
        return self

    def scheduler(self, name: str) -> RuntimeConfigBuilder:
        """设置内置调度器：``priority`` / ``fifo``。"""
        self._scheduler = validate_scheduler(name)
        return self

    def build(self) -> _ActantConfig:
        """构造 PyO3 配置对象。

        ``signing(required=True)`` 时套用与 ``Runtime.production()`` 相同的
        生产安全硬约束，校验实现唯一收敛在 ``build_actant_config``；
        ``submit_only()`` 与 ``pools()`` 互斥，在构建器内早失败。
        """
        network = _NetworkConfig(**self._network) if self._network is not None else None
        failover = (
            _FailoverConfig(**self._failover) if self._failover is not None else None
        )
        store = _StoreConfig(**self._store) if self._store is not None else None
        if self._submit_only and self._pools is not None:
            raise ValueError("submit_only() cannot be combined with pools()")
        return build_actant_config(
            payload_signing_key=self._payload_signing_key,
            network=network,
            failover=failover,
            store=store,
            max_concurrent_tasks=0 if self._submit_only else None,
            starvation_timeout_ms=self._starvation_timeout_ms,
            crash_failover_max_attempts=self._crash_failover_max_attempts,
            scheduler=self._scheduler,
            require_payload_signing=self._require_payload_signing,
            role=self._role,
            labels=self._labels,
            quotas=self._quotas,
            worker_pools=self._pools,
            production=self._production,
        )


def runtime_config() -> RuntimeConfigBuilder:
    """创建配置构建器。"""
    return RuntimeConfigBuilder()
