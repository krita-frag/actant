"""执行池声明。

一个池对应一组独立的本地 worker 进程（各自的容量与启动规格）。池名同时是
节点配额键：声明了 ``pool=`` 的任务会以 ``claim[池名] = 1`` 选中该池，因此
"在哪个池执行"与"占用哪个配额"是同一份声明，不存在第二套选择字段。

``Pool`` 只是提交侧的声明对象；Python 侧只做形态与基础校验，池的实际创建、
容量与配额归一化由 Rust 核心在 ``RuntimeBuilder::build`` 中完成
（``worker_pools`` 归一化）。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

__all__ = ["Pool", "resolve_pool_name", "validate_pools", "with_pool_claim"]

DEFAULT_POOL_NAME = "default"


@dataclass(frozen=True, slots=True)
class Pool:
    """一个本地执行池。

    Args:
        name: 池名（非空）。普通任务（未声明 ``pool=``）路由到 ``default``。
        workers: worker 子进程数（至少 1）；也是该池在节点上的配额容量。
        launcher: 受信任的启动前缀，如 ``("nsjail", "-Mo", "--")``。实际命令为
            ``<launcher...> <python> -m actant._internal.tasks.worker``；空表示
            直接以当前解释器启动。前缀只改变 exec 命令，不保证隔离。
        env: 额外注入 worker 子进程的环境变量（与 ``PYTHONPATH`` /
            ``PYTHONUTF8`` 合并，同键以本表为准）。
    """

    name: str
    workers: int = 1
    launcher: tuple[str, ...] = ()
    env: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("pool name must be a non-empty string")
        if self.name != self.name.strip():
            raise ValueError(f"pool name must not have surrounding whitespace: {self.name!r}")
        if isinstance(self.workers, bool) or not isinstance(self.workers, int):
            raise TypeError(f"pool workers must be an int, got {type(self.workers).__name__}")
        if self.workers < 1:
            raise ValueError(f"pool {self.name!r} must have at least one worker")
        launcher = tuple(self.launcher)
        for index, part in enumerate(launcher):
            if not isinstance(part, str) or not part:
                raise TypeError(
                    f"pool {self.name!r} launcher[{index}] must be a non-empty string"
                )
        env = dict(self.env)
        for key, value in env.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise TypeError(
                    f"pool {self.name!r} env must map str -> str, got {key!r}: {value!r}"
                )
        object.__setattr__(self, "launcher", launcher)
        object.__setattr__(self, "env", env)

    @classmethod
    def default(
        cls,
        *,
        workers: int = 1,
        launcher: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
    ) -> Pool:
        """缺省池：未声明 ``pool=`` 的任务在此执行。"""
        return cls(DEFAULT_POOL_NAME, workers, tuple(launcher), dict(env or {}))

    @classmethod
    def cpu(
        cls,
        name: str,
        *,
        workers: int = 1,
        launcher: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
    ) -> Pool:
        """通用 CPU 池（与直接构造等价，提供语义化入口）。"""
        return cls(name, workers, tuple(launcher), dict(env or {}))

    @classmethod
    def gpu(
        cls,
        index: int,
        *,
        name: str | None = None,
        workers: int = 1,
        launcher: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
    ) -> Pool:
        """GPU 池：默认命名为 ``gpu{index}``，一个池通常绑定一张卡。"""
        if isinstance(index, bool) or not isinstance(index, int):
            raise TypeError(f"gpu index must be an int, got {type(index).__name__}")
        if index < 0:
            raise ValueError(f"gpu index must be non-negative, got {index}")
        return cls(name or f"gpu{index}", workers, tuple(launcher), dict(env or {}))


def resolve_pool_name(value: Pool | str | None) -> str | None:
    """把 ``Pool`` / 池名字符串归一化为池名；``None`` 原样返回。"""
    if value is None:
        return None
    if isinstance(value, Pool):
        return value.name
    if isinstance(value, str):
        if not value.strip():
            raise ValueError("pool name must be a non-empty string")
        if value != value.strip():
            raise ValueError(f"pool name must not have surrounding whitespace: {value!r}")
        return value
    raise TypeError(f"pool must be a Pool or str, got {type(value).__name__}")


def with_pool_claim(
    needs: Mapping[str, int] | None,
    pool_name: str | None,
) -> dict[str, int] | None:
    """把池选择并入 ``needs``：``claim[池名] = 1``。

    未声明池（``pool_name is None``）时原样返回，普通任务不产生池名 claim，
    由分发器落到 ``default`` 池。池名与用户 ``needs`` 键重名说明同一份容量被
    两处声明，直接报错而不是静默覆盖。
    """
    if pool_name is None:
        return dict(needs) if needs is not None else None
    merged: dict[str, int] = dict(needs) if needs else {}
    if pool_name in merged:
        raise ValueError(
            f"pool name {pool_name!r} collides with a needs key; "
            "rename the pool or the resource"
        )
    merged[pool_name] = 1
    return merged


def validate_pools(pools: Sequence[Any]) -> tuple[Pool, ...]:
    """校验一组池声明：全部是 ``Pool``，名字唯一，含 ``default`` 池。"""
    validated: list[Pool] = []
    seen: set[str] = set()
    for pool in pools:
        if not isinstance(pool, Pool):
            raise TypeError(f"pools() expects Pool instances, got {type(pool).__name__}")
        if pool.name in seen:
            raise ValueError(f"duplicate pool name: {pool.name!r}")
        seen.add(pool.name)
        validated.append(pool)
    if not validated:
        raise ValueError("pools() requires at least one Pool")
    if DEFAULT_POOL_NAME not in seen:
        raise ValueError("pools() must include Pool.default(...): plain tasks route there")
    return tuple(validated)
