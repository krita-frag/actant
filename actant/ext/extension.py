"""显式扩展生命周期：``install`` / ``close``，无自动发现、无入口点扫描。

扩展由调用方显式交给 ``Runtime.install(...)``；运行时按安装逆序关闭，单个
``close`` 失败不阻断其余扩展。没有登记表、没有配置文件驱动的加载顺序——
这正是 `docs/architecture/framework-contract.md` 的「不插件化」边界。
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

__all__ = ["Extension"]


@runtime_checkable
class Extension(Protocol):
    """可安装扩展的最小契约。

    ``install`` 在 Runtime 已启动后调用；``close`` 在 Runtime 停止前调用
    （核心仍可用）。实现方自行保证幂等与线程安全。
    """

    name: str

    def install(self, runtime: Any) -> None: ...

    def close(self) -> None: ...
