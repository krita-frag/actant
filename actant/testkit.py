"""测试台专用入口：故障注入与节点模拟。

这些操作不属于生产 ``Runtime`` 公开面，仅供 testkit 与端到端测试模拟
网络分区、心跳延迟和进程退出。底层钩子只在带 ``test-support`` feature 的
构建中存在（``maturin develop --features test-support``），发布 wheel 不含。

用法::

    from actant import Runtime, testkit

    rt = Runtime(...)
    rt.start()
    testkit.close_peer(rt, other.node_id)   # 模拟单向分区
    testkit.delay_heartbeat(rt, 60_000)     # 暂停对外心跳
    testkit.stop_node(rt)                   # 立即关闭（优雅，非硬杀）
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from actant.exceptions import InvalidStateError

if TYPE_CHECKING:
    from actant._internal.runtime import Runtime

__all__ = [
    "close_peer",
    "delay_heartbeat",
    "reopen_peer",
    "stop_node",
]


def _core(runtime: Runtime) -> Any:
    core = runtime._rust_core
    if core is None:
        raise InvalidStateError("Runtime not started")
    if not hasattr(core, "_test_close_peer"):
        raise InvalidStateError(
            "fault injection needs a build with the `test-support` feature: "
            "run `uv run maturin develop --features test-support`"
        )
    return core


def close_peer(runtime: Runtime, target: str) -> None:
    """模拟本节点到 ``target`` 的单向网络分区。

    立即将 ``target`` 移出本节点 peer 视图，并忽略其后续心跳，直到
    :func:`reopen_peer`。用于测试失联判定与副本接管。
    """
    _core(runtime)._test_close_peer(target)


def reopen_peer(runtime: Runtime, target: str) -> None:
    """解除 :func:`close_peer` 施加的分区模拟。"""
    _core(runtime)._test_reopen_peer(target)


def delay_heartbeat(runtime: Runtime, ms: int) -> None:
    """在接下来 ``ms`` 毫秒内不广播心跳（``0`` 立即恢复）。

    模拟网络抖动/心跳延迟；对端会按 ``failure_timeout`` 判定失联。
    """
    _core(runtime)._test_delay_heartbeat(ms)


def stop_node(runtime: Runtime) -> None:
    """关闭本节点（执行核心优雅关闭，15s 软超时内等待在途任务收尾）。

    进程内测试台无法对本进程 SIGKILL；真实进程崩溃注入请使用
    ``act-ext-testkit`` 的 ``ProcessNode.kill``。
    """
    runtime.stop()
