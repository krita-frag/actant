"""多执行池路由集成测试。

验证：池名即配额键，任务通过 ``pool=``（或 ``@task(pool=...)``）选中执行池，
未声明的任务落到 ``default`` 池；池之间的启动环境互相隔离。
"""

from __future__ import annotations

import os
from pathlib import Path

from actant import Runtime
from actant.actant import _ActantConfig, _NetworkConfig
from actant.tasks import task


@task
def _pool_marker() -> str:
    return os.environ.get("ACTANT_TEST_POOL", "missing")


@task(pool="gpu0")
def _gpu_default_marker() -> str:
    return os.environ.get("ACTANT_TEST_POOL", "missing")


@task
def _implicit_default_echo() -> str:
    return "ok"


def _config() -> _ActantConfig:
    return _ActantConfig(
        payload_signing_key="",
        network=_NetworkConfig(preset="none"),
        max_concurrent_tasks=2,
        worker_pools=[
            ("default", 1, [], {"ACTANT_TEST_POOL": "default"}),
            ("gpu0", 1, [], {"ACTANT_TEST_POOL": "gpu"}),
        ],
    )


def test_tasks_route_to_declared_pool(tmp_path: Path) -> None:
    with Runtime(
        name="pooled",
        data_dir=str(tmp_path / "pooled"),
        config=_config(),
    ) as rt:
        # 多池容量由池声明固定，运行时扩容不支持。
        assert rt.set_max_concurrent_tasks(4) is False
        assert _pool_marker.submit().result(timeout=30) == "default"
        assert _pool_marker.submit(pool="gpu0").result(timeout=30) == "gpu"
        # 任务级默认同样生效。
        assert _gpu_default_marker.submit().result(timeout=30) == "gpu"


def test_explicit_default_pool_works_without_declared_pools(tmp_path: Path) -> None:
    """显式 ``pool="default"`` 在未声明 worker_pools 时也必须可调度。

    合成 ``default`` 池同样登记配额键；否则池名 claim 会被配额准入拒绝，
    任务无限延后直到超时。
    """
    with Runtime(name="implicit-default", data_dir=str(tmp_path / "implicit-default")):
        assert _implicit_default_echo.submit(pool="default").result(timeout=30) == "ok"
