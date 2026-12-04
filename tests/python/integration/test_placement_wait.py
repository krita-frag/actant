"""放置等待上限的端到端接线：Python 关键字必须真正到达执行侧。

`placement_wait_ms` 经过 ``Task -> _TaskDef -> Placement.wait_timeout_ms`` 才
生效；只在 Python 侧解析而没接线时，本用例会暴露（默认值下任务失败，覆盖为
不设上限后任务持续等待）。
"""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from actant import Runtime, task
from actant.actant import _ActantConfig
from actant.exceptions import ActantError


@task(name="wait-default", needs={"never-declared": 1})
def _wait_default() -> int:
    return 1


@task(name="wait-infinite", needs={"never-declared": 1}, placement_wait_ms=0)
def _wait_infinite() -> int:
    return 1


def _runtime(tmp_path: Path) -> Runtime:
    # 饥饿上限压到 100ms：默认任务应很快失败，覆盖为 0 的任务必须继续等待。
    return Runtime(
        data_dir=str(tmp_path),
        config=_ActantConfig("", starvation_timeout_ms=100),
    )


def test_default_starvation_fails_after_timeout(tmp_path: Path) -> None:
    with _runtime(tmp_path):
        handle = _wait_default.submit()
        with pytest.raises(ActantError):
            handle.result(timeout=10)
        assert handle.done()


def test_zero_override_keeps_waiting_past_global_timeout(tmp_path: Path) -> None:
    with _runtime(tmp_path) as rt:
        handle = _wait_infinite.submit()
        # 全局上限 100ms；等待 600ms 后仍不应失败（0 = 不设上限）。
        time.sleep(0.6)
        assert not handle.done(), "placement_wait_ms=0 必须覆盖全局饥饿上限"
        rt.cancel_task(handle.task_id)
