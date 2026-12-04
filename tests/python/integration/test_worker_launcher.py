"""执行池启动前缀集成测试。

覆盖：
- 为池配置启动前缀后，worker 经前缀命令启动并正常执行任务；
- 未设置前缀时默认命令不变；
- 空前缀等价于未设置；
- 空条目 / 含 NUL 条目在 Runtime 构造时以配置错误拒绝。
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from actant import Runtime
from actant.actant import _ActantConfig, _NetworkConfig
from actant.tasks import task


@task(name="wl_echo")
def _echo(x: int) -> int:
    return x * 3


def _config(launcher: list[str] | None = None) -> _ActantConfig:
    pools = None if launcher is None else [("default", 2, launcher, {})]
    return _ActantConfig(
        payload_signing_key="",
        network=_NetworkConfig(preset="none"),
        max_concurrent_tasks=2,
        starvation_timeout_ms=50,
        worker_pools=pools,
    )


def _write_wrapper(tmp_path: Path, marker: Path) -> str:
    """生成一个「写标记后转交 Python worker」的包装脚本。"""
    wrapper = tmp_path / "worker_wrapper.py"
    wrapper.write_text(
        "import os, sys\n"
        f"open({str(marker)!r}, 'a', encoding='utf-8').write('launched\\n')\n"
        "os.execv(sys.executable, [sys.executable, '-m', 'actant._internal.tasks.worker'])\n",
        encoding="utf-8",
    )
    return str(wrapper)


class TestWorkerLauncher:
    def test_launcher_prefix_runs_task(self, tmp_path: Path) -> None:
        marker = tmp_path / "marker.txt"
        wrapper = _write_wrapper(tmp_path, marker)

        with Runtime(config=_config([sys.executable, wrapper])):
            assert _echo.submit(4).result(timeout=30) == 12

        assert marker.exists(), "worker 未经过配置的启动前缀"
        assert "launched" in marker.read_text(encoding="utf-8")

    def test_absent_launcher_keeps_default(self) -> None:
        with Runtime(config=_config()):
            assert _echo.submit(2).result(timeout=30) == 6

    def test_empty_launcher_equals_absent(self) -> None:
        with Runtime(config=_config([])):
            assert _echo.submit(3).result(timeout=30) == 9

    @pytest.mark.parametrize(
        "launcher",
        [[""], ["python", ""], ["python", "bad\0arg"]],
    )
    def test_invalid_launcher_rejected(self, launcher: list[str]) -> None:
        rt = Runtime(config=_config(launcher))
        with pytest.raises(ValueError, match="worker pool launcher"):
            rt.start()
