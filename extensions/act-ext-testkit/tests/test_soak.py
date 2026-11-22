"""soak 冒烟：真实进程节点 + 连续负载 + 周期故障。"""

from __future__ import annotations

import json
import os
from typing import Any
from unittest.mock import MagicMock

import pytest
from act_ext_testkit.soak import SoakConfig, _apply_fault, run_soak

pytestmark = pytest.mark.skipif(os.name == "nt", reason="soak 仅支持 POSIX")


@pytest.mark.timeout(180)
def test_soak_smoke(tmp_path) -> None:
    report_path = tmp_path / "soak.json"
    result = run_soak(
        SoakConfig(
            namespace="soak-smoke",
            workers=2,
            duration_s=8.0,
            warmup_s=1.0,
            concurrency=2,
            rate_limit_per_s=10.0,
            task_sleep_ms=20,
            task_timeout_s=30.0,
            fault_interval_s=2.0,
            fault_hold_s=0.5,
            max_failure_rate=0.05,
            seed=5,
            # kill+补位轮保留在冒烟里：路由候选缓存随保活心跳刷新后
            # （heartbeat_keepalive_refreshes_route_candidate_freshness），
            # 补位窗口内 defer 的任务能在 15s 饥饿预算内等到新 worker 就绪。
            kill_faults=True,
            report_path=report_path,
        )
    )

    assert result.submitted >= 10
    assert result.completed >= 10
    assert result.lost == 0
    assert result.fault_count >= 1
    assert result.ok, result.to_dict()

    data = json.loads(report_path.read_text())
    assert data["manifest"]["soak"]["submitted"] == result.submitted
    assert data["manifest"]["soak"]["ok"] is True


def test_kill_fault_calls_leave_without_timeout_kwarg() -> None:
    """kill 分支必须调用 ``cluster.leave(name)``；多传 ``timeout_s`` 会 TypeError。"""
    cluster = MagicMock()
    cluster.join.return_value = MagicMock(pid=None)
    config = SoakConfig(workers=2, kill_faults=True)
    live = ["w0", "w1"]
    sampler = MagicMock()

    # 强制 _apply_fault 选中 kill：choices 里 kill 是第 4 项，让 choice 恒取它；
    # victim 取 live_workers[0]（kill 分支内第二次 choice 调用）。
    class _KillRng:
        def __init__(self) -> None:
            self._calls = 0

        def choice(self, seq: Any) -> Any:
            self._calls += 1
            # 第一次 choice 针对 choices（4 项）→ 选 kill；第二次针对 live → 选 w0。
            return seq[-1] if self._calls == 1 else seq[0]

        def sample(self, seq: Any, k: int) -> Any:
            return list(seq[:k])

    kind = _apply_fault(cluster, config, _KillRng(), live, 1, sampler)

    assert kind == "kill"
    cluster.kill.assert_called_once_with("w0")
    cluster.leave.assert_called_once_with("w0")
