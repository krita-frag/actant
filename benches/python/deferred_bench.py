"""刻意延后项的基准证据。

覆盖三个性能相关延后项：

1. ``host_flows`` 每轮扫描的 Store 读取成本（O(N) parked workflows）
2. flow 返回值同步落盘对 flow driver 线程的阻塞
3. worker 大帧 ``_read_frame`` 的峰值内存与耗时（多次全量拷贝）

运行::

    .venv/bin/python benches/python/deferred_bench.py
    .venv/bin/python benches/python/deferred_bench.py --quick
    .venv/bin/python benches/python/deferred_bench.py --json /tmp/deferred.json

需要 release 扩展：``uv run maturin develop --release``。
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import io
import json
import os
import statistics
import struct
import sys
import time
import tracemalloc
from dataclasses import dataclass
from typing import Any

import cloudpickle

os.environ.setdefault("ACTANT_DISCOVERY", "none")
os.environ.setdefault("RUST_LOG", "error")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from actant import Runtime, flow, start_flow
from actant._internal.flow import (
    _flow_continuation_ids,
    _host_once,
    _HostScanCache,
    _start_flow_result_save,
)
from actant._internal.tasks.worker import _read_frame
from actant.actant import _ActantConfig, _NetworkConfig, _StoreConfig

KB = 1024
MB = 1024 * KB


@flow(name="deferred-bench-flow")
def _deferred_flow(value: int) -> int:
    return value


class _AlreadyRunningDriver:
    """所有 workflow 都视为已在执行：避免基准真正重放，只测扫描。"""

    def spawn(self, workflow_id: str, run: Any) -> bool:
        return False

    def join(self) -> None:
        return None

    def close(self) -> None:
        return None


@dataclass
class Measurement:
    group: str
    case: str
    median_ms: float
    peak_mb: float | None = None
    detail: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "group": self.group,
            "case": self.case,
            "median_ms": round(self.median_ms, 3),
            "peak_mb": None if self.peak_mb is None else round(self.peak_mb, 2),
            "detail": self.detail,
        }


def _config() -> _ActantConfig:
    return _ActantConfig(
        payload_signing_key="",
        network=_NetworkConfig(preset="none"),
        store=_StoreConfig(sync_mode="no_sync"),
    )


def _sync_config() -> _ActantConfig:
    """生产默认的 sync 存储；用于测量 flow 返回值落盘的真实阻塞。"""
    return _ActantConfig(
        payload_signing_key="",
        network=_NetworkConfig(preset="none"),
    )


def _median_ms(fn: Any, repeats: int = 3) -> float:
    samples: list[float] = []
    for _ in range(repeats):
        gc.collect()
        t0 = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(samples)


def _scan_once(runtime: Runtime, active: list[str]) -> None:
    _flow_continuation_ids(runtime, active)
    for workflow_id in active:
        runtime.get_workflow_invocation(workflow_id)
        runtime._get_workflow_context_value(workflow_id, "@continue_args")


def bench_host_scan(sizes: list[int], repeats: int) -> list[Measurement]:
    """测量 host 每轮对 N 个 parked workflow 的扫描/读取成本。"""
    out: list[Measurement] = []
    for n in sizes:
        rt = Runtime(config=_config())
        rt.start()
        try:
            for i in range(n):
                start_flow("deferred-bench-flow", i, runtime=rt)
            active = rt.list_workflows()
            assert len(active) == n, (len(active), n)

            total_ms = _median_ms(
                lambda rt=rt, active=active: _scan_once(rt, active), repeats
            )
            out.append(
                Measurement(
                    "host_flows",
                    f"scan_{n}",
                    total_ms,
                    detail=f"{total_ms / n * 1000:.1f} us/workflow/round",
                )
            )
        finally:
            rt.stop()
    return out


def bench_host_cached(sizes: list[int], repeats: int) -> list[Measurement]:
    """测量 host 跨轮缓存的冷/热扫描成本。"""
    out: list[Measurement] = []
    driver = _AlreadyRunningDriver()
    for n in sizes:
        rt = Runtime(config=_config())
        rt.start()
        try:
            for i in range(n):
                start_flow("deferred-bench-flow", i, runtime=rt)
            cache = _HostScanCache()
            t0 = time.perf_counter()
            _host_once(rt, [], timeout_ms=0, driver=driver, cache=cache)
            cold_ms = (time.perf_counter() - t0) * 1000.0
            warm_ms = _median_ms(
                lambda rt=rt, cache=cache: _host_once(
                    rt, [], timeout_ms=0, driver=driver, cache=cache
                ),
                repeats,
            )
            out.append(
                Measurement(
                    "host_flows_cached",
                    f"cold_{n}",
                    cold_ms,
                    detail="cold round: cache fill",
                )
            )
            out.append(
                Measurement(
                    "host_flows_cached",
                    f"warm_{n}",
                    warm_ms,
                    detail="warm round: cache hit",
                )
            )
        finally:
            rt.stop()
    return out


def bench_flow_result(sizes: list[int], repeats: int) -> list[Measurement]:
    """测量 flow 返回值同步落盘耗时（阻塞 flow driver 线程）。"""
    rt = Runtime(config=_sync_config())
    rt.start()
    out: list[Measurement] = []
    try:
        for size in sizes:
            payload = b"x" * size
            workflow_id = f"deferred-flow-result-{size}"

            out.append(
                Measurement(
                    "flow_result",
                    f"persist_{size // KB}KB",
                    _median_ms(
                        lambda workflow_id=workflow_id, payload=payload: rt._persist_flow_result(
                            workflow_id, payload
                        ),
                        repeats,
                    ),
                    detail="synchronous put_flow_result on caller thread",
                )
            )
    finally:
        rt.stop()
    return out


async def _measure_loop_gap(
    runtime: Runtime,
    size: int,
    *,
    offload: bool,
) -> tuple[float, float]:
    payload = b"x" * size
    workflow_id = f"deferred-gap-{size}-{offload}-{time.perf_counter_ns()}"
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    gaps: list[float] = []
    last = loop.time()

    async def ticker() -> None:
        nonlocal last
        while True:
            await asyncio.sleep(0.005)
            now = loop.time()
            gaps.append(now - last)
            last = now
            if stop.is_set():
                return

    task = asyncio.create_task(ticker())
    t0 = time.perf_counter()
    if offload:
        future = _start_flow_result_save(runtime, workflow_id, payload)
        assert future is not None
        await asyncio.wrap_future(future)
    else:
        runtime._persist_flow_result(workflow_id, payload)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    stop.set()
    await task
    return elapsed_ms, max(gaps) * 1000.0


def bench_flow_result_offload(size: int = 32 * MB, repeats: int = 3) -> list[Measurement]:
    """对比大返回值落盘时 event loop 的最大停顿。"""
    rt = Runtime(config=_sync_config())
    rt.start()
    out: list[Measurement] = []
    try:
        for offload in (False, True):
            samples = [
                asyncio.run(_measure_loop_gap(rt, size, offload=offload))
                for _ in range(repeats)
            ]
            elapsed = statistics.median(v[0] for v in samples)
            max_gap = statistics.median(v[1] for v in samples)
            out.append(
                Measurement(
                    "flow_result_offload",
                    f"{'async' if offload else 'sync'}_{size // MB}MB",
                    max_gap,
                    detail=f"median elapsed={elapsed:.1f} ms; max event-loop gap",
                )
            )
    finally:
        rt.stop()
    return out


def bench_worker_frame(sizes: list[int]) -> list[Measurement]:
    """测量 worker 读取大帧的耗时与 Python 峰值分配。"""
    out: list[Measurement] = []
    for size in sizes:
        body = b"y" * size
        frame = struct.pack("<IB", 1 + len(body), 0x01) + body
        stream = io.BytesIO(frame)

        tracemalloc.start()
        gc.collect()
        t0 = time.perf_counter()
        parsed = _read_frame(stream)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        _current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert parsed is not None and len(parsed) == 1 + size
        out.append(
            Measurement(
                "worker_frame",
                f"read_{size // KB}KB",
                elapsed_ms,
                peak_mb=peak / MB,
                detail=f"peak/payload={peak / (size or 1):.2f}x",
            )
        )
    return out


def bench_result_frame_decode(sizes: list[int]) -> list[Measurement]:
    """测量父进程结果帧分类与按需解码（大结果不应在分类阶段物化）。"""
    from actant._internal.runtime import _classify_result_frame
    from actant._internal.tasks.helpers import (
        RESULT_FLAG_SUCCESS,
        _decode_result_value,
    )

    out: list[Measurement] = []
    for size in sizes:
        frame = RESULT_FLAG_SUCCESS + cloudpickle.dumps(b"x" * size)
        out.append(
            Measurement(
                "result_frame",
                f"classify_{size // KB}KB",
                _median_ms(lambda frame=frame: _classify_result_frame("t", frame), 5),
                detail="success flag only; payload not materialized",
            )
        )
        out.append(
            Measurement(
                "result_frame",
                f"decode_{size // KB}KB",
                _median_ms(lambda frame=frame: _decode_result_value(frame), 3),
                detail="explicit result()/inline decode (on demand)",
            )
        )
    return out


def print_table(rows: list[Measurement]) -> None:
    print()
    print("| group | case | median_ms | peak_mb | detail |")
    print("| --- | --- | ---: | ---: | --- |")
    for row in rows:
        peak = "-" if row.peak_mb is None else f"{row.peak_mb:.2f}"
        print(
            f"| {row.group} | {row.case} | {row.median_ms:.3f} | {peak} | {row.detail} |"
        )
    print()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true", help="缩小规模，快速烟雾")
    parser.add_argument("--json", default=None, help="输出 JSON 路径")
    args = parser.parse_args()

    host_sizes = [100, 500] if args.quick else [100, 500, 1000]
    result_sizes = [64 * KB, 1 * MB, 8 * MB] if args.quick else [64 * KB, 1 * MB, 8 * MB, 32 * MB]
    frame_sizes = [4 * KB, 1 * MB, 16 * MB] if args.quick else [4 * KB, 1 * MB, 16 * MB, 32 * MB]
    result_frame_sizes = [1 * MB] if args.quick else [1 * MB, 32 * MB]

    rows: list[Measurement] = []
    rows.extend(bench_host_scan(host_sizes, repeats=3))
    rows.extend(bench_host_cached(host_sizes, repeats=3))
    rows.extend(bench_flow_result(result_sizes, repeats=3))
    rows.extend(bench_flow_result_offload())
    rows.extend(bench_worker_frame(frame_sizes))
    rows.extend(bench_result_frame_decode(result_frame_sizes))
    print_table(rows)

    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump([row.as_dict() for row in rows], f, indent=2)
        print(f"wrote {args.json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
