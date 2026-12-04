"""放置声明的绑定级联在生产路径上的接线。

`where` / `needs` 有三层来源：调用点 > `@task` 默认 > `@flow` 默认，整值替换。
这里用真实 Runtime 驱动编排与派发，确认三层都真的落到了 `DagNode` /
`TaskDefinition` 上——编译产物正确但没接线时，只测 `_effective_placement`
是看不出来的。
"""

from __future__ import annotations

import asyncio

import pytest

from actant import Runtime, flow, use_runtime
from actant.actant import _ActantConfig, _NetworkConfig
from actant.ext.views import NodeView
from actant.tasks import task


def _wants_gpu(n: NodeView) -> bool:
    return n.gpu == "a100"


def _config(*, labels: dict[str, str] | None = None, starvation_ms: int = 80) -> _ActantConfig:
    return _ActantConfig(
        payload_signing_key="",
        network=_NetworkConfig(preset="none"),
        max_concurrent_tasks=2,
        node_labels=labels or {},
        starvation_timeout_ms=starvation_ms,
    )


def _job():
    @task(where=_wants_gpu)
    def job(x: int) -> int:
        return x

    return job


class TestPlacementCascade:
    def test_task_default_is_enforced(self) -> None:
        rt = Runtime(config=_config())
        rt.start()
        try:
            job = _job()
            with pytest.raises(Exception, match="required placement"):
                job.submit(1).result(timeout=30)
        finally:
            rt.stop()

    def test_call_site_clears_task_default(self) -> None:
        rt = Runtime(config=_config())
        rt.start()
        try:
            job = _job()
            assert job.submit(1, where={}).result(timeout=30) == 1
        finally:
            rt.stop()

    def test_flow_default_is_inherited(self) -> None:
        rt = Runtime(config=_config())
        rt.start()
        try:

            @flow(where=_wants_gpu)
            def pipeline() -> int:
                return _job().submit(1).result()

            with pytest.raises(Exception, match="required placement"):
                pipeline()
        finally:
            rt.stop()

    def test_flow_default_cleared_at_call_site(self) -> None:
        rt = Runtime(config=_config())
        rt.start()
        try:

            @flow(where=_wants_gpu)
            def pipeline() -> int:
                return _job().submit(1, where={}).result()

            assert pipeline() == 1
        finally:
            rt.stop()

    def test_node_label_satisfies_flow_default(self) -> None:
        rt = Runtime(config=_config(labels={"gpu": "a100"}))
        rt.start()
        try:

            @flow(where=_wants_gpu)
            def pipeline() -> int:
                return _job().submit(2).result()

            assert pipeline() == 2
        finally:
            rt.stop()


class TestWhyPending:
    """延后诊断面：`why_pending` / `deferred_tasks` 必须真的读到原因并随放置清空。"""

    def test_reports_placement_reason_then_clears(self) -> None:
        import time

        rt = Runtime(config=_config(starvation_ms=1_000))
        rt.start()
        try:
            job = _job()
            handle = job.submit(1)
            reason = None
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                reason = rt.why_pending(handle.task_id)
                if reason:
                    break
                time.sleep(0.02)
            assert reason is not None, "任务延后期间 why_pending 必须给出原因"
            assert "where not satisfied" in reason, reason

            # 批量视图：不需要预先知道 id，也能看到"谁在等、等什么、等了多久"。
            snapshot = rt.deferred_tasks()
            entry = next(item for item in snapshot if item["task_id"] == handle.task_id)
            assert entry["reason"] == reason
            assert entry["waited_ms"] >= 0

            # 在途查询面：延后中的任务仍在本节点任务表里，状态非终态。
            assert handle.task_id in rt.list_tasks()
            assert rt.get_task(handle.task_id) is handle
            assert rt.get_task("no-such-task") is None

            with pytest.raises(Exception, match="required placement"):
                handle.result(timeout=30)
            assert rt.why_pending(handle.task_id) is None
            assert rt.deferred_tasks() == []
            # 终态后句柄由结果回调回收：`get_task` 转 None、`list_tasks` 不再包含。
            # 回收发生在句柄唤醒之后，用轮询而不是立即断言。
            deadline = time.monotonic() + 5.0
            while rt.get_task(handle.task_id) is not None and time.monotonic() < deadline:
                time.sleep(0.02)
            assert rt.get_task(handle.task_id) is None
            assert handle.task_id not in rt.list_tasks()
        finally:
            rt.stop()


class TestPendingNodes:
    """工作流节点「还没跑」的解释入口：不用先知道 task_id 也能定位卡点。"""

    def test_reports_pending_node_with_defer_reason(self) -> None:
        import threading
        import time

        from actant._internal.flow import current_workflow_id

        @task(name="gpu-job", where=_wants_gpu)
        def gpu_job() -> int:
            return 1

        # starvation 放宽：延后原因需要在失败结算之前被观测到（窗口即该值）。
        rt = Runtime(config=_config(starvation_ms=1_500))
        rt.start()
        workflow_ids: list[str] = []
        failures: list[BaseException] = []

        @flow
        def pipeline() -> int:
            wf = current_workflow_id()
            assert wf is not None
            workflow_ids.append(wf)
            return gpu_job.submit().result()

        def run() -> None:
            # 活跃 Runtime 是线程局部的：跨线程驱动 flow 必须显式切换。
            with use_runtime(rt):
                try:
                    pipeline()
                except BaseException as exc:  # 原样带回主线程断言
                    failures.append(exc)

        worker = threading.Thread(target=run, daemon=True)
        try:
            worker.start()
            deadline = time.monotonic() + 10
            while not workflow_ids and time.monotonic() < deadline:
                time.sleep(0.02)
            assert workflow_ids, "flow 未提交"
            wf = workflow_ids[0]
            assert rt.pending_nodes("no-such-workflow") is None

            # 节点已登记但从未派发成功：上游为空，原因来自本节点 Worker 的延后记录。
            deferred: dict[str, object] | None = None
            while time.monotonic() < deadline:
                rows = rt.pending_nodes(wf)
                assert rows is not None
                entry = next((r for r in rows if r["name"] == "gpu-job"), None)
                if entry is not None and entry["reason"]:
                    deferred = entry
                    break
                time.sleep(0.02)
            assert deferred is not None, "应能报出放置延后原因"
            assert deferred["waiting_on"] == []
            assert "where not satisfied" in str(deferred["reason"])
            assert deferred["waited_ms"] is not None
            # 与批量延后快照同源：同一 task_id、同一原因。
            snapshot = rt.deferred_tasks()
            assert snapshot[0]["task_id"] == deferred["task_id"]
            assert snapshot[0]["reason"] == deferred["reason"]

            worker.join(timeout=15)
            assert not worker.is_alive()
            assert failures, "放置不满足最终必须失败"
            assert "required placement" in str(failures[0])
        finally:
            rt.stop()


class TestPlacementGuards:
    """非法声明必须在提交之前失败，而不是等 starvation 超时。"""

    def test_empty_needs_key_rejected_at_submit(self) -> None:
        # 空键永远不会匹配任何节点：Python 提交边界即拒绝，错误信息与
        # Rust `validate_claim` 同一语义。
        rt = Runtime(config=_config())
        rt.start()
        try:
            with pytest.raises(ValueError, match="不能为空"):
                _job().submit(1, where={}, needs={"": 1})
        finally:
            rt.stop()


# async flow 放置接线用的任务与 flow 定义（模块级：装饰器在导入期注册）。
@task(name="async-gpu-job", where=_wants_gpu)
def _async_gpu_job(x: int) -> int:
    return x


@task(name="async-plain-job")
def _async_plain_job(x: int) -> int:
    return x


class TestAsyncFlowPlacement:
    """async flow 的 ``ctx.submit`` 必须走同一条放置级联。

    级联解析下沉在 ``_flow_submit`` 单点：同步与 async 两条提交路径共用，
    这里用真实编排驱动确认 async 路径的调用点 / 任务默认 / flow 默认三层
    都真的落到了 ``DagNode`` 上。
    """

    def test_task_default_is_enforced(self) -> None:
        rt = Runtime(config=_config())
        rt.start()
        try:

            @flow(name="async-placement-default")
            async def pipeline(ctx) -> int:
                return await ctx.submit(_async_gpu_job, 1)

            with pytest.raises(Exception, match="required placement"):
                asyncio.run(pipeline())
        finally:
            rt.stop()

    def test_call_site_clears_task_default(self) -> None:
        rt = Runtime(config=_config())
        rt.start()
        try:

            @flow(name="async-placement-clear")
            async def pipeline(ctx) -> int:
                return await ctx.submit(_async_gpu_job, 1, where={})

            assert asyncio.run(pipeline()) == 1
        finally:
            rt.stop()

    def test_flow_default_is_inherited(self) -> None:
        rt = Runtime(config=_config())
        rt.start()
        try:

            @flow(name="async-placement-flow-default", where=_wants_gpu)
            async def pipeline(ctx) -> int:
                return await ctx.submit(_async_plain_job, 1)

            with pytest.raises(Exception, match="required placement"):
                asyncio.run(pipeline())
        finally:
            rt.stop()

    def test_node_label_satisfies_task_default(self) -> None:
        rt = Runtime(config=_config(labels={"gpu": "a100"}))
        rt.start()
        try:

            @flow(name="async-placement-satisfied")
            async def pipeline(ctx) -> int:
                return await ctx.submit(_async_gpu_job, 1)

            assert asyncio.run(pipeline()) == 1
        finally:
            rt.stop()
