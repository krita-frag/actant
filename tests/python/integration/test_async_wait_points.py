"""``Runtime.wait_wait_point_async``：await 期间 event loop 保持可用。"""

from __future__ import annotations

import asyncio

import pytest

from actant import Runtime


def _register(rt: Runtime, workflow_ids: list[str], key: str = "go") -> None:
    for workflow_id in workflow_ids:
        rt._submit_workflow(workflow_id)
        rt._register_wait_point(workflow_id, key, kind="signal", name=key)


def test_awaited_wait_point_resolves_from_signal() -> None:
    with Runtime() as rt:
        workflow_id = "wf-await-signal"
        _register(rt, [workflow_id])

        async def _main() -> bytes | None:
            waiter = asyncio.ensure_future(
                rt._wait_wait_point_async(workflow_id, "go", timeout_ms=10_000)
            )
            # 若绑定阻塞调用线程，这一行在信号到达前不会执行。
            await asyncio.sleep(0.05)
            assert not waiter.done()
            rt.signal_wait_point(workflow_id, "go", b"payload")
            return await waiter

        assert asyncio.run(_main()) == b"payload"


def test_signal_delivered_before_await_is_not_lost() -> None:
    with Runtime() as rt:
        workflow_id = "wf-await-early"
        _register(rt, [workflow_id])
        assert rt.signal_wait_point(workflow_id, "go", b"early") == b"early"

        async def _main() -> bytes | None:
            return await rt._wait_wait_point_async(workflow_id, "go", timeout_ms=5_000)

        assert asyncio.run(_main()) == b"early"


def test_timeout_resolves_to_none() -> None:
    with Runtime() as rt:
        workflow_id = "wf-await-timeout"
        _register(rt, [workflow_id])

        async def _main() -> bytes | None:
            return await rt._wait_wait_point_async(workflow_id, "go", timeout_ms=50)

        assert asyncio.run(_main()) is None


def test_many_waiters_resolve_concurrently() -> None:
    with Runtime() as rt:
        workflow_ids = [f"wf-await-{index}" for index in range(20)]
        _register(rt, workflow_ids)

        async def _main() -> list[bytes | None]:
            waiters = [
                asyncio.ensure_future(rt._wait_wait_point_async(workflow_id, "go"))
                for workflow_id in workflow_ids
            ]
            await asyncio.sleep(0.05)
            assert all(not waiter.done() for waiter in waiters)
            for index, workflow_id in enumerate(workflow_ids):
                rt.signal_wait_point(workflow_id, "go", str(index).encode())
            return list(await asyncio.gather(*waiters))

        assert asyncio.run(_main()) == [str(index).encode() for index in range(20)]


@pytest.mark.regression
def test_cancelled_await_does_not_write_to_cancelled_future() -> None:
    """`wait_for` 取消等待后，Rust 侧迟到完成不得写入已取消 Future。

    回归点：Rust 异步桥曾在未检查 `Future.done()` 时调用 ``set_result``，
    在 event loop 内触发 ``InvalidStateError``（被 asyncio 记为 callback 异常）。
    """
    with Runtime() as rt:
        workflow_id = "wf-await-cancelled"
        _register(rt, [workflow_id])
        loop_errors: list[BaseException | None] = []

        async def _main() -> None:
            loop = asyncio.get_running_loop()
            loop.set_exception_handler(
                lambda _loop, context: loop_errors.append(context.get("exception"))
            )
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(
                    rt._wait_wait_point_async(workflow_id, "go", timeout_ms=10_000),
                    timeout=0.05,
                )
            # 取消之后才完成：迟到回调必须被丢弃，而不是写已取消的 Future。
            rt.signal_wait_point(workflow_id, "go", b"late")
            await asyncio.sleep(0.2)

        asyncio.run(_main())

    invalid_state = [
        error for error in loop_errors if isinstance(error, asyncio.InvalidStateError)
    ]
    assert invalid_state == [], f"cancelled future was written: {invalid_state!r}"


def test_signal_payload_over_control_plane_limit_is_rejected() -> None:
    """信号载荷超过 actor 报文上限（4 MiB）在入口拒绝。

    信号在已注册 / 缓冲路径上有 2–5 份副本并整体随历史落盘：不设上限会让
    大信号把峰值内存放大到数百 MB。控制面只承载引用——错误信息引导走
    Ref/ValueStore 句柄。
    """
    with Runtime() as rt:
        workflow_id = "wf-signal-oversize"
        _register(rt, [workflow_id])
        oversized = b"x" * (4 * 1024 * 1024 + 1)
        with pytest.raises(Exception, match="control-plane"):
            rt.signal_wait_point(workflow_id, "go", oversized)
