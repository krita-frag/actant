"""异步面集成测试：``actant.gather`` / ``actant.perform_batch`` / ``Future.__await__``。"""

from __future__ import annotations

import asyncio
import uuid

import pytest

import actant
from actant.capabilities import StoreReq


@actant.task
def _add(a: int, b: int) -> int:
    return a + b


@actant.task
def _fail() -> None:
    raise ValueError("intentional failure")


@pytest.mark.integration
class TestFutureAwait:
    """``Future.__await__`` 使任务句柄可直接 ``await``。"""

    def test_await_single_handle(self) -> None:
        with actant.Runtime():
            h = _add.submit(3, 4)
            result = asyncio.run(self._await(h))
            assert result == 7

    async def _await(self, h):
        return await h

    def test_await_in_async_flow(self) -> None:
        """在 async def 中 await 多个 handle（顺序提交+等待）。"""
        with actant.Runtime():

            async def main():
                a = _add.submit(1, 2)
                ra = await a
                b = _add.submit(3, 4)
                rb = await b
                return [ra, rb]

            results = asyncio.run(main())
            assert results == [3, 7]

    def test_await_submission_returns_results(self) -> None:
        """``await submission`` 一次等待整组，按提交顺序返回结果。"""
        with actant.Runtime():
            submission = _add.map([1, 3], [2, 4])

            async def main():
                return await submission

            assert asyncio.run(main()) == [3, 7]

    def test_await_empty_submission_returns_empty_list(self) -> None:
        with actant.Runtime():
            submission = _add.map([])

            async def main():
                return await submission

            assert asyncio.run(main()) == []

    def test_async_iterate_submission(self) -> None:
        """``async for`` 按提交顺序逐个异步取结果。"""
        with actant.Runtime():
            submission = _add.map([1, 3], [2, 4])

            async def main():
                return [value async for value in submission]

            assert asyncio.run(main()) == [3, 7]


@pytest.mark.integration
class TestGatherAsync:
    """``actant.gather`` 异步并行等待多个 handle。"""

    def test_gather_basic(self) -> None:
        with actant.Runtime():

            async def main():
                a = _add.submit(1, 2)
                b = _add.submit(3, 4)
                c = _add.submit(5, 6)
                return await actant.gather(a, b, c)

            results = asyncio.run(main())
            assert results == [3, 7, 11]

    def test_gather_return_exceptions(self) -> None:
        with actant.Runtime():

            async def main():
                a = _add.submit(1, 2)
                b = _fail.submit()
                return await actant.gather(a, b, return_exceptions=True)

            results = asyncio.run(main())
            assert results[0] == 3
            assert isinstance(results[1], ValueError)

    def test_gather_empty_raises(self) -> None:
        with actant.Runtime():

            async def main():
                with pytest.raises(ValueError):
                    await actant.gather()

            asyncio.run(main())

    def test_gather_propagates_exception(self) -> None:
        with actant.Runtime():

            async def main():
                a = _add.submit(1, 2)
                b = _fail.submit()
                await actant.gather(a, b)

            with pytest.raises(ValueError, match="intentional failure"):
                asyncio.run(main())

    def test_gather_single_handle(self) -> None:
        with actant.Runtime():

            async def main():
                a = _add.submit(10, 20)
                return await actant.gather(a)

            results = asyncio.run(main())
            assert results == [30]


@pytest.mark.integration
class TestPerformAsyncRustStore:
    """``actant.perform`` 单条异步路径：无 Python handler 时落到 Rust `Store`。"""

    def test_store_async_roundtrip(self) -> None:
        key = f"pa-{uuid.uuid4().hex}".encode()
        with actant.Runtime():

            async def main():
                await actant.perform("Store", StoreReq(op="put", key=key, value=b"v"))
                return await actant.perform("Store", StoreReq(op="get", key=key))

            result = asyncio.run(main())
        assert bytes(result) == b"v"


@pytest.mark.integration
class TestPerformBatchAsync:
    """``actant.perform_batch``：Rust 批量快路径与混合条目回退。"""

    def test_rust_backed_batch_roundtrip(self) -> None:
        """全部条目为 Rust-backed：走 ``perform_batch_async`` 单次边界穿越。"""
        suffix = uuid.uuid4().hex
        key_a = f"pb-{suffix}-a".encode()
        key_b = f"pb-{suffix}-b".encode()
        with actant.Runtime():

            async def main():
                await actant.perform_batch(
                    [
                        ("Store", StoreReq(op="put", key=key_a, value=b"v1")),
                        ("Store", StoreReq(op="put", key=key_b, value=b"v2")),
                    ]
                )
                return await actant.perform_batch(
                    [
                        ("Store", StoreReq(op="get", key=key_a)),
                        ("Store", StoreReq(op="get", key=key_b)),
                    ]
                )

            results = asyncio.run(main())
        assert [bytes(value) for value in results] == [b"v1", b"v2"]

    def test_mixed_batch_falls_back_to_per_item(self) -> None:
        """含 Python handler 的条目不能走 Rust 批量：逐条分发。"""
        rt = actant.Runtime()
        rt.layer("MyPerform", kind="perform").chain(lambda x: f"py:{x}")
        with rt:

            async def main():
                return await actant.perform_batch(
                    [
                        ("Store", StoreReq(op="get", key=b"pb-missing")),
                        ("MyPerform", "a"),
                    ]
                )

            results = asyncio.run(main())
        assert results[0] is None
        assert results[1] == "py:a"

    def test_invalid_rust_request_is_isolated_per_item(self) -> None:
        """非法请求不得让整批失败：只影响自己的结果位置。"""
        with actant.Runtime():

            async def main():
                return await actant.perform_batch(
                    [
                        ("Store", StoreReq(op="get", key=b"pb-missing")),
                        ("Store", StoreReq(op="get", key="not-bytes")),
                    ]
                )

            results = asyncio.run(main())
        assert results[0] is None
        assert isinstance(results[1], Exception)

    def test_invalid_rust_request_is_isolated_per_item_sync(self) -> None:
        """同步路径与异步路径对非法请求的隔离语义一致。"""
        with actant.Runtime():
            results = actant.perform_batch(
                [
                    ("Store", StoreReq(op="get", key=b"pb-missing")),
                    ("Store", StoreReq(op="get", key="not-bytes")),
                ]
            )
        assert results[0] is None
        assert isinstance(results[1], Exception)


@pytest.mark.integration
class TestTopLevelGatherAdapts:
    def test_gather_in_async_context_returns_coroutine(self) -> None:
        """顶层 ``actant.gather`` 在 async 上下文返回协程，await 后得到结果。"""
        with actant.Runtime():
            a = _add.submit(1, 2)
            b = _add.submit(3, 4)

            async def _main() -> list[int]:
                pending = actant.gather(a, b)
                assert asyncio.iscoroutine(pending)
                return await pending

            assert asyncio.run(_main()) == [3, 7]
