"""工作流驱动实现。

驱动层把「驱动哪些工作流」与「以什么方式执行重放」分开：
:func:`actant.host_flows` 负责扫描 journal 并裁决工作流级超时，驱动
只决定执行策略。

- :class:`EventLoopDriver`：单个 event loop 承载全部 flow；重放闭包统一是协程，
  异步 flow 体直接 ``await``，同步 flow 体由重放入口交给 flow 体执行器。

`host_flows` 未显式传入驱动时使用 `EventLoopDriver`。
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import logging
import threading
from collections.abc import Callable, Coroutine
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from types import TracebackType
from typing import Any, Protocol

from actant.exceptions import ActantTimeoutError, InvalidStateError

_logger = logging.getLogger("actant.driver")


class FlowDriver(Protocol):
    """工作流重放的执行策略。

    扫描待驱动工作流、读取 invocation、跳过 ``continue_as_new`` 后代与裁决
    工作流级超时都属于 :func:`actant.host_flows`；驱动只执行给定的重放
    闭包，因此 journal 与重放语义不随驱动实现变化。
    """

    def spawn(
        self,
        workflow_id: str,
        run: Callable[[], Coroutine[Any, Any, Any]],
    ) -> bool:
        """执行或调度一次 ``workflow_id`` 的重放。

        Args:
            workflow_id: 本次重放的工作流 id，供实现排队、去重与诊断。
            run: 已绑定目标 Runtime 与 flow 定义的无参协程函数；同步 flow 的
                函数体由重放入口在 flow 体执行器中运行，驱动无需区分函数体
                声明。其异常按执行语义向调用方传播。

        Returns:
            ``True`` 表示本次调用接管了重放；``False`` 表示该工作流已在执行
            中（host loop 会重复扫描到未完成工作流，驱动负责去重）。

        Notes:
            实现可同步执行 ``run``（调用后 ``await`` 或 ``asyncio.run``），
            也可交给其他线程或事件循环。异步实现须保证
            :func:`actant.host_flows` 以 ``once=True`` 返回前本轮 ``run`` 已
            派发；调用方若要在同一 Runtime 上继续等待结果，必须调用
            :meth:`join`。
        """
        ...

    def join(self) -> None:
        """等待当前在飞的重放全部结束，并重抛首个未被宿主裁决的失败。

        工作流级超时（``ActantTimeoutError``）由 :func:`actant.host_flows`
        裁决为“跳过该工作流”，实现可自行吞掉；其余异常在此重抛。
        """
        ...

    def close(self) -> None:
        """收尾驱动：等待在飞重放结束并释放 loop。"""
        ...


class EventLoopDriver:
    """单个 event loop 承载全部 flow 重放。

    ``async def`` flow 在等待点 ``await`` 时只挂起协程，不占线程，因此内存与
    调度开销随并发数近似线性、但线程数恒定。同步 flow 体由重放入口在 flow 体
    执行器运行，不阻塞本 loop。

    生命周期：

    - 首次 :meth:`spawn` 时惰性创建 loop 线程（名为 ``actant-flow-driver``）；
    - :meth:`join` 等待在飞重放结束并重抛首个失败（工作流级超时由 host loop
      裁决，此处吞掉并记日志）；
    - :meth:`close` 先 :meth:`join`，再停止 loop。停止 Runtime 前必须调用，
      或使用 ``with EventLoopDriver() as driver:``。

    一个实例只应服务一个 Runtime 的 host loop。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._active: dict[str, concurrent.futures.Future[Any]] = {}
        self._error: BaseException | None = None
        self._closed = False

    def __enter__(self) -> EventLoopDriver:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def spawn(
        self,
        workflow_id: str,
        run: Callable[[], Coroutine[Any, Any, Any]],
    ) -> bool:
        """把 ``run`` 提交到 loop；重复的 ``workflow_id`` 返回 ``False``。"""
        loop = self._ensure_loop()
        with self._lock:
            if workflow_id in self._active:
                return False
            future = asyncio.run_coroutine_threadsafe(run(), loop)
            self._active[workflow_id] = future
        future.add_done_callback(partial(self._on_done, workflow_id))
        return True

    def join(self) -> None:
        """等待全部在飞重放结束；若有失败，首个异常在此重抛。"""
        while True:
            with self._lock:
                pending = list(self._active.items())
            if not pending:
                break
            for workflow_id, future in pending:
                try:
                    future.result()
                except ActantTimeoutError:
                    # 工作流级 deadline：orchestrator 已置终态，host loop 对
                    # 同类异常也是“跳过该工作流”。
                    _logger.warning(
                        "workflow %s exceeded its deadline during replay",
                        workflow_id,
                    )
                except BaseException as exc:
                    self._record_failure(workflow_id, exc)
                with self._lock:
                    if self._active.get(workflow_id) is future:
                        self._active.pop(workflow_id, None)
        with self._lock:
            error, self._error = self._error, None
        if error is not None:
            raise error

    def close(self) -> None:
        """等待在飞重放、停止 loop。重复调用为 no-op。

        ``join()`` 重抛首个重放失败时仍会完成清理：否则事件循环线程会泄漏。

        注意：同步 flow 体在 flow 体执行器中运行，``task.cancel()`` 取消不了
        已进入线程的同步函数——卡死的同步 flow 会让 ``join()`` 等到其自然
        结束（而非中止）。CLI 侧的 join 超时只是观测者超时，不会中断该等待。
        """
        try:
            self.join()
        finally:
            with self._lock:
                loop, thread = self._loop, self._loop_thread
                self._loop = None
                self._loop_thread = None
                self._closed = True
            if loop is not None:
                # loop 线程已退出（loop 已死）：stop 回调无处投递，线程本身
                # 即将/已经退出，跳过即可。
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(loop.stop)
            if thread is not None:
                thread.join(timeout=5.0)

    def _on_done(
        self,
        workflow_id: str,
        future: concurrent.futures.Future[Any],
    ) -> None:
        with self._lock:
            if self._active.get(workflow_id) is future:
                self._active.pop(workflow_id, None)
        # 完成回调可能先于 join() 把条目移出 in-flight 表；失败必须在此登记，
        # 否则 join() 只看到“空表”，异常被静默丢弃。
        try:
            exc = future.exception()
        except concurrent.futures.CancelledError:
            return
        if exc is not None and not isinstance(exc, ActantTimeoutError):
            self._record_failure(workflow_id, exc)

    def _record_failure(self, workflow_id: str, exc: BaseException) -> None:
        with self._lock:
            if self._error is None:
                self._error = exc
        _logger.error("workflow %s replay failed", workflow_id, exc_info=exc)

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        with self._lock:
            if self._closed:
                raise InvalidStateError("EventLoopDriver is closed")
            if self._loop is not None:
                return self._loop
            loop = asyncio.new_event_loop()
            thread = threading.Thread(
                target=self._loop_main,
                args=(loop,),
                name="actant-flow-driver",
                daemon=True,
            )
            self._loop = loop
            self._loop_thread = thread
            thread.start()
            return loop

    @staticmethod
    def _loop_main(loop: asyncio.AbstractEventLoop) -> None:
        # 同步 flow 体经 ``run_in_executor(None, ...)`` 落到本 loop 的默认执行器；
        # 线程懒创建，loop 关闭时统一回收，避免跨测试残留。
        loop.set_default_executor(
            ThreadPoolExecutor(max_workers=32, thread_name_prefix="actant-flow-body")
        )
        asyncio.set_event_loop(loop)
        try:
            loop.run_forever()
        finally:
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.run_until_complete(loop.shutdown_default_executor())
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()


def shutdown_driver(driver: FlowDriver) -> None:
    """收尾驱动：统一走 ``close()``。

    自定义驱动需实现 ``FlowDriver.close``；``EventLoopDriver`` 的实现为
    “等在飞重放结束、停止 loop”。``host_flows`` 与 CLI worker 关停共用本单点，
    不再靠 isinstance 分支决定收尾方法。
    """
    driver.close()


__all__ = [
    "EventLoopDriver",
    "FlowDriver",
    "shutdown_driver",
]
