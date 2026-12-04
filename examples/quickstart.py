"""快速开始：``Runtime`` 与三种 effect 原语。

演示 ``ask``（逆序决策）、``emit``（顺序多播）与 Runtime 生命周期。
放置类策略由 Rust ``RoutePolicy`` / ``Scheduler`` 承担，这里只演示自定义
capability；更完整的 handler 链见 ``examples/custom_capability.py``。

运行::

    uv run python examples/quickstart.py
"""

from __future__ import annotations

from dataclasses import dataclass, field

from actant import Runtime, emit
from actant.effects import ask, impossible
from actant.exceptions import InternalError, InvalidStateError


# 自定义 capability 的 payload 属于调用方：核心不预置业务语义类型。
@dataclass
class RouteRequest:
    task_name: str
    peers: list[str] = field(default_factory=list)
    labels: list[str] = field(default_factory=list)


@dataclass
class ScheduleRequest:
    workflow_id: str
    pending: list[str] = field(default_factory=list)


@dataclass
class RetryRequest:
    task_id: str
    attempt: int
    last_error: str
    max_retries: int


def main() -> None:
    # ``Runtime()`` 直接构造：Rust 侧已内置数据面默认策略，
    # Python 层不再注册路由/调度/重试 handler。
    with Runtime() as rt:
        print("=== ask 决策型（用户自定义 capability）===")

        # 自定义路由 capability：后注册的 handler 在 ask 中优先决策。
        rt.layer("MyRouter", "ask").chain(
            lambda ctx: "dedicated-node" if "gpu" in ctx.labels else None
        )
        route = ask(
            "MyRouter",
            RouteRequest(task_name="train", peers=["a", "b"], labels=["gpu"]),
        )
        print(f"  routing(label=gpu)          -> {route}")

        # 自定义 handler 弃权（None）时继续向前查找；无 handler 则返回 None。
        route = ask("MyRouter", RouteRequest(task_name="etl", peers=["a", "b"]))
        print(f"  routing(no gpu)             -> {route}")
        # 自定义调度 capability。
        rt.layer("MyScheduler", "ask").chain(
            lambda ctx: ctx.pending[0] if ctx.pending else None
        )
        nxt = ask(
            "MyScheduler",
            ScheduleRequest(workflow_id="wf-1", pending=["t1", "t2", "t3"]),
        )
        print(f"  scheduling(FIFO)            -> {nxt}")

        # 自定义重试 capability。
        rt.layer("MyRetry", "ask").chain(
            lambda ctx: True if ctx.attempt < ctx.max_retries else None
        )
        print(
            "  retry(attempt=0, max=3)     -> "
            f"{ask('MyRetry', RetryRequest('t', 0, 'boom', 3))}"
        )
        print(
            "  retry(attempt=3, max=3)     -> "
            f"{ask('MyRetry', RetryRequest('t', 3, 'boom', 3))}"
        )

        print("\n=== emit 反应型（自定义 capability）===")
        # 内置 lifecycle capability（TaskLifecycle 等）是纯 Python emit（无
        # Rust 事件总线），由引擎结果路径发布。这里用自定义 capability 演示
        # emit 多播语义。
        audit: list[str] = []
        rt.layer("Audit", "emit").chain(lambda e: audit.append(f"stdout:{e['action']}"))
        rt.layer("Audit", "emit").chain(lambda e: audit.append(f"metric:{e['user']}"))
        emit("Audit", {"action": "login", "user": "alice"})
        emit("Audit", {"action": "logout", "user": "bob"})
        for line in audit:
            print(f"  {line}")

        print("\n=== 运行时查询 ===")
        print(f"  capabilities: {sorted(rt.capabilities)}")
        print(f"  MyRouter handlers: {len(rt.handlers('MyRouter'))}")
        print(f"  Audit handlers:    {len(rt.handlers('Audit'))}")

    # 退出 with 块后 Runtime 已 stop，此时调用 ask 会得到明确错误。
    print("\n=== 退出后的错误路径 ===")
    try:
        ask("MyRouter", RouteRequest(task_name="x"))
    except InvalidStateError as exc:
        print(f"  预期错误 (InvalidStateError): {exc}")

    # impossible() 用于标记"此 effect 必须有 handler 处理"的不可达分支。
    try:
        impossible("此处不应到达")
    except InternalError as exc:
        print(f"  impossible() (InternalError): {exc}")


if __name__ == "__main__":
    main()
