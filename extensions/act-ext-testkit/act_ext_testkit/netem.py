"""弱网模拟：能力边界明确的**控制面语义近似**。

Actant 没有暴露 TCP 层整形接口，因此本模块不假装能设置内核 ``tc netem``。
它把网络参数映射到集群已有的故障原语：

============  ==========================================================
参数           语义映射
============  ==========================================================
latency/jitter 周期性 ``pause_heartbeat``（每个 tick 暂停心跳）
loss           按概率把有向链路 ``partition`` 一小段时间后 ``heal``
reorder        与 loss 合并为"乱序即重传/重连"的近似（文档化为近似）
duplicate      **不支持**（无法在控制面复制消息）→ 明确抛错
bandwidth      **不支持**（无法限速）→ 明确抛错
============  ==========================================================

不支持的能力绝不静默降级：构造/校验阶段直接抛 ``NetemUnsupported``。
需要真实内核级弱网时，在容器/虚拟机层使用 ``tc``/``toxiproxy``，再以
``NetworkProfile`` 仅作参数记录。
"""

from __future__ import annotations

import hashlib
import json
import random
import threading
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any

from .contract import NetworkFidelity
from .faults import FaultRun, FaultScript, Heal, Partition, PauseHeartbeat

if TYPE_CHECKING:
    from .cluster import TestCluster


class NetemError(RuntimeError):
    """弱网模拟参数或生命周期错误。"""


class NetemUnsupported(NetemError):
    """请求的网络参数无法在控制面语义层表达。"""


@dataclass(frozen=True)
class NetworkProfile:
    """弱网参数（单位：毫秒 / 比例 / kbps）。

    ``loss``/``duplicate``/``reorder`` 取值 ``[0, 1]``。
    """

    latency_ms: int = 0
    jitter_ms: int = 0
    loss: float = 0.0
    duplicate: float = 0.0
    reorder: float = 0.0
    bandwidth_kbps: int = 0

    def __post_init__(self) -> None:
        if self.latency_ms < 0 or self.jitter_ms < 0:
            raise ValueError("latency_ms and jitter_ms must be non-negative")
        for name in ("loss", "duplicate", "reorder"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be in [0, 1]")
        if self.bandwidth_kbps < 0:
            raise ValueError("bandwidth_kbps must be non-negative")

    def semantic_unsupported(self) -> list[str]:
        """控制面语义层无法表达的参数名（与 ``SemanticNetem.supports`` 同源）。"""
        unsupported: list[str] = []
        if self.duplicate > 0:
            unsupported.append("duplicate")
        if self.bandwidth_kbps > 0:
            unsupported.append("bandwidth_kbps")
        return unsupported

    def ensure_semantic(self) -> None:
        """校验是否可由控制面语义近似表达。"""
        unsupported = self.semantic_unsupported()
        if unsupported:
            raise NetemUnsupported(
                "cannot emulate "
                + ", ".join(unsupported)
                + " at the control plane; use OS/container-level shaping "
                "(tc netem / toxiproxy) and keep this profile as metadata"
            )

    @property
    def effective_drop(self) -> float:
        """loss + reorder 的近似丢包率（上限 1.0）。"""
        return min(1.0, self.loss + self.reorder)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def describe(self) -> str:
        return (
            f"latency={self.latency_ms}ms jitter={self.jitter_ms}ms "
            f"loss={self.loss:.2f} reorder={self.reorder:.2f}"
        )


@dataclass(frozen=True)
class NetemAction:
    """一条确定性弱网动作。"""

    at_s: float
    kind: str
    source: str = ""
    target: str = ""
    node: str = ""
    ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_schedule(
    profile: NetworkProfile,
    nodes: list[str],
    *,
    duration_s: float,
    tick_s: float = 0.5,
    seed: int = 0,
    down_s: float = 0.1,
) -> list[NetemAction]:
    """生成确定性的弱网动作序列（不执行）。

    相同 ``(profile, nodes, duration_s, tick_s, seed)`` → 相同序列与指纹。
    """
    profile.ensure_semantic()
    if not nodes:
        raise ValueError("nodes must be non-empty")
    if tick_s <= 0 or duration_s <= 0:
        raise ValueError("tick_s and duration_s must be positive")
    if down_s <= 0:
        raise ValueError("down_s must be positive")
    rng = random.Random(seed)
    ordered = sorted(set(nodes))
    actions: list[NetemAction] = []
    ticks = int(duration_s / tick_s)
    drop = profile.effective_drop
    for tick in range(ticks):
        at = tick * tick_s
        if profile.latency_ms or profile.jitter_ms:
            for node in ordered:
                delay = profile.latency_ms
                if profile.jitter_ms:
                    delay += rng.randint(0, profile.jitter_ms)
                actions.append(NetemAction(at, "heartbeat_delay", node=node, ms=delay))
        if drop > 0:
            for source in ordered:
                for target in ordered:
                    if source == target:
                        continue
                    if rng.random() < drop:
                        actions.append(NetemAction(at, "partition", source=source, target=target))
                        heal_at = at + down_s
                        if heal_at <= duration_s:
                            actions.append(
                                NetemAction(heal_at, "heal", source=source, target=target)
                            )
    return sorted(actions, key=lambda a: (a.at_s, a.kind, a.source, a.target, a.node))


def schedule_fingerprint(actions: list[NetemAction]) -> str:
    """动作序列指纹。"""
    payload = json.dumps([a.to_dict() for a in actions], sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class SemanticNetem:
    """控制面弱网模拟器。

    用法::

        netem = SemanticNetem(cluster, NetworkProfile(latency_ms=300, loss=0.1), seed=7)
        netem.start(duration_s=5).wait(timeout_s=10)

    同时实现 :class:`act_ext_testkit.contract.NetworkFabric`：``apply`` 在
    后台启动模拟，``clear`` 恢复心跳。
    """

    fidelity = NetworkFidelity.SEMANTIC
    controls_links = False

    def __init__(
        self,
        cluster: TestCluster,
        profile: NetworkProfile,
        *,
        nodes: list[str] | None = None,
        seed: int = 0,
        tick_s: float = 0.5,
        down_s: float = 0.1,
    ) -> None:
        profile.ensure_semantic()
        self._cluster = cluster
        self.profile = profile
        self._nodes = list(nodes if nodes is not None else _cluster_node_names(cluster))
        self.seed = seed
        self.tick_s = tick_s
        self.down_s = down_s
        self._active: NetemRun | None = None

    @property
    def nodes(self) -> list[str]:
        return list(self._nodes)

    def supports(self, profile: NetworkProfile) -> set[str]:
        """返回控制面语义层无法表达的参数名（判据单源 ``NetworkProfile``）。"""
        return set(profile.semantic_unsupported())

    def apply(self, profile: NetworkProfile, *, duration_s: float | None = None) -> None:
        if duration_s is None:
            raise NetemError(
                "SemanticNetem.apply requires duration_s; control-plane shaping "
                "is schedule-based, not a persistent kernel qdisc"
            )
        self.profile = profile
        self._active = self.start(duration_s=duration_s, background=True)

    def clear(self) -> None:
        if self._active is not None:
            self._active.stop()
            self._active = None

    def partition(self, source: str, target: str) -> None:
        self._cluster.partition(source, target)

    def heal(self, source: str, target: str) -> None:
        self._cluster.heal(source, target)

    def schedule(self, duration_s: float) -> list[NetemAction]:
        return build_schedule(
            self.profile,
            self._nodes,
            duration_s=duration_s,
            tick_s=self.tick_s,
            seed=self.seed,
            down_s=self.down_s,
        )

    def fingerprint(self, duration_s: float) -> str:
        return schedule_fingerprint(self.schedule(duration_s))

    def to_script(self, duration_s: float) -> FaultScript:
        """把动作序列翻译为 ``FaultScript``（可审计、可复用）。"""
        script = FaultScript(seed=self.seed)
        for action in self.schedule(duration_s):
            if action.kind == "heartbeat_delay":
                script.add(PauseHeartbeat(action.node, action.ms, at_s=action.at_s))
            elif action.kind == "partition":
                script.add(Partition(action.source, action.target, at_s=action.at_s))
            elif action.kind == "heal":
                script.add(Heal(action.source, action.target, at_s=action.at_s))
            else:  # pragma: no cover - build_schedule 只产生上述三种
                raise NetemError(f"unknown netem action: {action.kind!r}")
        return script

    def start(self, *, duration_s: float, background: bool = True) -> NetemRun:
        """开始弱网模拟。

        返回的 :class:`NetemRun` 负责收尾：恢复心跳并 heal 本次 schedule 中的
        全部分区对。``background=True`` 时启动守护线程在 FaultRun 自然结束后
        自动 ``restore``——调用方丢弃句柄也不会留下停摆的心跳或残留分区；
        调用方自行 ``wait``/``stop`` 时 restore 幂等兜底。
        """
        script = self.to_script(duration_s)
        run = script.run(self._cluster, background=True)
        handle = NetemRun(run, self._cluster, list(self._nodes))
        if background:
            watchdog = threading.Thread(
                target=handle.restore_when_finished,
                name="testkit-netem-restore",
                daemon=True,
            )
            watchdog.start()
        else:
            handle.wait(timeout_s=duration_s + 10.0)
        return handle


class NetemRun:
    """弱网模拟句柄（组合 ``FaultRun`` 并负责收尾恢复）。"""

    def __init__(self, run: FaultRun, cluster: TestCluster, nodes: list[str]) -> None:
        self._run = run
        self._cluster = cluster
        self._nodes = nodes
        self._restored = False
        # 后台守护线程（restore_when_finished）里的 restore 异常只能进
        # threading excepthook——调用方无法感知恢复失败。存到句柄上供查询。
        self.restore_error: BaseException | None = None

    @property
    def applied(self) -> list[Any]:
        return self._run.applied

    @property
    def errors(self) -> list[Any]:
        return self._run.errors

    @property
    def finished(self) -> bool:
        return self._run.finished

    def wait(self, *, timeout_s: float | None = None) -> None:
        try:
            self._run.wait(timeout_s=timeout_s)
            # FaultRun 默认 strict=False：注入失败只进 errors 而不抛错。等待方
            # 必须感知，否则「未注入」会被当成一次成功的弱网实验。
            errors = self.errors
            if errors:
                fault, error = errors[0]
                raise NetemError(
                    f"netem fault {fault.to_dict()} failed: {error}"
                ) from error
        finally:
            self.restore()

    def stop(self) -> None:
        self._run.stop()
        self.restore()

    def restore(self) -> None:
        """恢复所有节点的正常心跳与分区（幂等）。

        提前 ``stop()`` 会中止 FaultRun，计划中未执行的 ``Heal`` 动作永不发生
        ——只恢复心跳会留下单向分区残留。因此对本次 schedule 中实际注入过的
        全部分区对做反向 heal（heal 幂等，已恢复的对重复调用无副作用）。
        """
        if self._restored:
            return
        self._restored = True
        errors: list[BaseException] = []
        for node in self._nodes:
            try:
                self._cluster.pause_heartbeat(node, 0)
            except Exception as exc:  # 节点可能已被 kill；记录后继续恢复其余节点
                errors.append(exc)
        partitions: set[tuple[str, str]] = set()
        for fault in self._run.applied:
            d = fault.to_dict()
            if d.get("kind") == "partition":
                partitions.add((str(d["source"]), str(d["target"])))
        for source, target in partitions:
            try:
                self._cluster.heal(source, target)
            except Exception as exc:  # 已 kill 的节点对可能无法 heal；记录后继续
                errors.append(exc)
        if errors:
            raise NetemError(f"failed to restore netem on {len(errors)} target(s): {errors[0]}")

    def restore_when_finished(self) -> None:
        """阻塞等待 FaultRun 自然结束后自动恢复（供后台守护线程调用）。

        恢复失败不抛出（daemon 线程里抛出只剩 excepthook 打 stderr），记入
        :attr:`restore_error` 供调用方在 ``wait`` / 收尾断言时检查。
        """
        try:
            self._run.wait()
        finally:
            try:
                self.restore()
            except BaseException as exc:
                self.restore_error = exc


def shaping_supported() -> tuple[bool, str]:
    """当前环境是否支持 OS 级整形（Linux ``tc`` 或 macOS dummynet）。"""
    import os
    import platform
    import shutil

    system = platform.system()
    if system == "Darwin":
        if shutil.which("dnctl") is None or shutil.which("pfctl") is None:
            return (False, "macOS dummynet needs 'dnctl' and 'pfctl' on PATH")
        if not os.path.exists("/dev/pf") or os.geteuid() != 0:
            return (False, "macOS dummynet requires root; see DnctlFabric")
        return (True, "macOS dummynet available; see DnctlFabric for port wiring")
    if system != "Linux":
        return (
            False,
            "OS-level traffic shaping requires Linux 'tc' or macOS dummynet; "
            "use CommandFabric or SemanticNetem",
        )
    if shutil.which("tc") is None:
        return (
            False,
            "the 'tc' binary is not on PATH; install iproute2 or use SemanticNetem",
        )
    return (True, "tc netem available")


def _cluster_node_names(cluster: TestCluster) -> list[str]:
    names = getattr(cluster, "node_names", None)
    if callable(names):
        return list(names())
    return list(getattr(cluster, "names", []))
