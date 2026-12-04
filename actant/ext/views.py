"""通用扩展契约的不可变类型。

本模块只提供类型适配，不改变 Runtime 行为：

- :class:`NodeView`：把 ``Runtime.peers()`` / ``route_policy`` 候选字典归一化为
  稳定视图；
- :class:`PlacementContext`：把 ``route_policy`` 的上下文字典归一化；
- :class:`PlacementDecision`：把放置结果转换为 Rust ``RoutePolicy`` 能接受的
  返回形状。

这些类型刻意不包含任何业务领域名词；具体策略由调用方实现。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Literal


def _freeze_str_map(value: Mapping[str, Any] | None) -> Mapping[str, str]:
    """复制并冻结字符串映射，避免外部修改影响视图。"""
    return MappingProxyType({str(key): str(item) for key, item in (value or {}).items()})


class _ResourceView:
    """剩余容量视图：缺失键读作 ``0``，与 ``where`` 求值语义一致。

    只实现下标读取：``where`` 编译器只接受 ``n.resources["键"]``，其余字典
    方法（``get`` / 迭代 / ``len``）在条件里写不出来，实现它们只会让两处语义
    看起来可以互换。
    """

    __slots__ = ("_data",)

    def __init__(self, data: Mapping[str, int]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> int:
        return self._data.get(key, 0)

    def __repr__(self) -> str:
        return f"_ResourceView({self._data!r})"


def _freeze_int_map(value: Mapping[str, Any] | None) -> Mapping[str, int]:
    """复制并冻结整数映射。"""
    return MappingProxyType({str(key): int(item) for key, item in (value or {}).items()})


@dataclass(frozen=True)
class NodeView:
    """节点视图。

    字段是 ``Runtime.peers()`` 与 ``route_policy`` 候选的并集；缺失字段使用
    中性默认值。``available_quotas`` 表示剩余容量，不是总容量。

    标签支持属性式读取（``node.gpu`` 等价 ``node.labels.get("gpu", "")``，
    缺失读作 ``""``；``node.resources["gpu"]`` 读剩余容量，缺失读作 ``0``），
    与 ``where`` 条件的求值语义一致：把本类型实例直接喂给 ``@task(where=...)``
    的 callable 即可离线复算放置条件。``task.where_expr`` 是 wire 数据，
    Python 侧不提供它的求值器。
    """

    node_id: str
    labels: Mapping[str, str] = field(default_factory=dict)
    available_slots: int = 0
    max_slots: int = 0
    last_heartbeat_ms: int = 0
    endpoint: str | None = None
    role: str = ""
    draining: bool = False
    available_quotas: Mapping[str, int] = field(default_factory=dict)
    os: str = ""
    arch: str = ""

    @property
    def resources(self) -> _ResourceView:
        """命名资源剩余容量：缺失键读作 ``0``（与 where 求值语义一致）。"""
        return _ResourceView(self.available_quotas)

    def __getattr__(self, name: str) -> Any:
        # dunder 探测（copy / pickle / 协议钩子）必须拿到 AttributeError：回落成
        # 空串会让 ``copy.copy`` 把字符串当钩子调用。标签键不会是 dunder。
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        # 属性式读取：dataclass 字段与 property 优先；``id`` / ``slots`` 映射
        # 到对应字段（与 where 的 node.id / node.slots 同名同型）；其余未命中
        # 名字回落到标签表（缺失读作 ""，与 where 求值语义一致）。
        if name == "id":
            return self.node_id
        if name == "slots":
            return self.available_slots
        return str(self.labels.get(name, ""))

    @classmethod
    def from_peer(cls, peer: Mapping[str, Any]) -> NodeView:
        """从 ``Runtime.peers()`` 的一项构造视图。"""
        return cls._from_mapping(peer, endpoint_key="endpoint")

    @classmethod
    def from_route_candidate(cls, candidate: Mapping[str, Any]) -> NodeView:
        """从 ``route_policy`` 的候选字典构造视图。"""
        return cls._from_mapping(candidate, endpoint_key="endpoint_addr")

    @classmethod
    def _from_mapping(cls, value: Mapping[str, Any], *, endpoint_key: str) -> NodeView:
        """两个来源字段名只有地址键不同，其余映射保持单份。"""
        raw_platform = value.get("platform")
        platform_map = raw_platform if isinstance(raw_platform, Mapping) else {}
        return cls(
            node_id=str(value.get("node_id", "")),
            labels=_freeze_str_map(value.get("labels")),
            available_slots=int(value.get("available_slots", 0)),
            max_slots=int(value.get("max_slots", 0)),
            last_heartbeat_ms=int(value.get("last_heartbeat_ms", 0)),
            endpoint=_optional_str(value.get(endpoint_key)),
            role=str(value.get("role", "")),
            draining=bool(value.get("draining", False)),
            available_quotas=_freeze_int_map(value.get("available_quotas")),
            os=str(platform_map.get("os", "")),
            arch=str(platform_map.get("arch", "")),
        )


@dataclass(frozen=True)
class PlacementContext:
    """放置上下文的稳定视图，对应 ``route_policy`` 的第一个参数。

    这里只承载**数据**：策略据此决定"往哪放"。任务自身的放置声明（``where`` /
    ``needs``）不在此暴露——它的判定由引擎统一完成（路由过滤 + 执行节点准入），
    策略不需要、也无法在 Python 侧等价复算。策略弃权（返回 ``None``）即交回内置
    策略。
    """

    local_role: str
    local_draining: bool
    local_available_slots: int
    heartbeat_ttl_ms: int
    local_labels: Mapping[str, str] = field(default_factory=dict)
    local_available_quotas: Mapping[str, int] = field(default_factory=dict)
    #: 本地最大并发槽位。``0`` 表示提交专用节点（与“暂时满载”区分）。
    local_max_slots: int = 0
    #: 本节点 ID（策略需要知道自己是谁时用：日志、与候选比较、优先本地）。
    local_node_id: str = ""

    @classmethod
    def from_route_context(cls, ctx: Mapping[str, Any]) -> PlacementContext:
        """从 ``route_policy`` 的上下文字典构造视图。"""
        return cls(
            local_role=str(ctx.get("local_role", "")),
            local_draining=bool(ctx.get("local_draining", False)),
            local_available_slots=int(ctx.get("local_available_slots", 0)),
            heartbeat_ttl_ms=int(ctx.get("heartbeat_ttl_ms", 0)),
            local_labels=_freeze_str_map(ctx.get("local_labels")),
            local_available_quotas=_freeze_int_map(ctx.get("local_available_quotas")),
            local_max_slots=int(ctx.get("local_max_slots", 0)),
            local_node_id=str(ctx.get("local_node_id", "")),
        )


@dataclass(frozen=True)
class PlacementDecision:
    """放置决策。

    ``kind`` 的语义与 Rust ``RoutePolicy`` 可返回的决策对齐：

    - ``"auto"``：弃权，交回内置策略；
    - ``"local"``：选择本节点；
    - ``"remote"``：选择候选中的某个节点，必须提供 ``node_id``；
    - ``"defer"``：暂不放置，``reason`` 会进入 Rust 的 Defer 原因。

    Rust 侧另有引擎内部的 ``Reject``（放置声明非法，直接终结任务），
    不经过策略，也不在本类型的取值范围内。
    """

    kind: Literal["auto", "local", "remote", "defer"]
    node_id: str | None = None
    reason: str = ""

    def __post_init__(self) -> None:
        if self.kind not in {"auto", "local", "remote", "defer"}:
            raise ValueError(f"unknown placement decision kind: {self.kind!r}")
        if self.kind == "remote" and not self.node_id:
            raise ValueError("remote placement decision requires node_id")

    @classmethod
    def auto(cls) -> PlacementDecision:
        """弃权，交回内置策略。"""
        return cls("auto")

    @classmethod
    def local(cls) -> PlacementDecision:
        """选择本节点。"""
        return cls("local")

    @classmethod
    def remote(cls, node_id: str) -> PlacementDecision:
        """选择指定候选节点。"""
        return cls("remote", node_id=node_id)

    @classmethod
    def defer(cls, reason: str = "") -> PlacementDecision:
        """暂不放置。"""
        return cls("defer", reason=reason)

    def to_route_reply(self) -> str | tuple[str, str] | None:
        """转换为 ``route_policy`` callable 的返回形状。"""
        if self.kind == "auto":
            return None
        if self.kind == "local":
            return "local"
        if self.kind == "remote":
            return ("remote", str(self.node_id))
        return ("defer", self.reason or "deferred by extension")


def _optional_str(value: Any) -> str | None:
    """把可选值转为 ``str | None``，空字符串视为无值。"""
    if value is None:
        return None
    text = str(value)
    return text or None
