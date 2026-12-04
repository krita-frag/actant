"""协议数据 → 展示模型的纯投影层。

本模块不做 I/O：输入是服务协议 v1 返回的 ``dict`` / ``bytes``，输出是可直接
渲染的数据与文本。容忍规则与 journal 契约一致——**未知 kind、缺失字段一律
降级展示，不抛错**（kind 是开放集合，服务端可随时新增）。

状态字符串口径：协议快照的 ``state`` 字段为首字母大写的 phase（如
``"Completed"``）；本模块统一规范化为小写 type 再映射展示名，映射表镜像
引擎的流程 phase 展示名（Pending/Running/Completed/Failed/Cancelled）。
扩展包不依赖核心内部模块，表在此处显式声明，两处语义须保持一致。
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, cast

from act_ext_service.contracts import (
    TERMINAL_STATE_TYPES,
    decode_signal_payload,
    discover_wait_points,
    normalize_state,
    parse_submit_args,
)

__all__ = [
    "JournalLine",
    "NodeRow",
    "TaskRow",
    "WorkflowRow",
    "cluster_node_rows",
    "compute_anchor_index",
    "decode_signal_payload",
    "discover_wait_points",
    "error_headline",
    "format_duration",
    "parse_submit_args",
    "payload_preview",
    "progress_text",
    "state_glyph",
    "state_label",
    "state_severity",
    "state_style",
    "state_type",
]

#: 终态 type 集合（小写口径）；权威源在 ``act_ext_service.contracts``。
TERMINAL_TYPES = TERMINAL_STATE_TYPES

#: 流程 phase 展示名；未知 phase 回退为首字母大写原值。
_FLOW_LABELS = {
    "pending": "Pending",
    "running": "Running",
    "completed": "Completed",
    "failed": "Failed",
    "cancelled": "Cancelled",
}

#: type → (glyph, rich style)。
_STATE_DISPLAY: dict[str, tuple[str, str]] = {
    "pending": ("…", "dim"),
    "running": ("▸", "cyan"),
    "completed": ("✓", "green"),
    "failed": ("✗", "red"),
    "cancelled": ("⊘", "yellow"),
    "unknown": ("?", "magenta"),
}

#: 排序严重度：问题优先，终态成功垫底。
_SEVERITY = {"failed": 0, "cancelled": 1, "running": 2, "pending": 3, "completed": 4}

#: 已知 journal kind → 渲染 glyph；未知 kind 按原文灰显。
_KIND_GLYPHS: dict[str, str] = {
    "submitted": "★",
    "started_at": "▶",
    "started": "▶",
    "node_added": "+",
    "task_dispatched": "→",
    "task_running": "⟳",
    "task_completed": "✓",
    "task_failed": "✗",
    "task_cancelled": "⊘",
    "wait_point_registered": "⏸",
    "signal_received": "⚡",
    "timer_fired": "⏱",
    "context_value": "ctx",
    "recovered": "↺",
    "nodes_sealed": "▪",
    "deadline_set": "⏱",
    "completed": "◉",
    "failed": "✗",
    "cancelled": "⊘",
    "evicted": "⌫",
}

_KIND_STYLES: dict[str, str] = {
    "task_completed": "green",
    "completed": "green",
    "task_failed": "red",
    "failed": "red",
    "task_cancelled": "yellow",
    "cancelled": "yellow",
    "wait_point_registered": "cyan",
    "signal_received": "cyan",
}


_ERROR_KIND_PREFIX = "[actant:"


def _error_kind(error: str) -> str:
    """解析 ``[actant:KIND] message`` 前缀的 kind；无前缀回退 ``task``。

    口径镜像引擎错误编码；扩展包不依赖核心内部模块，解析在此处独立实现。
    """
    if not error.startswith(_ERROR_KIND_PREFIX):
        return "task"
    end = error.find("]", len(_ERROR_KIND_PREFIX))
    if end < 0:
        return "task"
    return error[len(_ERROR_KIND_PREFIX) : end]


def state_type(raw: Any) -> str:
    """协议 phase 字符串 → 小写 type；空值/未知值不抛错。"""
    return cast(str, normalize_state(raw))


def state_label(raw: Any) -> str:
    """type → 人类可读展示名；未知 type 首字母大写原样回退。"""
    kind = state_type(raw)
    return _FLOW_LABELS.get(kind, kind.capitalize())


def state_glyph(raw: Any) -> str:
    """type → 单字符状态符号。"""
    return _STATE_DISPLAY.get(state_type(raw), _STATE_DISPLAY["unknown"])[0]


def state_style(raw: Any) -> str:
    """type → rich style 名（用于 Text/Textual 着色）。"""
    return _STATE_DISPLAY.get(state_type(raw), _STATE_DISPLAY["unknown"])[1]


def state_severity(raw: Any) -> int:
    """type → 排序严重度（问题优先）；未知 type 排最后。"""
    return _SEVERITY.get(state_type(raw), len(_SEVERITY))


def progress_text(succeeded: Any, total: Any) -> str:
    """成功计数 → ``succeeded/total`` 文本；缺失计数降级为 ``?``。"""
    ok = succeeded if isinstance(succeeded, int) and not isinstance(succeeded, bool) else None
    all_ = total if isinstance(total, int) and not isinstance(total, bool) else None
    if ok is None and all_ is None:
        return "?/?"
    return f"{ok if ok is not None else '?'}/{all_ if all_ is not None else '?'}"


def format_duration(start_ns: int | None, end_ns: int | None) -> str:
    """纳秒区间 → ``HH:MM:SS``；任一端缺失显示 ``—``。"""
    if start_ns is None or end_ns is None or end_ns < start_ns:
        return "—"
    seconds = max((end_ns - start_ns) // 1_000_000_000, 0)
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def error_headline(text: Any, width: int = 40) -> str:
    """错误文本 → 单行截断摘要（换行折疊、超宽截断）。"""
    if not text:
        return ""
    flat = " ".join(str(text).split())
    if len(flat) <= width:
        return flat
    return flat[: max(width - 1, 1)] + "…"


def timeline_positions(
    lines: list[JournalLine], track_width: int, now_ns: int | None = None
) -> list[tuple[str, int]]:
    """journal 事件 → 时间线行 ``(带格刻度的行文本, 事件落点列)``。

    时间跨度取首末事件（单事件/零跨度时落点为 0）；落点列按 ``track_width``
    等比映射并 clamp 到界内。``now_ns`` 供活跃工作流延伸到当前时刻，
    ``None`` 即以末事件为终点。
    """
    if not lines:
        return []
    if now_ns is None:
        now_ns = lines[-1].ts_ns
    start = min((line.ts_ns for line in lines), default=0)
    span = max(now_ns - start, 0)
    rows: list[tuple[str, int]] = []
    max_column = max(track_width - 1, 0)
    for line in lines:
        offset = line.ts_ns - start if span else 0
        column = round(offset / span * max_column) if span > 0 else 0
        rows.append((line.render(), min(max(column, 0), max_column)))
    return rows


def _elide_middle(text: str, width: int) -> str:
    """超宽 id 中间省略（保留首尾，id 的区分度在首尾）。"""
    if len(text) <= width:
        return text
    keep = max(width - 1, 3)
    head, tail = keep // 2, keep - keep // 2
    return f"{text[:head]}…{text[len(text) - tail :]}"


def payload_preview(payload: Any) -> str:
    """journal/state 载荷 → 大小与头部预览文本；无载荷返回空串。"""
    if payload is None:
        return ""
    if isinstance(payload, str):
        return f"str {len(payload.encode('utf-8', errors='replace'))}B"
    raw = bytes(payload)
    if not raw:
        return "0B"
    return f"{len(raw)}B {raw[:8].hex()}"


@dataclass(frozen=True)
class JournalLine:
    """单条 journal 事件的展示投影。"""

    seq: int
    ts_ns: int
    kind: str
    task_id: str = ""
    wait_key: str = ""
    condition: str = ""
    error: str = ""
    payload_size: int = -1
    known_kind: bool = True

    @classmethod
    def from_event(cls, event: dict[str, Any]) -> JournalLine:
        """容忍缺失字段与未知 kind；载荷只取大小，不解码语义。"""
        raw_kind = event.get("kind")
        kind = str(raw_kind) if raw_kind is not None else "<undecoded>"
        payload = event.get("payload")
        size = len(bytes(payload)) if isinstance(payload, (bytes, bytearray)) else -1
        return cls(
            seq=int(event.get("seq") or 0),
            ts_ns=int(event.get("timestamp_ns") or 0),
            kind=kind,
            task_id=str(event.get("task_id") or ""),
            wait_key=str(event.get("wait_key") or ""),
            condition=str(event.get("condition") or ""),
            error=error_headline(event.get("error")),
            payload_size=size,
            known_kind=kind in _KIND_GLYPHS,
        )

    def render(self) -> str:
        """单行文本（无着色）；调用方再按 :attr:`kind` 着色。"""
        glyph = _KIND_GLYPHS.get(self.kind, "·")
        parts = [f"#{self.seq}", glyph, self.kind]
        if self.task_id:
            parts.append(f"task={_elide_middle(self.task_id, 28)}")
        if self.wait_key:
            parts.append(f"key={self.wait_key}")
        if self.condition:
            parts.append(f"cond={self.condition}")
        if self.error:
            parts.append(f"err={self.error}")
        if self.payload_size >= 0:
            parts.append(f"bytes={self.payload_size}")
        return "  ".join(parts)

    @property
    def style(self) -> str:
        """整行 rich style；未知 kind 灰显。"""
        if not self.known_kind:
            return "dim"
        return _KIND_STYLES.get(self.kind, "")


@dataclass(frozen=True)
class TaskRow:
    """工作流内单个任务节点的展示投影。"""

    task_id: str
    label: str
    state: str
    attempt: int
    retry_count: int
    error: str

    @classmethod
    def from_task(cls, task_id: str, task: dict[str, Any]) -> TaskRow:
        """容忍缺失字段；state 展示名含 Retrying/Crashed 子态。

        崩溃判据镜像引擎的错误编码约定（``[actant:KIND] message`` 前缀）：
        ``kind=worker`` 判为 Crashed，其余失败为 Failed。
        """
        raw_state = state_type(task.get("state"))
        error = str(task.get("error") or "")
        label = _FLOW_LABELS.get(raw_state, raw_state.capitalize())
        if raw_state == "failed":
            label = "Crashed" if _error_kind(error) == "worker" else "Failed"
        elif raw_state == "running" and int(task.get("retry_count") or 0) > 0:
            label = "Retrying"
        return cls(
            task_id=task_id,
            label=str(task.get("name") or "") or task_id,
            state=label,
            attempt=int(task.get("attempt") or 0),
            retry_count=int(task.get("retry_count") or 0),
            error=error_headline(error),
        )


_WORKER_LABELS = {
    "healthy": "Ready",
    "draining": "Draining",
    "stopped": "Stopped",
}


def _mapping_text(value: Any) -> str:
    if not isinstance(value, dict) or not value:
        return "—"
    return ", ".join(f"{key}={value[key]}" for key in sorted(value, key=str))


def _heartbeat_age(last_heartbeat_ms: Any) -> str:
    if not isinstance(last_heartbeat_ms, int) or last_heartbeat_ms <= 0:
        return "—"
    age_ms = max(int(time.time() * 1000) - last_heartbeat_ms, 0)
    if age_ms < 1000:
        return f"{age_ms}ms"
    return f"{age_ms / 1000:.1f}s"


def _platform_text(value: Any) -> str:
    if not isinstance(value, dict):
        return "—"
    os_name = str(value.get("os") or "")
    arch = str(value.get("arch") or "")
    version = str(value.get("actant_version") or "")
    host_runtime = str(value.get("host_runtime") or "")
    head = "/".join(part for part in (os_name, arch) if part) or "—"
    suffix = " · ".join(part for part in (version, host_runtime) if part)
    return f"{head} · {suffix}" if suffix else head


@dataclass(frozen=True)
class NodeRow:
    """集群节点行投影（本节点与 peer 共用一个展示形态）。"""

    node_id: str
    is_self: bool
    role: str
    state: str
    draining: bool
    capacity: str
    tasks: str
    heartbeat: str
    labels: str
    platform: str
    quotas: str

    @classmethod
    def from_node(cls, node: dict[str, Any], *, is_self: bool) -> NodeRow:
        """字段容忍：缺失/未知一律降级，不抛错。"""
        draining = bool(node.get("draining"))
        raw_tasks = node.get("tasks")
        task_count = len(raw_tasks) if isinstance(raw_tasks, list) else 0
        if is_self:
            state = (
                "Draining"
                if draining
                else _WORKER_LABELS.get(str(node.get("worker_state") or ""), "Unknown")
            )
            max_tasks = node.get("max_concurrent_tasks")
            capacity = str(max_tasks) if isinstance(max_tasks, int) else "?"
            tasks = str(task_count)
            heartbeat = "self"
        else:
            state = "Draining" if draining else "Ready"
            available = node.get("available_slots")
            max_slots = node.get("max_slots")
            capacity = (
                f"{available}/{max_slots}"
                if isinstance(available, int) and isinstance(max_slots, int)
                else "?/?"
            )
            tasks = "—"
            heartbeat = _heartbeat_age(node.get("last_heartbeat_ms"))
        return cls(
            node_id=str(node.get("node_id") or "—"),
            is_self=is_self,
            role=str(node.get("role") or "—"),
            state=state,
            draining=draining,
            capacity=capacity,
            tasks=tasks,
            heartbeat=heartbeat,
            labels=_mapping_text(node.get("labels")),
            platform=_platform_text(node.get("platform")),
            quotas=_mapping_text(node.get("available_quotas")),
        )

    @property
    def glyph(self) -> str:
        if self.is_self:
            return "●"
        return "⊘" if self.draining else "○"

    @property
    def style(self) -> str:
        if self.draining:
            return "yellow"
        if self.is_self:
            return "green" if self.state == "Ready" else "red"
        return "cyan"

    def cells(self) -> list[str]:
        return [
            f"[{self.style}]{self.glyph}[/{self.style}]",
            _elide_middle(self.node_id, 30),
            self.role,
            self.state,
            self.capacity,
            self.tasks,
            self.heartbeat,
            self.labels,
            self.platform,
            self.quotas,
        ]


def cluster_node_rows(node: dict[str, Any], *, is_self: bool) -> list[tuple[str, str]]:
    """节点详情 → ``(标签, 值)`` 行；本节点额外展示监听地址，peer 展示 endpoint。"""
    row = NodeRow.from_node(node, is_self=is_self)
    rows = [
        ("node_id", row.node_id),
        ("role", row.role),
        ("state", row.state),
        ("capacity", row.capacity),
        ("heartbeat", row.heartbeat),
        ("labels", row.labels),
        ("quotas", row.quotas),
        ("platform", row.platform),
    ]
    if is_self:
        rows.insert(1, ("peer_id", str(node.get("peer_id") or "—")))
        rows.insert(2, ("name", str(node.get("name") or "—")))
        rows.extend(
            [
                ("ready", "yes" if node.get("ready") else "no"),
                ("peer_count", str(node.get("peer_count", "—"))),
            ]
        )
        addresses = node.get("listen_addresses")
        if isinstance(addresses, dict):
            rows.append(("endpoint_id", str(addresses.get("endpoint_id") or "—")))
            rows.append(("relay_url", str(addresses.get("relay_url") or "—")))
            direct = addresses.get("direct_addrs")
            rows.append(
                (
                    "direct_addrs",
                    ", ".join(str(item) for item in direct)
                    if isinstance(direct, list) and direct
                    else "—",
                )
            )
    else:
        rows.insert(1, ("endpoint", str(node.get("endpoint") or "—")))
    store = node.get("store")
    if isinstance(store, dict):
        rows.append(
            (
                "store",
                f"entries={store.get('entries', '?')} · "
                f"used={store.get('used_bytes', '?')}B · "
                f"map={store.get('map_size', '?')}B",
            )
        )
    store_error = node.get("store_error")
    if store_error:
        rows.append(("store_error", str(store_error)))
    return rows


@dataclass(frozen=True)
class WorkflowRow:
    """列表页单行投影。

    ``flow_name`` / ``submitted_ns`` 来自 journal 首事件（协议列表端点只给
    id），由调用方缓存后传入；``fetch_error`` 非空表示该行的状态请求失败，
    状态降级为 unknown。
    """

    id: str
    state: str = "unknown"
    flow_name: str = "—"
    succeeded: int | None = None
    total: int | None = None
    submitted_ns: int | None = None
    last_ns: int | None = None
    error: str = ""
    fetch_error: str = ""
    terminal: bool = False

    @property
    def duration_text(self) -> str:
        """提交时刻 → 末事件（终态）或现在（活跃）的时长文本。

        时间源统一为 epoch 纳秒（journal 的 ``timestamp_ns`` 是 HLC 墙钟），
        "现在"必须用 ``time.time_ns()`` 而非单调时钟，否则区间恒为负。
        """
        if self.terminal:
            return format_duration(self.submitted_ns, self.last_ns)
        return format_duration(self.submitted_ns, time.time_ns())

    def cells(self) -> list[str]:
        """DataTable 列顺序：glyph/id/flow/state/progress/duration/error。"""
        return [
            state_glyph(self.state),
            self.id,
            self.flow_name,
            state_label(self.state),
            progress_text(self.succeeded, self.total),
            self.duration_text,
            error_headline(self.error or self.fetch_error),
        ]


def compute_anchor_index(
    old_ids: list[str], new_ids: list[str], selected_id: str | None
) -> int:
    """列表重写后的光标锚定：优先保持选中 id 的位置，否则保持行号，越界夹取。

    DataTable 刷新后光标按行号停留，数据重排会让选中项漂移；k9s 类工具的
    基本功是按行身份重新锚定。
    """
    if selected_id is not None and selected_id in new_ids:
        return new_ids.index(selected_id)
    if selected_id is not None and old_ids and new_ids:
        old_index = old_ids.index(selected_id)
        return min(old_index, len(new_ids) - 1)
    return 0
