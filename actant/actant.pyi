from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any, final

def get_version() -> str: ...
def metrics_text() -> str: ...
def _record_capability_invocation(capability: str, effect: str) -> None: ...
def _record_capability_invocations(entries: list[tuple[str, str]]) -> None: ...
def _validate_placement(where: list[Any]) -> None: ...
def _render_placement(where: list[Any]) -> str: ...
def _ensure_identity(data_dir: str) -> str: ...
def _identity_peer_id(data_dir: str) -> str | None: ...
def _storage_layout() -> dict[str, str]: ...
def _core_enums() -> dict[str, Any]: ...
def _protocol_limits() -> dict[str, int]: ...

# Rust-exposed exceptions (register_exceptions in src/py/error.rs)
# 从 actant.exceptions 导入的 Python 端异常类，与 Rust ActantError 一一对应。
class ActantError(RuntimeError):
    kind: str
class StorageError(ActantError): ...
class NetworkError(ActantError): ...
class SerializationError(ActantError): ...
class ActorError(ActantError): ...
class WorkflowError(ActantError): ...
class TaskError(ActantError): ...
class WorkerError(ActantError): ...
class ConfigError(ActantError): ...
class MetricsError(ActantError): ...
class NotFoundError(ActantError): ...
class AlreadyExistsError(ActantError): ...
class ActantTimeoutError(ActantError): ...
class TaskCancelledError(ActantError): ...
class InvalidStateError(ActantError): ...
class InternalError(ActantError): ...
class PayloadTooLargeError(ActantError):
    actual: int
    limit: int
class WorkflowFailedError(ActantError):
    task_name: str | None
    task_error: str | None
class WorkflowCancelledError(ActantError): ...
class FlowReplayError(ActantError): ...

@final
class _RetryPolicy:
    def __new__(
        cls,
        max_retries: int = 3,
        delay_ms: int = 1000,
        backoff_multiplier: float = 2.0,
        max_delay_ms: int = 60000,
    ) -> _RetryPolicy: ...
    @property
    def max_retries(self) -> int: ...
    @property
    def delay_ms(self) -> int: ...
    @property
    def backoff_multiplier(self) -> float: ...
    @property
    def max_delay_ms(self) -> int: ...

@final
class _NetworkConfig:
    """P2P 网络配置。

    ``preset`` 是发现模式封闭白名单（``"none"`` / ``"local"`` / ``"dns"``）；
    环境变量 ``ACTANT_DISCOVERY`` 设置时覆盖 ``preset``（CI 用
    ``ACTANT_DISCOVERY=none`` 强制离线）。跨机内网组网可配合
    ``bootstrap_nodes``（自包含 NodeAddr，无 DNS/relay 依赖）。

    ``max_message_size``（默认 16 MiB）是**传输帧层**上限。两个上层通道对它的
    消费方式不同：

    - **直连请求/响应**（任务结果、状态全量拉取）按本值解码，调大即放宽；
    - **gossip 控制面**（心跳、claim、DAG 增量）受解码层 4 MiB 上限约束，
      门禁取 ``min(本值, 4 MiB)``，因此调大本值不会放宽 gossip。

    超过上限的**数据**应走 blob 通道（独立 ALPN，不受此约束）；gossip 只承载
    控制面消息，超限即被丢弃并计入 ``gossip_updates_dropped``。

    ``allowed_peer_ids`` 元素是节点身份字符串（iroh 传输下为 endpoint id / z32，
    即 ``Runtime.peer_id``；自定义 fabric 下为 fabric 的节点名）；空条目或含
    空白的条目会在启动时报 Config 错误。``require_signed_records`` 开启时
    ``payload_signing_key`` 必须非空：心跳与 claim 以集群共享密钥计算 MAC。
    """
    def __new__(
        cls,
        preset: str | None = None,
        bootstrap_nodes: list[str] | None = None,
        max_pending_direct_requests: int = 1024,
        gossip_bootstrap_peers: list[str] | None = None,
        max_message_size: int = 16777216,
        allowed_peer_ids: list[str] | None = None,
        direct_request_timeout_ms: int = 30000,
        listen_port: int = 0,
        listen_ip: str = "",
        event_channel_capacity: int = 1024,
        dns_origin_domain: str = "",
        relay_endpoints: list[str] | None = None,
        require_signed_records: bool = False,
    ) -> _NetworkConfig: ...
    @property
    def preset(self) -> str: ...
    @property
    def bootstrap_nodes(self) -> list[str]: ...
    @property
    def max_pending_direct_requests(self) -> int: ...
    @property
    def gossip_bootstrap_peers(self) -> list[str]: ...
    @property
    def max_message_size(self) -> int: ...
    @property
    def allowed_peer_ids(self) -> list[str]: ...
    @property
    def direct_request_timeout_ms(self) -> int: ...
    @property
    def listen_port(self) -> int: ...
    @property
    def listen_ip(self) -> str: ...
    @property
    def event_channel_capacity(self) -> int: ...
    @property
    def dns_origin_domain(self) -> str:
        """自定义 DNS 起源域，仅当 ``preset = "dns"`` 时生效；空 = n0 默认 ``iroh.link``。

        非空时不再向 n0 Pkarr 发布，自建 DNS 的 TXT 记录须由运维侧维护。
        """
    @property
    def relay_endpoints(self) -> list[str]:
        """自定义 relay 集群 URL 列表；非空时覆盖 preset 自带的 relay 配置。"""
    @property
    def require_signed_records(self) -> bool:
        """强制校验心跳节点记录签名（构造后不可变；开启用 ``with_required_signatures``）。"""
    def with_required_signatures(self) -> _NetworkConfig:
        """返回 ``require_signed_records=True`` 的副本，不改动原对象。"""

@final
class _FailoverConfig:
    def __new__(
        cls,
        heartbeat_interval_ms: int | None = None,
        failure_timeout_ms: int | None = None,
        lease_expiry_check_interval_secs: int | None = None,
        lease_duration_ms: int | None = None,
    ) -> _FailoverConfig: ...
    @property
    def heartbeat_interval_ms(self) -> int: ...
    @property
    def failure_timeout_ms(self) -> int: ...
    @property
    def lease_expiry_check_interval_secs(self) -> int: ...
    @property
    def lease_duration_ms(self) -> int: ...

@final
class _GossipConfig:
    """Gossip 同步配置。所有字段的默认值取自 Rust ``GossipConfig::default()``（单一来源）。"""

    def __new__(
        cls,
        heads_broadcast_interval_ms: int | None = None,
    ) -> _GossipConfig: ...
    @property
    def heads_broadcast_interval_ms(self) -> int: ...

@final
class _StoreConfig:
    """本地持久化配置（LMDB）。

    ``map_size`` 是 mmap 虚拟地址上限，不预分配磁盘；``sync_mode`` 取
    ``"sync"``（提交即 fsync，默认）、``"no_meta_sync"``（数据页 fsync、
    meta 页异步刷盘，OS 崩溃时可能回退到上一个 meta）或 ``"no_sync"``
    （跳过 fsync，依赖 OS page cache 刷盘）。
    """

    def __new__(
        cls,
        data_dir: str | None = None,
        map_size: int | None = None,
        max_dbs: int | None = None,
        sync_mode: str | None = None,
    ) -> _StoreConfig: ...
    @property
    def data_dir(self) -> str | None: ...
    @property
    def map_size(self) -> int: ...
    @property
    def max_dbs(self) -> int: ...
    @property
    def sync_mode(self) -> str: ...

@final
class _ActantConfig:
    """Rust ``ActantConfig`` 的 PyO3 桥。

    Worker 相关默认值（均取自 Rust 侧默认值）：
    - ``max_concurrent_tasks`` 默认 ``num_cpus``；
    - ``worker_pools`` 为空且 ``max_concurrent_tasks > 0`` 时核心合成单个
      ``default`` 池，容量取该值；``0`` 表示 submit-only（不拉起 worker）；
    - ``crash_failover_max_attempts`` 默认 3；
    - ``starvation_timeout_ms`` 默认 ``30000``（``0`` 表示不设上限）。
    """

    def __new__(
        cls,
        payload_signing_key: str,
        network: _NetworkConfig | None = None,
        failover: _FailoverConfig | None = None,
        gossip: _GossipConfig | None = None,
        max_concurrent_tasks: int | None = None,
        default_task_timeout_ms: int | None = None,
        drain_timeout_secs: int | None = None,
        remote_fallback_delay_ms: int | None = None,
        scheduler: str | None = None,
        require_payload_signing: bool = False,
        crash_failover_max_attempts: int | None = None,
        node_labels: dict[str, str] | None = None,
        *,
        store: _StoreConfig | None = None,
        prefetch_min: int | None = None,
        prefetch_max: int | None = None,
        worker_cancel_grace_ms: int | None = None,
        pending_result_channel_capacity: int | None = None,
        completed_retention_count: int | None = None,
        max_history_events: int | None = None,
        persist_flush_interval_ms: int | None = None,
        state_poll_interval_ms: int | None = None,
        starvation_timeout_ms: int | None = None,
        node_quotas: dict[str, int] | None = None,
        role: str | None = None,
        worker_pools: Sequence[tuple[str, int, Sequence[str], dict[str, str]]] | None = None,
    ) -> _ActantConfig: ...
    @property
    def payload_signing_key(self) -> str: ...
    @property
    def require_payload_signing(self) -> bool: ...
    @property
    def network(self) -> _NetworkConfig: ...
    @property
    def failover(self) -> _FailoverConfig: ...
    @property
    def gossip(self) -> _GossipConfig: ...
    @property
    def max_concurrent_tasks(self) -> int:
        """本地并发上限；声明 ``worker_pools`` 时核心归一化为各池容量之和，``0`` 表示 submit-only。"""
    @property
    def worker_pools(self) -> list[tuple[str, int, list[str], dict[str, str]]]:
        """本地执行池声明 ``(池名, worker 数, 启动前缀, 额外环境变量)``；空 = 按 max_concurrent_tasks 合成 default 池（0 = submit-only）。"""
    @property
    def crash_failover_max_attempts(self) -> int:
        """worker 崩溃后任务重路由的最大执行次数（含首次）。"""
    @property
    def default_task_timeout_ms(self) -> int: ...
    @property
    def drain_timeout_secs(self) -> int: ...
    @property
    def remote_fallback_delay_ms(self) -> int: ...
    @property
    def starvation_timeout_ms(self) -> int:
        """任务无匹配节点（Defer）时最长等待毫秒数，超时转 Failed；默认 30000，0 表示不设上限。"""
    @property
    def scheduler(self) -> str: ...
    @property
    def node_labels(self) -> dict[str, str]:
        """用户自定义节点标签，随心跳广播给集群。"""
    @property
    def role(self) -> str:
        """节点拓扑角色：``"both"``（默认）/ ``"orchestrator"`` / ``"worker"``。"""
    @property
    def node_quotas(self) -> dict[str, int]:
        """本节点命名配额容量（如 ``{"gpu": 2}``），随心跳广播剩余容量。"""
    @property
    def store(self) -> _StoreConfig:
        """本地持久化配置（目录 / mmap 上限 / 同步策略）。"""
    @property
    def prefetch_min(self) -> int: ...
    @property
    def prefetch_max(self) -> int: ...
    @property
    def worker_cancel_grace_ms(self) -> int: ...
    @property
    def pending_result_channel_capacity(self) -> int: ...
    @property
    def completed_retention_count(self) -> int:
        """终态工作流保留条数上限，``0`` 表示终态即淘汰；``None`` 构造时不覆盖 Rust 默认 ``1000``。"""
    @property
    def max_history_events(self) -> int:
        """每个工作流保留的已被快照吸收事件上限，``0`` 表示不裁剪；``None`` 构造时不覆盖 Rust 默认 ``10000``。"""
    @property
    def persist_flush_interval_ms(self) -> int:
        """脏工作流状态批量落盘间隔；``None`` 构造时不覆盖 Rust 默认 ``200``。"""
    @property
    def state_poll_interval_ms(self) -> int:
        """工作流状态轮询间隔；``None`` 构造时不覆盖 Rust 默认 ``500``。"""


@final
class PyAsyncAwaitable:
    """Rust 内部 awaitable，由 ``future_into_py_iter`` 在无非 asyncio running loop 时返回。

    Python 代码不应直接构造此对象——它仅作为 ``actant`` 模块中异步操作的
    返回值出现，用户通过 ``await`` 消费其结果。在 asyncio 事件循环中运行时，
    实际返回标准 ``asyncio.Future``；本类声明保留以便 mypy 类型推断。
    """

    def __await__(self) -> PyAsyncAwaitable: ...
    def __iter__(self) -> PyAsyncAwaitable: ...
    def __next__(self) -> Any | None: ...


@final
class _TaskCompletion:
    @property
    def workflow_id(self) -> str: ...
    @property
    def task_id(self) -> str: ...
    @property
    def task_name(self) -> str: ...
    @property
    def state(self) -> str: ...
    @property
    def result(self) -> bytes | None: ...
    @property
    def payload(self) -> bytes | None:
        """失败任务的异常帧（宿主编码），供结果解码还原原异常类型。

        仅本地结算携带；跨节点失败只有 `error` 文本。
        """
    @property
    def error(self) -> str | None: ...
    @property
    def target_node(self) -> str | None: ...
    @property
    def attempt(self) -> int:
        """产出该结果的派发代数；上报编排器时原样带回。"""

@final
class _DagNode:
    """DAG 节点定义，由 Python 层构造后通过 `add_workflow_node` 提交。

    `task_id` 是节点在 DAG 中的唯一标识（对应 Orchestrator 侧 TaskId），
    flow 路径下由提交序号确定性生成（重放身份）；`name` 为人类可读名称。
    `priority` 为有符号整数；语义由 Python 层定义。
    `where`（嵌套列表形式的 s-表达式）与 `needs`（键 -> 正整数）构成放置
    声明，随节点派发为 `TaskDefinition::placement`；均为 `None` 表示无诉求。
    """
    task_id: str
    name: str
    payload: bytes
    retry: _RetryPolicy | None
    timeout_ms: int | None
    priority: int | None
    #: 数据依赖的任务 id，顺序即载荷里 `_DeferredInput` 的下标。
    #:
    #: 由 `DagNodeSpec` 的 `DependsOn` 推导；为空表示载荷完全内联（默认）。
    inputs: list[str]

    def __new__(
        cls,
        task_id: str,
        name: str,
        payload: bytes,
        timeout_ms: int | None = None,
        priority: int | None = None,
        where: list[Any] | None = None,
        needs: dict[str, int] | None = None,
        placement_wait_ms: int | None = None,
    ) -> _DagNode: ...

@final
class _TaskDef:
    """任务运行时定义：Rust 编排器输出，Python 路由后入队执行。

    `target_node`/`target_endpoint_addr` 由 Python 路由器填写；
    为 `None` 表示本地执行或尚未路由。

    `timeout_ms` 必须在路由过程中保留，否则重试任务会使用 worker 全局默认值。
    独立任务的重试由 payload 头部 `retries` 驱动，构造器不接收 RetryPolicy。
    """
    task_id: str
    name: str
    payload: bytes
    workflow_id: str | None
    target_node: str | None
    target_endpoint_addr: str | None
    timeout_ms: int | None
    priority: int

    def __new__(
        cls,
        task_id: str,
        name: str,
        payload: bytes,
        workflow_id: str | None = None,
        target_node: str | None = None,
        target_endpoint_addr: str | None = None,
        timeout_ms: int | None = None,
        where: list[Any] | None = None,
        needs: dict[str, int] | None = None,
        priority: int | None = None,
        placement_wait_ms: int | None = None,
    ) -> _TaskDef: ...

@final
class _CapabilityRuntime:
    """Rust 数据面 `Store` 执行器的 PyO3 包装。

    Python `Runtime` 在内部延迟创建此对象；Python handler 链未覆盖 `Store`
    时，`perform("Store", ...)` 落入 Rust 直接读写本节点 LMDB。普通用户直接
    使用 `actant.Runtime()` 即可。
    """

    def __new__(cls) -> _CapabilityRuntime: ...
    def perform(self, name: str, request: Any) -> Any: ...
    def perform_async(self, name: str, request: Any) -> Any: ...
    def perform_batch_async(self, items: list[tuple[str, Any]]) -> Any: ...

@final
class _ListenAddresses:
    """本节点监听地址信息，由 ``_RuntimeCore.listen_addresses()`` 返回。"""

    @property
    def endpoint_id(self) -> str: ...
    @property
    def relay_url(self) -> str | None: ...
    @property
    def direct_addrs(self) -> list[str]: ...
    @property
    def endpoint_addr(self) -> str: ...

@final
class _StoreStats:
    """本地存储容量快照（``_RuntimeCore.storage_stats()`` 的返回值）。

    ``file_bytes / map_size`` 是 LMDB 写满判断口径；``used_bytes`` 是不含
    空闲页的实际数据占用。
    """

    @property
    def map_size(self) -> int: ...
    @property
    def used_bytes(self) -> int: ...
    @property
    def file_bytes(self) -> int: ...
    @property
    def entries(self) -> int: ...
    @property
    def readers(self) -> int: ...
    @property
    def max_readers(self) -> int: ...
    @property
    def utilization_ratio(self) -> float:
        """数据文件高水位占 mmap 上限的比例（``file_bytes / map_size``）。

        advanced 观测辅助：供容量巡检使用，不构成稳定性承诺。
        """

@final
class _RuntimeCore:
    """Rust 统一运行时核心的 PyO3 包装。

    由 `Runtime.start()` 创建，聚合网络、存储、Actor 系统、Worker 等子系统。
    `serve()` 在 tokio 后台 spawn worker 守护循环（非阻塞），`shutdown()`
    优雅关闭所有子系统并关闭 iroh endpoint。
    """
    def __new__(
        cls,
        name: str | None = None,
        data_dir: str | None = None,
        config: _ActantConfig | None = None,
        route_policy: (
            str | Callable[[dict[str, Any], list[dict[str, Any]]], Any] | None
        ) = None,
    ) -> _RuntimeCore: ...
    def capability_runtime(self) -> _CapabilityRuntime: ...
    def serve(self) -> None: ...
    def shutdown(self) -> None:
        """停止运行时并触发 Rust 侧优雅关闭（内部 15s 软超时）；重复调用幂等。"""
        ...
    def node_id(self) -> str: ...
    def worker_state(self) -> str:
        """Worker 状态：``healthy`` / ``draining`` / ``stopped``。"""
    def peer_id(self) -> str: ...
    def listen_addresses(self) -> _ListenAddresses: ...
    def storage_stats(self) -> _StoreStats:
        """返回本地存储容量与使用情况快照；启动时已同步上报一次 ``actant.store.*`` 指标。"""
    def backup_data_dir(self, dest_dir: str) -> int:
        """在线备份主 Store 与 orchestrator Store 到目录，返回总字节数。

        ``data_dir/blobs`` 不在范围内；内容寻址目录需停机后做文件系统快照。
        """
    def dial(self, addr: str) -> None: ...
    def add_gossip_peer(self, peer_id: str) -> None: ...
    def discover_peers(self) -> list[str]: ...
    def _test_close_peer(self, target: str) -> None:
        """仅测试构建可用：需 ``test-support`` feature。"""
    def _test_reopen_peer(self, target: str) -> None:
        """仅测试构建可用：需 ``test-support`` feature。"""
    def _test_delay_heartbeat(self, ms: int) -> None:
        """仅测试构建可用：需 ``test-support`` feature。"""
    def cancel_task(self, task_id: str, force_after_ms: int = 0) -> bool: ...
    def update_node_state(
        self,
        labels: dict[str, str] | None = None,
        quotas: dict[str, int] | None = None,
        draining: bool | None = None,
    ) -> None:
        """运行时更新节点状态（标签 / 配额容量 / draining）。"""
    def set_max_concurrent_tasks(self, new_max: int) -> bool:
        """扩容返回 ``True``；缩容（``new_max <= 当前值``）与多执行池返回 ``False``。"""
    def max_concurrent_tasks(self) -> int: ...
    def is_draining(self) -> bool:
        """本节点是否处于 soft-drain（不再接收本地路由，在途任务继续完成）。"""
    def broadcast_cancel(self, task_id: str, workflow_id: str) -> None: ...
    def submit_task(self, task: _TaskDef) -> None: ...
    def submit_tasks(self, tasks: list[_TaskDef]) -> None:
        """批量提交任务（性能优化路径）：比循环调用 ``submit_task`` 快 10-50x。

        仅在批量场景使用（如 ``Task.map``）；要求已调用 ``serve()``。
        """
    def register_submission(
        self, submission_id: str, task_ids: list[str]
    ) -> dict[str, Any]:
        """注册一次提交，返回初始进度快照。"""
    def submission_progress(self, submission_id: str) -> dict[str, Any] | None:
        """查询一次提交的进度；未注册返回 ``None``。"""
    def record_submission_terminals(
        self, entries: list[tuple[str, str]]
    ) -> None:
        """批量记录提交成员终态（整批一次边界穿越）。"""
    def remove_submission(self, submission_id: str) -> bool:
        """移除提交注册与成员索引。"""
    def submit_workflow(
        self,
        workflow_id: str,
        failure_strategy: str | None = None,
        timeout_ms: int = 0,
        name: str | None = None,
        version: int = 0,
        args: bytes | None = None,
    ) -> None:
        """创建空持久化工作流外壳（flow 提交路径第一步）。

        ``name`` 非空时把提交描述（flow 名、版本、入参字节）
        作为 ``WorkflowInvocation`` 写入 journal 的 ``Submitted`` 事件；其余提交
        路径不伪造调用描述。
        """
    def submit_dag(
        self,
        workflow_id: str,
        nodes: list[_DagNode],
        edges: list[tuple[str, str]],
        failure_strategy: str | None = None,
        timeout_ms: int = 0,
        semantics: str | None = None,
    ) -> None:
        """整图提交并启动：一次写入内登记、封口、置 Running，根任务入队。

        与 `submit_workflow` + `add_workflow_node` 的区别：journal 只有一个
        批次（N 节点图恒为一次 `append_events`，不再逐节点一次 fsync），图在
        执行前完整可见，且不存在「已登记但未启动」的中间态。

        不写 `WorkflowInvocation`：声明式 DAG 由内核自己推进，标记为 flow
        调用会让 `host_flows` 试图用 flow 函数体重建它（等于二次提交节点）。

        `nodes` 用 `_DagNode`（载荷由调用方构造），`edges` 是 `(from, to)`
        依赖边；两者必须自洽。`_DagNode.inputs` 非空时，派发前会把这些任务的
        结果字节前置到载荷（`[0x03][n][len,data]...`），worker 按 `inputs`
        的同一下标取值；这些 id 必须同时是 DAG 前驱。整图序列化超过 actor 报文上限（4 MiB）时报
        `ConfigError`——需要拆成多个工作流或改用 flow 增量提交。

        `semantics` 是图语义声明，随 DAG 持久化并跨节点传输：
        `"all_of"`（默认，全部前驱成功）/ `"any_of"`（任一成功即派发，
        其余分支剪枝）/ `"quorum:<k>"`（k-of-n）/ `"named:<name>"`（宿主
        经 `RuntimeBuilder::with_graph_semantics` 注册的实现）。名字未注册时
        报 `ConfigError`，不会静默回落到默认实现。
        """
    def add_workflow_node(
        self,
        workflow_id: str,
        node: _DagNode,
        deps: list[str],
    ) -> dict[str, Any]:
        """增量加入单个 DAG 节点（先持久化再派发；重放命中时返回历史状态）。

        返回 ``{"created": bool, "state": str | None, "result": bytes | None,
        "error": str | None}``（``created=False`` 时后三项为历史中的任务状态、
        结果与失败信息；``created=True`` 时三项均为 ``None``）。节点已存在但定义
        与本次提交的指纹不一致时抛 ``FlowReplayError``——提交序列的确定性契约被
        破坏，显式失败而不是继续跑一份混合了两次代码的历史。
        """
    def add_workflow_nodes(
        self,
        workflow_id: str,
        nodes: list[_DagNode],
        deps: list[list[str]],
    ) -> list[dict[str, Any]]:
        """批量增量加入 DAG 节点（flow 扇出提交，一次 journal 批次）。

        与 :meth:`add_workflow_node` 语义一致（重放命中返回历史状态、指纹不
        一致报错），但本次调用只做一次 actor 来回与一次事件落盘。``nodes`` 与
        ``deps`` 必须等长且一一对应，返回等长的结果字典列表；就绪任务定义由
        本方法统一入队调度器。超过 actor 报文上限时由调用方切块后多次调用。
        """
    def cancel_workflow(self, workflow_id: str) -> None: ...
    def fail_workflow(self, workflow_id: str, error: str) -> None:
        """以 Failed 终态结束工作流并保留错误（flow 函数体异常收尾）。"""
    def seal_workflow(self, workflow_id: str) -> None:
        """封口工作流节点集（flow 函数体返回信号）。

        封口后 orchestrator 才允许工作流终态判定；全部任务已终态时立即收尾。
        """
    def register_wait_point(
        self,
        workflow_id: str,
        wait_key: str,
        kind: str,
        name: str | None = None,
        deadline_ms: int = 0,
    ) -> None:
        """注册持久化等待点（先注册、后 `wait_wait_point`）。

        `kind` 为 ``"signal"`` / ``"timer"`` / ``"suspend"``：signal 等具名业务
        事件，timer 须给绝对 epoch 毫秒 `deadline_ms`（> 0），suspend 等
        `resume_suspended`。同 `wait_key` 重复注册为 no-op（不改写条件、不重复
        追加事件），这是重放体幂等的前提。

        抛 ``ValueError``（kind 非法或 timer 的 deadline_ms 为 0）与
        ``NotFoundError``（工作流不存在）。
        """
    def signal_wait_point(
        self,
        workflow_id: str,
        wait_key: str,
        payload: bytes = b"",
    ) -> bytes | None:
        """递交信号唤醒等待点（信号缓冲：注册前抵达的信号进入缓冲，不丢弃）。

        ``payload`` 原样随信号进入工作流历史，``wait_wait_point`` 返回同一份字节；
        返回唤醒的 payload（首次递交胜出）；``None`` 表示**此刻没有等待点可被
        唤醒**，信号已入缓冲，将来注册同一 `wait_key` 时立即命中。缓冲是**闩锁**：
        同一 `wait_key` 已有缓冲时重复递交不追加历史、不覆盖，直接返回 ``None``
        ——「按返回值重试」因此是安全的 no-op。缓冲与等待点快照同批落盘，跨重启
        存活。**未知工作流**抛 ``NotFoundError``；`wait_key` 为空抛 ``ValueError``；
        **工作流已终态不报错**（递交方重试时会撞上刚跑完的终态，报错就等于
        "明明送到了却报错"）。
        """
    def resume_suspended(self, workflow_id: str) -> int:
        """恢复挂起：唤醒该工作流所有等待中的 `suspend` 等待点。
        返回唤醒数量；``0`` 表示当前没有挂起中的挂起点（幂等）。只唤醒
        `suspend` 条件，不触碰 `signal` / `timer` 等待点。
        """

    def resolve_context_value(
        self,
        workflow_id: str,
        key: str,
        kind: str,
        candidate: bytes,
    ) -> bytes:
        """解析（首次记录 / 重放命中）确定性上下文值。

        首次执行返回 ``candidate`` 并写入历史；重放返回历史记录值。同 ``key``
        的历史记录是另一种 ``kind`` 时抛 ``FlowReplayError``。
        """

    def get_context_value(
        self,
        workflow_id: str,
        key: str,
    ) -> bytes | None:
        """只读查询已记录的上下文值；未记录返回 ``None``（不写历史）。"""

    def wait_wait_point(
        self, workflow_id: str, wait_key: str, timeout_ms: int = 0
    ) -> bytes | None:
        """阻塞等待等待点条件满足（flow 体 park 原语）。

        调用方必须先 `register_wait_point`；本方法只负责 park，且不在 actor
        消息循环内阻塞（不会拖停其他工作流）。``timeout_ms=0`` 表示无限等待。

        返回条件满足时的 payload；``None`` 表示超时，或等待期间工作流被移除 /
        编排器未注入。
        """
    def wait_wait_point_async(
        self, workflow_id: str, wait_key: str, timeout_ms: int = 0
    ) -> Awaitable[bytes | None]:
        """非阻塞等待等待点条件满足（asyncio 版本）。

        语义与 ``wait_wait_point`` 一致，但返回 awaitable，等待期间不占用线程、
        不阻塞 event loop。
        """
    def report_task_results_batch(
        self,
        reports: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """批量上报本地 flow 任务终态结果（Python 结果泵按批调用）。

        每个 dict 含 ``workflow_id`` / ``task_id`` / ``state`` / ``attempt`` /
        ``result`` / ``error``。整批经一次 actor 调用结算并合并 journal 落盘，
        返回与输入等长的 ``[{"verdict", "delay_ms"}]``；单条上报失败时该位置为
        ``"none"``（无裁决，调用方按无后续帧结算）。``workflow_id`` 为空串表示
        独立 ``@task``（非编排任务），该位置返回无裁决。

        抛 ``ValueError``（任一条目的 `state` 不是已知终态，或 `Completed` 未
        携带 `result`）与 ``RuntimeError``（Runtime 未启动或 Worker 未初始化）。
        """
    def get_workflow_state(self, workflow_id: str) -> dict[str, Any] | None: ...
    def get_workflow_state_summary(self, workflow_id: str) -> dict[str, Any] | None:
        """查询工作流状态**摘要**（不含任务结果）。

        返回 ``workflow_id`` / ``state`` / ``failure_strategy`` / ``error`` /
        ``succeeded_count`` / ``total_count``，或 ``None``（工作流不存在）。
        与 `get_workflow_state` 的分工：本方法供轮询终态使用，不构造 ``tasks``
        子字典、不克隆结果字节；确认终态后需要结果时再取完整快照。
        """
    def get_dag(self, workflow_id: str) -> dict[str, Any] | None:
        """查询工作流 DAG **结构**：节点 / 依赖边 / 重试策略。

        与 `get_workflow_state`（**执行**状态）分工：本方法是**结构**。
        返回 ``None``（工作流不存在）或含 ``nodes`` / ``edges`` /
        ``default_retry_policy`` / ``failure_strategy`` 的 dict；``nodes`` 每项为
        ``{task_id, name, deps, timeout_ms, priority, retry_policy}``，``edges``
        每项为 ``{from, to}``。**不含任务 payload**（对 Rust 不透明且可能很大）
        ——需要结果查 `get_workflow_state`。``default_retry_policy`` 一并暴露，
        否则节点 ``retry_policy`` 为 ``None`` 时 Python 侧无法还原生效策略。
        """

    def get_workflow_history(
        self, workflow_id: str, *, after: tuple[int, int, int] | None = None
    ) -> list[dict[str, Any]]:
        """读取工作流事件历史（审计出口）。

        每项 ``{sequence, timestamp_ns, logical, kind, task_id, error, payload}``；
        ``kind`` / ``task_id`` / ``error`` 供筛选，``payload`` 为不透明字节。
        `after` 是 ``(sequence, timestamp_ns, logical)`` 游标（``timestamp_ns``
        为 epoch 纳秒，``logical`` 为 HLC 逻辑计数），``None`` 从头读取。无
        event_log 或工作流不存在时返回空列表——历史是**可选**的观测面。
        """

    def get_workflow_journal(
        self,
        workflow_id: str,
        *,
        after: tuple[int, int, int] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """读取工作流的稳定 journal（跨语言消费面）。

        每项固定含 ``seq`` / ``timestamp_ns`` / ``logical`` / ``kind`` /
        ``workflow_id`` / ``task_id`` / ``wait_key`` / ``error`` / ``payload``，
        并按事件类型附带 ``condition``（等待点标签）与 ``invocation``（提交描述
        dict / ``None``）。``after`` 传上一项的 ``(seq, timestamp_ns, logical)``
        只取增量；``None`` 从头读取。``limit`` 取返回集的**尾部 n 条**
        （最近的事件；诊断端点用它避免全量拉取造成内存尖峰）；``None`` 全量。
        ``kind`` 为小写稳定事件名（如 ``"submitted"`` / ``"task_completed"``）；
        ``payload`` 是该事件的业务字节。取值集合大于 lifecycle 事件（含
        ``nodes_sealed`` / ``deadline_set`` / ``started_at`` / ``evicted`` 等编排
        元事件）：消费方须容忍未知 kind，且 ``evicted`` 可能出现在终态事件之后，
        末条记录不是稳定的终态事件。无法解码的历史条目以 ``kind="undecodable"``
        保留位置并带解码错误，不静默跳过。
        """

    def get_workflow_invocation(self, workflow_id: str) -> dict[str, Any] | None:
        """读取 ``Submitted`` 事件中的提交描述。

        返回 ``{workflow_id, name, version, args}``；
        旧记录或非 flow 提交路径返回 ``None``。``args`` 是上层序列化字节。
        """

    def list_workflows(self, include_archived: bool = False) -> list[str]: ...
    def peers(self) -> list[dict[str, Any]]: ...
    def peer_count(self) -> int:
        """当前在线 peer 数量（只取计数，不构造完整 peer dict）。"""
    def last_defer_reason(self, task_id: str) -> str | None:
        """返回任务最近一次延后的原因；未在延后（或未知 id）为 ``None``。"""
    def deferred_tasks(self) -> list[dict[str, Any]]:
        """当前处于延后状态的任务快照，按已等时长降序。

        每项为 ``{task_id, reason, waited_ms}``；任务被放置或终态后即消失。
        """
    def _pending_nodes(self, workflow_id: str) -> list[dict[str, Any]] | None:
        """尚未开始执行的节点及其未满足的上游（``pending_nodes`` 的数据源）。

        每项为 ``{task_id, name, waiting_on}``，``waiting_on`` 每项为
        ``{task_id, state}``；工作流不存在时为 ``None``。
        """
    def delete_workflow(self, workflow_id: str) -> None:
        """删除工作流及其持久化状态；不存在时为 no-op。

        与自动淘汰互补，供手动清理已完成 / 孤儿工作流。运行中的工作流删除后
        其任务结果将不可恢复。
        """
    def register_task_log_callback(
        self,
        callback: Callable[[dict[str, Any]], None],
        task_id: str | None = None,
    ) -> None: ...
    def register_worker_state_callback(self, callback: Callable[[dict[str, Any]], None]) -> None: ...
    def register_task_result_callback(
        self, callback: Callable[[list[_TaskCompletion]], None]
    ) -> None:
        """注册任务结果回调（批量契约）。

        回调在结果泵的分片阻塞线程中执行，参数为一批 ``_TaskCompletion``
        （同一任务的 Started 与终态按 task 级 FIFO 保序）。
        """
    def value_store(self, data: bytes) -> bytes:
        """将字节存入本节点内容寻址 blob 存储，返回 BlobRef wire 编码。"""
    def value_fetch(self, ref_bytes: bytes) -> bytes:
        """按 BlobRef wire 编码取回值字节：本地命中优先，未命中跨节点流式拉取。"""
    def value_ref_parts(self, ref_bytes: bytes) -> tuple[str, str]:
        """解码 BlobRef wire 编码为 (hash_hex, node)。"""
