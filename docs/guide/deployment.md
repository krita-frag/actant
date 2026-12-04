# 部署与发现

## 节点身份

节点身份 = iroh endpoint keypair，随 `data_dir/identity.key` 持久化（权限 0600）。endpoint id 跨重启稳定（自定义 fabric 不经 iroh，节点 id 由嵌入方指定，`identity.key` 不参与其成员信任）。

不显式给 `data_dir` 时使用临时目录，节点身份不持久；生产部署应显式指定。

## 存储

`data_dir` 下除 `identity.key` 与 blob 数据外，还有两套独立的 LMDB 环境：
`store/`（业务状态、事件日志、检查点）与 `orchestrator/`（编排器状态）。
两者都是进程内嵌存储，不跨节点共享，节点间状态通过 gossip / lease 协同。

- **仅支持本地块设备**（本地 SSD 或云盘挂载）。不要放在 NFS / SMB / EFS 或
  Kubernetes RWX PVC 上：LMDB 依赖 mmap 与 POSIX 文件锁，网络文件系统会导致
  锁语义失效甚至静默损坏。K8s 请使用 local PV 或 hostPath。
- 同一 `data_dir` 只允许一个进程打开；`lock.mdb` 会拒绝第二个进程。
- `store.map_size`（Python 侧 `_StoreConfig(map_size=...)`）是 mmap 虚拟地址上限，
  默认 32 GiB，不预分配磁盘。实际占用随数据增长；使用率超过 75% 时启动与统计
  采样会打印 warn，并上报 `actant.store.utilization_ratio`。写满时返回带处置建议
  的语义化错误，处理方式是调大 `store.map_size` 后重启节点。
- 存储指标：`actant.store.map_size_bytes`、`actant.store.used_bytes`、
  `actant.store.file_bytes`、`actant.store.utilization_ratio`、
  `actant.store.readers`、`actant.store.max_readers`、
  `actant.store.capacity_errors`。运维侧可周期性调用 `Runtime.storage_stats()`
  刷新快照。
- Capability 指标：`actant.capability.invocations`（Prometheus 名为
  `actant_capability_invocations_total`）按 `capability` / `effect`
  （`ask` / `perform` / `emit`）统计公共 effect 入口的调用次数，用于定位
  高频业务 capability 与异常重试。Rust 内部分派、以及框架内部经 Store /
  ValueStore 的持久化与 payload offload 读写都不计入，避免内部流量淹没业务
  计数。
- Worker 进程池指标：`actant.workers.process_lost`（`reason` 标签：
  `exited` / `probe_failed` / `dispatch_write_failed` / `result_read_error` /
  `cancel_race` / `cancel_grace_exceeded` / `hard_timeout`）与
  `actant.workers.replacement_failed`。用于区分业务失败与 worker 基础设施抖动。
- Python 路由策略指标：`actant.route_policy.python_decisions`（`outcome` 标签：
  `applied` / `abstain` / `error` / `gil_unavailable`）。`abstain` 表示回调弃权
  后走内置策略，`error` 表示回调异常后回退，`gil_unavailable` 表示路由线程拿不到
  GIL 而 Defer。上述 Worker / 路由指标均为 Counter，Prometheus 名分别为
  `actant_workers_process_lost_total`、`actant_workers_replacement_failed_total`、
  `actant_route_policy_python_decisions_total`。
- 健康检查：`Runtime.health()` 返回当前快照
  `{node_id, started, ready, worker_state, draining, peer_count, store,
  store_error, lifecycle_dropped}`。未启动时 `started=False`；`ready` 由
  worker 为 `healthy`、未 draining、主 Store 可读共同决定，不依赖可丢的
  lifecycle 事件；`lifecycle_dropped` 是事件批处理器超限丢弃的累计计数。
- 建议告警：`actant.store.capacity_errors` / `actant.workers.replacement_failed`
  / `actant.actors.failed` / `actant.workflows.recovered_corrupt` 任意增长；
  `actant.workers.process_lost` 速率超过基线；
  `actant.route_policy.python_decisions{outcome="error"|"gil_unavailable"}` 任意
  增长；`actant.tap.lagged` 持续增长；`data_dir` 磁盘使用率超过 80%。
- 保留策略：`max_history_events` 默认 `10000`（`0` 显式表示不裁剪，journal 会
  随工作流无限增长，仅限可重建数据的场景）；`completed_retention_count` 按业务
  保留期设置，避免终态工作流无限累积。
- 备份：`Runtime.backup_data_dir(dest)` 在线备份主 Store 与 orchestrator Store
  （两份 LMDB，带 compaction）。
  `data_dir/blobs` 需停机后做文件系统快照，不能在线逐文件复制。
- 校验 / 恢复：`actant backup verify <dir>` 用临时 Runtime 实际打开备份；
  恢复前先停止节点，再执行
  `actant backup restore <dir> --data-dir <data_dir> --yes`
  （保留 `identity.key`，旧 store 目录改名为 `store.bak-<时间>`）。

## 发现 preset

通过 `_NetworkConfig(preset=...)` 配置。内置 3 种：

| preset | 用途 | 行为 |
| --- | --- | --- |
| `none` | 测试 / CI / 内网离线 | 无 DNS Pkarr；默认无 relay（`relay_endpoints` 可覆盖）；监听地址由 `listen_ip` / `listen_port` 决定；须配置 `bootstrap_nodes`（完整 endpoint_addr，其 endpoint id 自动用于 gossip 引导） |
| `local` | 互联网节点通用模式（默认） | iroh N0 preset：DNS Pkarr 发现 + relay 兜底 |
| `dns` | 有公网出站的内网 | 自定义 DNS 查询域；自定义域下不向 n0 Pkarr 发布，TXT 记录由运维侧维护 |

`Runtime()` 的默认 preset 取决于 `data_dir` 的解析结果：**由 Runtime 自动生成临时 `data_dir` 时为 `none`**，**其余（显式参数或 `config.store.data_dir` 提供）为 `local`**。

!!! note "内置 preset"
    内置 preset 只有 `none` / `local` / `dns`；需要自定义 relay 时使用 `relay_endpoints` 配置项。

```python
from actant import Runtime
from actant.actant import _ActantConfig, _NetworkConfig

def _cfg(preset: str, **kw):
    return _ActantConfig(
        payload_signing_key="shared-secret",
        network=_NetworkConfig(preset=preset, **kw),
    )

rt = Runtime(config=_cfg(
    "none",
    listen_ip="10.0.0.11",
    listen_port=41000,
    bootstrap_nodes=["<seed 的完整 endpoint_addr hex>"],
))
```

`bootstrap_nodes` 里的地址同时用于直连与 gossip 引导：其 endpoint id 会自动并入
gossip 集合，无需重复配置。`gossip_bootstrap_peers` 只在"仅有 endpoint id、
不掌握地址"时才需要，显式配置会与自动推导结果合并去重。

环境变量 `ACTANT_DISCOVERY=<preset>` 优先于配置，用于在不动代码的前提下切换发现策略（例如 CI 中强制 `ACTANT_DISCOVERY=none`）。

未知 preset 在启动时通过 `DiscoveryMode::validate` 校验并返回 `Config` 错误，无静默回退。

## 内网 / 离线部署

内网部署的核心是三件事：关闭公网发现、显式指定可达地址、显式注入成员。
Python API 在上方 `none` preset 示例基础上追加 `allowed_peer_ids` /
`require_signed_records`，并在启动顺序不可控时调用 `rt.dial(seed_endpoint_addr)`
自行重试；下面只列 CLI 与运维步骤。

**CLI**

```bash
actant worker \
  --data-dir /data/actant \
  --discovery none \
  --listen-ip 10.0.0.12 --listen-port 41000 \
  --bootstrap-nodes "<seed 的完整 endpoint_addr hex>" \
  --payload-signing-key "$ACTANT_PAYLOAD_KEY"
```

`--gossip-bootstrap-peers` 可省略（seed 地址里的 endpoint id 会自动用于 gossip
引导）；只有拿不到地址、仅知道 endpoint id 时才需要显式给出。

登记 `allowed_peer_ids` 前，用 `identity` 命令离线生成 / 读取各节点的
endpoint id，无需启动 Runtime：

```bash
actant identity init --data-dir /data/actant   # 首次：生成 identity.key 并打印 id
actant identity show --data-dir /data/actant   # 之后：只读打印同一个 id
```

`identity init` 与 Runtime 启动读取的是同一份 `identity.key`，因此重启后 id
保持不变，白名单可以长期维护。

**运维要点**

- 先启动 seed（可以只有 seed 不配置 bootstrap）；其他节点都指向 seed。
- 每台节点用 `rt.listen_addresses()["direct_addrs"]` 确认通告的是内网地址，
  用 `rt.peers()` 确认成员收敛。
- 防火墙放行 UDP `listen_port`；跨子网且无法直连时，自建 iroh relay 并配置
  `relay_endpoints`。生产建议使用受信任的 TLS 证书（自签证书默认不被信任）；
  明文 `http://` 仅适合隔离测试环境。
- `listen_ip` 只接受 IPv4，且不会禁用 IPv6；有全局 IPv6 的宿主机需要额外
  在网络层限制。
- 启动时 bootstrap 失败只记 WARN、不会自动重试；需要时在 `start()` 后自行
  循环调用 `rt.dial()`。

### 成员地址自动发现

心跳携带每个节点当前的完整 `endpoint_addr`，`rt.peers()` 以 `endpoint`
字段暴露。因此只需外部提供**第一条**可达地址（静态文件、seed、DNS、
K8s EndpointSlice 均可），其余成员可自动收敛，无需把发现后端做进核心。
在 `serve()` 之后运行：

```python
import logging

log = logging.getLogger(__name__)


def reconcile(
    rt,
    known: dict[str, str],
    *,
    min_neighbors: int = 3,
    max_dials: int = 2,
) -> None:
    # 邻居足够时不再拨号：gossip 自己维持 mesh，避免 N² 条直连。
    if len(rt.discover_peers()) >= min_neighbors:
        return
    attempts = 0
    for peer in rt.peers():
        if attempts >= max_dials:
            break
        node_id = peer["node_id"]
        addr = peer.get("endpoint")
        if not addr or known.get(node_id) == addr:
            continue
        attempts += 1
        try:
            rt.dial(addr)          # 连接 + 自动 join gossip（同步阻塞）
            known[node_id] = addr
        except Exception as e:
            log.warning("dial %s failed: %s", node_id, e)
```

每 5–10 秒调用一次即可：重复 `dial` 幂等，失败项下一轮自动重试，也覆盖
`dial()` 早于 topic 订阅完成的情形。`dial()` 是同步阻塞调用，不可达地址可能
耗时数秒，因此请放在后台线程执行，并用 `max_dials` 限制单轮拨号数。
`known` 按 `node_id` 记录已成功地址，端口漂移后会重新拨号而不会无限累积。
成员离开不需要摘除——心跳超过 `failure_timeout_ms` 后自动从 `peers()` 消失。

边界：`allowed_peer_ids` 非空时只能发现已登记的成员（新节点需先登记
endpoint id）；心跳里的 direct 地址跨子网不可达时仍需 relay。

## 构造预设

优先使用预设构造入口，不要逐个拼装配置：

| 入口 | 适用场景 | 固定行为 |
| --- | --- | --- |
| `Runtime.test()` | 单元/集成测试、CI | 临时 `data_dir`、网络 `none`、drain 5s |
| `Runtime()` | 单节点与通用开发 | 按 `data_dir` 选择 `none` / `local` preset |
| `Runtime.production()` | 生产部署 | 强制签名密钥、非空 allowlist、签名节点记录 |

**基础参数**（日常只需这些）：`name`、`data_dir`、`max_concurrent_tasks`、`default_task_timeout_ms`、`drain_timeout_secs`、`scheduler`、`route_policy`。

### 自定义路由策略

`route_policy` 接受内置名称或 Python callable；自定义策略可用
`actant.ext.bind_placement_policy` 包装。取值、字段、异常与 GIL 回退语义见
[框架契约](../architecture/framework-contract.md)，类型化写法与示例见
[扩展作者指南](extensions.md)。

```python
rt = Runtime(route_policy="label_affinity")
```

**高级参数**通过 `config=_ActantConfig(...)` 传入，仅在明确需要调优时使用：`store`（`_StoreConfig`）、`prefetch_*`、`state_poll_interval_ms`、`pending_result_channel_capacity`、`completed_retention_count`、`max_history_events`、`worker_pools`、`node_quotas` 等。字段与默认值见 [配置项](../reference/configuration.md)。

## 信任与生产模式

> **⚠️ 默认配置不签名 payload**：`payload_signing_key` 为空时，任意来源的任务
> payload 都被接受。cloudpickle 反序列化即任意代码执行——多节点或任何非回环
> 网络部署**必须**显式配置 `payload_signing_key`，或直接使用
> `Runtime.production()`（同时强制成员白名单与记录签名）。


- `NetworkConfig.allowed_peer_ids` 的实际覆盖面：**直连通道**（ALPN accept 级
  白名单）为连接级拒绝；**blob 通道不做白名单**——任何网络可达对端获知
  内容 hash 即可拉取对应 blob（内容寻址使未知 hash 无从枚举，但已知 hash
  的数据无机密性保障），blob 服务的暴露面依赖部署层网络隔离；**gossip 通道**
  只校验最后一跳（`delivered_from`），iroh-gossip 的库内中继会把消息扩散到
  全部邻居——恶意对端加入 swarm 后经诚实成员中继的伪造帧不会被白名单拦截。
  **gossip 面的真实防线是 wire MAC**（随 `payload_signing_key` 自动启用）；
  "白名单 + 空密钥"的组合对能连上集群的对端实际不设防，生产部署必须配置
  签名密钥。元素是**节点身份字符串**（iroh 传输下即 endpoint id，`rt.peer_id`；
  自定义 fabric 下为 fabric 的节点名）；空条目或含空白的条目会在启动期报
  `Config` 错误。
- `require_signed_records=True` 时拒绝缺 MAC/坏 MAC 的心跳与 claim：记录以
  集群共享密钥（`payload_signing_key`）计算 BLAKE3 keyed MAC，与数据面同一
  信任边界——持有密钥即成员。failover 层不要求 `node_id` 等于传输层身份；
  iroh 生产部署中两者天然相等（`node_id` 取自持久身份），友好展示名请用
  `node_labels`。`False`（默认）时**任何能注入 gossip 消息的对端可伪造
  心跳/claim**（劫持路由容量视图、抢接管）——多节点部署应视为必开项。
- 心跳时间戳按 `failure_timeout_ms` 双向校验：MAC 覆盖 `timestamp_ms`，接收方
  比较它与本地时钟，过旧与过新都拒绝。容差必须双向——只拒过去时间戳时，
  一条签了「远未来」时间戳的心跳可被反复重放且每次都被判新鲜（每次重放都
  刷新本地 `last_heartbeat_ms`），等于绕开整套重放防御。
- `Runtime.production()` 强制：非空 `payload_signing_key`、非空 `allowed_peer_ids`（空则拒启）、`require_signed_records=True`。
- 密钥要求：`payload_signing_key` 应为高熵随机值（如 `openssl rand -hex 32`）。
  弱口令可被离线枚举（MAC 帧即离线验证材料）；MAC 派生已按用途域分隔
  （payload/wire 各自独立子密钥），但共享主密钥的强度仍是单点。

## 启动 Worker 节点

```bash
# 前台常驻，SIGINT/SIGTERM 触发优雅 drain
uv run actant worker --log-level info

# 自定义参数
uv run actant worker --max-concurrent-tasks 8 --scheduler priority

# 常驻重放未完成工作流（崩溃恢复）
uv run actant worker --host-flows
```

显式指定 `--data-dir` 后节点使用上文表格中 `local` 的默认 preset；内网部署请加
`--discovery none`，并同时提供 `--bootstrap-nodes` 与 `--gossip-bootstrap-peers`
（见上文「内网 / 离线部署」）。

## 节点标签与配额

```python
cfg = _ActantConfig(
    payload_signing_key="secret",
    role="worker",
    node_labels={"region": "cn", "gpu": "a100"},
    node_quotas={"gpu": 2},
)
```

任务放置读取的节点侧数据都在这里声明：标签、命名配额与角色。字段与读法的
对应关系、配额扣减与广播语义见 [任务 · 数据来源](tasks.md#placement-sources)。

## 执行池与进程隔离

一个节点可以有多个本地执行池：每个池独立的 worker 容量与启动规格，任务用
`pool=` 选中。池名同时是节点配额键，声明池即同时声明了该池的放置容量。

```python
from actant import task
from actant.ext import Pool, runtime_config

cfg = (
    runtime_config()
    .pools(
        Pool.default(workers=4),                       # 未声明 pool= 的任务
        Pool.gpu(0, workers=1, env={"CUDA_VISIBLE_DEVICES": "0"}),
    )
    .build()
)

@task(pool="gpu0")
def train(model): ...
```

池的 `launcher` 在「解释器 + 模块入口」前加一段受信任的启动前缀，用于
namespace / 容器隔离：

```python
Pool.cpu("sandbox", workers=2, launcher=("/usr/bin/nsjail", "-Mo", "--"))
```

实际命令为 `<launcher...> <python> -m actant._internal.tasks.worker`，因此
launcher 必须把 stdin/stdout/stderr 原样透传给 Python worker，并透传退出码与
信号（取消/强杀依赖它）。容器示例：

```python
Pool.cpu("container", launcher=("docker", "run", "--rm", "-i", "my-actant-worker:latest"))
```

限制与注意：

- 容器内必须有 Python 与已安装的 `actant`（镜像内置或挂载 venv）；`PYTHONPATH`
  已由绑定层注入，但路径必须在容器内可见；
- `docker run` 用 `-i`，不要加 `-t`，否则 stdout 会被伪终端改写；
- 前缀只改变 exec 命令，**不是安全边界**：真正的隔离由 nsjail / 容器 /
  systemd 单元提供；`payload_signing_key` 只保证载荷完整性，不隔离代码；
- launcher 吞掉信号或自行退出会让取消与 crash failover 语义退化，部署前需验证
  强杀路径。

字段与默认值见[配置项](../reference/configuration.md)。

## 可观测性

运行时环境变量（`ACTANT_TRACING` / `ACTANT_TOKIO_CONSOLE` / `ACTANT_DISCOVERY` / `ACTANT_PAYLOAD_KEY`）及其源码读取位置统一见[配置项 · 环境变量](../reference/configuration.md)，本页不重复维护。

## 下一步

- [Worker 运行模型](../architecture/worker-model.md)：进程池、超时、崩溃故障转移与可调参数。
- [排障](../operations/troubleshooting.md)。
