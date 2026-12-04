# 配置项

> 本页由 `scripts/gen_api_reference.py` 从源码生成，请勿手工编辑。

字段名与默认值来自 `actant/actant.pyi` 的构造签名。运行时行为说明见 [Worker 运行模型](../architecture/worker-model.md) 与 [部署与发现](../guide/deployment.md)。

## `_ActantConfig`

Rust ``ActantConfig`` 的 PyO3 桥。

Worker 相关默认值（均取自 Rust 侧默认值）：
- ``max_concurrent_tasks`` 默认 ``num_cpus``；
- ``worker_pools`` 为空且 ``max_concurrent_tasks > 0`` 时核心合成单个
  ``default`` 池，容量取该值；``0`` 表示 submit-only（不拉起 worker）；
- ``crash_failover_max_attempts`` 默认 3；
- ``starvation_timeout_ms`` 默认 ``30000``（``0`` 表示不设上限）。

| 参数 | 类型 | 默认值 |
| --- | --- | --- |
| `payload_signing_key` | `str` | `必填` |
| `network` | `_NetworkConfig \| None` | `None` |
| `failover` | `_FailoverConfig \| None` | `None` |
| `gossip` | `_GossipConfig \| None` | `None` |
| `max_concurrent_tasks` | `int \| None` | `None` |
| `default_task_timeout_ms` | `int \| None` | `None` |
| `drain_timeout_secs` | `int \| None` | `None` |
| `remote_fallback_delay_ms` | `int \| None` | `None` |
| `scheduler` | `str \| None` | `None` |
| `require_payload_signing` | `bool` | `False` |
| `crash_failover_max_attempts` | `int \| None` | `None` |
| `node_labels` | `dict[str, str] \| None` | `None` |
| `store` | `_StoreConfig \| None` | `None` |
| `prefetch_min` | `int \| None` | `None` |
| `prefetch_max` | `int \| None` | `None` |
| `worker_cancel_grace_ms` | `int \| None` | `None` |
| `pending_result_channel_capacity` | `int \| None` | `None` |
| `completed_retention_count` | `int \| None` | `None` |
| `max_history_events` | `int \| None` | `None` |
| `persist_flush_interval_ms` | `int \| None` | `None` |
| `state_poll_interval_ms` | `int \| None` | `None` |
| `starvation_timeout_ms` | `int \| None` | `None` |
| `node_quotas` | `dict[str, int] \| None` | `None` |
| `role` | `str \| None` | `None` |
| `worker_pools` | `Sequence[tuple[str, int, Sequence[str], dict[str, str]]] \| None` | `None` |

## `_NetworkConfig`

P2P 网络配置。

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

| 参数 | 类型 | 默认值 |
| --- | --- | --- |
| `preset` | `str \| None` | `None` |
| `bootstrap_nodes` | `list[str] \| None` | `None` |
| `max_pending_direct_requests` | `int` | `1024` |
| `gossip_bootstrap_peers` | `list[str] \| None` | `None` |
| `max_message_size` | `int` | `16777216` |
| `allowed_peer_ids` | `list[str] \| None` | `None` |
| `direct_request_timeout_ms` | `int` | `30000` |
| `listen_port` | `int` | `0` |
| `listen_ip` | `str` | `''` |
| `event_channel_capacity` | `int` | `1024` |
| `dns_origin_domain` | `str` | `''` |
| `relay_endpoints` | `list[str] \| None` | `None` |
| `require_signed_records` | `bool` | `False` |

## `_FailoverConfig`

| 参数 | 类型 | 默认值 |
| --- | --- | --- |
| `heartbeat_interval_ms` | `int \| None` | `None` |
| `failure_timeout_ms` | `int \| None` | `None` |
| `lease_expiry_check_interval_secs` | `int \| None` | `None` |
| `lease_duration_ms` | `int \| None` | `None` |

## `_GossipConfig`

Gossip 同步配置。所有字段的默认值取自 Rust ``GossipConfig::default()``（单一来源）。

| 参数 | 类型 | 默认值 |
| --- | --- | --- |
| `heads_broadcast_interval_ms` | `int \| None` | `None` |

## `_RetryPolicy`

| 参数 | 类型 | 默认值 |
| --- | --- | --- |
| `max_retries` | `int` | `3` |
| `delay_ms` | `int` | `1000` |
| `backoff_multiplier` | `float` | `2.0` |
| `max_delay_ms` | `int` | `60000` |

## `_StoreConfig`

本地持久化配置（LMDB）。

``map_size`` 是 mmap 虚拟地址上限，不预分配磁盘；``sync_mode`` 取
``"sync"``（提交即 fsync，默认）、``"no_meta_sync"``（数据页 fsync、
meta 页异步刷盘，OS 崩溃时可能回退到上一个 meta）或 ``"no_sync"``
（跳过 fsync，依赖 OS page cache 刷盘）。

| 参数 | 类型 | 默认值 |
| --- | --- | --- |
| `data_dir` | `str \| None` | `None` |
| `map_size` | `int \| None` | `None` |
| `max_dbs` | `int \| None` | `None` |
| `sync_mode` | `str \| None` | `None` |

## 环境变量

| 变量 | 读取位置 | 作用 |
| --- | --- | --- |
| `ACTANT_DISCOVERY` | `src/py/config.rs` | 覆盖 `network.preset`；CI 用 `ACTANT_DISCOVERY=none` 强制离线 |
| `ACTANT_PAYLOAD_KEY` | `actant/cli.py` | `actant worker` 的 payload 签名密钥；未设置时禁用签名（集群内必须一致） |
| `ACTANT_PAYLOAD_KEY_FILE` | `actant/cli.py` | 从文件读取 payload 签名密钥；优先于 `ACTANT_PAYLOAD_KEY`，避免密钥进入命令历史 |
| `ACTANT_SERVICE_URL` | `actant/cli_common.py` | `actant-service` 在线命令（health / inspect / journal / pending / deferred / why / submit / resubmit / cancel / signal / drain / bundle / tui）的服务基地址；`actant doctor` 的服务探针也读取 |
| `ACT_SERVICE_AUTH_KEY_FILE` | `actant/cli_common.py` | `actant-service` 在线命令与 `actant doctor` 的 HMAC 鉴权密钥文件；优先于 `ACT_SERVICE_AUTH_KEY` |
| `ACT_SERVICE_AUTH_KEY` | `actant/cli_common.py` | HMAC 鉴权密钥（兼容 act-tui；建议改用 `ACT_SERVICE_AUTH_KEY_FILE`） |
| `ACTANT_TRACING` | `crates/actant-core/src/observability.rs` | 设置后启用 Rust `tracing` 结构化日志（过滤级别由 `RUST_LOG` 控制） |
| `ACTANT_TOKIO_CONSOLE` | `crates/actant-core/src/observability.rs` | 设置后启用 tokio-console（需 `tokio-console` feature；与 `ACTANT_TRACING` 同时设置时合并为一个 subscriber） |
| `RUST_LOG` | `crates/actant-core/src/observability.rs` | `tracing` 过滤表达式（如 `actant=debug`）；未设置时默认 `info` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `crates/actant-core/src/metrics.rs` | 非空时挂载 OTLP gRPC metric exporter（如 `http://localhost:4317`） |
| `OTEL_EXPORTER_OTLP_HEADERS` | `crates/actant-core/src/metrics.rs` | OTLP 认证头，`key=value,key=value` 格式 |
| `OTEL_METRIC_EXPORT_INTERVAL` | `opentelemetry_sdk（PeriodicReader）` | OTLP 周期导出间隔（毫秒，默认 60000） |

测试专用：`ACTANT_SKIP_BUILD_CHECK=1` 跳过原生扩展新鲜度检查，见 [测试](../contributing/testing.md)。
