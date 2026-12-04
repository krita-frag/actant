# CLI

> 本页由 `scripts/gen_api_reference.py` 从源码生成，请勿手工编辑。

命令的完整参数以 `actant --help` / `actant-service --help` 为准；本页由 CLI 的 `--help` 输出生成。离线命令由核心包 `actant` 提供，在线命令由可选扩展 `extensions/act-service` 的 `actant-service` 提供。

## `actant`

```text
usage: actant [-h] [--version] <command> ...

Actant CLI — P2P 分布式任务编排引擎

positional arguments:
  <command>
    worker    启动 Worker 节点（可选内嵌 act-service 控制面）
    metrics   指标导出（serve 启动独立 exporter）
    status    查询本地 Runtime 离线摘要（版本、capability、持久化节点信息）
    identity  查看或初始化节点身份（endpoint id，用于 allowed_peer_ids 登记）
    backup    备份创建、校验与恢复（create / verify / restore）
    doctor    本地预检：Python / SDK / 平台 / 目录 / 身份 / 配置 / 密钥 / 服务
    version   显示版本号

options:
  -h, --help  show this help message and exit
  --version   show program's version number and exit
```

## `actant worker`

```text
usage: actant worker [-h] [--name NAME] [--data-dir DATA_DIR]
                     [--log-level {debug,info,warning,error}] [--role {both,orchestrator,worker}]
                     [--config CONFIG] [--host-flows]
                     [--max-concurrent-tasks MAX_CONCURRENT_TASKS]
                     [--default-task-timeout-ms DEFAULT_TASK_TIMEOUT_MS]
                     [--drain-timeout-secs DRAIN_TIMEOUT_SECS]
                     [--remote-fallback-delay-ms REMOTE_FALLBACK_DELAY_MS]
                     [--scheduler {priority,fifo}] [--bootstrap-nodes BOOTSTRAP_NODES]
                     [--gossip-bootstrap-peers GOSSIP_BOOTSTRAP_PEERS]
                     [--discovery {none,local,dns}] [--listen-ip LISTEN_IP]
                     [--listen-port LISTEN_PORT] [--relay-endpoints RELAY_ENDPOINTS]
                     [--heartbeat-interval-ms HEARTBEAT_INTERVAL_MS]
                     [--failure-timeout-ms FAILURE_TIMEOUT_MS]
                     [--payload-signing-key PAYLOAD_SIGNING_KEY]
                     [--payload-signing-key-file PAYLOAD_SIGNING_KEY_FILE]
                     [--metrics-port METRICS_PORT] [--import IMPORTS]
                     [--service-host SERVICE_HOST] [--service-port SERVICE_PORT]
                     [--service-auth-key-file SERVICE_AUTH_KEY_FILE] [--service-allow-insecure]

options:
  -h, --help            show this help message and exit
  --import IMPORTS      启动前导入的 Python 模块（可重复；用于注册 flow 定义）
  --service-host SERVICE_HOST
                        同时启动 act-service 的监听地址（设置后启用内嵌控制面）
  --service-port SERVICE_PORT
                        act-service 监听端口（默认 8000；仅 --service-host 时生效）
  --service-auth-key-file SERVICE_AUTH_KEY_FILE
                        act-service HMAC 密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE /
                        ACT_SERVICE_AUTH_KEY）
  --service-allow-insecure
                        允许 act-service 无鉴权监听非 loopback 地址（仅可信网络）

节点与生命周期:
  --name NAME           节点名称（默认取持久身份的 endpoint id，保证集群内唯一且重启稳定）
  --data-dir DATA_DIR   持久化数据目录（默认使用系统临时目录）
  --log-level {debug,info,warning,error}
                        Python 侧日志级别（默认 info；Rust 侧用 RUST_LOG 环境变量）
  --role {both,orchestrator,worker}
                        节点拓扑角色（默认 both）。orchestrator 只编排不执行本地任务；worker 只执行任务、不 claim workflow、不驱动
                        flow host
  --config CONFIG       JSON 配置文件路径；未显式指定的命令行参数从文件取值，命令行优先
  --host-flows          常驻 flow host：持续扫描 data_dir 中未完成工作流并从 journal 重放，包括其他进程 start_flow 提交的工作流。

执行与调度:
  --max-concurrent-tasks MAX_CONCURRENT_TASKS
                        单节点最大并发任务数（默认 CPU 核数）
  --default-task-timeout-ms DEFAULT_TASK_TIMEOUT_MS
                        任务默认超时毫秒（默认 30000）
  --drain-timeout-secs DRAIN_TIMEOUT_SECS
                        退出时等待在途任务的最长秒数（默认 30）
  --remote-fallback-delay-ms REMOTE_FALLBACK_DELAY_MS
                        本地无法执行时任务重新入队前的延迟毫秒（默认 500）
  --scheduler {priority,fifo}
                        调度器类型（默认 priority）

网络:
  --bootstrap-nodes BOOTSTRAP_NODES
                        逗号分隔的 bootstrap 节点地址（完整 endpoint_addr）；其中的 endpoint id 会自动用于 gossip 引导
  --gossip-bootstrap-peers GOSSIP_BOOTSTRAP_PEERS
                        逗号分隔的 gossip 引导对端 endpoint ID；仅在只有 id、没有地址时需要，bootstrap-nodes 里的 id 会自动并入
  --discovery {none,local,dns}
                        节点发现 preset（默认 none；显式 --data-dir 时为 local）。纯内网/离线用 none；也可用
                        ACTANT_DISCOVERY 环境变量覆盖
  --listen-ip LISTEN_IP
                        P2P 监听 IPv4 地址（默认所有接口；内网部署建议显式指定）
  --listen-port LISTEN_PORT
                        P2P 监听端口（默认随机端口）
  --relay-endpoints RELAY_ENDPOINTS
                        逗号分隔的自建 relay URL 列表（覆盖 preset 自带 relay）

故障转移:
  --heartbeat-interval-ms HEARTBEAT_INTERVAL_MS
                        故障转移心跳间隔毫秒
  --failure-timeout-ms FAILURE_TIMEOUT_MS
                        故障转移超时判定毫秒

安全:
  --payload-signing-key PAYLOAD_SIGNING_KEY
                        P2P payload 签名密钥（也可用 ACTANT_PAYLOAD_KEY 环境变量）；集群内所有节点必须一致，未提供则禁用签名。注意：CLI
                        是通用工具定位，只设置密钥本身，不强制 Runtime.production() 的生产安全硬约束（非空 allowed_peer_ids
                        白名单、强制心跳记录签名）——生产部署请用 Runtime.production()
  --payload-signing-key-file PAYLOAD_SIGNING_KEY_FILE
                        从文件读取 payload 签名密钥（也可用 ACTANT_PAYLOAD_KEY_FILE）；优先于 --payload-signing-
                        key，避免密钥进入命令历史

指标:
  --metrics-port METRICS_PORT
                        若指定，在该端口启动 Prometheus HTTP exporter（/metrics 端点）

--config 的 JSON 键（命令行参数优先）：
  node       {name, data_dir, role}
  network    {discovery, bootstrap_nodes, gossip_bootstrap_peers,
              relay_endpoints, listen_ip, listen_port}
  failover   {heartbeat_interval_ms, failure_timeout_ms}
  execution  {max_concurrent_tasks, default_task_timeout_ms,
              drain_timeout_secs, remote_fallback_delay_ms, scheduler}
  lifecycle  {host_flows}
  metrics    {port}
  secrets    {payload_signing_key_file}
```

## `actant metrics serve`

```text
usage: actant metrics serve [-h] [--log-level {debug,info,warning,error}] [--port PORT]

options:
  -h, --help            show this help message and exit
  --log-level {debug,info,warning,error}
                        Python 侧日志级别（默认 info；Rust 侧用 RUST_LOG 环境变量）
  --port PORT           HTTP 监听端口（默认 9100）
```

## `actant status`

```text
usage: actant status [-h] [--data-dir DATA_DIR] [--json]

options:
  -h, --help           show this help message and exit
  --data-dir DATA_DIR  持久化数据目录（读取 node_meta.json 获取节点信息）
  --json               输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant identity show`

```text
usage: actant identity show [-h] --data-dir DATA_DIR [--json]

options:
  -h, --help           show this help message and exit
  --data-dir DATA_DIR  持久化数据目录
  --json               输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant identity init`

```text
usage: actant identity init [-h] --data-dir DATA_DIR [--json]

options:
  -h, --help           show this help message and exit
  --data-dir DATA_DIR  持久化数据目录
  --json               输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant backup create`

```text
usage: actant backup create [-h] --data-dir DATA_DIR [--json] path

positional arguments:
  path                 备份输出目录（必须为空或不存在）

options:
  -h, --help           show this help message and exit
  --data-dir DATA_DIR  持久化数据目录
  --json               输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant backup verify`

```text
usage: actant backup verify [-h] [--json] path

positional arguments:
  path        备份目录（backup_data_dir 的输出）

options:
  -h, --help  show this help message and exit
  --json      输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant backup restore`

```text
usage: actant backup restore [-h] --data-dir DATA_DIR [--yes] [--json] path

positional arguments:
  path                 备份目录

options:
  -h, --help           show this help message and exit
  --data-dir DATA_DIR  持久化数据目录
  --yes                确认覆盖目标 store；旧目录会改名为 store.bak-<时间>
  --json               输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant doctor`

```text
usage: actant doctor [-h] [--data-dir DATA_DIR] [--config CONFIG]
                     [--payload-signing-key-file PAYLOAD_SIGNING_KEY_FILE]
                     [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                     [--timeout TIMEOUT] [--json]

options:
  -h, --help            show this help message and exit
  --data-dir DATA_DIR   持久化数据目录
  --config CONFIG       worker JSON 配置路径（可选预检）
  --payload-signing-key-file PAYLOAD_SIGNING_KEY_FILE
                        从文件读取 payload 签名密钥（也可用 ACTANT_PAYLOAD_KEY_FILE）；优先于 --payload-signing-
                        key，避免密钥进入命令历史
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 2）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant version`

```text
usage: actant version [-h] [--json]

options:
  -h, --help  show this help message and exit
  --json      输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

以下命令由 `actant-service` 提供（需要安装 `extensions/act-service`）：

## `actant-service`

```text
usage: actant-service [-h] <command> ...

Actant 服务层 CLI — 通过协议 v1 访问已启动的服务节点

positional arguments:
  <command>
    health    查询服务节点健康快照（ready / worker / store / lifecycle）
    inspect   检查节点 / 工作流 / 任务 / 定义 / 返回值
    journal   读取工作流 journal / history；支持增量与有界 follow
    pending   列出工作流中尚未开始的节点与阻塞原因
    deferred  列出本节点处于放置 / 配额延后的任务
    why       查询单任务的放置 / 配额延后原因
    cancel    取消工作流（破坏性写操作，需 --yes）
    signal    向工作流等待点递交信号
    drain     排空或恢复本节点（写操作，需 --yes）
    submit    按宿主已登记定义提交工作流
    resubmit  按原 invocation 克隆并重跑工作流
    bundle    生成有界诊断包（health / metrics / store / workflows / journal）
    tui       打开终端控制台（需要 act-tui 扩展；写操作需确认）

options:
  -h, --help  show this help message and exit
```

## `actant-service health`

```text
usage: actant-service health [-h] [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                             [--timeout TIMEOUT] [--json]

options:
  -h, --help            show this help message and exit
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service inspect node`

```text
usage: actant-service inspect node [-h] [--service-url SERVICE_URL]
                                   [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT] [--json]

options:
  -h, --help            show this help message and exit
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service inspect workflows`

```text
usage: actant-service inspect workflows [-h] [--archived] [--limit LIMIT]
                                        [--service-url SERVICE_URL]
                                        [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT]
                                        [--json | --ndjson]

options:
  -h, --help            show this help message and exit
  --archived            包含已归档 / 已淘汰工作流
  --limit LIMIT         最多返回的工作流数（默认 100）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
  --ndjson              一行一个 JSON 对象（适合管道与逐条消费）
```

## `actant-service inspect result`

```text
usage: actant-service inspect result [-h] [--service-url SERVICE_URL]
                                     [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT] [--json]
                                     workflow_id

positional arguments:
  workflow_id           工作流 ID

options:
  -h, --help            show this help message and exit
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service inspect definitions`

```text
usage: actant-service inspect definitions [-h] [--limit LIMIT] [--service-url SERVICE_URL]
                                          [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT]
                                          [--json | --ndjson]

options:
  -h, --help            show this help message and exit
  --limit LIMIT         最多返回的定义数（默认 100）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
  --ndjson              一行一个 JSON 对象（适合管道与逐条消费）
```

## `actant-service inspect wait-points`

```text
usage: actant-service inspect wait-points [-h] [--active-only] [--service-url SERVICE_URL]
                                          [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT]
                                          [--json | --ndjson]
                                          workflow_id

positional arguments:
  workflow_id           工作流 ID

options:
  -h, --help            show this help message and exit
  --active-only         只输出仍在等待信号的 key
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
  --ndjson              一行一个 JSON 对象（适合管道与逐条消费）
```

## `actant-service inspect workflow`

```text
usage: actant-service inspect workflow [-h] [--limit LIMIT] [--service-url SERVICE_URL]
                                       [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT]
                                       [--json]
                                       workflow_id

positional arguments:
  workflow_id           工作流 ID

options:
  -h, --help            show this help message and exit
  --limit LIMIT         最多返回的行数 / 事件数（默认 100）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service inspect task`

```text
usage: actant-service inspect task [-h] [--workflow WORKFLOW] [--limit LIMIT]
                                   [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                                   [--timeout TIMEOUT] [--json]
                                   task_id

positional arguments:
  task_id               任务 ID

options:
  -h, --help            show this help message and exit
  --workflow WORKFLOW   工作流 ID（省略时扫描最近 --limit 个工作流）
  --limit LIMIT         省略 --workflow 时最多扫描的工作流数（默认 100）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service journal`

```text
usage: actant-service journal [-h] [--raw] [--after AFTER] [--follow]
                              [--follow-timeout FOLLOW_TIMEOUT] [--limit LIMIT]
                              [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                              [--timeout TIMEOUT] [--json | --ndjson]
                              workflow_id

positional arguments:
  workflow_id           工作流 ID

options:
  -h, --help            show this help message and exit
  --raw                 读取底层事件历史（get_workflow_history）而不是稳定 journal
  --after AFTER         增量游标 <seq>:<timestamp_ns>:<logical>
  --follow              轮询增量直到 --follow-timeout 或达到 --limit
  --follow-timeout FOLLOW_TIMEOUT
                        --follow 的最长秒数（默认 15）
  --limit LIMIT         最多返回的行数 / 事件数（默认 100）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
  --ndjson              一行一个 JSON 对象（适合管道与逐条消费）
```

## `actant-service pending`

```text
usage: actant-service pending [-h] [--limit LIMIT] [--service-url SERVICE_URL]
                              [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT]
                              [--json | --ndjson]
                              workflow_id

positional arguments:
  workflow_id           工作流 ID

options:
  -h, --help            show this help message and exit
  --limit LIMIT         最多返回的行数 / 事件数（默认 100）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
  --ndjson              一行一个 JSON 对象（适合管道与逐条消费）
```

## `actant-service deferred`

```text
usage: actant-service deferred [-h] [--limit LIMIT] [--service-url SERVICE_URL]
                               [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT]
                               [--json | --ndjson]

options:
  -h, --help            show this help message and exit
  --limit LIMIT         最多返回的行数 / 事件数（默认 100）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
  --ndjson              一行一个 JSON 对象（适合管道与逐条消费）
```

## `actant-service why`

```text
usage: actant-service why [-h] [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                          [--timeout TIMEOUT] [--json]
                          task_id

positional arguments:
  task_id               任务 ID

options:
  -h, --help            show this help message and exit
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service cancel`

```text
usage: actant-service cancel [-h] [--yes] [--service-url SERVICE_URL]
                             [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT] [--json]
                             workflow_id

positional arguments:
  workflow_id           工作流 ID

options:
  -h, --help            show this help message and exit
  --yes                 确认取消
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service signal`

```text
usage: actant-service signal [-h] [--payload PAYLOAD | --payload-file PAYLOAD_FILE]
                             [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                             [--timeout TIMEOUT] [--json]
                             workflow_id key

positional arguments:
  workflow_id           工作流 ID
  key                   等待点 key

options:
  -h, --help            show this help message and exit
  --payload PAYLOAD     信号 payload：明文或 base64:… 前缀（默认空）
  --payload-file PAYLOAD_FILE
                        从文件读取二进制 payload
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service drain`

```text
usage: actant-service drain [-h] [--resume] [--yes] [--service-url SERVICE_URL]
                            [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT] [--json]

options:
  -h, --help            show this help message and exit
  --resume              恢复本节点（默认排空）
  --yes                 确认执行
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service submit`

```text
usage: actant-service submit [-h] [--args ARGUMENTS | --args-file ARGUMENTS_FILE]
                             [--timeout-ms TIMEOUT_MS] [--failure-strategy FAILURE_STRATEGY]
                             [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                             [--timeout TIMEOUT] [--json]
                             definition

positional arguments:
  definition            定义引用 <name> 或 <name>@<version>

options:
  -h, --help            show this help message and exit
  --args ARGUMENTS      JSON 参数：数组=位置参、对象=关键字参、标量=单参（如 '[1,"x"]'）
  --args-file ARGUMENTS_FILE
                        从 JSON 文件读取参数（- 读 stdin）
  --timeout-ms TIMEOUT_MS
                        本次工作流超时毫秒（省略用定义 / 引擎默认）
  --failure-strategy FAILURE_STRATEGY
                        失败策略（省略用定义 / 引擎默认）
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service resubmit`

```text
usage: actant-service resubmit [-h] [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                               [--timeout TIMEOUT] [--json]
                               workflow_id

positional arguments:
  workflow_id           工作流 ID

options:
  -h, --help            show this help message and exit
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service bundle`

```text
usage: actant-service bundle [-h] --output OUTPUT [--limit LIMIT] [--events EVENTS]
                             [--since SINCE] [--service-url SERVICE_URL]
                             [--auth-key-file AUTH_KEY_FILE] [--timeout TIMEOUT] [--json]

options:
  -h, --help            show this help message and exit
  --output OUTPUT       输出文件路径，或 - 写 stdout（- 与 --json 互斥）
  --limit LIMIT         包含的工作流数（默认 20）
  --events EVENTS       每个工作流保留的 journal 事件数（默认 50）
  --since SINCE         只保留最近窗口的 journal 事件，如 15m / 2h
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；兼容 ACT_SERVICE_AUTH_KEY）
  --timeout TIMEOUT     单次请求超时秒数（默认 30）
  --json                输出稳定 JSON 对象（schema_version/kind/ok/data/error）
```

## `actant-service tui`

```text
usage: actant-service tui [-h] [--service-url SERVICE_URL] [--auth-key-file AUTH_KEY_FILE]
                          [--refresh-s REFRESH_S] [--archived]

options:
  -h, --help            show this help message and exit
  --service-url SERVICE_URL
                        服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）
  --auth-key-file AUTH_KEY_FILE
                        HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE）
  --refresh-s REFRESH_S
                        列表刷新间隔秒（默认 2）
  --archived            启动即包含已归档 / 已淘汰工作流
```
