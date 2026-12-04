# 服务层（L2）

服务层把已有的 Runtime 原语映射为**进程边界**，不新增执行语义。它回答的问题是：
调用方如何在不共享 `data_dir`、不要求当前进程导入 flow 代码的前提下，提交、
查询、取消、发送信号并订阅工作流。

> 一句话：核心负责「崩溃、重放、failover 之后仍然正确」；服务层负责「跨进程
> 调用如何抵达这些原语」。调度平台、控制面 UI、租户与鉴权仍属第 3 层。

## 包布局

服务层是可选的**传输扩展**，不随 `actant` 核心包发布：核心包只提供引擎与进程内
SDK，HTTP/JSON 入口按需安装 `extensions/act-service`。

| 文件 | 职责 |
| --- | --- |
| `extensions/act-service/act_ext_service/definitions.py` | `DefinitionRef`、内容指纹、宿主侧定义解析与稳定错误码 |
| `extensions/act-service/act_ext_service/protocol.py` | HTTP/JSON + SSE 协议 v1，以及无第三方依赖的客户端 |
| `extensions/act-service/act_ext_service/auth.py` | HMAC 请求签名与 nonce 防重放校验 |
| `extensions/act-service/act_ext_service/genkey.py` | 共享密钥生成器（`python -m act_ext_service.genkey`） |
| `extensions/act-service/act_ext_service/client.py` | 服务客户端连接与稳定错误码映射 |
| `extensions/act-service/act_ext_service/cli.py` | `actant-service` 在线命令行（health / inspect / submit / ...） |

扩展的业务代码只依赖 `actant` 的公开面（`actant`、`actant.actant`、
`actant.workflow`、`actant.exceptions`、`actant.cli_common`），不引用
`actant._internal`——核心换内部结构时这里不会跟着碎。两个 CLI 入口共享
`actant.cli_common` 的输出契约、退出码与连接参数声明，保证 `--json` 结构与
退出码一致。

`worker_client.py`（pull worker）与 `readmodel.py`（跨节点读模型）尚未落地：
它们依赖任务租约语义，须待租约机制稳定后再实现。当前不创建占位实现。

## 定义寻址

提交方只需要一个引用：

```python
from act_ext_service import DefinitionRef, DefinitionResolver

ref = DefinitionResolver().reference("etl-daily")   # 本进程已导入定义时
# 或由部署清单提供：
ref = DefinitionRef(name="etl-daily", version=3, hash="<sha256>")
```

宿主进程用 `DefinitionResolver.resolve(ref)` 校验三件事：

1. 名字已登记 → 否则 `DefinitionNotFoundError`（`kind="definition_not_found"`）；
2. 版本一致 → 否则 `DefinitionVersionMismatchError`（`kind="definition_version_mismatch"`）；
3. 内容指纹一致 → 否则 `DefinitionHashMismatchError`（`kind="definition_hash_mismatch"`）。

错误码经协议原样透传，客户端以 `kind` 分支，不依赖消息文本。

### 指纹口径

`definition_hash()` 对以下内容做 SHA-256：

- flow 名、版本、`timeout_ms`、`failure_strategy`、同步/异步标记；
- 函数字节码、常量与嵌套代码。

计算前把 `co_filename` 与 `co_firstlineno` 归一化，因此同一份代码部署在不同
路径、不同行偏移下指纹一致。**被 flow 体引用的模块级全局实现不在指纹内**：
那是导入图的事实，不是定义本身；若全局逻辑变化会影响重放，应提升 `version`。
Python 主/次版本升级可能改变字节码，跨版本部署同样应提升 `version`。

## 协议 v1

服务端包装一个已启动的 `Runtime`：

```python
from actant import Runtime
from act_ext_service import ServiceServer

with Runtime() as rt:
    with ServiceServer(rt) as server:
        print(server.base_url)   # 默认 127.0.0.1 + 内核分配端口
        ...
```

客户端只依赖标准库：

```python
from act_ext_service import DefinitionRef, ServiceClient

client = ServiceClient("http://127.0.0.1:8000")
workflow_id = client.submit(ref, 41)       # 参数经 cloudpickle 传输
state = client.state(workflow_id)
result = client.result(workflow_id)
client.signal(workflow_id, "approve", b"ok")
client.cancel(workflow_id)
for event in client.subscribe(workflow_id):
    print(event["kind"])
```

**提交语义**：`POST /v1/workflows`（`submit`）接受可选 `idempotency_key`。
携带时，服务端在内存账本里把该键映射到首次的 `workflow_id`：同键重试
（含并发重试）返回同一个工作流并附 `idempotent_replay: true`，不会重复执行。
账本有容量上限（超出逐出最旧键，之后同键重试等价于新提交），因此它是
**进程内、尽力而为**的安全重试手段，不跨重启；需要跨重启去重的调用方应
使用业务级唯一键在 `list` 侧查重。不带该键时行为不变（每次生成新
`workflow_id`）。

### 端点

| 方法 | 路径 | 语义 |
| --- | --- | --- |
| `POST` | `/v1/workflows` | 按 `DefinitionRef` 提交 |
| `GET` | `/v1/workflows` | 列出工作流（`include_archived=1` 含已归档） |
| `GET` | `/v1/workflows/{id}` | 状态快照（不存在时 `state=null`） |
| `GET` | `/v1/workflows/{id}/result` | 持久化返回值 |
| `POST` | `/v1/workflows/{id}/cancel` | 取消 |
| `POST` | `/v1/workflows/{id}/signal` | 递交等待点信号 |
| `GET` | `/v1/workflows/{id}/journal` | 稳定 journal；`?after=<seq>:<ts>:<logical>` 只返回增量，响应含 `next_cursor`；`raw=1` 读底层事件历史（同样支持 `after`） |
| `GET` | `/v1/workflows/{id}/pending` | 尚未开始的节点与阻塞原因（上游依赖 / 放置延后） |
| `GET` | `/v1/tasks/{task_id}?workflow=<id>&limit=<n>` | 按任务 id 单点查询；省略 `workflow` 时扫描最近 `limit` 个工作流 |
| `GET` | `/v1/workflows/{id}/events` | SSE 订阅 journal 增量，终态后发送 `event: end` |
| `GET` | `/v1/nodes` | 集群视图（本节点快照 + 在线 peer） |
| `PATCH` | `/v1/nodes/self` | 更新本节点运行状态（draining） |
| `GET` | `/v1/health` | 本节点健康 / 就绪快照 |
| `GET` | `/v1/deferred` | 本节点放置 / 配额延后任务 |
| `GET` | `/v1/why?task_id=<id>` | 单任务最近一次延后原因 |
| `GET` | `/v1/bundle?workflows=<n>&events=<n>` | 有界诊断包（health / store / peers / deferred / metrics / 工作流摘要与 journal 尾部） |
| `GET` | `/v1/definitions` | 宿主已登记定义的引用列表 |

### 载荷编码

- 提交参数：`cloudpickle.dumps((args, kwargs))` 后 base64；核心仍把载荷视为
  不透明字节。
- 状态、结果、事件：JSON；其中 `bytes` 编码为 `{"$bytes": "<base64>"}`，
  JSON 无法表达的 Python 对象编码为 `{"$pickle": "<base64>"}`。

### 边界与限制

!!! danger "部署红线"
    服务端会对客户端载荷执行 `cloudpickle.loads`——等于把代码执行权交给能连接
    到该端口的人。**默认（未设置 `auth_key`）协议没有鉴权**，只适合 loopback
    或可信网络；设置 `auth_key` 后所有请求（含 SSE 订阅）都必须携带
    `X-Act-Timestamp` / `X-Act-Nonce` / `X-Act-Signature` 签名头。`host` 默认
    只允许 loopback；非 loopback 监听必须显式传入 `allow_insecure=True` 或
    设置 `auth_key`，并置于已完成身份认证与网络隔离的可信反向代理之后；
    不要把 `base_url` 暴露到公网、共享 VPC 或未隔离的容器网络。

- **鉴权（可选）**：`ServiceServer(auth_key=...)` 启用 HMAC 请求签名，签名覆盖
  method / path?query / timestamp / nonce / body-hash，时间窗 + nonce 缓存
  防重放。签名防伪造、篡改与重放，**不加密内容**：journal 明文在网段内仍可被
  嗅探，防读需 TLS 或 iroh（第 3 层）。未携带签名头的请求在读取请求体之前即
  返回 `401 auth_failed`；`ServiceClient` / act-tui 的 SSE 订阅在同一密钥下
  自动签名，错钥立即报 `AuthError` 而不是按断流重试。密钥可用
  `python -m act_ext_service.genkey` 生成。
- **绑定护栏**：默认只允许 loopback（`127.0.0.1` / `::1` / `localhost`）；
  `host="0.0.0.0"` 等非 loopback 地址需显式 `allow_insecure=True` 或设置
  `auth_key`，启动时记录 WARN。
- **请求体上限**：提交与信号请求体上限 64 MiB，超出返回 413 `payload_too_large`。
- **反序列化即执行**：服务端会 `cloudpickle.loads` 客户端载荷；不要把端口暴露
  给不可信来源。
- **服务不接管 Runtime 生命周期**：`ServiceServer` 只调用 `start_flow` /
  `get_workflow_*` / `cancel_workflow` / `signal_wait_point` 等既有方法；执行仍由
  `Runtime.host_flows` 在持有定义的进程内驱动。
- **非集群调度器**：没有队列实体、公平调度、抢占或 worker 拉取；这些不在服务层
  的职责内。

## 外部读模型

服务层只读本节点 Runtime，不提供中心元数据库。外部控制面按以下方式构建投影：

1. **冷启动**：`get_workflow_state` / `get_workflow_state_summary` 建立基线；
   `list_workflows` 枚举工作流。
2. **增量**：`GET /v1/workflows/{id}/journal?after=<seq>:<timestamp_ns>:<logical>`
   只返回游标之后的事件；响应里的 `next_cursor` 可直接作为下一轮 `after`。
   `raw=1` 走底层事件历史，游标首项取事件的 `sequence`。
3. **幂等**：以 `(workflow_id, seq)` 作为 upsert 键；同一批事件重复消费不改变
   投影。
4. **裁剪**：`max_history_events` 会裁剪已被快照吸收的事件；当游标早于保留
   起点时，增量可能为空或不完整，必须重新读取状态基线，不能假设「从头可
   重放」。
5. **淘汰**：`evicted` 事件表示工作流被保留策略淘汰；投影按自身保留策略处理
   （通常是标记归档而非立即删除）。
6. **跨节点**：workflow 的 owner 可能变化；投影按 `workflow_id` 归并，不依赖
   单节点本地顺序。需要低延迟中央日志时，按框架契约的 `EventLog` 包装方案
   转发，而不是替换状态后端。

## 与直接提交的关系

`Runtime.start_flow(..., version=...)`（见[执行模型](execution-model.md)）是
**同进程/可信调用方**的直接提交：允许只凭版本提交，定义校验由宿主在重放时完成。
服务协议是**跨进程入口**：在提交时就用 `DefinitionRef` 做存在性、版本与内容
校验，把定义漂移前置为稳定错误。

## 客户端共享语义

CLI 与 TUI 共用 `act_ext_service.contracts`：提交参数解析、信号 payload
解码、定义引用解析、终态判定与工作流摘要投影只在此实现一次；两端只保留各自
的命令/渲染层。`ServiceClient.resubmit` 也在协议层完成 invocation 读取与重跑，
避免两个客户端各自维护一套。
