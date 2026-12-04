# Actant 框架契约

> 本文是 `actant-core` 作为**可复用编排框架**的契约文档：嵌入方可以依赖哪些面、  
> 按什么规则扩展、哪些承诺不做出。  
> 配套验收实验：`examples/rust_embed.rs`（纯 Rust 引擎，不依赖 PyO3）。

## 一、定位与分层

Actant 的身份定义见[架构总览](overview.md)。框架化不改变身份：
`actant-core` 是语言无关的编排内核，Python 与（未来的）Rust
原生引擎都是它的宿主。

| crate               | 内容                                    | 受众        |
| ------------------- | ------------------------------------- | --------- |
| `actant-common`     | 协议、ID、配置、wire message、错误              | 两侧共用      |
| `actant-core`       | Actor 运行时、DAG 编排、数据面 `Store` 执行器、iroh 网络、LMDB 持久化 | Rust 嵌入方  |
| `src/`（`actant` 门面） | PyO3 绑定（`py` 模块）                      | Python 用户 |

依赖方向单向：`common ← core ← 门面`。CI 门禁强制 `core`/`common` 零  
`crate::py`（或任何绑定层）引用；`--no-default-features` 构建是一等公民。

## 二、扩展缝（Rust 编译期 trait + Python 显式装配，见"不插件化"）

Actant 没有插件注册表，也没有描述扩展点的清单文件：缝就是 trait（Rust）与
handler 链（Python），注入就是调用一次 builder 方法或 `chain`，其余由用户自己在
Rust / Python 侧拼装。因此「有哪些缝」直接看 `RuntimeBuilder::with_*` 与
`rt.layer(...)`，不存在第二份需要同步的登记表。

| 缝 | 注入点 | 跨节点可用 | 运行期可替换 |
| --- | --- | --- | --- |
| `Scheduler` | `RuntimeBuilder::with_scheduler` | 是 | 否 |
| `RoutePolicy` | `RuntimeBuilder::with_route_policy`（或 `Runtime(route_policy=...)`） | 是 | 否 |
| `TaskDispatcher` | `RuntimeBuilder::with_task_dispatcher` | 是 | 否 |
| `Transport`（整层通信端口） | `RuntimeBuilder::with_transport` | 是 | 否 |
| `EventLog` | `RuntimeBuilder::with_event_log` | 是 | 否 |
| `GraphSemantics` | `Dag::graph_semantics`（内置 `all_of`/`any_of`/`quorum:k`）+ `RuntimeBuilder::with_graph_semantics`（具名实现） | 是 | 否 |
| `FlowDriver` | `host_flows(driver=...)` / `Runtime.host_flows` | 否 | 是 |
| 内置 capability handler | `rt.layer(name).chain(handler)` | 否 | 是 |

「跨节点可用」只对 Rust 缝成立：实现随引擎部署，workflow failover 后仍在本节点
可用；Python handler 与 `FlowDriver` 是进程内对象，不随工作流迁移。

`GraphSemantics` 的选择（`GraphSemanticsSpec`）随 `Dag` 落盘并跨节点传输：图语义
是**工作流**的属性而不是节点的本地配置，否则同一份定义在接管方会按另一套规则推进。
未注册的具名实现在提交期报 `ConfigError`，不静默回落到默认实现。

Python 侧另有两个**显式装配契约**（不是 Rust 缝、不做自动发现）：

- `DefinitionProvider`：`Runtime(definition_provider=...)` 决定 `@flow(registry=...)`
  的登记表、`start_flow` 与 `host_flows` 的查询作用域；`ServiceServer` 默认跟随
  目标 Runtime。多租户/插件宿主不共享进程级 `FLOW_REGISTRY`。
- `Extension`：`Runtime.install(ext)` 调用 `install(runtime)`，`stop()` 按安装
  逆序 `close()`；没有入口点扫描、没有配置驱动的加载顺序。

调度器的队列形态同样可注入：`Scheduler` 的内置实现（`TaskQueue`）支持
`TaskQueue::external` 外部队列适配，随 `with_scheduler` 一并注入；它是 `Scheduler`
缝的注入点形态之一，不另设登记表。

节点发现策略没有 Rust 注入缝：由 `config.network.discovery_mode` 在内置
`NetworkManager` 内部选择实现。注入自定义 `Transport` 时 `NetworkManager`
不构造，发现策略由传输实现自行承担。需要新的发现缝时，按「注入入口 + 接线
测试」引入。

**统一的是词汇，不是调用路径**。所有扩展共用 capability / handler / effect 词汇，
但按解析时机分两个执行域：

- **构造期定稿**：`Arc<dyn Trait>` 句柄在 `Runtime::new` / `RuntimeBuilder::build`
  二选一并冻结，运行期只有一次 vtable 调用、不查注册表、没有 setter。6 条 Rust 缝
  属于此域；`route_policy` 的实现可以是 Python callable，但仍由
  `resolve_route_policy` 在构造期决定并注入，运行期不存在「是否安装」的分支。
- **运行期解析**：`rt.layer(...).chain(...)` 可增删覆盖，用于数据面与观测面。
  Rust 侧只承载 `Store` 一个运行期 capability：Python handler 缺失时
  `perform("Store")` 经 PyO3 落入 `CapabilityRuntime::perform_store`，直接读写
  本节点 LMDB。lifecycle 能力（`TaskLifecycle` / `WorkflowLifecycle`）是纯 Python
  `emit`，Rust 不持有 handler 或事件总线。
  **两条写路径是有意的契约差异，不是待消除的冗余**：`perform_store` 持裸
  `LmdbStore` 逐写提交，保证 Python 用户面「写后立即可读」；引擎内部持久化走
  `Store` 的异步包装（`put_batch` 单事务提交），消费方只在恢复期读回。
  二者语义不同层：数据面强一致、内部面批量吞吐。

Rust 侧自行拼装：

```rust
let runtime = RuntimeBuilder::new(node_id, config)
    .with_data_dir(data_dir)
    .with_scheduler(Arc::new(MyScheduler::default()))
    .with_task_dispatcher(Arc::new(MyDispatcher::default()))
    .build()
    .await?;
```

Python 侧自行拼装：

```python
rt = Runtime(route_policy=my_callable)   # 构造期注入，运行期不可换
rt.layer("Store").chain(my_store_handler)  # 运行期可增删覆盖
```

Rust 缝在构造期定稿后不可替换、不可热更新，换实现必须重建 Runtime；
`RuntimeBuilder::build` 安装的 `Store` 句柄同样在构建期固定。Python 的
`rt.layer(...).chain(...)` 属于运行期解析，只影响 Python 侧分发链。放置类策略
（路由 / 调度 / 重试）不是 capability：它们由 Rust 层的 `RoutePolicy` /
`Scheduler` 承担，避免进程内闭包在 failover 后失效。

**性能边界用结构守，不用数值阈值**：`tests/python/unit/test_hot_path_guard.py`
静态扫描 `crates/actant-core/src/runtime/` 全部源文件（唯一豁免
`capability.rs` 实现本体），禁止重新引入运行期 capability 动态分派
（`CapabilityRuntime::ask/perform/emit` 三种调用形态）与 `Python::attach` /
`with_gil`。只禁调用形态，不禁类型名与 postcard 序列化——`context.rs` 合法持有
`CapabilityRuntime`。`perform_store` 这类构造期安装的直连调用不在禁止范围内。

**显式豁免**：WorkflowActor 的 `mark_task_running` / `task_dispatched` 消息是每任务
一次的 Actor 往返（`workflow/worker.rs`），且必须同步——状态先于结果回灌生效，否则极快任务
的结果帧会被迟到守卫误判。这是编排状态独占设计（Orchestrator 状态由 WorkflowActor
独占持有）的固有成本，不在 guard 禁令内；调度器 / 路由 / 分发路径仍不得引入新的
Actor 往返。`.github/workflows/bench.yml` 只产出 criterion
artifact 供人工跨 run 对比，不做阈值断言：共享 runner 的 CPU 噪声大于真实回归幅度，
不能当门禁。

### 扩展点能力矩阵（Python / Rust）

| 扩展点 | Python 侧 | Rust 侧 | failover 后可用 | 边界 |
| --- | --- | --- | --- | --- |
| `RoutePolicy` | callable | trait | Python 闭包否；Rust 实现是 | 唯一 Python→Rust 热路径桥 |
| `Scheduler` | 仅内置名 `priority` / `fifo` | trait | 是 | 自定义实现需 Rust |
| `TaskDispatcher` | 否 | trait | 是 | 执行后端适配 |
| `EventLog` | 否 | trait | 是 | 审计 / 日志导出 |
| `Transport` | 否 | trait | 是 | 整层通信替换 |
| `GraphSemantics` | 仅内置名 | trait | 是 | 自定义实现需 Rust，随 DAG 传输 |
| `DefinitionProvider` | 协议 | — | 否 | 进程内定义作用域 |
| `Extension` | 协议 | — | 否 | 显式 install / close |
| capability handler | `rt.layer(...)` | — | 否 | 只影响 Python 发起的 effect |
| `worker_pools` | 配置 | 配置 | 本地 | 独立容量与启动规格；前缀不是安全边界 |
| `Store` 后端 | 否 | 否 | — | LMDB 固定，不出替换缝 |

每条缝在节点内全局唯一。`Scheduler` 的 `enqueue` 能读到
`TaskDefinition.workflow_id` 与 `priority`，可在实现内分派到多个子调度器；但
`dequeue` 不带任务身份，组合实现须自行合并内部队列并定义公平性。`RoutePolicy`
的入参只有集群与节点状态，看不到 workflow / task 身份，不能按工作流分流——租户
隔离应使用独立 `Runtime` / 进程或按标签划分节点池。`Transport` / `EventLog`
不支持按租户拆分。

多执行池（`worker_pools` 长度 > 1）时内置 `TaskQueue` 按池分 lane，Worker 只经
`dequeue_batch_for_pool` 从空闲票据的池取任务；`Scheduler` 该方法默认返回错误，
因此自定义 scheduler 与多池互斥——`RuntimeBuilder::build` 在启动期报 `ConfigError`。

### Rust 嵌入最小清单

1. `RuntimeBuilder::new(node_id, config).with_data_dir(...)`；
2. `with_task_dispatcher(你的实现)`——`dispatch` 收到完整 `TaskDefinition`：`payload`
   仍是不透明字节，但 `placement`（`where` / `needs` / `wait_timeout_ms`）、`priority`
   与 `workflow_id` 可读，
   后端适配器据此决定落到哪个执行体、要多少资源；返回值是 `TaskOutcome`
   （`Completed` / `Failed { error, payload }` / `Cancelled`）——**成败由 dispatcher
   显式声明，内核不解析载荷**。同一类型贯穿 dispatcher 输出、actor 回灌与跨节点
   wire（后者仅多一层"已验签"的边界，跨节点交付路径在结果落账前验证 MAC）。
   进程内闭包、shell、
   任意语言 worker 都走同一签名；`with_task_dispatcher` 与显式
   `config.worker.worker_pools` 互斥（注入实现替换整个池路由），需要多池时
   由你的 dispatcher 按 `placement.claim` 自行分派；
3. `with_orchestrator_ingest(true)`——**仅 Rust 嵌入需要**：没有 Python 事件泵时，  
   任务完成后的依赖推进（后继入队）与重试裁决由 core 内回灌桥承担；  
   Python 绑定层不得开启（双重回灌会产生重试裁决竞态）。  
   成败语义由 `TaskOutcome` 承载，回灌桥与 Python 结果泵据此得到一致的终态；
4. `build().await` 后的驱动序列：`orchestrator.submit_dag(wf, dag, None, None)`
   一次完成登记、封口、置 Running 并返回 roots → **先 spawn `worker.run()`**
   （就绪门 `worker.is_ready()`）→ `scheduler.enqueue_batch(roots)`；
5. 后继任务由回灌桥在任务完成时自动入队；轮询 `orchestrator.get_results(&wf)` 聚合。

不经 DAG 的独立任务用 `Runtime::submit_job(task)`：`workflow_id` 必须为
`None`（工作流节点走 orchestrator，混入调度器会让结果找不到对应工作流），
入队到同一 Worker 调度器，由既有执行循环派发；调用前须已启动
`Worker::run()`。方法会补齐 `origin_node`（本节点）与缺失的
`origin_endpoint_addr`。`payload` 原样透传——启用 `payload_signing_key` 的部署
需调用方先经 `common::payload::sign` 处理，内核不代签。返回 `TaskId` 仅表示
**已入队**，不代表开始执行。

完整可运行示例：`cargo run --no-default-features --example rust_embed`。

### 自定义 Scheduler / Transport 的契约验收

实现 `Scheduler` 或 `Transport` 时，启用 `test-support` feature 后可直接调用
框架自带的契约测试，把本文与 trait docstring 里的语义承诺跑成断言：

```rust
// Cargo.toml: actant-core = { features = ["test-support"] }
use actant_core::test_support::{assert_scheduler_contract, assert_transport_contract};

assert_scheduler_contract(&my_scheduler).await;
assert_transport_contract(&my_transport, "actant:contract").await;
```

`EventLog` 实现同样可调用 `assert_event_log_contract(&my_log, "contract-topic")`，
覆盖追加/游标/批量原子可见/话题隔离。其余两条缝的契约：

- `assert_dispatcher_contract(&my_dispatcher, &probes, short_timeout)`：验
  `TaskDispatcher` 的四条行为承诺——正常派发返回**语义结局**（`TaskOutcome`，
  非原始字节）、硬超时有界且以 `Err` 结束（基础设施故障，不得记成
  `Completed`）、派发前请求取消的任务有界到达 `Cancelled`/`Err`（`Completed`
  即取消通道失效）、`shutdown` 后拒绝新派发且自身幂等。dispatcher 的语义
  依赖载荷解释权（核心不解释 payload），因此契约要求实现方提供两个探针
  （`DispatcherProbes`）：`instant`（立即返回）与 `long`（运行超过
  `short_timeout` 且响应取消）。契约最后会 shutdown dispatcher。
- `assert_direct_request_leg(&requester, &responder, peer_id)`：验直连
  请求-**应答**腿（跨节点分发 / 结果回传 / 存活探测的承重路径，
  `assert_transport_contract` 的无状态腿覆盖不到它）。需要两个端点；
  responder 侧由契约自己驱动 `recv_event` 循环（`Ping` → `Pong`）。
- `assert_blob_fetch_contract(fetch, expected)`：验 `blob_fetch` 返回的
  句柄逐块交付已校验数据（块序、逐字节一致、EOF 与 `close` 幂等）。

可运行示例：`crates/actant-core/examples/seam_contract.rs`（CI 每次执行
`cargo run -p actant-core --no-default-features --features test-support --example seam_contract`）。
`test_support` 的源码在 `crates/actant-core/src/test_support.rs` 而不是 `tests/`，因此它随发布包分发，
把 `actant-core` 作为依赖安装后开启 `test-support` 仍可编译——这是契约测试对
**第三方**可用的前提，不能靠 crate 内测试代替。

`assert_scheduler_contract` 覆盖：计数自洽、单任务/批量出队、按工作流撤销
（`remove_workflow_tasks` 只移除目标工作流的任务、直提任务保留、重复撤销返回 0）、
`close` 幂等且拒绝新入队、已排队任务在 `close` 后仍可取、关闭后 `dequeue` 返回 `None`。
`enqueue_batch` 失败时必须返回 `EnqueueFailure`，其 `unconsumed` 只含**确定未入队**的任务；
契约测试会验证关闭拒绝时整批都出现在 `unconsumed` 中。`assert_transport_contract` 覆盖：身份非空、
重复 `subscribe` 容忍、已订阅 topic 可广播、地址可读、`discover_peers` 不失败、
重复 `shutdown` 容忍。契约测试不覆盖各实现特有的语义（优先级顺序、真实网络
行为），那部分仍需实现方自己的测试。

**同步/异步边界表**（实现方选型时最容易猜错的点）：

| trait | 形态 | 约束的理由 |
| --- | --- | --- |
| `Scheduler` / `Transport` / `TaskDispatcher` | `#[async_trait]`，异步 | IO 边界；实现方自有并发模型 |
| `EventLog` | **同步** `fn` | 返回的 `EventId` 立即记为持久化水位，推迟落盘会让重放缺历史；且存在不能 await 的 PyO3 同步路径。阻塞成本经 `StoreConfig::sync_mode` 调节 |
| `RoutePolicy` / `GraphSemantics` | 同步纯函数 | 路由与图判定在派发热路径上，无 IO；实现不得持有可变状态 |
| `ResponseSink` / `BlobStream` | 异步（一次一响应/一块） | 流式写回与逐块拉取天然等待对端 |

`EventLog` 的批量入口（`append_events`）同为同步 `fn`，且必须是单事务或单锁：
整批事件与各 topic 的序号元数据一起提交，水位在提交成功后才推进。

全部 trait 的 supertrait bound 统一为 `Send + Sync + 'static`（对象安全经由
`Box<Self>` 参数或 `?Sized` 泛型保证）。`GraphSemantics` 额外要求 `Debug`：
`WorkflowExecution` / `GraphSemanticsRegistry` 的派生 `Debug` 要输出语义实现
标识，属诊断面约束。

### 整层通信替换（`Transport` = fabric 端口）

`Transport` 覆盖的是**整层通信**，不是单一传输原语：gossip 话题（广播/订阅）、
直连请求-响应、可连接地址、peer 发现、blob 原语都在同一 trait 上。workflow /
orchestrator / worker 全部只持 `Arc<dyn Transport>`，`NetworkManager` 是该 trait
的内置 iroh 实现（`pub(crate)`），因此换 fabric 不需要改内核任何一行。

实现一个 fabric 需要满足的契约（漏一条链路就断，但不影响编译）：

1. `subscribe` 幂等；`broadcast` 只投给其它订阅者、不回投发送者，零接收方不是
   错误（gossip 尽力而为）。
2. 收到直连请求时把 `NetworkEvent::DirectRequest` 推进 `recv_event`，并用
   `DirectResponseChannel::from_sink(...)` 提供写回端。**运行时层从不构造这个
   通道**（只有 fabric 自己构造）——应答方式完全由 `ResponseSink` 决定（iroh 写 `SendStream`，内存
   总线交 oneshot，消息队列回 reply-to 主题）。跨节点任务分发、结果回传、
   `Ping` 存活探测三条腿都卡在这一个入口上。
3. `listen_addresses().endpoint_addr` 会被写进 `TaskDefinition::origin_endpoint_addr`
   用于结果回传；`send_direct_request` 必须接受同一个字符串（或节点 ID——
   `forward_remote_task` 在缺失 endpoint 时回退到 node_id）。
4. `recv_event` 是唯一入站流（话题消息与直连请求共用）；`inject_local_event`
   用于把本节点自己的广播投回本地（deadline 到期的取消广播依赖它，默认
   no-op 会让远端取消、本地继续跑）。
5. `discover_peers` 不失败即可（路由候选来自心跳，不来自它）；`shutdown` 幂等。
6. **大结果旁路**（blob 原语）是可选腿，且**完全可由 fabric 自己实现**：
   结果 > 1 MiB 时结算路径调 `blob_store` 落本节点、控制面只传引用帧
   （`[0x02][BlobRef]`），origin 侧再经 `blob_fetch` 取回。判断「能否承载大
   结果」用 `supports_blobs()`，**不要**看 `blobs()`——后者是「有没有本地 fs
   存储」，纯内存/对象存储的 fabric 为 `None` 但仍然支持 blob 通道。
   实现只需 `blob_store`（返回 blake3 `BlobHash`）与 `blob_fetch`（返回
   `BlobFetch::from_stream(Box<dyn BlobStream>)`）；`BlobStream` 是三个方法的
   最小契约（`next_chunk` / `total_size` / `close`），不引用任何 iroh 类型。
   未开启 blob 通道时结果内联，受 **origin actor 报文上限 4 MiB**
   （`MAX_DECODE_SIZE`）约束——超限结果**直接判任务失败**并带可诊断错误，
   不会静默内联后卡在 Running。
   Rust 嵌入方读 `tasks[*].result` 时应先经 `common::decode_result_ref` 判断
   是否为引用帧，再用 `runtime::blobs::resolve_result_frame` 取值；
   `runtime::blobs::fetch_blob_bytes` 是「本地优先 + 跨节点兜底」的唯一实现，
   绑定层也复用它。
7. **成员信任与传输无关**：`require_signed_records` / 成员白名单在任意
   transport 上可用——心跳与 orchestrator claim 以集群共享密钥
   （`payload_signing_key`）计算 BLAKE3 keyed MAC（KDF 域与 payload / wire MAC
   隔离），allowlist 按**节点 id** 字符串比对。信任模型与数据面一致：持有
   共享密钥即成员；逐节点不可抵赖的身份绑定是传输层自己的职责（iroh 的
   `node_id == endpoint id` 自证身份、自定义 fabric 的 mTLS / ACL）。
   `require_signed_records=true` 但密钥为空在启动期即报 `Config` 错误。

验收示例：`crates/actant-core/examples/memory_fabric.rs` —— 两个 `Runtime` 跑在
`test_support::MemoryFabricHub` 上（地址即节点 ID、不占端口），提交节点的
`RoutePolicy` 把所有任务转发出去，断言两跳任务都在对端执行、结果经直连请求回到
提交节点；末尾覆盖两条 blob 边界：通道开启时 5 MiB 结果在控制面只占 42 字节
引用帧、按引用取回逐字节一致（`MemoryFabric` 没有 fs 存储却支持 blob 通道，
正是 `supports_blobs` 与 `blobs()` 解耦的活证明），关掉通道后同一结果判失败
并带可诊断错误。CI 每次执行；
把 `MemoryFabric::send_direct_request` 改成直接报错即可看到它失败——它跑的是
真实链路，不是替身记录。

```bash
cargo run -p actant-core --no-default-features --features test-support --example memory_fabric
```

内置 iroh 实现的发现策略仍由 `config.network.discovery_mode` 在
`NetworkManager` 内部选择（没有单独缝）；自定义 fabric 自带发现语义，不受该
配置影响。

### Python 侧 capability 扩展路径

Python 层有两条扩展路径，均经 `rt.layer(...)` 登记 handler，**只作用于 Python 发起的  
`actant.effects.ask` / `actant.perform` / `actant.emit` 调用**：

| 路径               | 入口                                                          | 适用                                                                    |
| ---------------- | ----------------------------------------------------------- | --------------------------------------------------------------------- |
| 覆盖内置 capability  | `rt.layer(name).chain(handler)` 或 `rt.chain(name, handler)` | 替换/追加数据面 handler（如 `Store` 换自建 KV、`ValueStore` 换 S3 后端）；只影响 Python 侧发起的 effect |
| 新增自定义 capability | `rt.layer(name, kind).chain(handler)`                       | 声明新的 `ask`/`perform`/`emit` 扩展点，供自建的第 3 层代码组合                         |

**双分发规则（关键契约）**：Python handler 与 Rust 数据面是两条独立分发路径。

- Python 侧：`_dispatch_ask/perform/emit` 先走 Python handler 链；Python handler  
  缺失时，**仅** `RUST_BACKED_CAPABILITIES`（当前只有 `Store`）回退到 Rust
  capability runtime。`TaskLifecycle` / `WorkflowLifecycle` 与 `ValueStore` 都是
  Python-only，Rust 无 fallback。
- Rust 内部：Worker 执行、orchestrator 持久化等 Rust 内部分发路径**不咨询**  
  Python `_layers`——Python handler 永不进入 Rust 内部 dispatch。
- `ValueStore` 无 Rust 内部分发参与，只有 Python 这一条路径。
- 放置类策略（路由/调度/重试）不在 Python 层接线：它们由 Rust
  `RoutePolicy` / `Scheduler` 或第 3 层外部调度器承担，避免进程内闭包在
  workflow failover 后失效。

要覆盖 **Rust 内部行为**（任务执行、存储、传输等），只能用 Rust 层的
`RuntimeBuilder` 注入缝（见本节表格），不能靠 `layer().chain()`。

`rt.layer("Store").chain(handler)` 是公开的数据面扩展点，边界由
`tests/python/integration/test_store_capability_override.py` 锁定：**Python 侧
终态记录 writer** 的写入经 `_dispatch_perform("Store")` 经过该 handler；
Rust 内部（Worker 执行、Orchestrator 状态持久化）直接读写 LMDB，不咨询
Python `_layers`。两条路径共用 capability 名字，但不共用分发链。

### Python→Rust 扩展范式：`RoutePolicy`

`Runtime(route_policy=callable)` 是当前唯一把 Python 代码接入 Rust 热路径的
扩展面。新增同类扩展照抄以下三点，不要另起一套 ERH：

1. 桥类型见 `src/py/routing.rs` 的 `PyRoutePolicy`，解析在
   `src/py/runtime.rs` 的 `resolve_route_policy`（str → 内置名 / callable → 桥 /
   其他 → `TypeError`）。
2. **必须 `try_attach`**：`select_target` 在 tokio worker 上同步执行，主线程持
   GIL 等待会与 tokio 互等死锁。
3. 回归只经公共入口驱动，见
   `tests/python/integration/test_route_policy_python.py`：断言 callable 的真实
   调用与任务最终结果，不直接构造 Rust 侧桥类型。

不要桥接的缝及理由：`Scheduler`（多个 async 方法在热路径）、`Transport`（返回
`&NodeId` / 独占流）、`Discovery`（入参是 iroh `Builder`）、`EventLog`（需
`LogEntry` codec）、`TaskDispatcher`（与 worker 帧协议语义重复）。

#### 新增 Python→Rust 桥接的判定与模板

新增桥接前先过三道判定，任一不通过就留在 Rust 或下沉到第 3 层：

1. **位置**：该缝是否在每任务 / 每消息路径上？是 → 需要先证明 Python 回调不会
   阻塞热路径，且失败可回退到内置策略。
2. **签名**：trait 是否返回借用（如 `&NodeId`）、独占资源（stream / iroh
   `Builder`）或要求 `async`？是 → 不桥接。
3. **承载**：实现是否需要跨节点随工作流迁移？是 → 必须是 Rust 实现，Python
   闭包在 failover 后不存在。

通过判定的桥接按 `PyRoutePolicy` 的五步模板实现，不要另起一套机制：

```rust
// 1. 桥类型：src/py/<seam>.rs，持有 Python 对象，只做数据转换。
struct PyMySeam { callback: Py<PyAny> }

// 2. 构造期解析：字符串 → 内置实现；callable → 桥；其余 → TypeError。
fn resolve_my_seam(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<...> { ... }

// 3. 热路径回调必须 try_attach：拿不到 GIL 时按策略选择降级（如 Defer），绝不阻塞等待。
// 4. 回调抛异常 / 返回非法值时记 warning，回退内置策略。
// 5. 回归只经公共入口驱动，见 tests/python/integration/test_route_policy_python.py。
```

模板的验收要求与其它扩展缝一致：注入入口 + 一条真实驱动生产路径的接线测试 +
本节的边界说明；热路径文件仍受 `tests/python/unit/test_hot_path_guard.py` 约束。

### 任务提交路径

`Task.submit` 直接解析当前线程的 Runtime，再按是否处于 flow 上下文分流：
flow 内走 `_flow_submit`（节点持久化 + orchestrator 派发），否则构造
`TaskDefinition` 交给 Rust 调度器。无活跃 Runtime 时抛 `InvalidStateError`。
`map` 是唯一的批量入口（提交注册与回滚语义内联在同一实现），按 zip
语义组参；返回值 `Submission` 迭代即结果，句柄经 `submission.futures` 暴露，
进度与取消仍委托 Runtime。flow 上下文内整批成员经 `ADD_NODES`
一次登记与一次 journal 批次落盘（逐节点建边、重放指纹与就绪裁决不变）；非
flow 上下文仍按独立任务批量直调。

跨进程提交使用 `extensions/act-service` 的 `ServiceClient`，不在核心内预置
可替换后端协议——单实现接缝没有运行时价值。

## 三、进程内 worker 协议（帧协议版本承诺）

worker 子进程（或任意语言的自定义 worker）与父进程经 **stdio** 通信：

- 帧 = `[4 字节小端长度][1 字节类型][正文]`，长度含类型字节；
- 类型：`FRAME_DISPATCH` = 0x01（Rust→worker），`FRAME_CANCEL` = 0x02
  （Rust→worker），`FRAME_RESULT` = 0x04、`FRAME_RESULT_FAILED` = 0x05、
  `FRAME_RESULT_CANCELLED` = 0x06（worker→Rust）。
  结果帧按终态分三种类型，使内核**不反序列化**即可判定结局；未知类型按协议
  错乱拒绝（走 crash failover）。Rust 关闭时直接结束空闲 worker，不发送优雅
  关闭帧；worker 退出由 EOF 或父进程结束连接驱动；
- Result 正文 = `[1 字节标志 0x01][宿主编码的结果载荷]`；`FRAME_RESULT_FAILED` /
  `FRAME_RESULT_CANCELLED` 正文 = `[1 字节标志 0x00][u16 len(text)][utf-8 text][宿主编码的
  异常载荷]`。`text` 是 worker 侧给出的可读摘要（类型 + 消息），内核用它填充
  `TaskCompletion::error`——内核不解析载荷，摘要必须与载荷并列；异常载荷随结果
  一同回传，提交方据此还原**同一异常类型**（`pytest.raises(ValueError)` 对进程池
  后端成立）。`FRAME_RESULT_CANCELLED` 的异常载荷可为空；
- Cancel 正文 = `u32`（小端）`force_after_ms` + `u16 len(task_id)` + `task_id`
  （utf-8），`force_after_ms` 为 `0` 表示立即执行清理。`task_id` 供 worker 把
  迟到取消与目标任务关联：任务边界上收到上一任务的 Cancel 时按 id 匹配决定
  记 pending 还是忽略，不误杀下一个任务。宽限必须随帧下发：`on_cancel` 钩子
  注册在执行进程，父进程的定时器无法调用它们；
- Dispatch 正文 = v2 载荷：`u8 version=0x02 | u32 retries | u32 retry_delay_ms |
  u16 len(task_id) | task_id | u16 len(workflow_id) | workflow_id | payload`  
  （`task_id`/`workflow_id` 为 utf-8）；payload 语义由宿主语言定义  
  （Python 绑定层为 cloudpickle）；
- **上游结果前缀**（只在节点声明了 `DagNode::inputs` 时出现）：
  `u8 0x03 | u32 count | (u32 len | bytes){count} | 原 v2 载荷`。内核在这里只做
  字节搬运——它不知道结果是数字还是文件，也不知道宿主把载荷的哪个位置留成了
  占位；顺序即 `inputs` 的顺序。前缀参与签名（`sign` 覆盖整体），worker 先剥
  前缀再按 v2 解析，因此**没有输入的任务字节完全不变**。整段受
  `MAX_DECODE_SIZE`（4 MiB）约束，超限在派发期报错——大值应传句柄；
- **stderr 边带**（非协议通道，绝不写 stdout）：`actant_metric: <name>=<value_ms>`  
  与 `actant_log: <ts_ms> <level> <task_id> <message>`（单行）。

上述常量与正文编解码的唯一 Rust 实现是 `actant_common::common::frames`
（`MAX_FRAME_BYTES`、`FRAME_HEADER_LEN`、`frame_header` / `frame_bytes`、
`validate_frame_length`、`cancel_body` / `parse_cancel_body`、`failure_body` /
`split_failure_body`）。`actant-core` 的进程池
只保留异步读写与池管理；第三方 worker 可直接依赖 `actant-common` 复用编码器，
不必引入 `actant-core` 的执行与网络子系统。

**版本承诺**：帧协议版本 = crate 版本，0.x 阶段两端同步升级（不承诺跨版本互通）；  
1.0 冻结时加版本字节与握手。Dispatch 载荷自带 `version` 字节（当前 0x02），  
核心拒绝未知版本。

### 载荷完整性

- Rust 核心**不感知**宿主语言的参数语义（args/kwargs/TaskRef 等）；tag 常量仅用于 `unpack_payload` 内部校验，不构成跨语言契约。
- `pack_group` 供 Rust orchestrator 在终态结算时聚合已完成任务的结果；Python 侧不构造组载荷。
- payload 签名是**条件性**承诺：配置 `payload_signing_key`（非空）后，所有任务 payload 序列化后签名、反序列化前验证，阻止被攻破的节点向集群投递恶意 cloudpickle payload；`Runtime.production()` 强制开启。**默认配置（空密钥）不签名**——任意来源的 payload 都被接受，多节点/公网部署必须显式启用（cloudpickle 反序列化即任意代码执行）。

### 执行池与启动前缀（`worker_pools`）

Python 绑定默认以「当前解释器 + `-m actant._internal.tasks.worker`」拉起
worker 进程。需要独立容量、容器或 namespace 隔离时，在 `_ActantConfig` 上
声明 `worker_pools`（`RuntimeConfigBuilder.pools(...)` 是同一字段的薄转发）：

```python
from actant.ext import Pool, runtime_config

cfg = runtime_config().pools(
    Pool.default(workers=2),
    Pool.cpu("sandbox", workers=1, launcher=("/usr/bin/nsjail", "-Mo", "--")),
).build()
# 每个池的实际命令：<launcher...> <python> -m actant._internal.tasks.worker
```

边界：

- 每个池是独立的进程池与信号量；池名同时是节点配额键，任务以
  `claim[池名] = 1` 选中执行池，未声明 `pool=` 的任务落到 `default` 池；
- 多池时 Worker 票据也按池隔离，主循环只从有空闲票据的池出队：某池排队
  任务不会阻塞其他池派发（无跨池队头阻塞）；
- 启动前缀只改变 exec 命令，`env` 只追加该池的环境变量；两者都**不改变
  帧协议或任务载荷**，launcher 为空时命令与未设置完全一致；
- 前缀是用户自己的受信任命令，**不是安全边界**：隔离由 launcher 实现，且
  launcher 必须原样透传 stdin/stdout/stderr 与子进程退出/信号；
- 容器内必须能访问 Python 与已安装的 `actant`（挂载 venv 或把依赖打进镜像）；
  `docker run` 要用 `-i` 且不要加 `-t`；
- 空池名、重复池名、缺失 `default` 池、零 worker、空条目或含 NUL 的启动
  条目都是配置错误，启动即失败，不静默回退。

## 四、子工作流组合模式

子工作流由**持有 Runtime 的宿主进程**提交，提交点是 flow 体（driver）或服务层，
不发生在任务执行体内：

```python
@flow
def parent(x):
    y = child_flow(x)      # flow 体内：提交子工作流并在本进程驱动它
    return y * 10

@task
def step(x):
    child_flow(x)          # ✗ worker 子进程内没有 Runtime，抛 InvalidStateError
```

- **flow 体内调用另一个 flow** = 提交一个独立工作流并同步驱动它：子工作流有自己的
  id、journal 与重放语义，父 flow 在该调用点阻塞到子工作流终态。
- **任务执行体内不可提交**：worker 子进程是纯 Python 解释器，不持有 Runtime
  （`actant/_internal/tasks/worker.py`），内核也没有「worker 上行提交」通道。
  需要在任务里派生工作时，由 driver / 服务层提交新工作流，或在第 3 层自行分解。
- **不加"子工作流节点类型"**：编排组合已可表达，加类型违反减法；
- DAG 不显示嵌套——子工作流是独立工作流，有自己的 id 与历史；  
  关联由业务层在 payload/工作流命名中自行约定（核心不额外承载元数据字段）；
- 失败传播：子工作流失败在调用点抛异常，父 flow 按普通异常处理（走父工作流的
  失败策略）；父工作流取消**不会**自动取消子工作流（需业务层自行监听生命周期事件）；
- Rust 嵌入同理：dispatcher 实现内调用 orchestrator 提交 API 即为子工作流——
  dispatcher 运行在宿主进程，与 Python 的 driver 同层。

## 五、不做出的承诺（护栏）

1. **不插件化**：无运行时插件装载、无配置驱动的 handler 加载、无 dylib/WASM  
   ABI。扩展 = 编译期实现 trait + builder 注入；Python 侧只接受显式
   `Runtime.install(extension)`，不做入口点发现。
2. **状态面不抽象**：LMDB 内嵌是身份；"数据面任意，状态面固定 LMDB"。  
   `Store` 不是 trait，不出 `StoreBackend` 配置；
3. **0.x 无 API 稳定性**：trait 签名随版本演进（CHANGELOG 登记）；  
   1.0 冻结时统一承诺；
4. **Rust 嵌入的高层 API**：`@task`/`@flow` 是 Python 语义。Rust 嵌入面对的是  
   "DAG + dispatcher 原语层"，不是 DSL；DSL 引擎属第 3 层 crate（不在本仓库）；
5. **测试假件**：`MemoryEventLog`、`MockTransport`、`MockScheduler` 经  
   `test-support` feature 导出（`actant-core = { features = ["test-support"] }`），  
   仅用于测试，不参与生产语义。

### 硬边界与替代模式

| 需求 | 边界 | 替代模式 |
| --- | --- | --- |
| 换状态后端（Postgres/Redis/S3） | 保持 LMDB；`Store` 不是 trait | 外部控制面用「状态快照 + journal 游标」做读模型，见[服务层](../architecture/service-layer.md) |
| 低延迟中央日志 | 保持本地 journal 为权威 | 包装 `EventLog`，append 成功后异步转发；恢复仍依赖本地快照 + journal |
| 容器 / namespace 隔离 worker | 不换帧协议 | `worker_pools` 的池级启动前缀；真正的隔离由 launcher 提供 |
| 同节点多套执行容量 | 不新增选择字段 | 每个池独立 worker 容量，池名即配额键；任务用 `pool=` 选中 |
| 运行期插件热插拔 | 不做 dylib/WASM 装载 | 进程级插件宿主：每插件独立进程 + Runtime + service，由 L3 supervisor 管理 |
| 用户级 Actor / 长期服务 | 不新增第二套运行时 | async flow + waitpoint（状态写 `Store`）；Actor 生命周期交给外部系统 |
| 运行中改 DAG（删节点/改边） | 不提供变更 API | 增量 `submit` / `continue_as_new` / 新 `workflow_id` + 幂等键 |
| 自定义调度顺序 / 图语义 | 不 fork `WorkflowActor` | `Scheduler` / `GraphSemantics` / `RoutePolicy` 注入缝；完全不同的状态机放 L3 |
| 多语言 / DSL | 核心只有 DAG + dispatcher 原语 | 独立 Rust 宿主实现 `TaskDispatcher`；DSL 属第 3 层 |

## 六、语义中性通用原语

下列原语只使用 `label / placement / quota / group / log / node-lifecycle` 等中性
词汇；镜头、帧、license、pipeline 等领域语义全部留在第 3 层。

| 原语 | 入口 | 语义与边界 |
|---|---|---|
| 自动放置 | `TaskDefinition.placement`（`where` + `needs` + `wait_timeout_ms`）+ `RoutePolicy -> RouteDecision` | `where` 是 s-表达式数据（写法与数据来源见[任务](../guide/tasks.md)）。路由过滤与执行准入共用 `PlacementCheck`：候选看 `where` + `needs`，准入只看 `where`。不满足走 `Remote` / `Defer`，超过等待上限转失败；声明非法（编译失败 / `needs` 越界）直接 `Reject`。路由结果只是建议，执行侧的本地检查才是硬约束；`needs` 在配额扣减点走等待-唤醒 |
| 提交进度 | `SubmissionTracker` / `Submission.submission_id`（系统生成）/ `Submission.progress` / `Runtime.submission_progress` | 内存态成员索引 + 幂等终态结算；Rust 无法解析结果正文，终态由 Python 结果泵上报；不落盘。`Submission.cancel()` 对未结算成员走单任务取消。最多保留 64 个终态提交，其后逐出最旧 |
| 命名资源 | `Placement.claim`（`needs`，多维）+ `WorkerConfig.node_quotas` + `QuotaTracker` | 命名容量（`gpu` / license / 环境名 → 单元数）；同一把锁内先查后扣（all-or-nothing），`QuotaGuard` 在 Drop 时整表归还。剩余量随心跳广播，路由据此跳过已满节点。连续量（CPU / 内存向量）不进核心，由第 3 层用 `where` + 多键 `needs` 组合 |
| 逐任务日志 | `Runtime.on_task_log(task_id=...)` | 观测 tap 按 `task_id` 在泵内过滤；缓冲满即跳过（lag），不承载正确性语义 |
