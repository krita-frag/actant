# Changelog

本项目遵循 [Semantic Versioning](https://semver.org/)，但 1.0.0 前不保证向后兼容。
CHANGELOG 保留**每个版本的摘要**：破坏性变更、用户可见行为变化与新增能力。
逐批次的实现细节、设计取舍与验收记录以对应 tag/提交为准，不在此复述；
历史条目中引用的路径按当时的工作树书写，请以当前代码为准。

## 版本索引

| 版本 | tag | 主题 |
| --- | --- | --- |
| 0.6.0 | `v0.6.0` | 在线命令迁入 `actant-service`、共享 CLI 契约、Placement 与执行池 |
| 0.5.0 | `v0.5.0` | 异步/同步入口收敛、flow 重放统一、运行状态视图、公开面收缩 |
| 0.4.0 | `v0.4.0` | 服务层外移、顶层 API 收敛、通用化（放置/配额/batch）、身份与信任 |
| 0.3.1–0.3.5 | 见 0.4.0 段 | 基座硬化、值引用、工作流历史与等待点、身份信任、重构收尾 |

0.3.1–0.3.5 未逐版本拆分 CHANGELOG：累积变更以摘要记录在下方 0.4.0 段。

## [0.6.0](https://github.com/krita-frag/actant/compare/v0.5.0...v0.6.0) - 2026-12-05

> 本版本引入统一的放置声明 `Placement`：`where`（硬条件）、`needs`（命名配额）
> 与 `wait_timeout_ms`（等待上限）。以下按主题给出摘要；实现细节以提交历史为准。

### 放置

- **编译与读取**：`where` 接受 callable / 标签字典 / 嵌套列表，装饰期编译为数据
  并校验类型、算子与规模（错误带位置）。标签一律是字符串，序比较在编译期拒绝；
  数值条件用 `n.resources` / `n.slots` / `n.max_slots`。
- **配额与等待**：`needs` 为 `键 -> 正整数`（至多 8 键），执行节点按
  `node_quotas` 原子扣减；不足时延后，归还时唤醒。缺口区分「节点未声明」与
  「已用尽」。`placement_wait_ms` 映射到 `Placement.wait_timeout_ms`：`None`
  继承全局 `starvation_timeout_ms`（默认 30s），`0` 不设上限。
- **级联与入口**：调用点 > `@task` > `@flow`，整值替换；只有 `None` 继承。
  `where={}` / `needs={}` 表示无条件 / 无申请。`submit` / `map` / `with_` /
  异步 `ctx.submit` 同规则。
- **硬条件与软偏好**：`where` 只过滤候选；偏好由 `RoutePolicy`
  （`Runtime(route_policy=...)` / `bind_placement_policy`）承担。
- **诊断**：`explain`、`Task.where_expr` / `needs` / `placement_wait_ms`，以及
  `Runtime.deferred_tasks()` / `why_pending` / `pending_nodes`。

### 执行池（破坏性）

- **`worker_pools` 取代 `num_worker_processes` / `worker_launcher`**：节点可声明
  多个本地执行池，每个池有独立的 worker 容量与启动规格；池名同时是节点配额键，
  任务用 `pool=` 选中。未声明池且 `max_concurrent_tasks > 0` 时核心合成单个
  `default` 池，容量取该值；`0` 表示 submit-only（不拉起 worker）。显式声明池
  时 `max_concurrent_tasks` 归一化为各池容量之和，且必须包含 `default` 池；
  合成的 `default` 池同样登记配额键，显式 `pool="default"` 可直接调度。
- **任务语法**：`@task` / `submit` / `map` / `with_` / `@flow` / `ctx.submit` /
  `DagNodeSpec` 新增 `pool=`，级联为调用点 > `@task` > `@flow`；池名以
  `claim[池名] = 1` 注入，未声明时路由到 `default` 池。
- **`RuntimeConfigBuilder`**：移除 `worker()` / `worker_launcher()`，新增
  `pools(*pools)` 与 `submit_only()`（纯提交节点，`max_concurrent_tasks = 0`）。
- **移除 `Pool.cpu()` 别名**：`Pool(name, ...)` 是唯一构造入口；启动前缀与
  env 语义不变。
- **跨池队头阻塞消除**：多池部署时调度器按池分 lane、Worker 票据按池隔离，
  主循环只从有空闲票据的池出队；某池排队任务不再阻塞其他池。多池与注入
  `scheduler` 互斥（启动期报配置错误），`set_max_concurrent_tasks` 在多池
  模式返回 `False`（容量由池声明固定）。单池行为不变。

### 任务提交入口（破坏性）

- **统一为 `submit` / `map` 两个入口**：删除 `submit_to`，远端指定并入
  `submit(..., target=node_id, target_endpoint=...)`；删除 `submit_batch`，
  `map(*iterables)` 是唯一批量入口（单元素即唯一位置参数时写 `map(items)`）。
- **`AsyncResult` 更名 `Future`**：`result()` / `await` / `gather(*futures)` 语义不变。
- **批量结果更名 `Submission`**：`Batch` / `BatchProgress` → `Submission` /
  `SubmissionProgress`，`batch_id` → `submission_id`；`map` 返回值迭代即结果，
  `submission.result()` 一次取回全部，句柄用 `submission.futures`。
- **`submission_id` 系统生成**：不再接受调用方指定；`map` 返回的
  `Submission.submission_id` 只读，`progress()` 无需调用方启用即可查询
  （flow 内批量节点不跟踪，返回 `None`）。空提交返回
  `total=0, finished=True` 的零值快照。

### 恢复入口（破坏性）

- **删除 `Runtime.start(auto_resume=...)` 与 `actant worker --resume`**：启动不再
  隐式重放工作流；恢复只有一个入口——显式 `Runtime.host_flows()` 或
  `actant worker --host-flows`（常驻、`stop_check` 可中断）。配置文件的
  `lifecycle.resume` 同步移除。

### 内核与协议

- `TaskOutcome` 由内核判定：dispatcher 显式声明 Completed / Failed / Cancelled，
  失败帧携带签名后的异常载荷；`Transport::send_direct_request` 改收
  `&DirectRequest`。
- `workflow_id` 改为长度预算（不再禁用 `:`）；journal `Submitted` 携带
  `semantics`；`DagNode` 新增 `inputs`。图语义（`all_of` / `any_of` /
  `quorum:k` / 具名实现）随 DAG 持久化并跨节点传递。
- 大结果：超过 1 MiB 落 blob，控制面只传引用帧；`supports_blobs` 与本地
  `blobs()` 解耦，纯内存 fabric 也可承载大结果。
- 成员信任：心跳 / claim 以集群共享密钥 MAC，`require_signed_records` 启动期校验。

### 扩展与嵌入

- 6 条构造期 Rust 缝 + 契约测试随发布包分发；`Extension` 显式 install/close；
  `DefinitionProvider` 可注入定义作用域；`Runtime::submit_job` 支持独立任务。
- 删除零消费者的 `ClusterView` / `ClusterDiff`（用 `peers()` +
  `NodeView.from_peer` 组合）；`collected_results()` →
  `collected_result_slices()`（借用切片，避免双拷贝）。
- **`actant.ext` 只保留类型适配与装配契约**：`PeerBeacon` / `Dialer` 移出核心包，
  作为 `examples/lan_discovery.py` 的示例实现（不属于公共 API）。

### 服务层与 CLI

- 服务层提交支持 `idempotency_key`（同键重试返回首次 `workflow_id`）；畸形
  字段统一 `400 bad_request`；SSE 纳入 HMAC 鉴权并支持精确游标。
- **CLI 拆分**：核心 `actant` 只保留离线命令（`worker` / `metrics serve` /
  `status` / `identity` / `backup` / `doctor` / `version`）；在线命令迁入可选扩展，
  由 `actant-service` 提供（`health` / `inspect` / `journal` / `pending` /
  `deferred` / `why` / `cancel` / `signal` / `drain` / `submit` / `resubmit` /
  `bundle` / `tui`）。两个入口共享 `actant.cli_common` 的输出契约与稳定退出码。
- **单点任务查询**：新增 `GET /v1/tasks/{id}`（可选 `workflow` 限定、`limit`
  有界扫描），`actant-service inspect task` 不再逐工作流拉取全量状态。

### 行为变化与修复（摘要）

- 信号载荷上限 4 MiB（大载荷走 Ref）；HLC `logical` 饱和；
  `default_task_timeout_ms=0` 表示无硬超时；EventBatcher 缓冲有界并计数丢弃。
- 修复：跨节点业务失败按成功入账、快照缺失恢复成空图、gossip 全量合并绕过
  attempt fencing、结果读取靠解码失败嗅探、取消与终态收尾竞态、容量扩容瞬时
  超发，以及若干无界写入/静默丢弃与测试台资源泄漏。逐条细节见提交历史与
  `plans/` 审查记录。

### 文档

- 设计语义统一到 `docs/`；放置写法与数据来源以 `docs/guide/tasks.md` 为准，
  架构页的注入缝数量、子工作流示例与硬规则已与代码对齐。

## [0.5.0](https://github.com/krita-frag/actant/compare/v0.4.0...v0.5.0) - 2026-11-22

### 破坏性变更

- **删除从未生效的 HLC 漂移上限**：`NetworkConfig.hlc_max_drift_ms`、
  `_NetworkConfig` 对应参数与 `HybridLogicalClock::merge` / `inject_drift_ms`
  一并移除；事件时钟只保留 `tick` / `restore`。
- **`set_max_concurrent_tasks` 返回是否生效**：缩容（`new_max <= 当前值`）返回
  `False` 而不是静默 no-op，调用方可据此判定。
- **故障注入只在测试构建中可用**：`Runtime._test_*` 与 `actant.testkit` 由
  `test-support` feature 门控，发布 wheel 不含这些入口；开发/CI 构建需
  `maturin develop --features test-support`。
- `RuntimeBuilder` 显式 `data_dir` 优先、`config.store.data_dir` 兜底；两个
  入口共用同一解析函数。
- **flow 同步/异步入口统一**：`@flow` 同时接受 `def` / `async def`；移除
  `aio.flow`、`AsyncDriver` / `BlockingDriver` / `ThreadedDriver`，内建驱动统一
  为 `EventLoopDriver`；`_internal/flow_async.py` 合并回 `_internal/flow.py`；
  `Task.__call__` 对 `async def` 不再自动同步执行（返回协程，由调用方
  `await`）；legacy `TaskDispatch` / `actant:task:*` 订阅删除。
- **异步 effect 面并入顶层**：删除 `actant.aio`；`actant.ask` / `perform` /
  `perform_batch` / `gather` 按上下文自适应（同步返回结果、async 返回协程），
  不再提供第二个显式异步命名空间。顶层 `__all__` 同步调整为 18 个入口：
  移除 `actant.Layer`，新增 `actant.perform_batch`。
- **扩展面与死代码收缩**：删除无生产者的 `actant.ext`（`cluster` / `events` /
  `lifecycle`）、`RuntimeBuilder::with_discovery` / `with_role`、`FailoverActor`、
  `Worker::drain` 等；testkit 撤下无测试支撑的能力面。`Discovery` 改由
  `config.network.discovery_mode` 选择。
- **持久化契约收紧**：journal 追加 `nodes_sealed` / `deadline_set` / `evicted` /
  `started_at`，末条不再是稳定终态；`timestamp_ms` 改名 `timestamp_ns`；store 缺
  `meta:fmt_version` 直接拒启；旧 rkyv 快照与旧 journal 不再兼容，有历史数据的
  部署需重建。
- **gossip 与配置收缩**：删除逐任务状态 gossip（`actant:dag-state` /
  `WireMessage::DagStateUpdate`），状态复制只走快照通道；`broadcast_retry_attempts`
  删除、`broadcast_retry_base_delay_ms` 改名；`Runtime.production(name=...)`、
  `_TaskDef(retry_policy=...)`、`DagNode.metadata` 等半接线参数删除。

### 破坏性变更（续）

- **Cancel 帧长度字段修正**：长度含类型字节（与 Dispatch/worker `_read_frame`
  约定一致）。旧实现少算 1 字节——worker 端 task_id 被截断（协作取消永不
  关联）且残留字节令后续帧失步（被进程替补掩盖）。0.x 两端同步升级。
- **act-ext-testkit 撤下 HLC 时钟漂移注入面**：`inject_hlc_drift` /
  `Cluster.drift_clock` / `FaultKind.CLOCK_DRIFT` 删除（Rust 侧钩子已删，
  扩展 runner import 即崩，无真实调用方）。
- **`actant.workflow.__all__` 收缩**：`FLOW_REGISTRY` 改为显式别名导入
  （可导入但不构成公开契约，与 `FlowRegistry` 同口径）。
- **配置校验补 `worker.default_task_timeout_ms` 零值拒绝**：显式传 0 会让
  dispatch 硬超时立即到期（任务秒杀 + 进程池重建），现启动期一次性拒绝；
  另补 `store.map_size` 零值拒绝。
- **GroupCommit / WriteBatcher 切除**：`SyncMode` 收缩为 `sync` / `no_sync`
  两值，`_StoreConfig` 的 `flush_interval_ms` 参数删除。合并提交器在生产
  写入路径零调用（capability / orchestrator / failover 均直连 LMDB 或走
  批量接口），空转线程与文档承诺一并移除；`Store::flush` / `Store::delete`
  的 `bool` 返回值随之删除。
- **shutdown / stop 死参数删除**：tokio runtime 进程级共享使
  `shutdown(timeout_ms)` 的超时不可达，参数从 `core.shutdown()` 与
  `Runtime.stop()` 两面移除（内部 15s 软超时是唯一语义）。
- **wire 协议与 API 收缩**：无符号 `WireMessage::OrchestratorClaim` 变体
  删除（claim 一律走 `SignedOrchestratorClaim`，空签名为无签名集群的降级
  形态）；`WireTaskResult` 中间类型、`FailureStrategy` 未文档化别名
  （`failfast` / `continue_on_failure` / `best_effort`）、`EventLog::latest`
  / `ActorId::failover` / `NetworkManager` 固有 pub 面（降 `pub(crate)`）
  等未接线公开项删除。
- **`Runtime.stop(timeout=)` 参数删除**：其唯一用途是传递给上述死参数。
- **入站 trace scope 改 task-local**：`current_trace_scope` / `TraceScopeGuard`
  删除，替换为 `scope_inbound_trace`（async）/ `scope_inbound_trace_sync`。
  thread-local 版本的 guard 跨 await 会在 work stealing 下读错线程/覆写
  其他任务 scope，task-local 随任务绑定，两类失效模式消除。
  `actant-common` 的 tokio feature 相应增加 `rt`（task 模块整体在 rt 门控内）。
- **`TaskRunning` / `TaskDispatched` 不再写 journal**：二者在重放中是显式
  no-op（Running 在快照加载时重置为 Pending），journal 追加的同步 fsync 却
  位于 worker 主循环到结果回灌的关键路径（~3ms/任务）；审计价值由 tracing
  承担。旧 journal 中的此类事件重放仍为 no-op。
- **`testkit.kill_node` 更名 `stop_node`**：其"模拟崩溃"契约自 `stop()`
  收敛后已名不副实（进程内测试台无法硬杀本进程）；真实 SIGKILL 注入在
  `act-ext-testkit` 的 `ProcessNode.kill`。
- **`verify` 改按值消费**：验证成功后在原缓冲剥离 MAC 头返回正文，派发
  路径不再整份复制（与 `sign` 的所有权语义对称）。
- **结果帧完整性（安全）**：远端 `TaskResult` 的 Completed 载荷在投递进
  结果泵（cloudpickle.loads）前验签剥 MAC——此前结果方向无任何验证，
  被攻破的执行节点可经结果帧投递恶意 pickle（违背框架契约的结果方向
  承诺）。执行节点交付时签名、origin 验签失败按 Failed 结算（触发重试
  裁决），空密钥开发模式两端口径一致跳过。新增对称性回归测试。
- **MAC 派生域分隔（安全）**：`derive_key` 改 `blake3::derive_key`（keyed
  KDF），payload MAC 与 wire MAC 各用独立 context 派生子密钥，杜绝跨协议
  密钥混用。MAC 帧格式与字节数不变（同域内新旧派生值不同——升级需全集群
  同步滚动，0.x 无兼容承诺）。
- **结果帧格式改为 `[1B 成功标志][cloudpickle(payload)]`**：父进程据此在不
  反序列化载荷的前提下判定成败，大结果可直接落 blob 并保留 `Ref`（32MB
  分类 3.97ms → 0.001ms，且不再产生 32MB 额外堆峰值）。健康/失败载荷仍在
  需要时解码；旧 `(success, payload)` 帧与历史终态记录不再可读，0.x 两端
  需同步升级。
- **`TaskEvent.result_payload` 删除**：该公开字段从未被任何发射点填充（事件
  只携带 kind/task_id/error 等元数据），属未接线的公共面。
- **恢复闭合性结构修复**：DAG 快照纳入 dirty-flush 原子批次。此前
  "快照 ⊇ 水位" 不变量对 dag 单侧失效（flush 从不写 dag，dag 只靠
  add_node 同步写独自支撑闭合），任何「journal 而不同步写 dag」的路径都会
  重开「水位 ≥ NodeAdded 但 dag 缺节点」的缺口——重放命中检测仅查 dag，
  缺节点会把已完成任务重建派发。dag 入批同时关闭 add_node/submit 同步写
  与 flush 交错的两个写序竞争窗口（双派发 / 工作流卡死）。
- **testkit 停止超时参数移除**：`cluster.stop(timeout_s=)` /
  `cluster.leave(timeout_s=)` / `node.stop(timeout_s=)` 的快停语义自
  tokio runtime 进程级共享以来从未生效（底层 shutdown 超时恒死参数），
  幽灵管道整体移除；真实崩溃注入使用 `ProcessNode.kill`（SIGKILL）。
- **指标**：`actant.tap.lagged_total` 更名 `actant.tap.lagged`（OTel→
  Prometheus 对单调计数器追加 `_total`，旧名会导出成双后缀）；
  `actant.workflows.active` 在 adopt / evict / 恢复三条非提交路径上守恒
  （此前接管节点 gauge 负漂移、删除运行中工作流永久泄漏）；
  `OTEL_EXPORTER_OTLP_HEADERS` 删除手工解析（exporter 内建解析已覆盖，
  两套语义并存）；文档 OTLP 示例改 `http://`（TLS feature 未启用，
  `https://` 启动必失败）。
- **CLI / driver / 扩展**：`actant worker/metrics` 的 metrics server 绑定
  失败补 runtime/flow host 收尾；`--metrics-port 0` 不再被静默忽略；
  soak 排空超时真正生效（不再被 with-block 隐式 `shutdown(wait=True)`
  无限阻塞）；act-service SSE 终态判定改用 state summary（每 200ms
  克隆全部任务结果的反模式）；driver `close()` 文档如实描述同步 flow
  的取消边界。

### 变更

- **性能**：大结果与事件路径按值 move / `Arc` 共享减少拷贝；任务结果独立分槽；
  直连请求复用 QUIC 连接；Journal 与结果分槽写入使用借用视图；心跳活跃清单改
  代际增量同步；提交侧重复序列化删除；`encode_envelope` 单次编码（控制面消息
  不再重复序列化 `message` 字段）；`sign` 空密钥路径零拷贝；dial 回填直连缓存；
  连接缓存满时逐出单个条目而非整体清空；取消等待与订阅锁路径去除轮询/持锁
  跨 await；blob 握手超时显式关连接（不再滞留 30s idle timeout）。
- **调度与恢复**：外部 Scheduler 注入补齐事件驱动唤醒；结果泵改为单条串行消费；
  `host_flows` 支持常驻 `stop_check`；`RetryPolicy.max_delay_ms=0` 表示不设上限，
  `timeout_ms=Some(0)` 视为未设置。
- **提交专用节点的活性修复**：`RouteContext` 新增 `local_max_slots`，本地
  可执行性纳入容量上限维度——提交专用节点（`max_concurrent_tasks=0`）在
  无候选可转时走 Defer（30s starvation 上界），不再坠入转发弹跳预算
  （总时长 ≈5×500ms，小于一个心跳间隔——健康但慢的收敛环境曾把任务推入
  永久 Failed；e2e 间歇失败被确证为该活性缺陷而非测试噪声）。
  `local_available_slots == 0`（暂时满载）语义不变：本地排队仍合法。
- **路由与落盘收口**：路由 Defer 与配额耗尽两个分支的 starvation 结算合并为
  `settle_starved_task` 单点；后台 flush 与 `flush_dirty` 收口为 `run_flush_pass`；
  配额饥饿终态错误文本补 `[actant:quota]` kind 前缀（Python 异常重建此前
  落默认类）。
- **直提结果 fencing 的 None 分支区分处置**：「登记存在但 attempt 更新」
  与「登记根本不存在（转发撕裂/重复投递残余）」此前共用同一丢弃分支——
  后者会让任务永久悬空（无重投触发、无终态发布）。缺失时接受为唯一结果
  副本（当前最大 e2e flake 源的根因）。
- **worker 侧韧性**：`TASK_DISPATCHED` 审计上报加 30s 上限（邮箱满时裸
  send 卡住 worker 主循环，无法 prefetch/响应 drain）；`enqueue_with_retry`
  重试耗尽按 Failed 结算全部任务（此前只记 error，重试裁决凭空消失，
  编排任务静默停摆）；`ActorSystem::with_config` 对 `mailbox_capacity=0`
  钳制回默认（tokio `channel(0)` assert panic）；failover 租约持久化全链
  spawn_blocking（`Sync` 模式 fsync 此前阻塞网络消息接收路径）。
- **提交流程**：网络层 gossip sender 改为锁内克隆锁外 await（broadcast /
  join_peers 持读守卫跨网络 await 会头阻塞全部 topic）；`BatchTracker` 的
  register/record 窗口修复（`total=0` 期间不误判完结，终态条目清理仍为
  调用方显式职责）。`add_node` 的逐节点同步快照保留（"仅 journal + 后台
  flush"替代方案破坏恢复闭合性，已完成节点会在恢复时重跑；O(N²) 提交成本
  作为已知边界记录于 sla-baseline）。

### 修复

- 启动失败回滚与 `stop()` 共用同一套资源释放序列（事件批处理器 / 终态记录 /
  Rust core / 线程上下文 / 自有临时目录）。
- `Runtime.health()` 的 `draining` 读取 Rust 权威标志，删除 Python 影子状态。
- 直连连接按 peer 单飞：缓存 miss 时同一 peer 只做一次 QUIC 握手。
- 事件批处理达到阈值时交由后台线程 flush，不再把订阅者回调搬到提交路径。
- gossip heads 交换改为一次 actor 往返取回全部活跃工作流摘要。
- Actor 客户端统一先判 `error` 再解码响应载荷：工作流不存在等业务错误不再被
  报成"载荷解码失败"，四个调用点在共用 `WorkflowClient::call_decode` 上收敛。
- 终态轮询的退避不再越过本地截止时刻：短 `timeout_ms` 的等待精度不再被
  500ms 的轮询间隔拖长。
- 接管时若本地只有占位符，`AlreadyOwned` 不再丢弃待接管条目：状态副本落地后
  补一次重调度，工作流不再停在 `Running` + 任务 `Pending`。
- 文档修正：`signal_wait_point` 终态语义、`_NetworkConfig` 参数表、
  CLI `--discovery` 默认值、`python-api` 读取路径数量与返回语义。
- **取消与终态**：单任务取消级联、派发前取消登记、取消指标去重、终态优先级与
  `Cancelled` 事件；陈旧 attempt 的结果不再抢先结算提交方句柄。
- **恢复与重试**：等待点/信号先落内存后写历史；恢复期整份丢弃不可信数据；结果
  回灌与重试入队失败改为退避重试；耗尽的状态请求及时清理。
- **网络与 failover**：心跳时间戳双向容差；路由候选随保活心跳刷新；让位时同步
  撤销本地排队任务；gossip heads 单条失败不中断整轮；blob 拉取停滞超时。
  Worker 角色节点也对 peers 表执行失联清理（此前只被路由 TTL 过滤、条目
  无界累积）；租约续租不再改写 `claimed_at_ms`（分区愈合仲裁基准保持稳定）；
  接管快照超 4MiB 时确定性报错而非静默无响应；`serve()` 并发调用幂等；
  `value_fetch` 以类型化存在性查询区分本地未命中与 IO 故障。
  `complete_task` 的结果脏标记与后继 pending 递减移入写守卫临界区——此前
  flip 后的三步收尾让 flush 可捕到撕裂快照（「Completed 无结果」被判损坏
  销毁整工作流，或后继 pending 永不归零静默停摆）；接管占位符拒答复制
  请求（空壳应答会把接管方占位符覆盖成无法自愈的空 Ready）且接管后保留
  待接管重试（副本落地前 reschedule 静默返回空、工作流曾永久停摆）；
  `buffer_signal` 补镜像复查（信号查表判 None 与落缓冲之间插入的注册
  曾让信号永久搁浅、flow 体无限 park）。
  failover 租约持久化全链改 spawn_blocking（`Sync` 模式 commit 含 fsync
  ~3ms，此前直接阻塞网络消息接收与周期循环——全仓唯一未按自家口径执行
  同步写的路径）；worker stderr 改字节级读行 + lossy 解码并注入
  `PYTHONUTF8=1`（Windows 非 UTF-8 代码页下日志边带断裂→stderr 无人读→
  任务写 stderr 阻塞→worker 卡死的完整机制链封口）；Windows identity.key
  创建改 `create_new`（防并发首启互写身份）。
- **Python API**：失败任务 `exception()` 不再误判成功；取消后的异步等待不再写入
  已取消 Future；`force_after` 定时器竞态与泄漏修复；`Runtime.stop` 不再双发
  cancelled；热路径延迟导入上提。
- **其他**：worker 崩溃类失败统一为 `WorkerError`；Windows 协作取消送达；
  act-service SSE 读超时；testkit 子进程协议与 netem 恢复修复。
  租约 deadline 三处加法改 saturating（`lease_duration_ms` 无上界，接近
  u64::MAX 时 debug panic / release 回绕立即过期）；blob 取值预分配按上限
  钳制（远端宣告 size 可伪造，超大值导致 capacity overflow / 进程 abort）；
  blob 握手两条 `?` 早期返回臂补显式关连接（滞留 30s idle timeout）；
  `subscribe` 双检败者不再 spawn 接收循环（并发订阅时控制面消息双份投递）；
  failover 三处 DashMap collect→remove 改 `remove_if` 谓词复检（重路由/心跳
  复活后误删新值）；Python 侧 `result(0)` 终态复核消除假超时、completed/
  failed 事件以 `_finish` 写入结果为唯一条件（并发双路径下不再双发）、
  乱序 RUNNING 帧不再补发 started、`_set_error` 不可序列化异常退化为文本
  载荷（结果泵回调不再逃逸）、`submit_once` 发布窗口 KeyboardInterrupt
  兜底（并发等待者不再永久挂起）。
- **flow 大结果引用化**：结果帧新增引用形态 `[0x02][BlobRef]`。flow 节点结果
  超过阈值（`REF_INLINE_THRESHOLD`）时，本地结算在 Python 侧、远端回传在执行
  节点 Rust 侧先落 blob，控制面（actor 消息 / journal / exec 快照 / wire）只
  传引用，消费侧按引用拉取。修复 >4MiB 结果被 actor 解码上限拒绝导致工作流
  永久挂起，并消除结果正文在 BlobStore / exec 快照 / `TaskCompleted` journal
  的三份存储放大；远端结果也不再受默认 16MiB wire 帧上限约束。

### 新增

- **统一运行状态视图 `RunState`**：`AsyncResult.run_state()` /
  `FlowHandle.run_state()` / `Runtime.get_workflow_run_state()` /
  `Runtime.get_workflow_node_run_states()` 提供只读状态投影（`type` / `name` /
  `attempt` / `message` / `is_final`），任务与流程共用同一视图，不新增引擎状态。
- **`actant.ext` 新增 `PeerBeacon` / `Dialer`（LAN 节点发现）**：纯 Python 参考实现，
  见 `examples/lan_discovery.py`。

### 门禁

- 新增 `tests/python/unit/test_config_consumers.py`：配置结构体的每个 `pub`
  字段必须存在非测试的生产读点，挡住"声明了但从不生效"的配置项。
- 新增 Rust↔pyi 配置 parity 检查；文档缝表与热路径门禁描述对齐；surface
  guard 新增「pyi 顶层类必须真实注册」断言（stub 幽灵类结构性不可复发）。

## [0.4.0](https://github.com/krita-frag/actant/compare/v0.3.5...v0.4.0) - 2026-11-12

> 汇总 0.3.1–0.3.5 的累积变更与 0.4.0 内容。逐批次明细以对应 tag 范围的提交与
> 各批次测试为准；本段只保留用户可见的破坏性变更、新增与修复摘要。

### 构建与发布

- **多平台 abi3 wheel**：`abi3-py310` 每平台一个 wheel 覆盖 CPython 3.10+；
  release 矩阵覆盖 Linux x86_64/aarch64（manylinux_2_28）、macOS universal2、
  Windows x64，含 `twine check`、按平台安装冒烟与 PyPI Trusted Publishing。
- **crate 切分**：workspace 三 crate——`actant-common`（共享类型层）+
  `actant-core`（框架主体，不依赖 PyO3）+ 根 crate `actant`（PyO3 绑定壳，
  maturin 入口不变）。纯 Rust 消费者依赖 `actant-core`（`default-features = false`）。

### 破坏性变更

- **顶层 API 收敛（79 → 18，无兼容垫片）**：`actant.__all__` 只保留 18 个入口，
  其余下沉到 `actant.workflow` / `actant.tasks` / `actant.aio` / `actant.effects` /
  `actant.capabilities` / `actant.exceptions`；旧写法直接 `ImportError`。异步面
  独立命名空间：`*_async` 后缀名删除，统一为 `actant.aio` 下同名动词；`aio.ask` /
  `aio.perform` / `aio.perform_batch` 改为协程函数（须 `await`）；event loop 上
  调用阻塞读立即抛 `BlockingInEventLoopError`。私有实现收进 `actant/_internal/`；
  `actant.flow` / `actant.task` 恒为装饰器、`actant.tasks` / `actant.workflow`
  为模块命名空间（消除同名遮蔽）；PyO3 `prometheus_text` 更名 `metrics_text`。
- **公开面持续收敛**：删除 `resume_flows` 顶层导出（用 `host_flows()`）；
  `forget_task` / `forget_workflow_result` / `forget_idempotency_key` 合并为
  `Runtime.forget(kind, key)`；删除 `Task.delay` / `Task.map` / `Task.starmap` /
  `Runtime.handler_count`；`list_all_workflows()` 合并进
  `list_workflows(include_archived=True)`；异步 `dial_async` 等删除；顶层不再导出
  capability 清单常量（改 `actant.capabilities` / `actant.tasks`）。
- **删除扩展点清单与通用 effect 分发器**：缝就是 `RuntimeBuilder::with_*`（Rust）
  与 `rt.layer(...).chain(...)`（Python）；`extension_points.json`、生成页与清单
  门禁删除，热路径静态扫描保留为 `test_hot_path_guard.py`。顶层 `effect()` 分发器
  删除，改用 `ask` / `perform` / `emit`；`require_runtime` 删除（用
  `get_current_runtime`）。
- **删除工作流级 `namespace` / `idempotency_key`（伪能力）**：无隔离或去重消费者；
  任务级 `idempotency_key` 保持不变。需要隔离用独立 `data_dir`，需要幂等由调用方
  复用同一 `workflow_id`。
- **删除 `Runtime.with_defaults()`**（与构造器完全等价）与 PyO3 内部接缝
  `chain_python_handler` / `dispatch_ask` / `dispatch_perform` / `dispatch_emit`。
- **服务层非 loopback 监听需显式确认**：可选扩展 `act-service` 的 `ServiceServer`
  新增 `allow_insecure`（默认 `False`，非 loopback 直接抛 `ValueError`）；请求体
  上限 64 MiB（超出 413）。协议 v1 仍无鉴权。
- **`actant.service` 移出核心包**：改为可选扩展 `extensions/act-service`
  （`act_ext_service`）；核心 wheel 不再包含无鉴权的 HTTP/JSON + SSE 服务。
- **`actant task` 子命令删除**（跨进程必然返回空列表）；`actant/flow.py` /
  `actant/flow_async.py` 移入 `actant/_internal/`；`actant/task/` 更名
  `actant/tasks/`。
- **`flow()` 移除 `retries` / `retry_delay_ms`**（一直是 no-op；`@flow(retries=...)`
  现在抛 `TypeError`）；`exceptions.encode_error_kind` 删除。
- **Wire 协议 v2（滚动升级不兼容）**：`TaskDefinition` 增 `tags` / `quota` /
  `pinned_target`，`NodeHeartbeat` 增 `available_quotas`，DAG 节点增 `tags` /
  `quota`，postcard 与 rkyv 布局变化，`WIRE_PROTOCOL_VERSION` 1→2。**整集群同步
  升级**；旧版 LMDB 存档需重建。
- **持久化配置收敛为 `_StoreConfig`**：`data_dir` 与 `store_*` 扁平参数改为
  `store=_StoreConfig(...)`（`data_dir` / `map_size` / `max_dbs` / `sync_mode` /
  `flush_interval_ms`）；`data_dir` 解析优先级：`Runtime(data_dir=...)` >
  `config.store.data_dir` > 临时目录。新增 `Runtime.storage_stats()` 与
  `Runtime.backup_to(path)` 在线热备份。
- **路由三态决策 + schema 扩展（标签放置）**：`RoutePolicy::select_target` 返回
  `RouteDecision`（`Local` / `Remote` / `Defer`），`None` 不再表示「本地执行」；
  自定义 `RoutePolicy` 实现必须迁移。`TaskDefinition` 增 `tags` / `quota`；
  `_TaskDef` / `_ActantConfig` 同步扩展。
- **`@flow(timeout_ms=)` 语义收敛为工作流 deadline**：超时唯一决策者是
  orchestrator 超时 watcher——到期置 `Failed`（error=`workflow timeout exceeded`）
  并取消全部运行中任务；Python 侧软超时/子线程路径与 flow 线程登记整体删除。
  调用方可见差异：抛错时刻为 `deadline + 轮询周期` 量级；纯 CPU 段不可中断。
- **`signal_wait_point` 递交错误不再静默**：工作流不存在抛 `NotFoundError`；
  等待点不存在改为**入缓冲**（不再丢弃）；已终态工作流仍返回 `None`（信号已送达
  被消费，重试安全）。无工作流创建的 flow 不再广播 `submitted` / `started`
  （对不存在的 id 广播状态是失真信息）。
- **EventBus 契约收缩**：`DeliveryGuarantee` 删除，`publish` 由 async 变同步；
  `EventBusConfig` 仅保留 `subscriber_capacity`；控制面话题（Heartbeat / Claim /
  DagUpdate / HeadsExchange）从 EventBus 删除，改直连分发。
- **能力与面裁剪（0.3.x 减法汇总）**：删除 `Transport` capability 与直通
  `SerializationHandler`（零生产消费者；需要传输语义 = `with_transport` 注入
  trait，自定义序列化 = chain handler）；`Execute` capability（提交路径本就绕过）；
  `mdns` / `relay` 发现 preset（保留 `none` / `local` / `dns`）；Actor 持久化机器
  （CheckpointManager / WAL，−1100 行——工作流恢复由 orchestrator 统一历史唯一
  承载，mailbox 投递语义变更为进程内 at-most-once）；SHM ring 传输（worker IPC
  统一 stdio 长度前缀帧，`ACTANT_SHM_RING_*` 环境变量消失）；metrics HTTP server
  （核心层不再托管，`metrics_text()` 保留，托管移入 CLI 与用户侧）；Supervision
  观测面（零订阅者的虚空发射）；跨节点 Actor 调用面（`ActorRouter` /
  `call_remote` 及其 wire 类型）；CRDT 模块（死码）；Python-facing Actor API
  （capability 13 → 10）；`WorkerConfig.python_path`（改为 `worker_args` /
  `worker_env`，语言中性）；`WorkerConfig` 死旋钮；`_ActantConfig.workflow_default_timeout_ms`
  等死配置与零调用构造器；PyO3 死导出（`CancelToken` / `_Event` 等）；
  `WorkflowConfig::default_timeout_ms`。
- **`Runtime.production()` 空 allowlist 拒启**：`allowed_peer_ids` 为空从 warn 升级
  为 `ValueError`，并强制 `require_signed_records=True`。
- **`_DagNode` 绑定构造器收窄**：`retry` 改属性赋值，`metadata` 移出构造器。

### 新增

- **`actant.ext` 类型化扩展词汇**：`NodeView` / `PlacementContext` /
  `PlacementDecision` / `bind_placement_policy`、`EventEnvelope` / `EventAdapter`、
  `ClusterView`、`Component` / `compose` 与 `runtime_config` 构建器——只做类型适配
  与显式装配，不新增 Rust 缝、不做插件自动发现。
- **`actant.service` 服务层（已外移为可选扩展）**：定义寻址
  （`DefinitionRef = name + version + hash`）、HTTP/JSON + SSE 协议 v1、
  `DefinitionResolver` 与稳定错误码（`definition_not_found` /
  `definition_version_mismatch` / `definition_hash_mismatch`）。协议不内置鉴权，
  见 `docs/architecture/service-layer.md`。
- **直提任务租约**：`TaskDefinition.lease_deadline_ms`——转发到远端的独立任务在
  origin 登记租约，执行节点失联或到期后递增 `attempt` 重投，远端结果按 attempt
  fencing 丢弃迟到结果。`NO_LEASE`（0）语义统一为「无有效租约」。
- **Python `RoutePolicy` callable**：`Runtime(route_policy=fn)` 接受同步回调返回
  `"local"` / `"defer"` / `("remote", node_id)` / `("defer", reason)`；非法返回
  降级到内置策略。回调在 routing 线程同步执行，不得等待任务结果。
- **标签感知自动放置**：`@task(tags=...)` 从 Python 直达 Rust；`label_affinity`
  策略按 `tags ⊆ node_labels` 放置并优先剩余槽位；无匹配走 `Defer` 退避重入队，
  超过 `starvation_timeout_ms` 失败（metric `actant.tasks.deferred`）。
- **分布式命名配额**：`@task(quota="gpu")` + `_ActantConfig(node_quotas={...})`；
  执行节点本地原子扣减（RAII 归还），剩余容量随心跳广播；耗尽 `Defer`，starvation
  超时失败。
- **batch/array job 逐项进度**：`submit_batch(..., batch_id=...)` +
  `Runtime.batch_progress(batch_id)`（total/completed/failed/cancelled/skipped/
  pending/finished）；终态由 Python 结果泵解析业务载荷后上报，幂等。
- **逐任务日志流**：worker 执行期捕获 `logging`（WARNING+）与 `print` 为 stderr
  边带，父进程发布 `BusEvent::TaskLog`（tap 语义）；`rt.on_task_log(callback,
  task_id=...)` 支持逐任务订阅。
- **节点控制面与故障注入**：`close_peer` / `reopen_peer` / `delay_heartbeat` /
  `inject_hlc_drift`（测试台与弱网模拟共用）。
- **`act-ext-testkit` 测试台**：集群编排（`TestCluster` / 拓扑 / 收敛等待）、故障
  注入（分区/崩溃/冻结/心跳静默/时钟漂移）、弱网与 NAT 门禁、事件断言与报告；
  CI 以多节点收敛场景 dogfooding，夜间任务见 `.github/workflows/nightly.yml`。
- **CLI 内网参数**：`actant worker` 新增 `--discovery` / `--listen-ip` /
  `--gossip-bootstrap-peers` / `--relay-endpoints`，支持完全离线组网。
- **身份与信任**：节点身份 = iroh endpoint keypair（随 `data_dir` 持久化，跨重启
  稳定）；心跳节点记录由 endpoint 私钥 ed25519 签名，`require_signed_records`
  开启时拒绝缺签/坏签心跳；wire per-node MAC 注册表保留为消息完整性层。
- **节点可见性**：心跳携带 `platform`（os/arch/版本/宿主运行时）与用户 `labels`；
  `Runtime.peers()` 返回 node_id / endpoint / slots / labels / platform /
  last_heartbeat。
- **值引用（Ref）**：内容寻址 `BlobStore` / 跨节点流式 `BlobFetch`（blake3+bao
  逐块校验，Drop 即时取消）；参数超阈值自动 blob 化 + 帧内联哨兵，大结果落 blob
  零重序列化；`ValueStore` capability（perform 语义 store/fetch）。
- **持久化等待点原语**：`sleep_until` / `wait_signal` / `suspend`（随工作流快照
  落盘，跨重启存活）；`signal_wait_point` 递交未注册信号**入缓冲**（跨重启存活，
  闩锁语义）；`Runtime.resume_suspended(workflow_id)` 唤醒挂起工作流；`Timer`
  类等待点由超时 watcher 周期扫描自动唤醒（延迟上界 = `state_poll_interval_ms`）；
  工作流终态（cancel / fail / deadline）释放 park 中的等待者并抛对应异常
  （`ActantTimeoutError` / `WorkflowFailedError` / `WorkflowCancelledError`）；
  工作流 deadline 的取消经 gossip 广播 + 本地自投递双腿覆盖远端与本节点任务。
- **可观测与查询**：`Runtime.get_dag(workflow_id)`（DAG 结构，不含 payload）；
  `Runtime.get_workflow_history(workflow_id, after=...)`（事件历史读取，游标分页）；
  事件历史留存策略（只裁剪已被快照吸收的区间，默认不裁剪）；
  `actant.capability.invocations` 指标（按 capability / effect 统计 effect 入口）；
  `Runtime.delete_workflow(workflow_id)`（幂等运维清理）与高级调优字段透出
  （store / prefetch / cancel grace / retention 等）。
- **纯 Rust 嵌入验收**：`RuntimeBuilder` 注入缝五件 + `with_orchestrator_ingest`；
  `common → runtime` 断环；`examples/rust_embed.rs` 跑通提交 → DAG → 执行 → 聚合；
  `test-support` feature 导出测试假件与可复用契约测试
  （`assert_scheduler_contract` / `assert_transport_contract`）。

### 修复

- **取消与终态结算**：编排任务取消不结算 DAG 导致提交方永久挂起（终态判定补
  「全部节点终态即终态」与 `Failed > Cancelled > Completed` 优先级）；取消路径
  统一收口到终态收尾（持久化/事件/指标/等待者唤醒不缺失）；取消结果误归类为
  失败导致已取消任务被重新入队；本地排队任务的取消被静默丢弃（补登记 + 关闭
  派发窗口）；工作流 deadline 的取消只覆盖远端不覆盖本节点（补本地自投递腿）。
- **结果回灌与投递**：workflow 任务缺 origin endpoint addr 导致远端完成后直连
  回灌失败、flow 体永久挂起（从 `Transport::listen_addresses()` 填充）；直提
  fencing 只拒绝严格更旧的 attempt（自愈重投的合法结果不再被判陈旧而三重执行）；
  在途任务结果读取的 4 MiB 隐形上限（大载荷任务永久 pending——Worker 直连共享
  InnerScheduler 出队）；大帧派发挂死（`write_vectored` 短写显式推进）。
- **执行节点失联的孤儿句柄**：失联扫描此前只处理死亡编排器的孤儿 workflow，
  死亡执行器的在途直提任务无人处置（句柄永久挂起）——补两腿处置（在途转发登记
  + 失联终结经事件总线发布）与首心跳盲区的直连存活探测（`Ping`/`Pong`）。
- **恢复语义**：恢复期重放「先到的信号」不再被丢弃（无等待点时入缓冲）；重放
  遇 `@flow` 包装器自动解包（此前静默变成新建工作流、已完成节点全部重跑）；
  恢复期读取失败整份丢弃。
- **等待点接线**：`Timer` 等待点此前无生产调用者、永不自动唤醒（挂起线程永久
  阻塞）——挂入超时 watcher 同一轮询；`Runtime.stop()` 释放全部等待点等待者
  （关停不再挂住进程退出）；重放误用 `@flow` 包装器抛 `ValueError`。
- **生命周期事件时序**：`@flow` 不再在函数体开始前广播尚不存在的 `workflow_id`
  （外部控制器按广播 id 递交会撞 `NotFoundError`）；事件改在真正建槽之后广播。
- **可观测与契约**：`on_worker_state` 的 `stopped` 状态恢复发布且关停期事件不丢；
  Worker 生命周期回调逐事件串行保序（`stopped` 不再早于 `drained`）；
  `ActorScheduler` 慢路径补 close 检查；raw-postcard 话题的恒定解码误报告警消除；
  worker 任务末尾无换行输出不再丢失。
- **异步面健壮性**：`aio.perform_batch` 全内置条目委托 Rust 批量路径；`aio.gather`
  校验 handle 类型；缺 event loop 的错误提示改指 `async def` / `asyncio.run`；
  `AsyncDriver.close()` 异常安全（重放失败仍停 loop 关执行器）。
- **重试与退避**：`RetryPolicy.backoff_multiplier` / `max_delay_ms` 参与计算
  （此前固定 `delay_ms`）；worker 任务日志的 handler_ms 指标名对齐（此前失配被
  静默丢弃）。

### 内部与文档

- **API 稳定性分级进入门禁**：`stable` / `advanced` / `test-only` / `internal`
  四级 + 快照反向校验 + 命名空间预算净零规则；`test-only` / `internal` 不生成
  参考文档；PyO3 故障注入接口改为 `_test_*` 前缀。
- **内部协作原语私有化**：Runtime 的任务登记 / 取消检查点 / 等待点 / workflow
  注册等原语改为 `_` 前缀（`flow` / `tasks` 内部原语，不构成稳定 API）。
- **注释与文档合规清理**：全仓清除注释中的内部批次编号标签与指向仓库内不存在
  路径的死链；订正描述了未接线/不存在路径的注释与文档；孤儿 `.pyc` 移出工作树。
- **测试基建**：构建新鲜度自检（过期 `.so` 直接失败）；`Scheduler` / `Transport`
  可复用契约测试；`SubmitBackend` 标注 internal；调度器 close 语义在测试中锁定。

## [0.3.0](https://github.com/krita-frag/actant/releases/tag/v0.3.0) — 2026

### 破坏性变更

- **公共 API 导出扩充**：`actant.__all__` 现完整导出全部 19 个异常类（此前仅 7 个）、
  全部 13 个 capability `Protocol` handler 类型（`RoutingHandler`/`SchedulingHandler`/…/
  `ActorLifecycleHandler`）、3 个 Actor 请求/事件 dataclass（`ActorEvent`/`ActorFailureCtx`/
  `ActorMessageReq`）以及 capability 分层常量 `PYTHON_ONLY_CAPABILITIES` 与
  `RUST_BACKED_CAPABILITIES`。此前需从 `actant.exceptions` / `actant.capabilities`
  子模块导入的符号现在均可直接从 `actant` 顶层导入。导入这些符号到顶层命名空间的代码
  无需修改；此前依赖 `actant.exceptions.StorageError` 等子模块路径的代码仍可正常工作。

### 新增

- **顶层导出**：见上文"破坏性变更"。用户实现自定义 capability handler 时可直接
  从 `actant` 导入对应 Protocol 类型作为类型约束，无需深入子模块。

- **`PYTHON_ONLY_CAPABILITIES`** **/** **`RUST_BACKED_CAPABILITIES`** **常量**：表征 capability
  分层（纯 Python 策略型 vs Rust-backed），便于诊断 handler 缺失时的回退行为。

### 修复

- **类型安全**：修复 `TaskContext.on_cancel` 中 `force_after: float | None` 跨锁
  边界类型收窄失效导致的 mypy strict 错误。在锁内捕获具名值 `timer_after`，
  使锁外的 `_start_force_timer(timer_after)` 调用获得 `float` 类型保证。

- **文档与实现一致性**：修正 `max_concurrent_tasks` 默认值的文档。AGENTS.md 与
  `Runtime.with_defaults` docstring 此前声称默认 `1`（与 `WorkerConfig::default` 一致），
  但 PyO3 配置层 `_ActantConfig` 在用户不显式指定时实际取 `num_cpus::get()`（CPU 核数），
  仅纯 Rust 嵌入场景的 `WorkerConfig::default()` 才为 1。文档已修正为反映实际行为。

### 内部

- 修复 `tests/unit/test_task.py` 中 `pytest.raises(..., match="^fail$")` 的 ruff RUF043
  警告（正则字符串应使用 raw string `r"^fail$"`）。

- `actant/__init__.py` 的 `__all__` 经 ruff RUF022 自动排序。

### 已知限制

本节列出 0.3.0 在功能层面的边界条件，帮助用户判断是否满足生产场景需求。
这些限制并非缺陷，而是当前架构的明确取舍；后续版本可能解除。

#### Flow 超时无法强制中断同步代码

- `@flow(timeout_ms=...)` 通过主线程的 `threading.Event.wait(timeout)` 等待子线程，
  超时后设置 `cancel_event`，使子线程中后续的 `Task.submit` 调用抛出
  `ActantTimeoutError`，**阻止 orphan 任务继续创建**。

- 但 Python 无法强制中断正在运行的同步代码——子线程会继续执行直到函数返回或
  抛出异常。flow 线程为 daemon，主线程退出后由 OS 回收。

- 长时间运行的同步函数应在内部轮询 `cancel_event` 或拆分为多个 `Task.submit`，
  以获得及时的取消响应。

#### 任务级 `timeout_ms` 依赖协作式取消

- Rust Worker 通过 `tokio::time::timeout` 在 dispatch future 上强制触发超时，
  超时后设置 `cancel_flag`。但 Python 业务函数仍在 worker 线程中同步执行，
  无法被强制中断。

- `_run_with_timeout` 接收 `timeout_ms` 参数但 **不使用**——超时完全由 Rust
  Worker 直接从 Task spec 读取并强制执行。该函数仅在执行前/后检查 `cancel_flag`，
  函数执行期间不插入检查点。

- 超时后的执行序列：Rust 设置 `cancel_flag` → drop dispatch future（oneshot `rx`
  释放）→ handler 完成时 `tx.send(...)` 返回 `Err`，仅记录 warn 日志。**Python
  函数仍会在 worker 线程中运行到结束**——结果被丢弃，worker 线程被占用直到函数
  真正返回，可能影响后续任务调度。

- 长任务应通过 `get_task_context().is_cancelled()` 主动轮询，或使用
  `_interruptible_sleep` 替代 `time.sleep`。

- 纯 CPU 密集型且无法插入检查点的任务（如大型矩阵运算），超时仅能丢弃结果，
  无法释放计算资源——建议改为外部进程隔离。

#### 信任边界：Payload 签名不验证业务逻辑

- 启用 `payload_signing_key` 后，Actant 验证任务 payload 的 MAC 完整性，
  防止篡改与伪造。但签名 **不** 验证任务的业务语义：

  - 任何持有签名密钥的节点都可以提交任意业务函数（cloudpickle payload）。

  - cloudpickle 反序列化本身具有代码执行风险——**仅在你信任所有 Worker 节点**
    的环境中启用 generic dispatch。

- 在不信任的集群中，应禁用 generic handler 并通过自定义 `TaskDispatcher`
  限制可执行的任务白名单。

- Wire-level MAC（`set_wire_signing_key`）保护 P2P 消息完整性，但同样不验证
  消息内容的安全性。

#### 其他边界

- **Worker drain 不中断执行中任务**：`shutdown` 通过关闭 channel 让空闲 worker
  退出，正在执行的任务会等待完成（受 `drain_timeout_secs` 限制，默认 30s）。
  超时后放弃 join，worker 线程由 OS 在进程退出时回收。

- **EventBatcher 关闭**：`close()` 触发最后一次 flush 并等待 flush 线程退出
  （带 5s 超时）。进程异常退出（SIGKILL/崩溃）时少量在途事件可能丢失；
  正常 `Runtime.stop` 路径下会等待 flush 完成。

- **P2P 发现依赖 iroh**：节点发现使用 iroh 的默认发现机制（Mainnet DNS），
  自定义发现需通过 `discovery_preset` 配置（详见 README）。

## [0.2.0](https://github.com/krita-frag/actant/releases/tag/v0.2.0) — 2025

### 破坏性变更

- **架构**：引入 Effect-Resource-Handler (ERH) 统一扩展模型，替代分散的通道式扩展点。所有扩展点（Routing、Scheduling、Transport、Store、Actor、Lifecycle）统一为 `Capability` + `Handler` + `Layer` + `Effect`。详见 AGENTS.md 的 "ERH 扩展架构" 章节。

- **重命名**：`NoRetryPolicy` → `DefaultRetryPolicy`。旧名已删除，不再保留兼容别名。

- **移除**：`execution_backend="process"` 参数及对应进程池实现。Runtime 仅保留线程后端，进程后端在 0.2.0 前未稳定且实现存在 GIL 死锁隐患，故直接移除而非降级。`Runtime` / `Runtime.with_defaults` / `cli worker` 上的 `execution_backend` 与 `worker_processes` 参数均已删除。

- **重试 handler**：`RetryPolicy` capability 改为 `ask` 语义（逆序决策，首个非 `None` 决定结果），自定义 handler 现可覆盖默认策略。

- **Worker 任务拉取**：从 sleep 轮询改为基于 `EventBus` 的 `Topic::TaskEnqueued` 事件驱动。`Scheduler` trait 移除 `task_notify_handle()` 方法，外部实现需自行迁移到 EventBus 机制或保留独立通知。

- **Runtime 启动同步**：`Runtime.start()` 不再使用 `time.sleep(0.1)` 等待 Worker 就绪，改为基于 tokio `watch` channel 的事件驱动等待。

### 新增

- **ERH 扩展架构**：13 个内置 capability（`Routing`/`Scheduling`/`RetryPolicy` 为纯 Python，其余由 Rust 核心提供 codec 与默认 handler）。三种 effect 语义：`ask`（决策型，逆序调用）、`perform`（副作用型，最后注册 handler）、`emit`（反应型，顺序调用）。

- **高层 API**：`@task` 装饰器、`AsyncResult` 任务句柄（支持依赖解析递归处理 `list`/`tuple`/`dict`）、`@flow` 工作流编排装饰器（广播 `WorkflowLifecycle` 事件）。

- **`gather`** **并行等待原语**：`actant.gather(*async_results)` 批量等待多个任务完成。

- **协作式取消**：`TaskContext` + `CancelToken` 实现 Python 与 Rust 之间的协作式取消信号传递。

- **`EventBus`** **内部事件总线**：统一的发布/订阅中枢，支持 `Reliable` 与 `BestEffort` 两种投递保证，订阅者超时自动修剪。

- **可观测性**：`ACTANT_TRACING`、`ACTANT_VIZTRACER`、`ACTANT_TOKIO_CONSOLE` 环境变量开关，无需改动业务代码。

- **CLI**：`actant worker` 命令，支持 `--log-level`、`--max-concurrent-tasks`、`--scheduler`、`--drain-timeout-secs` 等参数。

- **类型存根**：`actant/actant.pyi` 提供 PyO3 模块的类型注解，`actant/py.typed` 标记 PEP 561 兼容。

- **基准测试**：新增 `actor_messaging`、`capability_dispatch`、`event_bus`、`mem_profile` 四个基准测试目标。

- **属性测试**：`cargo test --test property` 验证 payload 编解码与 DAG 拓扑不变量。

### 修复

- 修复 Worker 主循环因 sleep 轮询导致的任务拉取延迟（约 1ms）与 CPU 浪费。

- 修复 `Runtime.start()` 在 Worker 初始化慢于 100ms 时返回未就绪 Runtime 的问题。

- 修复 `_execute_with_retries` 与 `_generic_execute_handler` 之间重复的重试逻辑。

### 内部

- Rust 核心代码禁止 `unwrap()`/`expect()`/`panic!`，统一使用 `Result<T, ActantError>` 传播错误。

- `parking_lot::Mutex` 替代 `std::sync::Mutex`，避免 poison 语义。

- 持久化层基于 heed/LMDB + rkyv + postcard，支持 WAL 与 CRDT 状态合并。

## [0.1.0](https://github.com/krita-frag/actant/releases/tag/v0.1.0) — 2024

### 初始发布

- Actor 模型运行时（`ActorSystem`、监督、邮箱、持久化）

- DAG 工作流协议与拓扑计算

- 基于 iroh 的 P2P 网络层（发现、直连、gossip）

- LMDB 持久化（Store、HLC、Checkpoint、WAL）

- PyO3 绑定暴露 Rust 原语为 Python 对象

