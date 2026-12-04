# 排障

## 任务超时

**现象**：任务在 `timeout_ms` 后被标记失败，worker 进程消失。

**原因**：任务级超时是硬超时，Rust 直接终止对应 worker 子进程。业务代码没有机会收尾。

**处理**：

- 需要优雅收尾时，在任务内使用 `get_task_context().is_cancelled()` 做协作式检查点（见[任务](../guide/tasks.md)）。
- 区分业务失败与超时：超时不会消耗 `retries` 之外的崩溃重路由额度。
- 任务级超时设为 `0` 会落到 `default_task_timeout_ms`（默认 30s），不是无限等待。

## 工作流 deadline 不生效

**现象**：`@flow(timeout_ms=...)` 到期，但函数体还在跑，或根本没有超时。

**原因**：

- 函数体本身不可抢占，deadline 只能防止提交新的工作。
- 不含任何 `Task.submit` 的 flow 不创建编排外壳，deadline 无宿主。

**处理**：把长耗时段落拆成 `Task.submit`；不要依赖 flow deadline 中断纯 Python 长循环。

## 重启后任务没有继续

**现象**：进程重启后，之前提交的任务不再执行。

**原因**：独立任务默认不持久化任务定义；只有工作流节点有执行表与步骤记忆。

**处理**：

- 工作流：调用 `Runtime.host_flows()`，或用 `--host-flows` 启动常驻 host。跨进程提交用 `start_flow`，由配置了 `--host-flows` 的 worker 执行。
- 独立任务：用 `idempotency_key` 重新提交；重启后同键会抛 `AlreadyExistsError` 并带上首次 `task_id`，不会二次执行。
- 检查 `data_dir` 是否显式指定且可写；未指定时使用临时目录，重启即丢。

## 信号等待不返回

**现象**：`wait_signal("x")` 一直挂起，或重复递交没有变化。

**原因**：信号是闭锁。同一 `name` 重复 await 返回首次递交的 payload；重复递交不覆盖。

**处理**：

- 确认 `name` 与 `signal_wait_point(workflow_id, name, payload=...)` 完全一致。
- 信号可先于等待点抵达，注册时会命中缓冲；若仍挂起，检查工作流是否已创建（惰性创建）。
- payload 是原始 `bytes`，业务序列化由调用方负责。

## 大结果取不到

**现象**：`Future.result()` 卡住或报 blob 相关错误。

**原因**：超过 `REF_INLINE_THRESHOLD`（1MB）的结果落到本节点内容寻址 blob store，句柄内部用 `Ref` 表示。

**处理**：

- 确认 `data_dir` 可写，且节点未被清理。
- 跨节点拉取依赖网络可达；`Ref` 的来源节点必须在位。
- 需要长期保留时不要把 `data_dir` 当临时目录。

## 任务被反复重路由

**现象**：任务多次重新入队，最终失败。

**原因**：worker 崩溃触发故障转移，受 `crash_failover_max_attempts` 约束（默认值见[配置参考](../reference/configuration.md)）。

**处理**：

- 看 worker stderr 是否转发到父进程 tracing。
- 区分崩溃（基础设施）与业务异常；业务失败不参与该上限。
- 减少并发或缩小执行池容量（`worker_pools` / `max_concurrent_tasks`）排除资源耗尽。

## 节点之间发现不到

**现象**：多节点启动后互相不可见。

**处理**：

- 默认 preset 由 `data_dir` 是否显式给定决定，规则与 CLI 行为见
  [部署指南](../guide/deployment.md)。
- 检查 `ACTANT_DISCOVERY` 是否覆盖了配置。
- `none` 模式至少要配置 `bootstrap_nodes`（完整 endpoint_addr）；其中的
  endpoint id 会自动用于 gossip 引导。只有仅掌握 endpoint id 时才需要
  `gossip_bootstrap_peers`。
- 生产模式检查 `allowed_peer_ids`（节点身份字符串：iroh 传输下是 endpoint
  id，不要写完整地址）、`require_signed_records`、`payload_signing_key`
  （require_signed_records 开启时必须非空，心跳/claim 的 MAC 需要共享密钥）；
  iroh 生产部署的 `node_id` 自动取自持久身份（= endpoint id），不要自定义。

## 任务一直不跑（放置 / 配额）

**现象**：任务提交后长时间不执行，最终以
`[actant:routing] no node satisfies required placement after …ms` 或
`[actant:quota] no needs capacity for '<key>' after …ms` 失败。

**原因**：`where` 条件没有任何节点满足，或 `needs` 申请的配额在所有候选节点上都已被占用。
两者都是「等待」而不是立即失败：等满 `starvation_timeout_ms`（默认 30 s）才转失败，
期间一直重排。若声明本身非法（表达式无法编译、`needs` 键为空或超长），
则以 `[actant:placement] invalid placement: …` **立即失败**，不会等待——正常提交
在 Python 边界已被校验，出现该错误通常意味着跨版本数据或损坏的快照。

**处理**：

- `Runtime.deferred_tasks()` 一次列出此刻所有在等的任务（`{task_id, reason,
  waited_ms}`，按已等时长降序；原因含候选级别明细：哪个节点卡在哪个子条件）。
  已知 id 时用 `Runtime.why_pending(task_id)` 单查。任务一旦被放置或到达终态
  就从这两个视图消失；`waited_ms` 与 `starvation_timeout_ms` 对比即可判断
  「还会再等多久才失败」。
- 工作流节点迟迟不开始时，先确认它是不是根本没被派发：
  `Runtime.pending_nodes(workflow_id)` 列出所有 `Pending` 节点，`waiting_on`
  是未完成的上游（出现 `Failed` / `Cancelled` 表示它不会再跑），
  `waiting_on` 为空而 `reason` 非空则是放置 / 配额延后。该查询只读阶段，
  不搬任务结果。
- `Runtime.peers()` 核对候选节点的 `labels` / `available_quotas` / `role` / `draining`
  是否与预期一致——条件写对了但标签没配上是最常见的原因。
- 条件本身在装饰期 / 提交期已校验：`actant.ext.explain(cond)` 看编译产物，
  `Task.where_expr` 是同一份数据；编译错误带 `[at where.and[1].label]` 位置，
  同一个算子写错多处时按路径定位。
- 想验证「某台机器到底满不满足我这条条件」，用 `NodeView.from_peer(peer)` 构造视图后
  直接调用原条件函数，比读日志快。

## CLI 视图怎么选

- `health`：readiness 探针（ready / worker / store / lifecycle）。
- `inspect node`：节点与 peer 拓扑、容量、本节点在途任务。
- `inspect workflows`：批量工作流摘要；`inspect workflow`：单工作流任务明细。
- `inspect task`：单任务；`inspect result`：持久化返回值。
- `inspect definitions`：宿主已登记定义；`inspect wait-points`：等待点发现。
- `pending` / `deferred` / `why`：分别按工作流、节点、单任务解释“为什么没跑”。
- `bundle`：一次取回有界诊断快照；`doctor`：启动前本地 + 服务预检。
- `metrics serve` 只验证 exporter 连通性；生产指标用 `worker --metrics-port`。

## 进程日志在哪

Actant 的进程日志（Rust `tracing`、Python `logging`、worker stderr）写到进程
stderr，由部署层负责采集：systemd/journald、Docker/K8s 日志管道或重定向文件。

- `actant-service bundle` 明确**不包含 stderr**（manifest 的 `limitations` 会列出）；
- `actant-service journal` / `actant-service inspect` 只覆盖工作流事件与状态；
- worker 任务 `print` 经 `Runtime.on_task_log` 旁路，仅进程内订阅者可见，
  不进入服务协议。

因此排障顺序是：先看 journal / pending / why / bundle，再查部署层日志。

## 常用诊断开关

```bash
ACTANT_TRACING=1 uv run actant worker --log-level debug
ACTANT_TOKIO_CONSOLE=1 uv run actant worker
```

完整环境变量清单与源码读取位置见[配置项 · 环境变量](../reference/configuration.md)。
