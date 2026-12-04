# Worker 运行模型

## 对等节点

Actant 是 P2P 对等混合架构：每个节点同时是编排器与执行器。启动一个 `Runtime` 即在该节点自动启动一个 Worker（内含任务队列 `TaskQueue`；并发槽位、任务超时、优雅 drain 由 Worker 负责）。内网部署应显式设置 `preset="none"` 并配置 bootstrap。默认 preset 规则见[部署指南](../guide/deployment.md)。

`rt.start()` 在 tokio 后台 spawn worker 守护循环（订阅 P2P topic + 任务执行循环），非阻塞；重复调用幂等。

## 进程级任务隔离

任务经 `PooledTaskDispatcher` 按池名路由到某个执行池，再由该池的 `ProcessTaskDispatcher` 在 **worker 子进程**中执行（`python -m actant._internal.tasks.worker`）；进程池仍是唯一执行后端。单池部署与未声明 `pool=` 的任务都落到 `default` 池。

- 每个 worker 进程同一时刻执行一个任务。
- 超时/取消时 Rust `terminate()` / `kill()` 对应 worker，精确终止单任务并即时释放槽位，自动拉起替补进程。
- 任务崩溃（segfault / `os._exit`）只失败该任务，节点存活。
- worker 仅通过 stdio 长度前缀二进制帧与 Rust IPC 通信（cloudpickle 载荷），不持有 Rust 核心。
- 父进程 `sys.path` 透传为 `PYTHONPATH`，保证模块级任务函数可导入。

每个池的 `ProcessTaskDispatcher` 不感知 worker 的实现语言：可执行文件、入口参数与环境变量全部由该池的 `WorkerLaunchSpec` 在构造时提供。Python 绑定层注入解释器路径与 `-m actant._internal.tasks.worker`，Rust 嵌入方可注入任意可执行程序，核心侧不出现语言专有字面量；核心只做字节校验与搬运，不解析载荷正文。

## IPC 帧协议

Rust `ProcessTaskDispatcher` 与 worker 子进程通过 stdio 长度前缀二进制帧通信。帧格式、帧类型、Dispatch v2 载荷布局、stderr 边带与版本承诺的权威定义见[框架契约](framework-contract.md)第三节。

本节只记录 Python worker 侧的实现约定：

- 单任务单线程：模块级复用 cloudpickle `Pickler` 绑定的写缓冲，每次 dump 前 `clear_memo()` 防 memo 串扰；Unpickler 不复用（跨 pickle 状态不安全），仅复用输入缓冲。
- `stdout` 是帧通道的专属资源：任务内 `print` 被代理为 stderr 文本行，帧写入使用启动时捕获的 raw buffer，避免损坏帧流。
- 帧上限 256 MiB（`MAX_FRAME_BYTES`，Python 侧定义在 `actant/_internal/tasks/helpers.py`，Rust 侧为 `actant-common` 的 `common/frames.rs`；帧与正文的编解码也由该模块单点提供）：长度字段含类型字节。Rust 写帧、Rust 读结果帧、Python 提交侧构造 envelope、Python 读 Dispatch 帧四处都按此上限校验，超限只可能是长度字段被腐蚀或载荷失控膨胀，按协议损坏处理。读端必须在分配正文缓冲**之前**校验长度（长度字段来自子进程 stdout）。

## 主循环与关闭顺序

`Worker` 是每个节点上的任务执行循环：从调度器拉取 `TaskDefinition`，决定本地执行还是转发远端，再经 dispatcher 调用 handler。它不理解 payload 的业务语义，只处理签名后的字节、超时、取消、并发槽位与结果投递。

主循环：

1. 启动网络事件循环，订阅 `wf-state-req` / `wf-state-resp` / `cancel` 等 topic
   （heartbeat / failover / heads 由 FailoverManager 订阅）。
2. 启动远端结果重试循环与取消 TTL 清理循环。
3. 获取 `TaskEnqueued` 专用 `Notify` 信号——入队侧在 `enqueue` 后 `notify_one()` 唤醒 Worker 拉取任务。
4. 为每个任务获取本地执行票据（单池为全局信号量，多池为每池独立信号量），注册 cancel flag，执行或转发任务。
5. 将结果投递回 origin 节点或本地 `WorkflowActor`。

关闭顺序：`Worker::shutdown` 只发送取消信号；真正的 drain、任务线程池关闭与 iroh endpoint 关闭由 `Runtime::shutdown` 编排，保证 Actor、dispatcher、网络按固定顺序退出，避免 Drop 阶段互相等待。

### 批量预取

主循环每轮按当前并发上限重算批量大小，并钳制到 `[prefetch_min, prefetch_max]`
（`prefetch_max` 构造时已归一化为 ≥ `prefetch_min`）。一次 `dequeue_batch` 最多
拉取该批量到本地 inflight 队列：队列有积压时 N 次出队调用降为 1 次，且出队与
派发解耦——prefetch 后即可开始 dispatch，dispatcher 线程池更快填满。多执行池下
批量拉取按 lane 独立进行（见下节）。

队列空时先 `dequeue_batch` 一次（立即返回空集合），再等待 `TaskEnqueued` 专用
`Notify` 信号（入队侧 `enqueue` 后 `notify_one()`），无忙轮询。
`Notify::notify_waiters()` 不存储信号，但正确性不受影响：Worker 每次被唤醒后会
循环 `dequeue_batch` 直到队列空，处理任务期间错过的 notify 由下一次循环兜底。

批量 `limit` 恒 ≥ 1（`prefetch_min` 构造时已 `.max(1)` 归一化），不存在单任务
退化分支；`prefetch_tasks` 始终返回非空 Vec（队列为空时阻塞直到有任务）。

### 多执行池：lane 与每池票据

池数量 ≤ 1 时保持单队列 + 全局信号量。池数量 > 1 时启用按池分区：

- 调度器换成 `TaskQueue::Pooled`：每个池一条独立 lane，`enqueue_batch` 按
  `PoolLayout` 整批定 lane，`dequeue_batch_for_pool` 只从指定 lane 取；
- Worker 票据换成每池独立的信号量，容量等于该池的 worker 数；
- 主循环按游标轮询各池，只对有空闲票据的池出队，并在取任务时同步领取该池票据。
  某池满载时其排队任务停留在自己的 lane，不阻塞其他池派发——这是跨池队头阻塞
  的消除点；
- 所有池都满载或可派发 lane 为空时，主循环等待「票据释放 / 新任务入队 / 取消 /
  租约 tick」任一信号，任务完成后由释放票据的路径唤醒，不需要忙轮询。

多池的容量在构建期由池声明固定：`set_max_concurrent_tasks` 在多池模式返回
`false`；注入的自定义 scheduler 无法复制成多条 lane，多池 + `with_scheduler`
在启动期报 `ConfigError`。

## 本地派发的状态迁移

远端任务经 gossip 的 `MARK_TASK_RUNNING` 进入 Running；本地派发路径**也必须**做
状态迁移，不能只留 tracing 记录。否则任务在整个执行期间仍是 `Pending`，
本地任务的真实失败与「编排合成的、从未派发的失败」无法区分——`handle_task_failure`
的迟到守卫据此丢弃前者，重试永不触发、任务永远停在 Pending。

该迁移必须是同步 `call` 而非 fire-and-forget `send`：状态先于结果回灌生效，
否则极快任务的结果帧可能先于本次迁移到达，被守卫误判。

## 指标与日志边带

边带行的格式定义见[框架契约](framework-contract.md)第三节；本节说明消费语义：

- 子进程自身计时经 `actant_metric:` 上报，Rust `drain_stderr` 汇入对应的 OTel histogram。
- 任务日志（`logging` 与 `print`）经 `actant_log:` 上报，父进程发布为 `TaskLog` 事件（tap 语义，可丢）。
- 任务成功 / 失败计数由 Rust 在父进程依据 `Result` 帧与超时判定，子进程不上报。

## 取消模型

读 stdin 的线程持续处理 `Cancel` 帧：到达即为当前任务（或下一个待分配任务）设置取消事件。帧正文携带 `force_after_ms`：`> 0` 时由子进程的 `TaskContext` 启动宽限定时器，到期后强制执行 `on_cancel` 清理钩子（`0` 为立即执行）。宽限只能在执行进程生效——钩子注册在那里，父进程的定时器调不到。执行线程在 `_execute_with_retries` 的尝试间检查点与 `_interruptible_sleep` 段内协作退出；硬超时后的强杀回收由 Rust 负责。

取消请求在 Rust 侧必须**双写**：置任务 `cancel_flag`，并在「派发前取消」注册表
（`cancelled_tasks`）中登记。只置 flag 时，还在调度器队列里、主循环尚未为其注册
flag 的任务无 flag 可置，本地取消会被静默丢弃——任务照常执行到完成，
`propagate=True` 的级联取消形同虚设。远端与本地两条取消路径同此纪律。

## 崩溃故障转移

worker 进程崩溃（非逻辑失败、非硬超时）属基础设施级失败：任务清空 `target_node` 重新入队，由路由器重选本地或远端节点执行。重路由受 `crash_failover_max_attempts` 上限约束（默认值见[配置参考](../reference/configuration.md)），达到上限才降级为正常失败路径。超时与业务失败不参与该上限。

派发前会探测空闲 worker 是否仍存活；若 Dispatch 帧写入失败（worker 恰在领用后退出），dispatcher 换一个 worker 重试一次，只有重试仍失败才把错误交给上层，因此这类基础设施抖动不消耗 `crash_failover_max_attempts`。

## 可调参数

Worker 行为由 `actant.actant._ActantConfig` 控制。高层 `Runtime` 暴露 `config` 入口与一组便捷参数（`max_concurrent_tasks` / `default_task_timeout_ms` / `drain_timeout_secs` / `remote_fallback_delay_ms` / `scheduler`），二者互斥：同时给出会抛 `InvalidStateError`，避免便捷参数被静默忽略。

常用字段：`max_concurrent_tasks`、`worker_pools`、`crash_failover_max_attempts`、`default_task_timeout_ms`、`drain_timeout_secs`、`remote_fallback_delay_ms`、`starvation_timeout_ms`、`node_quotas`、`scheduler`。完整字段、类型与默认值见 [配置项](../reference/configuration.md)。

`worker_pools`、`crash_failover_max_attempts`、`starvation_timeout_ms`、`node_quotas` 经 `_ActantConfig` 配置，也可用公共构建器 `actant.ext.runtime_config()` 的 `pools()` / `crash_failover()` / `starvation_timeout()` / `quotas()` 设置——扩展与示例不直接构造下划线配置类。

### 执行池（`worker_pools`）

`worker_pools` 是本地执行池的完整声明：空列表且 `max_concurrent_tasks > 0`
时核心合成单个 `default` 池，容量取该值；`max_concurrent_tasks = 0` 是
submit-only 节点，不合成池也不拉起 worker。显式声明时每个池拥有独立的
worker 容量与启动规格（可执行文件 / 参数 / 环境变量），且必须包含
`default` 池。

池名同时是节点配额键：`Task.submit(pool=...)` 会以 `claim[池名] = 1` 选中
执行池，因此“在哪个池执行”与“占用哪个配额”是同一份声明。
`RuntimeBuilder::build` 把所有池（含合成的 `default` 池）的 `workers` 写入
`node_quotas`，并把 `max_concurrent_tasks` 归一化为所有池容量之和。路由规则：
claim 恰好命中一个池名 → 该池；未命中任何池名 → `default`；命中多个 → 配置错误。
未声明 `pool=` 的普通任务不产生池名 claim，行为与单池部署一致。

纯提交节点（不执行本地任务）用 `max_concurrent_tasks = 0` 表达：
`actant.ext` 构建器对应 `runtime_config().submit_only()`，与 `pools()` 互斥。

**配置面结论**：`_ActantConfig` / `_NetworkConfig` / `_GossipConfig` / `_FailoverConfig` / `_StoreConfig` 的属性访问器是扁平数据搬运，不引入行为分派；以 `actant.pyi` 为准（数量随配置面增减），不拆分、不抽象；新增配置项必须同时提供默认值、docstring 与 `actant.pyi` 声明，并按 `advanced` 级别进入 API 快照。

任务超时、重试、崩溃故障转移、远程回退由 Worker 与 `FailoverManager`、`TaskQueue` 协同处理；重试语义由 Rust 侧配置（`retries` / `retry_delay_ms`）驱动，独立任务的退避曲线（倍率 / 上限）为 Python 侧镜像常量，由 parity 门禁（`test_retry_backoff_constants_match_rust_defaults`）与 Rust 默认值对齐。

**执行行为不能**通过 Python 层 capability handler 覆盖。`Runtime.layer(...).chain(handler)` 只登记在 Python 侧，不参与 Rust 内部 dispatch；要改执行行为须走 Rust 侧 `RuntimeBuilder`。

## 相关页面

- [框架契约](framework-contract.md)：注入缝与 Rust 嵌入。
- [部署与发现](../guide/deployment.md)：节点标签与配额。
