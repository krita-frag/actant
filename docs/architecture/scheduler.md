# 调度器

## 契约

`Scheduler` 定义 Worker 与调度策略之间的最小契约：入队、出队、批量出队、按池出队、按工作流撤销、关闭。

| 方法 | 语义 |
| --- | --- |
| `enqueue` / `enqueue_batch` | 入队；失败时 `enqueue_batch` 返回 `EnqueueFailure { error, unconsumed }`，`unconsumed` 只含**确定未入队**的任务（`enqueue` 默认取 `error`） |
| `try_dequeue` | 非阻塞，立即返回任务或 `None` |
| `dequeue_batch(limit)` | 按实现自身的出队序返回至多 `limit` 个任务（默认 priority 按优先级，fifo 按入队序），不足时返回实际数量 |
| `dequeue_batch_for_pool(pool, limit)` | 只从指定执行池 lane 出队；默认实现返回错误（仅内置多池队列支持） |
| `remove_workflow_tasks(workflow_id)` | 撤销该工作流尚未出队的任务，返回移除数量；纯队列操作，不发终态事件 |
| `close` | 进入 drain 模式 |

契约里**没有阻塞式出队**。空队列等待由「批量出队返回空集合 + 唤醒信号」表达，
调用方在 `Notify` 上等待、被唤醒后重新出队。这样「等任务」与「关闭」两种语义不必
在同一把锁里互相纠缠，也不需要在队列内部维护等待者列表。

`remove_workflow_tasks` 服务于让位：failover 收到对端 claim 后必须同时撤销本地排队任务，
否则已入队的任务仍会被派发，副作用在新旧两个主上各发生一次。已出队（`inflight`/执行中）
的部分撤不掉，由派发前的租约所有权校验（`FailoverManager::dispatch_permitted`）拦截。

## 消费模型

Worker 主循环不 sleep 轮询：入队侧在 `enqueue` 后 `notify_one()`，Worker 在同一个
`Notify` 上等待，被唤醒后重新 `dequeue_batch`。`Notify` 在无等待者时保留一个许可，
因此「入队发生在 Worker 进入等待之前」不会丢唤醒。

多池模式（池数量 > 1）改按池出队：Worker 只对有本地空闲票据的池调用
`dequeue_batch_for_pool`；所有池都满载时同时等待「票据释放 / 入队 / 取消 / 租约
tick」信号。满载池的任务留在自己的 lane，不阻塞其他池。

## 关闭语义

`close()` 后调度器进入 drain 模式：

1. **新入队被拒**：`enqueue` 返回 `Err(ActantError::InvalidState("scheduler is closed ..."))`；
   `enqueue_batch` 返回 `EnqueueFailure`，其 `error` 为同一 `InvalidState`，`unconsumed`
   为整批任务（没有任务入队）。
2. **等待中的消费者被唤醒**：`close` 调用 `notify_waiters()`，正在等待的 Worker 立刻回到出队循环。
3. **已排队任务保留**：`close` 不清空队列，已入队任务仍可通过 `try_dequeue` / `dequeue_batch` 取出。
4. **幂等**：重复调用安全无副作用。

## 实现

队列是进程内的 `TaskQueue`（`Arc` 共享），四种形态：

| 形态 | 说明 |
| --- | --- |
| `TaskQueue::fifo_with_notify(notify)` | 入队序出队 |
| `TaskQueue::priority_with_notify(notify)` | 按 `task.priority` 降序，组内按入队序 |
| `TaskQueue::external(impl, notify)` | 注入缝：队列操作转发给外部 `Scheduler` 实现 |
| `TaskQueue::pooled(layout, kind, notify)` | 按执行池分 lane，每条 lane 是 FIFO 或 Priority |

`pooled` 在 `enqueue_batch` 阶段先整批解析池路由：任一任务路由声明非法
（如同时命中多个池）时整批未入队，`unconsumed` 覆盖全批；单 lane 容量不足
只拒绝该 lane 的任务，已写入其他 lane 的部分不会出现在 `unconsumed` 里。
每条 lane 各自适用 `DEFAULT_MAX_QUEUED_TASKS` 软上限。

**队列不经过 Actor 消息协议。** 这是刻意的：`TaskDefinition` 内嵌任务载荷，
经消息回传会撞上 `decode_postcard` 的 4MiB 上限，超限任务在出队响应解码时被静默丢弃。
直连共享队列没有这条限制，出队语义只有一套。

`external` 形态仍持有 `Notify`：外部实现只负责队列，唤醒语义由包装层补齐——否则
入队成功但 Consumer 永远不会被唤醒，吞吐会退化到主循环的租约检查频率。

## 扩展点

`Scheduler` 是 Rust 核心的公共扩展点：外部实现只需满足 `Send + Sync`，可替换为公平调度、
加权轮询、截止时间优先等策略；实现须保证 `close()` 后拒绝新任务并唤醒等待中的消费者
（包装层会代发 `notify_waiters()`，但队列内的等待者需实现方自行处理）。

它位于 Rust 热路径：只能在构造期经 `RuntimeBuilder::with_scheduler` 注入，运行期没有
setter、不可替换。多执行池（`worker_pools` 长度 > 1）与注入 scheduler 互斥：
单实例无法复制成多条独立 lane，`RuntimeBuilder::build` 在启动期报 `ConfigError`。
装配入口见 [框架契约](framework-contract.md)。
