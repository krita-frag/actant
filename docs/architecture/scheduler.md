# 调度器

## 契约

`Scheduler` 定义 Worker 与调度策略之间的最小契约：入队、出队、批量出队、按工作流撤销、关闭。

| 方法 | 语义 |
| --- | --- |
| `enqueue` / `enqueue_batch` | 入队；调度器已关闭时返回 `Err` |
| `try_dequeue` | 非阻塞，立即返回任务或 `None` |
| `dequeue_batch(limit)` | 按实现自身的出队序返回至多 `limit` 个任务（默认 priority 按优先级，fifo 按入队序），不足时返回实际数量 |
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

## 关闭语义

`close()` 后调度器进入 drain 模式：

1. **新入队被拒**：`enqueue` / `enqueue_batch` 返回 `Err(ActantError::InvalidState("scheduler is closed ..."))`。
2. **等待中的消费者被唤醒**：`close` 调用 `notify_waiters()`，正在等待的 Worker 立刻回到出队循环。
3. **已排队任务保留**：`close` 不清空队列，已入队任务仍可通过 `try_dequeue` / `dequeue_batch` 取出。
4. **幂等**：重复调用安全无副作用。

## 实现

队列是进程内的 `TaskQueue`（`Arc` 共享），三种形态：

| 形态 | 说明 |
| --- | --- |
| `TaskQueue::fifo_with_notify(n)` | 入队序出队 |
| `TaskQueue::priority_with_notify(n)` | 按 `task.priority` 降序，组内按入队序 |
| `TaskQueue::external(impl, n)` | 注入缝：队列操作转发给外部 `Scheduler` 实现 |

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
setter、不可替换。装配入口见 [框架契约](framework-contract.md)。
