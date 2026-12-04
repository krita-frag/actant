# 任务

## 定义任务

```python
from actant import task

@task(
    retries=3,
    retry_delay_ms=100,
    timeout_ms=5000,
    where=lambda n: n.gpu in ("a100", "h100") and not n.maintenance,
    needs={"gpu": 1},
)
def train(path: str) -> dict:
    ...
```

| 参数 | 说明 |
| --- | --- |
| `retries` | 失败后的最大重试次数 |
| `retry_delay_ms` | 重试基础间隔 |
| `timeout_ms` | 任务级硬超时；`0` 表示落到 `default_task_timeout_ms` |
| `where` | 放置硬条件：节点标签 / 属性匹配后才允许放置 |
| `needs` | 命名资源申请，执行节点按 `node_quotas` 原子扣减 |
| `placement_wait_ms` | 放置等待上限（毫秒）；`0` 表示不设上限 |
| `pool` | 本地执行池（`Pool` 或池名）；池名同时是节点配额键 |

## 放置（where / needs / pool / placement_wait_ms）

`where` 决定哪些节点可以跑，`needs` 声明要占用哪些命名资源，`pool` 选择
本地执行池，`placement_wait_ms` 限制等待多久。四者随任务定义下发；路由过滤
与执行准入使用同一份编译结果。

```python
@task(where=lambda n: n.gpu in ("a100", "h100") and n.zone.startswith("us-"),
      needs={"gpu": 1}, placement_wait_ms=60_000)
def train(path: str): ...

train.submit(path)                            # 任务默认
train.submit(path, where={"gpu": "h100"})     # 调用点覆盖（整值替换）
```

### 声明与级联

- 入口：`@task(...)`、`submit` / `map`、`@flow(...)`；异步 flow 的
  `ctx.submit` 同样接受 `where` / `needs` / `pool`。
- 级联：调用点 > `@task` > `@flow`，**整值替换**；只有 `None` 才继承。
  `where={}` / `needs={}` 表示「无条件 / 无申请」，用来取消继承。
- Python 关键字 `placement_wait_ms` 落到 Rust 的 `Placement.wait_timeout_ms`。
- `pool=` 解析为 `claim[池名] = 1`：池由节点用 `worker_pools` 声明，未声明
  `pool=` 的任务路由到 `default` 池。池的容量即该池的配额容量。

### where：节点条件

- 读取：节点标签、剩余配额与内置属性，完整读法与来源见下方「数据来源」；
  缺失标签取 `""`、缺失配额取 `0`；可引用模块级 `str` / `int` / `bool` 常量。
- 运算：`==` `!=` `<` `<=` `>` `>=`、`in` / `not in`、`and` / `or` / `not`、
  `startswith` / `endswith`（按字面量前缀/后缀）；中段通配用
  `["glob", ["label", "zone"], "us-*-a"]`（`*` 任意串、`?` 单字符，无字符类）。
- 真值：文本非空、数值非零（`not n.maintenance` 合法）。
- 标签一律是字符串：**序比较在装饰期拒绝**（`"10" < "4"` 会误导）；数值条件
  用 `n.resources` / `n.slots` / `n.max_slots`。
- 表达式在装饰期编译为数据；非法写法即报错并带位置（如
  `[at where.and[1].label]`）。`actant.ext.explain` / `Task.where_expr` 可查看产物。

<a id="placement-sources"></a>
### 数据来源

| `where` 读法 | 含义 | 数据来源 | 设置入口 |
| --- | --- | --- | --- |
| `n.<标签>` / `n.labels["k"]` | 节点标签 | 节点心跳广播 | `_ActantConfig(node_labels={...})` 或 `Runtime.update_node_state(labels={...})` |
| `n.resources["k"]` | 命名配额**剩余量** | `node_quotas` 扣减后的剩余 | `node_quotas={...}` 或 `update_node_state(quotas={...})` |
| `n.id` | 节点身份 | `Runtime(name=...)` 指定；否则由 `data_dir` 生成并持久化 | 启动时确定，运行期不可变 |
| `n.os` / `n.arch` | 运行平台 | 编译目标平台（`std::env::consts`） | 不可配置 |
| `n.role` | 拓扑角色 | `config.role` | `_ActantConfig(role="worker")` / `runtime_config().role(...)` |
| `n.draining` | 是否排空 | 本节点运行状态 | `Runtime.update_node_state(draining=True)` |
| `n.slots` | 当前可用槽位 | 并发容量 − 在途任务 | `max_concurrent_tasks` / `set_max_concurrent_tasks()` |
| `n.max_slots` | 并发容量 | `max_concurrent_tasks` | 同上 |

`needs` 的键必须在目标节点的 `node_quotas` 中声明；未声明显示
`key not declared on node`，与已用尽的 `N available` 区分。

### needs 与等待

- `needs` 是执行节点的硬条件：`键 -> 正整数`（至多 8 键），all-or-nothing 扣减；
  不足时延后，归还时唤醒。`pool=` 另在 claim 中注入一个池名键，属于执行池
  选择，不计入 `needs` 的 8 键上限。
- 容量等待用 `needs`；`where` 里的 `n.resources` 是硬条件，用 `target=` 固定
  节点时不满足即失败，不会进入等待。
- 未给 `placement_wait_ms` 时继承 Worker 全局 `starvation_timeout_ms`（默认 30s）；
  `0` 表示不设上限（不是「未给出」）。

### 诊断

- `Runtime.deferred_tasks()`：在等任务（`{task_id, reason, waited_ms}`，最久在前，
  原因含候选级明细）；`why_pending(task_id)` 单查。
- 工作流节点因上游未完成而未派发时，用 `pending_nodes(workflow_id)`。
- `where` / `needs` / `pool` / `placement_wait_ms` / `target` / `target_endpoint` /
  `idempotency_key` 是保留关键字。
- 多组静态配置用 `task.with_(where=..., needs=..., pool=..., placement_wait_ms=...)`。

### 硬条件与软偏好

`where` 只做硬条件判定（满足 / 不满足）。需要「同等合格时优先某节点」（负载、
区域亲和）时，用 `Runtime(route_policy=...)` 在合法候选中选优：

```python
from actant.ext import bind_placement_policy

rt = Runtime(route_policy=bind_placement_policy(prefer_least_loaded))
```

路由策略只影响偏好，不能绕过 `where` / `needs`。

## 提交与等待

```python
handle = train.submit("data.bin")                     # 异步提交
value = handle.result()                               # 阻塞等待
train.submit("data.bin", target="node-b")             # 指定执行节点
```

直接调用 `train(...)` 是同步执行，不经过执行池；`submit()` 返回 `Future`。

`Future` 的方法：

- `result()` / `exception()`
- `wait()` / `state` / `done()` / `run_state()`
- `cancel()`：提交取消请求
- `ref()`：大结果的内容寻址引用

`gather(*futures)` 用于并行等待一组任务：同步上下文直接返回结果，async 上下文
返回协程供 `await`。

### 等待与回调

同一 `Future` 的所有消费者共享一个完成信号：`result()` / `wait()` 一次阻塞等待，不轮询。`add_done_callback` 在句柄的锁内完成注册，完成时统一遍历一次。`gather(*futures)` 把 N 个句柄的完成信号汇聚到单个共享事件，只等待一次，避免 N 次 `wait_for` 累加延迟。

### 大结果与 Ref

结果单字段两态：小结果直接缓存对象，`result()` 直接返回；结果帧超过 `REF_INLINE_THRESHOLD` 时只保留 `Ref`，`result()` 经 ValueStore 透明拉取并反序列化。`ref()` 暴露该句柄，便于跨节点传递大结果。

## 执行位置

`submit()` 默认进入本节点的 `default` 执行池（`pool=` 可选中其他池），由该池的 `ProcessTaskDispatcher` 在 worker 子进程 `actant._internal.tasks.worker` 中执行，实现进程级隔离；每个池的并发上限是其 worker 容量，节点总并发上限 `max_concurrent_tasks` 在启动时由核心归一化为各池容量之和。需要强制远端执行时用 `submit(..., target=node_id, target_endpoint=...)`。进程模型与 IPC 细节见 [Worker 运行模型](../architecture/worker-model.md)。

## 依赖解析

把 `Future` 作为下游 `submit()` 的参数即可建立依赖；`list` / `tuple` / `dict` 会递归解析。提交方父进程会把依赖结果内联进 payload，worker 不感知网络。

## 失败传播

任务异常序列化进结果字节：`result()` 在提交方重新抛出同一异常（跨节点安全），`exception()` 只取异常对象。异常对象本身不可携带 traceback（它不能跨进程序列化），因此 worker 在失败终态把本地调用栈附进异常：消息末尾多出 `--- worker traceback ---` 段，`OSError` 这类多参数异常改走 `__notes__`（不改写 `args`，`errno` / `strerror` 保持原义）。失败记录（`get_task_result`）、`TaskLifecycle` 的 `error` 与工作流状态里的 `error` 都带同一段栈。任务被取消时抛 `TaskCancelledError`。

## 超时与取消

任务级超时是**硬超时**：Rust 在超时后立即终止对应 worker 子进程并释放槽位，无需业务代码配合。

若希望在强杀前优雅收尾，可在任务内使用协作式检查点：

```python
from actant.tasks import get_task_context
from actant.exceptions import TaskCancelledError

@task(timeout_ms=5000)
def long_pipeline(items: list) -> list:
    ctx = get_task_context()
    out = []
    for i, x in enumerate(items):
        if ctx is not None and ctx.is_cancelled():
            raise TaskCancelledError(f"cancelled at item {i}")
        out.append(expensive_step(x))
    return out
```

`Runtime.cancel_task(task_id)` 与 `Future.cancel()` 可取消已提交任务。取消是
协作式的；进程强杀始终兜底。两个入口走同一份取消协议（协作上下文 → 预取消标记 →
本地 `cancel_flag` → P2P 广播 → 同 workflow 级联），因此按 id 取消 flow 任务同样
会把取消广播到真正执行它的远端节点，而不只是置本地标记。

取消是**请求**而不是结论：任务可能抢在检查点之前跑完。因此

- `cancel_task()` 返回 `True` 只表示请求已提交；
- 句柄的终态由真实结局决定——任务若最终跑完，`result()` 正常返回，句柄为
  `completed`；只有真正以取消收尾时才抛 `TaskCancelledError`；
- `TaskLifecycle(kind="cancelled")` 只在句柄进入取消终态时发布一次，不会出现
  `cancelled` 之后再跟一条 `completed`。

## 提交幂等

```python
a = add.submit(1, 2, idempotency_key="order-42")
b = add.submit(1, 2, idempotency_key="order-42")  # 返回同一个 Future
```

同一 Runtime 内同键只入队一次。键随 `data_dir` 持久化；重启后同键再提交抛 `AlreadyExistsError`（消息含首次 `task_id`），不会二次执行。用 `Runtime.forget("idempotency_key", key)` 清除登记。

## 批量提交

```python
add.map([1, 3], [2, 4])            # 拉链组参：add(1, 2) / add(3, 4)
square.map([1, 2, 3])              # 每项一个位置参数：square(1) … square(3)

submission = square.map([1, 2, 3])
submission.submission_id           # 系统自动生成，只读
list(submission)                   # [1, 4, 9]，迭代即结果
submission.result()                # 一次取回全部结果
submission.progress()              # SubmissionProgress
submission.cancel()                # 整组取消，返回请求被接受的句柄数
```

`map(*iterables)` 对应内置 `map(fn, *iterables)`：第 i 个任务收到各可迭代对象的
第 i 个元素作为位置参数，长度按最短截断。批量只走这一条入口：单次 Rust 调用、
两阶段提交；`where` / `needs` / `target` / `target_endpoint` 整次提交统一。
提交标识由系统生成（`submission.submission_id`，只读），无需也无法由调用方指定。
同一进程内的监控线程可按 id 查询：`rt.submission_progress(submission.submission_id)`。
逐项关键字参数用 `submit` 循环（或把调用包成无参任务）。

`iterables` 中的 `Future` 会逐个阻塞解析；需要并行解析上游时，先用 `gather`
等齐再传入。flow 内批量节点由 orchestrator 派发，`target` 不适用，也不注册
提交进度（`submission.progress()` 返回 `None`）。

返回的 `Submission` 迭代 / 索引直接产出结果；需要句柄（查状态、构建依赖）时用
`submission.futures`。`submission.result()` 一次取回全部结果，async 中可
`await submission` 或 `async for value in submission`。`submission.cancel()` 整组取消
（每个成员走单任务取消的同一条路径，含 P2P 广播与级联；重复取消幂等），
支持与单任务一致的 `propagate` / `force_after`。

进度是内存态快照，不落盘；终态由 Python 结果泵上报。空输入不进入核心注册表
（本地返回 ``total=0, finished=True`` 的零值快照），不会留下永远未完结的条目。
成员索引随各项终态结算逐项移除；提交计数条目在终态后仍保留最后一次快照（供
轮询方读到 finished），条目只含提交 id 与四个计数。

## 逐任务日志

```python
rt.on_task_log(callback, task_id="t-123")  # 省略 task_id 接收全部任务日志
```

日志通道是 tap 语义，满即丢，不承载正确性语义。

## 生命周期事件批处理

每个任务的**每次 attempt** 产生一条 `started`；最终 attempt 再产生一条终态事件（`completed` / `failed` / `cancelled`，取决于句柄最终状态），被重试取代的中间 attempt 以 `retried` 表示、不再补发 `failed`。事件批处理器不是 `Runtime.start()` 时创建的：首个事件到达时才惰性创建，`stop()` 时关闭，无消费者时不创建。事件先累积到 buffer，按 **25ms 窗口或 100 条阈值** flush（先到者触发）。批大小取决于事件速率——高吞吐时趋近 100 条/批，低频时一次 flush 可能只有一两条；窗口本身也是事件延迟的上界。没有 `TaskLifecycle` 消费者时直接跳过；单条 emit 失败按 `log` 策略隔离，不阻塞同批其他事件。用户无需手动开启或关闭。

## 下一步

- [工作流](flows.md)：等待点、信号、恢复。
- [部署与发现](deployment.md)：标签、配额与节点配置。
