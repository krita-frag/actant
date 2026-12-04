# 工作流

## 定义与生命周期

```python
from actant import flow, task

@flow
def pipeline(a: int, b: int) -> int:
    x = add.submit(a, b)
    return double.submit(x).result()
```

`@flow` 广播 `WorkflowLifecycle` 事件：`submitted` → `started` → `completed` / `failed` / `cancelled`。

工作流**惰性创建**：函数体第一次 `Task.submit` 或进入等待点时建槽。`submitted` / `started` 在真正建槽后广播，因此事件里的 `workflow_id` 立即可用。`started` 表示“工作流槽已创建”，不表示函数体已经开始执行；分离式 `start_flow` 会在提交时发出这两个事件，函数体随后由 `host_flows` 执行。若函数体从未创建工作流，只广播终态事件。

## 等待点

```python
from actant.workflow import sleep_until, wait_signal, suspend

sleep_until(deadline_ms)          # 定时
payload = wait_signal("approval") # 等待外部信号，返回递交的 bytes
suspend()                         # 等待操作员恢复
```

外部递交：

```python
rt.signal_wait_point(workflow_id, "approval", payload=b"ok")
rt.resume_suspended(workflow_id)
```

信号是**闭锁**：同一 `name` 重复 `await` 返回首次递交的 payload，重复递交不覆盖。信号可以先于等待点抵达（注册时命中缓冲即返回）。等待点、信号缓冲与 payload 随 `orch:wait:` / `orch:sigbuf:` 跨重启存活。

## 确定性上下文

flow 体内的 wall-clock、随机数与 UUID 必须经 `flow_ctx` 获取，否则重放会产生不同的提交序列：

```python
from actant.workflow import flow_ctx

now = flow_ctx.now_ms()
token = flow_ctx.uuid()
n = flow_ctx.random()
```

首次调用生成值并写入工作流历史；重放按 `ctx-{n}` 序号返回记录值。同序号调用不同种类的方法抛 `FlowReplayError`。上游结果已内联进下游 payload，因此要求任务函数本身也是确定性的。

## 代码演进

```python
from actant import flow

@flow(version=2)
def pipeline(a: int, b: int) -> int:
    ...  # 函数体可随版本演进；版本号随工作流持久化
```

flow 定义版本随工作流持久化。重放时历史版本更高（代码回滚）抛 `FlowReplayError`；更低（代码升级）允许续跑。

`patched(change_id, enabled=True)` 首次执行把分支决策写入历史，之后重放返回记录值而忽略候选默认值：

```python
from actant.workflow import patched

if patched("new-routing"):
    ...
else:
    ...
```

同一 `change_id` 在单次执行内传入矛盾默认值抛 `FlowReplayError`。

## 长生命周期与 continue_as_new

`actant.workflow.continue_as_new(*args, **kwargs)` 封口当前代，并以新工作流 id 从头执行同一函数体。DAG、执行表与历史随之重置；新旧代 id 映射与入参先落盘，崩溃后可由 `host_flows` 恢复。

## 提交与执行分离

`start_flow(name, *args, **kwargs)` 只把工作流外壳与 invocation（flow 名、版本、`cloudpickle` 入参）写入 journal 就返回 `FlowHandle`，**不在调用方执行函数体**。任何持有相同 `data_dir` 且导入了相同 flow 定义的进程调用 `host_flows()` 即可重放并完成它：

```python
from actant import Runtime, host_flows

@flow(name="pipeline")
def pipeline(a, b): ...

with Runtime() as rt:
    # 提交方：只把 invocation 落盘，不执行函数体，提交进程可立即退出
    handle = pipeline.start(1, 2, runtime=rt)

    # 执行方：通常是持有相同 data_dir 的另一个进程，扫描一轮并重放
    driven = host_flows(once=True, runtime=rt)
```

`flow.start(*args, **kwargs)` 等价于 `start_flow("pipeline", *args, **kwargs)`，但直接挂在 `@flow` 返回的函数对象上——调用方不需要写字符串 flow 名，重命名 flow 时调用点随之更新（字符串形式不会报错）。当前进程未导入定义、只能凭名字提交时仍用 `start_flow` 并显式给 `version`。

定义默认登记在进程级 `FLOW_REGISTRY`。多租户 / 插件宿主可显式隔离作用域：`@flow(..., registry=my_registry)` 登记、`Runtime(definition_provider=my_registry)` 查询，`start_flow(..., provider=...)` / `host_flows(provider=...)` 可逐次覆盖；`ServiceServer` 默认跟随目标 Runtime 的 `definition_provider`。没有自动发现，作用域必须显式传入。

需要结果时调用 `handle.result(timeout_ms=60_000)`；在另一个进程里可凭 `workflow_id` 直接构造 `FlowHandle` 或调用 `Runtime.get_workflow_result`。

`host_flows(once=False)` 持续轮询新工作流，构成常驻 host 服务；`actant worker --host-flows` 就是这样启动的。定义与入参都来自 journal，因此提交方与执行方不需要共享进程内存。

`@flow` 函数的直接调用是“提交 + 本进程立即驱动”的嵌入式语法糖；跨进程解耦请用 `start_flow` / `flow.start`。

## 崩溃恢复

`Runtime.host_flows(once=True, timeout_ms=...)` 重放本 `data_dir` 中尚未完成、且带 invocation 的工作流——已完成节点不重跑，缺口节点补提交，等待点与信号原样恢复。缺失 flow 定义或 invocation 的工作流会被跳过并记录 warning。`start()` 不做隐式重放：重放会执行用户 flow 代码并重新派发任务，必须由调用方显式调用 `host_flows`，或用 `actant worker --host-flows` 启动常驻 host。

## 超时

`@flow(timeout_ms=...)` 是工作流级 deadline，由 Orchestrator 超时 watcher 轮询执行。到期后工作流标为 `Failed`，并取消本节点与远端在途任务。调用方抛 `ActantTimeoutError`。

注意：

- 超时是**唤醒后抛出**，不是立即返回：函数体在 deadline 之后才被唤醒，返回时刻在 `deadline + state_poll_interval_ms`（默认 500ms）量级。
- 函数体本身不可抢占；若函数体已返回而 deadline 已过，调用方仍抛 `ActantTimeoutError`。
- 被挂起点或任务等待包住的纯 CPU 段不会被中断（Python 无法中断线程），长循环应拆成 `Task.submit`。
- 不含任何 `Task.submit` 的 flow 不创建编排外壳，deadline 无宿主、不生效。

## 返回值与终态

flow 函数体的返回值**不回灌 DAG**：工作流终态由「封口 + 全部任务终态」共同触发——
函数体返回（或 continue-as-new）时对本代节点集封口（`seal_workflow`），封口后 orchestrator
才允许终态判定；函数体仍在等待点挂起（如 `wait_signal`）时节点集未封口，即使已提交任务
全部终态，工作流也保持未终态。全量整图提交路径（非 flow）提交即封口。返回值单独写入本节点 Store 的 `__actant__:flow-result:{workflow_id}`，可经 `Runtime.get_workflow_result` 跨重启查询。

## 声明式 DAG（不写 flow 体）

不想让 flow 体充当程序计数器时，可以一次声明整张图：

```python
from actant.workflow import DagNodeSpec

rt.submit_dag(
    "etl-1",
    [
        DagNodeSpec(fetch_a, (), task_id="a"),
        DagNodeSpec(fetch_b, (), task_id="b"),
        DagNodeSpec(merge, (7,), task_id="c", deps=("a", "b")),
    ],
    failure_strategy="continue",
)
```

与 flow 的区别：整图一次写入（journal 只有一个批次）、提交即封口并置 Running，
节点没有 Python 句柄——结果经 `get_workflow_state()` 的 `tasks[*].result` 读取。

默认语义是 `all_of`：每个节点都要等到**全部**前驱成功。声明式图可以换语义，
选择随 DAG 落盘并跨节点传输（故障转移后按同一套规则继续跑）：

```python
rt.submit_dag(
    "race-1",
    [DagNodeSpec(primary, (), task_id="a"),
     DagNodeSpec(replica, (), task_id="b"),
     DagNodeSpec(report, (), task_id="join", deps=("a", "b"))],
    semantics="any_of",          # 任一前驱成功即派发（OR 合流 / 竞速）
    failure_strategy="continue",  # fail_fast 会在第一个分支失败时直接终结
)
```

| 取值 | 合流就绪 | 分支失败时 | 工作流收尾 |
|---|---|---|---|
| `all_of`（默认） | 全部前驱成功 | 剪掉整条下游锥 | 任一失败即 `Failed` |
| `any_of` | 任一前驱成功 | 只剪「再也凑不齐」的后继 | 有成功节点即 `Completed` |
| `quorum:<k>` | k 个前驱成功 | 同上，按配额判断 | 有节点被取消（被剪或显式取消）即 `Failed` |
| `named:<name>` | 宿主实现 | 宿主实现 | 宿主实现 |

`named:` 指向 Rust 侧 `RuntimeBuilder::with_graph_semantics(name, impl)` 注册的实现；
未注册的名字在提交期报 `ConfigError`，不会静默回落。

### 数据依赖：`DependsOn`

`deps` 只表达**顺序**。要把上游的**结果**当参数用，在参数里写 `DependsOn`：

```python
from actant.workflow import DagNodeSpec, DependsOn

rt.submit_dag(
    "etl-2",
    [
        DagNodeSpec(fetch_a, (url_a,), task_id="a"),
        DagNodeSpec(fetch_b, (url_b,), task_id="b"),
        DagNodeSpec(merge, (DependsOn("a"), DependsOn("b"), 7), task_id="c"),
    ],
)
```

提交时上游还没跑也没关系：载荷里只留一个下标，内核在**派发前**把前驱结果
搬进帧前缀（`[0x03][n][len,data]…`），worker 执行前按同一下标还原。

- `DependsOn` **自动补一条 DAG 边**（数据依赖蕴含顺序依赖），不必在 `deps`
  里重复声明；引用不存在的节点或自身在提交期报错。
- Rust 侧手工构造 `DagNode.inputs` 时必须自己加边：`submit_dag` 在提交期校验
  「每条输入都是该节点的前驱」，否则整图会在派发期才因结果缺失而失败。
- 结果随载荷内联，受派发帧上限（4 MiB）约束。大值请让上游返回 `Ref` 句柄
  （几十字节），而不是整个对象。
- list / dict 里的 `DependsOn` 同样生效；dict 的 **key** 不参与替换。

两条边界必须记住：

- **`task_id` 受存储键长预算约束**：结果分槽键含完整 task_id，超预算的 id
  在入图边界即报 `Workflow` 错误（正常标识不会触及；错误消息带具体上限）。
- **整图受 actor 报文上限约束（4 MiB）**：超限在提交期报 `ConfigError`，
  大图请拆成多个工作流。节点载荷本身可到 256 MiB，但那是单节点帧上限。
- **`inputs` 必须同时是 DAG 前驱**：`DependsOn` 会自动补边；手写 `_DagNode`
  时若只设 `inputs` 不建边，派发期会以 `InvalidState` 报错（取不到结果）。

## 提交与重放

函数体内每次 `task.submit()` 经 Runtime 内部增量接口 `_add_workflow_node` 把节点**先持久化、再派发**，之后才由 Orchestrator 走既有调度路径——ready 条件、fail-fast、重试、fencing、恢复全部真实生效。

重放时第 n 次 `submit` 查工作流历史：节点已完成 → 返回记录结果（不重跑）；进行中 → 返回绑定句柄；不存在 → 新提交。节点标识由 `(任务名, 序号, workflow_id)` 确定性生成，跨重放稳定。

## 重试归属

flow 节点的唯一重试执行者是 Orchestrator（节点 `RetryPolicy`，由 `@task(retries=...)` 映射）。派发给 worker 的 payload 头部 `retries` 置 0，worker 层不再重试。独立 `@task` 直调（不在 flow 内）仍保留 worker 层重试。flow 级不做整体重试——重放模型下函数体的重试由续跑机制承载。

## 在 async 代码中调用同步 flow

同步 `@flow` 在已有运行中 event loop 的线程上**直接抛** `BlockingInEventLoopError`：
同步等待会冻结该 loop，而把协程挪到其他线程又无法保证与调用方 loop 的交互安全。
async 上下文应改用 async flow（`async def` + `await ctx.submit(...)`）；确需运行同步
flow 时，把它交给独立线程执行（例如 `asyncio.to_thread(...)`）。

async flow 的放置级联与同步路径共用同一入口：`ctx.submit(task, ...,
where=..., needs=..., pool=...)` 的参数语义与 `Task.submit` 同名参数一致
（调用点 > `@task` 默认 > `@flow` 默认，整值替换），解析在 `_flow_submit`
内统一完成。
批量提交用 `await task.map(...)`：`Submission` 在 async 上下文中整体等待并按序返回结果。

## 挂起与恢复

`suspend()` 追加一个挂起条件等待点并 park，等待 `Runtime.resume_suspended(workflow_id)`。它与 `wait_signal` 的区别在语义来源：signal 等具名业务事件，suspend 等操作员动作，因此 `resume` 只唤醒挂起点，不会冒名顶替业务信号。

工作流进入终态时，Orchestrator 释放该工作流的全部 park 等待者；被唤醒的函数体抛出与终态相符的异常（`actant.exceptions.WorkflowCancelledError` / `WorkflowFailedError` / `ActantTimeoutError`）。

## 等待点的持久化窗口

等待点、信号缓冲与 payload 随 `orch:wait:` / `orch:sigbuf:` 跨重启存活。跨重启恢复 = **快照 + 其后事件重放**：先加载快照，再按 `orch:eventseq:` 水位重放增量，因此已注册等待点与水位之后的信号都不会丢。

“信号先于等待点抵达”在运行期（内存缓冲）与重放期（`apply_replayed_event` 入缓冲）都成立。唯一会丢的窗口是“缓冲写入后、尚未落盘就崩溃”。详见[恢复语义](../architecture/recovery.md)。

## 步骤记忆契约

flow 节点结果按 `{任务名}-{提交序号}-{workflow_id}` 记录。重放到同一序号时命中记录结果、不再派发执行；节点定义指纹（payload/依赖/超时/优先级/重试）不一致抛 `FlowReplayError`。重试是执行期语义，每次尝试都真实执行，与重放命中互不影响。

## 下一步

- [任务](tasks.md)
- [排障](../operations/troubleshooting.md)：超时、取消、重启恢复。
