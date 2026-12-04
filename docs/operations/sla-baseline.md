# Actant SLA 行为基线（单机）

> **定位声明**：本文档记录的是**单机**（单节点 + 本地 worker 进程池）混沌/压力场景下
> 观测到的行为基线。**多机（≥3 节点 P2P）数据待补**；单机数字受本机负载与硬件差异影响，
> 仅作为后续回归对比的参考点，不构成对外承诺。
>
> 契约以 `tests/python/e2e/test_chaos_baseline.py`
> 与 `tests/python/e2e/test_multi_node_reliability.py` 中的可执行断言为准（§3.5 取消场景的
> 断言位于 `tests/python/unit/test_task.py::TestCancellation`）——本文档的观测值
> 是这些断言运行时打印的 sideline 数据，**不设 CI 阈值门禁**（CI 机器噪声大，待基线稳定后
> 由维护者决定是否加回归阈值）。

## 1. 环境与配置

| 项 | 值 |
|----|-----|
| 平台 | macOS 14.7.8（Darwin 23.6.0），arm64（Apple Silicon） |
| Python | CPython 3.11.14 |
| CPU | 10 核 |
| 执行后端 | 进程池（worker 子进程，`python -m actant._internal.tasks.worker`；无线程后端） |
| 版本 | 当前工作树（版本号以 `Cargo.toml` 为准） |
| 发现模式 | `ACTANT_DISCOVERY=none`（测试离线约定，无 DNS/relay 干扰） |

## 2. 方法学

- **场景即测试**：每个场景是 `test_chaos_baseline.py` 中一个独立用例，断言只覆盖 SLA 契约
  （正确性、零丢失、最终收敛），吞吐/内存/恢复时间以 `print("[chaos-baseline] ...")` 输出，
  人工抄录进本文档（`pytest -s` 可复现）。
- **计时**：`time.monotonic()` 包裹「提交 → `gather` 全部收敛」整段；吞吐 = 任务数 / 该段时长，
  含序列化、IPC、调度与结果回传全链路开销。
- **内存**：父进程峰值 RSS，`resource.getrusage(RUSAGE_SELF).ru_maxrss`（macOS 单位字节）。
- **每次用例总时长 ≤ 60s**；轮询断言 + 总超时，无固定 sleep。
- 同场景重复运行 2 次以上取区间；样本量小，仅用于量级对比。
- **机器状态**：观测须在**空闲机器**上采集——并发的构建/测试会显著拉长收敛时长。
- **计时分辨率**：elapsed 以秒为单位打印两位小数，亚 0.05s 场景（大 fan-out）
  已接近分辨率上限，由 elapsed 导出的 ops 相对误差可达 ±30% 以上，不得当作
  吞吐波动的证据。

## 3. 场景契约与观测值

### 3.1 打满队列（背压零丢失）

- **SLA 契约**：提交量远超 `max_concurrent_tasks` 的任务全部最终完成——超额提交只增加延迟
  （信号量背压排队），不产生丢失、失败或结果错位。
- **配置**：`max_concurrent_tasks=2`，提交 100 个 noop 任务（50x 超额），`gather(timeout=55s)`。
- **断言**：100/100 返回且值全部正确。
- **观测**（2 次）：

| 运行 | 收敛时长 | 吞吐 |
|------|---------|------|
| 1–2 | 0.04s | ~2454 / ~2410 ops/s |

### 3.2 大 fan-out / fan-in

- **SLA 契约**：单节点一次性提交 200 个任务，全部正确聚合（fan-out/fan-in 无丢失）。
- **配置**：默认并发度（`max_concurrent_tasks = CPU 核数 = 10`），200 个 noop 任务，
  `gather(timeout=55s)`。
- **断言**：200/200 返回且值全部正确。吞吐与内存为 sideline 观测值，不参与断言。
- **观测**（2 次）：

| 运行 | 收敛时长 | 吞吐 | 父进程峰值 RSS | 本次增量 |
|------|---------|------|---------------|---------|
| 1–2 | 0.06 / 0.07s | ~3139 / ~2935 ops/s | 89.9 / 90.6 MiB | +2.9 / +3.2 MiB |

> 数字仅作同环境回归参考，不可跨版本或跨机器直接对比。亚 0.05s 的 elapsed
> 已接近计时分辨率（见 §2），此时由 elapsed 导出的 ops 不宜作为吞吐波动证据；
> 需要精确吞吐时应提高任务数使 elapsed 远离分辨率。

（每次用例独立 Runtime，RSS 峰值为进程生命周期累计值；「本次增量」为该用例前后的差，
即 200 任务 fan-out 的边际内存占用在 MiB 量级。）

### 3.3 慢消费者

- **SLA 契约**：慢任务占满 worker 后，后续任务排队不丢；慢任务结束后排队批次全部收敛。
- **配置**：`max_concurrent_tasks=2`；先提交 2 个 1.5s 慢任务占满 worker，再提交 20 个
  快速任务排队。
- **断言**：慢任务与排队任务的 22/22 结果全部正确。
- **观测**（2 次）：总收敛时长均 1.54s。排队 20 个任务的边际等待 ≈ 0.05s，
  即排队成本主要为等待慢任务释放槽位（1 个排队批次深度 ≈ 慢任务时长），调度本身无显著开销。

### 3.4 worker 崩溃恢复

- **SLA 契约**：
  1. worker 子进程崩溃属基础设施级失败，任务清空 `target_node` 重新入队重路由
     （上限 `crash_failover_max_attempts=3`，超限降级为终态失败）；
  2. 崩溃只影响单任务，节点存活，后续任务正常；
  3. 崩溃与硬超时不占用业务重试（`retries`）配额。
- **观测**（`crash_once` 探针：首次执行 SIGKILL 自杀 worker，重路由第二次执行成功）：
  - 崩溃 → 重路由 → 成功：**0.55s**（本机、热池）；
  - 恢复后节点吞吐：50 个快速任务 0.02s 收敛（~2400 ops/s），节点无降级。
  - 持续崩溃任务在有界尝试内到达终态失败，批次内其他任务不受影响
    （可执行断言见 `test_multi_node_reliability.py::TestWorkerKillIsolation`）；
  - 可靠性矩阵整文件 5 例通过，`test_node_kill_inflight_task_terminal_state`
    在 36s 内到达终态。

### 3.5 取消结算与传播

- **SLA 契约**：
  1. **取消必须结算 DAG**——工作流内节点被取消后，工作流本身必须进入终态
     （`Cancelled`），不得停留在 `Running`（否则 flow 提交方轮询永不返回）；
  2. **终态类别优先级**：全部节点终态时 `Failed > Cancelled > Completed`，
     无结果不得当成功；
  3. **取消不得被归类为失败**——已取消的任务不得进入业务重试队列（"取消被
     复活"），也不得把工作流误判为 `Failed`；
  4. **取消不得静默丢失**——任务尚在调度器队列（未开始执行）时提交的取消
     请求必须被登记，并在派发时被采纳；
  5. 工作流以取消收尾时计入 `actant.workflows.cancelled` 指标，并发独立的
     `JournalEvent::Cancelled` 终态事件（不复用 `Failed`）。
- **配置**：`@flow` 体内提交 2 个长任务，`a.cancel(propagate=True,
  force_after=0.5)` 取消整个工作流。
- **可执行断言**：
  `tests/python/unit/test_task.py::TestCancellation::test_propagate_cancels_same_workflow_tasks`
  （契约的唯一执行载体）；失败行为回归见 `tests/rust/unit/runtime/workflow/`
  的 5 个用例（全取消 fail-fast 终态、部分取消不误报 Completed、
  seal 前取消不终态、取消派发结果映射、派发前取消登记）。
- **观测**（本机 macOS arm64，连跑 5 次）：**0.52–1.59s** 全部返回，工作流终态
  `Cancelled`。

## 4. 已知边界

- **执行密度上限：1 进程 = 1 任务**：本地并发上限恒等于 worker 进程数（默认 CPU 核数），
  与任务是否 I/O 密集无关——I/O 等待期间整个 worker 进程闲置。后果：I/O 密集 fan-out 的
  墙钟时间 ≥ ⌈任务数 / 进程数⌉ × 单任务 I/O 时长（例：200 个 1s I/O 任务在 10 进程上
  ≥ 20s，无论 CPU 多空闲）。这是"硬超时精确杀单任务"身份的直接代价（杀进程即杀任务，
  一进程多任务会把强杀扩大化）。缓解：加大执行池容量（`max_concurrent_tasks` 或
  `Pool.default(workers=...)`）、批量 `map` 提交；
  Ref 值引用已生效（大结果自动降级为引用，`Ref` 参数由提交方代取后内联交付）。放宽此上限的"密集 worker 模式"仅在出现真实
  I/O 密集用户时再裁决。
- **分区语义（诚实声明）**：网络分区下故障转移依赖租约 + gossip 最终一致；旧主与新主存在
  有限的双执行窗口（结果接受侧 attempt fencing 丢弃过期代际的结果，但副作用可能已发生）——
  与所有无中心系统一样，任务函数需要幂等。完整信任边界见[框架契约](../architecture/framework-contract.md)。
- **在途直提任务按租约重投**：执行节点被强杀后，存活 origin 上的直提任务
  （`submit(target=...)`，非工作流节点）登记条目立即到期，Worker 递增 `attempt` 后重投到
  存活节点；旧执行的迟到结果按 attempt fencing 丢弃。语义为 at-least-once
  （重投会重新执行任务体，副作用可能发生两次），重投预算复用
  `crash_failover_max_attempts`（场景配置值，契约以可执行断言为准），耗尽后以 `WorkerError` 终结。可执行记录：
  `test_multi_node_reliability.py::TestNodeKill::test_node_kill_inflight_task_terminal_state`。
  节点重启续跑由 `Runtime.host_flows()` 扫描未完成 flow 并按定义重放。
- **单机基线**：所有数字来自单节点 + 本地进程池；多节点 P2P（跨机网络、gossip 收敛、
  远端 failover）的吞吐/恢复时间数据待补，预计受网络 RTT 主导，不可由本文档外推。
- **Windows 未验证**：本基线在 macOS arm64 观测；worker IPC 统一为 stdio pipe
  （Windows/POSIX 行为一致），行为等价性由 CI 冒烟用例保障，性能数字未测。
- **长跑 workflow 的落盘重编码成本（规模化边界）**：每轮 flush（默认 200ms）对
  持续脏的工作流做全量 rkyv 重编码（结果字节已分槽共享，成本集中在
  exec/pending 表；DAG 快照同批写入以维持「快照 ⊇ 水位」恢复闭合不变量）。
  ≤1k 任务（<0.5MB、<3ms/tick）无感；≥10k 任务的长跑 workflow 每轮 10-30ms
  且持目标工作流读锁（同分片其它工作流不被阻塞），累计 O(N²) CPU——出现该规模
  场景时再裁决分片快照/增量编码，当前以文档明示。
- **flow 提交的持久化成本（已消除逐节点全量快照）**：`add_node` 只追加
  `NodeAdded`（一次事件 fsync）并把工作流标脏，N 节点 flow 的提交为 O(N) 次追加；
  快照由后台 flush 合并写入。扇出提交（`map`）改走
  `ADD_NODES`：同一批节点合并为一次 `append_events`（`Sync` 模式下该批一次
  fsync），逐节点 `submit` 仍为每节点一次。崩溃点落在「事件已写、快照未写」
  之间时，恢复从当前代起点重放重建节点集（
  `recover_rebuilds_dag_from_journal_when_dag_snapshot_missing` 钉住）。残留边界
  是后台 flush 本身仍全量重编码，规模影响见上一条。

- **gossip 引导集随成员历史增长（规模化边界）**：`known_gossip_peers` / 各话题订阅
  只增不减——节点退出后其端点仍留在运行期新建话题的引导集里（iroh 的 `subscribe`
  只在创建时接收引导集），新话题建订需对失效端点做无效拨号；**既有话题内**的死邻居
  由 iroh 自行清理，不影响收敛。目标规模（当前 SLA 场景 ≤ 数节点、任务话题 O(节点数)）
  下成本可忽略；成员频繁变动的长运行大集群应评估实现"心跳视图联动的引导集淘汰"
  （淘汰必须与心跳视图联动，避免误删存活对端；本项刻意延后）。
- **量级参考而非承诺**：样本 2 次运行、单机、离线发现模式；数字随硬件/负载漂移，
  CI 不做阈值断言（deliberate choice，理由见 bench workflow 的注释）。
- **冷/热池差异**：首次提交含 worker 子进程冷启动（每进程 ~百 ms 量级）；表中吞吐均为
  同用例内批量提交的摊销值，与单任务冷启动延迟（worker 子进程进程创建 + 首次
  IPC 握手，~百 ms 量级）属不同口径，不可混用。
