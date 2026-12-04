# 故障转移

## 角色

`FailoverManager` 维护远端节点心跳（含其活跃 workflow 清单）、可用槽位、容量视图和本地租约。节点被判定失效时，所有健康节点通过一致性哈希 `should_claim_workflow` 对 workflow 归属做确定性选择，只有获选节点会 claim 并重新调度该 workflow 的运行中任务。

## 时间参数

`FailoverConfig` 有**四个**时间参数，其中一个是秒、其余是毫秒：

| 字段 | 默认值 | 单位 | 作用 |
|---|---|---|---|
| `heartbeat_interval_ms` | 2000 | 毫秒 | 心跳发送间隔 |
| `failure_timeout_ms` | 8000 | 毫秒 | 失联判定阈值（超过即判故障） |
| `lease_duration_ms` | 16000 | 毫秒 | 工作流租约时长（固定值，不由前两项推导） |
| `lease_expiry_check_interval_secs` | 4 | **秒** | 失效租约扫描周期 |

`FailoverConfig::validate()`（`ActantConfig::validate()` 在启动时调用）强制五条约束，
任一不满足即启动失败，不留「跑起来才发现」的窗口：

1. `heartbeat_interval_ms > 0`；
2. `failure_timeout_ms > heartbeat_interval_ms`——至少容忍一次心跳丢失，不会因单次延迟被误判；
3. `lease_duration_ms > failure_timeout_ms`——故障判定完成前旧租约不会先过期；
4. `lease_expiry_check_interval_secs > 0`；
5. `lease_expiry_check_interval_secs * 1000 <= lease_duration_ms / 2`——扫描周期超过半个租期时，
   失效租约滞留期与本节点「无有效租约仍在驱动」的双主窗口都被放大，故从字段文档升级为强制校验。

主动探测的单次上界不是配置项，而是常量 `OUTBOUND_PROBE_TIMEOUT = 2s`（见第 2 腿之二）。

## 六条处置腿

`detect_and_claim_failed_nodes()` 每轮推进六条腿，对应「编排器死」「执行器死」「心跳视图盲区」
「副本来源孤儿」「分区恢复」五类形态。**编号按引入次序，不是执行顺序**（顺序见本节末尾）。

- **第 1 腿 · 孤儿编排接管**：孤儿取自 peer 最后一次心跳携带的 `active_workflows`，按一致性哈希 `should_claim_workflow` 在**存活且具备编排角色**的节点间选出接管方，获选节点 `claim` 并 `reschedule_workflow_tasks`。仅有 Worker 角色的节点不进候选集——否则哈希可能把孤儿派给一个永不 claim 的节点。

  清单不能取自租约：租约只存在于持有者的本地表（`expire_leases` 遍历本节点表），远端副本不会随 owner 的续租刷新，`lease_duration` 之后即过期并被清理，按它反查只能看到最近一次 claim 落在窗口内的那部分 workflow——origin 从不 claim，因此 origin 驱动的工作流根本没有租约可查。

  心跳清单有两个覆盖缺口——**心跳窗口**（工作流在死者两次心跳之间提交，最后一次上报里没有这条 workflow）与**视图生命周期**（peer 因静默先被 `expire_stale_peers` 清出视图，之后的死亡不再进入本腿的扫描入口）——都由**第 6 腿**补上。

  清单按**代际增量**同步：心跳携带 `inventory_version`，与接收方缓存一致时 `active_workflows` 为空（保留缓存）；代际变化时携带该代完整清单（空清单表示本节点确实已无活跃工作流），代际回退视为对端重启。发送方每 30 拍重发一次全量，丢失的单次更新因此在一个周期内自愈。发布侧只在广播成功后推进已发送代际，广播失败会重发全量。
- **第 2 腿 · 在途转发处置**：peer 没有在跑任何 workflow，但它身上跑着本节点转发过去的任务。这些任务登记在 `FailoverManager::outbound`，按任务类型分流：

  - **编排任务**（`workflow_id` 非空）：终结为 `TaskCompletion::Failed`，经任务结果 correctness 通道发布（与远端结果回灌同一条路），由工作流自身的失败策略决定是否重试。
  - **直提任务**（`workflow_id` 为空）：不就地失败，登记条目经 `relinquish_lease()` 放弃租约（`lease_deadline_ms` 归零 = 无有效租约，判定上等同立即到期）；Worker 的租约检查点取出后递增 `attempt`、清空路由并重新入队。旧执行节点的迟到结果因 `attempt` 不一致被拒绝（见下节）。

- **第 2 腿之二 · 主动探测**：心跳视图有天然盲区——目标在发出第一个可被观测的心跳前就失联，或只按 `endpoint_addr` 直投、从未建立心跳关系。此时 `peers` 里既无条目也无超时基线，第 1／2 腿都无从触发，在途任务会永久挂起。对**已经成功转发过任务**的目标，本节点持有直连通道，用 `DirectRequest::Ping` 探测：

  - 探测成功即认为对端仍在服务，**不**终结其任务（避免误杀健康任务）；失败或超时才终结；
  - 仅对不在新鲜心跳窗口内的目标探测，正常拓扑下每轮通常零探测；`probe_exempt` 条目（已归还 origin 的直提任务）与本轮已判死的节点直接跳过；
  - 多目标**并发**探测，单次上界 `OUTBOUND_PROBE_TIMEOUT = 2s`；串行时 K 个不可达目标会让一轮检测线性膨胀到 K×2s，并推迟同轮其余腿。

- **第 3 腿 · 退让接管重试**：入口是 `pending_claims` 表而不是 peer 视图——触发退让的 peer 当轮已被 `expire_stale_peers` 清出视图，没有扫描入口。每轮重新参加一致性哈希选举（失效 peer 已移出候选集，职责可能已转给本节点），三种结局：接管成功则重调度并移除、仍退让则保留、原 owner 心跳复活则移除该条目。

- **第 4 腿 · 重调度任务重试**：接管时 `enqueue` 失败的任务（调度器未注入或临时拒绝）留在 `pending_reschedules`，每轮重投。没有这条腿，接管方会「租约拿到了、任务却一个也没入队」，工作流停在 Running。

- **第 5 腿 · 分区恢复仲裁**：分区愈合后两侧可能同时在驱动同一工作流（对称分区超过 `lease_duration` 后恢复，claim 广播在分区内丢失、`expire_leases` 又对本节点活跃租约续租）。处理对象是"本节点持有租约、且**存活** peer 的 `active_workflows` 也含该工作流"：

  - 租约仍有效 → 重播 `OrchestratorClaim`，时间戳取 `claimed_at_ms` 而**不刷新**（续租式刷新会让两侧比较失去稳定基准）；对端按 `(timestamp_ms, node_id)` 全序比较，恰好一方胜出，输家移除 active 集合、停止续租与派发。对端的对称扫描保证双向仲裁。
  - 租约已失效但工作流仍在驱动（`expire_leases` 续租窗口内）→ 走完整 `claim_workflow` 重置租约并重调度。

- **第 6 腿 · 副本来源孤儿**（`adopt_orphaned_replicas`）：判据是**状态副本来源**（`ReplicaOrigins`，副本每次 `APPLY_FULL_STATE` 落地后记录提供方）——提供方不再是存活编排节点时即可接管，与心跳无关。它补上第 1 腿的两个缺口（心跳窗口、视图生命周期），并且**不按哈希筛选**：选举候选集里没有副本的节点中选等于无人接管，多个副本持有者并发 claim 由租约仲裁收敛（`handle_claim` 按 `(timestamp, node_id)` 全序，输家移除 active 集合停止驱动）。本节点接管成功即清除来源记录（它已是驱动者），记录本身随工作流终态/淘汰回收。

  来源表记录的是**副本提供方**，不是最初的提交节点：副本若经另一个副本转发而来（O → R → S），S 的来源指向 R，R 失联而 O 仍存活时 S 仍可能接管并重跑在途任务。这是 at-least-once 语义允许的重复执行窗口（与第 5 腿的仲裁收敛一致），任务体需自行保证幂等；要记录最初提交节点需让状态响应携带 origin，属协议扩张，当前不做。来源表是内存结构：节点重启后从本地 store 恢复的副本没有来源记录，其接管退回心跳清单路径。

  写入只发生在「本地缺失 → 建占位符 → 拉全量」这条路径。本地已有就绪副本的落后补拉不改来源——否则本节点自己驱动的工作流也会被记成「从别人那里复制来的」，对端静默时会被误判为孤儿并重调度自己的在途任务。

### 一轮里的执行顺序

```text
逐 peer 扫描： 第 2 腿（在途处置） → 第 1 腿（孤儿接管）
           → 第 2 腿之二（主动探测，跳过本轮已判死的节点）
           → 第 3 腿（退让接管重试）
           → 第 6 腿（副本来源孤儿接管）
           → 第 5 腿（分区恢复仲裁）
           → 第 4 腿（重调度任务重投）
```

理由：第 2 腿排在第 1 腿之前，因为死亡执行器的 `active_workflows` 为空，只处理孤儿会漏掉在途任务；
探测放在逐 peer 扫描之后，因为已被判死的 peer 条目在上文已清空，此处只剩「心跳都没来得及观测到」
的残余目标；第 6 腿放在第 3 腿之后——先让上一轮退让的接管收敛，再补心跳清单覆盖不到的孤儿，
它的 claim 走同一套租约仲裁，不需要在两条腿之间共享状态；第 4 腿放最后，它重投的是前面几条腿
新接管时入队失败的任务。

## 状态副本：接管的前提

接管方必须先持有工作流的状态副本（DAG + 执行状态），否则手里只有空壳，
没有任何任务可重调度。副本经 heads 交换（`actant:heads`）扩散：`DagGossipActor`
每 `gossip.heads_broadcast_interval_ms` 广播一次「活跃工作流 + 总数/成功数」，
接收方本地没有该工作流、或计数落后于对端时，向对端请求全量状态。

复制粒度是**快照**，不是逐任务状态：任务结果只走直连 `TaskResult`（带派发代数），
否则同一份结果会有两条权威来源，`attempt` 与终态裁决都将失去唯一入口。

两个实现约束：

- **同步话题是全局的**（`actant:wf-state-req` / `actant:wf-state-resp`），
  目标节点写在载荷（`target_node`）里，非目标节点收到即丢弃。原因是 iroh
  gossip 只在话题创建时接收集群引导集，**不会**把「已建连接、但当时未加入该
  话题」的邻居补进来；运行期按节点新建话题会订阅成功、`broadcast` 返回 `Ok`，
  却没有一个接收方。
- **接管方要重派发的是「未终结且已就绪」的任务**，不只是 Running：
  `restore_workflow_from_bytes` 会把非终态任务重置为 `Pending` 并推进
  `attempt`，只看 Running 会让接管方一个可派发任务都没有，工作流停在
  Running 永不推进。

副本落地后任务由接管方执行，而提交句柄留在已死亡的编排节点上。执行者因此
在**没有本地句柄**的情况下也要把终态回灌 orchestrator（`_on_task_result` 的
无句柄分支）：结果帧正文对 Rust 不透明，业务成败必须在 Python 侧解码后显式
上报，否则任务跑完了工作流也不封口。

## 分区与快照合并

- **分区期间**：各分区独立处理本地任务，互不可见。
- **恢复之后**：heads 交换重新连通，落后方按计数差异拉取快照。合并语义见
  `Orchestrator::restore_workflow`：本地终态不回退；双方都非终态时保留本地
  （避免旧快照把 Running 打回 Pending）。
- **唯一驱动者**：`lease_duration_ms > failure_timeout_ms` 保证失联判定完成前旧
  租约不会先过期；分区恢复后由 `should_claim_workflow` 重新选出唯一持有者。
- **用户责任**：对唯一性敏感的任务（如金融交易）须自行做幂等保护或改用外部
  协调器，不能依赖最终一致的复制保证唯一执行。

## 退让不是终点

`claim_workflow` 返回 `ClaimOutcome`（`Adopted` / `AlreadyOwned` / `Deferred` /
`NotOrchestrator`）而不是 `Ok(())`：退让与接管都是成功，但只有 `Adopted` /
`AlreadyOwned` 才允许重调度任务。

获选节点遇到尚未到期的租约时退让，退让项落到 `pending_claims`，由第 3 腿逐轮重试——
若就此作罢，租约到期被 `expire_leases` 删除后工作流永久无人驱动。

## 入站 claim 的四道校验

`handle_claim` 按顺序过滤，任一不过即丢弃并 warn：

1. **角色**：claimant 在 `peers` 里且只有 Worker 角色时拒绝——Worker 永不接管。
2. **身份**：`require_signed_records` 开启时，claimant 必须已通过 MAC 心跳进入
   `peers` 且心跳仍在 `failure_timeout_ms` 窗口内，防止未知节点凭一条裸 claim
   移除本地 active workflow。
3. **时间戳上界**：`timestamp_ms` 超前本地时钟超过 `failure_timeout_ms` 拒绝。
   无上界时，恶意或严重时钟偏移节点发出的 `now + 一年` claim 会在「无有效租约」
   分支被接受，持久化的 `expires_at_ms` 随之巨大；节点重启后走墙钟恢复
   （`recover_leases_from_store`，无单调 deadline），该租约永久有效，任何正常
   时间戳的 claim 都无法胜出——工作流接管被单条消息锁死。
4. **全序比较**：与现有租约按 `(timestamp_ms, node_id)` 全序比较，不能无条件
   覆盖。否则延迟/重放的旧 claim 会夺走正在驱动的 workflow，并发 claim 也可能
   双方互相让位、最终无人驱动。

租约过期或不存在时接受任意（未超前）时间戳的 claim 是持久化模型的一部分：
过期租约可写入，由恢复期的 `lease_expired_at` 清理。这也意味着关闭签名时，
被重放的陈旧 claim 可在过期窗口内写入租约表；第 2 道校验是其兜底。

## 让位：编排层与执行层必须同时退

收到对端 claim 且对端胜出时，本节点做两件事，缺一不可：

1. **编排层**：`remove_active_workflow` 摘除本地 slot（不再驱动该工作流）。
2. **执行层**：`Scheduler::remove_workflow_tasks(workflow_id)` 撤销本地排队任务，
   否则已入队但未出队的任务仍会被 Worker 取出执行——副作用在新旧两个主上各发生一次，
   而完成回灌时 slot 已删、结果被静默丢弃。

排队之外，还有一部分任务已经出队（预取到 `inflight`）或正在等并发槽位，撤不回来。
这部分由派发前的唯一闸口 `FailoverManager::dispatch_permitted(workflow_id)` 拦截：判据
只有租约归属——无租约（单机/未参与协调）放行、租约归本节点放行、租约归对端丢弃。

丢弃而不结算：工作流已归对端，对端会重新派发该任务；发 `Failed` / `Cancelled` 会让
origin 侧做无谓的重试裁决，而 origin 已不是本节点。计数进
`actant.tasks.relinquished` 与 `actant.failover.relinquished_tasks`。

## 租约续期

`expire_leases` 每轮分两类处理：

- **本节点持有、且工作流仍在本节点活跃集**：无条件续租（本地延长到期时间并
  持久化），不走 `claim → adopt → 广播 → 全 peer persist` 的重选路径，消除每个
  `lease_duration` 周期的写放大；也避免过期后参与接管选举、输给新加入 peer 时
  出现租约无人持有的窗口。反双主依赖 claim 的时序契约：远端 claim 成功后广播，
  本节点收到即 `remove_active_workflow`，工作流退出活跃集，下一轮不再续租。
  claim 与心跳走同一传输通道，通知丢失时 claimer 会在后续检测轮重新 claim，
  窗口由 `lease_duration_ms > failure_timeout_ms` 的配置约束兜底。
- **其余过期租约**（非本节点持有，或工作流已不活跃）：移除。

续租只延长 `expires_at_ms` 与单调 deadline，保持 `claimed_at_ms` 不变——分区
愈合仲裁按 `(claimed_at_ms, node_id)` 全序裁定，续租式刷新会让两侧比较失去
稳定基准。

## 直提任务租约与 attempt fencing

直提任务转发前由 origin 写入 `TaskDefinition::lease_deadline_ms = now + timeout + failure_timeout`：`timeout` 取任务自身的 `timeout_ms`，未设或为 `0` 时取 Worker 的默认任务超时（`0` 会得到极短租约，无超时任务被提前重投）；`failure_timeout` 取 `FailoverConfig` 的同名字段，未接入 failover 时用常量 30s。远端不解释该字段，到期判定只发生在 origin：

- Worker 主循环每秒（或空闲唤醒时）调用 `take_expired_standalone`（判定统一为 `TaskDefinition::lease_expired_at`），取出的条目按 `crash_failover_max_attempts` 决定重投或终结为 `TaskCompletion::Failed`（`worker` kind）。
- 结果回传携带 `attempt`；`take_outbound_if_not_stale` 只拒绝**严格更旧**的 attempt（执行节点自身崩溃转移也会推进 attempt），旧执行的迟到结果既不发布完成事件，也不移除新 attempt 的登记。

编排任务不使用该字段：工作流已有自己的超时、重试与失败语义，租约重投只针对没有编排器兜底的直提任务。

## 租约持久化

新 claim 的租约同时记录墙钟时间和单调 deadline；从 store 恢复的租约没有单调基线，只能回退到墙钟过期判断。

## 相关页面

- [Worker 运行模型](worker-model.md)：worker 崩溃后的任务重路由。
- [恢复语义](recovery.md)：编排器自身的快照 + 重放恢复。
