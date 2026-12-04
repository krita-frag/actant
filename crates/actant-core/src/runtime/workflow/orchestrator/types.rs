//! Orchestrator 辅助类型：事件 payload、workflow slot、并发状态。
//!
//! 这些类型是 `Orchestrator` 操作的数据结构，与 `Orchestrator` 的 impl 解耦，
//! 便于独立阅读与测试。

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::queries::WorkflowStateSummary;

use dashmap::{DashMap, DashSet};
use serde::{Deserialize, Serialize};

use crate::common::{Result, TaskId, WorkflowId};
use crate::runtime::workflow::{Dag, Phase, Terminal, WaitPoint, WorkflowExecution};

// 事件契约定义在 `actant-common::journal`；这里重导出，使 orchestrator 内部
// 通过 `super::types::*` 的 glob 导入继续使用同一符号。
pub use crate::common::JournalEvent;

#[derive(Debug, Clone)]
pub struct CompletionInfo {
    pub workflow_terminal: bool,
    pub ready_successors: Vec<TaskId>,
}

/// `Orchestrator::add_node` 的增量提交结果（flow 重放闭环）。
///
/// 作为 `WorkflowActor` `add_node` 消息的响应载荷跨 PyO3 边界回传：
/// Python 侧 flow 提交路径据此决定返回新建句柄还是从历史重建已完成句柄。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AddNodeOutcome {
    /// 新节点已持久化。`ready` 为依赖已满足、需调用方入队调度器的任务定义
    /// （`None` 表示仍有未终态依赖，由前驱完成事件触发派发）。
    Created {
        ready: Option<Box<crate::common::TaskDefinition>>,
    },
    /// 节点已存在且指纹一致（flow 重放命中历史）：不重新提交、不重跑。
    /// 携带任务当前状态、已完成结果字节与失败信息，供 Python 重建句柄。
    Existing {
        state: Phase,
        result: Option<Vec<u8>>,
        error: Option<String>,
    },
}

/// 确定性上下文值的已记录条目。
///
/// `kind` 与 `value` 成对保存：重放请求同 `key` 但不同 `kind` 时据此判定
/// 提交序列漂移（见 `super::context`）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextEntry {
    pub kind: String,
    pub value: Vec<u8>,
}

/// Per-workflow state container stored in a DashMap for fine-grained locking.
/// Each workflow's dag, execution, and pending counts are bundled together
/// so that operations on a single workflow never block other workflows.
///
/// 值以 [`SlotHandle`]（`Arc<RwLock<_>>`）承载：快照序列化只需持有目标工作流
/// 的读锁，不再占用 DashMap 分片读锁，因此不会阻塞同分片其它工作流。
pub struct WorkflowSlot {
    pub dag: Dag,
    pub execution: WorkflowExecution,
    pub pending: HashMap<TaskId, usize>,
    /// Slot 生命周期阶段，区分占位符与已加载工作流。
    ///
    /// - `SlotState::Loading`: `adopt_workflow` 在无本地数据时插入的占位符，
    ///   等待 gossip 层通过 `restore_workflow` 填充真实数据。占位符的 `dag` 为空、
    ///   `execution` 无任务。对占位符执行 `start` / `submit` / `on_task_completed`
    ///   等操作会返回 `ActantError::InvalidState`，防止在数据到达前误操作。
    /// - `SlotState::Ready`: 已从本地存储或远程同步加载完成，可正常操作。
    pub state: SlotState,
}

/// 工作流 slot 的共享句柄。
///
/// 所有读取/写入都必须经 [`OrchestratorState::lock_slot_read`] /
/// [`OrchestratorState::lock_slot_write`]：这两个入口在持有 DashMap 分片锁时
/// 克隆句柄并取得 per-slot 锁，保证「查表 + 加锁」原子，slot 被并发替换/删除
/// 时旧句柄不会在替换之后继续被新读者取得。
pub type SlotHandle = Arc<parking_lot::RwLock<WorkflowSlot>>;

impl WorkflowSlot {
    /// 完成 `task_id` 后递减其后继的 pending 计数，返回新就绪的后继 id。
    ///
    /// 在线完成路径（`Orchestrator::complete_task` 的临界区内递减）与崩溃
    /// 重放路径（`persistence::apply_replayed_event`）共用同一实现，避免两处
    /// 口径漂移。
    pub(crate) fn decrement_pending_for_successors(
        &mut self,
        task_id: &TaskId,
    ) -> Result<Vec<TaskId>> {
        let mut ready_ids = Vec::new();
        for succ_id in self.dag.successor_ids(task_id) {
            let count = self.pending.get_mut(&succ_id).ok_or_else(|| {
                crate::common::ActantError::Internal(format!(
                    "pending count not found for task {}",
                    succ_id.as_str()
                ))
            })?;
            if *count == 0 {
                continue;
            }
            *count -= 1;
            if *count == 0 {
                ready_ids.push(succ_id);
            }
        }
        Ok(ready_ids)
    }
}

/// 工作流 slot 的生命周期阶段。
///
/// 详见 [`WorkflowSlot::state`]。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotState {
    /// 占位符：`adopt_workflow` 插入的空 slot，等待远程数据填充。
    Loading,
    /// 已加载：DAG、execution、pending 均就绪，可正常操作。
    Ready,
}

/// Per-(workflow, wait_key) 等待点唤醒句柄注册表。
///
/// 每个等待点一条 oneshot 通道，精确唤醒一次，`fire` 后条目移除。
/// 供 flow 线程在等待点 park，signal/timer 到期时被唤醒。
pub(crate) struct WaiterRegistry {
    waiters: DashMap<(WorkflowId, String), tokio::sync::oneshot::Sender<Vec<u8>>>,
}

impl WaiterRegistry {
    fn new() -> Self {
        Self {
            waiters: DashMap::new(),
        }
    }

    /// 注册 oneshot 唤醒句柄，条件满足时收到 payload。
    ///
    /// **必须由调用方在注册后检查条件是否已满足**（"先注册后检查"
    /// 的次序用于关闭竞态窗口）。
    ///
    /// 同一 `(workflow, wait_key)` 同时只能有一个**活跃**等待者。
    ///
    /// - 已有活跃句柄：后来的注册被拒绝，其 receiver 立即得到 `Err`，调用方
    ///   走「未唤醒 → 查等待点状态」路径。**不覆盖**活跃句柄——覆盖会让先到
    ///   的 park 方收到 `Err` 并被当成「未唤醒」提前返回（信号看似丢失）。
    /// - 已有句柄但 receiver 已 drop（等待超时、调用方放弃）：这是残留条目，
    ///   直接替换。否则超时一次之后该键永远注册失败，`wait_wait_point` 会
    ///   立即返回 `None` 并在调用方的重试循环里空转。
    fn register(
        &self,
        workflow_id: WorkflowId,
        wait_key: &str,
    ) -> tokio::sync::oneshot::Receiver<Vec<u8>> {
        use dashmap::mapref::entry::Entry;
        let (tx, rx) = tokio::sync::oneshot::channel();
        match self
            .waiters
            .entry((workflow_id.clone(), wait_key.to_string()))
        {
            Entry::Occupied(mut slot) => {
                if slot.get().is_closed() {
                    // 残留句柄：receiver 已 drop，无人等待，安全替换。
                    slot.insert(tx);
                } else {
                    tracing::warn!(
                        workflow = %workflow_id.as_str(),
                        wait_key,
                        "duplicate wait-point waiter; rejecting the second registration"
                    );
                    // tx 随作用域 drop → rx 立即 Err。
                }
            }
            Entry::Vacant(slot) => {
                slot.insert(tx);
            }
        }
        rx
    }

    /// 唤醒指定等待点的一个等待者并携带 payload；无等待者时 no-op。
    fn fire(&self, workflow_id: &WorkflowId, wait_key: &str, payload: Vec<u8>) {
        if let Some((_, tx)) = self
            .waiters
            .remove(&(workflow_id.clone(), wait_key.to_string()))
        {
            // send 失败仅当等待者已放弃（receiver drop），通知无人接收。
            let _ = tx.send(payload);
        }
    }

    /// 注销一个等待中的句柄（丢弃 sender → receiver 立即收到 `Err`）。
    ///
    /// 用于"注册后才发现工作流已终态/已移除"的竞态：不能让 park 方无限等待
    /// 一次永远不会到来的释放。
    fn cancel(&self, workflow_id: &WorkflowId, wait_key: &str) {
        self.waiters
            .remove(&(workflow_id.clone(), wait_key.to_string()));
    }

    /// 移除某工作流的全部等待点等待者（工作流被移除时的清理）。
    fn remove_workflow(&self, workflow_id: &WorkflowId) {
        self.waiters.retain(|(wf, _), _| wf != workflow_id);
    }

    /// 释放**全部**等待者（运行时关停时调用）。
    ///
    /// 等待点是"无限 park"语义的挂起原语：`wait_wait_point(timeout_ms=0)` 会一直
    /// 阻塞到条件满足。若关停时不释放，park 中的调用方（可能是主线程）永远等不到
    /// 唤醒，进程无法退出。丢弃 sender 使 receiver 立即收到 `Err`，park 方据此
    /// 返回"未唤醒"。
    fn clear(&self) {
        self.waiters.clear();
    }
}

/// 跟踪需要持久化但尚未写入存储的 workflow ID。
///
/// 后台 flush 任务周期性调用 `drain` 批量持久化。
/// 提取自 `OrchestratorState` 以隔离脏标记职责。
pub(crate) struct DirtyTracker {
    dirty: DashSet<WorkflowId>,
}

impl DirtyTracker {
    fn new() -> Self {
        Self {
            dirty: DashSet::new(),
        }
    }

    fn mark(&self, workflow_id: &WorkflowId) {
        self.dirty.insert(workflow_id.clone());
    }

    fn remove(&self, workflow_id: &WorkflowId) {
        self.dirty.remove(workflow_id);
    }

    /// Drain all dirty workflow IDs, returning them for batch persistence.
    fn drain(&self) -> Vec<WorkflowId> {
        let ids: Vec<WorkflowId> = self.dirty.iter().map(|r| r.key().clone()).collect();
        for id in &ids {
            self.dirty.remove(id);
        }
        ids
    }
}

/// Concurrent orchestrator state using per-workflow DashMap shards.
/// Eliminates the global RwLock bottleneck: different workflows can be
/// read and modified concurrently without contention.
///
/// 由六个独立职责的子结构组合而成：
/// - `slots`：workflow → WorkflowSlot 的并发映射
/// - `wait_waiters`：等待点唤醒句柄注册表
/// - `waitpoints`：workflow → 等待点表的并发映射
/// - `pending_signals`：workflow → 等待点注册前抵达的信号缓冲
/// - `dirty_tracker`：脏 workflow 跟踪器
/// - `event_seqs`：workflow → 最近一次追加事件的 `EventId`（事件水位）
///
/// 另外两张表服务于淘汰后的可观测性：`completed_order` 记录终态结算顺序，
/// `terminal_summaries` 保留被淘汰工作流的终态摘要，使轮询路径仍能判定终态。
///
/// 淘汰后保留的终态摘要条数上限。摘要只有几个标量，不落盘：跨重启的旧工作流
/// 本就超出保留上限，不承诺可查；这里只覆盖「终态刚被异步淘汰、轮询尚未读到」
/// 的窗口。
pub(crate) const TERMINAL_SUMMARY_KEEP: usize = 1024;

/// 终态结算顺序：`queue` 保持最旧在前，`seen` 让去重为 O(1)。
#[derive(Default)]
struct CompletedOrder {
    queue: VecDeque<WorkflowId>,
    seen: HashSet<WorkflowId>,
}

/// 从队首淘汰超额条目，返回被淘汰的工作流 ID。
///
/// `seen` 与 `queue` 必须同步收缩：只弹队列不清 `seen` 会让同一 ID 永不
/// 再次入队（重复结算被静默丢弃）。
fn evict_overflow(order: &mut CompletedOrder, retention: usize) -> Vec<WorkflowId> {
    let mut evict = Vec::new();
    while order.queue.len() > retention {
        if let Some(old) = order.queue.pop_front() {
            order.seen.remove(&old);
            evict.push(old);
        }
    }
    evict
}

/// 活跃工作流清单快照（心跳与租约的读取面）。
pub(crate) struct ActiveInventorySnapshot {
    /// 快照对应的代际。
    pub generation: u64,
    pub ids: Vec<WorkflowId>,
    pub set: HashSet<WorkflowId>,
}

/// 活跃工作流清单的代际缓存。
///
/// 清单 = slots 中非终态工作流。变更点（slot 插入、终态收尾、淘汰/删除）
/// 递增代际；读取命中缓存只做 `Arc::clone`，只有代际变化后的首次读取才
/// 扫描 slots。心跳每秒读取，稳态成本因此与活跃工作流数无关。
pub(crate) struct ActiveInventory {
    slots: Arc<DashMap<WorkflowId, SlotHandle>>,
    generation: AtomicU64,
    cached: parking_lot::RwLock<Option<(u64, Arc<ActiveInventorySnapshot>)>>,
}

impl ActiveInventory {
    pub(crate) fn new(slots: Arc<DashMap<WorkflowId, SlotHandle>>) -> Self {
        Self {
            slots,
            generation: AtomicU64::new(0),
            cached: parking_lot::RwLock::new(None),
        }
    }

    /// 标记清单已变化（调用方在 slot 插入 / 终态收尾 / 淘汰时调用）。
    pub(crate) fn bump(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    /// 返回当前清单快照；代际未变时复用同一 `Arc`。
    pub(crate) fn snapshot(&self) -> Arc<ActiveInventorySnapshot> {
        let generation = self.generation.load(Ordering::Acquire);
        if let Some((cached_generation, snapshot)) = self.cached.read().as_ref() {
            if *cached_generation == generation {
                return Arc::clone(snapshot);
            }
        }
        let mut cache = self.cached.write();
        // 锁内重读代际：并发的 bump 让本次扫描结果属于旧代，缓存仍按旧代
        // 记录，下一次读取会因代际不匹配而重建。
        let generation = self.generation.load(Ordering::Acquire);
        if let Some((cached_generation, snapshot)) = cache.as_ref() {
            if *cached_generation == generation {
                return Arc::clone(snapshot);
            }
        }
        let ids: Vec<WorkflowId> = self
            .slots
            .iter()
            .filter(|entry| !entry.value().read().execution.is_terminal())
            .map(|entry| entry.key().clone())
            .collect();
        let set = ids.iter().cloned().collect();
        let snapshot = Arc::new(ActiveInventorySnapshot {
            generation,
            ids,
            set,
        });
        *cache = Some((generation, Arc::clone(&snapshot)));
        snapshot
    }
}

pub struct OrchestratorState {
    pub(crate) slots: Arc<DashMap<WorkflowId, SlotHandle>>,
    /// 活跃工作流清单的代际缓存（心跳与租约每秒读取，见 [`ActiveInventory`]）。
    pub(crate) active_inventory: Arc<ActiveInventory>,
    /// flush 互斥：定期落盘循环与 `flush_dirty`（actor on_stop）共用。
    ///
    /// 两条路径各自 `drain_dirty` → 捕获水位 → 写快照 → 按该水位裁剪历史。
    /// 若不互斥，旧快照可能在新快照之后提交，而 `(W_old, W_new]` 的历史已被
    /// 裁掉——恢复时那段状态凭空丢失。锁必须覆盖整个「drain → 写 → 裁剪」
    /// 区间，只在写快照处互斥不够。
    pub(crate) flush_lock: tokio::sync::Mutex<()>,
    pub(crate) wait_waiters: WaiterRegistry,
    pub(crate) waitpoints: DashMap<WorkflowId, DashMap<String, WaitPoint>>,
    /// 信号缓冲：`workflow → (wait_key → payload)`。等待点**注册前**抵达的信号
    /// 存于此，`register_wait_point` 命中时消费（等待点直接生成为 `Signaled`）。
    ///
    /// 与 `waitpoints` 同寿命：随 `remove_workflow` 清除，故悬挂信号**随其工作流
    /// 消亡**，不会跨工作流累积。
    pub(crate) pending_signals: DashMap<WorkflowId, DashMap<String, Vec<u8>>>,
    /// 确定性上下文值：`workflow → (ctx key → 条目)`。
    ///
    /// 与等待点同寿命：随 `remove_workflow` 清除。事实源是 `ContextValue`
    /// 事件，本表随快照落盘作为重放加速缓存。
    pub(crate) context_values: DashMap<WorkflowId, DashMap<String, ContextEntry>>,
    pub(crate) dirty_tracker: DirtyTracker,
    /// 结果分槽待写集合：`workflow → 尚未落盘的已完成任务`。
    ///
    /// 完成路径先标记、后推进事件水位（journal）；flush 把这些结果与
    /// exec/pending 写进同一事务，成功后按任务 ID 清除。结果分槽使执行快照
    /// 不携带结果字节，dirty flush 不再重复编码历史结果。
    pub(crate) dirty_results: DashMap<WorkflowId, DashSet<TaskId>>,
    pub(crate) event_seqs: DashMap<WorkflowId, crate::runtime::state::log::EventId>,
    /// 终态工作流的淘汰顺序（最旧在前）。运行期由 `complete_terminal` 追加，
    /// 重启时由 `recover` 从已加载的终态快照重建（见 `seed_completed_order`）。
    completed_order: parking_lot::Mutex<CompletedOrder>,
    /// 已淘汰工作流的终态摘要，供 `state_summary` 在 slot 缺失时回退查询。
    terminal_summaries: DashMap<WorkflowId, WorkflowStateSummary>,
    /// `terminal_summaries` 的淘汰顺序（最旧在前）。
    terminal_summary_order: parking_lot::Mutex<VecDeque<WorkflowId>>,
}

impl Default for OrchestratorState {
    fn default() -> Self {
        Self::new()
    }
}

impl OrchestratorState {
    pub fn new() -> Self {
        let slots: Arc<DashMap<WorkflowId, SlotHandle>> = Arc::new(DashMap::new());
        let active_inventory = Arc::new(ActiveInventory::new(Arc::clone(&slots)));
        Self {
            slots,
            active_inventory,
            flush_lock: tokio::sync::Mutex::new(()),
            wait_waiters: WaiterRegistry::new(),
            waitpoints: DashMap::new(),
            pending_signals: DashMap::new(),
            context_values: DashMap::new(),
            dirty_tracker: DirtyTracker::new(),
            dirty_results: DashMap::new(),
            event_seqs: DashMap::new(),
            completed_order: parking_lot::Mutex::new(CompletedOrder::default()),
            terminal_summaries: DashMap::new(),
            terminal_summary_order: parking_lot::Mutex::new(VecDeque::new()),
        }
    }

    pub(crate) fn insert_workflow(
        &self,
        workflow_id: WorkflowId,
        dag: Dag,
        execution: WorkflowExecution,
        pending: HashMap<TaskId, usize>,
    ) {
        self.insert_slot(
            workflow_id,
            WorkflowSlot {
                dag,
                execution,
                pending,
                state: SlotState::Ready,
            },
        );
    }

    /// 插入/替换 slot。
    ///
    /// 替换已存在的 slot 时，先在**持有分片写锁**的情况下取得旧 slot 的写锁：
    /// 这样既等待在途读者/写者完成，又保证替换之后不会有新读者拿到旧句柄。
    /// 锁顺序固定为「DashMap 分片锁 → per-slot 锁」，与读取路径一致。
    fn insert_slot(&self, workflow_id: WorkflowId, slot: WorkflowSlot) {
        use dashmap::mapref::entry::Entry;

        let handle = Arc::new(parking_lot::RwLock::new(slot));
        match self.slots.entry(workflow_id) {
            Entry::Occupied(mut entry) => {
                let old = entry.get().clone();
                let _old_guard = old.write_arc();
                entry.insert(handle);
            }
            Entry::Vacant(entry) => {
                entry.insert(handle);
            }
        }
        self.active_inventory.bump();
    }

    /// 插入占位符 slot，标记为 [`SlotState::Loading`]。
    ///
    /// `adopt_workflow` 在无本地数据时调用此方法注册 workflow ID，
    /// 使 gossip 层能通过 `contains_workflow` 发现待恢复的工作流。
    /// 占位符的 `dag` 为空、`execution` 无任务，`restore_workflow` 会用
    /// 真实数据覆盖并通过 `insert_workflow` 将状态设为 `Ready`。
    pub(crate) fn insert_placeholder(&self, workflow_id: WorkflowId) {
        let execution = WorkflowExecution::new(workflow_id.clone(), vec![]);
        self.insert_slot(
            workflow_id,
            WorkflowSlot {
                dag: Dag::new(),
                execution,
                pending: HashMap::new(),
                state: SlotState::Loading,
            },
        );
    }

    /// 返回 slot 是否已就绪（[`SlotState::Ready`]）。
    pub(crate) fn is_ready(&self, workflow_id: &WorkflowId) -> bool {
        self.lock_slot_read(workflow_id)
            .is_some_and(|slot| slot.state == SlotState::Ready)
    }

    /// 在持有 DashMap 分片读锁时取得 per-slot 读锁并返回**自持有**的守卫。
    ///
    /// 「查表 + 加锁」必须在同一个分片读锁内完成：否则 slot 在两步之间被
    /// 替换/删除时，读者会拿到旧句柄并继续修改它，更新丢失。返回的守卫自带
    /// `Arc`，分片锁在函数返回前释放，因此快照序列化只阻塞目标工作流。
    pub(crate) fn lock_slot_read(
        &self,
        workflow_id: &WorkflowId,
    ) -> Option<impl std::ops::Deref<Target = WorkflowSlot>> {
        let entry = self.slots.get(workflow_id)?;
        let handle = entry.value().clone();
        let guard = handle.read_arc();
        drop(entry);
        Some(guard)
    }

    /// [`Self::lock_slot_read`] 的可变版本。
    pub(crate) fn lock_slot_write(
        &self,
        workflow_id: &WorkflowId,
    ) -> Option<impl std::ops::DerefMut<Target = WorkflowSlot>> {
        let entry = self.slots.get(workflow_id)?;
        let handle = entry.value().clone();
        let guard = handle.write_arc();
        drop(entry);
        Some(guard)
    }

    /// 删除 slot：先等旧 slot 的在途读者/写者完成，再从分片写锁内移除。
    ///
    /// 与 [`Self::insert_slot`] 相同的锁顺序（分片锁 → per-slot 锁），保证
    /// 删除之后不会有新读者拿到旧句柄。
    pub(crate) fn remove_workflow(&self, workflow_id: &WorkflowId) {
        use dashmap::mapref::entry::Entry;

        match self.slots.entry(workflow_id.clone()) {
            Entry::Occupied(entry) => {
                let handle = entry.get().clone();
                let _guard = handle.write_arc();
                entry.remove();
            }
            Entry::Vacant(_) => {}
        }
        self.active_inventory.bump();
        self.dirty_tracker.remove(workflow_id);
        self.dirty_results.remove(workflow_id);
        self.waitpoints.remove(workflow_id);
        // 信号缓冲与等待点同寿命：工作流移除后，未被消费的信号不再有任何
        // 可能的消费者（注册方已随工作流消失），继续保留只会静默累积
        // （信号缓冲随工作流移除而清除，避免悬挂信号静默累积）。
        self.pending_signals.remove(workflow_id);
        self.context_values.remove(workflow_id);
        self.event_seqs.remove(workflow_id);
        self.wait_waiters.remove_workflow(workflow_id);
        {
            let mut order = self.completed_order.lock();
            order.queue.retain(|id| id != workflow_id);
            order.seen.remove(workflow_id);
        }
        // 不清理 terminal_summaries：淘汰时先写入摘要再移除 slot，
        // 轮询路径仍需据此判定终态。摘要由自身上限淘汰。
    }

    /// 记录工作流最近一次成功追加的事件 ID（事件水位）。
    ///
    /// flush 在序列化快照**之前**读取水位写入 store：保证任何已计入水位
    /// 的状态变更必然已包含在快照中；反向窗口（变更在水位居捕获后、序列化
    /// 前发生）由重放幂等守卫兜底——该事件重放时被终态守卫拒绝。
    ///
    /// 水位**只前进不回退**：同一 workflow 的 Actor 与时间 watcher 可能并发
    /// 追加，两个线程“append 返回 → 记录水位”的顺序不保证与 EventId 顺序
    /// 一致；旧事件后记录时不得覆盖更大的水位，否则 flush/裁剪会重复回放
    /// 已吸收事件。
    pub(crate) fn record_event_seq(
        &self,
        workflow_id: &WorkflowId,
        id: crate::runtime::state::log::EventId,
    ) {
        use dashmap::mapref::entry::Entry;

        match self.event_seqs.entry(workflow_id.clone()) {
            Entry::Occupied(mut entry) => {
                let current = *entry.get();
                if id > current {
                    entry.insert(id);
                }
            }
            Entry::Vacant(entry) => {
                entry.insert(id);
            }
        }
    }

    /// 返回工作流当前事件水位（flush 时随快照落盘）。
    pub(crate) fn event_seq(
        &self,
        workflow_id: &WorkflowId,
    ) -> Option<crate::runtime::state::log::EventId> {
        self.event_seqs.get(workflow_id).map(|e| *e)
    }

    /// 返回工作流等待点表的克隆（flush 时序列化；无等待点返回 `None`）。
    pub(crate) fn clone_waitpoints(
        &self,
        workflow_id: &WorkflowId,
    ) -> Option<std::collections::HashMap<String, WaitPoint>> {
        self.waitpoints.get(workflow_id).map(|table| {
            table
                .iter()
                .map(|wp| (wp.key().clone(), wp.value().clone()))
                .collect()
        })
    }

    /// 克隆工作流的信号缓冲，供快照序列化。
    ///
    /// 与 [`Self::clone_waitpoints`] 成对：二者同批落盘，否则等待点跨重启存活
    /// 而其信号不存活。
    pub(crate) fn clone_pending_signals(
        &self,
        workflow_id: &WorkflowId,
    ) -> Option<std::collections::HashMap<String, Vec<u8>>> {
        self.pending_signals.get(workflow_id).map(|table| {
            table
                .iter()
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect()
        })
    }

    /// 克隆工作流的确定性上下文值，供快照序列化。
    ///
    /// 与 [`Self::clone_waitpoints`] 同批落盘：上下文值跨重启存活是"重放
    /// 返回同一组值"的前提。
    pub(crate) fn clone_context_values(
        &self,
        workflow_id: &WorkflowId,
    ) -> Option<std::collections::HashMap<String, ContextEntry>> {
        self.context_values.get(workflow_id).map(|table| {
            table
                .iter()
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect()
        })
    }

    /// 注册等待点唤醒句柄（先注册，调用方随后检查是否已 Signaled）。
    pub(crate) fn register_wait_waiter(
        &self,
        workflow_id: WorkflowId,
        wait_key: &str,
    ) -> tokio::sync::oneshot::Receiver<Vec<u8>> {
        self.wait_waiters.register(workflow_id, wait_key)
    }

    /// 唤醒等待点的等待者（oneshot，携带 payload）；无等待者时 no-op。
    pub(crate) fn fire_wait_waiter(
        &self,
        workflow_id: &WorkflowId,
        wait_key: &str,
        payload: Vec<u8>,
    ) {
        self.wait_waiters.fire(workflow_id, wait_key, payload);
    }

    /// 注销一个等待中的句柄，使 park 方立即返回"未唤醒"。
    pub(crate) fn cancel_wait_waiter(&self, workflow_id: &WorkflowId, wait_key: &str) {
        self.wait_waiters.cancel(workflow_id, wait_key);
    }

    /// 释放全部等待点等待者（运行时关停时调用）。
    pub(crate) fn clear_wait_waiters(&self) {
        self.wait_waiters.clear();
    }

    /// 释放某工作流的全部等待点等待者（该工作流进入终态时调用）。
    ///
    /// 与 [`Self::clear_wait_waiters`] 的区别是作用域：只影响单个工作流。
    /// 丢弃 sender 使 receiver 立即收到 `Err` → park 方返回"未唤醒"，
    /// 由调用方查工作流终态判定真实原因（cancel / failed / deadline）。
    ///
    /// **不触碰 `waitpoints` 表**：等待点条目是历史与快照的一部分，仍需保留
    /// 以供重放与查询；此处只解阻塞 park 中的调用方。
    pub(crate) fn release_wait_waiters(&self, workflow_id: &WorkflowId) {
        self.wait_waiters.remove_workflow(workflow_id);
    }

    pub(crate) fn contains_workflow(&self, workflow_id: &WorkflowId) -> bool {
        self.slots.contains_key(workflow_id)
    }

    /// Mark a workflow as needing persistence. The background flush task
    /// will serialize and write it to the store.
    pub(crate) fn mark_dirty(&self, workflow_id: &WorkflowId) {
        self.dirty_tracker.mark(workflow_id);
    }

    /// Drain all dirty workflow IDs, returning them for batch persistence.
    pub(crate) fn drain_dirty(&self) -> Vec<WorkflowId> {
        self.dirty_tracker.drain()
    }

    /// 标记某任务的结果需要写入分槽。
    ///
    /// 必须在推进事件水位之前调用：flush 可能在此后立即捕获水位并裁剪历史，
    /// 未进入待写集合的结果将无从恢复。
    pub(crate) fn mark_result_dirty(&self, workflow_id: &WorkflowId, task_id: &TaskId) {
        self.dirty_results
            .entry(workflow_id.clone())
            .or_default()
            .insert(task_id.clone());
    }

    /// 读取待写结果任务 ID（不清除）：写盘成功后由调用方按这些 ID 清除。
    ///
    /// 读取与清除分离，使「收集后、清除前」新完成的任务保持待写——它们属于
    /// 下一轮 flush，不会被误标为已落盘。
    pub(crate) fn pending_result_ids(&self, workflow_id: &WorkflowId) -> Vec<TaskId> {
        self.dirty_results
            .get(workflow_id)
            .map(|set| set.iter().map(|entry| entry.key().clone()).collect())
            .unwrap_or_default()
    }

    /// 清除已成功落盘的结果标记。
    pub(crate) fn clear_result_dirty(&self, workflow_id: &WorkflowId, ids: &[TaskId]) {
        if let Some(set) = self.dirty_results.get(workflow_id) {
            for id in ids {
                set.remove(id);
            }
        }
    }

    /// 清除某工作流的全部结果待写标记。
    ///
    /// 终态打包结果已覆盖所有任务，分槽不再需要；下次 flush 不应再把它们
    /// 重新写出来。
    pub(crate) fn clear_all_result_dirty(&self, workflow_id: &WorkflowId) {
        self.dirty_results.remove(workflow_id);
    }

    /// 登记一次终态结算，返回因超出保留数而需要淘汰的工作流 ID。
    ///
    /// `retention == 0` 由调用方走立即淘汰分支，本方法只在 `retention > 0`
    /// 时调用；同一工作流重复结算不重复入队。
    pub(crate) fn record_completed(
        &self,
        workflow_id: WorkflowId,
        retention: usize,
    ) -> Vec<WorkflowId> {
        let mut order = self.completed_order.lock();
        if !order.seen.insert(workflow_id.clone()) {
            return Vec::new();
        }
        order.queue.push_back(workflow_id);
        evict_overflow(&mut order, retention)
    }

    /// 重启后用从快照加载的终态工作流重建淘汰顺序，返回立即超出保留数的 ID。
    ///
    /// 快照扫描顺序不确定，按 `workflow_id` 排序保证淘汰次序可复现；这是
    /// 「结算先后」在重启后不可精确重建时的确定性近似。
    pub(crate) fn seed_completed_order(
        &self,
        mut ids: Vec<WorkflowId>,
        retention: usize,
    ) -> Vec<WorkflowId> {
        ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        ids.dedup_by(|a, b| a.as_str() == b.as_str());
        let mut order = self.completed_order.lock();
        order.queue.clear();
        order.seen.clear();
        for id in ids {
            order.seen.insert(id.clone());
            order.queue.push_back(id);
        }
        if retention == 0 {
            return Vec::new();
        }
        evict_overflow(&mut order, retention)
    }

    /// 淘汰前留存终态摘要，使 `state_summary` 在 slot 消失后仍能返回终态。
    pub(crate) fn record_evicted_summary(
        &self,
        workflow_id: WorkflowId,
        summary: WorkflowStateSummary,
    ) {
        let mut order = self.terminal_summary_order.lock();
        if !self.terminal_summaries.contains_key(&workflow_id) {
            order.push_back(workflow_id.clone());
        }
        self.terminal_summaries.insert(workflow_id, summary);
        while order.len() > TERMINAL_SUMMARY_KEEP {
            if let Some(old) = order.pop_front() {
                self.terminal_summaries.remove(&old);
            }
        }
    }

    pub(crate) fn evicted_summary(&self, workflow_id: &WorkflowId) -> Option<WorkflowStateSummary> {
        self.terminal_summaries
            .get(workflow_id)
            .map(|entry| entry.clone())
    }

    pub(crate) fn active_workflow_ids(&self) -> Vec<WorkflowId> {
        self.active_inventory.snapshot().ids.clone()
    }

    /// 标记活跃清单已变化（终态收尾等直接改 execution 状态的路径调用）。
    pub(crate) fn bump_active_inventory(&self) {
        self.active_inventory.bump();
    }

    pub(crate) fn expired_workflow_ids(&self) -> Vec<WorkflowId> {
        self.slots
            .iter()
            .filter(|entry| {
                let slot = entry.value().read();
                !slot.execution.is_terminal() && slot.execution.is_expired()
            })
            .map(|entry| entry.key().clone())
            .collect()
    }
}
