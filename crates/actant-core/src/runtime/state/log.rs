//! EventLog 抽象 — State 四盒之一的事件溯源层。
//!
//! 提供按 topic 分区的 append-only 事件流，支持：
//! - 追加事件（带 HLC 时间戳与 topic 内序列号）
//! - 按时间戳/序列号读取后续事件
//! - 读取最新事件
//!
//! 底层基于 `LmdbStore`（LMDB），事件 ID 全局唯一且可排序。

#[cfg(any(test, feature = "test-support"))]
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use crate::common::{ActantError, Result};
use crate::runtime::state::{HybridLogicalClock, LmdbStore};

/// 事件分页读取的页大小。一次读事务只覆盖一页，避免长读事务长时间
/// 阻止 COW 旧页回收；结果集仍按调用方接口整体返回。
const EVENT_PAGE_SIZE: usize = 256;

/// topic 最大序号的持久化前缀。
///
/// 与事件条目在同一个写事务中更新，重启时无需扫描全部事件即可恢复序号。
const SEQ_KEY_PREFIX: &str = "meta:event_seq:";

/// 隐藏 topic 的序号元数据前缀。
///
/// `hide_topic` 把 seq 键**移入**该前缀而非删除：重启时装载这些键，使
/// 同 id 重用时序号继续单调、时钟下界仍覆盖隐藏 topic 的历史事件（否则
/// 回拨时钟会让新事件键排进旧代事件中间，破坏审计序与恢复期代际判定）。
/// 该前缀不参与 `list_topics` 的 topic 扫描，隐藏语义不受影响。
const HIDDEN_SEQ_KEY_PREFIX: &str = "meta:event_seq_hidden:";

/// 启动恢复产物：每 topic 的已分配序号下界 + 已持久化的最大事件 ID
/// （后者作为 HLC 下界）。
type RecoveredState = (DashMap<String, Arc<AtomicU64>>, Option<EventId>);

/// 事件唯一标识。
///
/// 由 HLC 时间戳与 topic 内序列号组成，保证同一 topic 内严格有序。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EventId {
    pub timestamp: crate::runtime::state::HlcTimestamp,
    pub sequence: u64,
}

/// 单条日志记录。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub id: EventId,
    pub topic: String,
    pub payload: Vec<u8>,
}

/// 序列化视图：`payload` 借用调用方字节，避免为 `LogEntry` 再复制一份。
///
/// 字段顺序与 [`LogEntry`] 完全一致，postcard 输出与 owned 版本字节相同，
/// 读取侧仍按 `LogEntry` 解码。大结果事件（`TaskCompleted`）因此少一次
/// 全量拷贝。
#[derive(Serialize)]
struct LogEntryRef<'a> {
    id: EventId,
    topic: &'a str,
    payload: &'a [u8],
}

/// EventLog 抽象。
///
/// 实现必须是线程安全且支持并发的。
pub trait EventLog: Send + Sync + 'static {
    /// 追加一条事件到指定 topic，返回全局唯一事件 ID。
    ///
    /// **同步是刻意的，不要改成 `async fn`**，两条理由：
    ///
    /// 1. 返回的 [`EventId`] 会被调用方立刻记为持久化水位
    ///    （`Orchestrator::log_event` → `record_event_seq`，随后用于
    ///    `trim_absorbed` 与重放上界）。把落盘推迟到后台线程就等于让水位越过
    ///    尚未持久化的事件，崩溃恢复后重放会缺一段历史。
    /// 2. 调用方里存在**无法 await 的同步路径**：`signal_wait_point` 由绑定层
    ///    以 `#[pymethods] fn`（非 async）调用，再向下走到 `log_event`。改成
    ///    async 只能靠 `block_on` 兜底，在 tokio 上下文内调用会直接 panic。
    ///
    /// 因此阻塞成本（默认 `SyncMode::Sync` 下每次 append 一次 fsync）不走
    /// `spawn_blocking`，而是由 `StoreConfig::sync_mode` 这个既有旋钮调节。
    fn append(&self, topic: &str, payload: &[u8]) -> Result<EventId>;

    /// 读取指定 topic 在 `after` 之后的所有事件。
    ///
    /// `after = None` 表示从头读取。返回按 [`EventId`] 升序；同一 topic 内
    /// `sequence` 随返回顺序严格递增（`append` 的 tick 与取号在同一临界区）。
    fn read_after(&self, topic: &str, after: Option<&EventId>) -> Result<Vec<LogEntry>>;

    /// 原子追加一批事件（可跨 topic）。
    ///
    /// 用于把一次结果结算产生的全部 journal 事件合并成一次落盘：同一工作流
    /// 的 `TaskCompleted` + 工作流终态事件共用一个写事务，`SyncMode::Sync`
    /// 下只付一次 fsync。跨 topic 时按 topic 字典序取提交锁，避免两个批量
    /// 提交互相等待形成死锁；整批事件与各 topic 的序号元数据同事务提交，
    /// 崩溃后不存在「部分事件可见」。
    ///
    /// 实现必须是单事务或单锁——逐条 `append` 的“分别可见”语义会让恢复
    /// 重放出半个 DAG / 半个终态，故不提供默认实现。
    fn append_events(&self, events: &[(&str, &[u8])]) -> Result<Vec<EventId>>;

    /// 列出已有事件的 topic（按字典序）。
    ///
    /// 用于恢复期从 journal 发现「快照缺失但事件已落盘」的工作流：
    /// journal-first 提交在写快照前崩溃时，只有 topic 能证明工作流存在。
    fn list_topics(&self) -> Result<Vec<String>>;

    /// 裁剪**已被快照吸收**的历史：`up_to` 通常取持久化水位。
    ///
    /// 删除 `id <= up_to` 的条目中最旧的若干条，使该区间至多保留 `keep` 条；
    /// **`up_to` 之后的条目永不裁剪**——它们是重放所需的增量
    /// （`replay_events_after_watermarks` 读的就是这一段）。
    ///
    /// 返回实际删除条数。`keep == 0` 表示不裁剪（保守默认）。
    ///
    /// 实现可缓存 per-topic 裁剪游标，只扫描新吸收事件与待删区间；语义不变。
    ///
    /// 这是事件历史唯一的留存机制：
    /// 只增不删会让长跑工作流的历史无限增长，但按"保留最近 N 条"裁剪会破坏
    /// 重放，故裁剪上界必须是水位。
    fn trim_absorbed(&self, topic: &str, up_to: &EventId, keep: usize) -> Result<usize>;

    /// 把 topic 从 [`EventLog::list_topics`] 的结果中隐藏，**保留其事件数据**。
    ///
    /// 已淘汰的工作流不应再被恢复期的 topic 扫描发现；但工作流 journal
    /// 是审计面，仍要能按 topic 直读。实现只需让 `list_topics` 不再返回该
    /// topic，`read_after` / `latest` 行为不变。
    fn hide_topic(&self, topic: &str) -> Result<()>;
}

/// 单个 topic 的增量裁剪游标。
///
/// 裁剪只需处理“新被快照吸收”的事件与“超出 keep 的最旧一段”，因此记录三个
/// 边界即可把每次 flush 的全量扫描降为 O(新增事件 + 待删事件)：
///
/// - `scanned_through`：已计入 `absorbed` 的最后一个事件键；
/// - `deleted_through`：已删除区间的最右键；
/// - `last_up_to`：上次处理的水位键，水位不前进时直接跳过。
///
/// 仅进程内有效：重启后首次裁剪会回退成一次全量扫描，之后恢复增量。
#[derive(Default)]
struct TrimState {
    scanned_through: Option<String>,
    deleted_through: Option<String>,
    last_up_to: Option<String>,
    /// 已吸收且仍保留的事件数（`id <=` 上次水位）。
    absorbed: usize,
    /// 上次使用的保留条数。配置不变时用于快速跳过重复水位；变化时需重算。
    keep: usize,
}

/// 基于 LMDB `LmdbStore` 的 EventLog 实现。
///
/// `sequences` / `commit_locks` / `trim_states` 的条目数随**不同 topic 数**增长：
/// 淘汰工作流只 `hide_topic`、不删计数器——历史事件按设计仍可查询，单独删
/// 计数器会让同一 `workflow_id` 复用时序号从 1 重新开始并与保留事件冲突。
/// 需要回收时必须“历史 + 计数器”整体按 TTL 删除，而不是只删这些表。
///
/// 启动恢复的上界随 topic 数线性：`recover_state` 全量扫描 seq / hidden seq
/// 两张前缀表，`max_recovered_event` 对每个 topic 做一次 `scan_prefix_last`
///（LMDB 反向 seek，O(log n)）。十万级 topic 的节点启动会多出秒级成本——
/// 这是历史保留语义的固有代价；不做全局 max 元数据键（跨 topic 并发 append
/// 无法原子取 max，低估 HLC 水位会引入 EventId 碰撞，比有界的启动成本更糟）。
pub struct LmdbEventLog {
    store: LmdbStore,
    clock: HybridLogicalClock,
    /// 每个 topic 的**已分配**序列号下界。值用原子计数器承载，取号只做一次
    /// 原子自增，不与 LMDB 提交共享临界区。
    sequences: DashMap<String, Arc<AtomicU64>>,
    /// 每个 topic 的提交锁：meta 写入取号后、put_batch 前重新在锁内读取
    /// 计数器，保证并发提交乱序时 meta 仍单调不减（详见 `append`）。
    /// 只串行化同 topic 的提交 IO，不同 topic 互不影响。
    commit_locks: DashMap<String, Arc<parking_lot::Mutex<()>>>,
    /// 每个 topic 的增量裁剪游标。只串行化同 topic 的裁剪扫描，不阻塞 append
    /// （LMDB 读事务与写事务由 MVCC 隔离）。
    trim_states: DashMap<String, Arc<parking_lot::Mutex<TrimState>>>,
}

impl LmdbEventLog {
    /// 打开或创建基于给定 `LmdbStore` 的 EventLog。
    ///
    /// 启动时扫描已持久化的事件，恢复每个 topic 的最大序列号，
    /// 防止跨重启追加同 topic 事件时 sequence 回绕导致 EventId 冲突。
    /// 序号元数据的 IO 级读取失败上抛为 `Err`：序号与 HLC 下界若静默丢失，
    /// 时钟回拨时新事件键会排进旧事件中间并覆盖旧事件，打开失败比带病运行安全。
    pub(crate) fn new(store: LmdbStore) -> Result<Self> {
        let (sequences, max_event) = Self::recover_state(&store)?;
        let clock = HybridLogicalClock::new();
        if let Some(id) = max_event {
            // 物理时钟可能在重启间回拨；用已持久化的最大事件 ID 建立下界，
            // 避免新事件排在重放水位之前而被 read_after 永久跳过。
            clock.restore(id.timestamp);
        }
        Ok(Self {
            store,
            clock,
            sequences,
            commit_locks: DashMap::new(),
            trim_states: DashMap::new(),
        })
    }

    /// 返回指定 topic 的事件总数（仅用于测试/调试）。
    ///
    /// 仅测试构建编译（本 crate 单测或 `test-support` feature）：生产观测
    /// 走指标与 journal 游标，不遍历计数。
    #[cfg(any(test, feature = "test-support"))]
    pub fn count(&self, topic: &str) -> Result<usize> {
        let prefix = Self::prefix(topic);
        let mut cursor: Option<String> = None;
        let mut count = 0usize;
        loop {
            let page =
                self.store
                    .scan_prefix_keys_page(&prefix, cursor.as_deref(), EVENT_PAGE_SIZE)?;
            let Some(last_key) = page.last() else {
                break;
            };
            count += page.len();
            cursor = Some(last_key.clone());
            if page.len() < EVENT_PAGE_SIZE {
                break;
            }
        }
        Ok(count)
    }

    /// 恢复序号元数据与已持久化的最大事件 ID。
    ///
    /// 序号与事件条目同事务写入 `meta:event_seq:{topic}`，因此启动成本是
    /// O(topic 数) 次读取 + 每个 topic 一次反向扫描，不扫描全量事件。
    /// 缺少元数据的 topic 不在启动期补齐：`append` 会为其从 1 重新取号，
    /// 而键布局以 HLC 墙钟开头，序号不参与时间序，故不影响 `read_after`。
    ///
    /// IO 级扫描失败（`scan_prefix` 的 `Err`）上抛使打开失败（fail-fast）：
    /// 序号元数据全丢 + HLC 下界丢失会让时钟回拨时新事件键覆盖旧事件。
    /// 单个条目损坏（8 字节解析失败）保持 warn-and-skip——数据损坏容错
    /// 与 IO 故障是两类失败，前者不该放大为整库不可用。
    fn recover_state(store: &LmdbStore) -> Result<RecoveredState> {
        let sequences = DashMap::new();
        let entries = store.scan_prefix(SEQ_KEY_PREFIX)?;
        for (key, value) in entries {
            let Some(topic) = key.strip_prefix(SEQ_KEY_PREFIX) else {
                continue;
            };
            match <[u8; 8]>::try_from(value.as_slice()) {
                Ok(raw) => {
                    sequences.insert(
                        topic.to_string(),
                        Arc::new(AtomicU64::new(u64::from_le_bytes(raw))),
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        key = %key,
                        len = value.len(),
                        "ignoring corrupt event sequence meta entry"
                    );
                }
            }
        }

        // 隐藏 topic 的序号元数据：hide_topic 把 seq 键移入 hidden 命名空间。
        // 装载进 sequences 使同 id 重用时序号继续单调，并让
        // `max_recovered_event` 的时钟下界覆盖其历史事件。正常键优先
        //（append 重写后两键并存时，正常键是较新者）。
        let hidden_entries = store.scan_prefix(HIDDEN_SEQ_KEY_PREFIX)?;
        for (key, value) in hidden_entries {
            let Some(topic) = key.strip_prefix(HIDDEN_SEQ_KEY_PREFIX) else {
                continue;
            };
            if sequences.contains_key(topic) {
                continue;
            }
            match <[u8; 8]>::try_from(value.as_slice()) {
                Ok(raw) => {
                    sequences.insert(
                        topic.to_string(),
                        Arc::new(AtomicU64::new(u64::from_le_bytes(raw))),
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        key = %key,
                        len = value.len(),
                        "ignoring corrupt hidden event sequence meta entry"
                    );
                }
            }
        }

        let max_event = Self::max_recovered_event(store, &sequences)?;
        Ok((sequences, max_event))
    }

    /// 读取每个已知 topic 的最后一条事件，取全局最大 `EventId`。
    ///
    /// 事件键以 topic 开头，无法用一次全局反向扫描得到时间上的最大值，
    /// 因此按 topic 逐个 `scan_prefix_last`。topic 数远小于事件数，成本可控。
    /// 反向扫描的 IO 失败上抛：跳过会让 HLC 下界低估，时钟回拨时新事件键
    /// 排进旧事件中间（与 `recover_state` 同一口径）。
    fn max_recovered_event(
        store: &LmdbStore,
        sequences: &DashMap<String, Arc<AtomicU64>>,
    ) -> Result<Option<EventId>> {
        let mut max_event: Option<EventId> = None;
        for entry in sequences.iter() {
            let topic = entry.key();
            if let Some((_, value)) = store.scan_prefix_last(&Self::prefix(topic))? {
                match postcard::from_bytes::<LogEntry>(&value) {
                    Ok(event) => {
                        if max_event.map(|current| event.id > current).unwrap_or(true) {
                            max_event = Some(event.id);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            topic = %topic,
                            error = %e,
                            "ignoring corrupt event while restoring HLC floor"
                        );
                    }
                }
            }
        }
        Ok(max_event)
    }

    fn seq_key(topic: &str) -> String {
        format!("{SEQ_KEY_PREFIX}{topic}")
    }

    fn hidden_seq_key(topic: &str) -> String {
        format!("{HIDDEN_SEQ_KEY_PREFIX}{topic}")
    }

    /// 事件键：`event:{topic 字节数}:{topic}:{ts}:{logical}:{seq}`。
    ///
    /// topic 带长度前缀而不是只用 `:` 分隔：topic 允许任意字符（工作流 id
    /// 可以是 `tenant:job` 这类外部标识），若拿 `event:{topic}:` 做前缀扫描，
    /// topic `a` 会读进 topic `a:b` 的事件（前者是后者的字符串前缀）。
    /// 长度前缀让每个 topic 的键空间互不包含。
    fn key(topic: &str, id: &EventId) -> String {
        format!(
            "event:{}:{}:{:016x}:{:08x}:{:016x}",
            topic.len(),
            topic,
            id.timestamp.wall_time(),
            id.timestamp.logical(),
            id.sequence
        )
    }

    fn prefix(topic: &str) -> String {
        format!("event:{}:{}:", topic.len(), topic)
    }
}

impl EventLog for LmdbEventLog {
    fn append(&self, topic: &str, payload: &[u8]) -> Result<EventId> {
        if topic.is_empty() {
            return Err(ActantError::Config("event topic must not be empty".into()));
        }

        // 同一 topic 的「tick + 取号 + 提交」必须原子：事件键按时间戳排序，
        // 若两线程在 tick 与取号之间交错，journal 顺序会与 sequence 顺序相反，
        // 依赖 seq 单调的消费者（SSE 去重、增量游标）会漏事件。
        // 锁只按 topic 串行化；tick 的全局 HLC 锁本身很短，不同 topic 仍可并行。
        let commit_lock = self
            .commit_locks
            .entry(topic.to_string())
            .or_default()
            .clone();
        let _commit = commit_lock.lock();

        let timestamp = self.clock.tick();
        let counter = self
            .sequences
            .entry(topic.to_string())
            .or_insert_with(|| Arc::new(AtomicU64::new(0)))
            .clone();
        let sequence = counter.fetch_add(1, Ordering::SeqCst) + 1;
        let id = EventId {
            timestamp,
            sequence,
        };
        let key = Self::key(topic, &id);
        let value = postcard::to_allocvec(&LogEntryRef { id, topic, payload })
            .map_err(|e| ActantError::Serialization(e.to_string()))?;
        // meta 写「当前已分配的最大序号」而非本次序号：并发下较小的序号可能后
        // 提交，若写自己的序号会让 meta 回退，重启后重复分配。写入已分配上界后
        // meta 单调不减；崩溃时最多留下序号空洞（不冲突，读取按 key 前缀扫描）。
        let allocated_floor = counter.load(Ordering::SeqCst).max(sequence);
        // 事件条目与序号元数据在同一事务提交：崩溃时不会出现事件已落盘
        // 但序号未推进，重启后重复分配同一 sequence。
        self.store.put_batch(&[
            (key, value),
            (Self::seq_key(topic), allocated_floor.to_le_bytes().to_vec()),
        ])?;
        Ok(id)
    }

    fn append_events(&self, events: &[(&str, &[u8])]) -> Result<Vec<EventId>> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        if events.iter().any(|(topic, _)| topic.is_empty()) {
            return Err(ActantError::Config("event topic must not be empty".into()));
        }

        // 跨 topic 批量提交必须按字典序取锁：两个批量若以相反顺序拿锁会
        // 互相等待。持锁期间对应 topic 的 tick、取号与提交都在本函数内，
        // 键序与 sequence 序不会因并发 append 而相反。
        let mut topics: Vec<&str> = events.iter().map(|(topic, _)| *topic).collect();
        topics.sort_unstable();
        topics.dedup();
        let lock_arcs: Vec<Arc<parking_lot::Mutex<()>>> = topics
            .iter()
            .map(|topic| {
                self.commit_locks
                    .entry((*topic).to_string())
                    .or_default()
                    .clone()
            })
            .collect();
        let _guards: Vec<_> = lock_arcs.iter().map(|lock| lock.lock()).collect();

        // 已持锁：同 topic 不会再有并发取号，直接以内存计数器为起点顺序递增。
        let mut counters: std::collections::BTreeMap<&str, Arc<AtomicU64>> =
            std::collections::BTreeMap::new();
        let mut next: std::collections::BTreeMap<&str, u64> = std::collections::BTreeMap::new();
        for topic in &topics {
            let counter = self
                .sequences
                .entry((*topic).to_string())
                .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                .clone();
            next.insert(*topic, counter.load(Ordering::SeqCst));
            counters.insert(*topic, counter);
        }

        let mut ids = Vec::with_capacity(events.len());
        let mut batch = Vec::with_capacity(events.len() + topics.len());
        for (topic, payload) in events {
            let Some(sequence) = next.get_mut(*topic) else {
                return Err(ActantError::Internal(
                    "event topic missing from the locked batch".into(),
                ));
            };
            *sequence += 1;
            let id = EventId {
                timestamp: self.clock.tick(),
                sequence: *sequence,
            };
            let value = postcard::to_allocvec(&LogEntryRef { id, topic, payload })
                .map_err(|e| ActantError::Serialization(e.to_string()))?;
            batch.push((Self::key(topic, &id), value));
            ids.push(id);
        }
        // 各 topic 的序号元数据与事件条目同事务提交：崩溃后不存在“部分事件
        // 可见”或“事件落盘但序号未推进”。
        for topic in &topics {
            let Some(sequence) = next.get(topic) else {
                continue;
            };
            if let Some(counter) = counters.get(topic) {
                counter.store(*sequence, Ordering::SeqCst);
            }
            batch.push((Self::seq_key(topic), sequence.to_le_bytes().to_vec()));
        }
        self.store.put_batch(&batch)?;
        Ok(ids)
    }

    fn read_after(&self, topic: &str, after: Option<&EventId>) -> Result<Vec<LogEntry>> {
        let prefix = Self::prefix(topic);
        let mut cursor = after.map(|id| Self::key(topic, id));
        let mut result = Vec::new();
        loop {
            let page = self
                .store
                .scan_prefix_page(&prefix, cursor.as_deref(), EVENT_PAGE_SIZE)?;
            let Some((last_key, _)) = page.last() else {
                break;
            };
            cursor = Some(last_key.clone());

            for (_, value) in &page {
                let entry: LogEntry = postcard::from_bytes(value)
                    .map_err(|e| ActantError::Serialization(e.to_string()))?;
                result.push(entry);
            }
            if page.len() < EVENT_PAGE_SIZE {
                break;
            }
        }
        Ok(result)
    }

    fn list_topics(&self) -> Result<Vec<String>> {
        let mut topics: Vec<String> = self
            .store
            .scan_prefix(SEQ_KEY_PREFIX)?
            .into_iter()
            .filter_map(|(key, _)| key.strip_prefix(SEQ_KEY_PREFIX).map(str::to_string))
            .collect();
        topics.sort();
        topics.dedup();
        Ok(topics)
    }

    fn trim_absorbed(&self, topic: &str, up_to: &EventId, keep: usize) -> Result<usize> {
        if keep == 0 {
            return Ok(0);
        }
        let prefix = Self::prefix(topic);
        let up_to_key = Self::key(topic, up_to);
        let trim_lock = self
            .trim_states
            .entry(topic.to_string())
            .or_default()
            .clone();
        let mut trim = trim_lock.lock();

        // 水位未前进且 keep 未变化：没有新事件被吸收，也不需要重新统计/删除。
        let up_to_unchanged = trim
            .last_up_to
            .as_deref()
            .is_some_and(|last| last >= up_to_key.as_str());
        if up_to_unchanged && trim.keep == keep {
            return Ok(0);
        }
        // 水位回退但 keep 变化：不能拿更晚的吸收集合去裁剪更早的水位。
        if trim
            .last_up_to
            .as_deref()
            .is_some_and(|last| last > up_to_key.as_str())
        {
            return Ok(0);
        }

        // 1) 只统计新吸收的事件（只读 key，不加载 payload），从上次边界继续。
        let mut cursor = trim.scanned_through.clone();
        let mut absorbed = trim.absorbed;
        'scan: loop {
            let page =
                self.store
                    .scan_prefix_keys_page(&prefix, cursor.as_deref(), EVENT_PAGE_SIZE)?;
            if page.is_empty() {
                break;
            }
            let page_len = page.len();
            for key in page {
                // 事件键按 EventId 字典序排列；越过水位即停止，且不推进
                // `scanned_through`，留给下次水位前进时重新统计。
                if key.as_str() > up_to_key.as_str() {
                    break 'scan;
                }
                absorbed += 1;
                cursor = Some(key);
            }
            if page_len < EVENT_PAGE_SIZE {
                break;
            }
        }
        trim.scanned_through = cursor;
        trim.absorbed = absorbed;

        let excess = absorbed.saturating_sub(keep);
        if excess == 0 {
            trim.keep = keep;
            trim.last_up_to = Some(up_to_key);
            return Ok(0);
        }

        // 2) 从上次删除边界向后收集最旧的 `excess` 个 key，单事务区间删除。
        let mut delete_cursor = trim.deleted_through.clone();
        let mut keys: Vec<String> = Vec::with_capacity(excess.min(EVENT_PAGE_SIZE));
        'collect: loop {
            let page = self.store.scan_prefix_keys_page(
                &prefix,
                delete_cursor.as_deref(),
                EVENT_PAGE_SIZE,
            )?;
            if page.is_empty() {
                break;
            }
            let page_len = page.len();
            let page_last = page.last().cloned();
            for key in page {
                keys.push(key);
                if keys.len() == excess {
                    break 'collect;
                }
            }
            if page_len < EVENT_PAGE_SIZE {
                break;
            }
            delete_cursor = page_last;
        }

        let deleted = keys.len();
        if deleted == 0 {
            // 统计与实际条目不一致（只可能来自外部直接删数据）：重置游标，
            // 下次按全量扫描自愈，避免带着虚高计数反复空转。
            *trim = TrimState::default();
            return Ok(0);
        }
        let cutoff = &keys[deleted - 1];
        self.store.delete_range(&prefix, cutoff)?;
        trim.deleted_through = Some(cutoff.clone());
        trim.absorbed = absorbed - deleted;
        trim.keep = keep;
        trim.last_up_to = Some(up_to_key);
        Ok(deleted)
    }

    fn hide_topic(&self, topic: &str) -> Result<()> {
        // 与 append / append_events 持同一把 per-topic 提交锁：append 在锁内
        // 同事务写「事件 + 正常 seq 键」，hide 若不持锁而拆两步（写 hidden 键、
        // 删正常键），第二步 delete 可能删掉并发 append 刚写下的**新** seq 键
        // ——重启后只能从过期的 hidden 键恢复序号，同 id 重用时序号回退并
        // 与新代事件冲突。锁内两步之间不可能插入 append，交错窗口闭合。
        //
        // list_topics 从 SEQ 键扫描，把该键**移入** hidden 命名空间即可让
        // topic 退出恢复期的扫描结果；事件条目全部保留，审计面仍可按 topic
        // 直读。不能直接删除 seq 键：重启恢复的快路径只装载 seq 元数据，
        // 删除会让同 id 重用时序号从 1 重新计数（违背既有恢复契约），且
        // 时钟下界不再覆盖该 topic 的历史事件——回拨时钟时新事件键会排进
        // 旧代事件中间。先写 hidden 键再删正常键：两步之间崩溃时两键并存，
        // 恢复装载以正常键优先，序号不丢。同 id 重用的 append 重写正常
        // seq 键后，残留的 hidden 键被恢复装载的优先级自然覆盖，无害。
        let commit_lock = self
            .commit_locks
            .entry(topic.to_string())
            .or_default()
            .clone();
        let _commit = commit_lock.lock();
        let sequence = self
            .sequences
            .get(topic)
            .map(|counter| counter.load(Ordering::SeqCst))
            .unwrap_or(0);
        self.store
            .put_batch(&[(Self::hidden_seq_key(topic), sequence.to_le_bytes().to_vec())])?;
        self.store.delete(&Self::seq_key(topic))?;
        Ok(())
    }
}

/// 内存实现的 EventLog，仅用于测试（随 `test-support` feature 或 crate 内
/// 测试编译；生产路径的事件日志由 [`Store`] 承载）。
#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct MemoryEventLog {
    inner: std::sync::Arc<parking_lot::Mutex<HashMap<String, Vec<LogEntry>>>>,
    clock: HybridLogicalClock,
    sequences: std::sync::Arc<parking_lot::Mutex<HashMap<String, u64>>>,
    /// 已淘汰 topic：仍有事件数据，但不再出现在 `list_topics` 中。
    hidden: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// 批量写入（`append_events`）被调用的次数。
    ///
    /// 批量写入是「N 节点图一次 fsync」的唯一可观测代理：测试用它区分
    /// 「一次原子批次」与「逐条 append」——两者事件内容相同，只有落盘次数不同。
    batch_appends: std::sync::atomic::AtomicUsize,
}

#[cfg(any(test, feature = "test-support"))]
impl MemoryEventLog {
    /// 返回指定 topic 的事件总数（仅用于测试/调试）。
    pub fn count(&self, topic: &str) -> Result<usize> {
        let inner = self.inner.lock();
        Ok(inner.get(topic).map(|v| v.len()).unwrap_or(0))
    }

    /// `append_events` 的调用次数（测试用：验证整图提交只落一个批次）。
    pub fn batch_appends(&self) -> usize {
        self.batch_appends.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl EventLog for MemoryEventLog {
    fn append(&self, topic: &str, payload: &[u8]) -> Result<EventId> {
        if topic.is_empty() {
            return Err(ActantError::Config("event topic must not be empty".into()));
        }
        // 与 LMDB 实现对齐：追加会重新写出 topic 的序号元数据，因此同一
        // workflow_id 被重用时 topic 必须重新出现在 list_topics 中。
        self.hidden.lock().remove(topic);
        // tick 与取号必须在同一临界区，push 也在其中：MemoryEventLog 的
        // `read_after` 返回 Vec 顺序，必须与 EventId 顺序一致（trim 也依赖
        // “追加顺序即升序”）。
        let mut seqs = self.sequences.lock();
        let timestamp = self.clock.tick();
        let next = seqs.get(topic).copied().unwrap_or(0) + 1;
        seqs.insert(topic.to_string(), next);
        let id = EventId {
            timestamp,
            sequence: next,
        };
        let entry = LogEntry {
            id,
            topic: topic.to_string(),
            payload: payload.to_vec(),
        };
        let mut inner = self.inner.lock();
        inner.entry(topic.to_string()).or_default().push(entry);
        Ok(id)
    }

    fn read_after(&self, topic: &str, after: Option<&EventId>) -> Result<Vec<LogEntry>> {
        let inner = self.inner.lock();
        let entries = inner.get(topic).cloned().unwrap_or_default();
        Ok(match after {
            Some(after_id) => entries.into_iter().filter(|e| e.id > *after_id).collect(),
            None => entries,
        })
    }

    fn append_events(&self, events: &[(&str, &[u8])]) -> Result<Vec<EventId>> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        if events.iter().any(|(topic, _)| topic.is_empty()) {
            return Err(ActantError::Config("event topic must not be empty".into()));
        }
        self.batch_appends
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // 锁序与 append 一致：hidden → sequences → inner。
        {
            let mut hidden = self.hidden.lock();
            for (topic, _) in events {
                hidden.remove(*topic);
            }
        }
        let mut seqs = self.sequences.lock();
        let mut inner = self.inner.lock();
        let mut ids = Vec::with_capacity(events.len());
        for (topic, payload) in events {
            let next = seqs.get(*topic).copied().unwrap_or(0) + 1;
            seqs.insert((*topic).to_string(), next);
            let id = EventId {
                timestamp: self.clock.tick(),
                sequence: next,
            };
            inner
                .entry((*topic).to_string())
                .or_default()
                .push(LogEntry {
                    id,
                    topic: (*topic).to_string(),
                    payload: payload.to_vec(),
                });
            ids.push(id);
        }
        Ok(ids)
    }

    fn list_topics(&self) -> Result<Vec<String>> {
        let hidden = self.hidden.lock();
        let mut topics: Vec<String> = self
            .inner
            .lock()
            .keys()
            .filter(|topic| !hidden.contains(topic.as_str()))
            .cloned()
            .collect();
        topics.sort();
        Ok(topics)
    }

    fn trim_absorbed(&self, topic: &str, up_to: &EventId, keep: usize) -> Result<usize> {
        if keep == 0 {
            return Ok(0);
        }
        let mut inner = self.inner.lock();
        let Some(entries) = inner.get_mut(topic) else {
            return Ok(0);
        };
        // 追加顺序即升序，前面的最旧。
        let absorbed = entries.iter().filter(|e| e.id <= *up_to).count();
        let excess = absorbed.saturating_sub(keep);
        if excess == 0 {
            return Ok(0);
        }
        entries.drain(..excess);
        Ok(excess)
    }

    fn hide_topic(&self, topic: &str) -> Result<()> {
        self.hidden.lock().insert(topic.to_string());
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/state/log.rs"]
mod tests;
