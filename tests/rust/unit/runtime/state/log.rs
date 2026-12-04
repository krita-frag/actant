//! Unit tests extracted from `src/runtime/state/log.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use tempfile::tempdir;

#[test]
fn lmdb_event_log_satisfies_contract() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();
    crate::test_support::assert_event_log_contract(&log, "contract-topic");
}

#[test]
fn lmdb_event_log_append_and_read() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    let id1 = log.append("workflow", b"e1").unwrap();
    let id2 = log.append("workflow", b"e2").unwrap();

    assert!(id2 > id1);
    let entries = log.read_after("workflow", None).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].payload, b"e1");
    assert_eq!(entries[1].payload, b"e2");
}

#[test]
fn lmdb_event_log_read_after_filters() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    let id1 = log.append("task", b"a").unwrap();
    log.append("task", b"b").unwrap();
    log.append("task", b"c").unwrap();

    let entries = log.read_after("task", Some(&id1)).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].payload, b"b");
    assert_eq!(entries[1].payload, b"c");
}

#[test]
fn lmdb_event_log_topics_isolated() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    log.append("a", b"1").unwrap();
    log.append("b", b"2").unwrap();

    assert_eq!(log.count("a").unwrap(), 1);
    assert_eq!(log.count("b").unwrap(), 1);
    assert_eq!(log.count("c").unwrap(), 0);
}

#[test]
fn lmdb_event_log_append_events_across_topics_round_trips() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    let ids = log
        .append_events(&[("a", b"1"), ("b", b"2"), ("a", b"3")])
        .unwrap();
    assert_eq!(ids.len(), 3);
    assert!(ids[0] < ids[2], "同一 topic 内顺序必须与批次顺序一致");
    assert_eq!(log.count("a").unwrap(), 2);
    assert_eq!(log.count("b").unwrap(), 1);
    // 同一 topic 的两条事件序号连续（1、2），无空洞。
    assert_eq!(ids[0].sequence, 1);
    assert_eq!(ids[2].sequence, 2);
}

#[test]
fn memory_event_log_append_events_is_single_batch_and_rejects_invalid_atomically() {
    let log = MemoryEventLog::default();
    let ids = log.append_events(&[("a", b"1"), ("b", b"2")]).unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(log.batch_appends(), 1, "跨 topic 批次也只落一次");

    // 空 topic 在写入前整批拒绝，不留下半批事件。
    assert!(log.append_events(&[("a", b"x"), ("", b"y")]).is_err());
    assert_eq!(log.count("a").unwrap(), 1);
}

#[test]
fn memory_event_log_basic() {
    let log = MemoryEventLog::default();
    let id = log.append("x", b"y").unwrap();
    let entries = log.read_after("x", None).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, id);
}

#[test]
fn lmdb_event_log_sequence_recovers_across_reopen() {
    // 跨重启追加同 topic 事件时，sequence 必须从已持久化的最大值继续，
    // 而非从 0 重新计数，否则 EventId 可能与已有事件冲突。
    let dir = tempdir().unwrap();

    // 第一次打开：追加 3 条事件到 topic "wf"
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();
    let id1 = log.append("wf", b"e1").unwrap();
    let id2 = log.append("wf", b"e2").unwrap();
    let id3 = log.append("wf", b"e3").unwrap();
    assert_eq!(id1.sequence, 1);
    assert_eq!(id2.sequence, 2);
    assert_eq!(id3.sequence, 3);

    // 显式释放第一个 LMDB env，否则同路径重开会报 EnvAlreadyOpened
    drop(log);

    // 重新打开同一存储：sequence 应从 4 开始
    let store2 = LmdbStore::open(dir.path()).unwrap();
    let log2 = LmdbEventLog::new(store2).unwrap();
    let id4 = log2.append("wf", b"e4").unwrap();
    assert_eq!(
        id4.sequence, 4,
        "sequence must continue from persisted max, not reset to 1"
    );

    // read_after(id3) 应只返回新追加的事件
    let entries = log2.read_after("wf", Some(&id3)).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].payload, b"e4");
}

// ───────────────────────── 序号元数据与迁移 ─────────────────────────

#[test]
fn lmdb_event_log_restores_clock_above_persisted_events() {
    // 重启后 EventLog 必须用已持久化的最大事件 ID 建立 HLC 下界，
    // 否则新事件会排在重放水位之前而被永久跳过。
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();
    let id1 = log.append("wf", b"before").unwrap();
    drop(log);

    let store2 = LmdbStore::open(dir.path()).unwrap();
    let log2 = LmdbEventLog::new(store2).unwrap();
    let id2 = log2.append("wf", b"after").unwrap();

    assert!(
        id2 > id1,
        "restored clock must keep new events after the persisted watermark"
    );
    let entries = log2.read_after("wf", Some(&id1)).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].payload, b"after");
}

#[test]
fn lmdb_event_log_persists_sequence_metadata_atomically() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store.clone()).unwrap();

    let id = log.append("wf", b"e1").unwrap();
    let raw = store
        .get(&LmdbEventLog::seq_key("wf"))
        .unwrap()
        .expect("sequence metadata must be written together with the event");
    assert_eq!(raw, id.sequence.to_le_bytes().to_vec());
}

#[test]
fn lmdb_event_log_read_after_spans_pages() {
    let dir = tempdir().unwrap();
    let config = crate::common::StoreConfig {
        data_dir: None,
        sync_mode: crate::common::SyncMode::NoSync,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    let total = EVENT_PAGE_SIZE + 5;
    for i in 0..total {
        log.append("paged", format!("e{i}").as_bytes()).unwrap();
    }

    let entries = log.read_after("paged", None).unwrap();
    assert_eq!(entries.len(), total);
    assert_eq!(entries[0].payload, b"e0");
    assert_eq!(
        entries[total - 1].payload,
        format!("e{}", total - 1).into_bytes()
    );
    assert_eq!(log.count("paged").unwrap(), total);
}

#[test]
fn lmdb_event_log_trim_keeps_watermark_tail() {
    let dir = tempdir().unwrap();
    let config = crate::common::StoreConfig {
        data_dir: None,
        sync_mode: crate::common::SyncMode::NoSync,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    let ids: Vec<_> = (0..10)
        .map(|i| log.append("trim", format!("e{i}").as_bytes()).unwrap())
        .collect();
    let up_to = ids[5];
    let removed = log.trim_absorbed("trim", &up_to, 2).unwrap();
    assert_eq!(
        removed, 4,
        "only the excess oldest absorbed events are removed"
    );
    assert_eq!(log.count("trim").unwrap(), 6);

    let remaining = log.read_after("trim", None).unwrap();
    assert_eq!(remaining[0].payload, b"e4");
    assert_eq!(remaining.len(), 6);

    // 水位之后的条目永不裁剪。
    let all = log.read_after("trim", None).unwrap();
    assert_eq!(all.last().unwrap().payload, b"e9");
}

/// 增量裁剪：水位前进后只扫描新增事件与待删区间，行为与全量扫描一致。
#[test]
fn lmdb_event_log_trim_is_incremental_across_watermarks() {
    let dir = tempdir().unwrap();
    let config = crate::common::StoreConfig {
        data_dir: None,
        sync_mode: crate::common::SyncMode::NoSync,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    let ids: Vec<_> = (0..10)
        .map(|i| log.append("trim-inc", format!("e{i}").as_bytes()).unwrap())
        .collect();
    let up_to = ids[5];
    assert_eq!(log.trim_absorbed("trim-inc", &up_to, 2).unwrap(), 4);
    assert_eq!(log.count("trim-inc").unwrap(), 6);

    // 水位未前进：不扫描、不删除。
    assert_eq!(log.trim_absorbed("trim-inc", &up_to, 2).unwrap(), 0);
    assert_eq!(log.count("trim-inc").unwrap(), 6);

    let more: Vec<_> = (10..12)
        .map(|i| log.append("trim-inc", format!("e{i}").as_bytes()).unwrap())
        .collect();
    let up_to2 = *more.last().unwrap();
    // 上次保留的 e4/e5 + 新增的 e6..e11 共 8 条被吸收；keep=2 → 删除 e4..e9。
    assert_eq!(log.trim_absorbed("trim-inc", &up_to2, 2).unwrap(), 6);
    assert_eq!(log.count("trim-inc").unwrap(), 2);
    let remaining = log.read_after("trim-inc", None).unwrap();
    let payloads: Vec<&[u8]> = remaining
        .iter()
        .map(|entry| entry.payload.as_slice())
        .collect();
    assert_eq!(payloads, vec![b"e10".as_slice(), b"e11".as_slice()]);
}

/// 已吸收数量未超过 keep 时不删除，但计数必须跨水位累计。
#[test]
fn lmdb_event_log_trim_counts_across_watermarks_without_deleting() {
    let dir = tempdir().unwrap();
    let config = crate::common::StoreConfig {
        data_dir: None,
        sync_mode: crate::common::SyncMode::NoSync,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    let ids: Vec<_> = (0..3)
        .map(|i| {
            log.append("trim-count", format!("e{i}").as_bytes())
                .unwrap()
        })
        .collect();
    assert_eq!(log.trim_absorbed("trim-count", &ids[2], 5).unwrap(), 0);
    assert_eq!(log.count("trim-count").unwrap(), 3);

    let more: Vec<_> = (3..6)
        .map(|i| {
            log.append("trim-count", format!("e{i}").as_bytes())
                .unwrap()
        })
        .collect();
    // 累计 6 条被吸收，keep=5 → 只删除最旧 1 条。
    assert_eq!(log.trim_absorbed("trim-count", &more[2], 5).unwrap(), 1);
    assert_eq!(log.count("trim-count").unwrap(), 5);
    let remaining = log.read_after("trim-count", None).unwrap();
    assert_eq!(remaining[0].payload, b"e1");
}

/// 隐藏 topic 跨重启：hide_topic 把 seq 元数据移入 hidden 命名空间，
/// 重启后同 id 重用的序号必须继续单调、时钟下界必须覆盖隐藏期间写入的
/// 历史事件（否则回拨时钟会让新事件键排进旧代事件中间，破坏审计序）。
#[test]
fn lmdb_event_log_hidden_topic_sequence_and_clock_recover_across_reopen() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();
    let id1 = log.append("wf-hidden", b"e1").unwrap();
    let id2 = log.append("wf-hidden", b"e2").unwrap();
    assert_eq!(id1.sequence, 1);
    let max_wall_time = id2.timestamp.wall_time();
    log.hide_topic("wf-hidden").unwrap();
    assert!(
        !log.list_topics()
            .unwrap()
            .contains(&"wf-hidden".to_string()),
        "hide_topic 后 topic 不得出现在 list_topics"
    );
    // 审计面不受隐藏影响。
    assert_eq!(log.read_after("wf-hidden", None).unwrap().len(), 2);
    drop(log);

    // 重开：topic 仍隐藏，但序号与时钟下界均已恢复。
    let store2 = LmdbStore::open(dir.path()).unwrap();
    let log2 = LmdbEventLog::new(store2).unwrap();
    assert!(
        !log2
            .list_topics()
            .unwrap()
            .contains(&"wf-hidden".to_string()),
        "重启后隐藏 topic 仍不得出现在 list_topics"
    );
    let id3 = log2.append("wf-hidden", b"e3").unwrap();
    assert_eq!(
        id3.sequence, 3,
        "hidden topic 的序号必须跨重启继续，不得重置为 1"
    );
    assert!(
        id3.timestamp.wall_time() >= max_wall_time,
        "时钟下界必须覆盖隐藏 topic 的历史事件"
    );
}

#[test]
fn lmdb_event_log_topics_with_colons_are_isolated() {
    // topic 允许任意字符（工作流 id 可以是 `team:job`）。键用 topic 长度
    // 前缀编码：只用 `:` 分隔时 `event:workflow:a:` 是 `event:workflow:a:b:`
    // 的字符串前缀，读 `a` 会连带读进 `a:b` 的事件。
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let log = LmdbEventLog::new(store).unwrap();

    log.append("workflow:a", b"from-a").unwrap();
    log.append("workflow:a:b", b"from-ab").unwrap();
    log.append("workflow:a:b", b"from-ab-2").unwrap();

    let a = log.read_after("workflow:a", None).unwrap();
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].payload, b"from-a");

    let ab = log.read_after("workflow:a:b", None).unwrap();
    assert_eq!(ab.len(), 2);

    // 裁剪同样按 topic 隔离：裁 a 不得删掉 a:b 的历史。
    let up_to = a[0].id;
    log.trim_absorbed("workflow:a", &up_to, 0).unwrap();
    assert_eq!(log.read_after("workflow:a:b", None).unwrap().len(), 2);
}

/// 并发 append 时事件顺序必须与 sequence 顺序一致。
///
/// 回归：`tick()` 与取号若不在同一临界区，EventId 顺序（journal 返回顺序）
/// 会与 sequence 顺序相反，依赖 seq 单调的增量消费会漏事件。
#[test]
fn memory_event_log_concurrent_append_keeps_sequence_order() {
    use std::sync::Arc;
    let log = Arc::new(MemoryEventLog::default());
    let mut handles = Vec::new();
    for _ in 0..4 {
        let log = Arc::clone(&log);
        handles.push(std::thread::spawn(move || {
            for _ in 0..5_000 {
                log.append("race", b"x").unwrap();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    let entries = log.read_after("race", None).unwrap();
    assert!(entries.len() == 20_000);
    assert!(
        entries
            .windows(2)
            .all(|pair| pair[0].id < pair[1].id && pair[0].id.sequence < pair[1].id.sequence),
        "journal order must match EventId and sequence order"
    );
}

/// 同上，覆盖生产实现：LMDB 以键序返回，tick/取号必须原子。
#[test]
fn lmdb_event_log_concurrent_append_keeps_sequence_order() {
    use std::sync::Arc;
    let dir = tempdir().unwrap();
    let config = crate::common::StoreConfig {
        sync_mode: crate::common::SyncMode::NoSync,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    let log = Arc::new(LmdbEventLog::new(store).unwrap());
    let mut handles = Vec::new();
    for _ in 0..4 {
        let log = Arc::clone(&log);
        handles.push(std::thread::spawn(move || {
            for _ in 0..1_000 {
                log.append("race", b"x").unwrap();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    let entries = log.read_after("race", None).unwrap();
    assert!(entries.len() == 4_000);
    assert!(
        entries
            .windows(2)
            .all(|pair| pair[0].id < pair[1].id && pair[0].id.sequence < pair[1].id.sequence),
        "journal key order must match sequence order"
    );
}
