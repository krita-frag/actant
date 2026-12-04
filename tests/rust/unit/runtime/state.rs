//! Unit tests extracted from `src/runtime/state.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use tempfile::tempdir;

#[test]
fn store_put_and_get() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    store.put("key1", b"value1").unwrap();
    let val = store.get("key1").unwrap();
    assert_eq!(val, Some(b"value1".to_vec()));
}

#[test]
fn store_delete_key() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    store.put("key1", b"value1").unwrap();
    assert!(store.delete("key1").unwrap());
    assert_eq!(store.get("key1").unwrap(), None);
}

#[test]
fn store_scan_prefix() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    store.put("a:1", b"one").unwrap();
    store.put("a:2", b"two").unwrap();
    store.put("b:1", b"three").unwrap();
    let results = store.scan_prefix("a:").unwrap();
    assert_eq!(results.len(), 2);
}

#[test]
fn store_custom_config() {
    let dir = tempdir().unwrap();
    let config = StoreConfig {
        data_dir: None,
        map_size: 64 * 1024 * 1024,
        max_dbs: 8,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    store.put("key1", b"value1").unwrap();
    let val = store.get("key1").unwrap();
    assert_eq!(val, Some(b"value1".to_vec()));
}

// ───────────────────────── LmdbStore 扩展测试 ─────────────────────────

#[test]
fn store_get_returns_none_for_missing_key() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    assert_eq!(store.get("missing").unwrap(), None);
}

#[test]
fn store_delete_returns_false_for_missing_key() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    assert!(!store.delete("missing").unwrap());
}

#[test]
fn store_put_batch_writes_all_entries() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let entries = vec![
        ("k1".to_string(), b"v1".to_vec()),
        ("k2".to_string(), b"v2".to_vec()),
        ("k3".to_string(), b"v3".to_vec()),
    ];
    store.put_batch(&entries).unwrap();
    assert_eq!(store.get("k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get("k2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(store.get("k3").unwrap(), Some(b"v3".to_vec()));
}

#[test]
fn store_put_batch_empty_is_noop() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let entries: Vec<(String, Vec<u8>)> = Vec::new();
    store.put_batch(&entries).unwrap();
    // 无错误即视为通过
}

#[test]
fn store_delete_batch_removes_all_keys_in_one_call() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let entries = vec![
        ("d:1".to_string(), b"v1".to_vec()),
        ("d:2".to_string(), b"v2".to_vec()),
    ];
    store.put_batch(&entries).unwrap();
    // 不存在的键与存在的键混在同一批：清理路径不依赖单键存在性。
    store
        .delete_batch(&["d:1".to_string(), "missing".to_string()])
        .unwrap();
    assert_eq!(store.get("d:1").unwrap(), None);
    assert_eq!(store.get("d:2").unwrap(), Some(b"v2".to_vec()));
    store.delete_batch(&[]).unwrap();
}

#[test]
fn store_scan_prefix_empty_returns_empty() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let results = store.scan_prefix("nonexistent:").unwrap();
    assert!(results.is_empty());
}

#[test]
fn store_scan_prefix_last_returns_last_sorted_entry() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    store.put("a:1", b"one").unwrap();
    store.put("a:2", b"two").unwrap();
    store.put("a:3", b"three").unwrap();
    let last = store.scan_prefix_last("a:").unwrap();
    assert!(last.is_some());
    let (key, value) = last.unwrap();
    assert_eq!(key, "a:3");
    assert_eq!(value, b"three");
}

#[test]
fn store_scan_prefix_last_returns_none_when_empty() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let result = store.scan_prefix_last("nonexistent:").unwrap();
    assert!(result.is_none());
}

#[test]
fn store_overwrite_existing_key() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    store.put("key", b"v1").unwrap();
    store.put("key", b"v2").unwrap();
    assert_eq!(store.get("key").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn lmdb_store_clone_shares_underlying_env() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let cloned = store.clone();
    store.put("key", b"value").unwrap();
    assert_eq!(cloned.get("key").unwrap(), Some(b"value".to_vec()));
}

// ───────────────────────── Store 异步包装测试 ─────────────────────────

#[tokio::test]
async fn async_store_open_put_get() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store.put("k", b"v").await.unwrap();
    assert_eq!(store.get("k").await.unwrap(), Some(b"v".to_vec()));
}

#[tokio::test]
async fn async_store_open_with_config() {
    let dir = tempdir().unwrap();
    let config = StoreConfig {
        data_dir: None,
        map_size: 32 * 1024 * 1024,
        max_dbs: 4,
        ..Default::default()
    };
    let store = Store::open_with_config(dir.path(), config).await.unwrap();
    store.put("k", b"v").await.unwrap();
    assert_eq!(store.get("k").await.unwrap(), Some(b"v".to_vec()));
}

#[tokio::test]
async fn async_store_delete_removes_key() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store.put("k", b"v").await.unwrap();
    store.delete("k").await.unwrap();
    assert_eq!(store.get("k").await.unwrap(), None);
}

#[tokio::test]
async fn async_store_put_batch_writes_all() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let entries = vec![
        ("k1".to_string(), b"v1".to_vec()),
        ("k2".to_string(), b"v2".to_vec()),
    ];
    store.put_batch(&entries).await.unwrap();
    assert_eq!(store.get("k1").await.unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get("k2").await.unwrap(), Some(b"v2".to_vec()));
}

#[tokio::test]
async fn async_store_put_batch_shared_writes_arc_values() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let large = vec![7u8; 64 * 1024];
    let entries = vec![
        ("k1".to_string(), std::sync::Arc::new(b"v1".to_vec())),
        ("k2".to_string(), std::sync::Arc::new(large.clone())),
    ];
    store.put_batch_shared(&entries).await.unwrap();
    assert_eq!(store.get("k1").await.unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get("k2").await.unwrap(), Some(large));
}

#[tokio::test]
async fn async_store_scan_prefix_returns_matches() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store.put("p:1", b"one").await.unwrap();
    store.put("p:2", b"two").await.unwrap();
    store.put("q:1", b"three").await.unwrap();
    let results = store.scan_prefix("p:").await.unwrap();
    assert_eq!(results.len(), 2);
}

#[tokio::test]
async fn async_store_scan_prefix_last_returns_last() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store.put("p:1", b"one").await.unwrap();
    store.put("p:2", b"two").await.unwrap();
    let last = store.scan_prefix_last("p:").await.unwrap();
    assert!(last.is_some());
    let (key, _) = last.unwrap();
    assert_eq!(key, "p:2");
}

// ───────────────────────── HlcTimestamp / HybridLogicalClock 扩展测试 ─────────────────────────

#[test]
fn hlc_timestamp_zero_is_smallest() {
    let zero = HlcTimestamp::from_parts(0, 0);
    let other = HlcTimestamp::from_parts(1, 0);
    assert!(zero < other);
    assert_eq!(zero.wall_time(), 0);
    assert_eq!(zero.logical(), 0);
}

#[test]
fn hlc_timestamp_from_parts_preserves_values() {
    let ts = HlcTimestamp::from_parts(12345, 7);
    assert_eq!(ts.wall_time(), 12345);
    assert_eq!(ts.logical(), 7);
}

#[test]
fn hlc_timestamp_ordering_wall_time_priority() {
    let a = HlcTimestamp::from_parts(100, 5);
    let b = HlcTimestamp::from_parts(200, 0);
    assert!(a < b);
}

#[test]
fn hlc_timestamp_ordering_logical_tiebreaker() {
    let a = HlcTimestamp::from_parts(100, 5);
    let b = HlcTimestamp::from_parts(100, 10);
    assert!(a < b);
}

#[test]
fn hlc_timestamp_equal_values_compare_equal() {
    let a = HlcTimestamp::from_parts(100, 5);
    let b = HlcTimestamp::from_parts(100, 5);
    assert!(a == b);
}

#[test]
fn store_config_default() {
    let c = StoreConfig::default();
    // 默认值存在即可
    assert!(c.map_size > 0);
    assert!(c.max_dbs > 0);
}

#[test]
fn lmdb_store_open_with_invalid_path_returns_error() {
    // /dev/null/x 不是有效目录
    let result = LmdbStore::open(std::path::Path::new("/dev/null/subdir"));
    assert!(result.is_err());
}

#[test]
fn lmdb_store_open_with_config_invalid_path_returns_error() {
    let config = StoreConfig::default();
    let result = LmdbStore::open_with_config(std::path::Path::new("/dev/null/sub"), &config);
    assert!(result.is_err());
}

// ───────────────────────── Store clone 测试 ─────────────────────────

#[test]
fn store_clone_shares_data() {
    let dir = tempdir().unwrap();
    let store = Store::new(LmdbStore::open(dir.path()).unwrap());
    let cloned = store.clone();
    // 通过 runtime block_on
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        store.put("shared", b"v1").await.unwrap();
        assert_eq!(cloned.get("shared").await.unwrap(), Some(b"v1".to_vec()));
    });
}

#[test]
fn store_writes_fmt_version_on_first_open() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    // 首次创建即写入当前版本（u64 LE）。
    let raw = store.get(STORE_FMT_VERSION_KEY).unwrap();
    assert_eq!(
        raw,
        Some(STORE_FMT_VERSION.to_le_bytes().to_vec()),
        "first open must stamp the current store format version"
    );

    // 重开同一 store：版本匹配，正常打开。
    drop(store);
    assert!(
        LmdbStore::open(dir.path()).is_ok(),
        "matching version must reopen"
    );
}

#[test]
fn store_rejects_mismatched_fmt_version() {
    let dir = tempdir().unwrap();
    {
        let store = LmdbStore::open(dir.path()).unwrap();
        // 模拟由更高（不兼容）版本写入的数据。
        store
            .put(STORE_FMT_VERSION_KEY, &999u64.to_le_bytes())
            .unwrap();
    }
    let err = match LmdbStore::open(dir.path()) {
        Err(e) => e,
        Ok(_) => panic!("mismatched format version must be rejected"),
    };
    let msg = err.to_string();
    assert!(
        msg.contains("format version"),
        "mismatched format version must produce a semantic error, got: {msg}"
    );
}

// ───────────────────────── 容量与 key 约束 ─────────────────────────

#[test]
fn store_rejects_empty_key() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    let err = store.put("", b"v").unwrap_err();
    assert!(err.to_string().contains("must not be empty"), "got: {err}");
}

#[test]
fn store_rejects_oversized_key() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();

    let oversized = "k".repeat(MAX_KEY_BYTES + 1);
    let err = store.put(&oversized, b"v").unwrap_err();
    assert!(
        err.to_string().contains(&MAX_KEY_BYTES.to_string()),
        "oversized key must report the LMDB limit, got: {err}"
    );

    let max = "k".repeat(MAX_KEY_BYTES);
    store.put(&max, b"v").unwrap();
    assert_eq!(store.get(&max).unwrap(), Some(b"v".to_vec()));
}

#[test]
fn store_opens_and_round_trips_with_no_meta_sync() {
    let dir = tempdir().unwrap();
    let config = StoreConfig {
        data_dir: None,
        map_size: 8 * 1024 * 1024,
        max_dbs: 4,
        sync_mode: crate::common::SyncMode::NoMetaSync,
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    store.put("k", b"v").unwrap();
    assert_eq!(store.get("k").unwrap(), Some(b"v".to_vec()));
}

#[test]
fn store_map_full_reports_actionable_error() {
    let dir = tempdir().unwrap();
    let config = StoreConfig {
        data_dir: None,
        map_size: 1024 * 1024,
        max_dbs: 4,
        sync_mode: crate::common::SyncMode::NoSync,
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();

    let value = vec![0u8; 128 * 1024];
    let mut last_err = None;
    for i in 0..64 {
        if let Err(e) = store.put(&format!("k{i}"), &value) {
            last_err = Some(e);
            break;
        }
    }
    let err = last_err.expect("tiny map must eventually reject writes");
    let msg = err.to_string();
    assert!(
        msg.contains("map is full") && msg.contains("store.map_size"),
        "MapFull must map to an actionable error, got: {msg}"
    );
}

#[test]
fn store_storage_stats_reports_capacity_and_readers() {
    let dir = tempdir().unwrap();
    let config = StoreConfig {
        data_dir: None,
        map_size: 64 * 1024 * 1024,
        max_dbs: 4,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &config).unwrap();
    store.put("a", b"1").unwrap();
    store.put("b", b"2").unwrap();

    let stats = store.storage_stats().unwrap();
    assert!(stats.map_size >= config.map_size as u64);
    assert!(stats.used_bytes > 0);
    assert!(stats.file_bytes > 0);
    assert!(stats.entries >= 2);
    assert_eq!(stats.max_readers, MAX_READERS);
    assert!(stats.utilization() > 0.0);
    assert!(stats.utilization() < 1.0);
}

#[test]
fn store_backup_round_trips() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    store.put("k1", b"v1").unwrap();
    store.put("k2", b"v2").unwrap();

    let backup_dir = tempdir().unwrap();
    let backup_path = backup_dir.path().join("data.mdb");
    let size = store.backup_to(&backup_path).unwrap();
    assert!(size > 0);
    assert!(backup_path.exists());

    // 备份目录可直接作为新的 store 打开。
    let restored = LmdbStore::open(backup_dir.path()).unwrap();
    assert_eq!(restored.get("k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(restored.get("k2").unwrap(), Some(b"v2".to_vec()));
}

// ───────────────────────── 分页扫描与区间删除 ─────────────────────────

#[test]
fn store_scan_prefix_page_walks_in_order() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    for i in 1..=5 {
        store
            .put(&format!("a:{i}"), format!("v{i}").as_bytes())
            .unwrap();
    }
    store.put("b:1", b"other").unwrap();

    let first = store.scan_prefix_page("a:", None, 2).unwrap();
    assert_eq!(
        first.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
        vec!["a:1", "a:2"]
    );

    let second = store.scan_prefix_page("a:", Some("a:2"), 2).unwrap();
    assert_eq!(
        second.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
        vec!["a:3", "a:4"]
    );

    let third = store.scan_prefix_page("a:", Some("a:4"), 2).unwrap();
    assert_eq!(
        third.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
        vec!["a:5"]
    );

    assert!(store
        .scan_prefix_page("a:", Some("a:5"), 2)
        .unwrap()
        .is_empty());
}

#[test]
fn store_scan_prefix_keys_page_walks_in_order_without_values() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    for i in 1..=3 {
        store.put(&format!("r:{i}"), &vec![7u8; 1024]).unwrap();
    }
    store.put("s:1", b"other").unwrap();

    assert_eq!(
        store.scan_prefix_keys("r:").unwrap(),
        vec!["r:1", "r:2", "r:3"]
    );
    assert_eq!(
        store.scan_prefix_keys_page("r:", None, 2).unwrap(),
        vec!["r:1", "r:2"]
    );
    assert_eq!(
        store.scan_prefix_keys_page("r:", Some("r:2"), 2).unwrap(),
        vec!["r:3"]
    );
    assert!(store
        .scan_prefix_keys_page("r:", Some("r:3"), 2)
        .unwrap()
        .is_empty());
}

#[test]
fn store_scan_prefix_last_does_not_leak_adjacent_prefixes() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    store.put("a:1", b"one").unwrap();
    store.put("aa:1", b"two").unwrap();
    store.put("ab:1", b"three").unwrap();

    let last_a_colon = store.scan_prefix_last("a:").unwrap().unwrap();
    assert_eq!(last_a_colon.0, "a:1");

    let last_a = store.scan_prefix_last("a").unwrap().unwrap();
    assert_eq!(last_a.0, "ab:1");
}

#[test]
fn store_delete_range_removes_only_closed_interval() {
    let dir = tempdir().unwrap();
    let store = LmdbStore::open(dir.path()).unwrap();
    for i in 1..=4 {
        store.put(&format!("a:{i}"), b"v").unwrap();
    }
    store.put("b:1", b"v").unwrap();

    let removed = store.delete_range("a:", "a:2").unwrap();
    assert_eq!(removed, 2);
    assert_eq!(store.get("a:3").unwrap(), Some(b"v".to_vec()));
    assert_eq!(store.get("a:4").unwrap(), Some(b"v".to_vec()));
    assert_eq!(store.get("b:1").unwrap(), Some(b"v".to_vec()));
    assert_eq!(store.get("a:1").unwrap(), None);
}

#[tokio::test]
async fn async_store_scan_prefix_page_and_delete_range() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    for i in 1..=3 {
        store.put(&format!("p:{i}"), b"v").await.unwrap();
    }

    let page = store.scan_prefix_page("p:", None, 2).await.unwrap();
    assert_eq!(page.len(), 2);

    let keys = store.scan_prefix_keys_page("p:", None, 2).await.unwrap();
    assert_eq!(keys, vec!["p:1", "p:2"]);

    let removed = store.delete_range("p:", "p:2").await.unwrap();
    assert_eq!(removed, 2);
    assert_eq!(store.scan_prefix("p:").await.unwrap().len(), 1);
}

#[tokio::test]
async fn async_store_storage_stats_and_backup() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store.put("k", b"v").await.unwrap();

    let stats = store.storage_stats().await.unwrap();
    assert!(stats.entries >= 1);

    let backup_dir = tempdir().unwrap();
    let size = store
        .backup_to(backup_dir.path().join("data.mdb"))
        .await
        .unwrap();
    assert!(size > 0);
}
