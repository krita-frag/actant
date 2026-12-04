//! Unit tests extracted from `src/runtime/quota.rs`.

use super::*;
use std::collections::BTreeMap;
use std::sync::Arc;

fn tracker(pairs: &[(&str, u32)]) -> Arc<QuotaTracker> {
    Arc::new(QuotaTracker::new(
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
    ))
}

fn claims(pairs: &[(&str, u32)]) -> BTreeMap<String, u32> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

#[test]
fn acquire_and_release_restore_capacity() {
    let t = tracker(&[("gpu", 2)]);
    assert_eq!(t.available_map().get("gpu"), Some(&2));

    let guard = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    assert_eq!(t.available_map().get("gpu"), Some(&1));
    drop(guard);
    assert_eq!(t.available_map().get("gpu"), Some(&2));
}

#[test]
fn claim_amount_deducts_multiple_units() {
    let t = tracker(&[("gpu", 3)]);
    let guard = t
        .try_acquire_claims(&claims(&[("gpu", 2)]))
        .unwrap()
        .unwrap();
    assert_eq!(t.available_map().get("gpu"), Some(&1));
    drop(guard);
    assert_eq!(t.available_map().get("gpu"), Some(&3));
}

#[test]
fn exhausted_quota_is_rejected_without_change() {
    let t = tracker(&[("gpu", 1)]);
    let _guard = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    assert!(matches!(
        t.try_acquire_claims(&claims(&[("gpu", 1)])),
        Err(QuotaAcquireError::Exhausted(_))
    ));
    // 申请量超过剩余同样按 Exhausted 拒绝。
    assert!(matches!(
        t.try_acquire_claims(&claims(&[("gpu", 2)])),
        Err(QuotaAcquireError::Exhausted(_))
    ));
    assert_eq!(t.available_map().get("gpu"), Some(&0));
}

#[test]
fn unknown_and_zero_capacity_are_unavailable() {
    let t = tracker(&[("licence", 0)]);
    assert!(matches!(
        t.try_acquire_claims(&claims(&[("licence", 1)])),
        Err(QuotaAcquireError::Exhausted(_))
    ));
    assert!(matches!(
        t.try_acquire_claims(&claims(&[("gpu", 1)])),
        Err(QuotaAcquireError::Unavailable(_))
    ));
}

#[test]
fn empty_claim_is_noop() {
    let t = tracker(&[("gpu", 1)]);
    assert!(t.try_acquire_claims(&BTreeMap::new()).unwrap().is_none());
    assert_eq!(t.available_map().get("gpu"), Some(&1));
}

#[test]
fn multi_key_claim_is_all_or_nothing() {
    let t = tracker(&[("gpu", 1), ("license", 1)]);
    // license 不足：整体失败，gpu 不得被部分扣减。
    let err = t
        .try_acquire_claims(&claims(&[("gpu", 1), ("license", 2)]))
        .unwrap_err();
    assert_eq!(err.key(), "license");
    assert_eq!(t.available_map().get("gpu"), Some(&1));
    // 两键同时满足：一起扣减。
    let guard = t
        .try_acquire_claims(&claims(&[("gpu", 1), ("license", 1)]))
        .unwrap()
        .unwrap();
    assert_eq!(t.available_map().get("gpu"), Some(&0));
    assert_eq!(t.available_map().get("license"), Some(&0));
    // 整表归还。
    drop(guard);
    assert_eq!(t.available_map().get("gpu"), Some(&1));
    assert_eq!(t.available_map().get("license"), Some(&1));
}

#[test]
fn concurrent_acquires_never_exceed_capacity() {
    let t = tracker(&[("gpu", 2)]);
    let mut held = Vec::new();
    for _ in 0..2 {
        held.push(
            t.try_acquire_claims(&claims(&[("gpu", 1)]))
                .unwrap()
                .unwrap(),
        );
    }
    assert!(t.try_acquire_claims(&claims(&[("gpu", 1)])).is_err());
    drop(held);
    assert_eq!(t.available_map().get("gpu"), Some(&2));
}

#[tokio::test]
async fn release_wakes_waiting_task() {
    let t = tracker(&[("gpu", 1)]);
    let guard = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();

    let waiter = {
        let t = Arc::clone(&t);
        tokio::spawn(async move { t.wait_for_release().await })
    };
    // 让等待者完成 `notified()` 注册。
    tokio::task::yield_now().await;
    drop(guard);

    tokio::time::timeout(std::time::Duration::from_millis(500), waiter)
        .await
        .expect("release should wake the waiter")
        .expect("waiter task panicked");
}

#[test]
fn release_never_exceeds_capacity() {
    let t = tracker(&[("gpu", 2)]);
    let _guard = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    // 模拟重复归还：直接调用私有 release 两次。
    t.release("gpu", 1);
    t.release("gpu", 1);
    assert_eq!(t.available_map().get("gpu"), Some(&2));
}

#[test]
fn set_capacities_keeps_in_use_units_on_shrink() {
    let t = tracker(&[("gpu", 4)]);
    let _held = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    // 4 容量扣 1 → 3 剩余；缩到 2 时在用的 1 仍占用，剩余应为 1。
    t.set_capacities([("gpu".to_string(), 2)].into_iter().collect());
    // 通过剩余容量验证配置生效（capacities() 读出口已随 API 收缩移除）。
    assert_eq!(t.available_map().get("gpu"), Some(&1));
}

#[test]
fn set_capacities_expands_available_units() {
    let t = tracker(&[("gpu", 2)]);
    let _held = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    // 2 容量扣 1 → 1 剩余；扩到 5 时在用的 1 保留，剩余应为 4。
    t.set_capacities([("gpu".to_string(), 5)].into_iter().collect());
    assert_eq!(t.available_map().get("gpu"), Some(&4));
}

#[test]
fn set_capacities_saturates_when_shrunk_below_usage() {
    let t = tracker(&[("gpu", 4)]);
    let _a = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    let _b = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    // 在用量 2，容量缩到 1：剩余饱和为 0，不出现负值。
    t.set_capacities([("gpu".to_string(), 1)].into_iter().collect());
    assert_eq!(t.available_map().get("gpu"), Some(&0));
}

#[test]
fn set_capacities_adds_and_removes_keys() {
    let t = tracker(&[("gpu", 2)]);
    t.set_capacities(
        [("cpu".to_string(), 3)]
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>(),
    );
    assert_eq!(t.available_map().get("gpu"), None);
    assert_eq!(t.available_map().get("cpu"), Some(&3));
}

#[tokio::test]
async fn set_capacities_wakes_waiting_task() {
    let t = tracker(&[("gpu", 1)]);
    let guard = t
        .try_acquire_claims(&claims(&[("gpu", 1)]))
        .unwrap()
        .unwrap();
    let waiter = {
        let t = Arc::clone(&t);
        tokio::spawn(async move { t.wait_for_release().await })
    };
    tokio::task::yield_now().await;
    t.set_capacities([("gpu".to_string(), 4)].into_iter().collect());
    tokio::time::timeout(std::time::Duration::from_millis(500), waiter)
        .await
        .expect("capacity update should wake the waiter")
        .expect("waiter task panicked");
    drop(guard);
}

/// `release` 与 `set_capacities` 并发时，一次「归还」不得让可用配额下降。
///
/// `release` 若在读到 capacity 快照后释放 `capacities` 锁，再去锁 `remaining`，
/// 中间的扩容会被旧上限钳回去（2 → 扩容 10、remaining 8 → 归还后变成 2）。
/// 多轮放大调度窗口；不论交错如何结果都应是 9。
#[test]
fn concurrent_expansion_and_release_never_reduces_available_capacity() {
    use std::sync::Barrier;
    use std::thread;

    for _ in 0..20000 {
        let t = tracker(&[("gpu", 2)]);
        let g1 = t
            .try_acquire_claims(&claims(&[("gpu", 1)]))
            .unwrap()
            .unwrap();
        let _g2 = t
            .try_acquire_claims(&claims(&[("gpu", 1)]))
            .unwrap()
            .unwrap();
        let t2 = Arc::clone(&t);
        let barrier = Arc::new(Barrier::new(2));
        let b2 = Arc::clone(&barrier);
        // 扩容放在子线程：barrier 返回后主线程立刻执行 release，使扩容更
        // 容易落在「已读 capacity 快照、尚未锁 remaining」的窗口内。
        let expander = thread::spawn(move || {
            b2.wait();
            for _ in 0..4 {
                thread::yield_now();
            }
            t2.set_capacities([("gpu".to_string(), 10u32)].into_iter().collect());
        });
        barrier.wait();
        drop(g1);
        expander.join().unwrap();
        let available = *t.available_map().get("gpu").unwrap();
        assert!(
            available >= 8,
            "归还后可用配额被旧容量钳回：available={available}（期望 9）"
        );
    }
}
