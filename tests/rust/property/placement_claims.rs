//! `needs` 判定的跨层一致性：路由过滤用的 `claims_shortfall` 与执行节点
//! 准入用的 `QuotaTracker::try_acquire_claims` 必须对同一快照给出同一结论。
//!
//! 两套实现分散在 common（纯函数）与 core（有状态计数器），任何一侧改动
//! 都可能让「路由放行、准入拒绝」或反之。这里用 property test 把它们钉在
//! 同一份 `(claim, resources)` 上：满足 / 未声明 / 已用尽三类必须一一对应。

use std::collections::BTreeMap;
use std::sync::Arc;

use actant_core::common::placement::claims_shortfall;
use actant_core::runtime::quota::{QuotaAcquireError, QuotaTracker};
use proptest::prelude::*;

fn resource_map() -> impl Strategy<Value = BTreeMap<String, u32>> {
    prop::collection::btree_map("[a-z]{1,3}", 0u32..4, 0..4)
}

/// `needs` 的申请量至少为 1（`Placement::validate_claim` 的合法域）。
fn claim_map() -> impl Strategy<Value = BTreeMap<String, u32>> {
    prop::collection::btree_map("[a-z]{1,3}", 1u32..4, 0..4)
}

proptest! {
    #[test]
    fn shortfall_classification_matches_quota_admission(
        resources in resource_map(),
        claim in claim_map(),
    ) {
        // QuotaTracker 的初始容量取路由侧的「剩余容量」快照：
        // 此时两侧面对的是同一组数字。
        let tracker = Arc::new(QuotaTracker::new(resources.clone()));
        let admission = tracker.try_acquire_claims(&claim);
        let shortfall = claims_shortfall(&claim, &resources);

        match (shortfall, admission) {
            (None, Ok(_)) => {}
            (Some(gap), Err(QuotaAcquireError::Unavailable(key))) => {
                prop_assert_eq!(&gap.key, &key);
                prop_assert!(!gap.declared, "未声明键必须 declared=false: {gap:?}");
            }
            (Some(gap), Err(QuotaAcquireError::Exhausted(key))) => {
                prop_assert_eq!(&gap.key, &key);
                prop_assert!(gap.declared, "已用尽键必须 declared=true: {gap:?}");
            }
            (shortfall, admission) => {
                prop_assert!(
                    false,
                    "routing/admission mismatch: shortfall={shortfall:?} admission={admission:?}"
                );
            }
        }
    }
}
