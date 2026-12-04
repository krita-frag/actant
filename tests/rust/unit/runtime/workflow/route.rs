//! 路由策略单元测试：放置准入、内置策略决策与候选过滤。

use std::collections::BTreeMap;

use super::{
    best_peer, compiled_require, is_eligible, placement_reject_details, unschedulable_reason,
    DefaultRoutePolicy, LabelAffinityRoutePolicy, PlacementCheck, RouteCandidate, RouteContext,
    RouteDecision, RoutePolicy,
};
use crate::common::placement::{Placement, PlacementView};
use crate::common::{NodeId, NodeRole};

fn ctx() -> RouteContext {
    RouteContext::new(
        NodeId::from("local".to_string()),
        NodeRole::Both,
        false,
        0,
        2,
        15_000,
        BTreeMap::new(),
        BTreeMap::new(),
        Placement::default(),
    )
}

fn cand(node: &str, available: u32, max: u32, hb_age_ms: u64) -> RouteCandidate {
    RouteCandidate {
        node_id: NodeId::from(node.to_string()),
        endpoint_addr: Some(format!("ep-{node}")),
        available_slots: available,
        max_slots: max,
        role: NodeRole::Both,
        draining: false,
        last_heartbeat_ms: crate::common::epoch_millis().saturating_sub(hb_age_ms),
        labels: BTreeMap::new(),
        available_quotas: BTreeMap::new(),
        platform: None,
    }
}

fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn quotas(pairs: &[(&str, u32)]) -> BTreeMap<String, u32> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

fn claim(pairs: &[(&str, u32)]) -> BTreeMap<String, u32> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

/// 单测内的即席判定器：放置声明是局部变量，编译结果必须与它同生命周期。
fn check_with<R>(placement: &Placement, f: impl FnOnce(&PlacementCheck<'_>) -> R) -> R {
    let require = compiled_require(placement);
    let check = PlacementCheck::new(placement, &require);
    f(&check)
}

/// `where` 条件：`(= (label <key>) <value>)`。
fn eq_label(key: &str, value: &str) -> crate::common::placement::Sexp {
    use crate::common::placement::Sexp;
    let sym = |s: &str| Sexp::Str(s.to_string());
    Sexp::List(vec![
        sym("="),
        Sexp::List(vec![sym("label"), sym(key)]),
        Sexp::Str(value.to_string()),
    ])
}

fn require_label(key: &str, value: &str) -> Placement {
    Placement {
        require: Some(eq_label(key, value)),
        claim: BTreeMap::new(),
        wait_timeout_ms: None,
    }
}

fn require_claim(pairs: &[(&str, u32)]) -> Placement {
    Placement {
        require: None,
        claim: claim(pairs),
        wait_timeout_ms: None,
    }
}

#[test]
fn best_peer_filters_ineligible_and_breaks_ties_by_node_id() {
    let ctx = ctx();
    let stale = cand("stale", 9, 8, 60_000);
    let mut draining = cand("draining", 9, 8, 100);
    draining.draining = true;
    let tie_b = cand("bbbbbbbb", 5, 8, 100);
    let tie_a = cand("aaaaaaaa", 5, 8, 100);

    let candidates = [stale, draining, tie_b, tie_a];
    assert_eq!(
        best_peer(&ctx, &candidates).map(|c| c.node_id.as_str()),
        Some("aaaaaaaa"),
        "并列时取节点名最小者，且过滤过期/draining 候选"
    );
}

#[test]
fn quota_filter_skips_full_and_missing_peers() {
    let mut local = ctx();
    local.set_placement(require_claim(&[("gpu", 1)]));
    local.local_available_quotas = quotas(&[("gpu", 0)]);

    let mut full = cand("full", 5, 8, 100);
    full.available_quotas = quotas(&[("gpu", 0)]);
    let mut missing = cand("missing", 6, 8, 100);
    missing.available_quotas = BTreeMap::new();
    let mut free = cand("free", 2, 8, 100);
    free.available_quotas = quotas(&[("gpu", 1)]);

    assert_eq!(
        DefaultRoutePolicy.select_target(&local, &[full, missing, free.clone()]),
        RouteDecision::Remote {
            node_id: free.node_id.clone(),
            endpoint_addr: "ep-free".to_string(),
        }
    );
    // 本地配额耗尽且无可用 peer → Defer，原因是 needs 差值而非 where。
    let mut no_free = free;
    no_free.available_quotas = quotas(&[("gpu", 0)]);
    match DefaultRoutePolicy.select_target(&local, &[no_free]) {
        RouteDecision::Defer { reason } => assert!(reason.contains("needs"), "{reason}"),
        other => panic!("expected Defer, got {other:?}"),
    }
}

#[test]
fn local_quota_available_keeps_task_local() {
    let mut local = ctx();
    local.set_placement(require_claim(&[("gpu", 1)]));
    local.local_available_quotas = quotas(&[("gpu", 1)]);
    assert_eq!(
        DefaultRoutePolicy.select_target(&local, &[]),
        RouteDecision::Local
    );
    assert_eq!(
        LabelAffinityRoutePolicy.select_target(&local, &[]),
        RouteDecision::Local
    );
}

#[test]
fn multi_key_claim_requires_all_keys() {
    let mut local = ctx();
    local.set_placement(require_claim(&[("gpu", 1), ("license", 1)]));
    local.local_available_quotas = quotas(&[("gpu", 2)]);
    // 缺 license → 本地不满足。
    match DefaultRoutePolicy.select_target(&local, &[]) {
        RouteDecision::Defer { reason } => assert!(reason.contains("license"), "{reason}"),
        other => panic!("expected Defer, got {other:?}"),
    }
    local.local_available_quotas = quotas(&[("gpu", 2), ("license", 1)]);
    assert_eq!(
        DefaultRoutePolicy.select_target(&local, &[]),
        RouteDecision::Local
    );
}

#[test]
fn selects_most_available_peer() {
    let candidates = vec![cand("a", 1, 8, 100), cand("b", 5, 8, 100)];
    let picked = DefaultRoutePolicy.select_target(&ctx(), &candidates);
    assert_eq!(
        picked,
        RouteDecision::Remote {
            node_id: NodeId::from("b".to_string()),
            endpoint_addr: "ep-b".to_string(),
        }
    );
}

#[test]
fn skips_stale_and_full_peers() {
    let candidates = vec![cand("stale", 5, 8, 15_001), cand("full", 0, 8, 100)];
    assert_eq!(
        DefaultRoutePolicy.select_target(&ctx(), &candidates),
        RouteDecision::Local
    );
}

/// 提交专用节点（max=0）在无候选可转时走 Defer（30s starvation 上界），
/// 而非坠入转发弹跳预算——弹跳总时长（≈5×500ms）小于一个心跳间隔，
/// 健康但慢的收敛环境曾把任务推入永久 Failed（活性缺陷）。
#[test]
fn submit_only_node_without_candidates_defers() {
    let mut ctx = ctx();
    ctx.local_max_slots = 0;
    assert_eq!(
        DefaultRoutePolicy.select_target(&ctx, &[]),
        RouteDecision::Defer {
            reason: defer_reason_of(&ctx)
        }
    );
    // 有合格候选时照常转发（提交专用节点的常态路径）。
    let c = cand("b", 5, 8, 100);
    let expected = remote_of(&c);
    assert_eq!(DefaultRoutePolicy.select_target(&ctx, &[c]), expected);
}

fn defer_reason_of(ctx: &RouteContext) -> String {
    // 与 route::defer_reason 同构的测试辅助：无候选时只含本地根因。
    unschedulable_reason(ctx.placement())
}

fn remote_of(candidate: &RouteCandidate) -> RouteDecision {
    match candidate.endpoint_addr.clone() {
        Some(addr) => RouteDecision::Remote {
            node_id: candidate.node_id.clone(),
            endpoint_addr: addr,
        },
        None => RouteDecision::Defer {
            reason: "candidate has no endpoint address yet".to_string(),
        },
    }
}

#[test]
fn skips_never_heartbeat_peers() {
    let mut c = cand("never", 5, 8, 0);
    c.last_heartbeat_ms = 0;
    assert_eq!(
        DefaultRoutePolicy.select_target(&ctx(), &[c]),
        RouteDecision::Local
    );
}

#[test]
fn no_forward_when_local_at_least_as_free() {
    let candidates = vec![cand("b", 3, 8, 100)];
    // 本地 3 槽空闲 ≥ peer 3：转发无收益，本地执行。
    let local = RouteContext {
        local_available_slots: 3,
        local_max_slots: 4,
        ..ctx()
    };
    assert_eq!(
        DefaultRoutePolicy.select_target(&local, &candidates),
        RouteDecision::Local
    );
    // 本地 2 < peer 3：转发。
    let local = RouteContext {
        local_available_slots: 2,
        ..ctx()
    };
    assert!(matches!(
        DefaultRoutePolicy.select_target(&local, &candidates),
        RouteDecision::Remote { .. }
    ));
}

#[test]
fn defers_when_no_endpoint() {
    // 与 PyRoutePolicy::remote_decision 同口径：无 endpoint 降级 Defer
    // （退避重入队），不再回退 node_id 拨号。
    let mut c = cand("b", 5, 8, 100);
    c.endpoint_addr = None;
    match DefaultRoutePolicy.select_target(&ctx(), &[c]) {
        RouteDecision::Defer { reason } => {
            assert!(reason.contains("no endpoint address"), "{reason}");
        }
        other => panic!("expected Defer, got {other:?}"),
    }
}

#[test]
fn default_policy_routes_by_required_placement() {
    let mut a = cand("a", 5, 8, 100);
    a.labels = labels(&[("engine", "a")]);
    let mut b = cand("b", 2, 8, 100);
    b.labels = labels(&[("engine", "b")]);

    // 本地不具备诉求 → 只能转发到匹配节点。
    let mut local = ctx();
    local.set_placement(require_label("engine", "a"));
    assert_eq!(
        DefaultRoutePolicy.select_target(&local, &[a, b]),
        RouteDecision::Remote {
            node_id: NodeId::from("a".to_string()),
            endpoint_addr: "ep-a".to_string(),
        }
    );
}

#[test]
fn default_policy_defers_when_no_node_matches() {
    let mut a = cand("a", 5, 8, 100);
    a.labels = labels(&[("engine", "b")]);
    let mut local = ctx();
    local.set_placement(require_label("engine", "a"));
    match DefaultRoutePolicy.select_target(&local, &[a]) {
        RouteDecision::Defer { reason } => {
            // 延后原因要能定位：先给全局结论，再给候选各自的失败子条件。
            assert!(reason.contains("no node satisfies"), "{reason}");
            assert!(reason.contains("engine"), "{reason}");
        }
        other => panic!("expected Defer, got {other:?}"),
    }
}

#[test]
fn in_placements_route() {
    use crate::common::placement::Sexp;
    // in：a/b 两节点各持一种 gpu 型号，要求 in (a100, h100) → 都可放，
    // 槽位多者胜。
    let sym = |s: &str| Sexp::Str(s.to_string());
    let mut a = cand("a", 2, 8, 100);
    a.labels = labels(&[("gpu", "a100")]);
    let mut b = cand("b", 6, 8, 100);
    b.labels = labels(&[("gpu", "h100")]);
    let mut local = ctx();
    local.set_placement(Placement {
        require: Some(Sexp::List(vec![
            sym("in"),
            Sexp::List(vec![sym("label"), sym("gpu")]),
            Sexp::List(vec![sym("a100"), sym("h100")]),
        ])),
        claim: BTreeMap::new(),
        wait_timeout_ms: None,
    });
    assert_eq!(
        LabelAffinityRoutePolicy.select_target(&local, &[a, b]),
        RouteDecision::Remote {
            node_id: NodeId::from("b".to_string()),
            endpoint_addr: "ep-b".to_string(),
        }
    );
}

#[test]
fn label_affinity_prefers_local_when_fit() {
    let mut local = ctx();
    local.local_labels = labels(&[("role", "test")]);
    local.set_placement(require_label("role", "test"));
    let mut peer = cand("a", 5, 8, 100);
    peer.labels = labels(&[("role", "test")]);
    assert_eq!(
        LabelAffinityRoutePolicy.select_target(&local, &[peer]),
        RouteDecision::Local
    );
}

#[test]
fn label_affinity_orders_matching_peers_by_slots() {
    let mut local = ctx();
    local.set_placement(require_label("role", "test"));
    let mut a = cand("a", 2, 8, 100);
    a.labels = labels(&[("role", "test")]);
    let mut b = cand("b", 6, 8, 100);
    b.labels = labels(&[("role", "test")]);
    assert_eq!(
        LabelAffinityRoutePolicy.select_target(&local, &[a, b]),
        RouteDecision::Remote {
            node_id: NodeId::from("b".to_string()),
            endpoint_addr: "ep-b".to_string(),
        }
    );
}

#[test]
fn placement_check_covers_where_and_claim() {
    let view_labels = labels(&[("gpu", "v100"), ("zone", "us-east-1")]);
    let view_quotas = quotas(&[("gpu", 0)]);
    let view = PlacementView {
        node_id: "n1",
        role: NodeRole::Both,
        draining: false,
        available_slots: 4,
        max_slots: 8,
        os: "linux",
        arch: "aarch64",
        labels: &view_labels,
        resources: &view_quotas,
    };

    // 等值不匹配。
    let placement = require_label("gpu", "a100");
    let reason = check_with(&placement, |check| check.fits(&view)).unwrap();
    assert!(reason.contains("where"), "{reason}");
    // in 匹配。
    let placement = require_claim(&[]);
    assert!(check_with(&placement, |check| check.fits(&view)).is_none());
    // needs 缺口。
    let placement = require_claim(&[("gpu", 2)]);
    let reason = check_with(&placement, |check| check.fits(&view)).unwrap();
    assert!(reason.contains("needs"), "{reason}");
    // where 与 needs 同报（where 优先）。
    let placement = Placement {
        require: Some(eq_label("gpu", "a100")),
        claim: claim(&[("gpu", 2)]),
        wait_timeout_ms: None,
    };
    assert!(check_with(&placement, |check| check.fits(&view))
        .unwrap()
        .contains("where"));
    // 空放置恒满足。
    assert!(check_with(&Placement::default(), |check| check.fits(&view)).is_none());
}

#[test]
fn is_eligible_checks_placement_before_tie_break() {
    let mut local = ctx();
    local.set_placement(require_label("engine", "a"));
    let mut peer = cand("a", 5, 8, 100);
    peer.labels = labels(&[("engine", "b")]);
    let now = crate::common::epoch_millis();
    let require = compiled_require(local.placement());
    let check = PlacementCheck::new(local.placement(), &require);
    assert!(!is_eligible(&local, &check, &peer, now));
    peer.labels = labels(&[("engine", "a")]);
    assert!(is_eligible(&local, &check, &peer, now));
}

#[test]
fn reject_details_lists_top_candidates() {
    let mut a = cand("a", 5, 8, 100);
    a.labels = labels(&[("gpu", "v100")]);
    let mut stale = cand("s", 5, 8, 60_000);
    stale.labels = labels(&[("gpu", "v100")]);
    let mut local = ctx();
    local.set_placement(require_label("gpu", "a100"));
    let require = compiled_require(local.placement());
    let check = PlacementCheck::new(local.placement(), &require);
    let details = placement_reject_details(&check, &[a, stale], epoch_ms(), 15_000);
    // stale 被结构性过滤，不进入明细；只剩 a 的 where 失败。
    assert_eq!(details.len(), 1);
    assert!(details[0].starts_with("a:"), "{}", details[0]);
    assert!(details[0].contains("where"), "{}", details[0]);
}

fn epoch_ms() -> u64 {
    crate::common::epoch_millis()
}

#[test]
fn orchestrator_never_executes_locally() {
    let mut local = ctx();
    local.local_role = NodeRole::Orchestrator;
    local.local_available_slots = 8;
    assert!(matches!(
        DefaultRoutePolicy.select_target(&local, &[]),
        RouteDecision::Defer { .. }
    ));
}

#[test]
fn orchestrator_candidates_are_not_routed_to() {
    let mut local = ctx();
    local.local_role = NodeRole::Orchestrator;
    let mut orchestrator = cand("o", 8, 8, 100);
    orchestrator.role = NodeRole::Orchestrator;
    assert!(matches!(
        DefaultRoutePolicy.select_target(&local, &[orchestrator]),
        RouteDecision::Defer { .. }
    ));
}

#[test]
fn draining_candidates_are_not_routed_to() {
    // 本地缺少诉求配额 → 只能转发；唯一 peer 正在 draining，应延后而非转发。
    let mut local = ctx();
    local.set_placement(require_claim(&[("gpu", 1)]));
    let mut peer = cand("draining", 8, 8, 100);
    peer.available_quotas = quotas(&[("gpu", 1)]);
    peer.draining = true;
    assert!(matches!(
        DefaultRoutePolicy.select_target(&local, &[peer]),
        RouteDecision::Defer { .. }
    ));
}

#[test]
fn draining_local_never_selected() {
    let mut local = ctx();
    local.local_draining = true;
    local.local_available_slots = 8;
    assert!(matches!(
        DefaultRoutePolicy.select_target(&local, &[]),
        RouteDecision::Defer { .. }
    ));
}

#[test]
fn dedicated_worker_preferred_over_both_with_equal_slots() {
    let local = ctx();
    let mut both = cand("both", 4, 8, 100);
    both.role = NodeRole::Both;
    let mut worker = cand("worker", 4, 8, 100);
    worker.role = NodeRole::Worker;
    assert_eq!(
        DefaultRoutePolicy.select_target(&local, &[both, worker]),
        RouteDecision::Remote {
            node_id: NodeId::from("worker".to_string()),
            endpoint_addr: "ep-worker".to_string(),
        }
    );
}
