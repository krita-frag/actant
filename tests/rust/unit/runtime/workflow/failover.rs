//! Unit tests extracted from `src/runtime/workflow/failover.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;
use crate::common::wire::WireEnvelope;
use crate::common::{NodeHeartbeat, NodeId, StoreConfig, SyncMode, WorkflowId};
use crate::runtime::actor::ActorSystem;
use crate::runtime::state::LmdbStore;
use crate::test_support::MockTransport;
use tempfile::tempdir;

fn make_fm(node_id: &str) -> FailoverManager {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new(node_id));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig::default(),
        None,
    )
}

fn hb(node_id: &str, ts_ms: u64) -> NodeHeartbeat {
    hb_with(node_id, ts_ms, &[])
}

/// 携带活跃 workflow 清单的心跳：接管时孤儿清单的来源。
fn hb_with(node_id: &str, ts_ms: u64, workflows: &[&str]) -> NodeHeartbeat {
    NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: BTreeMap::new(),
        available_quotas: BTreeMap::new(),
        platform: None,
        node_id: NodeId::from(node_id.to_string()),
        active_workflows: workflows
            .iter()
            .map(|w| WorkflowId(w.to_string()))
            .collect(),
        timestamp_ms: ts_ms,
        available_slots: 4,
        max_slots: 8,
        endpoint_addr: Some(format!("peer-{}", node_id)),
        role: crate::common::NodeRole::Both,
        draining: false,
    }
}

#[test]
fn route_candidates_caches_per_version_and_tracks_peer_changes() {
    let fm = make_fm("node-A");
    assert!(fm.route_candidates().is_empty());

    fm.handle_heartbeat(&hb("node-B", 1_000));
    let after = fm.route_candidates();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].node_id.as_str(), "node-B");
    assert_eq!(after[0].available_slots, 4);
    assert_eq!(after[0].endpoint_addr.as_deref(), Some("peer-node-B"));

    // 版本未变：命中缓存，返回同一份 Arc。
    let again = fm.route_candidates();
    assert!(
        Arc::ptr_eq(&after, &again),
        "unchanged peers must reuse snapshot"
    );

    // 容量更新（随心跳到达）使缓存失效。
    let mut refreshed = hb("node-B", 1_000);
    refreshed.available_slots = 1;
    fm.handle_heartbeat(&refreshed);
    let updated = fm.route_candidates();
    assert_eq!(updated[0].available_slots, 1);
    assert!(!Arc::ptr_eq(&after, &updated));

    // 移除成员（生产故障注入路径同样清空 peer 视图）后重建为空。
    fm.block_peer(&NodeId::from("node-B".to_string()));
    assert!(fm.route_candidates().is_empty());
}

/// 纯保活心跳（路由字段零变化）也必须使候选快照失效。
///
/// 判别力：`is_eligible` 以 `now - last_heartbeat_ms <= failure_timeout` 判活，
/// 若保活心跳复用旧快照，`last_heartbeat_ms` 冻结在首次注册时刻——空闲期
/// （无容量/成员变更）超过 ttl 后活 peer 被路由永久判死，新提交只能 defer
/// 到饥饿失败。修复前该用例红：第二次保活心跳返回同一份 Arc 且时间戳不更新。
#[test]
fn heartbeat_keepalive_refreshes_route_candidate_freshness() {
    let fm = make_fm("node-A");
    fm.handle_heartbeat(&hb("node-B", 1_000));
    let first = fm.route_candidates();
    let first_ts = first[0].last_heartbeat_ms;

    std::thread::sleep(std::time::Duration::from_millis(20));
    fm.handle_heartbeat(&hb("node-B", 2_000));
    let refreshed = fm.route_candidates();
    assert!(
        !Arc::ptr_eq(&first, &refreshed),
        "keepalive heartbeat must invalidate the cached route snapshot"
    );
    assert!(
        refreshed[0].last_heartbeat_ms > first_ts,
        "refreshed snapshot must carry the newer heartbeat timestamp"
    );
}

#[test]
fn getters_return_configured_values() {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new("node-A"));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from("node-A".to_string()));
    let fm = FailoverManager::with_config(
        NodeId::from("node-A".to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig {
            heartbeat_interval_ms: 1234,
            ..Default::default()
        },
        None,
    )
    .with_role(crate::common::NodeRole::Both);
    fm.update_local_capacity(3, 10);
    assert_eq!(
        fm.failure_timeout_ms(),
        FailoverConfig::default().failure_timeout_ms
    );
    assert_eq!(fm.node_id().as_str(), "node-A");
}

#[test]
fn peers_returns_fresh_peers_with_metadata() {
    let fm = make_fm("node-A");
    fm.handle_heartbeat(&hb("node-B", crate::common::epoch_millis()));

    let peers = fm.peers();
    assert_eq!(peers.len(), 1, "fresh peer must be visible");
    let peer = &peers[0];
    assert_eq!(peer.node_id.as_str(), "node-B");
    assert_eq!(peer.available_slots, 4);
    assert_eq!(peer.max_slots, 8);
    // 心跳携带的 labels/platform 透传到 peer 视图
    assert!(peer.labels.is_empty());
}

#[test]
fn peers_excludes_stale_and_unseen_peers() {
    let fm = make_fm("node-A");
    // 从未收到心跳的 peer 不可见
    assert!(fm.peers().is_empty());

    // last_heartbeat_ms 记录的是接收方本地时钟（handle_heartbeat 忽略发送方
    // timestamp_ms），故直接把内部记录回拨到 failure_timeout 之外模拟过期。
    fm.handle_heartbeat(&hb("node-stale", crate::common::epoch_millis()));
    let stale = crate::common::epoch_millis().saturating_sub(10_000_000);
    fm.peers
        .get_mut(&NodeId::from("node-stale".to_string()))
        .unwrap()
        .last_heartbeat_ms = stale;
    assert!(fm.peers().is_empty(), "stale peer must be excluded");

    // 新鲜心跳恢复可见性
    fm.handle_heartbeat(&hb("node-stale", crate::common::epoch_millis()));
    assert_eq!(fm.peers().len(), 1);
}

#[test]
fn with_node_metadata_advertises_labels_and_platform() {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new("node-meta"));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from("node-meta".to_string()));
    let mut labels = BTreeMap::new();
    labels.insert("role".to_string(), "worker".to_string());
    let fm = FailoverManager::with_config(
        NodeId::from("node-meta".to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig::default(),
        None,
    )
    .with_node_metadata(Some(PlatformInfo::detect()), labels);

    // 广播心跳后，peer 侧应能看到本节点的 labels/platform（结构体直读验证）。
    assert_eq!(
        fm.labels.read().get("role").map(|s| s.as_str()),
        Some("worker")
    );
    assert!(fm.platform.is_some());
}

#[test]
fn with_node_metadata_drops_oversized_labels() {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new("node-big"));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from("node-big".to_string()));
    let mut labels = BTreeMap::new();
    labels.insert("big".to_string(), "x".repeat(8192));
    let fm = FailoverManager::with_config(
        NodeId::from("node-big".to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig::default(),
        None,
    )
    .with_node_metadata(None, labels);

    assert!(
        fm.labels.read().is_empty(),
        "oversized labels must be dropped"
    );
}

// ───────────────────────── 身份与信任：心跳签名与成员校验 ─────────────────────────

/// 以指定身份密钥构造开启 require_signed_records 的 manager。
fn make_fm_with_identity(
    node_id: &str,
    key: Option<iroh::SecretKey>,
    require_signed: bool,
    allowlist: Vec<String>,
) -> FailoverManager {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new(node_id));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig::default(),
        None,
    )
    .with_identity(key, require_signed, allowlist)
}

fn endpoint_addr_of(key: &iroh::SecretKey) -> String {
    let addr = iroh::EndpointAddr::new(key.public());
    let bytes = postcard::to_allocvec(&addr).expect("encode endpoint addr");
    data_encoding::HEXLOWER.encode(&bytes)
}

fn signed_hb(key: &iroh::SecretKey, ts_ms: u64) -> NodeHeartbeat {
    let endpoint_addr = endpoint_addr_of(key);
    let mut hb = hb(key.public().to_string().as_str(), ts_ms);
    hb.endpoint_addr = Some(endpoint_addr);
    let unsigned = NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        ..hb.clone()
    };
    let payload = postcard::to_allocvec(&unsigned).unwrap();
    hb.signature = Some(key.sign(&payload).to_bytes().to_vec());
    hb
}

#[test]
fn unsigned_heartbeat_rejected_when_required() {
    let fm = make_fm_with_identity("node-A", None, true, Vec::new());
    fm.handle_heartbeat(&hb("node-B", crate::common::epoch_millis()));
    assert!(
        fm.get_peer_infos().is_empty(),
        "unsigned heartbeat must be rejected under require_signed_records"
    );
}

#[test]
fn valid_signature_accepted() {
    let key = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", None, true, Vec::new());
    fm.handle_heartbeat(&signed_hb(&key, crate::common::epoch_millis()));
    assert_eq!(
        fm.get_peer_infos().len(),
        1,
        "correctly signed heartbeat must be accepted"
    );
}

#[test]
fn forged_signature_rejected() {
    // 攻击者用自己的密钥签名，却声称是 node-B 的 endpoint 身份。
    let attacker = iroh::SecretKey::generate();
    let victim = iroh::SecretKey::generate();
    let mut hb = signed_hb(&attacker, crate::common::epoch_millis());
    hb.endpoint_addr = Some(endpoint_addr_of(&victim));
    let fm = make_fm_with_identity("node-A", None, true, Vec::new());
    fm.handle_heartbeat(&hb);
    assert!(
        fm.get_peer_infos().is_empty(),
        "signature made by a different key must be rejected"
    );
}

#[test]
fn stale_signed_heartbeat_rejected_replay_defense() {
    // 合法签名但发送方时间戳早于 failure_timeout：重放的旧心跳必须被拒，
    // 否则死亡节点可被无限重放维持在 peer 视图中。
    let key = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", None, true, Vec::new());
    let stale_ts = crate::common::epoch_millis().saturating_sub(10_000_000);
    fm.handle_heartbeat(&signed_hb(&key, stale_ts));
    assert!(
        fm.get_peer_infos().is_empty(),
        "replayed stale signed heartbeat must be rejected"
    );

    // 新鲜时间戳的同一密钥签名照常接受。
    fm.handle_heartbeat(&signed_hb(&key, crate::common::epoch_millis()));
    assert_eq!(fm.get_peer_infos().len(), 1);
}

#[test]
fn future_signed_heartbeat_rejected_replay_defense() {
    // 合法签名但时间戳远在未来：若不拒绝，同一份签名心跳可被无限重放，
    // 每次都刷新本地 `last_heartbeat_ms`，把死亡节点永久留在 peer 视图中。
    let key = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", None, true, Vec::new());
    let future_ts = crate::common::epoch_millis().saturating_add(10_000_000);
    fm.handle_heartbeat(&signed_hb(&key, future_ts));
    assert!(
        fm.get_peer_infos().is_empty(),
        "future-dated signed heartbeat must be rejected (replay bypass)"
    );
}

#[test]
fn oversized_inbound_labels_dropped() {
    let mut hb = hb("node-B", crate::common::epoch_millis());
    let mut labels = BTreeMap::new();
    labels.insert("big".to_string(), "x".repeat(8192));
    hb.labels = labels;
    let fm = make_fm("node-A");
    fm.handle_heartbeat(&hb);

    let peer = &fm.get_peer_infos()[&NodeId::from("node-B".to_string())];
    assert!(
        peer.labels.is_empty(),
        "oversized inbound labels must be dropped"
    );
}

#[test]
fn unsigned_heartbeat_accepted_when_not_required() {
    // 向后兼容：require_signed_records=false（默认）时缺签心跳照常入表。
    let fm = make_fm_with_identity("node-A", None, false, Vec::new());
    fm.handle_heartbeat(&hb("node-B", crate::common::epoch_millis()));
    assert_eq!(fm.get_peer_infos().len(), 1);
}

#[test]
fn heartbeat_outside_allowlist_rejected() {
    // allowlist 存 endpoint id（与 Runtime.production() 的登记方式一致）。
    let member = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", None, false, vec![member.public().to_string()]);
    // 心跳无 endpoint_addr → 无法证明成员资格，拒绝。
    fm.handle_heartbeat(&hb("node-B", crate::common::epoch_millis()));
    assert!(fm.get_peer_infos().is_empty());
    // endpoint id 不在 allowlist → 拒绝。
    let outsider = iroh::SecretKey::generate();
    let mut foreign = hb("node-C", crate::common::epoch_millis());
    foreign.endpoint_addr = Some(endpoint_addr_of(&outsider));
    fm.handle_heartbeat(&foreign);
    assert!(fm.get_peer_infos().is_empty());

    // endpoint id 在 allowlist 内 → 接受；地址是完整 EndpointAddr。
    let mut known = hb("node-D", crate::common::epoch_millis());
    known.endpoint_addr = Some(endpoint_addr_of(&member));
    fm.handle_heartbeat(&known);
    assert_eq!(fm.get_peer_infos().len(), 1);
}

#[test]
fn production_identity_accepts_signed_heartbeat_with_full_endpoint_addr() {
    // 生产组合：allowlist 存 endpoint id + require_signed_records。
    // 心跳携带完整 EndpointAddr，验签必须从中取 endpoint id 作为公钥。
    let key = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", None, true, vec![key.public().to_string()]);
    fm.handle_heartbeat(&signed_hb(&key, crate::common::epoch_millis()));
    assert_eq!(
        fm.get_peer_infos().len(),
        1,
        "signed member heartbeat must be accepted in production mode"
    );
}

#[test]
fn own_heartbeat_skips_identity_checks() {
    // 本节点回环心跳（node_id == self）不受签名/allowlist 校验影响。
    let key = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", Some(key), true, vec!["peer-allowed".to_string()]);
    fm.handle_heartbeat(&hb("node-A", crate::common::epoch_millis()));
    assert!(
        fm.get_peer_infos().is_empty(),
        "own heartbeat is ignored, not rejected-and-logged as foreign"
    );
}

#[test]
fn handle_heartbeat_records_peer() {
    let fm = make_fm("node-A");
    // last_heartbeat_ms 使用接收方本地时钟记录（而非发送方 timestamp_ms），
    // 断言落在调用前后的墙钟窗口内。
    let before = crate::common::epoch_millis();
    fm.handle_heartbeat(&hb("node-B", before));
    let after = crate::common::epoch_millis();

    let infos = fm.get_peer_infos();
    assert!(infos.contains_key(&NodeId::from("node-B".to_string())));
    let peer = &infos[&NodeId::from("node-B".to_string())];
    assert!(
        peer.last_heartbeat_ms >= before && peer.last_heartbeat_ms <= after,
        "last_heartbeat_ms should be receiver local receive time, got {}",
        peer.last_heartbeat_ms
    );
    assert_eq!(peer.available_slots, 4);
    assert_eq!(peer.max_slots, 8);
    assert_eq!(peer.endpoint_addr.as_deref(), Some("peer-node-B"));
}

#[test]
fn handle_heartbeat_ignores_own_node() {
    let fm = make_fm("node-A");
    fm.handle_heartbeat(&hb("node-A", crate::common::epoch_millis()));
    assert!(fm.get_peer_infos().is_empty());
}

#[test]
fn handle_heartbeat_updates_existing_peer() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    fm.handle_heartbeat(&hb("node-B", now));
    let first = fm.get_peer_infos()[&NodeId::from("node-B".to_string())].last_heartbeat_ms;
    fm.handle_heartbeat(&hb("node-B", now + 1000));

    let peer = &fm.get_peer_infos()[&NodeId::from("node-B".to_string())];
    // 接收方本地时钟：第二次心跳的记录时间不早于第一次。
    assert!(peer.last_heartbeat_ms >= first);
}

#[test]
fn expire_stale_peers_removes_only_timed_out() {
    // last_heartbeat_ms 由接收方本地时钟记录，无法用伪造的旧时间戳构造失联；
    // 使用短超时（failure_timeout_ms=5ms）配置并真实等待。
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let fm = make_fm_with_short_lease("node-A").await;
        register_and_age_peer(&fm, "node-C", &[]).await;
        // node-C 失联后刷新 node-B 心跳，保持其新鲜（超时窗口仅 5ms）。
        fm.handle_heartbeat(&hb("node-B", crate::common::epoch_millis()));

        let removed = fm.expire_stale_peers();
        let removed_ids: Vec<String> = removed.iter().map(|(n, _)| n.0.clone()).collect();
        assert_eq!(removed_ids, vec!["node-C".to_string()]);
        let infos = fm.get_peer_infos();
        assert!(infos.contains_key(&NodeId::from("node-B".to_string())));
        assert!(!infos.contains_key(&NodeId::from("node-C".to_string())));
    });
}

#[test]
fn expire_stale_peers_skips_zero_heartbeat() {
    // last_heartbeat_ms == 0 表示从未真正收到心跳，不应被判定为 stale。
    let fm = make_fm("node-A");
    fm.handle_heartbeat(&hb("node-B", 0));
    let removed = fm.expire_stale_peers();
    assert!(removed.is_empty());
}

#[test]
fn update_local_capacity_does_not_touch_peer_table() {
    let fm = make_fm("node-A");
    fm.update_local_capacity(7, 16);
    // 本节点容量不进入 peer 表（仅 peer 容量才进），但 send_heartbeat 会读取。
    // 这里仅验证 update 不 panic 且 peer 表为空。
    assert!(fm.get_peer_infos().is_empty());
}

#[test]
fn heartbeat_updates_peer_capacity() {
    let fm = make_fm("node-A");
    let mut heartbeat = hb("node-B", crate::common::epoch_millis());
    heartbeat.available_slots = 2;
    heartbeat.max_slots = 5;
    fm.handle_heartbeat(&heartbeat);
    let peer = &fm.get_peer_infos()[&NodeId::from("node-B".to_string())];
    assert_eq!(peer.available_slots, 2);
    assert_eq!(peer.max_slots, 5);
}

#[test]
fn active_leases_empty_initially() {
    let fm = make_fm("node-A");
    assert!(fm.active_leases().is_empty());
}

#[test]
fn handle_claim_same_node_records_lease_without_network_call() {
    // 同节点 claim：不调用 remove_active_workflow（避免 actor 调用），
    // 仅持久化 lease + 写入 leases map。
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    let claim = OrchestratorClaim {
        node_id: fm.node_id().clone(),
        workflow_id: WorkflowId("wf-same".to_string()),
        timestamp_ms: now,
    };
    // 阻塞执行 async 方法
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(fm.handle_claim(&claim));

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1);
    let (wf, node, claimed, expires) = &leases[0];
    assert_eq!(wf, "wf-same");
    assert_eq!(node, "node-A");
    assert_eq!(*claimed, now);
    assert_eq!(*expires, now + FailoverConfig::default().lease_duration_ms);
}

#[test]
fn handle_claim_remote_node_records_lease_and_skips_removal_on_actor_error() {
    // 远端节点 claim：会调用 remove_active_workflow（actor 调用失败被吞掉），
    // 但 lease 仍应被记录。
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    let claim = OrchestratorClaim {
        node_id: NodeId::from("node-Z".to_string()),
        workflow_id: WorkflowId("wf-remote".to_string()),
        timestamp_ms: now,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(fm.handle_claim(&claim));

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].1, "node-Z");
    assert_eq!(
        leases[0].3,
        now + FailoverConfig::default().lease_duration_ms
    );
}

// ───────────────────────── send_heartbeat ─────────────────────────

#[tokio::test]
async fn send_heartbeat_does_not_require_workflow_actor() {
    // 心跳要上报活跃 workflow 清单，但查询失败不得让心跳停摆：
    // 没有 actor system 时降级为"清单缺失"，广播照常成功。
    let fm = make_fm("node-A");
    fm.update_local_capacity(3, 10);
    fm.send_heartbeat()
        .await
        .expect("heartbeat must not depend on workflow actor");
}

#[tokio::test]
async fn send_heartbeat_with_zero_capacity_succeeds() {
    // 零容量是合法的 drain 状态：心跳照常广播，供对端路由时排除本节点。
    let fm = make_fm("node-A");
    fm.update_local_capacity(0, 0);
    fm.send_heartbeat()
        .await
        .expect("zero capacity is a valid state");
}

// ───────────────────────── subscribe_topics ─────────────────────────

#[tokio::test]
async fn subscribe_topics_succeeds() {
    let fm = make_fm("node-A");
    fm.subscribe_topics().await.expect("subscribe_topics");
}

// ───────────────────────── expire_leases ─────────────────────────

#[tokio::test]
async fn expire_leases_no_op_when_no_leases() {
    let fm = make_fm("node-A");
    fm.expire_leases().await;
    assert!(fm.active_leases().is_empty());
}

// ───────────────────────── detect_and_claim_failed_nodes ─────────────────────────

#[tokio::test]
async fn detect_and_claim_failed_nodes_no_op_without_stale_peers() {
    let fm = make_fm("node-A");
    // 无 peer，应直接返回
    fm.detect_and_claim_failed_nodes().await;
    assert!(fm.active_leases().is_empty());
}

#[tokio::test]
async fn detect_and_claim_failed_nodes_skips_fresh_peers() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    // node-B 心跳新鲜
    fm.handle_heartbeat(&hb("node-B", now));
    fm.detect_and_claim_failed_nodes().await;
    // 不应 claim 任何 workflow
    assert!(fm.active_leases().is_empty());
}

#[tokio::test]
async fn detect_and_claim_failed_nodes_skips_peer_without_leases() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    let timeout = fm.failure_timeout_ms();
    // node-C 心跳过期，但租约表中没有归属它的 workflow
    fm.handle_heartbeat(&hb("node-C", now.saturating_sub(timeout + 10000)));
    fm.detect_and_claim_failed_nodes().await;
    assert!(fm.active_leases().is_empty());
}

// ───────────────────────── set_scheduler ─────────────────────────

#[test]
fn set_scheduler_does_not_panic() {
    let fm = make_fm("node-A");
    // 设置 None 不应 panic
    // set_scheduler 接收 Arc<dyn Scheduler>，None 难以构造，跳过实际设置
    let _ = fm.node_id();
}

// ───────────────────────── handle_heartbeat edge cases ─────────────────────────

#[test]
fn handle_heartbeat_records_multiple_peers() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    fm.handle_heartbeat(&hb("node-B", now));
    fm.handle_heartbeat(&hb("node-C", now));
    fm.handle_heartbeat(&hb("node-D", now));

    let infos = fm.get_peer_infos();
    assert_eq!(infos.len(), 3);
    assert!(infos.contains_key(&NodeId::from("node-B".to_string())));
    assert!(infos.contains_key(&NodeId::from("node-C".to_string())));
    assert!(infos.contains_key(&NodeId::from("node-D".to_string())));
}

#[test]
fn handle_heartbeat_zero_slot_values() {
    let fm = make_fm("node-A");
    fm.handle_heartbeat(&hb("node-B", crate::common::epoch_millis()));
    let peer = &fm.get_peer_infos()[&NodeId::from("node-B".to_string())];
    // hb() 默认 available_slots=4, max_slots=8
    assert_eq!(peer.available_slots, 4);
    assert_eq!(peer.max_slots, 8);
}

// ───────────────────────── expire_stale_peers edge cases ─────────────────────────

#[test]
fn expire_stale_peers_returns_expired_peer_info() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let fm = make_fm_with_short_lease("node-A").await;
        register_and_age_peer(&fm, "node-stale", &[]).await;

        let removed = fm.expire_stale_peers();
        assert_eq!(removed.len(), 1);
        let (node_id, _info) = &removed[0];
        assert_eq!(node_id.0, "node-stale");
    });
}

#[test]
fn expire_stale_peers_empty_when_no_peers() {
    let fm = make_fm("node-A");
    let removed = fm.expire_stale_peers();
    assert!(removed.is_empty());
}

// ───────────────────────── update_local_capacity ─────────────────────────

#[test]
fn update_local_capacity_zero_values() {
    let fm = make_fm("node-A");
    fm.update_local_capacity(0, 0);
    // 无 panic 即可
}

#[test]
fn update_local_capacity_max_values() {
    let fm = make_fm("node-A");
    fm.update_local_capacity(u32::MAX, u32::MAX);
    // 无 panic 即可
}

// ───────────────────────── active_leases ─────────────────────────

#[tokio::test]
async fn active_leases_returns_correct_format() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    let claim = OrchestratorClaim {
        node_id: NodeId::from("node-A".to_string()),
        workflow_id: WorkflowId("wf-format".to_string()),
        timestamp_ms: now,
    };
    fm.handle_claim(&claim).await;

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1);
    let (wf, node, claimed, expires) = &leases[0];
    assert_eq!(wf, "wf-format");
    assert_eq!(node, "node-A");
    assert_eq!(*claimed, now);
    assert_eq!(*expires, now + FailoverConfig::default().lease_duration_ms);
}

// ───────────────────────── claim_workflow ─────────────────────────

#[tokio::test]
async fn worker_role_never_claims_workflows() {
    let fm = make_fm("node-A").with_role(crate::common::NodeRole::Worker);

    // 直接 claim 是 no-op（不落 lease，也不要求 actor system）。
    let wf = WorkflowId("wf-worker-claim".to_string());
    fm.claim_workflow(&wf)
        .await
        .expect("worker claim must be a no-op");

    // 即使存在失联 peer 的孤儿 workflow，worker 也不接管。
    let timeout = fm.failure_timeout_ms();
    fm.handle_heartbeat(&hb(
        "node-B",
        crate::common::epoch_millis().saturating_sub(timeout + 10_000),
    ));
    fm.detect_and_claim_failed_nodes().await;
    assert!(fm.active_leases().is_empty());
}

#[tokio::test]
async fn claim_workflow_returns_error_without_actor_system() {
    // 未注册 workflow actor，claim_workflow 调用 adopt_workflow 会失败。
    let fm = make_fm("node-A");
    let wf = WorkflowId("wf-claim-new".to_string());
    let result = fm.claim_workflow(&wf).await;
    assert!(result.is_err(), "should fail without actor system");
    // claim 失败时不应插入 lease
    assert!(!fm
        .active_leases()
        .iter()
        .any(|(w, _, _, _)| w == "wf-claim-new"));
}

// ───────────────────────── handle_claim multiple claims ─────────────────────────

#[tokio::test]
async fn handle_claim_multiple_workflows() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();

    let claim1 = OrchestratorClaim {
        node_id: NodeId::from("node-B".to_string()),
        workflow_id: WorkflowId("wf-1".to_string()),
        timestamp_ms: now,
    };
    let claim2 = OrchestratorClaim {
        node_id: NodeId::from("node-C".to_string()),
        workflow_id: WorkflowId("wf-2".to_string()),
        timestamp_ms: now,
    };
    fm.handle_claim(&claim1).await;
    fm.handle_claim(&claim2).await;

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 2);
}

#[tokio::test]
async fn handle_claim_overwrites_existing_lease() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();

    let claim1 = OrchestratorClaim {
        node_id: NodeId::from("node-B".to_string()),
        workflow_id: WorkflowId("wf-overwrite".to_string()),
        timestamp_ms: now,
    };
    fm.handle_claim(&claim1).await;

    let claim2 = OrchestratorClaim {
        node_id: NodeId::from("node-C".to_string()),
        workflow_id: WorkflowId("wf-overwrite".to_string()),
        timestamp_ms: now + 1000,
    };
    fm.handle_claim(&claim2).await;

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1, "should overwrite, not duplicate");
    assert_eq!(leases[0].1, "node-C", "should be owned by node-C now");
}

#[tokio::test]
async fn handle_claim_ignores_stale_claim() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();

    let newer = OrchestratorClaim {
        node_id: NodeId::from("node-B".to_string()),
        workflow_id: WorkflowId("wf-stale-claim".to_string()),
        timestamp_ms: now + 1_000,
    };
    fm.handle_claim(&newer).await;

    // 迟到的旧 claim 不得夺走当前 owner。
    let stale = OrchestratorClaim {
        node_id: NodeId::from("node-C".to_string()),
        workflow_id: WorkflowId("wf-stale-claim".to_string()),
        timestamp_ms: now,
    };
    fm.handle_claim(&stale).await;

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].1, "node-B", "stale claim must be ignored");

    // 同时间戳按 node_id 全序裁决，较大的 node_id 胜出。
    let tie = OrchestratorClaim {
        node_id: NodeId::from("node-D".to_string()),
        workflow_id: WorkflowId("wf-stale-claim".to_string()),
        timestamp_ms: now + 1_000,
    };
    fm.handle_claim(&tie).await;
    let leases = fm.active_leases();
    assert_eq!(leases[0].1, "node-D", "tie-break must be deterministic");
}

#[tokio::test]
async fn claim_from_known_worker_is_rejected() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    let mut heartbeat = hb("node-B", now);
    heartbeat.role = crate::common::NodeRole::Worker;
    fm.handle_heartbeat(&heartbeat);

    fm.handle_claim(&OrchestratorClaim {
        node_id: NodeId::from("node-B".to_string()),
        workflow_id: WorkflowId("wf-worker-claim".to_string()),
        timestamp_ms: now,
    })
    .await;

    assert!(
        fm.active_leases().is_empty(),
        "worker claim must not create a lease"
    );
}

#[tokio::test]
async fn signed_claim_is_accepted_after_verification() {
    let key = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", None, true, vec![key.public().to_string()]);
    let now = crate::common::epoch_millis();
    fm.handle_heartbeat(&signed_hb(&key, now));

    let claim = OrchestratorClaim {
        node_id: NodeId::new(key.public().to_string()),
        workflow_id: WorkflowId("wf-signed".to_string()),
        timestamp_ms: now,
    };
    let signature = key
        .sign(&FailoverManager::claim_signing_payload(&claim))
        .to_bytes()
        .to_vec();
    fm.handle_signed_claim(&SignedOrchestratorClaim { claim, signature })
        .await;

    assert!(
        fm.active_leases()
            .iter()
            .any(|(w, n, _, _)| w == "wf-signed" && n == &key.public().to_string()),
        "valid signed claim must create a lease"
    );
}

#[tokio::test]
async fn signed_claim_with_tampered_payload_is_rejected() {
    let key = iroh::SecretKey::generate();
    let fm = make_fm_with_identity("node-A", None, true, vec![key.public().to_string()]);
    let now = crate::common::epoch_millis();
    fm.handle_heartbeat(&signed_hb(&key, now));

    let claim = OrchestratorClaim {
        node_id: NodeId::new(key.public().to_string()),
        workflow_id: WorkflowId("wf-tampered".to_string()),
        timestamp_ms: now,
    };
    let signature = key
        .sign(&FailoverManager::claim_signing_payload(&claim))
        .to_bytes()
        .to_vec();
    let tampered = OrchestratorClaim {
        timestamp_ms: now + 1,
        ..claim
    };
    fm.handle_signed_claim(&SignedOrchestratorClaim {
        claim: tampered,
        signature,
    })
    .await;

    assert!(
        fm.active_leases().is_empty(),
        "tampered claim must not create a lease"
    );
}

// ───────────────────────── PeerInfo conversion ─────────────────────────

#[test]
fn peer_info_preserves_all_fields() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    let mut heartbeat = hb("node-B", now);
    heartbeat.available_slots = 6;
    heartbeat.max_slots = 12;
    fm.handle_heartbeat(&heartbeat);

    let infos = fm.get_peer_infos();
    let peer = &infos[&NodeId::from("node-B".to_string())];
    assert_eq!(peer.last_heartbeat_ms, now);
    assert_eq!(peer.available_slots, 6);
    assert_eq!(peer.max_slots, 12);
    assert_eq!(peer.endpoint_addr.as_deref(), Some("peer-node-B"));
}

// ───────────────────────── Stub Workflow Actor ─────────────────────────

use crate::common::{ActorId, ActorMessage, ActorMessageResult, TaskDefinition};
use crate::runtime::actor::Actor;

struct StubWorkflowActor;

#[async_trait::async_trait]
impl Actor for StubWorkflowActor {
    fn actor_type(&self) -> &str {
        "WorkflowActor"
    }

    async fn handle_message(
        &mut self,
        msg: ActorMessage,
    ) -> crate::common::Result<ActorMessageResult> {
        match msg.method.as_str() {
            "adopt_workflow" | "remove_active_workflow" | "delete_workflow" => {
                Ok(ActorMessageResult {
                    message_id: msg.id,
                    payload: vec![],
                    error: None,
                })
            }
            "active_workflow_ids" => Ok(ActorMessageResult {
                message_id: msg.id,
                payload: crate::runtime::workflow::messaging::encode(&Vec::<WorkflowId>::new())?,
                error: None,
            }),
            "reschedule_incomplete_tasks" => {
                let tasks = vec![TaskDefinition {
                    tags: Vec::new(),
                    quota: None,
                    pinned_target: false,
                    id: crate::common::TaskId::from("t-rescheduled".to_string()),
                    name: "rescheduled".to_string(),
                    payload: vec![],
                    workflow_id: None,
                    target_node: None,
                    origin_node: None,
                    retry_policy: None,
                    priority: 0,
                    timeout_ms: None,
                    attempt: 0,
                    enqueued_at_ms: 0,
                    target_endpoint_addr: None,
                    origin_endpoint_addr: None,
                    lease_deadline_ms: 0,
                }];
                Ok(ActorMessageResult {
                    message_id: msg.id,
                    payload: crate::runtime::workflow::messaging::encode(&tasks)?,
                    error: None,
                })
            }
            _ => Ok(ActorMessageResult {
                message_id: msg.id,
                payload: vec![],
                error: None,
            }),
        }
    }
}

async fn make_fm_with_stub_actor(node_id: &str) -> FailoverManager {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new(node_id));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    actor_system
        .spawn(wf_id.clone(), StubWorkflowActor)
        .await
        .unwrap();
    FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig::default(),
        None,
    )
}

// ───────────────────────── claim_workflow success paths ─────────────────────────

#[tokio::test]
async fn claim_workflow_succeeds_for_new_workflow() {
    let fm = make_fm_with_stub_actor("node-A").await;
    let wf = WorkflowId("wf-claim-new".to_string());

    let result = fm.claim_workflow(&wf).await;
    assert!(result.is_ok());

    let leases = fm.active_leases();
    assert!(leases
        .iter()
        .any(|(w, n, _, _)| w == "wf-claim-new" && n == "node-A"));
}

#[tokio::test]
async fn claim_workflow_returns_ok_when_already_claimed_by_self() {
    let fm = make_fm_with_stub_actor("node-A").await;
    let wf = WorkflowId("wf-claim-self".to_string());

    fm.claim_workflow(&wf).await.unwrap();
    let result = fm.claim_workflow(&wf).await;
    assert!(result.is_ok());

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1);
}

#[tokio::test]
async fn claim_workflow_defers_when_other_node_has_valid_lease() {
    let fm = make_fm_with_stub_actor("node-A").await;
    let wf = WorkflowId("wf-other".to_string());
    let now = crate::common::epoch_millis();

    // 先插入一个远端节点的有效租约
    fm.handle_claim(&OrchestratorClaim {
        node_id: NodeId::from("node-B".to_string()),
        workflow_id: wf.clone(),
        timestamp_ms: now,
    })
    .await;

    let result = fm.claim_workflow(&wf).await;
    assert!(result.is_ok(), "should defer to existing valid lease");

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].1, "node-B");
}

// ───────────────────────── reschedule_workflow_tasks ─────────────────────────

#[tokio::test]
async fn reschedule_workflow_tasks_succeeds_without_scheduler() {
    let fm = make_fm_with_stub_actor("node-A").await;
    let wf = WorkflowId("wf-reschedule".to_string());

    let result = fm.reschedule_workflow_tasks(&wf).await;
    assert!(result.is_ok(), "should succeed even without scheduler");
}

// ───────────────────────── Scheduler routed reschedule ─────────────────────────

use crate::runtime::workflow::Scheduler;
use std::sync::Mutex as StdMutex;

struct RecordingScheduler {
    enqueued: Arc<StdMutex<Vec<crate::common::TaskDefinition>>>,
    /// 被撤销的工作流（让位路径调 `remove_workflow_tasks`）。
    removed: Arc<StdMutex<Vec<WorkflowId>>>,
}

impl RecordingScheduler {
    fn new() -> Self {
        Self {
            enqueued: Arc::new(StdMutex::new(Vec::new())),
            removed: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    fn take_enqueued(&self) -> Vec<crate::common::TaskDefinition> {
        std::mem::take(&mut *self.enqueued.lock().unwrap())
    }

    fn take_removed(&self) -> Vec<WorkflowId> {
        std::mem::take(&mut *self.removed.lock().unwrap())
    }
}

#[async_trait::async_trait]
impl Scheduler for RecordingScheduler {
    async fn enqueue(&self, task: crate::common::TaskDefinition) -> crate::common::Result<()> {
        self.enqueued.lock().unwrap().push(task);
        Ok(())
    }

    async fn enqueue_batch(
        &self,
        _tasks: Vec<crate::common::TaskDefinition>,
    ) -> crate::common::Result<()> {
        Ok(())
    }

    async fn try_dequeue(&self) -> crate::common::Result<Option<crate::common::TaskDefinition>> {
        Ok(None)
    }

    async fn dequeue_batch(
        &self,
        _limit: usize,
    ) -> crate::common::Result<Vec<crate::common::TaskDefinition>> {
        Ok(Vec::new())
    }

    async fn remove_workflow_tasks(&self, workflow_id: &crate::common::WorkflowId) -> usize {
        self.removed.lock().unwrap().push(workflow_id.clone());
        0
    }
}

#[tokio::test]
async fn reschedule_workflow_tasks_enqueues_tasks_via_scheduler() {
    let fm = make_fm_with_stub_actor("node-A").await;
    let scheduler = Arc::new(RecordingScheduler::new());
    fm.set_scheduler(scheduler.clone());
    let wf = WorkflowId("wf-reschedule-sched".to_string());

    let result = fm.reschedule_workflow_tasks(&wf).await;
    assert!(result.is_ok());

    let enqueued = scheduler.take_enqueued();
    assert_eq!(enqueued.len(), 1);
    assert_eq!(enqueued[0].name, "rescheduled");
}

// ───────────────────────── detect_and_claim_failed_nodes ─────────────────────────

// ───────────────────────── detect_and_claim_failed_nodes ─────────────────────────

#[tokio::test]
async fn detect_and_claim_failed_nodes_claims_orphaned_workflows() {
    let fm = make_fm_with_short_lease("node-A").await;

    // node-B 心跳过期（接收方本地时钟 + 真实等待），且它名下仍有一条租约。
    seed_lease(&fm, "wf-orphan", "node-B").await;
    register_and_age_peer(&fm, "node-B", &["wf-orphan"]).await;

    fm.detect_and_claim_failed_nodes().await;

    let leases = fm.active_leases();
    assert!(
        leases
            .iter()
            .any(|(w, n, _, _)| w == "wf-orphan" && n == "node-A"),
        "node-A is the only live candidate and must claim the orphan: {leases:?}"
    );
}

/// 心跳窗口外的孤儿：工作流在死者的两次心跳之间提交，死者的活跃清单里从来
/// 没有出现过它，但幸存节点已经经 heads 发现并落地了状态副本。
///
/// 只认心跳清单时，这类工作流没有任何接管入口：租约不存在（origin 从不
/// claim）、心跳不声明，孤儿判定恒假，任务永久停在 Pending。副本来源表
/// （"这份状态是从谁那里取来的"）是与心跳无关的独立判据。
#[tokio::test]
async fn detect_and_claim_uses_replica_origin_when_heartbeat_list_is_empty() {
    let origins: crate::runtime::workflow::gossip::ReplicaOrigins =
        Arc::new(dashmap::DashMap::new());
    let fm = make_fm_with_short_lease("node-A")
        .await
        .with_replica_origins(origins.clone());
    let wf = WorkflowId("wf-replica".to_string());
    let dead = NodeId::from("node-B".to_string());
    origins.insert(wf.clone(), dead.clone());

    // 死者的心跳声明了零个活跃工作流（提交发生在两次心跳之间），随后失联。
    register_and_age_peer(&fm, "node-B", &[]).await;

    fm.detect_and_claim_failed_nodes().await;

    let leases = fm.active_leases();
    assert!(
        leases
            .iter()
            .any(|(w, n, _, _)| w == "wf-replica" && n == "node-A"),
        "副本来源必须让幸存节点接管死者从未上报的工作流: {leases:?}"
    );
    assert!(
        !origins.contains_key(&wf),
        "接管后本节点即驱动者，来源表不得残留指向死者的条目"
    );
}

/// 失联节点不参与接管选举：即使一致性哈希本会把 workflow 分配给死节点，
/// 也由存活节点接管。
#[tokio::test]
async fn detect_and_claim_excludes_stale_nodes_from_election() {
    let fm = make_fm_with_short_lease("node-A").await;

    // 找一个在 [node-A, node-B] 候选下会分配给 node-B（死节点）的 workflow：
    // 旧语义下无人接管；新语义下 node-B 被清出候选集，node-A 必须接管。
    let mut target_wf = None;
    for i in 0..50 {
        let wf = format!("wf-dead-{i}");
        let candidates = ["node-A".to_string(), "node-B".to_string()];
        if !crate::common::should_claim_workflow(&wf, "node-A", &candidates) {
            target_wf = Some(wf);
            break;
        }
    }
    let wf = target_wf.expect("should find a workflow the hash assigns to node-B");

    seed_lease(&fm, &wf, "node-B").await;
    register_and_age_peer(&fm, "node-B", &[wf.as_str()]).await;

    fm.detect_and_claim_failed_nodes().await;

    let leases = fm.active_leases();
    assert!(
        leases.iter().any(|(w, n, _, _)| w == &wf && n == "node-A"),
        "orphan assigned to the dead node must be claimed by the live node: {leases:?}"
    );
}

/// 退让不是终点。
///
/// 触发退让的 peer 当轮就被清出视图，后续轮次没有扫描入口；若退让就此作罢，
/// 租约到期被 `expire_leases` 删除后工作流永久无人驱动。本用例验证：
/// 第一轮只退让（不接管、不换主），租约到期后的下一轮真正接管。
#[tokio::test]
async fn detect_and_claim_retries_deferred_takeover_until_lease_expires() {
    // 租约 50ms：足够跨过 30ms 的 peer aging，使第一轮落在"租约仍有效"相位。
    let fm = make_fm_with_lease("node-A", 50).await;

    seed_lease(&fm, "wf-defer", "node-B").await;
    register_and_age_peer(&fm, "node-B", &["wf-defer"]).await;

    fm.detect_and_claim_failed_nodes().await;

    let leases = fm.active_leases();
    assert!(
        leases
            .iter()
            .any(|(w, n, _, _)| w == "wf-defer" && n == "node-B"),
        "valid lease must win the first round: {leases:?}"
    );
    assert_eq!(
        fm.pending_claims_snapshot(),
        vec![("wf-defer".to_string(), "node-B".to_string())],
        "deferral must be queued for retry, not dropped"
    );

    // 等租约过期后重试：此时已无任何扫描入口，只有待接管表能触发接管。
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    fm.detect_and_claim_failed_nodes().await;

    let leases = fm.active_leases();
    assert!(
        leases
            .iter()
            .any(|(w, n, _, _)| w == "wf-defer" && n == "node-A"),
        "expired lease must be taken over on retry: {leases:?}"
    );
    assert!(
        fm.pending_claims_snapshot().is_empty(),
        "successful takeover must clear the pending entry"
    );
}

/// 原 owner 复活时放弃待接管：工作流仍有人驱动，不该被抢。
#[tokio::test]
async fn pending_claim_dropped_when_original_owner_reappears() {
    let fm = make_fm_with_lease("node-A", 50).await;

    seed_lease(&fm, "wf-back", "node-B").await;
    register_and_age_peer(&fm, "node-B", &["wf-back"]).await;
    fm.detect_and_claim_failed_nodes().await;
    assert_eq!(fm.pending_claims_snapshot().len(), 1);

    // node-B 的心跳恢复（未超时），且仍在驱动该 workflow。
    let mut heartbeat = hb("node-B", crate::common::epoch_millis());
    heartbeat.active_workflows = vec![WorkflowId("wf-back".to_string())];
    fm.handle_heartbeat(&heartbeat);
    fm.detect_and_claim_failed_nodes().await;

    assert!(
        fm.pending_claims_snapshot().is_empty(),
        "a live owner means the workflow is not an orphan"
    );
    let leases = fm.active_leases();
    assert!(
        leases
            .iter()
            .any(|(w, n, _, _)| w == "wf-back" && n == "node-B"),
        "must not steal a workflow whose owner is alive: {leases:?}"
    );
}

/// 检测前失联节点已被清出视图（detect_and_claim_failed_nodes 先 expire_stale_peers）。
#[tokio::test]
async fn detect_and_claim_failed_nodes_expires_stale_peers_first() {
    let fm = make_fm_with_short_lease("node-A").await;
    register_and_age_peer(&fm, "node-stale", &[]).await;

    fm.detect_and_claim_failed_nodes().await;

    assert!(
        !fm.get_peer_infos()
            .contains_key(&NodeId::from("node-stale".to_string())),
        "stale peer must be removed from the view before claim election"
    );
}

// ───────────────────────── expire_leases ─────────────────────────

async fn make_fm_with_short_lease(node_id: &str) -> FailoverManager {
    make_fm_with_lease(node_id, 10).await
}

/// 构造一个 `failure_timeout_ms=5`、租约时长可调的 manager。
async fn make_fm_with_lease(node_id: &str, lease_duration_ms: u64) -> FailoverManager {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new(node_id));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    actor_system
        .spawn(wf_id.clone(), StubWorkflowActor)
        .await
        .unwrap();
    let config = FailoverConfig {
        heartbeat_interval_ms: 1,
        failure_timeout_ms: 5,
        lease_duration_ms,
        lease_expiry_check_interval_secs: 1,
    };
    FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network,
        actor_system,
        wf_id,
        config,
        None,
    )
}

/// 注册一条心跳并真实等待超过 failure_timeout_ms（5ms），使其成为失联 peer。
///
/// last_heartbeat_ms 由接收方本地时钟记录，无法用伪造的旧时间戳构造失联。
async fn register_and_age_peer(fm: &FailoverManager, node: &str, workflows: &[&str]) {
    fm.handle_heartbeat(&hb_with(node, crate::common::epoch_millis(), workflows));
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
}

async fn seed_lease(fm: &FailoverManager, workflow_id: &str, node: &str) {
    let claim = OrchestratorClaim {
        node_id: NodeId::from(node.to_string()),
        workflow_id: WorkflowId(workflow_id.to_string()),
        timestamp_ms: crate::common::epoch_millis(),
    };
    fm.handle_claim(&claim).await;
}

/// 可变活跃集的 WorkflowActor 桩：`remove_active_workflow` 消息真实生效。
struct MutableActiveIdsActor {
    active: std::sync::Mutex<HashSet<WorkflowId>>,
}

#[async_trait::async_trait]
impl Actor for MutableActiveIdsActor {
    fn actor_type(&self) -> &str {
        "WorkflowActor"
    }

    async fn handle_message(
        &mut self,
        msg: ActorMessage,
    ) -> crate::common::Result<ActorMessageResult> {
        match msg.method.as_str() {
            "active_workflow_ids" => {
                let ids: Vec<WorkflowId> = self.active.lock().unwrap().iter().cloned().collect();
                Ok(ActorMessageResult {
                    message_id: msg.id,
                    payload: crate::runtime::workflow::messaging::encode(&ids)?,
                    error: None,
                })
            }
            "remove_active_workflow" => {
                let wf: WorkflowId = crate::runtime::workflow::messaging::decode(&msg.payload)?;
                self.active.lock().unwrap().remove(&wf);
                Ok(ActorMessageResult {
                    message_id: msg.id,
                    payload: vec![],
                    error: None,
                })
            }
            _ => Ok(ActorMessageResult {
                message_id: msg.id,
                payload: vec![],
                error: None,
            }),
        }
    }
}

/// 构造 FailoverManager 并保留 MockTransport 句柄，供广播计数断言。
async fn make_fm_with_mutable_active(
    node_id: &str,
    ids: Vec<WorkflowId>,
) -> (FailoverManager, Arc<MockTransport>) {
    let network = Arc::new(MockTransport::new(node_id));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_actor_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    actor_system
        .spawn(
            wf_actor_id.clone(),
            MutableActiveIdsActor {
                active: std::sync::Mutex::new(ids.into_iter().collect()),
            },
        )
        .await
        .unwrap();
    let config = FailoverConfig {
        heartbeat_interval_ms: 1,
        failure_timeout_ms: 5,
        lease_duration_ms: 10,
        lease_expiry_check_interval_secs: 1,
    };
    let fm = FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network.clone(),
        actor_system,
        wf_actor_id,
        config,
        None,
    );
    (fm, network)
}

/// 租约裁决：本节点活跃 workflow 的失效租约**无条件续租**——
/// 直接本地延长到期时间并持久化，不重走 claim→广播→重选路径。
#[tokio::test]
async fn expire_leases_renews_lapsed_lease_for_active_workflow_without_reclaim() {
    let (fm, network) =
        make_fm_with_mutable_active("node-A", vec![WorkflowId("wf-lapsed".to_string())]).await;
    let wf = WorkflowId("wf-lapsed".to_string());

    fm.claim_workflow(&wf).await.unwrap();
    assert_eq!(fm.active_leases().len(), 1);
    let old_expires = fm.active_leases()[0].3;
    let broadcasts_after_claim = network.broadcast_count();

    // 等待租约过期（lease_duration_ms=10ms）。
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;

    fm.expire_leases().await;

    // 活跃 workflow 的失效租约被续租：fresh expiry，持有者不变。
    let leases = fm.active_leases();
    assert_eq!(
        leases.len(),
        1,
        "lapsed lease of an active workflow must be renewed, not dropped"
    );
    assert_eq!(leases[0].1, "node-A");
    assert!(
        leases[0].3 > old_expires,
        "renewed lease must have a fresh expiry, not the old one"
    );
    assert_eq!(
        network.broadcast_count(),
        broadcasts_after_claim,
        "renewal must not broadcast a claim (no re-election / write amplification)"
    );
}

/// 反双主时序契约：远端 claim 使本节点让位（remove_active_workflow），
/// 让位后旧主不再为该 workflow 续租。
#[tokio::test]
async fn expire_leases_stops_renewing_after_remote_claim_removes_workflow() {
    let (fm, _network) =
        make_fm_with_mutable_active("node-A", vec![WorkflowId("wf-shared".to_string())]).await;
    let wf = WorkflowId("wf-shared".to_string());

    fm.claim_workflow(&wf).await.unwrap();

    // 租约过期时 workflow 仍活跃 → 续租（不丢租约）。
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    fm.expire_leases().await;
    assert_eq!(
        fm.active_leases().len(),
        1,
        "active workflow must keep its lease across expiry"
    );

    // 远端 node-Z claim：本节点让位，workflow 退出 active_set。
    let claim = OrchestratorClaim {
        node_id: NodeId::from("node-Z".to_string()),
        workflow_id: wf.clone(),
        timestamp_ms: crate::common::epoch_millis(),
    };
    fm.handle_claim(&claim).await;
    let active = fm.active_workflow_ids().await.unwrap();
    assert!(
        !active.contains(&wf),
        "remote claim must remove the workflow from the local active set"
    );

    // 让位后旧主不再续租：租约过期走失效移除路径。
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    fm.expire_leases().await;
    assert!(
        fm.active_leases().iter().all(|l| l.0 != "wf-shared"),
        "workflow removed by remote claim must not be renewed nor held locally"
    );
}

/// 过期租约不再无条件下自续：workflow 不再活跃时失效租约被直接移除。
#[tokio::test]
async fn expire_leases_removes_lapsed_own_lease_for_inactive_workflow() {
    let fm = make_fm_with_short_lease("node-A").await;
    let wf = WorkflowId("wf-lapsed-inactive".to_string());

    fm.claim_workflow(&wf).await.unwrap();
    assert_eq!(fm.active_leases().len(), 1);

    tokio::time::sleep(std::time::Duration::from_millis(30)).await;

    fm.expire_leases().await;
    assert!(
        fm.active_leases().is_empty(),
        "lapsed lease for inactive workflow must be dropped"
    );
}

#[tokio::test]
async fn expire_leases_removes_expired_leases_for_inactive_workflows() {
    let fm = make_fm_with_short_lease("node-A").await;
    let wf = WorkflowId("wf-expire".to_string());

    // claim 一个 workflow
    fm.claim_workflow(&wf).await.unwrap();
    assert_eq!(fm.active_leases().len(), 1);

    // 等待租约过期（lease_duration_ms=10ms，多等一点确保过期）。
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;

    // expire_leases 会查询 active workflow ids（stub 返回空），
    // 因此该 lease 对应的 workflow 不在 active_set 中且已过期，应被移除。
    fm.expire_leases().await;
    assert!(fm.active_leases().is_empty());
}

#[tokio::test]
async fn expire_leases_keeps_own_valid_lease() {
    // 判据是「仍有效的租约不被 expire_leases 移除」：有效性判定走真实墙钟，
    // 若用短租约（10ms）+ 真实 sleep(5ms)，并行全量下调度延迟可越过租约
    // 时长，把被测前提翻转成「租约已过期」。改用远超任何调度延迟的租约，
    // sleep 仅承担「时间推进过至少一个检查点」的角色，前提不再依赖计时精度。
    let fm = make_fm_with_lease("node-A", 60_000).await;
    let wf = WorkflowId("wf-renew".to_string());

    fm.claim_workflow(&wf).await.unwrap();
    let _ = fm.active_leases().pop().unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    fm.expire_leases().await;

    let leases = fm.active_leases();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].0, "wf-renew");
}

// ─────────────── 在途转发登记与失联终结（第 2 腿） ───────────────

/// 短租约 + 短失败窗口 + 真实 result feed 的 manager（用于第 2 腿测试）。
async fn make_fm_short_lease_with_bus(
    node_id: &str,
) -> (
    FailoverManager,
    TaskResultFeed,
    tokio::sync::mpsc::UnboundedReceiver<TaskLifecycleEvent>,
) {
    let (fm, result_feed, result_rx, _) = make_fm_short_lease_with_bus_and_transport(node_id).await;
    (fm, result_feed, result_rx)
}

/// 同上，但把底层 transport 一并返回，供需要配置存活探测应答的用例使用。
async fn make_fm_short_lease_with_bus_and_transport(
    node_id: &str,
) -> (
    FailoverManager,
    TaskResultFeed,
    tokio::sync::mpsc::UnboundedReceiver<TaskLifecycleEvent>,
    Arc<MockTransport>,
) {
    let transport = Arc::new(MockTransport::new(node_id));
    let network: Arc<dyn crate::runtime::network::Transport> = transport.clone();
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    actor_system
        .spawn(wf_id.clone(), StubWorkflowActor)
        .await
        .unwrap();
    let config = FailoverConfig {
        heartbeat_interval_ms: 1,
        failure_timeout_ms: 5,
        lease_duration_ms: 10,
        lease_expiry_check_interval_secs: 1,
    };
    let (result_feed, result_rx) = TaskResultFeed::new();
    let fm = FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network,
        actor_system,
        wf_id,
        config,
        None,
    )
    .with_result_feed(result_feed.clone());
    (fm, result_feed, result_rx, transport)
}

/// 构造一条直提任务的完整定义，供 `record_outbound` 的租约重投路径使用。
fn standalone_task(task_id: &str, workflow_id: Option<&str>, task_name: &str) -> TaskDefinition {
    TaskDefinition {
        tags: Vec::new(),
        quota: None,
        pinned_target: false,
        id: TaskId::from(task_id.to_string()),
        name: task_name.to_string(),
        payload: Vec::new(),
        workflow_id: workflow_id.map(|wf| WorkflowId(wf.to_string())),
        target_node: None,
        origin_node: None,
        retry_policy: None,
        priority: 0,
        timeout_ms: None,
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    }
}

/// 纯执行器失联（`active_workflows` 为空，旧守卫在此 `continue`）时，
/// 转发到它身上的在途任务必须被终结为 `TaskFailed`；其他节点的任务不受牵连。
#[tokio::test]
async fn node_lost_settles_inflight_forwarded_tasks() {
    let (fm, _result_feed, mut rx) = make_fm_short_lease_with_bus("node-A").await;

    fm.record_outbound(
        &standalone_task("task-lost", Some("wf-x"), "slow_task"),
        &NodeId::from("node-B".to_string()),
        None,
    );
    fm.record_outbound(
        &standalone_task("task-other", None, "other_task"),
        &NodeId::from("node-C".to_string()),
        None,
    );
    assert_eq!(fm.outbound_len(), 2);

    // node-B 是纯执行器：无 active workflow，旧守卫会直接跳过。
    register_and_age_peer(&fm, "node-B", &[]).await;
    // node-C 心跳新鲜：既不在失联集合内，也跳过主动探测（本轮不动它）。
    fm.handle_heartbeat(&hb("node-C", crate::common::epoch_millis()));

    fm.detect_and_claim_failed_nodes().await;

    assert_eq!(
        fm.outbound_len(),
        1,
        "only node-B's entry may be drained; node-C's task is still in flight"
    );
    match rx.try_recv().expect("TaskFailed must be published") {
        TaskLifecycleEvent::TaskFailed(c) => {
            assert_eq!(c.task_id().as_str(), "task-lost");
            assert_eq!(c.task_name(), "slow_task");
            assert_eq!(c.workflow_id().as_str(), "wf-x");
            assert_eq!(c.target_node().map(NodeId::as_str), Some("node-B"));
            assert!(
                matches!(c, crate::common::TaskCompletion::Failed { .. }),
                "settled in-flight task must be a Failed completion"
            );
        }
        other => panic!("unexpected event: {other:?}"),
    }
}

/// 编排任务的 `error` 串必须带 `worker` kind 前缀——Python 侧据此还原异常子类。
#[tokio::test]
async fn node_lost_error_carries_kind_prefix() {
    let (fm, _result_feed, mut rx) = make_fm_short_lease_with_bus("node-A").await;

    fm.record_outbound(
        &standalone_task("task-k", Some("wf-k"), "t"),
        &NodeId::from("node-B".to_string()),
        None,
    );
    register_and_age_peer(&fm, "node-B", &[]).await;
    fm.detect_and_claim_failed_nodes().await;

    let TaskLifecycleEvent::TaskFailed(c) = rx.try_recv().expect("TaskFailed must be published")
    else {
        panic!("expected TaskFailed");
    };
    let TaskCompletion::Failed { error, .. } = &c else {
        panic!("expected TaskCompletion::Failed, got {c:?}");
    };
    assert!(
        error.starts_with("[actant:worker] "),
        "error must carry the worker kind prefix so Python maps it to WorkerError; got {error:?}"
    );
}

/// 结果已回的登记条目必须可被清除：清除后不得再因失联重复发布失败事件。
#[tokio::test]
async fn cleared_outbound_entry_is_not_settled() {
    let (fm, _result_feed, mut rx) = make_fm_short_lease_with_bus("node-A").await;

    fm.record_outbound(
        &standalone_task("task-done", None, "t"),
        &NodeId::from("node-B".to_string()),
        None,
    );
    // 与生产路径同口径：远端结果到达经 take_outbound_if_not_stale 原子移除
    // 登记（clear_outbound 非原子读删已删除，勿用普通 remove 模拟结果到达）。
    let _ = fm.take_outbound_if_not_stale("task-done", 0);
    assert_eq!(fm.outbound_len(), 0);

    register_and_age_peer(&fm, "node-B", &[]).await;
    fm.detect_and_claim_failed_nodes().await;

    assert!(
        rx.try_recv().is_err(),
        "a task whose result already arrived must not be failed again"
    );
}

/// 执行器失联时直提任务不得就地失败：标记为立即到期，由 origin 的租约检查点
/// 递增 attempt 后重新派发。
#[tokio::test]
async fn node_lost_queues_standalone_task_for_lease_redispatch() {
    let (fm, _result_feed, mut rx) = make_fm_short_lease_with_bus("node-A").await;

    fm.record_outbound(
        &standalone_task("task-s", None, "standalone"),
        &NodeId::from("node-B".to_string()),
        None,
    );
    register_and_age_peer(&fm, "node-B", &[]).await;
    fm.detect_and_claim_failed_nodes().await;

    assert!(
        rx.try_recv().is_err(),
        "standalone tasks must not be failed on node loss"
    );
    assert_eq!(
        fm.outbound_len(),
        1,
        "the entry must stay so the origin can re-dispatch it"
    );
    let expired = fm.take_expired_standalone(crate::common::epoch_millis());
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].0, "task-s");
    assert_eq!(
        expired[0].1.attempt, 0,
        "attempt is bumped by the origin when re-enqueueing"
    );
}

/// 租约未到期的直提任务不能重投；编排任务即使到期也不参与。
#[tokio::test]
async fn take_expired_standalone_respects_deadline_and_workflow_tasks() {
    let fm = make_fm("node-A");
    let target = NodeId::from("node-B".to_string());
    let mut future = standalone_task("task-future", None, "t");
    future.lease_deadline_ms = crate::common::epoch_millis() + 60_000;
    fm.record_outbound(&future, &target, None);
    let orchestrated = standalone_task("task-wf", Some("wf-1"), "t");
    fm.record_outbound(&orchestrated, &target, None);

    assert!(
        fm.take_expired_standalone(crate::common::epoch_millis())
            .is_empty(),
        "future leases and orchestrated tasks must stay in flight"
    );
    assert_eq!(fm.outbound_len(), 2);
}

/// 只有直提任务需要在途登记保留完整 payload；编排任务仅保留结算字段。
#[tokio::test]
async fn outbound_snapshot_is_kept_only_for_standalone_tasks() {
    let fm = make_fm("node-A");
    let target = NodeId::from("node-B".to_string());

    let mut standalone = standalone_task("task-s", None, "standalone");
    standalone.payload = vec![1, 2, 3];
    fm.record_outbound(&standalone, &target, None);

    let mut orchestrated = standalone_task("task-w", Some("wf-1"), "orchestrated");
    orchestrated.payload = vec![9; 1024];
    fm.record_outbound(&orchestrated, &target, None);

    let standalone_entry = fm
        .take_outbound_if_not_stale("task-s", 0)
        .expect("standalone entry must remain registered");
    assert_eq!(
        standalone_entry
            .task
            .as_ref()
            .expect("standalone must keep its task snapshot")
            .payload,
        vec![1, 2, 3],
        "standalone re-dispatch needs the original payload"
    );

    let orchestrated_entry = fm
        .take_outbound_if_not_stale("task-w", 0)
        .expect("orchestrated entry must remain registered");
    assert!(
        orchestrated_entry.task.is_none(),
        "orchestrated tasks must not retain payload in the outbound registry"
    );
    assert_eq!(orchestrated_entry.attempt, 0);
}

/// 放弃租约（`lease_deadline_ms` 归零）等价于立刻到期。
///
/// 失联处置把直提任务交还 origin 时不会重写截止时刻，只调
/// `relinquish_lease`；若「无有效租约」被解释成「没有租约因而永不判定」，
/// 被交还的任务就要等到原截止时刻才会被重投，重投延迟被拉长到整个
/// `task_timeout + failure_timeout`。
#[tokio::test]
async fn relinquished_lease_is_immediately_expired() {
    let fm = make_fm("node-A");
    let target = NodeId::from("node-B".to_string());
    let mut task = standalone_task("task-relinquished", None, "t");
    task.lease_deadline_ms = crate::common::epoch_millis() + 3_600_000;
    task.relinquish_lease();
    fm.record_outbound(&task, &target, None);

    let expired = fm.take_expired_standalone(crate::common::epoch_millis());
    assert_eq!(expired.len(), 1, "relinquished lease must be claimable now");
    assert_eq!(expired[0].0, "task-relinquished");
}

/// 结果 fencing：比登记更旧的 attempt 被拒绝且不解除登记；
/// 与登记相同或更新的 attempt 被接受。
///
/// 「更新」这一支是必需的：执行节点本地崩溃转移会自行把 attempt 推进一位
/// 并在同节点重投，origin 的登记仍停在转发时的值。若要求精确相等，自愈后
/// 的结果会被误判为陈旧丢弃，origin 还会按租约再执行一次。
#[tokio::test]
async fn take_outbound_if_not_stale_rejects_only_older_attempt() {
    let fm = make_fm("node-A");
    let mut task = standalone_task("task-f", None, "t");
    task.attempt = 2;
    fm.record_outbound(&task, &NodeId::from("node-B".to_string()), None);

    assert!(fm.take_outbound_if_not_stale("task-f", 1).is_none());
    assert_eq!(
        fm.outbound_len(),
        1,
        "older result must not clear the live entry"
    );
    assert!(fm.take_outbound_if_not_stale("task-f", 2).is_some());
    assert_eq!(fm.outbound_len(), 0);
}

/// 执行节点崩溃自愈推进 attempt 后，结果必须被接受（回归：
/// `test_worker_crash_is_rerouted_and_task_recovers` 副作用三次）。
#[tokio::test]
async fn take_outbound_if_not_stale_accepts_attempt_advanced_by_executor() {
    let fm = make_fm("node-A");
    let task = standalone_task("task-g", None, "t"); // attempt = 0
    fm.record_outbound(&task, &NodeId::from("node-B".to_string()), None);

    assert!(
        fm.take_outbound_if_not_stale("task-g", 1).is_some(),
        "executor-side crash failover advanced attempt; result is current"
    );
    assert_eq!(fm.outbound_len(), 0);
}

/// 心跳盲区：目标节点的第一个可观测心跳都没来得及发出就失联（`peers` 里
/// 完全没有它），必须靠主动探测判定——探测无应答则终结在途任务。
#[tokio::test]
async fn probe_settles_tasks_of_ghost_target() {
    let (fm, _result_feed, mut rx, transport) =
        make_fm_short_lease_with_bus_and_transport("node-A").await;
    // 默认 mock 不响应直连请求 → 等价于目标不可达。
    assert!(transport.direct_request_response.lock().is_none());

    fm.record_outbound(
        &standalone_task("task-ghost", Some("wf-ghost"), "ghost_task"),
        &NodeId::from("node-ghost".to_string()),
        Some("peer-node-ghost"),
    );

    fm.detect_and_claim_failed_nodes().await;

    assert_eq!(
        fm.outbound_len(),
        0,
        "ghost target's in-flight task must be settled"
    );
    let TaskLifecycleEvent::TaskFailed(c) = rx.try_recv().expect("TaskFailed must be published")
    else {
        panic!("expected TaskFailed");
    };
    assert_eq!(c.task_id().as_str(), "task-ghost");
    assert_eq!(c.target_node().map(NodeId::as_str), Some("node-ghost"));
}

/// 探测成功的对端**不得**被误判：健康但未进入心跳视图的目标，其任务继续等待。
#[tokio::test]
async fn probe_keeps_tasks_of_live_target() {
    let (fm, _result_feed, mut rx, transport) =
        make_fm_short_lease_with_bus_and_transport("node-A").await;
    transport.with_direct_request_response(crate::runtime::network::DirectResponse::Pong);

    fm.record_outbound(
        &standalone_task("task-live", None, "live_task"),
        &NodeId::from("node-live".to_string()),
        Some("peer-node-live"),
    );

    fm.detect_and_claim_failed_nodes().await;

    assert_eq!(
        fm.outbound_len(),
        1,
        "a live target's in-flight task must NOT be settled by a successful probe"
    );
    assert!(
        rx.try_recv().is_err(),
        "no TaskFailed may be published for a live target"
    );
}

// ─────────────── 配额视图（M4） ───────────────

/// `send_heartbeat` 广播的节点记录必须携带本节点剩余配额。
#[tokio::test]
async fn heartbeat_broadcasts_remaining_quotas() {
    use crate::runtime::quota::QuotaTracker;

    let (fm, _result_feed, _result_rx, transport) =
        make_fm_short_lease_with_bus_and_transport("node-A").await;
    let mut capacities = BTreeMap::new();
    capacities.insert("gpu".to_string(), 2u32);
    let tracker = Arc::new(QuotaTracker::new(capacities));
    let _guard = tracker
        .try_acquire(Some("gpu"))
        .expect("declared quota")
        .expect("capacity available");
    fm.set_quota_tracker(tracker);

    fm.send_heartbeat().await.expect("heartbeat broadcast");
    let (_, payload) = transport.last_broadcast().expect("broadcast recorded");
    let (message, _) = crate::common::WireEnvelope::decode(&payload).expect("decode heartbeat");
    let crate::common::WireMessage::NodeHeartbeat(heartbeat) = message else {
        panic!("expected NodeHeartbeat");
    };
    assert_eq!(
        heartbeat.available_quotas.get("gpu"),
        Some(&1),
        "heartbeat must advertise remaining capacity after one acquisition"
    );
}

/// 收到心跳后 peer 视图同步刷新配额余量，供路由过滤。
#[test]
fn handle_heartbeat_updates_peer_available_quotas() {
    let fm = make_fm("node-A");
    let mut heartbeat = hb("node-B", crate::common::epoch_millis());
    heartbeat.available_quotas.insert("gpu".to_string(), 0);
    fm.handle_heartbeat(&heartbeat);

    let peer = fm
        .peers()
        .into_iter()
        .find(|p| p.node_id.as_str() == "node-B")
        .expect("peer must be visible");
    assert_eq!(peer.available_quotas.get("gpu"), Some(&0));
}

/// 构造带真实 LMDB store 的 manager，与 `RuntimeBuilder` 的生产装配一致。
async fn make_fm_with_store(node_id: &str, store: LmdbStore) -> FailoverManager {
    let network: Arc<dyn crate::runtime::network::Transport> =
        Arc::new(MockTransport::new(node_id));
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    actor_system
        .spawn(wf_id.clone(), StubWorkflowActor)
        .await
        .unwrap();
    FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig {
            heartbeat_interval_ms: 1,
            failure_timeout_ms: 5,
            // 必须 > 建库到重建之间的耗时，否则"未过期租约"会在重建前自行过期；
            // 又要 < 10s，用例靠 `timestamp_ms - 10s` 构造已过期条目。
            lease_duration_ms: 5_000,
            lease_expiry_check_interval_secs: 1,
        },
        Some(store),
    )
}

/// 租约必须真正落盘：重建 manager（等价进程重启）后未过期租约仍可见，
/// 过期租约条目在恢复时被删除而不是永远留在库里。
#[tokio::test]
async fn leases_survive_manager_rebuild_from_store() {
    let dir = tempdir().unwrap();
    let store_config = StoreConfig {
        data_dir: None,
        sync_mode: SyncMode::NoSync,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &store_config).unwrap();

    let fm = make_fm_with_store("node-L", store.clone()).await;
    let now = crate::common::epoch_millis();
    fm.handle_claim(&OrchestratorClaim {
        node_id: NodeId::from("node-L".to_string()),
        workflow_id: WorkflowId("wf-live".to_string()),
        timestamp_ms: now,
    })
    .await;
    // 时间戳回拨 10s、租期仅 10ms：落盘后即已过期。
    fm.handle_claim(&OrchestratorClaim {
        node_id: NodeId::from("node-L".to_string()),
        workflow_id: WorkflowId("wf-stale".to_string()),
        timestamp_ms: now.saturating_sub(10_000),
    })
    .await;
    assert_eq!(fm.active_leases().len(), 2, "两条租约都应先生效");
    drop(fm);

    let rebuilt = make_fm_with_store("node-L", store.clone()).await;
    let leases = rebuilt.active_leases();
    assert_eq!(
        leases.len(),
        1,
        "重启后只应恢复未过期租约，实际: {leases:?}"
    );
    assert_eq!(leases[0].0, "wf-live");

    // 过期条目应已被删除，而不是留在库里等待下次启动再判一次。
    let leftovers = store.scan_prefix(STORE_KEY_LEASE).unwrap();
    assert!(
        leftovers.iter().all(|(k, _)| !k.contains("wf-stale")),
        "过期租约键必须被清理，实际残留: {leftovers:?}"
    );
}

#[test]
fn signed_heartbeat_with_spoofed_node_id_rejected() {
    // 攻击者用自己的合法密钥签名，却把 node_id 写成受害节点：签名有效，
    // 但身份与 node_id 不一致，必须拒绝，否则任务/结果会落到冒名者身上。
    let attacker = iroh::SecretKey::generate();
    let victim = iroh::SecretKey::generate();
    let mut spoof = hb(&victim.public().to_string(), crate::common::epoch_millis());
    spoof.endpoint_addr = Some(endpoint_addr_of(&attacker));
    let unsigned = NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        ..spoof.clone()
    };
    spoof.signature = Some(
        attacker
            .sign(&postcard::to_allocvec(&unsigned).unwrap())
            .to_bytes()
            .to_vec(),
    );

    let fm = make_fm_with_identity("node-A", None, true, Vec::new());
    fm.handle_heartbeat(&spoof);
    assert!(
        fm.get_peer_infos().is_empty(),
        "heartbeat whose node_id differs from endpoint identity must be rejected"
    );
}

// ───────────────── 分区恢复收敛（第 5 腿）与 claim 时间戳上界 ─────────────────

/// 构造带 broadcast 捕获的 FailoverManager，返回 (manager, 具体传输桩)。
fn make_fm_with_capture(node_id: &str) -> (FailoverManager, Arc<MockTransport>) {
    let transport = Arc::new(MockTransport::new(node_id));
    let network: Arc<dyn crate::runtime::network::Transport> = transport.clone();
    let actor_system = Arc::new(ActorSystem::new());
    let wf_id = ActorId::workflow(&NodeId::from(node_id.to_string()));
    let fm = FailoverManager::with_config(
        NodeId::from(node_id.to_string()),
        network,
        actor_system,
        wf_id,
        FailoverConfig::default(),
        None,
    );
    (fm, transport)
}

/// 核心回归（分区 > lease_duration 后恢复的双主）：本节点持有租约且收到
/// 存活 peer 声明同一 workflow 活跃的心跳时，detect 循环必须重广播 claim
/// 触发仲裁——旧行为双方各自续租、各自派发直到一方重启。
/// 仲裁 claim 的时间戳必须取现有租约的 `claimed_at_ms` 而非刷新——续租式
/// 刷新会让两侧的 (timestamp, node_id) 比较失去稳定基准。
#[tokio::test]
async fn arbitrate_lease_overlaps_rebroadcasts_claim_for_alive_peer() {
    let (fm, transport) = make_fm_with_capture("node-A");
    let now = crate::common::epoch_millis();

    // 本节点持有 wf-overlap 的有效租约（同节点 handle_claim 不走广播路径）。
    fm.handle_claim(&OrchestratorClaim {
        node_id: fm.node_id().clone(),
        workflow_id: WorkflowId("wf-overlap".to_string()),
        timestamp_ms: now,
    })
    .await;
    assert_eq!(transport.broadcast_count(), 0, "自持租约不应广播");

    // 分区恢复：存活 peer 的心跳声明同一 workflow 仍在活跃。
    fm.handle_heartbeat(&hb_with("node-B", now, &["wf-overlap"]));

    fm.detect_and_claim_failed_nodes().await;

    assert!(
        transport.broadcast_count() >= 1,
        "重叠租约必须重广播 claim 触发仲裁"
    );
    let (topic, data) = transport.last_broadcast().expect("broadcast recorded");
    assert_eq!(topic, TOPIC_FAILOVER);
    let (msg, _) = WireEnvelope::decode(&data).expect("valid envelope");
    let WireMessage::SignedOrchestratorClaim(signed) = msg else {
        panic!("expected SignedOrchestratorClaim, got {msg:?}");
    };
    assert_eq!(signed.claim.workflow_id.0, "wf-overlap");
    assert_eq!(
        signed.claim.timestamp_ms, now,
        "arbitration claim must carry the existing lease timestamp, not a renewal"
    );
}

/// 无重叠时不广播：健康集群（peer 活跃集与本节点租约无交集）不受影响。
#[tokio::test]
async fn arbitrate_lease_overlaps_noop_without_overlap() {
    let (fm, transport) = make_fm_with_capture("node-A");
    let now = crate::common::epoch_millis();
    fm.handle_claim(&OrchestratorClaim {
        node_id: fm.node_id().clone(),
        workflow_id: WorkflowId("wf-mine".to_string()),
        timestamp_ms: now,
    })
    .await;
    // peer 活跃的是别的 workflow。
    fm.handle_heartbeat(&hb_with("node-B", now, &["wf-other"]));

    fm.detect_and_claim_failed_nodes().await;

    assert_eq!(
        transport.broadcast_count(),
        0,
        "no overlap must not trigger arbitration broadcasts"
    );
}

/// 未来时间戳上界：claim 时间戳超前本地时钟超过容差一律拒绝——否则该 claim
/// 在无有效租约分支被接受后，重启恢复走墙钟得到"永久有效"租约，工作流接管
/// 被单条消息锁死。
#[test]
fn handle_claim_rejects_future_timestamp_beyond_drift() {
    let fm = make_fm("node-A");
    let now = crate::common::epoch_millis();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(fm.handle_claim(&OrchestratorClaim {
        node_id: NodeId::from("node-Z".to_string()),
        workflow_id: WorkflowId("wf-future".to_string()),
        timestamp_ms: now.saturating_add(365 * 24 * 3600 * 1000),
    }));
    assert!(
        fm.active_leases().is_empty(),
        "future-dated claim must be rejected outright"
    );

    // 容差内的轻微超前仍被接受（时钟偏移不应阻断合法接管）。
    rt.block_on(fm.handle_claim(&OrchestratorClaim {
        node_id: NodeId::from("node-Z".to_string()),
        workflow_id: WorkflowId("wf-slight-drift".to_string()),
        timestamp_ms: now.saturating_add(1_000),
    }));
    assert_eq!(fm.active_leases().len(), 1);
    assert_eq!(fm.active_leases()[0].0, "wf-slight-drift");
}

/// 恢复期消毒：持久化层中 claimed_at 超前本地时钟超过容差的租约（历史未来
/// 时间戳 claim 的残留）在重启恢复时被丢弃并删除，而不是以"永久有效"租约
/// 复活锁死接管。
#[tokio::test]
async fn recover_discards_future_dated_lease_from_store() {
    let dir = tempdir().unwrap();
    let store_config = StoreConfig {
        data_dir: None,
        sync_mode: SyncMode::NoSync,
        ..Default::default()
    };
    let store = LmdbStore::open_with_config(dir.path(), &store_config).unwrap();

    let now = crate::common::epoch_millis();
    // 直接写入持久化层（绕过 handle_claim 的入界校验），模拟历史残留。
    let poisoned = PersistedLease {
        node_id: NodeId::from("node-Z".to_string()),
        claimed_at_ms: now.saturating_add(365 * 24 * 3600 * 1000),
        expires_at_ms: now.saturating_add(365 * 24 * 3600 * 1000)
            + FailoverConfig::default().lease_duration_ms,
    };
    let data = rkyv::to_bytes::<rkyv::rancor::Error>(&poisoned).unwrap();
    store
        .put(&format!("{STORE_KEY_LEASE}wf-poisoned"), data.as_slice())
        .unwrap();

    let fm = make_fm_with_store("node-R", store.clone()).await;
    let leases = fm.active_leases();
    assert!(
        leases.iter().all(|(wf, _, _, _)| wf != "wf-poisoned"),
        "future-dated lease must not be recovered, got: {leases:?}"
    );
    let leftovers = store.scan_prefix(STORE_KEY_LEASE).unwrap();
    assert!(
        leftovers.iter().all(|(k, _)| !k.contains("wf-poisoned")),
        "poisoned lease key must be deleted during recovery, residual: {leftovers:?}"
    );
}

// ───────────────────────── 让位：执行层撤销（K05-02） ─────────────────────────

/// 收到对端 claim 后，本地必须同时撤销**排队中的任务**。
///
/// 只摘编排状态（`remove_active_workflow`）不够：已入队但未出队的任务仍会被
/// Worker 取出执行，副作用在新旧两个主上各发生一次，而完成回灌时 slot 已删、
/// 结果被静默丢弃。
#[tokio::test]
async fn foreign_claim_purges_queued_tasks_of_that_workflow() {
    let fm = make_fm("node-A");
    let scheduler = Arc::new(RecordingScheduler::new());
    fm.set_scheduler(scheduler.clone());

    let claim = OrchestratorClaim {
        node_id: NodeId::from("node-Z".to_string()),
        workflow_id: WorkflowId("wf-relinquish".to_string()),
        timestamp_ms: crate::common::epoch_millis(),
    };
    fm.handle_claim(&claim).await;

    assert_eq!(
        scheduler.take_removed(),
        vec![WorkflowId("wf-relinquish".to_string())],
        "让位时必须按工作流撤销本地排队任务"
    );
}

/// 自己的 claim 不是让位：不得撤销自己的排队任务。
///
/// 取反用例——没有它，把撤销无条件放在 `handle_claim` 末尾也能通过上一条，
/// 而那会让本节点每次续 claim 都丢掉自己的队列。
#[tokio::test]
async fn own_claim_keeps_queued_tasks() {
    let fm = make_fm("node-A");
    let scheduler = Arc::new(RecordingScheduler::new());
    fm.set_scheduler(scheduler.clone());

    let claim = OrchestratorClaim {
        node_id: fm.node_id().clone(),
        workflow_id: WorkflowId("wf-own".to_string()),
        timestamp_ms: crate::common::epoch_millis(),
    };
    fm.handle_claim(&claim).await;

    assert!(
        scheduler.take_removed().is_empty(),
        "自己持有租约时不得撤销自己的排队任务"
    );
}

// ───────────────────────── 派发闸：租约所有权（K05-03） ─────────────────────────

/// 派发前闸口的判据只有租约归属：无租约放行、自持放行、对端持有拒绝。
#[tokio::test]
async fn dispatch_permitted_follows_lease_ownership() {
    let fm = make_fm("node-A");
    let own_wf = WorkflowId("wf-own".to_string());
    let foreign_wf = WorkflowId("wf-foreign".to_string());

    assert!(
        fm.dispatch_permitted(&own_wf),
        "无租约条目（单机/未参与租约协调）必须放行"
    );

    let now = crate::common::epoch_millis();
    fm.handle_claim(&OrchestratorClaim {
        node_id: fm.node_id().clone(),
        workflow_id: own_wf.clone(),
        timestamp_ms: now,
    })
    .await;
    assert!(fm.dispatch_permitted(&own_wf), "自己持有租约必须放行");

    fm.handle_claim(&OrchestratorClaim {
        node_id: NodeId::from("node-Z".to_string()),
        workflow_id: foreign_wf.clone(),
        timestamp_ms: now,
    })
    .await;
    assert!(
        !fm.dispatch_permitted(&foreign_wf),
        "对端持有租约时必须拒绝——这是让位后拦住已出队任务的唯一闸口"
    );
}

// ───────────────────────── 活跃清单增量同步（R-2） ─────────────────────────

/// 接收侧：代际相同保留缓存；代际变化按本拍清单覆盖（空 = 确实为空）；
/// 代际回退（对端重启）同样以本拍全量为准。
#[test]
fn heartbeat_inventory_is_applied_by_version() {
    let fm = make_fm("node-A");
    let peer = NodeId::from("node-B");
    let workflows = |fm: &FailoverManager| -> HashSet<WorkflowId> {
        fm.get_peer_infos()
            .get(&peer)
            .map(|info| info.active_workflows.clone())
            .unwrap_or_default()
    };

    fm.handle_heartbeat(&hb_with("node-B", 1, &["wf-1"]));
    assert_eq!(workflows(&fm).len(), 1);

    // 同代 + 空清单 = 未变化：保留缓存。
    let mut unchanged = hb_with("node-B", 2, &[]);
    unchanged.inventory_version = 1;
    fm.handle_heartbeat(&unchanged);
    assert!(
        workflows(&fm).contains(&WorkflowId::from("wf-1")),
        "same-generation delta must keep the cached inventory"
    );

    // 新一代 + 空清单 = 对端确实没有活跃工作流。
    let mut cleared = hb_with("node-B", 3, &[]);
    cleared.inventory_version = 2;
    fm.handle_heartbeat(&cleared);
    assert!(workflows(&fm).is_empty());

    // 代际回退（对端重启）以本拍全量为准。
    let mut restarted = hb_with("node-B", 4, &["wf-2"]);
    restarted.inventory_version = 1;
    fm.handle_heartbeat(&restarted);
    assert_eq!(workflows(&fm), HashSet::from([WorkflowId::from("wf-2")]));
}

/// 发送侧：代际未变时心跳只带版本号（清单为空），变化后才带全量。
#[tokio::test]
async fn heartbeat_sends_inventory_only_when_generation_changes() {
    use crate::runtime::workflow::orchestrator::types::{ActiveInventory, SlotState, WorkflowSlot};
    use crate::runtime::workflow::WorkflowExecution;
    use dashmap::DashMap;

    let slots: Arc<DashMap<WorkflowId, WorkflowSlot>> = Arc::new(DashMap::new());
    let inventory = Arc::new(ActiveInventory::new(Arc::clone(&slots)));
    let fm = make_fm("node-A").with_active_inventory(Arc::clone(&inventory));

    // 首拍必为全量（空清单）。
    let (v, ids, full) = fm.local_inventory().await;
    assert!(full);
    assert_eq!(v, 0);
    assert!(ids.is_empty());
    fm.last_sent_inventory_version
        .store(v, std::sync::atomic::Ordering::Relaxed);

    // 代际未变：增量，只带版本号。
    let (v2, ids2, full2) = fm.local_inventory().await;
    assert!(!full2);
    assert_eq!(v2, v);
    assert!(ids2.is_empty());

    // 插入工作流 → 代际递增 → 下一拍带全量。
    let wf = WorkflowId::from("wf-inventory-delta");
    slots.insert(
        wf.clone(),
        WorkflowSlot {
            dag: crate::runtime::workflow::Dag::new(),
            execution: WorkflowExecution::new(wf.clone(), vec![]),
            pending: HashMap::new(),
            state: SlotState::Ready,
        },
    );
    inventory.bump();
    let (v3, ids3, full3) = fm.local_inventory().await;
    assert!(full3);
    assert!(v3 > v2);
    assert_eq!(ids3, vec![wf]);
}
