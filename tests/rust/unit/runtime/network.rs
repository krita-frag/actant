//! Unit tests extracted from `src/runtime/network.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;

#[tokio::test]
async fn mock_transport_satisfies_contract() {
    let transport = crate::test_support::MockTransport::new("contract-node");
    crate::test_support::assert_transport_contract(&transport, "actant:contract").await;

    assert!(transport.subscribed_to("actant:contract"));
    assert_eq!(transport.broadcast_count(), 1);
    assert_eq!(
        transport.last_broadcast(),
        Some(("actant:contract".to_string(), b"contract".to_vec()))
    );
}

#[test]
fn test_peer_allowed_empty() {
    let allowed = build_allowed_peer_ids(&[]);
    assert!(peer_allowed(&allowed, "any"));
}

#[test]
fn test_peer_allowed_specific() {
    let allowed = build_allowed_peer_ids(&["abc".to_string()]);
    assert!(peer_allowed(&allowed, "abc"));
    assert!(!peer_allowed(&allowed, "def"));
}

#[test]
fn test_build_allowed_peer_ids_trims_and_filters_empty() {
    let allowed = build_allowed_peer_ids(&[
        "  peer-a  ".to_string(),
        "".to_string(),
        "peer-b".to_string(),
        "   ".to_string(),
    ]);
    assert_eq!(allowed.len(), 2);
    assert!(allowed.contains("peer-a"));
    assert!(allowed.contains("peer-b"));
}

#[test]
fn test_discovery_from_name_known_modes() {
    let cfg = NetworkConfig::default();
    assert!(discovery_from_name(discovery_mode::NONE, &cfg).is_ok());
    assert!(discovery_from_name(discovery_mode::LOCAL, &cfg).is_ok());
    assert!(discovery_from_name(discovery_mode::DNS, &cfg).is_ok());
}

#[test]
fn test_discovery_from_name_unknown_mode() {
    let cfg = NetworkConfig::default();
    let err = discovery_from_name("unknown-mode", &cfg).unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
    let msg = err.to_string();
    assert!(msg.contains("unknown discovery mode"));
}

#[test]
fn test_parse_endpoint_addr_empty() {
    let err = parse_endpoint_addr("").unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
}

#[test]
fn test_parse_endpoint_addr_invalid_format() {
    let err = parse_endpoint_addr("not-an-addr").unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
}

#[test]
fn test_parse_endpoint_addr_shorthand_invalid_node_id() {
    let err = parse_endpoint_addr("bad@127.0.0.1:1").unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
}

#[test]
fn test_parse_endpoint_addr_shorthand_invalid_socket() {
    let err =
        parse_endpoint_addr("0000000000000000000000000000000000000000000000000000000000000000@bad")
            .unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
}

#[tokio::test]
async fn test_send_direct_request_returns_timeout_for_unreachable_peer() {
    let config = NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    };

    let manager = NetworkManager::new(NodeId::from("test-node"), config)
        .await
        .expect("create manager");

    let unreachable_addr =
        "0000000000000000000000000000000000000000000000000000000000000000@127.0.0.1:1";
    let request = DirectRequest::Ping;

    let result = manager
        .send_direct_request(unreachable_addr, &request)
        .await;
    match result {
        Err(ActantError::Timeout(_)) => { /* expected */ }
        Err(ActantError::Network(msg)) => {
            tracing::debug!("got Network error (acceptable): {}", msg);
        }
        other => panic!("expected Timeout or Network error, got {:?}", other),
    }
}

#[tokio::test]
async fn test_network_manager_listen_addresses_roundtrip() {
    let config = NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    };

    let manager = NetworkManager::new(NodeId::from("test-node"), config)
        .await
        .expect("create manager");

    let addrs = manager.listen_addresses().expect("listen addresses");
    assert!(!addrs.endpoint_addr.is_empty());
    assert!(!addrs.endpoint_id.is_empty());

    // endpoint_addr 应能被 parse_endpoint_addr 解析。
    let parsed = parse_endpoint_addr(&addrs.endpoint_addr);
    assert!(
        parsed.is_ok(),
        "endpoint_addr should be parseable: {}",
        addrs.endpoint_addr
    );
}

#[tokio::test]
async fn test_network_manager_node_id_and_peer_id() {
    let config = NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    };

    let manager = NetworkManager::new(NodeId::from("test-node"), config)
        .await
        .expect("create manager");

    assert_eq!(manager.node_id().as_str(), "test-node");
    assert!(!manager.local_peer_id().is_empty());
}

// ───────────────────────── DirectResponseChannel ─────────────────────────

#[tokio::test]
async fn direct_response_channel_send_response_on_stub_returns_error() {
    let channel = DirectResponseChannel::test_stub();
    let response = DirectResponse::Error {
        message: "test".into(),
    };
    let result = channel.send_response(response).await;
    assert!(result.is_err(), "send_response on stub should return error");
    if let Err(ActantError::Network(msg)) = result {
        assert!(msg.contains("already consumed"));
    } else {
        panic!("expected Network error");
    }
}

/// 第三方 fabric 的应答腿：任何写回方式都能包成 `ResponseSink`，框架只经
/// `DirectResponseChannel` 使用它——这是自定义 `Transport` 能实现
/// 直连请求-响应的前提：通道只要求一个 `ResponseSink`，不绑定具体传输实现。
#[tokio::test]
async fn direct_response_channel_from_custom_sink_delivers_response() {
    struct RecordingSink(std::sync::Arc<parking_lot::Mutex<Vec<DirectResponse>>>);

    #[async_trait::async_trait]
    impl ResponseSink for RecordingSink {
        async fn send(self: Box<Self>, response: DirectResponse) -> crate::common::Result<()> {
            self.0.lock().push(response);
            Ok(())
        }
    }

    let seen = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let channel = DirectResponseChannel::from_sink(RecordingSink(std::sync::Arc::clone(&seen)));
    channel
        .send_response(DirectResponse::Pong)
        .await
        .expect("custom sink must accept the response");
    assert_eq!(seen.lock().len(), 1, "response must reach the sink once");
}

/// 进程内 fabric 的两条腿：话题广播投给其它订阅者，直连请求拿到应答。
#[tokio::test]
async fn memory_fabric_round_trips_broadcast_and_direct_request() {
    use crate::test_support::MemoryFabricHub;

    let hub = std::sync::Arc::new(MemoryFabricHub::new());
    let node_a = hub.connect("mem-a");
    let node_b = hub.connect("mem-b");
    node_a.subscribe("mem-topic").await.unwrap();
    node_b.subscribe("mem-topic").await.unwrap();

    node_a
        .broadcast("mem-topic", b"hello".to_vec())
        .await
        .unwrap();
    match node_b.recv_event().await {
        Some(NetworkEvent::Message(message)) => {
            assert_eq!(message.topic, "mem-topic");
            assert_eq!(message.data, b"hello");
        }
        other => panic!("expected broadcast delivery, got {other:?}"),
    }
    // 广播不回投发送者：发送方队列必须为空。
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), node_a.recv_event())
            .await
            .is_err(),
        "broadcast must not be delivered back to its sender"
    );

    let responder = std::sync::Arc::clone(&node_b);
    let serve = tokio::spawn(async move {
        match responder.recv_event().await {
            Some(NetworkEvent::DirectRequest {
                peer_id,
                request,
                channel,
            }) => {
                assert_eq!(peer_id, "mem-a");
                assert!(matches!(*request, DirectRequest::Ping));
                channel.send_response(DirectResponse::Pong).await.unwrap();
            }
            other => panic!("expected direct request, got {other:?}"),
        }
    });

    let response = node_a
        .send_direct_request("mem-b", &DirectRequest::Ping)
        .await
        .expect("direct request must be answered");
    assert!(matches!(response, DirectResponse::Pong));
    serve.await.unwrap();
}

// ───────────────────────── Discovery trait ─────────────────────────
//
// `Discovery` 已收缩为 pub(crate) 内部选择机制（自定义注入缝因零调用方
// 删除），工厂结果的正确性改以 Debug 类型名断言。

#[test]
fn discovery_from_name_none_returns_no_discovery() {
    let cfg = NetworkConfig::default();
    let d = discovery_from_name(discovery_mode::NONE, &cfg).unwrap();
    assert!(format!("{d:?}").contains("NoDiscovery"));
}

#[test]
fn discovery_from_name_local_returns_local_discovery() {
    let cfg = NetworkConfig::default();
    let d = discovery_from_name(discovery_mode::LOCAL, &cfg).unwrap();
    assert!(format!("{d:?}").contains("LocalDiscovery"));
}

#[test]
fn discovery_from_name_dns_returns_dns_discovery() {
    let cfg = NetworkConfig::default();
    let d = discovery_from_name(discovery_mode::DNS, &cfg).unwrap();
    assert!(format!("{d:?}").contains("DnsDiscovery"));
}

#[test]
fn discovery_from_name_dns_uses_custom_origin_domain() {
    let cfg = NetworkConfig {
        dns_origin_domain: "actant.internal.example.com".to_string(),
        ..Default::default()
    };
    let d = discovery_from_name(discovery_mode::DNS, &cfg).unwrap();
    assert!(format!("{d:?}").contains("DnsDiscovery"));
    assert!(format!("{d:?}").contains("actant.internal.example.com"));
}

#[test]
fn discovery_from_name_case_sensitive() {
    let cfg = NetworkConfig::default();
    // 大写不应匹配
    assert!(discovery_from_name("NONE", &cfg).is_err());
    assert!(discovery_from_name("Local", &cfg).is_err());
}

// ───────────────────────── topic_id_from_str ─────────────────────────

#[test]
fn topic_id_from_str_is_deterministic() {
    let t1 = topic_id_from_str("test-topic");
    let t2 = topic_id_from_str("test-topic");
    assert_eq!(t1, t2, "same topic string should produce same TopicId");
}

#[test]
fn topic_id_from_str_different_for_different_topics() {
    let t1 = topic_id_from_str("topic-a");
    let t2 = topic_id_from_str("topic-b");
    assert_ne!(t1, t2, "different topics should produce different TopicIds");
}

// ───────────────────────── parse_endpoint_addr valid cases ─────────────────────────

#[test]
fn parse_endpoint_addr_valid_shorthand() {
    // 使用合法的 64 字符 hex endpoint_id
    let valid_id = "0000000000000000000000000000000000000000000000000000000000000000";
    let addr_str = format!("{}@127.0.0.1:8080", valid_id);
    let result = parse_endpoint_addr(&addr_str);
    assert!(result.is_ok(), "valid shorthand should parse: {:?}", result);
}

#[test]
fn parse_endpoint_addr_trims_whitespace() {
    let valid_id = "0000000000000000000000000000000000000000000000000000000000000000";
    let addr_str = format!("  {}@127.0.0.1:8080  ", valid_id);
    let result = parse_endpoint_addr(&addr_str);
    assert!(result.is_ok(), "whitespace should be trimmed");
}

// ───────────────────────── DirectRequest / DirectResponse serialization ─────────────────────────

#[test]
fn direct_request_task_result_serialization_roundtrip() {
    let req = DirectRequest::TaskResult {
        workflow_id: WorkflowId::from("wf-ser"),
        task_id: TaskId::from("t-ser"),
        task_name: "serial_test".to_string(),
        outcome: TaskOutcome::Completed(vec![1, 2]),
        worker_node: NodeId::from("node-A"),
        attempt: 0,
    };
    let bytes = postcard::to_allocvec(&req).expect("serialize");
    let decoded: DirectRequest = postcard::from_bytes(&bytes).expect("deserialize");
    match decoded {
        DirectRequest::TaskResult {
            workflow_id,
            task_id,
            task_name,
            outcome,
            worker_node,
            ..
        } => {
            assert_eq!(workflow_id.as_str(), "wf-ser");
            assert_eq!(task_id.as_str(), "t-ser");
            assert_eq!(task_name, "serial_test");
            match outcome {
                TaskOutcome::Completed(data) => assert_eq!(data, vec![1, 2]),
                _ => panic!("expected Completed outcome"),
            }
            assert_eq!(worker_node.as_str(), "node-A");
        }
        _ => panic!("wrong variant"),
    }
}

#[test]
fn direct_request_dispatch_task_serialization_roundtrip() {
    let task = crate::common::TaskDefinition {
        placement: Default::default(),
        pinned_target: false,
        id: TaskId::from("t-disp"),
        name: "dispatch_test".to_string(),
        payload: vec![1, 2, 3],
        workflow_id: Some(WorkflowId::from("wf-disp")),
        target_node: None,
        origin_node: None,
        retry_policy: None,
        priority: 5,
        timeout_ms: Some(30000),
        attempt: 0,
        enqueued_at_ms: 12345,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        lease_deadline_ms: 0,
    };
    let req = DirectRequest::DispatchTask {
        task: Box::new(task),
    };
    let bytes = postcard::to_allocvec(&req).expect("serialize");
    let decoded: DirectRequest = postcard::from_bytes(&bytes).expect("deserialize");
    match decoded {
        DirectRequest::DispatchTask { task } => {
            assert_eq!(task.id.as_str(), "t-disp");
            assert_eq!(task.name, "dispatch_test");
            assert_eq!(task.payload, vec![1, 2, 3]);
        }
        _ => panic!("wrong variant"),
    }
}

#[test]
fn direct_response_task_result_ack_serialization_roundtrip() {
    let resp = DirectResponse::TaskResultAck { accepted: true };
    let bytes = postcard::to_allocvec(&resp).expect("serialize");
    let decoded: DirectResponse = postcard::from_bytes(&bytes).expect("deserialize");
    match decoded {
        DirectResponse::TaskResultAck { accepted } => {
            assert!(accepted);
        }
        _ => panic!("wrong variant"),
    }
}

#[test]
fn direct_response_dispatch_ack_serialization_roundtrip() {
    let resp = DirectResponse::DispatchAck { accepted: false };
    let bytes = postcard::to_allocvec(&resp).expect("serialize");
    let decoded: DirectResponse = postcard::from_bytes(&bytes).expect("deserialize");
    match decoded {
        DirectResponse::DispatchAck { accepted } => {
            assert!(!accepted);
        }
        _ => panic!("wrong variant"),
    }
}

#[test]
fn direct_response_error_serialization_roundtrip() {
    let resp = DirectResponse::Error {
        message: "something went wrong".into(),
    };
    let bytes = postcard::to_allocvec(&resp).expect("serialize");
    let decoded: DirectResponse = postcard::from_bytes(&bytes).expect("deserialize");
    match decoded {
        DirectResponse::Error { message } => {
            assert_eq!(message, "something went wrong");
        }
        _ => panic!("wrong variant"),
    }
}

// ───────────────────────── NetworkMessage ─────────────────────────

#[test]
fn network_message_debug_format() {
    let msg = NetworkMessage {
        topic: "test".to_string(),
        data: vec![1, 2, 3],
    };
    let debug_str = format!("{:?}", msg);
    assert!(debug_str.contains("test"));
    assert!(debug_str.contains("NetworkMessage"));
}

// ───────────────────────── peer_allowed edge cases ─────────────────────────

#[test]
fn peer_allowed_trims_whitespace() {
    let allowed = build_allowed_peer_ids(&["peer-a".to_string()]);
    assert!(peer_allowed(&allowed, "  peer-a  "));
}

#[test]
fn peer_allowed_empty_string_in_allowed_set() {
    // build_allowed_peer_ids 过滤空字符串后只剩 "real-peer"
    let allowed = build_allowed_peer_ids(&["".to_string(), "real-peer".to_string()]);
    assert_eq!(allowed.len(), 1); // 空字符串被过滤
    assert!(!peer_allowed(&allowed, "anything")); // 非 allowed 列表中的 peer 被拒绝
    assert!(peer_allowed(&allowed, "real-peer")); // allowed 列表中的 peer 被允许
}

// ───────────────────────── NetworkManager subscribe & broadcast ─────────────────────────

#[tokio::test]
async fn network_manager_subscribe_to_topic_succeeds() {
    let config = NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    };

    let manager = NetworkManager::new(NodeId::from("test-sub"), config)
        .await
        .expect("create manager");

    let result = manager.subscribe("test-topic").await;
    assert!(result.is_ok(), "subscribe should succeed: {:?}", result);

    // 再次订阅同一 topic 也应成功（幂等）
    let result = manager.subscribe("test-topic").await;
    assert!(result.is_ok(), "re-subscribe should succeed");
}

#[tokio::test]
async fn network_manager_broadcast_after_subscribe_succeeds() {
    let config = NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    };

    let manager = NetworkManager::new(NodeId::from("test-bcast"), config)
        .await
        .expect("create manager");

    // 必须先订阅才能广播
    manager.subscribe("broadcast-topic").await.unwrap();
    let result = manager.broadcast("broadcast-topic", vec![1, 2, 3]).await;
    assert!(
        result.is_ok(),
        "broadcast after subscribe should succeed: {:?}",
        result
    );
}

#[tokio::test]
async fn network_manager_broadcast_without_subscribe_returns_error() {
    let config = NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    };

    let manager = NetworkManager::new(NodeId::from("test-nosub"), config)
        .await
        .expect("create manager");

    // 未订阅时广播应返回错误
    let result = manager.broadcast("unsub-topic", vec![1, 2, 3]).await;
    assert!(result.is_err(), "broadcast without subscribe should fail");
}

// ───────────────────────── DirectRequest serialization (remaining variants) ─────────────────────────

/// 存活探测往返：`Ping` 无载荷，`Pong` 无载荷，二者都必须能独立编解码。
#[test]
fn direct_ping_pong_serialization_roundtrip() {
    let bytes = postcard::to_allocvec(&DirectRequest::Ping).expect("serialize");
    let decoded: DirectRequest = postcard::from_bytes(&bytes).expect("deserialize");
    assert!(matches!(decoded, DirectRequest::Ping));

    let bytes = postcard::to_allocvec(&DirectResponse::Pong).expect("serialize");
    let decoded: DirectResponse = postcard::from_bytes(&bytes).expect("deserialize");
    assert!(matches!(decoded, DirectResponse::Pong));
}

#[test]
fn direct_request_ping_serialization_roundtrip() {
    let req = DirectRequest::Ping;
    let bytes = postcard::to_allocvec(&req).expect("serialize");
    let decoded: DirectRequest = postcard::from_bytes(&bytes).expect("deserialize");
    assert!(matches!(decoded, DirectRequest::Ping));
}

// ───────────────────────── DirectResponseChannel::send_error ─────────────────────────

#[tokio::test]
async fn direct_response_channel_send_error_on_stub_does_not_panic() {
    let channel = DirectResponseChannel::test_stub();
    // send_error 内部捕获错误并仅记录日志，不应 panic
    channel.send_error("test error message").await;
}

// ───────────────────────── peer_allowed / build_allowed_peer_ids edge cases ─────────────────────────

#[test]
fn peer_allowed_trims_input_whitespace() {
    let allowed = build_allowed_peer_ids(&["  peer-x  ".to_string()]);
    // peer_allowed 内部对输入 trim
    assert!(peer_allowed(&allowed, "  peer-x  "));
    assert!(peer_allowed(&allowed, "peer-x"));
}

#[test]
fn build_allowed_peer_ids_empty_input_returns_empty_set() {
    let allowed = build_allowed_peer_ids(&[]);
    assert!(allowed.is_empty());
    // 空 set 表示允许所有 peer
    assert!(peer_allowed(&allowed, "anyone"));
}

// ───────────────────────── topic_id_from_str determinism ─────────────────────────

#[test]
fn topic_id_from_str_same_input_produces_same_id() {
    let t1 = topic_id_from_str("deterministic-topic");
    let t2 = topic_id_from_str("deterministic-topic");
    assert_eq!(t1, t2);
}

// ───────────────────────── DirectProtocolHandler construction ─────────────────────────

#[test]
fn direct_protocol_handler_clone_preserves_fields() {
    let event_tx = tokio::sync::mpsc::channel::<DirectEvent>(16).0;
    let handler = DirectProtocolHandler {
        event_tx: event_tx.clone(),
        allowed_peer_ids: Arc::new(build_allowed_peer_ids(&["peer-1".to_string()])),
        semaphore: Arc::new(tokio::sync::Semaphore::new(4)),
        max_message_size: 1024,
    };
    let cloned = handler.clone();
    assert_eq!(cloned.max_message_size, 1024);
    assert_eq!(cloned.allowed_peer_ids.len(), 1);
}

#[test]
fn direct_event_request_variant_constructs() {
    let channel = DirectResponseChannel::test_stub();
    let event = DirectEvent::Request {
        peer_id: "peer-test".to_string(),
        request: DirectRequest::Ping,
        channel,
    };
    // 仅验证可构造且 Debug 可打印（DirectResponseChannel 实现 Debug）
    assert!(format!("{:?}", event).contains("peer-test"));
}

// ───────────────────────── NetworkMessage / ListenAddresses / PeerId ─────────────────────────

#[test]
fn peer_id_wraps_string() {
    let p = PeerId("node-abc".to_string());
    assert_eq!(p.0, "node-abc");
}

#[test]
fn listen_addresses_constructs_with_fields() {
    let la = ListenAddresses {
        endpoint_id: "ep-1".to_string(),
        relay_url: Some("https://relay".to_string()),
        direct_addrs: vec!["127.0.0.1:8080".to_string()],
        endpoint_addr: "ep-1@127.0.0.1:8080".to_string(),
    };
    assert_eq!(la.endpoint_id, "ep-1");
    assert!(la.relay_url.is_some());
    assert_eq!(la.direct_addrs.len(), 1);
}

// ───────────────────────── NetworkManager additional methods ─────────────────────────

fn test_network_config() -> NetworkConfig {
    NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    }
}

#[tokio::test]
async fn network_manager_discover_peers_empty_by_default() {
    let manager = NetworkManager::new(NodeId::from("test-peers"), test_network_config())
        .await
        .expect("create manager");

    let peers = manager.discover_peers().await.expect("discover_peers");
    assert!(peers.is_empty());
}

#[tokio::test]
async fn network_manager_add_gossip_peer_invalid_id_returns_error() {
    let manager = NetworkManager::new(NodeId::from("test-add-peer"), test_network_config())
        .await
        .expect("create manager");

    let result = manager.add_gossip_peer("not-a-valid-endpoint-id").await;
    assert!(result.is_err(), "invalid endpoint id should fail");
    if let Err(ActantError::Network(msg)) = result {
        assert!(msg.contains("invalid endpoint id"));
    } else {
        panic!("expected Network error");
    }
}

#[tokio::test]
async fn network_manager_dial_invalid_address_returns_error() {
    let manager = NetworkManager::new(NodeId::from("test-dial"), test_network_config())
        .await
        .expect("create manager");

    let result = manager.dial("not-an-address").await;
    assert!(result.is_err(), "invalid address should fail");
}

/// 运行期新建的话题必须能送达已连接的邻居。
///
/// `subscribe` 只在创建话题时接收集群引导集：iroh gossip 不会把
/// "已建连接、但当时未加入该话题"的邻居补进来。故障转移的状态同步正是
/// 在运行期按对端节点新建话题（`wf-state-req:<node>`），若这条不变式不成立，
/// `broadcast` 会返回 `Ok` 而消息没有任何接收方——远端永远拿不到状态副本，
/// 表现为"接管方只有工作流空壳"。
#[tokio::test]
async fn late_subscribed_topic_reaches_connected_peer() {
    let node_a = NetworkManager::new(NodeId::from("late-topic-a"), test_network_config())
        .await
        .expect("create manager a");
    let node_b = NetworkManager::new(NodeId::from("late-topic-b"), test_network_config())
        .await
        .expect("create manager b");

    let a_addr = node_a
        .listen_addresses()
        .expect("listen addresses")
        .endpoint_addr;
    let b_id = node_b
        .listen_addresses()
        .expect("listen addresses")
        .endpoint_id;

    // 接收端先加入话题（此时本节点一个邻居都没有）。
    node_b
        .subscribe("actant:late-topic")
        .await
        .expect("b subscribe");

    // 连接由 b 发起（与跨进程场景一致：子节点 dial 父节点），
    // a 只通过 peer id 建立邻居关系、不持有 b 的地址。
    node_a
        .subscribe("actant:early-topic")
        .await
        .expect("a subscribe early");
    node_b.dial(&a_addr).await.expect("b dial a");
    node_a.add_gossip_peer(&b_id).await.expect("a add peer");

    // 关键：话题在连接建立之后才创建。
    node_a
        .subscribe("actant:late-topic")
        .await
        .expect("a subscribe late");

    // 重复广播：区分"join 握手尚未完成的一次性时序问题"与"话题永远没有邻居"。
    let expect = b"hello".to_vec();
    let received = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut data = None;
        for _ in 0..10 {
            node_a
                .broadcast("actant:late-topic", expect.clone())
                .await
                .expect("broadcast");
            if let Ok(Some(found)) =
                tokio::time::timeout(std::time::Duration::from_millis(500), async {
                    loop {
                        match node_b.recv_event().await {
                            Some(NetworkEvent::Message(msg))
                                if msg.topic == "actant:late-topic" =>
                            {
                                break Some(msg.data);
                            }
                            Some(_) => continue,
                            None => break None,
                        }
                    }
                })
                .await
            {
                data = Some(found);
                break;
            }
        }
        data
    })
    .await;

    assert_eq!(
        received.expect("晚建话题的消息未被对端收到（超时）"),
        Some(expect)
    );
}

#[tokio::test]
async fn network_manager_send_direct_request_invalid_address_returns_error() {
    let manager = NetworkManager::new(NodeId::from("test-req"), test_network_config())
        .await
        .expect("create manager");

    let request = DirectRequest::Ping;

    let result = manager.send_direct_request("bad-address", &request).await;
    assert!(result.is_err(), "invalid peer address should fail");
    if let Err(ActantError::Network(msg)) = result {
        assert!(msg.contains("invalid peer address"));
    } else {
        panic!("expected Network error");
    }
}

#[tokio::test]
async fn network_manager_shutdown_succeeds() {
    let manager = NetworkManager::new(NodeId::from("test-shutdown"), test_network_config())
        .await
        .expect("create manager");

    let result = manager.shutdown().await;
    assert!(result.is_ok(), "shutdown should succeed: {:?}", result);
}

// ───────────────────────── parse_endpoint_addr additional cases ─────────────────────────

#[test]
fn parse_endpoint_addr_whitespace_only_returns_error() {
    let err = parse_endpoint_addr("   ").unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
}

#[test]
fn parse_endpoint_addr_valid_full_hex_roundtrip() {
    // 构造一个有效的 EndpointAddr：全零 node_id + 本地地址
    let valid_id = "0000000000000000000000000000000000000000000000000000000000000000";
    let addr = iroh::EndpointAddr::new(valid_id.parse().unwrap())
        .with_ip_addr("127.0.0.1:8080".parse().unwrap());
    let bytes = postcard::to_allocvec(&addr).unwrap();
    let hex = data_encoding::HEXLOWER.encode(&bytes);

    let result = parse_endpoint_addr(&hex);
    assert!(result.is_ok(), "hex-encoded endpoint addr should parse");
}

#[test]
fn parse_endpoint_addr_invalid_hex_decodes_but_not_postcard() {
    // 合法 hex 但内容不是 EndpointAddr
    let hex = data_encoding::HEXLOWER.encode(b"not-an-endpoint-addr");
    let err = parse_endpoint_addr(&hex).unwrap_err();
    assert!(matches!(err, ActantError::Config(_)));
}

// ───────────────────────── NetworkManager error paths ─────────────────────────

#[tokio::test]
async fn network_manager_new_with_invalid_listen_ip_returns_error() {
    let mut config = test_network_config();
    config.listen_ip = "not-an-ip".into();
    let result = NetworkManager::new(NodeId::from("test-bad-ip"), config).await;
    assert!(result.is_err(), "invalid listen_ip should fail");
    if let Err(ActantError::Config(msg)) = result {
        assert!(msg.contains("invalid listen_ip"));
    } else {
        panic!("expected Config error");
    }
}

#[tokio::test]
async fn network_manager_new_with_invalid_discovery_mode_returns_error() {
    let mut config = test_network_config();
    config.discovery_mode = crate::common::DiscoveryMode::new_unchecked("no-such-mode");
    let result = NetworkManager::new(NodeId::from("test-bad-discovery"), config).await;
    assert!(result.is_err(), "invalid discovery mode should fail");
}

// ───────────────────────── route_direct_request ─────────────────────────

fn stub_direct_event() -> DirectEvent {
    DirectEvent::Request {
        peer_id: "peer-under-test".to_string(),
        request: DirectRequest::Ping,
        channel: DirectResponseChannel::test_stub(),
    }
}

/// event channel 有空位时请求正常转发。
#[tokio::test]
async fn route_direct_request_forwards_within_limit() {
    let (tx, mut rx) = mpsc::channel::<NetworkEvent>(4);
    let outcome = route_direct_request(&tx, stub_direct_event()).await;
    assert_eq!(outcome, DirectRouteOutcome::Forwarded);
    match rx.recv().await {
        Some(NetworkEvent::DirectRequest { peer_id, .. }) => {
            assert_eq!(peer_id, "peer-under-test");
        }
        other => panic!("expected DirectRequest event, got {:?}", other.is_some()),
    }
}

/// event channel 已满时请求被丢弃并回错（不静默丢弃导致对端等超时）。
#[tokio::test]
async fn route_direct_request_reports_channel_full() {
    let (tx, mut rx) = mpsc::channel::<NetworkEvent>(1);
    // 占满唯一槽位。
    tx.send(NetworkEvent::Message(NetworkMessage {
        topic: "filler".to_string(),
        data: vec![],
    }))
    .await
    .expect("fill channel");

    let outcome = route_direct_request(&tx, stub_direct_event()).await;
    assert_eq!(outcome, DirectRouteOutcome::ChannelFull);

    // 排空后通道内不应混入该直连请求。
    let drained = rx.recv().await;
    assert!(
        matches!(drained, Some(NetworkEvent::Message(_))),
        "only the filler event should be in the channel"
    );
    assert!(rx.is_empty());
}

/// event channel 已关闭（事件循环已退出）时请求被丢弃并回错，路由结果
/// 如实上报 ChannelClosed——不得谎报 Forwarded 让对端干等自身超时。
#[tokio::test]
async fn route_direct_request_reports_channel_closed() {
    let (tx, rx) = mpsc::channel::<NetworkEvent>(4);
    drop(rx); // 模拟事件循环退出

    let outcome = route_direct_request(&tx, stub_direct_event()).await;
    assert_eq!(outcome, DirectRouteOutcome::ChannelClosed);
}

/// 并发订阅同一 topic：所有调用成功，且订阅表恰好只有一条记录
/// （check-then-insert 在写锁内原子完成后不会重复 gossip.subscribe）。
#[tokio::test]
async fn network_manager_concurrent_subscribe_is_idempotent() {
    let manager = NetworkManager::new(NodeId::from("test-sub-race"), test_network_config())
        .await
        .expect("create manager");

    const N: usize = 8;
    // join_all 并发 poll 各订阅 future（不 spawn，避免 'static 借用约束），
    // 足以触发 check-then-insert 的并发窗口。
    let futures: Vec<_> = (0..N).map(|_| manager.subscribe("race-topic")).collect();
    for result in futures::future::join_all(futures).await {
        result.expect("subscribe ok");
    }

    let subs = manager.topic_subscriptions.read().await;
    assert_eq!(
        subs.len(),
        1,
        "exactly one subscription should be registered"
    );
    assert!(subs.contains_key("race-topic"));
}

#[test]
fn bootstrap_nodes_endpoint_ids_join_gossip_bootstrap() {
    let key = iroh::SecretKey::generate();
    let addr = iroh::EndpointAddr::new(key.public());

    let merged = merged_gossip_bootstrap_peers(&[], std::slice::from_ref(&addr));
    assert_eq!(
        merged,
        vec![key.public()],
        "bootstrap_nodes 的 endpoint id 必须自动并入 gossip 引导集合"
    );

    // 显式字段与自动推导重复时不产生重复项。
    let merged =
        merged_gossip_bootstrap_peers(&[key.public().to_string()], std::slice::from_ref(&addr));
    assert_eq!(merged.len(), 1);
}

/// 超过 `max_message_size` 的广播在发送侧快速失败——否则会被所有接收方
/// 静默丢弃（`inc_gossip_updates_dropped`）而发送方拿到 `Ok`。
///
/// 判别力：移除 `broadcast` 入口的尺寸预检后，小上限 + 小消息仍走
/// iroh 层成功，本用例红。
#[tokio::test]
async fn broadcast_oversized_message_fails_fast() {
    let config = NetworkConfig {
        discovery_mode: crate::common::DiscoveryMode::parse(discovery_mode::NONE).unwrap(),
        listen_ip: "127.0.0.1".into(),
        listen_port: 0,
        max_message_size: 1024,
        direct_request_timeout_ms: 100,
        ..NetworkConfig::default()
    };

    let manager = NetworkManager::new(NodeId::from("test-bcast-big"), config)
        .await
        .expect("create manager");

    manager.subscribe("oversized-topic").await.unwrap();

    // 超上限：发送前拒绝，错误信息指明上限。
    let oversized = vec![0u8; 2048];
    let err = manager
        .broadcast("oversized-topic", oversized)
        .await
        .expect_err("oversized broadcast must fail fast");
    assert!(
        err.to_string().contains("max_message_size"),
        "error must name the limit: {err}"
    );

    // 上限内：仍然成功（防止预检误伤正常路径）。
    let within = vec![1u8; 512];
    manager
        .broadcast("oversized-topic", within)
        .await
        .expect("broadcast within limit must succeed");
}

// ─────────────────────── blob 能力探测：与 fs 存储解耦 ───────────────────────

/// 没有 blob 通道的传输必须如实报告「不支持」，否则结算路径会尝试引用化再失败。
#[test]
fn transport_without_blobs_reports_no_blob_capability() {
    let transport = crate::test_support::MockTransport::new("no-blob-node");
    assert!(transport.blobs().is_none());
    assert!(
        !transport.supports_blobs(),
        "a transport with no blob store must report no blob capability"
    );
}

/// 内存 fabric 有 blob 通道但没有 fs 存储：`supports_blobs` 必须为真而 `blobs` 为 None。
///
/// 这正是把能力探测从「有没有 fs 目录」解耦出来的理由——旧判据会把这类 fabric
/// 误判为不支持，使 >4 MiB 结果直接判失败。
#[tokio::test]
async fn memory_fabric_reports_blob_capability_without_fs_store() {
    use crate::test_support::MemoryFabricHub;

    let hub = std::sync::Arc::new(MemoryFabricHub::new());
    let fabric = hub.connect("blob-cap-node");
    assert!(
        fabric.blobs().is_none(),
        "memory fabric has no fs blob store by design"
    );
    assert!(
        fabric.supports_blobs(),
        "memory fabric carries blobs over the bus; capability must be true"
    );

    // 能力声明必须名副其实：store → fetch 往返成立。
    let payload = vec![0xA5u8; 300 * 1024];
    let hash = fabric.blob_store(payload.clone()).await.expect("store");
    let mut fetch = fabric
        .blob_fetch(&fabric.node_id().clone(), hash)
        .await
        .expect("fetch");
    let mut out = Vec::new();
    while let Some(chunk) = fetch.next_chunk().await {
        out.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(out, payload, "blob must round-trip through the fabric");

    // 关掉通道后能力与实现同步收口。
    fabric.set_blobs_enabled(false);
    assert!(!fabric.supports_blobs());
    assert!(fabric.blob_store(vec![1, 2, 3]).await.is_err());
}
