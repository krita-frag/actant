//! 网络层 wire 协议编解码基准测试。
//!
//! 测量跨节点消息的热点路径：
//! - `encode_envelope` — 发送方封装（含 UUID v4 生成 + postcard 序列化）
//! - `WireEnvelope::decode` — 接收方解码（含版本校验 + postcard 反序列化）
//!
//! 这两条路径在每个跨节点消息上都会执行：
//! - NodeHeartbeat：节点心跳广播（failover 检测依据）
//! - WorkflowStateRequest / HeadsExchange：工作流状态同步
//!
//! 其延迟直接影响跨节点消息的端到端延迟，进而影响 P2P 拓扑下的
//! 任务分发吞吐量与故障检测响应时间。
//!
//! 运行：`cargo bench --bench network`

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};

// wire 模块本身是 pub(crate)，类型通过 common 的 #[doc(hidden)] re-export 暴露
// 供测试与基准测试使用。
use actant_core::common::{encode_envelope, NodeId};
use actant_core::common::{NodeHeartbeat, WireEnvelope, WireMessage};

/// 构造一个 NodeHeartbeat（规模由容量字段决定）。
fn make_node_heartbeat() -> WireMessage {
    WireMessage::NodeHeartbeat(NodeHeartbeat {
        inventory_version: 1,
        signature: None,
        labels: std::collections::BTreeMap::new(),
        platform: None,
        available_quotas: std::collections::BTreeMap::new(),
        node_id: NodeId::from("node-bench-self"),
        active_workflows: Vec::new(),
        timestamp_ms: 1_700_000_000_000,
        available_slots: 8,
        max_slots: 16,
        endpoint_addr: Some("endpoint-bench-addr".into()),
        role: actant_core::common::NodeRole::Both,
        draining: false,
    })
}

/// `encode_envelope`：发送方封装（UUID + postcard 序列化 + MAC）。
fn bench_encode_envelope(c: &mut Criterion) {
    let heartbeat = make_node_heartbeat();

    let mut group = c.benchmark_group("network/encode_envelope");
    group.bench_with_input(
        BenchmarkId::new("node_heartbeat", "10wf"),
        &heartbeat,
        |b, msg| {
            b.iter(|| {
                let bytes =
                    encode_envelope(black_box(msg.clone())).expect("encode envelope failed");
                black_box(bytes);
            });
        },
    );
    group.finish();
}

/// `WireEnvelope::decode`：接收方解码（版本校验 + postcard 反序列化）。
///
/// encode → decode 是 round-trip 路径，decode 单独测量反序列化开销。
fn bench_decode(c: &mut Criterion) {
    let heartbeat = make_node_heartbeat();
    let heartbeat_bytes = encode_envelope(heartbeat).expect("encode envelope failed");

    let mut group = c.benchmark_group("network/decode");
    group.bench_with_input(
        BenchmarkId::new("node_heartbeat", format!("{}B", heartbeat_bytes.len())),
        &heartbeat_bytes,
        |b, bytes| {
            b.iter(|| {
                let decoded = WireEnvelope::decode(black_box(bytes));
                black_box(decoded);
            });
        },
    );
    group.finish();
}

/// encode → decode round-trip：测量完整跨节点消息处理路径的纯开销
/// （不含网络 IO，仅协议层）。
fn bench_round_trip(c: &mut Criterion) {
    let heartbeat = make_node_heartbeat();

    let mut group = c.benchmark_group("network/round_trip");
    group.bench_with_input(
        BenchmarkId::new("node_heartbeat", "10wf"),
        &heartbeat,
        |b, msg| {
            b.iter(|| {
                let bytes =
                    encode_envelope(black_box(msg.clone())).expect("encode envelope failed");
                let decoded = WireEnvelope::decode(black_box(&bytes));
                black_box(decoded);
            });
        },
    );
    group.finish();
}

criterion_group!(
    network_benches,
    bench_encode_envelope,
    bench_decode,
    bench_round_trip,
);
criterion_main!(network_benches);
