use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use super::model::{NodeId, PlatformInfo, TaskId, WorkflowId};

/// 网络协议常量 — 所有魔法字符串与数值限制的唯一真相来源。
///
/// 集中管理可避免跨模块漂移，使协议变更可在一处审计。
pub mod constants {
    /// 当前协议版本。无生态部署，不随布局调整递增。
    pub const WIRE_PROTOCOL_VERSION: u8 = 1;

    // --- Gossip 话题前缀与名称 ---

    pub const TOPIC_HEARTBEAT: &str = "actant:heartbeat";
    pub const TOPIC_FAILOVER: &str = "actant:failover";
    pub const TOPIC_HEADS: &str = "actant:heads";
    /// 工作流状态同步请求话题（全局，目标节点在载荷内）。
    ///
    /// 不用 `actant:wf-state-req:<node>` 形式：按对端节点在运行期新建话题时，
    /// gossip 不会把已连接的邻居补进新话题，`broadcast` 返回成功却无接收方。
    /// 全局话题在启动时随其它控制面话题一起订阅，邻居关系已确定。
    pub const TOPIC_WORKFLOW_STATE_REQ: &str = "actant:wf-state-req";
    /// 工作流状态同步响应话题（全局，目标节点在载荷内）。
    pub const TOPIC_WORKFLOW_STATE_RESP: &str = "actant:wf-state-resp";
    /// 跨节点任务取消广播话题。
    pub const TOPIC_CANCEL: &str = "actant:cancel";

    /// 每工作流的 journal 话题前缀：最终话题为 `workflow:{id}`。
    ///
    /// 单点定义，供 topic 拼接与 `workflow_id` 长度预算共用——两处各写一份
    /// 字面量时，前缀一改就会让预算校验与实际 topic 脱节。
    pub const WORKFLOW_TOPIC_PREFIX: &str = "workflow:";

    // --- LMDB 持久化存储键前缀 ---

    pub mod store_keys {
        pub const DAG: &str = "orch:dag:";
        pub const EXEC: &str = "orch:exec:";
        pub const PENDING: &str = "orch:pending:";
        pub const RESULT: &str = "orch:result:";
        /// 每任务结果分槽：`orch:task_result:{workflow_id 字节数}:{workflow_id}:{task_id}`。
        ///
        /// 结果不进入执行快照（rkyv 侧跳过），分槽落盘使 dirty flush 只写
        /// 新增结果、快照体积与结果大小无关。id 带长度前缀，使前缀扫描不会
        /// 跨工作流命中（`a` 与 `a:b` 互不包含）。
        pub const TASK_RESULT: &str = "orch:task_result:";
        /// 等待点快照：与 exec/pending 同批落盘的重放加速缓存，
        /// 事实源仍是 `workflow:{id}` topic 的等待点事件。
        pub const WAIT: &str = "orch:wait:";
        /// 信号缓冲快照：等待点**注册前**抵达的信号。
        /// 与 [`WAIT`] 同批落盘、同批删除——等待点跨重启存活而其信号不存活的
        /// 不对称会让缓冲在重启路径上失效。
        pub const SIGNAL_BUF: &str = "orch:sigbuf:";
        /// 确定性上下文值快照：flow 体在历史中记录的时间/随机值。
        /// 与 exec/pending 同批落盘，使重放跨重启返回同一组值。
        pub const CONTEXT: &str = "orch:ctx:";
        /// 事件水位：快照已包含的最后一个事件的 `EventId`，
        /// recover 时据此只重放其后的事件（快照 + 事件重放，序号对齐）。
        pub const EVENT_SEQ: &str = "orch:eventseq:";
        pub const LEASE: &str = "lease:";
    }

    // --- 限制 ---

    /// 话题字符串最大长度。超过此长度的话题将被拒绝，防止畸形 gossip 消息导致内存无限增长。
    pub const MAX_TOPIC_LEN: usize = 256;

    /// `workflow_id` 的最大字节数。
    ///
    /// 工作流 id 进入 `workflow:{id}` journal 话题，超长会让 `Topic::from` 把
    /// 话题降级为 `TOPIC_INVALID`：本地 journal 仍能写，但跨节点的状态同步
    /// 与取消广播会被路由器当作未知话题丢弃——故障只在多节点场景显现，且没有
    /// 指向 id 的线索。因此在提交时按话题预算提前拒绝。
    pub const MAX_WORKFLOW_ID_LEN: usize = MAX_TOPIC_LEN - WORKFLOW_TOPIC_PREFIX.len();

    /// 超长/畸形话题的哨兵值；`Topic::classify` 对未知前缀返回
    /// [`TopicRoute::Unknown`]，由路由器丢弃。
    pub(super) const TOPIC_INVALID: &str = "actant:invalid-topic";
}

/// W3C Trace Context（`traceparent` header）实现。
///
/// 规范见 <https://www.w3.org/TR/trace-context/>。本模块仅实现 wire 协议所需子集：
/// 生成新 trace 上下文、解析 `traceparent` 字符串、创建子 span（继承 trace-id、
/// 生成新 span-id）。
///
/// 格式：`00-<trace-id>-<span-id>-<flags>`
/// - `trace-id`：32 hex 小写（16 字节），全零非法
/// - `span-id`：16 hex 小写（8 字节），全零非法
/// - `flags`：2 hex 小写，bit 0 = sampled
///
/// 本模块不依赖 OpenTelemetry SDK：保持 Rust 核心零外部依赖约束，
/// 仅提供 trace 关联 ID 的生成与传播。若用户启用 OTLP exporter，
/// 接收方 `tracing::Span` 的 `wire.trace_id`/`wire.span_id` field 可被
/// `opentelemetry-appender-tracing` 桥接到 OTLP span 属性，实现端到端关联。
pub mod traceparent {
    /// `traceparent` 字符串最大长度（含版本前缀与分隔符）。
    pub const TRACEPARENT_LEN: usize = 55; // "00-" + 32 + "-" + 16 + "-" + 2

    /// W3C trace context 解析后的结构。
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct TraceContext {
        /// 16 字节 trace-id（全零非法）。
        pub trace_id: [u8; 16],
        /// 8 字节 span-id（全零非法）。
        pub span_id: [u8; 8],
        /// 1 字节 flags，bit 0 = sampled。
        pub flags: u8,
    }

    impl TraceContext {
        /// 生成全新的 root trace 上下文。
        ///
        /// `sampled` 控制初始 flags。trace-id 与 span-id 通过 `uuid` v4 生成
        ///（122 随机位），保证全局唯一性。若 `sampled=false`，下游节点可
        /// 跳过采集以节省开销。
        ///
        /// 注：UUID v4 设置 version 与 variant 位（6 固定位），理论上减少随机空间，
        /// 但 W3C 规范允许任何非零 16 字节作为 trace-id，且 OTel SDK 实践中 UUID v4
        /// 是常见 trace-id 生成方式。本实现复用现有 uuid 依赖，避免引入新 crate。
        pub fn new_root(sampled: bool) -> Self {
            // UUID v4 内部使用 CSPRNG，几乎不可能产生全零值；为严格遵循 W3C 规范
            // 仍保留重试循环（极低成本，正常路径只执行一次）。
            let mut trace_id = *uuid::Uuid::new_v4().as_bytes();
            while trace_id == [0u8; 16] {
                trace_id = *uuid::Uuid::new_v4().as_bytes();
            }
            let mut span_id = [0u8; 8];
            let span_uuid = *uuid::Uuid::new_v4().as_bytes();
            span_id.copy_from_slice(&span_uuid[..8]);
            while span_id == [0u8; 8] {
                let u = *uuid::Uuid::new_v4().as_bytes();
                span_id.copy_from_slice(&u[..8]);
            }
            let flags = if sampled { 0x01 } else { 0x00 };
            Self {
                trace_id,
                span_id,
                flags,
            }
        }

        /// 创建子 span：继承 trace-id 与 flags，生成新 span-id。
        ///
        /// 用于接收方在 `wire.recv` span 内继续向下传播时构造下一跳的 traceparent。
        pub fn child(&self) -> Self {
            let mut span_id = [0u8; 8];
            let span_uuid = *uuid::Uuid::new_v4().as_bytes();
            span_id.copy_from_slice(&span_uuid[..8]);
            while span_id == [0u8; 8] {
                let u = *uuid::Uuid::new_v4().as_bytes();
                span_id.copy_from_slice(&u[..8]);
            }
            Self {
                trace_id: self.trace_id,
                span_id,
                flags: self.flags,
            }
        }

        /// 序列化为 W3C `traceparent` 字符串。
        ///
        /// 格式：`00-{trace_id_hex}-{span_id_hex}-{flags_hex}`。
        /// 全小写，符合 W3C 规范与 OpenTelemetry SDK 默认输出。
        pub fn to_header(&self) -> String {
            format!(
                "00-{}-{}-{:02x}",
                data_encoding::HEXLOWER.encode(&self.trace_id),
                data_encoding::HEXLOWER.encode(&self.span_id),
                self.flags
            )
        }

        /// 从 W3C `traceparent` 字符串解析。
        ///
        /// 接受宽松格式：前后空白被忽略；版本号必须为 `00`；长度必须严格匹配。
        /// trace-id / span-id / flags 一律要求两位小写 hex（W3C 规定）。
        /// 返回 `None` 的情况：格式错误、长度不符、含大写或带符号等非小写 hex
        /// 字符、trace-id 或 span-id 全零。调用方应将 `None` 视为对端不支持 trace 传播，
        /// 创建独立 root span。
        pub fn parse(header: &str) -> Option<Self> {
            let s = header.trim();
            // 严格校验长度：防止截断/填充导致歧义。
            if s.len() != TRACEPARENT_LEN {
                return None;
            }
            let parts: Vec<&str> = s.splitn(4, '-').collect();
            if parts.len() != 4 {
                return None;
            }
            // 版本必须为 "00"：未来版本（如 "ff"）按规范应忽略但保留原 header 透传，
            // 但本实现仅支持 v0（W3C 当前唯一版本），其他版本拒绝。
            if parts[0] != "00" {
                return None;
            }
            let trace_id: [u8; 16] = hex_decode(parts[1])?;
            let span_id: [u8; 8] = hex_decode(parts[2])?;
            let flags = parts[3];
            // W3C 只接受两位小写 hex；HEXLOWER 拒绝大写与非法字符，
            // 带符号数字（如 "+1"）也无法通过解码。
            if flags.len() != 2 {
                return None;
            }
            let flags = hex_decode::<1>(flags)?[0];
            // W3C 规范：trace-id 与 span-id 全零为非法值。
            if trace_id == [0u8; 16] || span_id == [0u8; 8] {
                return None;
            }
            Some(Self {
                trace_id,
                span_id,
                flags,
            })
        }
    }

    /// 固定长度小写 hex 解码：N 字节数组要求 2N 个小写 hex 字符。
    ///
    /// 解码后按目标数组长度校验；含大写或非法字符、长度不符时返回 `None`。
    /// 统一走 `data_encoding::HEXLOWER`，避免手写字符范围校验与
    /// `from_str_radix` 的宽松解析（它另接受 `+` 前缀与大写字母）。
    fn hex_decode<const N: usize>(s: &str) -> Option<[u8; N]> {
        let bytes = data_encoding::HEXLOWER.decode(s.as_bytes()).ok()?;
        bytes.try_into().ok()
    }

    /// `tracing::field::Display` 包装器，将字节切片以 hex 小写形式输出到 span field。
    ///
    /// 用于在 `wire.recv` span 中记录 trace-id（16 字节）与 span-id（8 字节）
    /// 的 hex 表示，便于在日志与 OTLP span 属性中按 ID 检索。
    pub struct HexDisplay<'a>(pub &'a [u8]);

    impl<'a> std::fmt::Display for HexDisplay<'a> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            for b in self.0 {
                write!(f, "{:02x}", b)?;
            }
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn new_root_produces_nonzero_ids() {
            let ctx = TraceContext::new_root(true);
            assert_ne!(ctx.trace_id, [0u8; 16]);
            assert_ne!(ctx.span_id, [0u8; 8]);
            assert_eq!(ctx.flags, 0x01);
        }

        #[test]
        fn new_root_unsampled_has_zero_flags() {
            let ctx = TraceContext::new_root(false);
            assert_eq!(ctx.flags, 0x00);
        }

        #[test]
        fn child_inherits_trace_id_and_flags() {
            let parent = TraceContext::new_root(true);
            let child = parent.child();
            assert_eq!(child.trace_id, parent.trace_id);
            assert_eq!(child.flags, parent.flags);
            // 子 span 必须有新 span-id（极大概率不等于父 span-id）。
            assert_ne!(child.span_id, parent.span_id);
            assert_ne!(child.span_id, [0u8; 8]);
        }

        #[test]
        fn roundtrip_to_header_and_parse() {
            let ctx = TraceContext::new_root(true);
            let header = ctx.to_header();
            let parsed = TraceContext::parse(&header).expect("roundtrip should succeed");
            assert_eq!(parsed, ctx);
        }

        #[test]
        fn to_header_format_matches_w3c() {
            let ctx = TraceContext {
                trace_id: [
                    0x4b, 0x3a, 0x2c, 0x1d, 0x9b, 0x87, 0x4a, 0xfe, 0x8b, 0x01, 0x2c, 0x3d, 0x4e,
                    0x5f, 0x6a, 0x7b,
                ],
                span_id: [0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0],
                flags: 0x01,
            };
            assert_eq!(
                ctx.to_header(),
                "00-4b3a2c1d9b874afe8b012c3d4e5f6a7b-123456789abcdef0-01"
            );
        }

        #[test]
        fn parse_rejects_wrong_length() {
            assert!(TraceContext::parse("00-short").is_none());
            assert!(TraceContext::parse(
                "00-4b3a2c1d9b874afe8b012c3d4e5f6a7b-123456789abcdef0-01-extra"
            )
            .is_none());
        }

        #[test]
        fn parse_rejects_unsupported_version() {
            // ff 版本拒绝
            let header = "ff-4b3a2c1d9b874afe8b012c3d4e5f6a7b-123456789abcdef0-01";
            assert!(TraceContext::parse(header).is_none());
        }

        #[test]
        fn parse_rejects_all_zero_trace_id() {
            let header = "00-00000000000000000000000000000000-123456789abcdef0-01";
            assert!(TraceContext::parse(header).is_none());
        }

        #[test]
        fn parse_rejects_all_zero_span_id() {
            let header = "00-4b3a2c1d9b874afe8b012c3d4e5f6a7b-0000000000000000-01";
            assert!(TraceContext::parse(header).is_none());
        }

        #[test]
        fn parse_rejects_non_hex_chars() {
            let header = "00-xx3a2c1d9b874afe8b012c3d4e5f6a7b-123456789abcdef0-01";
            assert!(TraceContext::parse(header).is_none());
        }

        #[test]
        fn parse_trims_surrounding_whitespace() {
            let header = "  00-4b3a2c1d9b874afe8b012c3d4e5f6a7b-123456789abcdef0-01  \n";
            let ctx = TraceContext::parse(header).expect("should parse after trim");
            assert_eq!(ctx.flags, 0x01);
        }

        #[test]
        fn to_header_is_lowercase() {
            let ctx = TraceContext::new_root(true);
            let header = ctx.to_header();
            // trace-id 与 span-id 段必须全小写（W3C 规范）。
            let parts: Vec<&str> = header.split('-').collect();
            assert_eq!(parts.len(), 4);
            assert!(parts[1]
                .chars()
                .all(|c| c.is_ascii_digit() || c.is_ascii_lowercase()));
            assert!(parts[2]
                .chars()
                .all(|c| c.is_ascii_digit() || c.is_ascii_lowercase()));
            assert!(parts[3]
                .chars()
                .all(|c| c.is_ascii_digit() || c.is_ascii_lowercase()));
        }

        #[test]
        fn unique_trace_ids_across_calls() {
            // 连续生成 1000 次，trace-id 不应重复（极小概率下随机碰撞也接受，
            // 但 UUID v4 碰撞概率 < 2^-122，测试应稳定通过）。
            let mut seen = std::collections::HashSet::new();
            for _ in 0..1000 {
                let ctx = TraceContext::new_root(true);
                seen.insert(ctx.trace_id);
            }
            assert_eq!(seen.len(), 1000);
        }
    }
}

// 重新导出 TraceContext 供外部使用。
pub use traceparent::TraceContext;

// 在模块根重新导出常量，供单名导入使用（`crate::common::WIRE_PROTOCOL_VERSION` 等）。
// 仅重新导出在 `wire.rs` 外部实际使用的常量。话题名有两个权威入口：
// 核心内部直用 `TOPIC_*` 常量（编译期字面量，零构造开销）；Rust 嵌入方
// 与测试用 `Topic::heartbeat()` 等构造器获得类型安全的话题名。二者产出
// 同一字符串，禁止第三种手工拼接。
pub use constants::{
    store_keys::{
        CONTEXT as STORE_KEY_CONTEXT, DAG as STORE_KEY_DAG, EVENT_SEQ as STORE_KEY_EVENT_SEQ,
        EXEC as STORE_KEY_EXEC, LEASE as STORE_KEY_LEASE, PENDING as STORE_KEY_PENDING,
        RESULT as STORE_KEY_RESULT, SIGNAL_BUF as STORE_KEY_SIGNAL_BUF,
        TASK_RESULT as STORE_KEY_TASK_RESULT, WAIT as STORE_KEY_WAIT,
    },
    MAX_WORKFLOW_ID_LEN, TOPIC_CANCEL, TOPIC_FAILOVER, TOPIC_HEADS, TOPIC_HEARTBEAT,
    TOPIC_WORKFLOW_STATE_REQ, TOPIC_WORKFLOW_STATE_RESP, WIRE_PROTOCOL_VERSION,
    WORKFLOW_TOPIC_PREFIX,
};

/// Gossip 话题标识符。
///
/// 包装 `String` 的新类型，集中话题构造，避免调用方手工拼接话题字符串。
/// 使用 `Topic::heartbeat()` 等构造器，而非 `format!(...)`。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Topic(pub String);

impl Topic {
    /// 构造心跳话题：`actant:heartbeat`。
    pub fn heartbeat() -> Self {
        Self(constants::TOPIC_HEARTBEAT.to_string())
    }

    /// 构造故障转移话题：`actant:failover`。
    pub fn failover() -> Self {
        Self(constants::TOPIC_FAILOVER.to_string())
    }

    /// 构造 heads 话题：`actant:heads`。
    pub fn heads() -> Self {
        Self(constants::TOPIC_HEADS.to_string())
    }

    /// 构造工作流状态请求话题：`actant:wf-state-req`。
    ///
    /// 目标节点写在 [`WorkflowStateRequest::target_node`] 里，由接收方过滤。
    pub fn workflow_state_req() -> Self {
        Self(constants::TOPIC_WORKFLOW_STATE_REQ.to_string())
    }

    /// 构造工作流状态响应话题：`actant:wf-state-resp`。
    pub fn workflow_state_resp() -> Self {
        Self(constants::TOPIC_WORKFLOW_STATE_RESP.to_string())
    }

    /// 查看底层字符串。
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// 将此话题分类为 [`TopicRoute`] 用于分发。
    ///
    /// 用单一可穷举匹配的枚举替代路由器中零散的 `starts_with` 链，
    /// 使分发表显式化，确保新话题都能被处理。
    pub fn classify(&self) -> TopicRoute {
        match self.as_str() {
            constants::TOPIC_HEARTBEAT => TopicRoute::Heartbeat,
            constants::TOPIC_FAILOVER => TopicRoute::Failover,
            constants::TOPIC_HEADS => TopicRoute::Heads,
            constants::TOPIC_WORKFLOW_STATE_REQ => TopicRoute::WorkflowStateReq,
            constants::TOPIC_WORKFLOW_STATE_RESP => TopicRoute::WorkflowStateResp,
            constants::TOPIC_CANCEL => TopicRoute::Cancel,
            _ => TopicRoute::Unknown,
        }
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<Topic> for String {
    fn from(t: Topic) -> String {
        t.0
    }
}

impl From<&str> for Topic {
    fn from(s: &str) -> Self {
        // 防御性边界：拒绝超长话题字符串，防止单个畸形 gossip 消息
        // 触发下游订阅者的无限分配。
        //
        // 不使用截断：不同超长话题可能截断成同一前缀，`classify` 会把它们
        // 归入错误路由。拒绝方式映射到 `TOPIC_INVALID` 哨兵，`classify`
        // 返回 `TopicRoute::Unknown`，由路由器记录并丢弃。
        if s.len() > constants::MAX_TOPIC_LEN {
            tracing::warn!(
                len = s.len(),
                max = constants::MAX_TOPIC_LEN,
                "rejecting oversized topic string"
            );
            Self(constants::TOPIC_INVALID.to_string())
        } else {
            Self(s.to_string())
        }
    }
}

/// Gossip 话题路由分类。
///
/// 由 `Topic::classify` 产生。路由器代码匹配此枚举而非做字符串前缀比较，
/// 使分发表显式且可穷举。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TopicRoute {
    /// 工作流状态同步请求（全局话题，目标节点在载荷内）。
    WorkflowStateReq,
    /// 工作流状态同步响应（全局话题，目标节点在载荷内）。
    WorkflowStateResp,
    /// 节点心跳广播话题。
    Heartbeat,
    /// 故障转移/租约声明广播话题。
    Failover,
    /// Heads 交换（工作流进度）话题。
    Heads,
    /// 跨节点任务取消广播话题。
    Cancel,
    /// 未识别话题 — 记录日志后丢弃。
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireEnvelope {
    pub version: u8,
    pub message: WireMessage,
    /// 跨节点 trace 上下文（W3C `traceparent` 字符串）。
    ///
    /// 发送方在 [`encode_envelope`] 时由调用方经
    /// [`scope_inbound_trace`] 设置的入站上下文派生 child trace
    /// （无入站上下文则生成 root），按 W3C Trace Context 格式序列化为
    /// 字符串；接收方在 [`WireEnvelope::decode`] 后解析该字符串，创建
    /// `wire.recv` 子 span，使跨节点消息流在日志与 OTLP span 树中关联。
    ///
    /// 与 MAC 协同：MAC 覆盖本字段，确保 traceparent 不可被中间人篡改
    /// （否则攻击者可注入伪造 trace-id 干扰排查）。
    ///
    /// 协议路径（`encode_envelope`）恒写入 `Some`；`None` 仅见于
    /// 手工构造的信封，接收方据此创建独立 root span。
    #[serde(default)]
    pub traceparent: Option<String>,
    /// Wire message BLAKE3 keyed MAC（节点身份认证 + 共享密钥签名）。
    ///
    /// 由 [`encode_envelope`] 在序列化 message 后计算并填入；
    /// [`WireEnvelope::decode`] 恒定时间校验，签名不匹配则丢弃消息。
    ///
    /// - 集群共享密钥非空（已注册，见 [`register_wire_signing_key`]）：
    ///   所有节点入站 gossip 消息必须携带正确 MAC；伪造者即使持有合法 iroh
    ///   EndpointId（TLS 层认证通过）也无法伪造 wire message，实现端到端
    ///   集群身份认证。
    /// - 集群共享密钥为空：MAC 字段为 `None`，decode 时跳过验证（未配置
    ///   集群签名的开发/单机模式；`require_payload_signing` 或生产 preset
    ///   强制非空密钥的部署不存在此形态）。
    ///
    /// **边界**：MAC 只覆盖 gossip 面。直连协议（`DirectRequest` / `DirectResponse`：
    /// 任务分发、结果投递、Ping 探测）不经 envelope——其对端认证由传输层
    /// （iroh TLS 端点认证 / 自定义 fabric 的 ACL）+ `allowed_peer_ids` 白名单
    /// 保障，无共享密钥 MAC；开放模式（白名单为空）下任意可达对端可投递
    /// 直连帧。
    ///
    /// MAC 覆盖范围：`version` + `message` + `traceparent` 三字段序列化后的字节，
    /// 不包含本字段自身（避免循环）。这样 MAC 与 wire 协议版本耦合，版本不匹配
    /// 时 MAC 也会失败，提供双保险。
    #[serde(default)]
    pub mac: Option<[u8; crate::common::payload::WIRE_MAC_LEN]>,
}

/// 进程级 wire message 签名密钥注册表。
///
/// 由 `RuntimeBuilder::build` 在构造 NetworkManager 前调用
/// [`register_wire_signing_key`]（按 node 注册）写入。注册表为空（默认）=
/// 禁用 wire 签名验证（未配置集群共享密钥的开发模式）；存在密钥 = 入站
/// 消息必须携带有效 MAC。
///
/// ## 同进程多 Runtime 不同密钥的行为
///
/// 调用链说明：`encode_envelope` / `decode` 的全部生产调用点位于
/// `crates/actant-core/src/runtime/workflow/`（failover / gossip /
/// router），密钥无法
/// 作为参数穿透到这些冻结中的调用点，故密钥保留进程级注册表并按 node 隔离：
///
/// - **发送侧**：`wrap` 从消息的来源节点字段（heartbeat/claim/heads 的
///   `node_id`、DAG 更新的 `origin_node`、状态请求的 `requesting_node`）
///   查找该节点的密钥签名——后构建的 Runtime 注册新密钥**不会**影响先构建
///   Runtime 的出站签名；
/// - **接收侧**：`decode` 依次尝试注册表中全部去重后的密钥，任一验证通过
///   即接受。单个 Runtime 自身集群的收发不受其他 Runtime 密钥影响。
///
/// **已知局限**（进程级注册表共享的固有折衷）：
/// - 无来源节点字段的消息（`WorkflowStateResponse`、`CancelBroadcast`）以
///   `primary`（最近一次注册的密钥）签名——同进程存在多个不同密钥 Runtime
///   时，该类消息跨进程投递可能使用错误密钥而被对端拒绝；
/// - 接收侧尝试全部已注册密钥，意味着同进程多个不同"集群"的入站消息彼此
///   可被对端解码（同密钥多 Runtime 场景则与单密钥行为完全一致）。
struct WireSigningKeys {
    /// node → 该节点 Runtime 的集群共享密钥。
    per_node: Vec<(NodeId, std::sync::Arc<Vec<u8>>)>,
    /// 最近一次注册的密钥。用于无来源节点字段的消息
    /// （`WorkflowStateResponse`、`CancelBroadcast`）的出站签名。
    primary: Option<std::sync::Arc<Vec<u8>>>,
    /// `primary` 对应的来源节点（随 [`register_wire_signing_key`] 一并写入）。
    ///
    /// 用于在节点以空密钥重新注册（禁用签名）时精确清除它留下的 primary，
    /// 避免同进程后续无密钥 Runtime 被残留密钥强制要求 MAC。
    primary_node: Option<NodeId>,
}

static WIRE_SIGNING_KEYS: parking_lot::RwLock<WireSigningKeys> =
    parking_lot::RwLock::new(WireSigningKeys {
        per_node: Vec::new(),
        primary: None,
        primary_node: None,
    });

// 当前 task 的入站 trace 上下文。
//
// 由 [`scope_inbound_trace`] / [`scope_inbound_trace_sync`] 在消息处理入口
// 设置。当发送侧编码（encode_envelope）在该 scope 内被调用（消息转发场景），会读取此值并调用
// `TraceContext::child` 生成延续 trace-id 的新 span-id。
//
// 用 task-local 而非 thread-local：tokio 多线程 runtime 的 work stealing
// 会把 await 后的续体迁移线程，thread-local 既可能让续体读不到（child 退化
// root）、也可能在恢复时覆写其他任务的 scope；task-local 随任务绑定，
// 两种失效模式都不存在。scope 可嵌套，退出按 LIFO 恢复进入前的旧值。
tokio::task_local! {
    static INBOUND_TRACE: Option<TraceContext>;
}

/// 在 `fut` 执行期间把入站 trace 上下文挂到当前 task（task-local）。
///
/// `ctx = None` 表示无入站上下文：scope 内的发送侧编码生成 root traceparent。
/// 用于消息处理入口（如 gossip 事件分发）把发送方 traceparent 解析结果
/// 注入本 task，实现"接收 → 处理 → 转发"链路的 trace-id 延续。
pub async fn scope_inbound_trace<F: std::future::Future>(
    ctx: Option<TraceContext>,
    fut: F,
) -> F::Output {
    INBOUND_TRACE.scope(ctx, fut).await
}

/// [`scope_inbound_trace`] 的同步版本，仅供测试在同步代码块内调用 `WireEnvelope::wrap()`。
///
/// 生产分发入口（router）全部是 async future，走
/// [`scope_inbound_trace`]；仓库内不存在同步生产路径，故本函数收口为
/// `cfg(test)`。scope 可嵌套，退出按 LIFO 恢复。
#[cfg(test)]
pub fn scope_inbound_trace_sync<R>(ctx: Option<TraceContext>, f: impl FnOnce() -> R) -> R {
    INBOUND_TRACE.sync_scope(ctx, f)
}

/// 查询某节点是否仍有已注册的 wire 签名密钥。
///
/// 诊断与测试辅助：`Runtime` 生命周期（显式 shutdown / Drop）需要断言
/// “进程级密钥未泄漏”。仅测试构建编译（本 crate 单测或 `test-support`
/// feature，后者由 actant-core 的 dev-dependencies 在测试构建时统一启用）。
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn wire_signing_key_registered(node: &NodeId) -> bool {
    WIRE_SIGNING_KEYS
        .read()
        .per_node
        .iter()
        .any(|(registered, _)| registered == node)
}

/// 注册指定节点的 wire message 签名密钥（`RuntimeBuilder::build` 每次构建调用）。
///
/// 同进程多 Runtime 的密钥隔离语义见 `WireSigningKeys` 文档。重复注册同一
/// node 覆盖前值；传入空 `Vec` 表示该节点禁用签名（移除该节点条目）。
/// `primary` 若来自该节点：还有其它已注册节点时回落到最近注册者，全部注销时
/// 清除——既保证存活 Runtime 的无来源节点消息仍可签名，又使后续禁用签名的
/// Runtime 不必被迫携带 MAC。
pub fn register_wire_signing_key(node: &NodeId, key: Vec<u8>) {
    let mut reg = WIRE_SIGNING_KEYS.write();
    if key.is_empty() {
        reg.per_node.retain(|(n, _)| n != node);
        if reg.primary_node.as_ref() == Some(node) {
            match reg.per_node.last().map(|(n, k)| (n.clone(), k.clone())) {
                Some((next_node, next_key)) => {
                    reg.primary = Some(next_key);
                    reg.primary_node = Some(next_node);
                }
                None => {
                    reg.primary = None;
                    reg.primary_node = None;
                }
            }
        }
        return;
    }
    let key = std::sync::Arc::new(key);
    match reg.per_node.iter_mut().find(|(n, _)| n == node) {
        Some(entry) => entry.1 = key.clone(),
        None => reg.per_node.push((node.clone(), key.clone())),
    }
    reg.primary = Some(key);
    reg.primary_node = Some(node.clone());
}

/// 读取当前生效的签名密钥：优先按消息来源节点查找，退化到 primary。
///
/// 返回 `None` 表示签名禁用（无任何已注册密钥）。
fn signing_key_for(msg: &WireMessage) -> Option<std::sync::Arc<Vec<u8>>> {
    let reg = WIRE_SIGNING_KEYS.read();
    message_origin_node(msg)
        .and_then(|node| {
            reg.per_node
                .iter()
                .find(|(n, _)| n == node)
                .map(|(_, k)| k.clone())
        })
        .or_else(|| reg.primary.clone())
}

/// 从消息中推导来源节点（发送侧据此选择签名密钥）。
///
/// `WorkflowStateResponse` 与 `CancelBroadcast` 不携带来源节点字段，返回 `None`
/// （由调用方退化到 primary 密钥，见 [`WireSigningKeys`] 已知局限）。
fn message_origin_node(msg: &WireMessage) -> Option<&NodeId> {
    match msg {
        WireMessage::NodeHeartbeat(m) => Some(&m.node_id),
        WireMessage::MacOrchestratorClaim(m) => Some(&m.claim.node_id),
        WireMessage::HeadsExchange(m) => Some(&m.node_id),
        WireMessage::WorkflowStateRequest(m) => Some(&m.requesting_node),
        WireMessage::WorkflowStateResponse(_) | WireMessage::CancelBroadcast(_) => None,
    }
}

/// 组装 wire MAC 的覆盖字节：`version + message + traceparent` 的 postcard 编码
/// 按字段声明序拼接，尾随 `mac: None` 的单字节编码（postcard `Option::None` =
/// 变体索引 0）。
///
/// postcard 结构体序列化为各字段编码的**顺序拼接**（无分隔符、无对齐填充），
/// 枚举/Option 各自独立编码后再嵌入父结构，因此该分段拼接与「序列化整个
/// `mac: None` 的 unsigned [`WireEnvelope`]」逐字节一致——MAC 覆盖的字节
/// 即该 unsigned 序列化全文（末字节是 postcard `Option::None` 的单字节
/// 编码，变体索引 0x00）。
const MAC_NONE_BYTE: [u8; 1] = [0x00];

fn mac_input_segments<'a>(
    version_bytes: &'a [u8; 1],
    message_bytes: &'a [u8],
    traceparent_bytes: &'a [u8],
) -> [&'a [u8]; 4] {
    // u8 的 postcard 编码即原字节；Option::None 编码为单字节变体索引 0x00。
    [
        version_bytes as &[u8],
        message_bytes,
        traceparent_bytes,
        MAC_NONE_BYTE.as_slice(),
    ]
}

/// 发送侧 W3C traceparent 派生：当前线程的入站 trace 上下文（由
/// `wire.recv` span 设置）存在则派生 child（延续 trace-id、新 span-id），
/// 使"接收 → 处理 → 转发"链路在 OTLP span 树中保持关联；否则生成 root
/// 上下文（顶层发送方）。
///
/// 局限性：入站上下文随 task 绑定（task-local）。actant scheduler 路径在
/// 原任务上下文内同步入队，未跨 task 调度，因此多跳链路能正确延续；若
/// 未来引入跨 task 异步调度，需在分发入口显式传递 ctx。
fn outbound_traceparent() -> String {
    let parent = INBOUND_TRACE
        .try_with(|c| c.as_ref().map(|p| p.child()))
        .unwrap_or(None);
    let ctx = parent.unwrap_or_else(|| TraceContext::new_root(true));
    ctx.to_header()
}

/// 计算 envelope（`mac: None`）的 wire MAC——[`WireEnvelope::wrap`] 的签名
/// 步骤。仅测试构建编译：生产编码路径 [`encode_envelope`] 对整段缓冲一次
/// 计算，不再走分段组装。序列化失败时返回错误而非降级为未签名：签名集群
/// 的接收端会丢弃无 MAC 消息，发送方必须能感知该失败。
#[cfg(any(test, feature = "test-support"))]
fn compute_wire_mac(
    key: &[u8],
    unsigned: &WireEnvelope,
) -> crate::common::Result<[u8; crate::common::payload::WIRE_MAC_LEN]> {
    let message_bytes = crate::common::encode_postcard(&unsigned.message)?;
    let traceparent_bytes = crate::common::encode_postcard(&unsigned.traceparent)?;
    let version_bytes = [unsigned.version];
    let segments = mac_input_segments(&version_bytes, &message_bytes, &traceparent_bytes);
    crate::common::payload::wire_mac_incremental(key, &segments).ok_or_else(|| {
        crate::common::ActantError::Serialization(
            "wire MAC requested with an empty signing key".to_string(),
        )
    })
}

impl WireEnvelope {
    /// 用当前协议版本封装 [`WireMessage`]，并注入跨节点 trace 上下文与 wire MAC。
    ///
    /// **测试参考实现**：生产编码统一走 [`encode_envelope`]（单次编码、
    /// 字节等价，由 `encode_envelope_matches_wrap_layout` 测试互锁）。
    /// 本方法保留两步语义（先构造 unsigned 信封再按字段分段签名）作为
    /// MAC 覆盖范围的活文档，仅测试构建编译（本 crate 单测或
    /// `test-support` feature）。
    ///
    /// trace 上下文以 W3C `traceparent` 字符串形式注入，派生规则见
    /// [`outbound_traceparent`]：入站 scope 存在则生成 child，否则 root
    /// （与活跃 `tracing::Span` 无关）。
    ///
    /// 注入的 `traceparent` 字符串同时通过 `tracing::Span::current().record()`
    /// 记录到发送方当前 span 的 `wire.traceparent` field，便于在发送方日志
    /// 中通过该字符串检索关联的接收方 span。
    ///
    /// 若已注册签名密钥（按消息来源节点选择，见 [`WireSigningKeys`]），
    /// 计算 MAC 并填入 `mac` 字段。MAC 覆盖 `version` + `message` +
    /// `traceparent` 三字段序列化字节，不含 `mac` 字段自身（见
    /// [`mac_input_segments`]）。
    ///
    /// # Errors
    ///
    /// 配置了签名密钥但无法序列化被签名内容时返回
    /// [`crate::common::ActantError::Serialization`]。不降级为未签名消息：
    /// 接收端在存在密钥时要求 MAC，静默降级只会让消息被丢弃且发送方无感知。
    #[cfg(any(test, feature = "test-support"))]
    pub fn wrap(msg: WireMessage) -> crate::common::Result<Self> {
        let traceparent = outbound_traceparent();
        tracing::Span::current().record("wire.traceparent", &traceparent);

        // 先构造不含 MAC 的 envelope（mac = None），序列化后计算 MAC。
        let unsigned = Self {
            version: constants::WIRE_PROTOCOL_VERSION,
            message: msg,
            traceparent: Some(traceparent),
            mac: None,
        };

        // 计算可选 MAC：仅当按消息来源节点（或 primary 退化）找到已注册密钥时。
        // 流式分段喂 hasher，不再组装与消息等大的覆盖字节 Vec。
        let mac = match signing_key_for(&unsigned.message) {
            Some(key) => Some(compute_wire_mac(&key, &unsigned)?),
            None => None,
        };

        Ok(Self { mac, ..unsigned })
    }

    /// 从原始字节解码并校验协议封装与 wire MAC。
    ///
    /// 这是反序列化 gossip 消息的唯一入口：集中执行协议版本校验与 MAC 验证，
    /// 调用方无需重复样板代码。
    ///
    /// 反序列化失败、协议版本不兼容或 MAC 验证失败时返回 `None`（并记录告警）。
    /// MAC 验证失败时记录 `warn`（验证失败即整条消息被丢弃，无计数指标；
    /// 丢弃趋势经 warn 日志观测）。
    ///
    /// MAC 验证依次尝试注册表中全部去重密钥（同进程多 Runtime 各自集群的
    /// 消息均可验证，见 `WireSigningKeys`）；注册表为空 = 跳过验证
    /// （未配置集群共享密钥的开发模式）。
    ///
    /// 返回的元组包含消息本体与可选的跨节点 trace 上下文字符串（W3C `traceparent`）；
    /// 调用方应使用该字符串创建 `wire.recv` 子 span 以串联跨节点日志与 OTLP span 树。
    pub fn decode(payload: &[u8]) -> Option<(WireMessage, Option<String>)> {
        // 远端 gossip 输入：先校验大小上限，避免恶意嵌套结构 OOM。
        let envelope = match crate::common::decode_postcard::<WireEnvelope>(payload) {
            Ok(env) => env,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    payload_len = payload.len(),
                    "dropping message: failed to deserialize WireEnvelope"
                );
                return None;
            }
        };
        if envelope.version != constants::WIRE_PROTOCOL_VERSION {
            tracing::warn!(
                "dropping message with incompatible protocol version: got {}, expected {}",
                envelope.version,
                constants::WIRE_PROTOCOL_VERSION
            );
            return None;
        }

        // MAC 校验：若注册表中存在密钥，所有入站消息必须携带有效 MAC。
        // 验证方式：分段重组 unsigned 字节（见 [`mac_input_segments`]，借引用编码、
        // 不克隆 message），与发送方计算的覆盖字节逐字节一致后比对 MAC。
        // 接收侧尝试全部已注册密钥（去重）：单个 Runtime 自身集群的收发不受
        // 其他 Runtime 密钥影响（语义见 [`WireSigningKeys`] 文档）。
        let mac_ok: bool = {
            let reg = WIRE_SIGNING_KEYS.read();
            let mut candidates: Vec<std::sync::Arc<Vec<u8>>> = Vec::new();
            for key in reg
                .per_node
                .iter()
                .map(|(_, k)| k)
                .chain(reg.primary.iter())
            {
                if !candidates.iter().any(|k| k.as_slice() == key.as_slice()) {
                    candidates.push(key.clone());
                }
            }
            drop(reg);
            if candidates.is_empty() {
                true // 禁用签名验证
            } else {
                let mac = match &envelope.mac {
                    Some(m) => m,
                    None => {
                        tracing::warn!(
                            "dropping message: wire MAC required (cluster signing key set) but missing"
                        );
                        return None;
                    }
                };
                // 编码与分段拼接只做一次；候选密钥仅重复 MAC 校验。
                let message_bytes = match crate::common::encode_postcard(&envelope.message) {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "dropping message: failed to encode message for MAC verification"
                        );
                        return None;
                    }
                };
                let traceparent_bytes = match crate::common::encode_postcard(&envelope.traceparent)
                {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "dropping message: failed to encode traceparent for MAC verification"
                        );
                        return None;
                    }
                };
                let version_bytes = [envelope.version];
                let segments =
                    mac_input_segments(&version_bytes, &message_bytes, &traceparent_bytes);
                candidates.iter().any(|key| {
                    crate::common::payload::verify_wire_mac_incremental(key, &segments, mac).is_ok()
                })
            }
        };
        if !mac_ok {
            tracing::warn!(
                "dropping message: wire MAC verification failed (possible forgery or cluster key mismatch)"
            );
            return None;
        }

        Some((envelope.message, envelope.traceparent))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireMessage {
    NodeHeartbeat(NodeHeartbeat),
    MacOrchestratorClaim(MacOrchestratorClaim),
    HeadsExchange(HeadsExchange),
    WorkflowStateRequest(WorkflowStateRequest),
    WorkflowStateResponse(WorkflowStateResponse),
    /// 跨节点任务取消广播。与其他 gossip 控制面消息一致走 envelope：签名
    /// 集群下随 MAC 验证，杜绝任意 mesh 成员伪造 `(task_id, workflow_id)`
    /// 取消任意任务（裸 postcard 旁路是与 wire 安全承诺矛盾的缺口）。
    CancelBroadcast(CancelBroadcast),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeat {
    pub node_id: NodeId,
    /// 本节点编排器当前未终态的工作流（心跳时刻快照）。
    ///
    /// 这是"节点失联时它还在驱动哪些工作流"的唯一新鲜来源：租约表虽然也记录
    /// owner，但远端副本不会随 owner 的续租更新，`lease_duration` 之后就地过期
    /// 并被清理——按它反查只能看到最近一次 claim 落在窗口内的那部分工作流。
    pub active_workflows: Vec<WorkflowId>,
    /// 活跃清单代际（本进程内单调递增）。
    ///
    /// 心跳是增量同步：`inventory_version` 与接收方缓存一致时
    /// `active_workflows` 为空（表示未变化）；代际不同时携带该代完整清单
    /// （空清单 = 本节点已无活跃工作流）。发送方每
    /// `FULL_INVENTORY_RESYNC_EVERY` 拍重发一次全量自愈。
    #[serde(default)]
    pub inventory_version: u64,
    /// UNIX 纪元起的墙钟时间戳（毫秒）。用于故障检测（与 failure_timeout_ms 比较）。
    pub timestamp_ms: u64,
    /// 本节点可用任务槽位。
    #[serde(default)]
    pub available_slots: u32,
    /// 本节点最大任务槽位。
    #[serde(default)]
    pub max_slots: u32,
    /// Iroh endpoint ID（公钥），用于直连。
    #[serde(default)]
    pub endpoint_addr: Option<String>,
    /// 节点宿主平台信息。`None` = 节点未上报（调用方未填充）。
    #[serde(default)]
    pub platform: Option<PlatformInfo>,
    /// 用户自定义标签。发送侧校验 [`crate::common::node_labels_within_limit`]，
    /// 超限整体置空。
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// 本节点各命名配额的**剩余**容量（心跳时刻快照）。
    ///
    /// 路由策略据此跳过已满节点；执行节点仍会重新原子扣减，心跳仅用于
    /// 减少无效转发（最终一致）。
    #[serde(default)]
    pub available_quotas: BTreeMap<String, u32>,
    /// 节点记录 MAC（身份与信任）：配置了集群共享密钥时，发送方以
    /// `payload_signing_key` 对本结构（`signature = None` 序列化）计算
    /// BLAKE3 keyed MAC（KDF 域与 payload / wire MAC 隔离，见
    /// `member_record_mac`）。信任模型与数据面一致：持有共享密钥即成员。
    /// `None` = 未签名（`require_signed_records = true` 时拒绝）。
    #[serde(default)]
    pub signature: Option<Vec<u8>>,
    /// 节点拓扑角色。路由策略据此排除不执行任务的 orchestrator 节点。
    /// 未声明角色的节点缺省为 [`crate::common::NodeRole::Both`]（全角色参与）。
    #[serde(default)]
    pub role: crate::common::NodeRole,
    /// 本节点是否正在 draining。路由策略据此跳过该节点的新任务。
    #[serde(default)]
    pub draining: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrchestratorClaim {
    pub node_id: NodeId,
    pub workflow_id: WorkflowId,
    /// UNIX 纪元起的墙钟时间戳（毫秒）。用于租约过期计算。
    pub timestamp_ms: u64,
}

/// 带 MAC 的 orchestrator claim。
///
/// MAC 覆盖 `(node_id, workflow_id, timestamp_ms)`，密钥为集群共享密钥
/// `payload_signing_key`（BLAKE3 keyed MAC，KDF 域与 payload / wire MAC
/// 隔离，见 `member_record_mac`）。验证通过即证明发送者持有成员密钥，
/// 阻止冒用他人身份。空签名 = 未签名，`require_signed_records = true`
/// 时拒绝。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MacOrchestratorClaim {
    pub claim: OrchestratorClaim,
    pub signature: Vec<u8>,
}

/// 跨节点任务取消广播消息。
///
/// 由节点通过 gossip topic ``actant:cancel`` 广播，接收方根据 task_id/workflow_id
/// 定位本地正在执行的任务并触发取消。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelBroadcast {
    pub task_id: TaskId,
    pub workflow_id: WorkflowId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowStateRequest {
    pub workflow_id: WorkflowId,
    pub requesting_node: NodeId,
    /// 目标节点。请求走全局话题广播，非目标节点收到后直接丢弃。
    pub target_node: NodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowStateResponse {
    pub workflow_id: WorkflowId,
    /// 目标节点（请求方）。响应走全局话题广播，非目标节点收到后直接丢弃。
    pub target_node: NodeId,
    pub dag: Option<Vec<u8>>,
    pub execution: Option<Vec<u8>>,
    pub pending: Option<Vec<u8>>,
    /// 任务结果分槽（`HashMap<TaskId, Arc<Vec<u8>>>` 的 postcard 编码）。
    ///
    /// 执行快照的 rkyv 布局不携带结果，接管方必须单独收到它们才能对已完成
    /// 节点给出结果、在终态时聚合出完整返回值。
    #[serde(default)]
    pub results: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowHead {
    pub workflow_id: WorkflowId,
    /// 已成功完成的任务数。
    pub succeeded_count: usize,
    pub total_count: usize,
    /// 任务集指纹（节点 id 排序后的 FNV-1a）：计数相同但任务集不同
    /// （两台宿主部署不同代码且未 bump version）时，仅比计数会结构性
    /// 漏同步——指纹不等即触发全量状态拉取。
    pub task_set_hash: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeadsExchange {
    pub node_id: NodeId,
    pub heads: Vec<WorkflowHead>,
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/common/wire.rs"]
mod tests;

/// 封装并序列化一条 wire 消息：全仓唯一的发送侧编码入口。
///
/// 全仓广播路径（failover 心跳 / gossip heads / cancel 广播）共用的单点，
/// 把「trace 注入 → MAC 计算 → postcard 编码 → 错误映射为
/// [`crate::common::ActantError::Serialization`]」收口在一处，调用方不再各自维护该序列。
///
/// 单次编码：postcard 结构体序列化为各字段编码的顺序拼接（红线测试
/// `mac_input_segments_match_unsigned_envelope_serialization` 锁定该等价），
/// 因此先按字段序拼出 unsigned 缓冲、对整段缓冲算 MAC，再把末字节的
/// `mac: None` 编码（单字节 0x00）替换为 `Some` 编码（0x01 + 32 字节 MAC）
/// ——`message` 全程只编码一次，控制面高频消息（心跳可携带大活跃清单）
/// 不再重复序列化。与测试参考实现 `WireEnvelope::wrap` 的字节等价由
/// `encode_envelope_matches_wrap_layout` 测试互锁。
///
/// # Errors
///
/// 配置签名密钥时 MAC 计算的密钥为空串，或 postcard 编码失败。
pub fn encode_envelope(msg: WireMessage) -> crate::common::Result<Vec<u8>> {
    let traceparent = outbound_traceparent();
    // 与 `wrap` 同口径：把注入的 traceparent 记录到发送方当前 span，
    // 发送方日志可经该字符串检索关联的接收方 span。
    tracing::Span::current().record("wire.traceparent", &traceparent);
    let traceparent_bytes = crate::common::encode_postcard(&Some(traceparent))?;
    let message_bytes = crate::common::encode_postcard(&msg)?;

    // unsigned 缓冲 = version || message || traceparent || mac(None=0x00)。
    let mut buf = Vec::with_capacity(
        1 + message_bytes.len()
            + traceparent_bytes.len()
            + 1
            + crate::common::payload::WIRE_MAC_LEN,
    );
    buf.push(constants::WIRE_PROTOCOL_VERSION);
    buf.extend_from_slice(&message_bytes);
    buf.extend_from_slice(&traceparent_bytes);
    buf.push(0x00);

    if let Some(key) = signing_key_for(&msg) {
        let mac_bytes =
            crate::common::payload::wire_mac_incremental(&key, &[&buf]).ok_or_else(|| {
                crate::common::ActantError::Serialization(
                    "wire MAC requested with an empty signing key".to_string(),
                )
            })?;
        let none_pos = buf.len() - 1;
        debug_assert_eq!(buf[none_pos], 0x00);
        buf[none_pos] = 0x01; // postcard Option::Some 变体索引
        buf.extend_from_slice(&mac_bytes);
    }
    Ok(buf)
}
