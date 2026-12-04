//! 任务 payload 编解码与完整性保护。
//!
//! Rust 核心不感知宿主语言的参数语义：本模块只提供不透明字节的基础打包
//! （`pack_group` 供 Rust orchestrator 在终态结算时聚合任务结果），payload
//! 序列化后签名、反序列化前验证。
//!
//! 载荷布局、tag 边界与完整性策略见 `docs/architecture/framework-contract.md`。

use serde::{Deserialize, Serialize};

/// 位置参数调用标签（仅用于 `unpack_payload` 内部校验）。
const TAG_SINGLE: u8 = 0x00;
/// 组结果调用标签（仅用于 `unpack_payload` 内部校验）。
const TAG_GROUP: u8 = 0x01;
/// 位置+关键字参数调用标签（仅用于 `unpack_payload` 内部校验）。
const TAG_SINGLE_KW: u8 = 0x02;

/// 将多个结果打包为 `[TAG_GROUP, count(u32 LE), len1(u32 LE), data1, ...]`。
///
/// 由 Rust orchestrator 在终态结算时聚合已完成任务的结果；参数取
/// `AsRef<[u8]>` 以同时接受 `Vec<u8>` 与借用切片，避免调用方为大结果集
/// 先克隆一份再打包。
///
/// 返回 `Err` 当 `results.len()` 或任一 `data.len()` 超过 `u32::MAX`——
/// payload 格式用 u32 LE 编码长度，超过会静默截断，导致 unpack 时读到
/// 错误长度而解码出乱码。返回 `Result` 使此类边界错误显式失败。
pub fn pack_group<S: AsRef<[u8]>>(results: &[S]) -> crate::common::Result<Vec<u8>> {
    let count = u32::try_from(results.len()).map_err(|_| {
        crate::common::ActantError::Serialization(format!(
            "pack_group: results count {} exceeds u32::MAX",
            results.len()
        ))
    })?;
    let mut buf = Vec::with_capacity(1 + 4 + results.len() * 8);
    buf.push(TAG_GROUP);
    buf.extend_from_slice(&count.to_le_bytes());
    for data in results {
        let data = data.as_ref();
        let len = u32::try_from(data.len()).map_err(|_| {
            crate::common::ActantError::Serialization(format!(
                "pack_group: item len {} exceeds u32::MAX",
                data.len()
            ))
        })?;
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(data);
    }
    Ok(buf)
}

/// 带上游输入的派发帧正文版本字节。
///
/// 载荷首字节由宿主编码定（v2 envelope 是 `0x02`），本前缀只在**有输入**时
/// 出现：`[0x03][count(u32 LE)][len(u32 LE) + data]...` 后接原载荷。worker
/// 见到 `0x03` 先剥前缀，再按原版本解析——没有输入的任务字节不变。
pub const INPUTS_FRAME_VERSION: u8 = 0x03;

/// 把上游结果字节前置到载荷，形成 `[0x03][n][len,data]...` + 原载荷。
///
/// 内核只搬运字节：它不知道上游结果是"数字"还是"文件"，也不知道宿主在载荷
/// 里把哪个位置留成了占位。顺序即编号，与 [`crate::common::DagNode::inputs`]
/// 一一对应。
///
/// 长度检查在打包时做：结果字节进帧后要过解码层的
/// [`crate::common::MAX_DECODE_SIZE`] 上限，超限在派发期报错，而不是让远端
/// 在解码处静默丢弃。
pub fn wrap_inputs(payload: Vec<u8>, inputs: &[Vec<u8>]) -> crate::common::Result<Vec<u8>> {
    if inputs.is_empty() {
        return Ok(payload);
    }
    let count = u32::try_from(inputs.len()).map_err(|_| {
        crate::common::ActantError::Serialization(format!(
            "wrap_inputs: input count {} exceeds u32::MAX",
            inputs.len()
        ))
    })?;
    let total = 1 + 4 + payload.len() + inputs.iter().map(|i| 4 + i.len()).sum::<usize>();
    if total > crate::common::MAX_DECODE_SIZE {
        return Err(crate::common::ActantError::Config(format!(
            "task payload with {} upstream result(s) is {total} bytes, exceeding the \
             {} byte decode limit; pass a `Ref`/`ValueStore` handle instead of inlining \
             large results",
            inputs.len(),
            crate::common::MAX_DECODE_SIZE
        )));
    }
    let mut buf = Vec::with_capacity(total);
    buf.push(INPUTS_FRAME_VERSION);
    buf.extend_from_slice(&count.to_le_bytes());
    for data in inputs {
        let len = u32::try_from(data.len()).map_err(|_| {
            crate::common::ActantError::Serialization(format!(
                "wrap_inputs: input len {} exceeds u32::MAX",
                data.len()
            ))
        })?;
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(data);
    }
    buf.extend_from_slice(&payload);
    debug_assert_eq!(buf.len(), total);
    Ok(buf)
}

/// 解包由 `pack_group`（含单值/关键字位置标签）打包的负载。
///
/// 生产路径：Rust orchestrator 查询结果的回包解包（`orchestrator/queries`）。
/// Python 侧有自己的解包逻辑，不经本函数。
pub fn unpack_payload(data: &[u8]) -> crate::common::Result<Vec<Vec<u8>>> {
    if data.is_empty() {
        return Err(crate::common::ActantError::Serialization(
            "empty payload".to_string(),
        ));
    }
    match data[0] {
        TAG_SINGLE | TAG_SINGLE_KW => Ok(vec![data[1..].to_vec()]),
        TAG_GROUP => {
            if data.len() < 5 {
                return Err(crate::common::ActantError::Serialization(
                    "group payload too short".to_string(),
                ));
            }
            let count = u32::from_le_bytes([data[1], data[2], data[3], data[4]]) as usize;
            // 每个结果至少占 4 字节长度字段；先按剩余字节校验 count，
            // 避免 5 字节载荷声明 u32::MAX 个结果时触发数 GB 预分配。
            let max_possible = data.len().saturating_sub(5) / 4;
            if count > max_possible {
                return Err(crate::common::ActantError::Serialization(format!(
                    "group payload count {count} exceeds available bytes ({max_possible} items max)"
                )));
            }
            let mut results = Vec::with_capacity(count);
            let mut offset = 5;
            for _ in 0..count {
                if offset + 4 > data.len() {
                    return Err(crate::common::ActantError::Serialization(
                        "group payload truncated".to_string(),
                    ));
                }
                let len = u32::from_le_bytes([
                    data[offset],
                    data[offset + 1],
                    data[offset + 2],
                    data[offset + 3],
                ]) as usize;
                offset += 4;
                if offset + len > data.len() {
                    return Err(crate::common::ActantError::Serialization(
                        "group payload truncated".to_string(),
                    ));
                }
                results.push(data[offset..offset + len].to_vec());
                offset += len;
            }
            Ok(results)
        }
        _ => Err(crate::common::ActantError::Serialization(format!(
            "unknown payload tag: 0x{:02x}",
            data[0]
        ))),
    }
}

/// 值引用（Ref）wire 类型：指向某节点 blob 存储中的内容寻址数据。
///
/// 作为"值引用"出现在 DAG 边载荷/任务参数中时的编码形态。
/// 完整性由两层保证：内容侧 blake3/bao 逐块校验（`runtime::blobs`），传输侧
/// wire MAC；本类型自身只携带 `hash + node` 两个事实，不引入额外签名。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    /// 内容寻址 blake3 哈希（32 字节）。
    pub hash: crate::common::model::BlobHash,
    /// 持有该 blob 的来源节点（endpoint 地址字符串，同直连协议的 peer 寻址）。
    pub node: crate::common::model::NodeId,
}

/// 将 [`BlobRef`] 编码为 wire 字节（postcard）。
///
/// # Errors
///
/// 序列化失败时返回 [`crate::common::ActantError::Serialization`]。
pub fn encode_blob_ref(r: &BlobRef) -> crate::common::Result<Vec<u8>> {
    crate::common::encode_postcard(r)
}

/// 从 wire 字节解码 [`BlobRef`]。
///
/// 解码仅校验结构完整性（长度/字段边界）；hash 与实际内容的匹配由消费方
/// 在取回数据后经 blake3 校验——引用字节本身被篡改会表现为解码失败或
/// hash/node 与预期不符，调用方应比对预期值。
///
/// # Errors
///
/// 长度超限、字节被截断或字段解码失败时返回错误，不吞。
pub fn decode_blob_ref(bytes: &[u8]) -> crate::common::Result<BlobRef> {
    crate::common::decode_postcard(bytes)
}

/// 结果帧的「值引用」标记：`[0x02][BlobRef wire]` 表示真实值在 blob 存储里。
///
/// 与成功帧 `0x01` / 失败帧 `0x00` 同属一个标志字节空间（见
/// `actant/_internal/tasks/frame.py` 的 `RESULT_FLAG_*`）。结果帧**总是**
/// 以标志字节开头，因此 `0x02` 不会与内联结果冲突。
pub const RESULT_REF_TAG: u8 = 0x02;

/// 把 [`BlobRef`] 包装为结果引用帧。
///
/// # Errors
///
/// 引用序列化失败时返回 [`crate::common::ActantError::Serialization`]。
pub fn encode_result_ref(r: &BlobRef) -> crate::common::Result<Vec<u8>> {
    let body = encode_blob_ref(r)?;
    let mut frame = Vec::with_capacity(1 + body.len());
    frame.push(RESULT_REF_TAG);
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// 判定结果帧是否为引用帧；是则返回其 [`BlobRef`]，内联结果返回 `None`。
///
/// 供 Rust 嵌入方在读取 `tasks[*].result` 时区分「值就在这里」与「值在别处」：
/// 超过 `RESULT_REF_THRESHOLD` 的结果会被结算路径换成引用帧，直接当作 pickle
/// 解析必然失败。
///
/// # Errors
///
/// 引用帧正文截断或字段解码失败时返回错误；空帧无法区分「内联」与「引用」，
/// 同样视为协议错误显式失败，不静默当作内联结果。
pub fn decode_result_ref(frame: &[u8]) -> crate::common::Result<Option<BlobRef>> {
    let Some((tag, rest)) = frame.split_first() else {
        return Err(crate::common::ActantError::Serialization(
            "empty result frame".into(),
        ));
    };
    if *tag == RESULT_REF_TAG {
        decode_blob_ref(rest).map(Some)
    } else {
        // 非引用标志 = 内联帧：判定权交给调用方的值解码路径。
        Ok(None)
    }
}

/// MAC 标签长度（BLAKE3 输出 256 位 = 32 字节）。
pub const MAC_LEN: usize = 32;

/// MAC 前缀，用于区分签名 payload。
pub const MAC_PREFIX: &[u8] = b"ACT1";

/// 从用户提供的密钥材料派生 32 字节 BLAKE3 key。
///
/// `blake3::derive_key`（keyed KDF，context 进入 hash）而非裸 `hash`：
/// ① context 域分隔 payload MAC 与 wire MAC 两用途，杜绝跨协议密钥混用；
/// ② 对低熵用户密钥提供标准的密钥拉伸路径。注意这不替代高熵密钥要求——
/// 弱口令仍可被离线枚举，`payload_signing_key` 应为随机生成值。
fn derive_key(context: &str, key: &[u8]) -> [u8; 32] {
    blake3::derive_key(context, key)
}

/// payload MAC 的派生域。
const KDF_CONTEXT_PAYLOAD: &str = "actant payload MAC v1";
/// wire envelope MAC 的派生域。
const KDF_CONTEXT_WIRE: &str = "actant wire MAC v1";

/// 使用共享密钥对 payload 签名。
///
/// 返回格式: `[MAC_PREFIX(4) | mac(32) | payload]`。
///
/// - 非空密钥：生成 BLAKE3 keyed MAC 并前置到 payload。
/// - 空密钥：原样返回入参所有权，表示禁用签名验证（仅用于开发/测试）——
///   零拷贝，MB 级载荷的提交热路径不再多一次全量复制。
///
/// 按值消费 payload：非空密钥路径反正要重组缓冲，空密钥路径直接 move，
/// 两种形态都不引入额外拷贝。不返回 `Result`：签名全程为内存操作
/// （BLAKE3 keyed MAC + 缓冲拼接），无可失败环节。
pub fn sign(key: &[u8], payload: Vec<u8>) -> Vec<u8> {
    if key.is_empty() {
        return payload;
    }
    let derived = derive_key(KDF_CONTEXT_PAYLOAD, key);
    let mac = blake3::keyed_hash(&derived, &payload);
    let mut signed = Vec::with_capacity(MAC_PREFIX.len() + MAC_LEN + payload.len());
    signed.extend_from_slice(MAC_PREFIX);
    signed.extend_from_slice(mac.as_bytes());
    signed.extend_from_slice(&payload);
    signed
}

/// 验证并提取 payload。签名不匹配时返回 `Err`。
///
/// 按值消费 `data`：验证成功后原缓冲上剥离 MAC 头返回 payload 正文，
/// 全程零拷贝（与 [`sign`] 的所有权语义对称）。调用方只有借用时用
/// [`verify_borrowed`]，无需先 clone。
///
/// - 非空密钥：要求数据以 `MAC_PREFIX` 开头并验证 MAC；拒绝未签名 payload。
/// - 空密钥：禁用签名验证，直接返回原始数据；若数据以 `MAC_PREFIX` 开头则报错，
///   避免在禁用签名的节点上误处理本应签名的 payload。空密钥意味着**任意来源的
///   payload 都被接受**（cloudpickle 反序列化即任意代码执行）——首次在空密钥
///   下接收载荷时 warn 一次，提醒公网多节点部署显式启用签名。
pub fn verify(key: &[u8], mut data: Vec<u8>) -> crate::common::Result<Vec<u8>> {
    let payload = verify_borrowed(key, &data)?;
    // 原缓冲剥离 MAC 头：split_off 返回后半段（payload 正文），
    // 头部留在原缓冲随作用域释放，零拷贝。
    let header_len = data.len() - payload.len();
    Ok(data.split_off(header_len))
}

/// [`verify`] 的借用形态：校验并返回剥离 MAC 头后的 payload 正文子切片。
///
/// 校验内核与 [`verify`] 共用。调用方已持有载荷字节（如派发路径的
/// `&TaskDefinition.payload`）时用它，省去为按值接口先 clone 一整份；
/// 帧写入直接消费返回的子切片。需要所有权时再显式 `.to_vec()`。
///
/// 错误语义与 [`verify`] 一致：签名禁用时未签名载荷原样返回，出现 MAC
/// 头反而报错；签名启用时要求 `MAC_PREFIX + MAC` 头且恒定时间比较通过。
pub fn verify_borrowed<'a>(key: &[u8], data: &'a [u8]) -> crate::common::Result<&'a [u8]> {
    // 签名禁用的提醒只发一次：重复 warn 在热路径刷屏；完全静默会让用户按
    // "默认安全"的预期部署公网集群而无人提醒。
    static UNSIGNED_PAYLOAD_WARN: std::sync::Once = std::sync::Once::new();
    if key.is_empty() {
        if data.len() >= MAC_PREFIX.len() && &data[..MAC_PREFIX.len()] == MAC_PREFIX {
            return Err(crate::common::ActantError::Unauthorized(
                "signing disabled but payload appears signed".into(),
            ));
        }
        UNSIGNED_PAYLOAD_WARN.call_once_force(|_| {
            tracing::warn!(
                "payload signing is DISABLED (empty key); accepting unsigned payloads \
                 from any peer. Enable payload_signing_key for multi-node deployments — \
                 cloudpickle deserialization is arbitrary code execution."
            );
        });
        return Ok(data);
    }
    if data.len() < MAC_PREFIX.len() + MAC_LEN {
        return Err(crate::common::ActantError::Unauthorized(
            "payload too short: missing MAC header".into(),
        ));
    }

    if &data[..MAC_PREFIX.len()] != MAC_PREFIX {
        return Err(crate::common::ActantError::Unauthorized(
            "payload missing MAC prefix (unsigned payload rejected)".into(),
        ));
    }

    let mac_bytes = &data[MAC_PREFIX.len()..MAC_PREFIX.len() + MAC_LEN];
    let payload = &data[MAC_PREFIX.len() + MAC_LEN..];

    let derived = derive_key(KDF_CONTEXT_PAYLOAD, key);
    let expected = blake3::keyed_hash(&derived, payload);

    // 恒定时间比较，避免时序侧信道泄露 MAC 字节前缀。
    // `ct_eq` 要求双方长度相等；mac_bytes 与 expected.as_bytes() 均为 MAC_LEN=32 字节。
    use subtle::ConstantTimeEq;
    if mac_bytes.ct_eq(expected.as_bytes()).into() {
        Ok(payload)
    } else {
        Err(crate::common::ActantError::Unauthorized(
            "payload MAC verification failed: signature mismatch".into(),
        ))
    }
}

/// Wire message MAC 长度（与 payload MAC 一致，BLAKE3 输出 256 位 = 32 字节）。
pub const WIRE_MAC_LEN: usize = 32;

/// 使用共享密钥为 wire message 字节计算 BLAKE3 keyed MAC。
///
/// 流式计算 wire MAC：逐段 update，避免先组装与消息等大的
/// 覆盖字节 `Vec`（一次额外全量 memcpy）。段序固定为
/// `version 字节 | message | traceparent | mac=None 字节`——该序列与序列化
/// 整个 `mac: None` 的 unsigned [`crate::common::WireEnvelope`] 逐字节一致（字节序不变
/// 红线），验证方据同一分段约定重组出相同 MAC。
///
/// `segments` 按顺序喂给 keyed hasher。空密钥返回 `None`。
pub fn wire_mac_incremental(key: &[u8], segments: &[&[u8]]) -> Option<[u8; WIRE_MAC_LEN]> {
    if key.is_empty() {
        return None;
    }
    let derived = derive_key(KDF_CONTEXT_WIRE, key);
    let mut hasher = blake3::Hasher::new_keyed(&derived);
    for seg in segments {
        hasher.update(seg);
    }
    let mut out = [0u8; WIRE_MAC_LEN];
    out.copy_from_slice(hasher.finalize().as_bytes());
    Some(out)
}

/// 恒定时间校验分段形态的 wire message MAC：按顺序喂给同一个 keyed hasher。
///
/// 空密钥返回 `Ok(())`——对应注册表为空的开发/单机模式，此时出站侧本就不
/// 产生 MAC，调用方不应在配置了密钥的部署中使用空密钥走到此分支。
/// MAC 不匹配返回 `Err`，调用方应丢弃该消息；段序必须与
/// [`wire_mac_incremental`] 完全一致。
pub fn verify_wire_mac_incremental(
    key: &[u8],
    segments: &[&[u8]],
    mac_bytes: &[u8],
) -> Result<(), String> {
    if key.is_empty() {
        return Ok(());
    }
    let expected = wire_mac_incremental(key, segments)
        .ok_or_else(|| "verify with non-empty key failed".to_string())?;
    if mac_bytes.len() != WIRE_MAC_LEN {
        return Err(format!(
            "wire MAC length mismatch: expected {}, got {}",
            WIRE_MAC_LEN,
            mac_bytes.len()
        ));
    }
    use subtle::ConstantTimeEq;
    if mac_bytes.ct_eq(&expected).into() {
        Ok(())
    } else {
        Err("wire MAC verification failed: signature mismatch".into())
    }
}

/// 成员记录 MAC 的派生域（与 payload / wire MAC 域隔离，互不通用）。
///
/// 成员记录 = 心跳与 orchestrator claim 这类控制面信任记录。与 wire 层共用
/// 集群共享密钥（`payload_signing_key`），信任模型一致：持有密钥即成员；
/// KDF 域隔离保证一条记录的 MAC 不能挪到另一类记录上重放。
const KDF_CONTEXT_MEMBER: &str = "actant member record MAC v1";

/// 计算成员记录（心跳 / orchestrator claim）的 MAC。
///
/// 空密钥返回 `None`——调用方不应在 `require_signed_records` 下走到这里
/// （builder 在启动期拒绝「要求签名但无密钥」的配置）。
pub fn member_record_mac(key: &[u8], payload: &[u8]) -> Option<[u8; MAC_LEN]> {
    if key.is_empty() {
        return None;
    }
    let derived = derive_key(KDF_CONTEXT_MEMBER, key);
    Some(*blake3::keyed_hash(&derived, payload).as_bytes())
}

/// 恒定时间校验成员记录 MAC。
///
/// 密钥为空、长度不符或比较失败一律 `false`，调用方按「记录不可信」丢弃。
pub fn verify_member_record_mac(key: &[u8], payload: &[u8], mac: &[u8]) -> bool {
    let Some(expected) = member_record_mac(key, payload) else {
        return false;
    };
    use subtle::ConstantTimeEq;
    mac.ct_eq(expected.as_slice()).into()
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/common/payload.rs"]
mod tests;
