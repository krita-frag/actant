//! 任务 payload 编解码与完整性保护。
//!
//! Rust 核心不感知宿主语言的参数语义：本模块只提供不透明字节的基础打包
//! （`pack_group` 由 Python 侧与 Rust orchestrator 共用），payload 序列化后
//! 签名、反序列化前验证。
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
/// 由 Python 侧与 Rust orchestrator 共同用于构建分组 payload。
///
/// 返回 `Err` 当 `results.len()` 或任一 `data.len()` 超过 `u32::MAX`——
/// payload 格式用 u32 LE 编码长度，超过会静默截断，导致 unpack 时读到
/// 错误长度而解码出乱码。返回 `Result` 使此类边界错误显式失败。
pub fn pack_group(results: &[Vec<u8>]) -> crate::common::Result<Vec<u8>> {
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
/// 全程零拷贝（与 [`sign`] 的所有权语义对称，派发热路径的 MB 级载荷
/// 不再翻倍复制）。
///
/// - 非空密钥：要求数据以 `MAC_PREFIX` 开头并验证 MAC；拒绝未签名 payload。
/// - 空密钥：禁用签名验证，直接返回原始数据；若数据以 `MAC_PREFIX` 开头则报错，
///   避免在禁用签名的节点上误处理本应签名的 payload。空密钥意味着**任意来源的
///   payload 都被接受**（cloudpickle 反序列化即任意代码执行）——首次在空密钥
///   下接收载荷时 warn 一次，提醒公网多节点部署显式启用签名。
pub fn verify(key: &[u8], mut data: Vec<u8>) -> crate::common::Result<Vec<u8>> {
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
        // 原缓冲剥离 MAC 头：split_off 返回后半段（payload 正文），
        // 头部留在原缓冲随作用域释放，零拷贝。
        let header_len = MAC_PREFIX.len() + MAC_LEN;
        Ok(data.split_off(header_len))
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
/// 整个 `mac: None` 的 unsigned [`WireEnvelope`] 逐字节一致（字节序不变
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

#[cfg(test)]
#[path = "../../../../tests/rust/unit/common/payload.rs"]
mod tests;
