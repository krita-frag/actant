//! 内容寻址 blob 原语：store / fetch / hash 三个能力的薄封装。
//!
//! 底座为 iroh-blobs（bao/blake3 逐块校验流式传输），本模块对其类型完全
//! 封装——公共 API 只暴露 [`BlobHash`]（common 层 newtype）、[`BlobStore`]
//! 与 [`BlobFetch`]，替换底层实现不波及调用方。接入点：[`crate::runtime::
//! network::NetworkManager`] 在与 gossip / 直连协议同一个 `Router` 上
//! `.accept(iroh_blobs::ALPN, ...)`——iroh 的 protocol handler 模型允许单一
//! Endpoint 并发挂载多协议（单测 `blob_roundtrip_with_direct_protocol_coexistence`
//! 锁定该行为）。
//!
//! blob 传输走独立 ALPN 连接，不占用 `DirectRequest` 帧通道，因此不受
//! `max_message_size` 帧上限约束——这是"100MB 值仅一次序列化"的
//! 传输前提。
//!
//! ## 取消语义
//!
//! 仅 drop 连接句柄时 QUIC 连接会存活到 idle timeout；[`BlobFetch`] 在
//! `Drop` 与显式 [`close`](BlobFetch::close) 中都直接调用 `Connection::close`
//! （同步），取消清理从 30s 级缩短到即时。
//!
//! ## 流式与内存
//!
//! 拉取经 `iroh_blobs::get::fsm` 状态机逐 blake3 leaf（≤16KiB chunk group）
//! 产出已校验数据，峰值缓冲为通道缓冲容量 × 单 leaf，结构上不整块缓冲；
//! 读取侧拉式背压（消费慢 → fsm 停读 → QUIC 流控限住 provider）。

use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use iroh::endpoint::VarInt;
use iroh::{Endpoint, EndpointAddr};
use iroh_blobs::get::fsm::{self, RequestCounters};
use iroh_blobs::protocol::GetRequest;
use tokio::sync::mpsc;

use crate::common::model::BlobHash;
use crate::common::{ActantError, Result};

/// 流式拉取的数据块通道容量（chunk 数）。消费慢时发送端 await 背压，
/// 峰值缓冲上界 = 此容量 × 单 leaf（≤16KiB）。
const FETCH_CHANNEL_CAPACITY: usize = 64;

/// 本地 blob 存储 facade：内容寻址存取 + iroh Router 接入。
///
/// 存储后端选型：**FsStore 落盘**（`data_dir/blobs/`）
/// 而非内存 store——Ref 是可能跨重启消费的持久值引用，与 orchestrator/
/// actor 存储随 `data_dir` 持久化的既有语义一致。FsStore 默认 `gc: None`
/// （blob 永不回收），写入侧建立持久 tag 双重保护；后续需要 GC 策略时在
/// 此处加配置，不影响调用方。
#[derive(Debug, Clone)]
pub struct BlobStore {
    store: iroh_blobs::api::Store,
}

impl BlobStore {
    /// 打开（或初始化）落盘 blob 存储。
    ///
    /// # Errors
    ///
    /// 目录无法创建或存储初始化失败时返回 [`ActantError::Storage`]。
    pub async fn open(dir: &Path) -> Result<Self> {
        let store = iroh_blobs::store::fs::FsStore::load(dir)
            .await
            .map_err(|e| {
                ActantError::Storage(format!(
                    "failed to open blob store at {}: {e}",
                    dir.display()
                ))
            })?;
        tracing::debug!(dir = %dir.display(), "blob store opened");
        Ok(Self {
            store: store.into(),
        })
    }

    /// 将数据写入本地 blob 存储，返回内容寻址 hash（blake3 32 字节）。
    ///
    /// # Errors
    ///
    /// 存储写入失败时返回 [`ActantError::Storage`]。
    pub async fn store(&self, data: Vec<u8>) -> Result<BlobHash> {
        // await 产出 TagInfo：持久 tag 保护内容（叠加 FsStore 默认不回收）。
        let tag = self
            .store
            .blobs()
            .add_slice(data)
            .await
            .map_err(|e| ActantError::Storage(format!("failed to store blob: {e}")))?;
        Ok(BlobHash::from_bytes(tag.hash.into()))
    }

    /// 读取本地已有的 blob（小数据便捷路径；大数据应直接消费文件/流）。
    ///
    /// # Errors
    ///
    /// 本地不存在该 hash 或读取失败时返回错误（不吞）。
    pub async fn get_bytes(&self, hash: &BlobHash) -> Result<Vec<u8>> {
        let hash = iroh_blobs::Hash::from(*hash.as_bytes());
        self.store
            .blobs()
            .get_bytes(hash)
            .await
            .map(|b| b.to_vec())
            .map_err(|e| ActantError::Storage(format!("failed to read blob {hash}: {e}")))
    }

    /// 本地是否已存在该 blob（不含远端探测）。
    ///
    /// 调用方用它区分「本地未命中（预期路径，降级远端拉取）」与「本地读
    /// 失败（故障可见）」，避免对错误文案做子串匹配。
    pub async fn has(&self, hash: &BlobHash) -> Result<bool> {
        let hash = iroh_blobs::Hash::from(*hash.as_bytes());
        self.store
            .blobs()
            .has(hash)
            .await
            .map_err(|e| ActantError::Storage(format!("failed to query blob {hash}: {e}")))
    }

    /// iroh Router accept 所需的协议 handler（仅仓内装配，不进公共 API）。
    pub(crate) fn protocol_handler(&self) -> iroh_blobs::BlobsProtocol {
        iroh_blobs::BlobsProtocol::new(&self.store, None)
    }
}

/// 分块数据源：任何传输都能提供的「逐块读」能力。
///
/// 存在的理由与 [`crate::runtime::network::DirectResponseChannel::from_sink`]
/// 同型：`BlobFetch` 若只能由 iroh 构造，`Transport::blob_fetch` 就成了
/// 「能编译、不能实现」的假缝——crate 外的 fabric 永远返回不了拉取句柄，
/// 大结果只能关闭 blob 腿走内联，受 4 MiB 解码上限约束。实现方只需按块
/// 交付已校验数据；块大小、来源（QUIC / 内存 / 对象存储）都自定。
///
/// 契约：
/// - 返回 `Ok(None)` 表示流已结束；结束后再次调用仍返回 `Ok(None)`。
/// - 返回 `Err` 后必须置为结束态（后续调用返回 `Ok(None)`），避免调用方
///   在错误上死循环。
/// - 数据损坏必须表现为 `Err`，不得静默交付未校验块。
#[async_trait::async_trait]
pub trait BlobStream: Send + Sync + 'static {
    /// 下一块数据；`Ok(None)` 表示结束。
    ///
    /// # Errors
    ///
    /// 传输失败、校验失败或停滞超时时返回错误。
    async fn next_chunk(&mut self) -> Result<Option<Bytes>>;

    /// provider 宣告的内容总字节数；未知（或不适用的后端）返回 0。
    fn total_size(&self) -> u64 {
        0
    }

    /// 显式取消并释放底层资源（默认 no-op）。
    fn close(&mut self) {}
}

/// 流式拉取句柄：逐块产出已校验数据。
///
/// [`Drop`] 与 [`close`](Self::close) 均显式取消底层拉取（取消语义见模块
/// 文档）。传输中途数据损坏表现为 `Err` 块（hash mismatch），不会静默产出
/// 未校验数据。
///
/// 构造：iroh 传输用 [`BlobFetch::start`]；其他 fabric 用
/// [`BlobFetch::from_stream`] 交出自己的 [`BlobStream`]。
///
/// ## 停滞防护
///
/// [`next_chunk`](Self::next_chunk) 的单次等待受实现自身的停滞上界约束
/// （iroh 实现取 `start` 的 `idle_timeout`）：provider 在 size 头之后停滞
/// 不发也不 FIN 时，调用方拿到 `Err(Timeout)` 而不是依赖 QUIC idle timeout
/// 兜底（时长不可配置且远大于请求超时，恢复流程的取值路径会被拖住）。
pub struct BlobFetch {
    inner: Option<Box<dyn BlobStream>>,
    /// provider 在 size 头里宣告的内容总字节数；供调用方预分配缓冲，
    /// 避免 `Vec` 逐块增长到峰值 2× blob 大小。未知时为 0。
    total_size: u64,
}

impl std::fmt::Debug for BlobFetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobFetch")
            .field("total_size", &self.total_size)
            .field("finished", &self.inner.is_none())
            .finish()
    }
}

/// iroh 的 blob 拉取流：把 fsm 驱动任务的通道包装成 [`BlobStream`]。
struct IrohBlobStream {
    rx: mpsc::Receiver<Result<Bytes>>,
    conn: Option<iroh::endpoint::Connection>,
    idle_timeout: Duration,
    total_size: u64,
    /// 已交付 `Err` 或 EOF：后续调用必须返回 `Ok(None)`。
    finished: bool,
}

#[async_trait::async_trait]
impl BlobStream for IrohBlobStream {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        if self.finished {
            return Ok(None);
        }
        match tokio::time::timeout(self.idle_timeout, self.rx.recv()).await {
            // 正常交付（数据块或错误块）。
            Ok(Some(Ok(bytes))) => Ok(Some(bytes)),
            Ok(Some(Err(e))) => {
                self.finished = true;
                self.close();
                Err(e)
            }
            Ok(None) => {
                self.finished = true;
                Ok(None)
            }
            // provider 停滞：发不出 Err 块，就在等待边界显式失败并关连接。
            Err(_elapsed) => {
                self.finished = true;
                self.close();
                Err(ActantError::Timeout(format!(
                    "blob fetch stalled: no chunk within {:?}",
                    self.idle_timeout
                )))
            }
        }
    }

    fn total_size(&self) -> u64 {
        self.total_size
    }

    fn close(&mut self) {
        if let Some(conn) = self.conn.take() {
            conn.close(VarInt::from_u32(0), b"actant blob fetch cancelled");
        }
    }
}

impl BlobFetch {
    /// 连接 provider 并发送请求；读到响应 size 头（拉取已就绪）后返回句柄。
    ///
    /// `idle_timeout` 是 `next_chunk` 单次等待的上限：provider 停滞该时长
    /// 即产出 `Err(Timeout)` 块，不再依赖 QUIC idle timeout 兜底。
    ///
    /// hash 在 provider 上不存在时在**本调用**返回
    /// [`ActantError::NotFound`]；节点不可达返回 [`ActantError::Network`]。
    ///
    /// # Errors
    ///
    /// 连接失败、协议握手失败或 hash 不存在时返回错误。
    pub async fn start(
        endpoint: &Endpoint,
        addr: EndpointAddr,
        hash: BlobHash,
        idle_timeout: Duration,
    ) -> Result<Self> {
        // 连接阶段有界：connect future 自身可被安全取消（QUIC 握手未建立
        // 则无连接残留），drop 即清理。
        let conn = tokio::time::timeout(idle_timeout, endpoint.connect(addr, iroh_blobs::ALPN))
            .await
            .map_err(|_| {
                ActantError::Timeout(format!(
                    "blob fetch connect timed out after {idle_timeout:?}"
                ))
            })?
            .map_err(|e| ActantError::Network(format!("blob fetch connect failed: {e}")))?;

        // fsm 握手阶段整体有界，且超时路径显式关连接：quinn/iroh 的
        // Connection Drop 不发送关闭帧，若把整个 future（连同 conn）一起
        // drop，连接会滞留到 QUIC idle timeout（30s 级）。timeout 因此
        // 放在 start 内部闭环，conn 留在作用域内，与下方各 Err 分支的
        // 显式 close 纪律一致。
        let handshake = async {
            // 驱动 fsm 至内容态：NotFound（provider 无此 hash）在此显式暴露。
            let connected = fsm::start(
                conn.clone(),
                GetRequest::blob(iroh_blobs::Hash::from(*hash.as_bytes())),
                RequestCounters::default(),
            )
            .next()
            .await
            .map_err(|e| ActantError::Network(format!("blob fetch handshake failed: {e}")))?;
            let header = match connected
                .next()
                .await
                .map_err(|e| ActantError::Network(format!("blob fetch request failed: {e}")))?
            {
                fsm::ConnectedNext::StartRoot(root) => root.next(),
                fsm::ConnectedNext::StartChild(_) | fsm::ConnectedNext::Closing(_) => {
                    // Err 分支没有句柄持有 conn，必须显式关闭：quinn/iroh 的
                    // Connection Drop 不发送关闭帧，连接会滞留到 idle timeout。
                    conn.close(0u32.into(), b"unexpected blob response state");
                    return Err(ActantError::Network(
                        "unexpected blob response state for single-blob request".into(),
                    ));
                }
            };
            let (content, size) = header.next().await.map_err(|e| {
                // 同上：Err 分支显式关闭连接，避免滞留窗口。
                conn.close(0u32.into(), b"blob fetch header failed");
                match e {
                    // 干净 EOF：iroh 语义上的 not found。
                    fsm::AtBlobHeaderNextError::NotFound { .. } => not_found_error(&hash),
                    // FsStore 上缺失 blob 的实际表现：provider 在发出 size 头之前以
                    // ERR_INTERNAL reset 掉发送流（iroh-blobs provider 对导出失败的
                    // 统一处理），客户端只看到连接重置。header 阶段（尚未收到任何
                    // 数据）的重置即视为"该 provider 无法提供此 blob"。
                    fsm::AtBlobHeaderNextError::Read { source, .. }
                        if source.to_string().contains("stream reset") =>
                    {
                        not_found_error(&hash)
                    }
                    other => ActantError::Network(format!("blob fetch header failed: {other}")),
                }
            })?;
            Ok((content, size))
        };
        let (content, _size) = match tokio::time::timeout(idle_timeout, handshake).await {
            Ok(Ok(parts)) => parts,
            Ok(Err(e)) => {
                // 握手块的 `?` 早期返回（fsm 启动/状态读失败）不经过块内
                // 各 Err 分支的显式 close——在此统一兜底，与超时臂同纪律。
                conn.close(0u32.into(), b"blob fetch handshake failed");
                return Err(e);
            }
            Err(_) => {
                conn.close(0u32.into(), b"blob fetch handshake timed out");
                return Err(ActantError::Timeout(format!(
                    "blob fetch handshake timed out after {idle_timeout:?}"
                )));
            }
        };

        let (tx, rx) = mpsc::channel(FETCH_CHANNEL_CAPACITY);
        // 连接克隆留在流句柄中供 Drop/close 显式关闭；驱动任务仅持有 fsm 状态。
        tokio::spawn(drive_content(content, tx));
        Ok(Self::from_stream(Box::new(IrohBlobStream {
            rx,
            conn: Some(conn),
            idle_timeout,
            total_size: _size,
            finished: false,
        })))
    }

    /// 用任意 [`BlobStream`] 构造拉取句柄。
    ///
    /// fabric 实现 `Transport::blob_fetch` 时用它返回自有数据源；`total_size`
    /// 取自 `stream.total_size()`。
    pub fn from_stream(stream: Box<dyn BlobStream>) -> Self {
        let total_size = stream.total_size();
        Self {
            inner: Some(stream),
            total_size,
        }
    }

    /// provider 宣告的内容总字节数（未知为 0）。调用方可用它预分配缓冲。
    pub fn total_size(&self) -> u64 {
        self.total_size
    }

    /// 接收下一个已校验数据块；流结束（传输完成或已出错）返回 `None`。
    ///
    /// 单次等待受实现自身的停滞上界约束（见结构体文档「停滞防护」）：provider
    /// 停滞时产出 `Err(Timeout)`，调用方应 close/drop 句柄结束拉取。
    pub async fn next_chunk(&mut self) -> Option<Result<Bytes>> {
        let stream = self.inner.as_mut()?;
        match stream.next_chunk().await {
            Ok(Some(bytes)) => Some(Ok(bytes)),
            Ok(None) => {
                self.inner = None;
                None
            }
            Err(e) => {
                self.inner = None;
                Some(Err(e))
            }
        }
    }

    /// 显式取消拉取并立即释放底层资源。幂等。
    pub fn close(&mut self) {
        if let Some(mut stream) = self.inner.take() {
            stream.close();
        }
    }
}

impl Drop for BlobFetch {
    fn drop(&mut self) {
        self.close();
    }
}

/// header 阶段判定"provider 无此 blob"的语义化错误。
fn not_found_error(hash: &BlobHash) -> ActantError {
    ActantError::NotFound(format!("blob {hash} not found on provider"))
}

/// fsm 内容循环：逐 leaf 转发到通道，读取侧拉式背压由有界通道承担。
///
/// 消费方取消（通道关闭）或解码失败时任务退出；连接由 [`BlobFetch`] 的
/// Drop/close 显式关闭。provider 停滞的防护在消费侧
/// （[`BlobFetch::next_chunk`] 的 `idle_timeout`）——驱动任务本身无定时器，
/// 停滞时阻塞在通道发送上，由句柄 Drop 收尾。
async fn drive_content(mut content: fsm::AtBlobContent, tx: mpsc::Sender<Result<Bytes>>) {
    while let fsm::BlobContentNext::More((next, item)) = content.next().await {
        content = next;
        match item {
            Ok(bao_tree::io::fsm::BaoContentItem::Leaf(leaf)) => {
                if tx.send(Ok(leaf.data)).await.is_err() {
                    return;
                }
            }
            // bao outboard 校验节点：完整性由 response decoder 内部完成。
            Ok(bao_tree::io::fsm::BaoContentItem::Parent(_)) => {}
            Err(e) => {
                let _ = tx
                    .send(Err(ActantError::Network(format!(
                        "blob fetch decode failed: {e}"
                    ))))
                    .await;
                return;
            }
        }
    }
}

/// 按 [`crate::common::BlobRef`] 取回值字节。
///
/// 解析顺序：先本地 blob store（内容寻址下本地命中即为真，零网络），未命中
/// 再按 `r.node` 跨节点流式拉取。本地查询/读取失败只降级不中断——值可能在
/// 远端——但故障经 warn 可见。
///
/// 该函数是「引用 → 字节」的**唯一**实现：Rust 嵌入方与 Python 绑定共用它，
/// 避免两侧各自拼一遍「本地优先 + 远端兜底」而语义漂移。
///
/// # Errors
///
/// 远端不可达、hash 不存在、流式传输失败或校验失败时返回错误。
pub async fn fetch_blob_bytes(
    transport: &dyn crate::runtime::network::Transport,
    r: &crate::common::BlobRef,
) -> Result<Vec<u8>> {
    if let Some(store) = transport.blobs() {
        match store.has(&r.hash).await {
            Ok(true) => match store.get_bytes(&r.hash).await {
                Ok(data) => return Ok(data),
                Err(e) => tracing::warn!(
                    hash = %r.hash,
                    error = %e,
                    "local blob read failed; falling back to remote fetch"
                ),
            },
            Ok(false) => {}
            Err(e) => tracing::warn!(
                hash = %r.hash,
                error = %e,
                "local blob presence query failed; falling back to remote fetch"
            ),
        }
    }
    let mut fetch = transport.blob_fetch(&r.node, r.hash).await?;
    // size 头已随握手返回：预分配避免逐块 extend 的峰值 2× 分配。宣告值来自
    // 远端（开放模式下可伪造），按上限钳制——超大宣告不再触发 capacity
    // overflow / 巨量预分配 abort 进程；真实超限数据仍可经 extend 增长，内容
    // 校验在流式侧逐块进行。
    const BLOB_PREALLOC_CAP: usize = 64 * 1024 * 1024;
    let declared = usize::try_from(fetch.total_size()).unwrap_or(0);
    let mut data = Vec::with_capacity(declared.min(BLOB_PREALLOC_CAP));
    while let Some(chunk) = fetch.next_chunk().await {
        match chunk {
            Ok(bytes) => data.extend_from_slice(&bytes),
            Err(e) => {
                fetch.close();
                return Err(e);
            }
        }
    }
    fetch.close();
    Ok(data)
}

/// 把结果帧解析为内联字节。
///
/// 引用帧（`[0x02][BlobRef]`）按引用取回真实值；内联帧原样返回。Rust 嵌入方
/// 读完 `tasks[*].result` 后应当经此函数取值——超过
/// `RESULT_REF_THRESHOLD` 的结果在控制面上只传引用，直接当 pickle 解析必然
/// 失败。
///
/// # Errors
///
/// 引用帧正文损坏，或取回失败时返回错误。
pub async fn resolve_result_frame(
    transport: &dyn crate::runtime::network::Transport,
    frame: &[u8],
) -> Result<Vec<u8>> {
    match crate::common::decode_result_ref(frame)? {
        Some(r) => fetch_blob_bytes(transport, &r).await,
        None => Ok(frame.to_vec()),
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/runtime/blobs.rs"]
mod tests;
