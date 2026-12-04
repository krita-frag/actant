"""协议层 HMAC 鉴权：对称密钥请求签名，无账号、无中心、零第三方依赖。

安全模型：

- 密钥是**部署工件**（与引擎 ``payload_signing_key`` 同哲学）：部署时经
  :func:`generate_auth_key` 生成一次，服务端与合法客户端各持一份；
- 签名覆盖 method/path?query/timestamp/nonce/body-hash，无 TLS 也不泄露
  密钥，篡改必被检出；重放被时间窗 + nonce 缓存挡住；
- **防写不防读**：journal 明文在网段内仍可被嗅探读取，防读属第 3 层
  （TLS / iroh）。

写操作的天然幂等性使窗口内重放无破坏性放大：``cancel`` 重复递交无害，
``signal`` 为闭锁语义（重复递交不覆盖）。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
import threading
import time
from typing import Any

from actant.exceptions import ActantError

__all__ = [
    "AuthError",
    "AuthRejected",
    "AuthSigner",
    "AuthVerifier",
    "canonical_string",
    "generate_auth_key",
]

_AUTH_PREFIX = "act-service-v1"
_NONCE_CACHE_LIMIT = 4096
#: nonce 缓存保留时长取时间窗的 2 倍：窗口内重放必命中缓存。
_NONCE_TTL_FACTOR = 2


class AuthError(ActantError):
    """客户端侧鉴权失败（服务端 401）。

    挂 ``ActantError`` 中间层保持异常体系一致（``except ActantError``
    可统一捕获）；kind 固定 ``auth_failed``，监控按 HTTP 401 分类。
    """


class AuthRejected(Exception):
    """验签失败。``status``/``kind`` 由协议层转成 HTTP 401 响应。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.status = 401
        self.kind = "auth_failed"
        self.message = message


def generate_auth_key() -> str:
    """生成 64 位 hex 鉴权密钥（256 bit）。"""
    return secrets.token_hex(32)


def canonical_string(
    method: str, raw_path: str, timestamp: str, nonce: str, body_hash: str
) -> str:
    """签名原文：两端共享的唯一构造，任何字段变动都会导致验签失败。"""
    return "\n".join([_AUTH_PREFIX, method.upper(), raw_path, timestamp, nonce, body_hash])


def _key_bytes(auth_key: str) -> bytes:
    """hex 密钥解析；格式错误在构造方（服务端启动/客户端初始化）即报。"""
    try:
        return bytes.fromhex(auth_key.strip())
    except ValueError as exc:
        raise ValueError(
            f"auth_key 必须是 hex 编码（可用 python -m act_ext_service.genkey 生成）: {exc}"
        ) from exc


class AuthSigner:
    """客户端签名器：为单次请求生成鉴权头。"""

    def __init__(self, auth_key: str) -> None:
        self._key = _key_bytes(auth_key)

    def headers(self, method: str, raw_path: str, body: bytes) -> dict[str, str]:
        timestamp = str(int(time.time()))
        nonce = secrets.token_hex(16)
        body_hash = hashlib.sha256(body).hexdigest()
        canonical = canonical_string(method, raw_path, timestamp, nonce, body_hash)
        signature = base64.b64encode(
            hmac.new(self._key, canonical.encode("utf-8"), "sha256").digest()
        ).decode("ascii")
        return {
            "X-Act-Timestamp": timestamp,
            "X-Act-Nonce": nonce,
            "X-Act-Signature": signature,
        }


class AuthVerifier:
    """服务端验签器：常数时间比较 + 时间窗 + nonce 防重放缓存。"""

    def __init__(self, auth_key: str, *, window_s: int = 300) -> None:
        self._key = _key_bytes(auth_key)
        self._window_s = window_s
        self._nonce_ttl_s = window_s * _NONCE_TTL_FACTOR
        self._lock = threading.Lock()
        self._seen: dict[str, int] = {}  # nonce -> timestamp

    def verify(
        self, method: str, raw_path: str, headers: Any, body: bytes
    ) -> None:
        """校验失败抛 :class:`AuthRejected`；通过则静默并记录 nonce。"""
        timestamp = headers.get("X-Act-Timestamp") or ""
        nonce = headers.get("X-Act-Nonce") or ""
        signature = headers.get("X-Act-Signature") or ""
        if not (timestamp and nonce and signature):
            raise AuthRejected("missing auth headers")

        try:
            ts = int(timestamp)
        except ValueError as exc:
            raise AuthRejected(f"invalid auth timestamp: {exc}") from exc
        if abs(int(time.time()) - ts) > self._window_s:
            raise AuthRejected("auth timestamp outside window")

        body_hash = hashlib.sha256(body).hexdigest()
        canonical = canonical_string(method, raw_path, timestamp, nonce, body_hash)
        expected = base64.b64encode(
            hmac.new(self._key, canonical.encode("utf-8"), "sha256").digest()
        )  # expected 保持 bytes
        # 攻击者可发 latin-1 可编码的非 ASCII 签名头：str 比较会抛
        # TypeError 被 500 兜底吞掉（应答 401），bytes 比较任意字节安全。
        actual = signature.encode("utf-8", errors="replace")
        if not hmac.compare_digest(expected, actual):
            raise AuthRejected("signature mismatch")

        self._record_nonce(nonce, ts)

    def has_credentials(self, headers: Any) -> bool:
        """是否携带完整鉴权头（不验签；供读请求体前的快速拒绝使用）。"""
        return bool(
            headers.get("X-Act-Timestamp")
            and headers.get("X-Act-Nonce")
            and headers.get("X-Act-Signature")
        )

    def _record_nonce(self, nonce: str, ts: int) -> None:
        with self._lock:
            now = int(time.time())
            if nonce in self._seen:
                raise AuthRejected("replay detected")
            self._seen[nonce] = ts
            # 插入后裁剪，保证缓存任意时刻不超过硬上限：先按 TTL 淘汰过期
            # 项；持密者高频请求时窗口内条目全部存活，仍超限按最旧淘汰
            # （重放防护不受影响——TTL 窗口外的重放本就被时间窗校验拒绝，
            # 牺牲的只是超高频下最早的 nonce 缓存）。
            if len(self._seen) > _NONCE_CACHE_LIMIT:
                cutoff = now - self._nonce_ttl_s
                self._seen = {
                    seen_nonce: seen_ts
                    for seen_nonce, seen_ts in self._seen.items()
                    if seen_ts >= cutoff
                }
                while len(self._seen) > _NONCE_CACHE_LIMIT:
                    self._seen.pop(next(iter(self._seen)))
