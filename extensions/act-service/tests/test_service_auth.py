"""HMAC 鉴权：签名互操作、对抗场景（错钥/篡改/过期/重放）与降级路径。"""

from __future__ import annotations

import http.client
import json
import time
from pathlib import Path

import pytest
from act_ext_service.auth import (
    AuthError,
    AuthRejected,
    AuthSigner,
    AuthVerifier,
    canonical_string,
    generate_auth_key,
)
from act_ext_service.definitions import DefinitionResolver
from act_ext_service.protocol import ServiceClient, ServiceServer

from actant import Runtime, flow, use_runtime

_SIGNED_HEADERS = {"X-Act-Timestamp", "X-Act-Nonce", "X-Act-Signature"}


@flow(name="auth-echo", version=1)
def _auth_echo(value: int) -> int:
    return value


def _serve_signed(tmp_path: Path, auth_key: str) -> tuple[Runtime, ServiceServer]:
    runtime = Runtime(name="auth-node", data_dir=str(tmp_path))
    runtime.start()
    server = ServiceServer(runtime, auth_key=auth_key)
    server.start()
    return runtime, server


def _get(server: ServiceServer, path: str, headers: dict[str, str] | None = None) -> tuple[int, dict]:
    host, port = server.address
    conn = http.client.HTTPConnection(host, port, timeout=5.0)
    try:
        conn.request("GET", path, headers=headers or {})
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    finally:
        conn.close()


class TestSignerVerifierInterop:
    def test_signed_request_verifies(self) -> None:
        key = generate_auth_key()
        signer = AuthSigner(key)
        body = b'{"k": 1}'
        headers = signer.headers("POST", "/v1/workflows", body)
        AuthVerifier(key).verify("POST", "/v1/workflows", headers, body)

    def test_body_byte_change_rejected(self) -> None:
        key = generate_auth_key()
        signer = AuthSigner(key)
        headers = signer.headers("POST", "/v1/workflows", b'{"k": 1}')
        with pytest.raises(AuthRejected, match="signature mismatch"):
            AuthVerifier(key).verify("POST", "/v1/workflows", headers, b'{"k": 2}')

    def test_method_or_path_change_rejected(self) -> None:
        key = generate_auth_key()
        signer = AuthSigner(key)
        headers = signer.headers("GET", "/v1/workflows?expand=summary", b"")
        verifier = AuthVerifier(key)
        with pytest.raises(AuthRejected, match="signature mismatch"):
            verifier.verify("GET", "/v1/workflows", headers, b"")
        with pytest.raises(AuthRejected, match="signature mismatch"):
            verifier.verify("GET", "/v1/workflows?expand=summary&x=1", headers, b"")

    def test_latin1_signature_rejected_as_auth_not_500(self) -> None:
        """非 ASCII 签名头（latin-1 可编码）必须按 401 分类而非 400/500。

        回归：str 版 ``compare_digest`` 对非 ASCII 抛 TypeError，
        被 dispatch 兜底成 400——鉴权攻击会漏出 401 监控。
        """
        key = generate_auth_key()
        verifier = AuthVerifier(key)
        headers = {
            "X-Act-Timestamp": str(int(time.time())),
            "X-Act-Nonce": "aa",
            "X-Act-Signature": "ÿÿÿ",
        }
        with pytest.raises(AuthRejected, match="signature mismatch"):
            verifier.verify("GET", "/v1/workflows", headers, b"")

    def test_missing_headers_rejected(self) -> None:
        with pytest.raises(AuthRejected, match="missing auth headers"):
            AuthVerifier(generate_auth_key()).verify(
                "GET", "/v1/workflows", {}, b""
            )

    def test_key_format_validated_at_construction(self) -> None:
        with pytest.raises(ValueError, match="hex"):
            AuthSigner("not-hex")
        with pytest.raises(ValueError, match="hex"):
            AuthVerifier("zz")

    def test_genkey_roundtrip(self) -> None:
        key = generate_auth_key()
        assert len(key) == 64
        int(key, 16)  # 合法 hex
        AuthSigner(key)  # 构造不抛

    def test_canonical_string_is_deterministic(self) -> None:
        a = canonical_string("GET", "/v1/workflows", "1700000000", "abc", "deadbeef")
        b = canonical_string("GET", "/v1/workflows", "1700000000", "abc", "deadbeef")
        assert a == b and a.startswith("act-service-v1\nGET\n")


class TestServerEnforcement:
    def test_unsigned_rejected_and_signed_passes(self, tmp_path: Path) -> None:
        key = generate_auth_key()
        runtime, server = _serve_signed(tmp_path, key)
        signer = AuthSigner(key)
        try:
            status, body = _get(server, "/v1/workflows")
            assert status == 401
            assert body["error"]["kind"] == "auth_failed"

            status, body = _get(server, "/v1/workflows", signer.headers("GET", "/v1/workflows", b""))
            assert status == 200

            # 非 loopback 无鉴权启动仍受 allow_insecure 门控（默认不变）。
            with pytest.raises(ValueError, match="auth_key"):
                ServiceServer(runtime, host="0.0.0.0")
        finally:
            server.stop()
            runtime.stop()

    def test_wrong_key_rejected(self, tmp_path: Path) -> None:
        runtime, server = _serve_signed(tmp_path, generate_auth_key())
        wrong_signer = AuthSigner(generate_auth_key())
        try:
            status, _body = _get(
                server, "/v1/workflows", wrong_signer.headers("GET", "/v1/workflows", b"")
            )
            assert status == 401
        finally:
            server.stop()
            runtime.stop()

    def test_stale_timestamp_rejected(self, tmp_path: Path) -> None:
        key = generate_auth_key()
        runtime, server = _serve_signed(tmp_path, key)
        signer = AuthSigner(key)
        try:
            headers = signer.headers("GET", "/v1/workflows", b"")
            stale = str(int(time.time()) - 3600)
            headers["X-Act-Timestamp"] = stale
            headers["X-Act-Signature"] = (
                __import__("base64")
                .b64encode(
                    __import__("hmac")
                    .new(
                        bytes.fromhex(key),
                        canonical_string("GET", "/v1/workflows", stale, headers["X-Act-Nonce"], __import__("hashlib").sha256(b"").hexdigest()).encode(),
                        "sha256",
                    )
                    .digest()
                )
                .decode()
            )
            status, body = _get(server, "/v1/workflows", headers)
            assert status == 401
            assert "window" in body["error"]["message"]
        finally:
            server.stop()
            runtime.stop()

    def test_replay_rejected(self, tmp_path: Path) -> None:
        key = generate_auth_key()
        runtime, server = _serve_signed(tmp_path, key)
        signer = AuthSigner(key)
        try:
            headers = signer.headers("GET", "/v1/workflows", b"")
            status, _ = _get(server, "/v1/workflows", headers)
            assert status == 200
            status, body = _get(server, "/v1/workflows", headers)
            assert status == 401
            assert "replay" in body["error"]["message"]
        finally:
            server.stop()
            runtime.stop()

    def test_client_end_to_end_with_auth_key(self, tmp_path: Path) -> None:
        key = generate_auth_key()
        runtime, server = _serve_signed(tmp_path, key)
        try:
            good = ServiceClient(server.base_url, auth_key=key)
            names = [ref.name for ref in good.definitions()]
            assert 'auth-echo' in names  # FLOW_REGISTRY 进程级共享，含其他模块注册
            ref = DefinitionResolver().reference("auth-echo")
            workflow_id = good.submit(ref, 1)
            assert workflow_id

            bad = ServiceClient(server.base_url, auth_key=generate_auth_key())
            with pytest.raises(AuthError, match="鉴权失败"):
                bad.definitions()

            unsigned = ServiceClient(server.base_url)
            with pytest.raises(AuthError, match="鉴权失败"):
                unsigned.definitions()
        finally:
            server.stop()
            runtime.stop()


class TestAuthenticatedStream:
    """SSE 与"读 body 前拒绝"两条鉴权边界。"""

    def test_subscribe_with_auth_key_receives_events(self, tmp_path: Path) -> None:
        key = generate_auth_key()
        runtime, server = _serve_signed(tmp_path, key)
        try:
            handle = runtime.start_flow("auth-echo", 7)
            with use_runtime(runtime):
                runtime.host_flows()
            client = ServiceClient(server.base_url, auth_key=key)
            kinds = [
                event["kind"]
                for event in client.subscribe(handle.workflow_id)
            ]
            assert kinds, "authenticated SSE returned no events"
            assert "completed" in kinds
        finally:
            server.stop()
            runtime.stop()

    def test_subscribe_with_wrong_key_fails_fast(self, tmp_path: Path) -> None:
        key = generate_auth_key()
        runtime, server = _serve_signed(tmp_path, key)
        try:
            client = ServiceClient(server.base_url, auth_key=generate_auth_key())
            with pytest.raises(AuthError, match="鉴权失败"):
                list(client.subscribe("does-not-matter"))
        finally:
            server.stop()
            runtime.stop()

    def test_unsigned_large_body_rejected_before_read(self, tmp_path: Path) -> None:
        """未带签名头的大 Content-Length 必须直接 401（不能先分配 body）。"""
        key = generate_auth_key()
        runtime, server = _serve_signed(tmp_path, key)
        host, port = server.address
        conn = http.client.HTTPConnection(host, port, timeout=5.0)
        try:
            conn.putrequest("POST", "/v1/workflows")
            conn.putheader("Content-Length", str(64 * 1024 * 1024))
            conn.endheaders()
            response = conn.getresponse()
            assert response.status == 401
        finally:
            conn.close()
            server.stop()
            runtime.stop()


def test_nonce_cache_hard_cap_evicts_oldest() -> None:
    """TTL 淘汰后仍超限时按最旧裁到硬上限。

    持密者高频请求时窗口内条目全部存活，缓存会随请求速率增长；硬上限保证
    内存占用有界。重放防护不受影响：TTL 窗口外的重放本就由时间窗校验拒绝。
    """
    # nonce 缓存在服务端验签器上（客户端签名器无状态）。
    signer = AuthVerifier(generate_auth_key(), window_s=600)
    # 压小上限，直接驱动 _record_nonce：插入 distinct nonce 超过上限后
    # 缓存规模不得继续增长，且最早写入的 nonce 被优先淘汰。
    limit = 8
    import act_ext_service.auth as auth_module

    original = auth_module._NONCE_CACHE_LIMIT
    auth_module._NONCE_CACHE_LIMIT = limit
    try:
        for i in range(limit * 3):
            signer._record_nonce(f"nonce-{i}", int(time.time()))
            assert len(signer._seen) <= limit, (i, len(signer._seen))
        assert "nonce-0" not in signer._seen, "最旧的 nonce 应被淘汰"
        assert "nonce-1" not in signer._seen
        assert f"nonce-{limit * 3 - 1}" in signer._seen
    finally:
        auth_module._NONCE_CACHE_LIMIT = original
    # 硬上限不破坏重放检测：未淘汰的 nonce 重复记录仍抛 AuthRejected。
    with pytest.raises(AuthRejected, match="replay"):
        signer._record_nonce(f"nonce-{limit * 3 - 1}", int(time.time()))
