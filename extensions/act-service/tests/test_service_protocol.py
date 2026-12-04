"""服务协议 v1：跨进程提交、查询、信号、取消与订阅。

服务端与客户端只通过 HTTP 交换数据；客户端不共享服务端的 ``data_dir``，
也不要求本进程导入 flow 定义（引用由 :class:`DefinitionResolver` 在客户端
构造，或由部署清单提供）。
"""

from __future__ import annotations

import http.client
import io
import json
import threading
import time
import urllib.parse
from pathlib import Path

import pytest
from act_ext_service import (
    DefinitionHashMismatchError,
    DefinitionNotFoundError,
    DefinitionRef,
    DefinitionResolver,
    DefinitionVersionMismatchError,
    ServiceClient,
    ServiceServer,
)

from actant import Runtime, flow, task, use_runtime
from actant.exceptions import ActantError, InvalidStateError, NotFoundError
from actant.tasks import get_task_context
from actant.workflow import FlowRegistry, wait_signal

_PARKED = threading.Event()


@task(name="service-inc")
def _inc(value: int) -> int:
    return value + 1


@task(name="service-slow")
def _slow() -> int:
    ctx = get_task_context()
    for _ in range(200):
        if ctx is not None:
            ctx.raise_if_cancelled()
        time.sleep(0.05)
    return 1


@flow(name="service-echo", version=2, timeout_ms=30_000)
def _echo(value: int) -> int:
    return _inc.submit(value).result()


@flow(name="service-wait", version=1)
def _wait_for_go() -> bytes:
    _PARKED.set()
    return wait_signal("go", timeout_ms=10_000) or b""


def _serve(data_dir: Path) -> tuple[Runtime, ServiceServer, ServiceClient]:
    runtime = Runtime(name="service-node", data_dir=str(data_dir))
    runtime.start()
    server = ServiceServer(runtime)
    server.start()
    return runtime, server, ServiceClient(server.base_url)


def _host(runtime: Runtime) -> None:
    # 重放体经 effect 广播生命周期事件，需要线程内的 Runtime 上下文。
    with use_runtime(runtime):
        runtime.host_flows()


def _get_json(server: ServiceServer, path: str) -> tuple[int, dict]:
    host, port = server.address
    conn = http.client.HTTPConnection(host, port, timeout=5.0)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    finally:
        conn.close()


def _patch_json(
    server: ServiceServer, path: str, body: dict
) -> tuple[int, dict]:
    host, port = server.address
    conn = http.client.HTTPConnection(host, port, timeout=5.0)
    try:
        conn.request(
            "PATCH",
            path,
            body=json.dumps(body),
            headers={"Content-Type": "application/json"},
        )
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    finally:
        conn.close()


def test_submit_query_result_journal_and_subscribe(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        ref = DefinitionResolver().reference("service-echo")
        workflow_id = client.submit(ref, 41)

        assert workflow_id in client.list_workflows()
        pending = client.state(workflow_id)
        assert pending is not None
        assert pending["state"] != "Completed"

        _host(runtime)

        completed = client.state(workflow_id)
        assert completed is not None and completed["state"] == "Completed"
        assert client.result(workflow_id) == 42

        events = client.journal(workflow_id)
        assert events[0]["kind"] == "submitted"
        assert any(event["kind"] == "task_completed" for event in events)
        assert all("logical" in event for event in events)

        first = events[0]
        tail = runtime.get_workflow_journal(
            workflow_id,
            after=(first["seq"], first["timestamp_ns"], first["logical"]),
        )
        assert all(event["seq"] > first["seq"] for event in tail)

        history = runtime.get_workflow_history(workflow_id)
        assert all("logical" in event for event in history)
        hist_first = history[0]
        hist_tail = runtime.get_workflow_history(
            workflow_id,
            after=(
                hist_first["sequence"],
                hist_first["timestamp_ns"],
                hist_first["logical"],
            ),
        )
        assert all(event["sequence"] > hist_first["sequence"] for event in hist_tail)

        kinds = [event["kind"] for event in client.subscribe(workflow_id)]
        assert "completed" in kinds
    finally:
        server.stop()
        runtime.stop()


def test_task_endpoint_scopes_and_scans(tmp_path: Path) -> None:
    """`GET /v1/tasks/{id}` 支持按 workflow 限定与有界扫描。"""
    runtime, server, client = _serve(tmp_path)
    try:
        ref = DefinitionResolver().reference("service-echo")
        workflow_id = client.submit(ref, 41)
        _host(runtime)
        state = client.state(workflow_id)
        assert state is not None
        task_id = next(iter(state["tasks"]))

        scoped = client.task(task_id, workflow_id=workflow_id)
        assert scoped is not None
        assert scoped["workflow_id"] == workflow_id
        assert scoped["state"] == "Completed"

        scanned = client.task(task_id)
        assert scanned is not None
        assert scanned["workflow_id"] == workflow_id
        assert client.task("missing-task", workflow_id=workflow_id) is None
    finally:
        server.stop()
        runtime.stop()


def test_submit_idempotency_key_reuses_workflow(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        ref = DefinitionResolver().reference("service-echo")
        first = client.submit(ref, 41, idempotency_key="retry-1")
        replay = client.submit(ref, 41, idempotency_key="retry-1")
        other = client.submit(ref, 41, idempotency_key="retry-2")
        assert first == replay
        assert other != first
        # 三次提交、两个不同键 → 只创建两个工作流。
        assert sorted(client.list_workflows()) == sorted({first, other})
    finally:
        server.stop()
        runtime.stop()


def test_submit_rejects_blank_idempotency_key(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        ref = DefinitionResolver().reference("service-echo")
        with pytest.raises(ActantError) as excinfo:
            client.submit(ref, 41, idempotency_key="")
        assert excinfo.value.kind == "bad_request"
    finally:
        server.stop()
        runtime.stop()


def test_pending_endpoint_lists_unstarted_nodes(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        ref = DefinitionResolver().reference("service-echo")
        workflow_id = client.submit(ref, 41)

        # 函数体尚未被 host 驱动：工作流已建槽但还没有节点开始。
        assert client.pending(workflow_id) == []

        _host(runtime)
        assert client.state(workflow_id)["state"] == "Completed"
        assert client.pending(workflow_id) == []

        with pytest.raises(NotFoundError):
            client.pending("missing-workflow")
    finally:
        server.stop()
        runtime.stop()


def test_health_deferred_and_why_endpoints(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        health = client.health()
        assert health["ready"] is True
        assert health["worker_state"]
        assert "store" in health

        assert client.deferred() == []
        assert client.why("missing-task") is None

        status, body = _get_json(server, "/v1/why")
        assert status == 400
        assert "task_id" in body["error"]["message"]
    finally:
        server.stop()
        runtime.stop()


def test_cli_diagnostics_against_live_service(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """CLI 诊断命令走真实 HTTP 服务，而不是只测客户端方法。"""
    from act_ext_service.cli import main

    runtime, server, client = _serve(tmp_path)
    try:
        assert main(["health", "--service-url", server.base_url, "--json"]) == 0
        health = json.loads(capsys.readouterr().out)
        assert health["kind"] == "actant.health"
        assert health["data"]["ready"] is True

        assert main(["inspect", "node", "--service-url", server.base_url, "--json"]) == 0
        node = json.loads(capsys.readouterr().out)
        assert node["data"]["self"]["node_id"] == "service-node"

        assert main(["deferred", "--service-url", server.base_url, "--json"]) == 0
        deferred = json.loads(capsys.readouterr().out)
        assert deferred["data"]["deferred"] == []

        assert main(["why", "missing-task", "--service-url", server.base_url, "--json"]) == 0
        why = json.loads(capsys.readouterr().out)
        assert why["data"]["reason"] is None

        ref = DefinitionResolver().reference("service-echo")
        workflow_id = client.submit(ref, 41)
        _host(runtime)

        bundle_path = tmp_path / "bundle.json"
        assert (
            main(
                [
                    "bundle",
                    "--output",
                    str(bundle_path),
                    "--service-url",
                    server.base_url,
                    "--json",
                ]
            )
            == 0
        )
        bundle_summary = json.loads(capsys.readouterr().out)
        assert bundle_summary["data"]["workflows"] == 1
        bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
        assert bundle["schema_version"] == 1
        assert bundle["health"]["ready"] is True
        assert bundle["workflows"][0]["workflow_id"] == workflow_id

        assert (
            main(
                [
                    "journal",
                    workflow_id,
                    "--limit",
                    "2",
                    "--service-url",
                    server.base_url,
                    "--json",
                ]
            )
            == 0
        )
        journal = json.loads(capsys.readouterr().out)
        assert journal["data"]["count"] == 2
        assert journal["data"]["truncated"] is True

        assert (
            main(
                [
                    "inspect",
                    "task",
                    "missing-task",
                    "--workflow",
                    workflow_id,
                    "--service-url",
                    server.base_url,
                    "--json",
                ]
            )
            == 3
        )
        missing = json.loads(capsys.readouterr().out)
        assert missing["error"]["code"] == "task_not_found"
    finally:
        server.stop()
        runtime.stop()


def test_bundle_manifest_reports_workflow_truncation(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        ref = DefinitionResolver().reference("service-echo")
        client.submit(ref, 1)
        client.submit(ref, 2)
        bundle = client.bundle(workflows=1, events=0)
        assert bundle["manifest"]["workflow_count"] >= 2
        assert bundle["manifest"]["truncated"] is True
        assert len(bundle["workflows"]) == 1
    finally:
        server.stop()
        runtime.stop()


def test_service_uses_runtime_definition_provider(tmp_path: Path) -> None:
    """service 的 submit 与 host 重放必须共用 Runtime 注入的定义作用域。"""
    registry = FlowRegistry()

    @flow(name="service-scoped", version=1, registry=registry)
    def scoped(value: int) -> int:
        return value + 1

    runtime = Runtime(
        name="scoped-node",
        data_dir=str(tmp_path / "scoped"),
        definition_provider=registry,
    )
    runtime.start()
    server = ServiceServer(runtime)
    server.start()
    client = ServiceClient(server.base_url)
    try:
        ref = DefinitionResolver(registry).reference("service-scoped")
        workflow_id = client.submit(ref, 41)
        _host(runtime)
        assert client.state(workflow_id)["state"] == "Completed"
        assert client.result(workflow_id) == 42
    finally:
        server.stop()
        runtime.stop()


def test_service_server_is_managed_by_runtime_install(tmp_path: Path) -> None:
    """显式扩展生命周期：install 启动，Runtime.stop 逆序关闭。"""
    runtime = Runtime(name="ext-node", data_dir=str(tmp_path / "ext"))
    runtime.start()
    server = ServiceServer(runtime)
    runtime.install(server)
    try:
        assert server.running
        assert ServiceClient(server.base_url).list_workflows() == []
        with pytest.raises(InvalidStateError):
            runtime.install(server)
    finally:
        runtime.stop()
    assert not server.running
    _PARKED.clear()
    runtime, server, client = _serve(tmp_path)
    host = threading.Thread(target=_host, args=(runtime,), daemon=True)
    try:
        workflow_id = client.submit(
            DefinitionResolver().reference("service-wait")
        )
        host.start()
        assert _PARKED.wait(5.0), "flow body was not hosted"

        # 等待点可能尚未注册：此时信号入缓冲，flow 注册后立即命中。
        delivered = client.signal(workflow_id, "go", b"hello")
        assert delivered is None or delivered == b"hello"

        host.join(timeout=15.0)
        assert not host.is_alive(), "flow did not converge after signal"
        assert client.result(workflow_id) == b"hello"
    finally:
        server.stop()
        runtime.stop()
        host.join(timeout=5.0)


def test_cancel_unhosted_flow(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        workflow_id = client.submit(
            DefinitionResolver().reference("service-echo"), 1
        )

        client.cancel(workflow_id)

        state = client.state(workflow_id)
        assert state is not None and state["state"] == "Cancelled"
    finally:
        server.stop()
        runtime.stop()


def test_cluster_nodes_and_drain(tmp_path: Path) -> None:
    """集群视图：本节点快照、peer 列表与 draining 切换。"""
    runtime, server, client = _serve(tmp_path)
    try:
        snapshot = client.nodes()
        self_node = snapshot["self"]
        assert self_node["node_id"]
        assert self_node["peer_id"]
        assert self_node["role"] == "both"
        assert self_node["worker_state"] in {"healthy", "draining", "stopped"}
        assert self_node["draining"] is False
        assert isinstance(self_node["max_concurrent_tasks"], int)
        assert self_node["listen_addresses"]["endpoint_id"]
        assert isinstance(snapshot["peers"], list)
        assert self_node["tasks"] == []

        # 本节点在途任务随节点快照可见；peer 没有任务级读面。
        with use_runtime(runtime):
            handle = _slow.submit()
        deadline = time.monotonic() + 10.0
        entry = None
        while time.monotonic() < deadline:
            entry = next(
                (
                    item
                    for item in client.nodes()["self"]["tasks"]
                    if item["task_id"] == handle.task_id
                ),
                None,
            )
            if entry is not None:
                break
            time.sleep(0.02)
        assert entry is not None, "in-flight task missing from node snapshot"
        assert entry["state"] in {"pending", "running"}
        assert entry["workflow_id"] == ""
        runtime.cancel_task(handle.task_id)
        deadline = time.monotonic() + 10.0
        while handle.task_id in runtime.list_tasks() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert handle.task_id not in runtime.list_tasks()

        drained = client.set_draining(True)
        assert drained["draining"] is True
        assert client.nodes()["self"]["draining"] is True
        assert client.set_draining(False)["draining"] is False

        status, body = _get_json(server, "/v1/nodes")
        assert status == 200
        assert body["self"]["draining"] is False

        # 字段类型校验：非法 body 走 400 bad_request，不会静默忽略，也不冒充服务端内部错误。
        status, body = _patch_json(server, "/v1/nodes/self", {"draining": "yes"})
        assert status == 400
        assert body["error"]["kind"] == "bad_request"
    finally:
        server.stop()
        runtime.stop()


def test_definition_drift_returns_stable_errors(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        ref = DefinitionResolver().reference("service-echo")

        with pytest.raises(DefinitionNotFoundError):
            client.submit(DefinitionRef("service-missing", 1, "0" * 64), 1)
        with pytest.raises(DefinitionVersionMismatchError):
            client.submit(DefinitionRef(ref.name, ref.version + 1, ref.hash), 1)
        with pytest.raises(DefinitionHashMismatchError):
            client.submit(DefinitionRef(ref.name, ref.version, "0" * 64), 1)
    finally:
        server.stop()
        runtime.stop()


def test_non_loopback_requires_explicit_opt_in(tmp_path: Path) -> None:
    runtime = Runtime(name="service-node", data_dir=str(tmp_path))
    runtime.start()
    try:
        with pytest.raises(ValueError, match="allow_insecure"):
            ServiceServer(runtime, host="0.0.0.0")
    finally:
        runtime.stop()


def test_payload_too_large_returns_413(tmp_path: Path) -> None:
    runtime, server, _client = _serve(tmp_path)
    host, port = server.address
    conn = http.client.HTTPConnection(host, port, timeout=5.0)
    try:
        conn.putrequest("POST", "/v1/workflows")
        conn.putheader("Content-Length", str(65 * 1024 * 1024))
        conn.endheaders()
        response = conn.getresponse()
        assert response.status == 413
        payload = json.loads(response.read())
        assert payload["error"]["kind"] == "payload_too_large"
    finally:
        conn.close()
        server.stop()
        runtime.stop()


def test_definitions_endpoint_lists_registered_refs(tmp_path: Path) -> None:
    runtime, server, _client = _serve(tmp_path)
    try:
        status, body = _get_json(server, "/v1/definitions")
        assert status == 200
        by_name = {item["name"]: item for item in body["definitions"]}
        echo = by_name["service-echo"]
        expected = DefinitionResolver().reference("service-echo").to_dict()
        assert echo == expected

        status, body = _get_json(server, "/v1/definitions")
        assert status == 200  # 幂等只读
    finally:
        server.stop()
        runtime.stop()


def test_list_expand_summary_batches_state_queries(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    host = threading.Thread(target=_host, args=(runtime,), daemon=True)
    try:
        workflow_id = client.submit(DefinitionResolver().reference("service-wait"))
        host.start()
        assert _PARKED.wait(5.0), "flow body was not hosted"

        status, body = _get_json(server, "/v1/workflows?expand=summary")
        assert status == 200
        assert workflow_id in body["workflow_ids"]
        summary = body["summaries"][workflow_id]
        assert summary["state"] != "Completed"
        assert "total_count" in summary

        status, plain = _get_json(server, "/v1/workflows")
        assert status == 200
        assert "summaries" not in plain
    finally:
        server.stop()
        runtime.stop()


def test_journal_raw_exports_underlying_history(tmp_path: Path) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        workflow_id = client.submit(DefinitionResolver().reference("service-echo"), 1)
        _host(runtime)

        status, body = _get_json(server, f"/v1/workflows/{workflow_id}/journal?raw=1")
        assert status == 200
        assert body["raw"] is True
        kinds = [event["kind"] for event in body["events"]]
        assert "Submitted" in kinds, kinds
        assert all("sequence" in event for event in body["events"])

        status, body = _get_json(server, f"/v1/workflows/{workflow_id}/journal")
        assert status == 200
        assert body.get("raw") is None
        assert body["events"][0]["kind"] == "submitted"
    finally:
        server.stop()
        runtime.stop()


def test_subscribe_honors_stop_event(tmp_path: Path) -> None:
    _PARKED.clear()
    runtime, server, client = _serve(tmp_path)
    host = threading.Thread(target=_host, args=(runtime,), daemon=True)
    stop = threading.Event()
    stop.set()  # 预置：空闲流（仅 keep-alive）下订阅应立即返回而非阻塞读
    try:
        workflow_id = client.submit(DefinitionResolver().reference("service-wait"))
        host.start()
        assert _PARKED.wait(5.0), "flow body was not hosted"

        t0 = time.monotonic()
        events = list(client.subscribe(workflow_id, stop_event=stop))
        elapsed = time.monotonic() - t0
        assert events == [] or [e["kind"] for e in events][-1] != "completed"
        assert elapsed < 8.0, f"stop_event ignored, took {elapsed:.1f}s"  # keep-alive 周期上界
    finally:
        server.stop()
        runtime.stop()


def test_journal_after_cursor_returns_only_new_events(tmp_path: Path) -> None:
    """全量基线 → 记录游标 → 追加事件 → 带游标只返回增量。"""
    _PARKED.clear()
    runtime, server, client = _serve(tmp_path)
    host = threading.Thread(target=_host, args=(runtime,), daemon=True)
    try:
        workflow_id = client.submit(DefinitionResolver().reference("service-wait"))
        host.start()
        assert _PARKED.wait(5.0), "flow body was not hosted"

        # 基线与 next_cursor 必须取自**同一个响应**：flow 仍可能在
        # `_PARKED` 之后追加等待点注册事件，跨响应比较会误报竞态。
        status, body = _get_json(server, f"/v1/workflows/{workflow_id}/journal")
        assert status == 200
        baseline = body["events"]
        assert baseline, "journal baseline should not be empty"
        last = baseline[-1]
        cursor = (last["seq"], last["timestamp_ns"], last["logical"])
        assert body["next_cursor"] == f"{cursor[0]}:{cursor[1]}:{cursor[2]}"

        client.signal(workflow_id, "go", b"hello")
        host.join(timeout=15.0)
        assert not host.is_alive(), "flow did not converge after signal"

        tail = client.journal(workflow_id, after=cursor)
        assert tail, "cursor should return the events appended after baseline"
        assert all(event["seq"] > cursor[0] for event in tail)
        assert any(event["kind"] == "completed" for event in tail)

        full = client.journal(workflow_id)
        assert [event["seq"] for event in full] == [
            event["seq"] for event in baseline + tail
        ]

        # 游标已在末尾：空页必须回显输入游标，而不是返回 None 让客户端重新全量读。
        end = full[-1]
        end_cursor = f"{end['seq']}:{end['timestamp_ns']}:{end['logical']}"
        status, body = _get_json(
            server, f"/v1/workflows/{workflow_id}/journal?after={end_cursor}"
        )
        assert status == 200
        assert body["events"] == []
        assert body["next_cursor"] == end_cursor

        history = runtime.get_workflow_history(workflow_id)
        hist_end = history[-1]
        raw_cursor = (
            f"{hist_end['sequence']}:{hist_end['timestamp_ns']}:{hist_end['logical']}"
        )
        status, body = _get_json(
            server, f"/v1/workflows/{workflow_id}/journal?raw=1&after={raw_cursor}"
        )
        assert status == 200
        assert body["events"] == []
        assert body["next_cursor"] == raw_cursor
    finally:
        server.stop()
        runtime.stop()
        host.join(timeout=5.0)


@pytest.mark.parametrize(
    "bad_cursor",
    [
        "1:2",
        "a:b:c",
        "1:2:-3",
        "1:2:3:4",
        "18446744073709551616:0:0",
        "0:18446744073709551616:0",
        "0:0:4294967296",
    ],
)
def test_journal_invalid_cursor_is_stable_error(
    tmp_path: Path, bad_cursor: str
) -> None:
    runtime, server, client = _serve(tmp_path)
    try:
        workflow_id = client.submit(DefinitionResolver().reference("service-echo"), 41)
        status, body = _get_json(
            server, f"/v1/workflows/{workflow_id}/journal?after={bad_cursor}"
        )
        assert status == 400
        assert body["error"]["kind"] == "invalid_cursor"
    finally:
        server.stop()
        runtime.stop()


def test_submit_rejects_non_object_body(tmp_path: Path) -> None:
    """合法 JSON 但不是 object（`[1,2]` / `5` / `"x"`）必须 400 拒绝。

    非 object 体一旦流入 handler，首个 `.get()` 会抛 AttributeError，被兜底
    分类为 500 internal 并打异常日志——客户端畸形输入不应制造服务端 5xx 噪声。
    """
    runtime, server, _client = _serve(tmp_path)
    try:
        base = server.base_url
        parsed = urllib.parse.urlsplit(base)
        for raw in (b"[1,2]", b"5", b'"x"'):
            conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
            conn.request(
                "POST",
                "/v1/workflows",
                body=raw,
                headers={"Content-Type": "application/json"},
            )
            response = conn.getresponse()
            body = response.read()
            conn.close()
            assert response.status == 400, (raw, response.status, body)
            error = json.loads(body)["error"]
            assert error["kind"] == "bad_request", error
    finally:
        server.stop()
        runtime.stop()


def test_journal_returns_404_for_missing_workflow(tmp_path: Path) -> None:
    """journal 与 pending / events 同口径：不存在的工作流返回 404 而非空页。

    空页会让客户端无法区分「新工作流还没有事件」与「根本不存在」。
    """
    runtime, server, _client = _serve(tmp_path)
    try:
        parsed = urllib.parse.urlsplit(server.base_url)
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
        conn.request("GET", "/v1/workflows/no-such-wf/journal")
        response = conn.getresponse()
        body = response.read()
        conn.close()
        assert response.status == 404, (response.status, body)
        assert json.loads(body)["error"]["kind"] == "not_found"
    finally:
        server.stop()
        runtime.stop()


def test_sse_emit_advances_cursor_past_skipped_events(tmp_path: Path) -> None:
    """`_emit_events` 的游标必须跟随本批扫描到的最后一条事件推进。

    head 处重连的订阅者（after_seq == 当前最大 seq）首轮读出的全部事件都被
    `last_seq` 跳过——若游标停在起点，之后每个轮询周期都会从头全量重读
    journal（读放大 O(journal)×轮询频率）。
    """
    from act_ext_service.protocol import _RequestHandler

    handler = object.__new__(_RequestHandler)
    handler.wfile = io.BytesIO()

    events = [
        {"seq": 1, "timestamp_ns": 100, "logical": 0, "kind": "Submitted"},
        {"seq": 2, "timestamp_ns": 200, "logical": 0, "kind": "NodeAdded"},
    ]
    last_seq, emitted, cursor = handler._emit_events(events, last_seq=5, cursor=None)
    assert emitted is False, "head 重连首轮全部被 last_seq 跳过，不下发任何事件"
    # 关键断言：游标推进到本批最后一条，而非停留 None。
    assert cursor == (2, 200, 0), cursor
    assert last_seq == 5
