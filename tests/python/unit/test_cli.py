"""``actant.cli`` 单元测试（不启动完整 Runtime）。"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import pytest

import actant
from actant.capabilities import TaskEvent
from actant.cli import (
    _add_worker_args,
    _apply_config_file,
    _build_config,
    _build_parser,
    _configure_logging,
    _load_config_file,
    _payload_signing_key,
    _print_task_event,
    _split_comma,
    main,
)


def _make_args(**kwargs: object) -> argparse.Namespace:
    """构造带有默认 worker 参数的 argparse.Namespace。"""
    defaults: dict[str, object] = {
        "payload_signing_key": "",
        "max_concurrent_tasks": None,
        "default_task_timeout_ms": None,
        "drain_timeout_secs": None,
        "remote_fallback_delay_ms": None,
        "scheduler": None,
        "role": None,
        "bootstrap_nodes": None,
        "listen_port": None,
        "listen_ip": None,
        "gossip_bootstrap_peers": None,
        "relay_endpoints": None,
        "discovery": None,
        "heartbeat_interval_ms": None,
        "failure_timeout_ms": None,
    }
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def test_split_comma_empty() -> None:
    assert _split_comma(None) is None
    assert _split_comma("") is None
    assert _split_comma("  ") == []


def test_split_comma_splits_and_trims() -> None:
    assert _split_comma("a, b ,c") == ["a", "b", "c"]


def test_core_enum_contract_matches_cli_choices() -> None:
    from actant._internal.config import (
        DEFAULT_NODE_ROLE,
        DISCOVERY_MODES,
        NODE_ROLES,
        SCHEDULER_KINDS,
    )

    assert DEFAULT_NODE_ROLE == "both"
    assert set(NODE_ROLES) == {"both", "orchestrator", "worker"}
    assert set(DISCOVERY_MODES) == {"none", "local", "dns"}
    assert set(SCHEDULER_KINDS) == {"priority", "fifo"}


def test_payload_signing_key_from_args() -> None:
    args = _make_args(payload_signing_key="secret")
    assert _payload_signing_key(args) == "secret"


def test_payload_signing_key_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ACTANT_PAYLOAD_KEY", "env-secret")
    args = _make_args(payload_signing_key="")
    assert _payload_signing_key(args) == "env-secret"


def test_payload_signing_key_defaults_to_disabled() -> None:
    # 不生成随机密钥：随机值会让集群内各节点的 MAC 校验互相失败。
    args = _make_args(payload_signing_key="")
    assert _payload_signing_key(args) == ""


def test_build_config_returns_none_for_defaults() -> None:
    args = _make_args()
    assert _build_config(args) is None


def test_build_config_with_only_payload_signing_key() -> None:
    args = _make_args(payload_signing_key="secret")
    config = _build_config(args)
    assert config is not None
    assert config.payload_signing_key == "secret"


def test_build_config_picks_up_env_payload_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ACTANT_PAYLOAD_KEY", "env-secret")
    config = _build_config(_make_args())
    assert config is not None
    assert config.payload_signing_key == "env-secret"


def test_build_config_with_worker_params() -> None:
    args = _make_args(
        max_concurrent_tasks=4,
        scheduler="fifo",
        payload_signing_key="k",
    )
    config = _build_config(args)
    assert config is not None
    assert config.max_concurrent_tasks == 4
    assert config.scheduler == "fifo"
    assert config.payload_signing_key == "k"


def test_build_config_with_network_params() -> None:
    args = _make_args(
        bootstrap_nodes="a,b",
        listen_port=1234,
        payload_signing_key="k",
    )
    config = _build_config(args)
    assert config is not None
    assert config.network is not None
    assert config.network.bootstrap_nodes == ["a", "b"]
    assert config.network.listen_port == 1234
    assert config.gossip is not None


def test_build_config_with_intranet_network_params() -> None:
    args = _make_args(
        discovery="none",
        listen_ip="10.0.0.11",
        listen_port=41000,
        bootstrap_nodes="addr-a, addr-b",
        gossip_bootstrap_peers="peer-a,peer-b",
        relay_endpoints="https://relay.intra.example",
        payload_signing_key="k",
    )
    config = _build_config(args)
    assert config is not None
    assert config.network is not None
    assert config.network.preset == "none"
    assert config.network.listen_ip == "10.0.0.11"
    assert config.network.listen_port == 41000
    assert config.network.bootstrap_nodes == ["addr-a", "addr-b"]
    assert config.network.gossip_bootstrap_peers == ["peer-a", "peer-b"]
    assert config.network.relay_endpoints == ["https://relay.intra.example"]
    assert config.gossip is not None


def test_worker_parser_accepts_intranet_flags() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    worker = sub.add_parser("worker")
    _add_worker_args(worker)

    args = parser.parse_args(
        [
            "worker",
            "--discovery",
            "none",
            "--listen-ip",
            "10.0.0.11",
            "--listen-port",
            "41000",
            "--bootstrap-nodes",
            "addr-a",
            "--gossip-bootstrap-peers",
            "peer-a,peer-b",
            "--relay-endpoints",
            "https://relay.intra.example",
        ]
    )
    assert args.discovery == "none"
    assert args.listen_ip == "10.0.0.11"
    assert args.listen_port == 41000
    assert args.bootstrap_nodes == "addr-a"
    assert args.gossip_bootstrap_peers == "peer-a,peer-b"
    assert args.relay_endpoints == "https://relay.intra.example"


def test_print_task_event(capsys: pytest.CaptureFixture[str]) -> None:
    event = TaskEvent(
        kind="completed",
        task_id="t-1",
        workflow_id="wf-1",
        attempt=2,
        next_attempt=0,
        error="",
    )
    _print_task_event(event)
    captured = capsys.readouterr()
    assert "completed" in captured.err
    assert "t-1" in captured.err
    assert "wf-1" in captured.err
    assert "attempt=2" in captured.err


def test_print_task_event_retried() -> None:
    event = TaskEvent(
        kind="retried",
        task_id="t-1",
        workflow_id="",
        attempt=1,
        next_attempt=2,
        error="boom",
    )
    # 只验证不抛异常
    _print_task_event(event)


def test_configure_logging_does_not_raise() -> None:
    _configure_logging("debug")


def test_main_version(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version"]) == 0
    captured = capsys.readouterr()
    assert captured.out.strip() == actant.__version__


def test_main_no_subcommand_prints_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    captured = capsys.readouterr()
    assert "usage:" in captured.err
    assert captured.out == ""


def test_main_status_without_data_dir(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["status"]) == 0
    captured = capsys.readouterr()
    assert "actant version:" in captured.out


def test_main_status_with_data_dir_reads_meta(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data_dir = tmp_path / "actant-status"
    data_dir.mkdir()
    meta = {"node_id": "node-x", "last_started": "2024-01-01T00:00:00"}
    with open(os.path.join(str(data_dir), "node_meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f)

    assert main(["status", "--data-dir", str(data_dir)]) == 0
    captured = capsys.readouterr()
    assert "node-x" in captured.out


def test_main_version_json(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload == {
        "schema_version": 1,
        "kind": "actant.version",
        "ok": True,
        "data": {"version": actant.__version__},
    }


def test_main_status_json_schema(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["status", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema_version"] == 1
    assert payload["kind"] == "actant.status"
    assert payload["ok"] is True
    data = payload["data"]
    assert data["version"] == actant.__version__
    assert data["capabilities"]
    assert data["data_dir"] is None
    assert data["node"] is None
    assert data["node_error"] is None


def test_main_status_json_missing_meta_is_partial_success(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data_dir = tmp_path / "empty"
    data_dir.mkdir()
    assert main(["status", "--data-dir", str(data_dir), "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["data"]["node"] is None
    assert "node_meta.json not found" in payload["data"]["node_error"]


def test_main_identity_show_missing_json_returns_not_found(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data_dir = tmp_path / "empty"
    data_dir.mkdir()
    assert main(["identity", "show", "--data-dir", str(data_dir), "--json"]) == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["data"] is None
    assert payload["error"]["code"] == "identity_not_found"
    assert "actant identity init" in payload["error"]["hint"]


def test_metrics_serve_parser() -> None:
    args = _build_parser().parse_args(["metrics", "serve", "--port", "0"])
    assert args.func.__name__ == "cmd_metrics_serve"
    assert args.port == 0


def test_metrics_without_action_returns_usage(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["metrics"]) == 2
    assert "requires a subcommand" in capsys.readouterr().err


def test_worker_config_file_merges_and_flags_override(tmp_path: Path) -> None:
    config_path = tmp_path / "worker.json"
    config_path.write_text(
        json.dumps(
            {
                "node": {"name": "cfg-node", "data_dir": str(tmp_path / "data")},
                "network": {"bootstrap_nodes": ["a", "b"], "listen_port": 41000},
                "execution": {"scheduler": "fifo", "max_concurrent_tasks": 8},
                "lifecycle": {"host_flows": True},
                "metrics": {"port": 9200},
            }
        ),
        encoding="utf-8",
    )
    args = _build_parser().parse_args(
        ["worker", "--config", str(config_path), "--max-concurrent-tasks", "3"]
    )
    merged = _apply_config_file(args)
    assert merged.name == "cfg-node"
    assert merged.data_dir == str(tmp_path / "data")
    assert merged.bootstrap_nodes == ["a", "b"]
    assert merged.listen_port == 41000
    assert merged.scheduler == "fifo"
    # 命令行显式值优先于配置文件。
    assert merged.max_concurrent_tasks == 3
    assert merged.host_flows is True
    assert merged.metrics_port == 9200

    config = _build_config(merged)
    assert config is not None
    assert config.scheduler == "fifo"
    assert config.max_concurrent_tasks == 3
    assert config.network is not None
    assert config.network.bootstrap_nodes == ["a", "b"]
    assert config.network.listen_port == 41000


def test_load_config_file_rejects_unknown_key(tmp_path: Path) -> None:
    config_path = tmp_path / "bad.json"
    config_path.write_text(json.dumps({"network": {"nope": 1}}), encoding="utf-8")
    with pytest.raises(ValueError, match=r"unknown config key network\.nope"):
        _load_config_file(str(config_path))


def test_load_config_file_rejects_wrong_type(tmp_path: Path) -> None:
    config_path = tmp_path / "bad.json"
    config_path.write_text(json.dumps({"network": {"listen_port": "80"}}), encoding="utf-8")
    with pytest.raises(ValueError, match=r"network\.listen_port"):
        _load_config_file(str(config_path))


def test_payload_signing_key_file_takes_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key_file = tmp_path / "payload.key"
    key_file.write_text("  file-secret  \n", encoding="utf-8")
    monkeypatch.setenv("ACTANT_PAYLOAD_KEY", "env-secret")
    args = _make_args(payload_signing_key="argv-secret", payload_signing_key_file=str(key_file))
    assert _payload_signing_key(args) == "file-secret"


def test_payload_signing_key_file_from_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key_file = tmp_path / "payload.key"
    key_file.write_text("env-file-secret", encoding="utf-8")
    monkeypatch.setenv("ACTANT_PAYLOAD_KEY_FILE", str(key_file))
    monkeypatch.setenv("ACTANT_PAYLOAD_KEY", "env-secret")
    args = _make_args(payload_signing_key="argv-secret")
    assert _payload_signing_key(args) == "env-file-secret"
