"""本地 CLI 测试（doctor / backup）。"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from actant.cli import main


def test_doctor_json_without_service(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ACTANT_SERVICE_URL", raising=False)
    monkeypatch.delenv("ACTANT_PAYLOAD_KEY", raising=False)
    assert main(["doctor", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["ok"] is True
    names = {check["name"] for check in payload["data"]["checks"]}
    assert {
        "python",
        "actant",
        "platform",
        "temp_dir",
        "data_dir",
        "identity",
        "config",
        "payload_key",
        "service_auth",
        "service",
    } <= names


def test_doctor_invalid_config_fails(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.delenv("ACTANT_SERVICE_URL", raising=False)
    config_path = tmp_path / "bad.json"
    config_path.write_text(json.dumps({"network": {"nope": 1}}), encoding="utf-8")
    assert main(["doctor", "--config", str(config_path), "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    config_check = next(
        check for check in payload["data"]["checks"] if check["name"] == "config"
    )
    assert config_check["status"] == "fail"


def test_backup_verify_missing_path(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    missing = tmp_path / "no-backup"
    assert main(["backup", "verify", str(missing), "--json"]) == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "backup_not_found"


def test_backup_restore_requires_yes(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    backup = tmp_path / "backup"
    backup.mkdir()
    target = tmp_path / "target"
    assert (
        main(
            [
                "backup",
                "restore",
                str(backup),
                "--data-dir",
                str(target),
                "--json",
            ]
        )
        == 6
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "confirmation_required"
    assert not target.exists()
