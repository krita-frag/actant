"""CLI 备份校验 / 恢复：真实 LMDB 备份与恢复路径。"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from actant import Runtime
from actant._internal.layout import (
    BACKUP_ORCHESTRATOR_FILE,
    BACKUP_STORE_FILE,
    IDENTITY_KEY_FILE,
    LMDB_DATA_FILE,
    ORCHESTRATOR_DIR,
    STORE_DIR,
)
from actant.cli import main
from actant.exceptions import BackupError


def test_backup_create_from_cli(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``actant backup create`` 从已停止的 data_dir 生成可校验备份。"""
    monkeypatch.setenv("ACTANT_DISCOVERY", "none")
    source = tmp_path / "create-source"
    runtime = Runtime(name="backup-create-source", data_dir=str(source))
    runtime.start()
    runtime.stop()

    backup = tmp_path / "cli-created"
    assert (
        main(
            [
                "backup",
                "create",
                str(backup),
                "--data-dir",
                str(source),
                "--json",
            ]
        )
        == 0
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["kind"] == "actant.backup.create"
    assert payload["data"]["ok"] is True
    assert payload["data"]["bytes"] > 0
    assert (backup / BACKUP_STORE_FILE).is_file()
    assert (backup / BACKUP_ORCHESTRATOR_FILE).is_file()


def test_backup_create_rejects_non_empty_destination(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ACTANT_DISCOVERY", "none")
    source = tmp_path / "create-source-nonempty"
    runtime = Runtime(name="backup-create-source-nonempty", data_dir=str(source))
    runtime.start()
    runtime.stop()

    backup = tmp_path / "occupied"
    backup.mkdir()
    (backup / "keep").write_text("x", encoding="utf-8")
    assert (
        main(
            [
                "backup",
                "create",
                str(backup),
                "--data-dir",
                str(source),
                "--json",
            ]
        )
        == 1
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "backup_destination_not_empty"


def test_backup_verify_and_restore_round_trip(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ACTANT_DISCOVERY", "none")
    source = tmp_path / "source"
    runtime = Runtime(name="backup-source", data_dir=str(source))
    runtime.start()
    try:
        # 共享布局常量必须与核心实际创建的目录 / 文件一致。
        assert (source / STORE_DIR / LMDB_DATA_FILE).is_file()
        assert (source / ORCHESTRATOR_DIR).is_dir()
        assert (source / IDENTITY_KEY_FILE).is_file()
        backup = tmp_path / "backup"
        runtime.backup_data_dir(str(backup))
    finally:
        runtime.stop()

    assert (backup / BACKUP_STORE_FILE).is_file()
    assert (backup / BACKUP_ORCHESTRATOR_FILE).is_file()

    api_verified = Runtime.verify_backup(backup)
    assert api_verified["ok"] is True

    api_target = tmp_path / "api-target"
    api_target.mkdir()
    with pytest.raises(BackupError, match="pass --yes"):
        Runtime.restore_backup(backup, api_target)
    api_restored = Runtime.restore_backup(
        backup, api_target, confirmed=True
    )
    assert api_restored["ok"] is True
    assert (api_target / STORE_DIR / LMDB_DATA_FILE).is_file()

    assert main(["backup", "verify", str(backup), "--json"]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["data"]["ok"] is True
    assert "store.mdb" in verified["data"]["entries"]

    target = tmp_path / "target"
    target.mkdir()
    assert (
        main(
            [
                "backup",
                "restore",
                str(backup),
                "--data-dir",
                str(target),
                "--yes",
                "--json",
            ]
        )
        == 0
    )
    restored = json.loads(capsys.readouterr().out)
    assert restored["data"]["ok"] is True
    assert (target / "store" / "data.mdb").is_file()
    assert restored["data"]["identity_preserved"] is False

    restored_runtime = Runtime(name="backup-restored", data_dir=str(target))
    restored_runtime.start()
    try:
        assert restored_runtime.health()["ready"] is True
    finally:
        restored_runtime.stop()


def test_backup_restore_without_yes_does_not_touch_target(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    backup = tmp_path / "empty-backup"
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
    assert not target.exists()
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"]["code"] == "confirmation_required"
