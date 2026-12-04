"""备份恢复的失败回滚：目录切换中断时不得留下半恢复状态。"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

import actant._internal.backup as backup_mod
from actant._internal.layout import (
    BACKUP_STORE_FILE,
    LMDB_DATA_FILE,
    STORE_DIR,
)


def test_restore_rolls_back_when_swap_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    backup = tmp_path / "backup"
    backup.mkdir()
    (backup / BACKUP_STORE_FILE).write_bytes(b"new-store")

    target = tmp_path / "data"
    (target / STORE_DIR).mkdir(parents=True)
    old_store = target / STORE_DIR / LMDB_DATA_FILE
    old_store.write_bytes(b"old-store")

    monkeypatch.setattr(
        backup_mod, "_verify_open", lambda _root: {"store": {}, "workflow_count": 0}
    )
    real_replace = os.replace
    calls = {"count": 0}

    def flaky_replace(src: str, dst: str) -> None:
        calls["count"] += 1
        if calls["count"] == 2:  # 第 1 次移走旧目录，第 2 次安装新目录时失败
            raise OSError("swap failed")
        real_replace(src, dst)

    monkeypatch.setattr(backup_mod.os, "replace", flaky_replace)

    with pytest.raises(OSError, match="swap failed"):
        backup_mod.restore_backup(str(backup), str(target), confirmed=True)

    assert old_store.read_bytes() == b"old-store"
    assert not list(target.glob(f"{STORE_DIR}.bak-*"))
