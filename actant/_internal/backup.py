"""离线备份校验与恢复。

布局来自核心 `_storage_layout()`；公开入口是
``Runtime.verify_backup()`` / ``Runtime.restore_backup()``，CLI 只负责参数解析
与输出格式。校验会启动一个临时 Runtime 实际打开 LMDB，避免只做文件存在性检查。
"""

from __future__ import annotations

import os
import shutil
import tempfile
import time
from typing import Any

from actant._internal.layout import (
    BACKUP_ORCHESTRATOR_FILE,
    BACKUP_STORE_FILE,
    IDENTITY_KEY_FILE,
    LMDB_DATA_FILE,
    ORCHESTRATOR_DIR,
    STORE_DIR,
)
from actant.exceptions import BackupError

BACKUP_VERIFY_TMP_PREFIX = "actant-backup-verify-"
RESTORE_STAGING_PREFIX = ".actant-restore-"
BACKUP_VERIFY_RUNTIME_NAME = "backup-verify"
OFFLINE_DISCOVERY_PRESET = "none"


def _open_offline_runtime(data_dir: str) -> Any:
    """在临时目录打开 Runtime，用于备份完整性校验（不参与 P2P）。"""
    from actant._internal.config import build_actant_config
    from actant._internal.runtime import Runtime
    from actant.actant import _NetworkConfig

    config = build_actant_config(
        network=_NetworkConfig(preset=OFFLINE_DISCOVERY_PRESET)
    )
    return Runtime(
        name=BACKUP_VERIFY_RUNTIME_NAME, data_dir=data_dir, config=config
    )


def _backup_entries(path: str) -> dict[str, dict[str, int]]:
    """列出备份目录中的 LMDB 文件与大小。"""
    entries: dict[str, dict[str, int]] = {}
    for name in (BACKUP_STORE_FILE, BACKUP_ORCHESTRATOR_FILE):
        file_path = os.path.join(path, name)
        if os.path.isfile(file_path):
            entries[name] = {"bytes": os.path.getsize(file_path)}
    return entries


def create_backup(data_dir: str, dest_dir: str) -> dict[str, Any]:
    """从 ``data_dir`` 创建备份目录；要求目标目录不存在或为空。

    通过临时 Runtime 打开 store 后调用 ``backup_data_dir``；同一 ``data_dir``
    不能被其他进程同时打开，因此调用方应先停止目标节点。
    """
    if not os.path.isdir(data_dir):
        raise BackupError(
            "data_dir_not_found",
            f"data_dir {data_dir!r} does not exist",
            hint="pass an existing --data-dir",
            not_found=True,
        )
    if os.path.exists(dest_dir):
        if not os.path.isdir(dest_dir):
            raise BackupError(
                "backup_destination_not_directory",
                f"backup destination {dest_dir!r} is not a directory",
            )
        if os.listdir(dest_dir):
            raise BackupError(
                "backup_destination_not_empty",
                f"backup destination {dest_dir!r} is not empty",
                hint="choose an empty directory or a new path",
            )
    runtime = _open_offline_runtime(data_dir)
    started = False
    try:
        runtime.start()
        started = True
        total = runtime.backup_data_dir(dest_dir)
    except Exception as e:  # 边界：LMDB 锁冲突 / 备份 IO 失败统一转可诊断错误
        raise BackupError(
            "backup_create_failed",
            f"failed to create backup from {data_dir!r}: {e}",
            hint="stop the target node first; only one process may open data_dir",
        ) from e
    finally:
        if started:
            runtime.stop()
    return {
        "ok": True,
        "data_dir": data_dir,
        "dest_dir": dest_dir,
        "bytes": total,
    }


def _inspect_backup(path: str) -> dict[str, dict[str, int]]:
    """校验备份目录的布局与最小完整性，不复制任何文件。"""
    if not os.path.isdir(path):
        raise BackupError(
            "backup_not_found",
            f"backup directory {path!r} not found",
            not_found=True,
        )
    entries = _backup_entries(path)
    if BACKUP_STORE_FILE not in entries:
        raise BackupError(
            "backup_incomplete",
            f"backup {path!r} is missing {BACKUP_STORE_FILE}",
            hint="create it with Runtime.backup_data_dir()",
        )
    if entries[BACKUP_STORE_FILE]["bytes"] == 0:
        raise BackupError(
            "backup_corrupt",
            f"backup {path!r} has an empty {BACKUP_STORE_FILE}",
        )
    return entries


def _copy_backup_files(path: str, root: str) -> None:
    """把备份文件铺成 Runtime 可打开的 data_dir 布局（唯一复制实现）。"""
    os.makedirs(os.path.join(root, STORE_DIR))
    shutil.copy2(
        os.path.join(path, BACKUP_STORE_FILE),
        os.path.join(root, STORE_DIR, LMDB_DATA_FILE),
    )
    orchestrator = os.path.join(path, BACKUP_ORCHESTRATOR_FILE)
    if os.path.isfile(orchestrator):
        os.makedirs(os.path.join(root, ORCHESTRATOR_DIR))
        shutil.copy2(
            orchestrator,
            os.path.join(root, ORCHESTRATOR_DIR, LMDB_DATA_FILE),
        )


def _verify_open(root: str) -> dict[str, Any]:
    """用临时 Runtime 实际打开 root 中的 LMDB，返回统计与工作流数。"""
    runtime = _open_offline_runtime(root)
    runtime.start()
    try:
        stats = runtime.storage_stats()
        workflows = runtime.list_workflows(include_archived=True)
        return {
            "store": {
                "entries": stats.entries,
                "used_bytes": stats.used_bytes,
                "file_bytes": stats.file_bytes,
                "map_size": stats.map_size,
            },
            "workflow_count": len(workflows),
        }
    finally:
        runtime.stop()


def verify_backup(path: str) -> dict[str, Any]:
    """校验备份布局，并用临时 Runtime 实际打开 LMDB。"""
    entries = _inspect_backup(path)
    temp_dir = tempfile.mkdtemp(prefix=BACKUP_VERIFY_TMP_PREFIX)
    try:
        _copy_backup_files(path, temp_dir)
        verified = _verify_open(temp_dir)
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)
    return {"ok": True, "path": path, "entries": entries, **verified}


def restore_backup(
    path: str, data_dir: str, *, confirmed: bool = False
) -> dict[str, Any]:
    """把备份恢复到 data_dir；保留 identity.key，旧 store 目录先改名。

    先复制到 data_dir 内的 staging 并实际打开校验，确认可用后才执行目录切换；
    切换任一步失败都会回滚已移动/安装的目录，避免半恢复状态。
    """
    if not confirmed:
        raise BackupError(
            "confirmation_required",
            "restore overwrites the target store; pass --yes to confirm",
        )
    entries = _inspect_backup(path)
    os.makedirs(data_dir, exist_ok=True)
    timestamp = time.strftime("%Y%m%d%H%M%S")
    suffix = f"{timestamp}-{os.getpid()}"
    staging = tempfile.mkdtemp(prefix=RESTORE_STAGING_PREFIX, dir=data_dir)
    moved: list[tuple[str, str]] = []
    installed: list[str] = []
    try:
        _copy_backup_files(path, staging)
        verified = _verify_open(staging)
        # 校验打开环境会生成 lock.mdb；它不属于备份内容，切换前移除，
        # 避免把校验期的锁文件带进恢复后的 data_dir。
        for env_dir in (STORE_DIR, ORCHESTRATOR_DIR):
            lock_file = os.path.join(staging, env_dir, "lock.mdb")
            if os.path.exists(lock_file):
                os.remove(lock_file)
        for name in (STORE_DIR, ORCHESTRATOR_DIR):
            target = os.path.join(data_dir, name)
            if os.path.exists(target):
                previous = f"{target}.bak-{suffix}"
                os.replace(target, previous)
                moved.append((target, previous))
        store_target = os.path.join(data_dir, STORE_DIR)
        os.replace(os.path.join(staging, STORE_DIR), store_target)
        installed.append(store_target)
        staged_orchestrator = os.path.join(staging, ORCHESTRATOR_DIR)
        if os.path.isdir(staged_orchestrator):
            orchestrator_target = os.path.join(data_dir, ORCHESTRATOR_DIR)
            os.replace(staged_orchestrator, orchestrator_target)
            installed.append(orchestrator_target)
    except BaseException:
        for target in reversed(installed):
            if os.path.exists(target):
                shutil.rmtree(target)
        for target, previous in reversed(moved):
            if os.path.exists(previous):
                os.replace(previous, target)
        raise
    finally:
        shutil.rmtree(staging, ignore_errors=True)

    restored = [os.path.join(data_dir, STORE_DIR, LMDB_DATA_FILE)]
    if os.path.isfile(
        os.path.join(data_dir, ORCHESTRATOR_DIR, LMDB_DATA_FILE)
    ):
        restored.append(
            os.path.join(data_dir, ORCHESTRATOR_DIR, LMDB_DATA_FILE)
        )
    return {
        "ok": True,
        "backup": path,
        "data_dir": data_dir,
        "restored": restored,
        "previous_store_dirs": [previous for _, previous in moved],
        "identity_preserved": os.path.exists(
            os.path.join(data_dir, IDENTITY_KEY_FILE)
        ),
        "verification": {
            "ok": True,
            "path": path,
            "entries": entries,
            **verified,
        },
    }

__all__ = ["restore_backup", "verify_backup"]
