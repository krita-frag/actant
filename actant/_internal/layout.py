"""`data_dir` 布局的 Python 视图。

核心拥有的目录 / 文件名由 PyO3 `_storage_layout()` 返回，Python 只补充自己
写入的 `node_meta.json`。CLI 的备份校验 / 恢复与 `Runtime` 的元数据写入都从
这里取名字，避免同一布局在 Python 侧多处硬编码。
"""

from __future__ import annotations

from actant.actant import _storage_layout

_LAYOUT = _storage_layout()

STORE_DIR: str = _LAYOUT["store_dir"]
ORCHESTRATOR_DIR: str = _LAYOUT["orchestrator_dir"]
LMDB_DATA_FILE: str = _LAYOUT["lmdb_data_file"]
IDENTITY_KEY_FILE: str = _LAYOUT["identity_key_file"]
BACKUP_STORE_FILE: str = _LAYOUT["backup_store_file"]
BACKUP_ORCHESTRATOR_FILE: str = _LAYOUT["backup_orchestrator_file"]

#: Python Runtime 写入的离线节点元数据文件名。
NODE_META_FILE = "node_meta.json"

__all__ = [
    "BACKUP_ORCHESTRATOR_FILE",
    "BACKUP_STORE_FILE",
    "IDENTITY_KEY_FILE",
    "LMDB_DATA_FILE",
    "NODE_META_FILE",
    "ORCHESTRATOR_DIR",
    "STORE_DIR",
]
