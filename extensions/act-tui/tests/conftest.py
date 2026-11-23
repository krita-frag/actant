"""让未安装的 act-ext-service / act-ext-tui 包在仓库内可直接被 pytest 导入。"""

from __future__ import annotations

import sys
from pathlib import Path

_EXTENSIONS_ROOT = Path(__file__).resolve().parents[2]
for _name in ("act-service", "act-tui"):
    _pkg_root = _EXTENSIONS_ROOT / _name
    if str(_pkg_root) not in sys.path:
        sys.path.insert(0, str(_pkg_root))
