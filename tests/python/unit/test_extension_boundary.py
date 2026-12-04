"""扩展包只能依赖核心公共 API，不得导入绑定壳或内部实现。

扩展（act-service / act-tui / act-ext-testkit）是第 3 层消费者：它们只应使用
``actant`` 的公共命名空间（``actant.workflow`` / ``actant.tasks`` /
``actant.exceptions`` / ``actant.ext``）或文档明示可用的 PyO3 绑定壳
``actant.actant``。导入 ``actant._internal`` 会把上层钉死在内部布局上，使核心
演进变成破坏性变更。
"""

from __future__ import annotations

import ast
import os
import subprocess
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[3]
_EXTENSIONS_ROOT = _ROOT / "extensions"
_CORE_ROOT = _ROOT / "actant"
_FORBIDDEN_MODULES = ("actant._internal",)


def _is_forbidden(module: str) -> bool:
    return any(
        module == forbidden or module.startswith(f"{forbidden}.")
        for forbidden in _FORBIDDEN_MODULES
    )


def _violations(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: list[str] = []
    for node in ast.walk(tree):
        names: list[str] = []
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module]
        for name in names:
            if _is_forbidden(name):
                rel = path.relative_to(_EXTENSIONS_ROOT)
                found.append(f"{rel}:{node.lineno}: {name}")
    return found


def test_extensions_import_only_public_api() -> None:
    violations: list[str] = []
    for path in sorted(_EXTENSIONS_ROOT.glob("*/**/*.py")):
        if "tests" in path.parts:
            continue
        violations.extend(_violations(path))
    assert not violations, (
        "扩展包不得导入 actant._internal；请改用公共命名空间：\n"
        + "\n".join(violations)
    )


def _module_level_imports(path: Path) -> list[str]:
    """只收集导入期会执行的 import；函数体内的延迟导入不算。"""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: list[str] = []

    def walk(node: ast.AST) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if isinstance(child, ast.Import):
                found.extend(alias.name for alias in child.names)
            elif isinstance(child, ast.ImportFrom) and child.level == 0 and child.module:
                found.append(child.module)
            else:
                walk(child)

    walk(tree)
    return found


def test_core_does_not_import_extensions_at_module_level() -> None:
    """核心包不得在导入期拉入 extensions/ 下的可选扩展。"""
    violations: list[str] = []
    for path in sorted(_CORE_ROOT.rglob("*.py")):
        for name in _module_level_imports(path):
            if name == "act_ext_service" or name.startswith("act_ext_service."):
                violations.append(f"{path.relative_to(_ROOT)}: {name}")
            if name == "act_ext_tui" or name.startswith("act_ext_tui."):
                violations.append(f"{path.relative_to(_ROOT)}: {name}")
    assert not violations, (
        "核心包只能在函数体内延迟导入扩展；发现导入期依赖：\n"
        + "\n".join(violations)
    )


def test_import_core_does_not_load_extensions() -> None:
    """独立进程导入核心包时，扩展模块不得进入 sys.modules。"""
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [
            str(_EXTENSIONS_ROOT / "act-service"),
            str(_EXTENSIONS_ROOT / "act-tui"),
            env.get("PYTHONPATH", ""),
        ]
    )
    code = (
        "import sys, actant; "
        "print(','.join(sorted(m for m in sys.modules if m.startswith('act_ext_'))))"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        text=True,
        capture_output=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "", result.stdout
