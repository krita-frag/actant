"""Rust↔pyi 配置面 parity 门禁。

`PyActantConfig` 等五个配置类的 `#[pyo3(get)]` 字段是运行时暴露面的唯一事实源；
`actant.pyi` 是手工维护的镜像。Rust 侧新增/改名字段而 pyi 未同步时
（历史案例：`broadcast_retry_*`），类型检查器不报错、api_surface 快照也不覆盖
「Rust 有而 pyi 无」方向——只有运行时实例能揭示差集。本测试以运行时对象为准，
双向断言：pyi 声明的 property 必须真实可读；运行时暴露的属性必须在 pyi 声明。
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from actant.actant import (
    _ActantConfig,
    _FailoverConfig,
    _GossipConfig,
    _NetworkConfig,
    _StoreConfig,
)

_PYI = Path(__file__).resolve().parents[3] / "actant" / "actant.pyi"

# 显式豁免：存在但刻意不出现在 pyi property 清单上的运行时属性（目前为空——
# 两面应当完全一致；保留豁免机制以容纳未来确有理由的例外）。
_EXEMPT: dict[str, set[str]] = {}

# pyi property → 运行时默认实例（默认构造必须成功，否则配置类本身坏了）。
_CASES: list[tuple[str, type, dict[str, object]]] = [
    ("_NetworkConfig", _NetworkConfig, {}),
    ("_FailoverConfig", _FailoverConfig, {}),
    ("_GossipConfig", _GossipConfig, {}),
    ("_StoreConfig", _StoreConfig, {}),
    # payload_signing_key 是必填项（空密钥静默禁用完整性保护，不允许隐省）。
    ("_ActantConfig", _ActantConfig, {"payload_signing_key": ""}),
]


def _pyi_properties() -> dict[str, set[str]]:
    """解析 actant.pyi，返回类名 → @property 名集合。"""
    tree = ast.parse(_PYI.read_text(encoding="utf-8"))
    result: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef):
            continue
        props: set[str] = set()
        for item in node.body:
            if isinstance(item, ast.FunctionDef) and item.decorator_list:
                for deco in item.decorator_list:
                    # pyi stub 中装饰器恒为 Name("property")。
                    if isinstance(deco, ast.Name) and deco.id == "property":
                        props.add(item.name)
        result[node.name] = props
    return result


def _runtime_attributes(obj: object) -> set[str]:
    """运行时暴露的数据属性（排除方法与 dunder）。"""
    attrs: set[str] = set()
    for name in dir(obj):
        if name.startswith("_"):
            continue
        if callable(getattr(obj, name)):
            continue
        attrs.add(name)
    return attrs


@pytest.mark.parametrize(
    ("pyi_class", "obj", "kwargs"),
    _CASES,
    ids=[name for name, *_ in _CASES],
)
def test_config_parity(
    pyi_class: str,
    obj: type,
    kwargs: dict[str, object],
) -> None:
    declared = _pyi_properties().get(pyi_class)
    assert declared is not None, f"pyi 中找不到 {pyi_class}"

    instance = obj(**kwargs)  # type: ignore[call-arg]
    exposed = _runtime_attributes(instance) - _EXEMPT.get(pyi_class, set())

    missing_in_pyi = exposed - declared
    stale_in_pyi = declared - exposed

    assert not missing_in_pyi, (
        f"{pyi_class}: Rust 暴露但 pyi 未声明的属性 {sorted(missing_in_pyi)}；"
        "请同步 actant.pyi（先读 docs/contributing 的 API 快照流程）"
    )
    assert not stale_in_pyi, (
        f"{pyi_class}: pyi 声明但运行时不存在的属性 {sorted(stale_in_pyi)}；"
        "字段已从 Rust 侧移除，请清理 pyi 与 docs/reference"
    )
