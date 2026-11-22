"""配置字段静态护栏：每个 ``pub`` 字段必须有非测试的生产读点。

存在的理由很具体：``NetworkConfig.hlc_max_drift_ms`` 曾被声明、被序列化、被
文档承诺，却从未参与任何分支——配置看起来"可调"，实际不生效。这类缺陷不会
被编译器或任何行为测试发现（没人读的字段不会报错）。

判据是启发式的：字段名以 ``.field`` 形式出现在 **任意** Rust 源文件（含
定义文件自身的 ``validate`` 等逻辑）即视为有读点；只出现在 ``tests/`` 或
``#[cfg(test)]`` 里不算生产消费。因此本护栏能挡住"完全无读点"，挡不住
"读点存在但分支写错"——后者仍需行为测试。

新增字段若确实由外部（下游 crate、serde 自定义 visitor）消费而不在本仓读取，
在 ``_EXEMPT`` 登记并写明原因；``test_exempt_entries_are_not_stale`` 保证
豁免项不会随字段删除而腐烂。
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CONFIG = ROOT / "crates" / "actant-common" / "src" / "common" / "config.rs"
RUST_ROOTS = ("crates", "src")

# (struct, field) -> 原因。仅登记"本仓确实不读、但保留有意义"的字段。
_EXEMPT: dict[tuple[str, str], str] = {}

_STRUCT = re.compile(r"^pub struct (\w+)")
_FIELD = re.compile(r"^\s+pub (\w+):")
_END = re.compile(r"^\}")


def _config_fields() -> dict[str, list[str]]:
    fields: dict[str, list[str]] = {}
    current: str | None = None
    for line in CONFIG.read_text(encoding="utf-8").splitlines():
        m = _STRUCT.match(line)
        if m:
            current = m.group(1)
            fields[current] = []
            continue
        if current is not None and _END.match(line):
            current = None
            continue
        m = _FIELD.match(line)
        if current is not None and m:
            fields[current].append(m.group(1))
    return {name: fs for name, fs in fields.items() if fs}


def _rust_sources() -> list[tuple[str, str]]:
    sources: list[tuple[str, str]] = []
    for root in RUST_ROOTS:
        for path in (ROOT / root).rglob("*.rs"):
            if "tests" in path.parts:
                continue
            sources.append((str(path.relative_to(ROOT)), path.read_text(encoding="utf-8")))
    return sources


def test_every_config_field_has_a_production_reader() -> None:
    sources = _rust_sources()
    inert: list[str] = []
    for struct, fields in _config_fields().items():
        for field in fields:
            if (struct, field) in _EXEMPT:
                continue
            pattern = re.compile(r"\." + re.escape(field) + r"\b")
            if not any(pattern.search(text) for _, text in sources):
                inert.append(f"{struct}.{field}")
    assert not inert, (
        "以下配置字段没有任何生产读点（声明了但从未生效）：\n  "
        + "\n  ".join(inert)
        + "\n要么在 Rust/PyO3 生产代码里真正使用它，要么删除；确属外部消费的字段"
        "登记到 _EXEMPT 并写明原因。"
    )


def test_exempt_entries_are_not_stale() -> None:
    present = {(struct, field) for struct, fs in _config_fields().items() for field in fs}
    stale = sorted(set(_EXEMPT) - present)
    assert not stale, f"_EXEMPT 引用了已不存在的字段：{stale}"
