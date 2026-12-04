"""文档契约：公共 API 必须有 docstring，生成参考页必须与源码一致。"""

from __future__ import annotations

import inspect
import re
import subprocess
import sys
from pathlib import Path

import actant

ROOT = Path(__file__).resolve().parents[3]


def test_public_api_symbols_have_docstrings() -> None:
    missing: list[str] = []
    for name in actant.__all__:
        if name == "__version__":
            continue
        obj = getattr(actant, name)
        if not (inspect.isclass(obj) or inspect.isfunction(obj) or inspect.ismethod(obj)):
            continue
        if not inspect.getdoc(obj):
            missing.append(name)
    assert not missing, f"公共 API 缺少 docstring: {missing}"


def test_reference_pages_exist() -> None:
    expected = (
        "python-api.md",
        "pyo3-api.md",
        "configuration.md",
        "cli.md",
        "rust-api.md",
    )
    reference_dir = ROOT / "docs" / "reference"
    missing = [name for name in expected if not (reference_dir / name).is_file()]
    assert not missing, f"参考页缺失: {missing}"


def test_generated_reference_is_current() -> None:
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "gen_api_reference.py"), "--check"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_api_surface_snapshot_is_current() -> None:
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "api_surface.py"), "--check"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_source_doc_references_resolve() -> None:
    """源码注释里指向 docs/ 的路径（及其「小节名」）必须真实存在。

    注释只保留本地说法与文档指针，设计语义写在 `docs/`：指针失效等于把读者送到
    空处，比没有指针更糟。路径以仓库根为基准，按 `` `docs/xxx/yyy.md` 「小节名」 ``
    书写；小节名在目标文件里必须出现（防小节改名后指针静默漂移）。
    """
    # 路径与「小节」之间隔着路径的收尾反引号，必须允许它出现——否则正则只匹配
    # 到路径，小节名永远不被校验（门禁看起来绿，实际只查了文件存在）。
    pattern = re.compile(r"docs/[A-Za-z0-9_./-]+\.md`?\s*(?:「([^」]+)」)?")
    roots = [ROOT / "crates", ROOT / "src", ROOT / "actant"]
    broken: list[str] = []
    checked_sections = 0
    for base in roots:
        for path in base.rglob("*"):
            if path.suffix not in {".rs", ".py", ".pyi"} or not path.is_file():
                continue
            for match in pattern.finditer(path.read_text(encoding="utf-8")):
                raw = match.group(0)
                target = ROOT / raw.split("`")[0].split("「")[0].strip()
                if not target.is_file():
                    broken.append(f"{path.relative_to(ROOT)} -> {raw}")
                    continue
                section = match.group(1)
                if section:
                    checked_sections += 1
                    if section not in target.read_text(encoding="utf-8"):
                        broken.append(
                            f"{path.relative_to(ROOT)} -> {target.name} 缺少小节「{section}」"
                        )
    assert not broken, "注释指向了不存在的文档：\n" + "\n".join(sorted(set(broken)))
    # 金丝雀：小节校验一旦因正则退化而整体失效，这里立刻失败（阈值不是配额）。
    assert checked_sections >= 5, (
        f"只校验到 {checked_sections} 个带小节的指针，指针正则可能已不匹配实际写法"
    )


def test_architecture_doc_symbols_exist() -> None:
    """架构页用反引号标注的代码符号必须在仓库里真实存在。

    设计语义以 `docs/architecture/` 为主之后，这些页面承载的是「代码如何工作」；
    符号改名而页面不改时，读者按页面的名字去源码里找不到任何东西。此用例把
    「符号存在」变成机械约束，比只校验指针可达更靠前一层。

    白名单只容纳**不是符号**的反引号词：`build_time` 是分层表里的域标签，
    `StoreBackend` 出现在「不存在这个配置」的反例句子里。
    """
    allowlist = {"StoreBackend", "build_time"}
    symbol = re.compile(r"`([A-Za-z_][A-Za-z0-9_]*)`")
    pages = {
        path: path.read_text(encoding="utf-8")
        for path in (ROOT / "docs" / "architecture").glob("*.md")
    }
    corpus = "\n".join(
        path.read_text(encoding="utf-8", errors="ignore")
        for base in ("crates", "src", "actant", "tests", "extensions")
        for path in (ROOT / base).rglob("*")
        if path.is_file() and path.suffix in {".rs", ".py", ".pyi"}
    )
    broken: list[str] = []
    for page, text in pages.items():
        for match in symbol.finditer(text):
            name = match.group(1)
            if len(name) < 4 or name in allowlist:
                continue
            if not re.search(rf"(?<![A-Za-z0-9_]){re.escape(name)}(?![A-Za-z0-9_])", corpus):
                broken.append(f"{page.relative_to(ROOT)} -> `{name}`")
    assert not broken, "架构页引用了源码中不存在的符号：\n" + "\n".join(sorted(set(broken)))
    # 白名单不能腐烂：词已从页面上消失时，条目必须删掉。
    stale = [name for name in allowlist if not any(name in text for text in pages.values())]
    assert not stale, f"白名单条目已不在架构页出现，请删除：{stale}"


def test_workflow_config_defaults_match_rust() -> None:
    """`_ActantConfig` 属性说明里的 Rust 默认值必须与 `WorkflowConfig::default` 同源。

    `configuration.md` 的 `None` 是 Python 层「不覆盖」语义；真正的默认值在 Rust
    的 `Default` 实现里。此用例防止 .pyi 的说明与 Rust 默认值漂移。
    """
    import re

    config = (ROOT / "crates" / "actant-common" / "src" / "common" / "config.rs").read_text()
    block = config.split("impl Default for WorkflowConfig {", 1)[1].split("\n}", 1)[0]
    defaults: dict[str, str] = dict(re.findall(r"(\w+):\s*(\d+),", block))
    pyi = (ROOT / "actant" / "actant.pyi").read_text()

    # .pyi 属性名 → Rust 字段名（`max_history_events` 是跨语言别名）。
    aliases = {
        "completed_retention_count": "completed_retention_count",
        "max_history_events": "event_log_max_events_per_workflow",
        "persist_flush_interval_ms": "persist_flush_interval_ms",
        "state_poll_interval_ms": "state_poll_interval_ms",
    }
    for prop, rust_field in aliases.items():
        expected = defaults.get(rust_field)
        assert expected is not None, f"WorkflowConfig::default 缺少 {rust_field}"
        doc = re.search(rf"def {prop}\(self\)[^:]*:\s*\"\"\"([^\"]*)\"\"\"", pyi)
        assert doc is not None, f"_ActantConfig.{prop} 缺少默认值说明"
        assert f"Rust 默认 ``{expected}``" in doc.group(1), (
            f"{prop}: .pyi 写的是 {doc.group(1)!r}，Rust 默认是 {expected}"
        )


def test_default_pool_name_matches_rust() -> None:
    """缺省执行池名在 Rust 与 Python 两侧必须一致。

    池名同时是节点配额键与任务 claim 键；两侧字符串漂移会让未声明 ``pool=``
    的任务静默路由失败，因此在单元测试层锁死。
    """
    from actant._internal.pool import DEFAULT_POOL_NAME

    rust = (ROOT / "crates" / "actant-common" / "src" / "common" / "config.rs").read_text()
    match = re.search(r'pub const DEFAULT_WORKER_POOL: &str = "([^"]+)"', rust)
    assert match is not None, "config.rs 缺少 DEFAULT_WORKER_POOL"
    assert match.group(1) == DEFAULT_POOL_NAME, (
        f"Rust DEFAULT_POOL_NAME={match.group(1)!r} 与 Python {DEFAULT_POOL_NAME!r} 不一致"
    )


def test_failover_timing_defaults_match_docs() -> None:
    """`failover.md`「时间参数」表的默认值必须等于 `FailoverConfig::default`。

    这张表是运维唯一的时序来源（源码字段文档只给单位与约束）；`lease_duration_ms`
    的默认值由 `default_lease_duration_ms()` 提供，不是字面量。新增时序字段时
    表与实现必须一起改——集合不等即失败，而不是只比对已有行。
    """
    config = (ROOT / "crates" / "actant-common" / "src" / "common" / "config.rs").read_text()
    block = config.split("impl Default for FailoverConfig {", 1)[1].split("\n}", 1)[0]
    values = {k: int(v.replace("_", "")) for k, v in re.findall(r"(\w+):\s*([0-9_]+)", block)}
    helper = re.search(r"fn default_lease_duration_ms\(\) -> u64 \{\s*([0-9_]+)\s*\}", config)
    assert helper is not None, "未找到 default_lease_duration_ms 的字面量返回值"
    values["lease_duration_ms"] = int(helper.group(1).replace("_", ""))

    page = (ROOT / "docs" / "architecture" / "failover.md").read_text(encoding="utf-8")
    table = page.split("## 时间参数", 1)[1].split("## ", 1)[0]
    documented = {k: int(v) for k, v in re.findall(r"^\| `(\w+)` \| ([0-9]+) \|", table, re.M)}

    assert set(documented) == set(values), (
        f"文档表字段 {sorted(documented)} 与 FailoverConfig::default {sorted(values)} 不一致"
    )
    for field, doc_value in documented.items():
        assert doc_value == values[field], (
            f"{field}: failover.md 写 {doc_value}，Rust 默认 {values[field]}"
        )
