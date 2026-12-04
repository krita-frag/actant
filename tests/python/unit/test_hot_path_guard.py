"""热路径静态护栏：每任务 / 每消息路径不得出现动态分派与 GIL 附加。

性能边界靠结构守，不靠数值阈值：Rust 引擎的 runtime 源码只允许调用构造期冻结的
trait 句柄（一次 vtable 调用），不允许重新引入运行期 capability 动态分派
（查注册表、编解码、走 Actor 邮箱往返），也不允许在 tokio worker 上附加 GIL。

只禁**调用形态**，不禁类型名与网络帧序列化：``context.rs`` 合法持有
``CapabilityRuntime``（构造期已安装的 `perform_store` 直连不在禁止范围内），
热路径本来就用 postcard 编码帧。

扫描范围是 ``crates/actant-core/src/runtime/**/*.rs``，新增文件自动纳入；唯一
豁免是 ``capability.rs``——它是动态分派的实现本体，不是调用侧。
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

_HOT_PATH_ROOT = ROOT / "crates" / "actant-core" / "src" / "runtime"

#: 动态分派的实现本体，不在热路径调用侧。
_HOT_PATH_ALLOWLIST = {
    "crates/actant-core/src/runtime/capability.rs",
}

#: 必须被扫描覆盖的关键热路径文件（防止扫描根目录写错后假绿）。
_REQUIRED_HOT_FILES = (
    "crates/actant-core/src/runtime/workflow/worker.rs",
    "crates/actant-core/src/runtime/workflow/orchestrator/persistence.rs",
    "crates/actant-core/src/runtime/dispatcher.rs",
    "crates/actant-core/src/runtime/workflow/route.rs",
)

_FORBIDDEN_IN_HOT_PATH: tuple[tuple[str, str], ...] = (
    (r"CapabilityRuntime::(?:ask|perform|emit)", "运行期 capability 动态分派"),
    (r"\.(?:ask|perform|emit)::<", "capability turbofish 动态分派"),
    (r"\bcapability\.(?:ask|perform|emit)\(", "capability 方法动态分派"),
    (r"Python::(?:attach|try_attach|with_gil)", "PyO3 GIL 附加"),
)


def _hot_path_violations(text: str) -> list[str]:
    """返回文本中命中的动态分派形态标签。"""
    return [
        label for pattern, label in _FORBIDDEN_IN_HOT_PATH if re.search(pattern, text) is not None
    ]


def _hot_path_files() -> list[Path]:
    return sorted(_HOT_PATH_ROOT.rglob("*.rs"))


def test_hot_path_scan_covers_known_hot_files() -> None:
    scanned = {path.relative_to(ROOT).as_posix() for path in _hot_path_files()}
    missing = [rel for rel in _REQUIRED_HOT_FILES if rel not in scanned]
    assert not missing, f"热路径扫描未覆盖关键文件: {missing}"


def test_hot_path_allowlist_files_exist() -> None:
    for rel in _HOT_PATH_ALLOWLIST:
        assert (ROOT / rel).is_file(), f"热路径豁免文件不存在: {rel}"


def test_hot_path_files_do_not_dispatch_capabilities() -> None:
    for path in _hot_path_files():
        rel = path.relative_to(ROOT).as_posix()
        if rel in _HOT_PATH_ALLOWLIST:
            continue
        violations = _hot_path_violations(path.read_text(encoding="utf-8"))
        assert not violations, (
            f"{rel} 位于 Rust runtime，却出现 {violations}；"
            "该路径的实现必须构造期冻结为 trait 句柄"
        )


def test_scanner_sees_known_violations() -> None:
    """扫描器自检：正则写错导致恒返回空集合时必须在这里变红，而不是假绿。"""
    assert _hot_path_violations("self.capability.perform::<Store>(req).await")
    assert _hot_path_violations("CapabilityRuntime::emit(&ctx, ev).await")
    assert _hot_path_violations("Python::try_attach(|py| Ok(()))")
    assert _hot_path_violations("self.capability.emit(ev).await")
    assert not _hot_path_violations(
        "self.network.broadcast(TOPIC, bytes).await;\n"
        "let held: Arc<CapabilityRuntime> = runtime.clone();"
    )
