"""jumplist 纯逻辑单测（vim 语义：visit 截断前进历史，back/forward 移动位置）。"""

from __future__ import annotations

import pytest
from act_ext_tui.app import _JumpList

pytestmark = pytest.mark.unit


def test_initial_state_has_list_and_no_back() -> None:
    jumps = _JumpList()
    assert jumps.back() is None
    assert jumps.forward() is None


def test_visit_and_back_forward_roundtrip() -> None:
    jumps = _JumpList()
    jumps.visit(("detail", "wf_1"))
    assert jumps.back() == ("list", None)
    assert jumps.forward() == ("detail", "wf_1")
    assert jumps.forward() is None  # 前进耗尽
    assert jumps.back() == ("list", None)


def test_visit_truncates_forward_history() -> None:
    jumps = _JumpList()
    jumps.visit(("detail", "wf_1"))
    assert jumps.back() == ("list", None)  # pos=0
    jumps.forward()  # pos=1 (detail wf_1)
    jumps.visit(("detail", "wf_2"))  # 手动导航截断
    # 此时历史 [list, detail wf_1, detail wf_2]，pos=2
    assert jumps.back() == ("detail", "wf_1")
    assert jumps.back() == ("list", None)
    assert jumps.forward() == ("detail", "wf_1")
    assert jumps.forward() == ("detail", "wf_2")
    assert jumps.forward() is None


def test_visit_same_location_is_noop() -> None:
    jumps = _JumpList()
    jumps.visit(("detail", "wf_1"))
    jumps.visit(("detail", "wf_1"))  # 连续相同位置不追加
    assert jumps.back() == ("list", None)
    assert jumps.back() is None


def test_back_at_origin_stays() -> None:
    jumps = _JumpList()
    jumps.visit(("detail", "wf_1"))
    assert jumps.back() == ("list", None)
    assert jumps.back() is None  # 不越界
    assert jumps.forward() == ("detail", "wf_1")  # 位置未被破坏
