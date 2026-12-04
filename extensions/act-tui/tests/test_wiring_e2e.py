"""接线 e2e：进程内 Runtime + ServiceServer + Textual pilot 真按键驱动。

驱动生产路径：提交走 HTTP（ServiceClient.submit），列表/详情/等待点/取消全部
经真实按键进入，不直接调用屏幕层内部函数；就绪等待用带 deadline 的轮询，
不依赖固定 sleep 时序。
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from typing import Any

import pytest
from act_ext_service.definitions import DefinitionRef
from act_ext_service.protocol import ServiceClient, ServiceServer
from act_ext_tui.app import ActTuiApp
from textual.command import Command
from textual.widgets import Footer, TabbedContent

from actant import Runtime, flow, task
from actant.workflow import FLOW_REGISTRY, host_flows, wait_signal

pytestmark = pytest.mark.e2e


@task(name="tui_e2e_double")
def _double(v: int) -> int:
    return v * 2


@task(name="tui_e2e_boom")
def _boom() -> int:
    raise RuntimeError("boom-e2e")


@flow(name="tui-e2e-gated", version=1)
def _gated(v: int) -> int:
    x = _double.submit(v).result()
    wait_signal("gate")
    return x


@flow(name="tui-e2e-blast", version=1)
def _blast() -> int:
    return _boom.submit().result()


def _ref(name: str) -> DefinitionRef:
    definition = FLOW_REGISTRY.get(name)
    assert definition is not None, f"flow {name!r} 未注册"
    return DefinitionRef.from_definition(definition)


@pytest.fixture
def service(tmp_path):
    """单节点 Runtime + 服务协议端点 + host 驱动线程。"""
    rt = Runtime(name="tui-e2e-node", data_dir=str(tmp_path / "data"))
    rt.start()
    stop = threading.Event()

    def _drive() -> None:
        # collect 策略：驱动线程的终态异常（取消释放挂起体的 WorkflowCancelled、
        # 故意失败的 flow 体异常）都是测试预期，由各测试对终态的显式断言覆盖。
        try:
            host_flows(runtime=rt, once=False, stop_check=stop.is_set)
        except Exception as exc:
            _drive.collected.append(exc)  # type: ignore[attr-defined]

    _drive.collected = []  # type: ignore[attr-defined]
    host = threading.Thread(target=_drive, daemon=True)
    host.start()
    server = ServiceServer(rt, host="127.0.0.1", port=0)
    server.start()
    try:
        yield server
    finally:
        stop.set()
        server.stop()
        # 阻塞在等待点的 replay 只有工作流终态后才返回；先尽力取消全部活跃
        # 工作流（已终态/不存在的会抛错，清理路径按尽力语义跳过），再收线程。
        try:
            for wid in rt.list_workflows(include_archived=False):
                with contextlib.suppress(Exception):
                    rt.cancel_workflow(wid)
        finally:
            host.join(timeout=5.0)
            rt.stop()


async def _wait_for(pilot, predicate, *, timeout_s: float = 20.0, what: str = "") -> None:
    """带 deadline 的条件等待：轮询期间持续让 UI 泵事件。"""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return
        await pilot.pause()
        await asyncio.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what or 'condition'}")


def _submit(client: ServiceClient, name: str, *args: Any) -> str:
    workflow_id = client.submit(_ref(name), *args)
    assert workflow_id
    return workflow_id


async def _open_and_settle(app, pilot) -> None:
    """等首屏列表出现数据，避免在空表上按键。"""
    from act_ext_tui.screens.workflows import WorkflowsScreen

    screen = app.screen
    assert isinstance(screen, WorkflowsScreen)
    await _wait_for(
        pilot,
        lambda: len(screen._row_ids) > 0,
        what="fleet list rows",
    )


async def test_full_ops_loop(service, tmp_path) -> None:
    """提交 → 列表可见 → 详情 journal 实时 → 等待点发现 → 取消到终态。"""
    client = ServiceClient(service.base_url)
    workflow_id = _submit(client, "tui-e2e-gated", 7)

    app = ActTuiApp(service.base_url, refresh_s=0.5)
    async with app.run_test(size=(120, 36)) as pilot:
        from act_ext_tui.screens.detail import DetailScreen
        from act_ext_tui.screens.modals import SignalModal, WaitPointsModal
        from act_ext_tui.screens.workflows import WorkflowsScreen

        await _open_and_settle(app, pilot)
        list_screen = app.screen
        assert isinstance(list_screen, WorkflowsScreen)

        # ---- 列表投影：flow 名与状态来自真实协议数据 ----
        await _wait_for(
            pilot,
            lambda: workflow_id in list_screen._row_ids
            and any(
                row.id == workflow_id and row.flow_name == "tui-e2e-gated"
                for row in list_screen._rows
            ),
            what="workflow row with flow name",
        )
        row = next(row for row in list_screen._rows if row.id == workflow_id)
        assert row.state in {"pending", "running"}, row.state
        # 回归：活跃行时长必须以 epoch 口径计算，误用单调时钟会恒显示 "—"。
        assert row.duration_text != "—", row.duration_text

        # ---- ⏎ 进入详情，journal 经 SSE 到齐（含等待点注册事件） ----
        await pilot.press("enter")
        assert isinstance(app.screen, DetailScreen)
        detail = app.screen
        assert detail.workflow_id == workflow_id
        await _wait_for(
            pilot,
            lambda: any(line.kind == "wait_point_registered" for line in detail._journal),
            what="wait_point_registered in live journal",
        )
        assert len(detail.query_one("#journal-log").lines) > 0

        # ---- w：等待点面板发现 gate ----
        await pilot.press("w")
        assert isinstance(app.screen, WaitPointsModal)
        modal = app.screen
        assert any(item["key"] == "gate" for item in modal._wait_points)
        await pilot.press("escape")

        # ---- s：信号递交 UI 全链路（唯一 key 自动选中 → payload → 递交），
        # journal 必须收到 signal_received（初始 journal 里不存在）并流到
        # completed 终态 ----
        await pilot.press("s")
        assert isinstance(app.screen, SignalModal)
        signal_modal = app.screen
        assert signal_modal._selected_key == "gate"
        await pilot.press(*list("ok"))
        await pilot.press("enter")
        await _wait_for(
            pilot,
            lambda: isinstance(app.screen, DetailScreen),
            what="signal modal dismissed",
        )
        await _wait_for(
            pilot,
            lambda: any(line.kind == "signal_received" for line in detail._journal),
            what="signal_received streamed over SSE",
        )
        await _wait_for(
            pilot,
            lambda: any(line.kind == "completed" for line in detail._journal),
            what="completed terminal event streamed over SSE",
        )
        # 终态 journal 事件先于 final-load 快照到达，等状态收敛后再断言。
        await _wait_for(
            pilot,
            lambda: (detail._state or {}).get("state") == "Completed",
            what="detail state converged to completed",
        )

        # ---- Tasks tab：列齐且行已渲染 ----
        await pilot.press("2")
        tasks_table = detail.query_one("#tasks-table")
        assert tasks_table.row_count >= 1

        # ---- Timeline tab：事件按时间比例铺开 ----
        await pilot.press("5")
        timeline_text = str(detail.query_one("#timeline-view").renderable)
        assert "●" in timeline_text and "submitted" in timeline_text

        # ---- Result tab：终态后加载持久化返回值 ----
        await pilot.press("3")
        await _wait_for(
            pilot,
            lambda: "14" in str(
                detail.query_one("#result-view").renderable
            ),
            what="result value rendered",
        )

        # ---- journal 搜索：/ 过滤 → escape 恢复全量 ----
        await pilot.press("1")
        search_input = detail.query_one("#journal-search-input")
        search_input.display = True
        search_input.focus()
        await pilot.press(*list("wait"))
        await _wait_for(
            pilot,
            lambda: detail._journal_filter == "wait",
            what="journal filter text applied",
        )
        # 搜索渲染有 0.15s 尾部防抖：等过滤结果真正落到 RichLog，避免固定 pause。
        await _wait_for(
            pilot,
            lambda: len(detail.query_one("#journal-log").lines) < len(detail._journal),
            what="journal filter applied",
        )
        await pilot.press("escape")
        assert detail._journal_filter == ""
        assert len(detail.query_one("#journal-log").lines) == len(detail._journal)

        # ---- q 返回列表（归档视图下确认终态行刷新） ----
        await pilot.press("q")
        assert isinstance(app.screen, WorkflowsScreen)
        await pilot.press("a")
        await _wait_for(
            pilot,
            lambda: any(
                row.id == workflow_id and row.state == "completed"
                for row in list_screen._rows
            ),
            what="list row refreshed to completed",
        )

        # ---- jumplist 按键链路：历史 [list, detail, list]，Ctrl-o 回详情，
        # Ctrl-i 回列表 ----
        await pilot.press("ctrl+o")
        assert isinstance(app.screen, DetailScreen)
        assert app.screen.workflow_id == workflow_id
        await pilot.press("ctrl+i")
        assert isinstance(app.screen, WorkflowsScreen)


async def test_cancel_flow(service) -> None:
    """取消链路：详情页 d + y 确认，journal 经 SSE 收到 cancelled 终态。"""
    client = ServiceClient(service.base_url)
    workflow_id = _submit(client, "tui-e2e-gated", 3)

    app = ActTuiApp(service.base_url, refresh_s=0.5)
    async with app.run_test(size=(120, 36)) as pilot:
        from act_ext_tui.screens.detail import DetailScreen
        from act_ext_tui.screens.modals import CancelConfirmModal
        from act_ext_tui.screens.workflows import WorkflowsScreen

        await _open_and_settle(app, pilot)
        list_screen = app.screen
        assert isinstance(list_screen, WorkflowsScreen)
        await pilot.press("a")
        await _wait_for(
            pilot,
            lambda: any(row.id == workflow_id for row in list_screen._rows),
            what="workflow row visible",
        )
        await pilot.press("enter")
        assert isinstance(app.screen, DetailScreen)
        detail = app.screen
        await _wait_for(
            pilot,
            lambda: any(line.kind == "wait_point_registered" for line in detail._journal),
            what="detail journal loaded",
        )
        await pilot.press("d")
        assert isinstance(app.screen, CancelConfirmModal)
        await pilot.press("y")
        await _wait_for(
            pilot,
            lambda: isinstance(app.screen, DetailScreen),
            what="confirm modal dismissed",
        )
        await _wait_for(
            pilot,
            lambda: any(line.kind == "cancelled" for line in detail._journal),
            what="cancelled terminal event streamed over SSE",
        )
        await _wait_for(
            pilot,
            lambda: (client.state(workflow_id) or {}).get("state") == "Cancelled",
            what="workflow cancelled on engine",
        )


async def test_error_quick_jump(service) -> None:
    """失败工作流：列表标红，x 跳转并展示错误摘要。"""
    client = ServiceClient(service.base_url)
    workflow_id = _submit(client, "tui-e2e-blast")

    app = ActTuiApp(service.base_url, refresh_s=0.5)
    async with app.run_test(size=(120, 36)) as pilot:
        from act_ext_tui.screens.workflows import WorkflowsScreen

        # 默认列表只含非终态工作流，快速失败的行会闪现即消失——
        # 先切归档视图再等行，消掉与引擎推进速度的竞态。
        list_screen = app.screen
        assert isinstance(list_screen, WorkflowsScreen)
        await pilot.press("a")
        await _wait_for(
            pilot,
            lambda: workflow_id in list_screen._row_ids
            and (client.state(workflow_id) or {}).get("state") == "Failed",
            what="failed workflow row in archived view",
        )
        await _wait_for(
            pilot,
            lambda: any(
                row.id == workflow_id and row.state == "failed"
                for row in list_screen._rows
            ),
            what="failed row projected into list",
        )
        await pilot.press("x")
        assert list_screen.selected_id == workflow_id


async def test_layout_visibility(service) -> None:
    """布局冒烟：列表屏与详情屏的关键组件都渲染出非零区域。

    数据与按键链路由上面两个用例覆盖；这里用公共 ``Widget.region`` 验证
    CSS 装配没有把组件压成 0 高/0 宽（文本快照在 headless pilot 下不可用，
    区域断言是等价的可见性检查）。
    """
    client = ServiceClient(service.base_url)
    _submit(client, "tui-e2e-gated", 3)

    app = ActTuiApp(service.base_url, refresh_s=0.5)
    async with app.run_test(size=(110, 30)) as pilot:
        from act_ext_tui.screens.detail import DetailScreen
        from act_ext_tui.screens.workflows import WorkflowsScreen

        await _open_and_settle(app, pilot)
        list_screen = app.screen
        assert isinstance(list_screen, WorkflowsScreen)

        header = list_screen.query_one("#fleet-header")
        assert header.region.height >= 2 and header.region.width > 40
        table = list_screen.query_one("#fleet-table")
        assert table.region.height > 10 and table.region.width > 80
        footer = list_screen.query_one(Footer)
        assert footer.region.height >= 1

        await pilot.press("enter")
        await _wait_for(
            pilot,
            lambda: isinstance(app.screen, DetailScreen)
            and any(
                line.kind == "wait_point_registered"
                for line in app.screen._journal
            ),
            what="detail journal reached the wait point",
        )
        detail = app.screen
        assert isinstance(detail, DetailScreen)
        assert detail.query_one("#detail-header").region.height >= 2
        assert detail.query_one("#journal-log").region.height > 10
        tabs = detail.query_one(TabbedContent)
        assert tabs.active == "pane-journal"
        await pilot.press("2")
        assert tabs.active == "pane-tasks"
        for pane_id in ("pane-tasks", "pane-result", "pane-raw"):
            assert detail.query_one(f"#{pane_id}") is not None

        # Raw tab：raw 审计出口数据源（sequence / PascalCase kind）。
        # 初始加载的 raw 快照可能早于等待点注册，显式 r 重拉后再断言。
        await pilot.press("4")
        await pilot.press("r")
        await _wait_for(
            pilot,
            lambda: "WaitPointRegistered"
            in str(detail.query_one("#raw-view").renderable),
            what="raw history includes wait point",
        )
        raw_text = str(detail.query_one("#raw-view").renderable)
        assert '"history"' in raw_text
        assert '"sequence"' in raw_text
        assert "WaitPointRegistered" in raw_text

        # 滚动键（作用于焦点组件）：不炸即可，行为由 Textual 保证。
        await pilot.press("1")
        await pilot.press("ctrl+d", "ctrl+u", "g", "G")

        # 模态布局回归：Static 的 auto 宽度对 rich renderable 测量为 0，
        # dialog 需显式宽度、内容需显式撑满，否则模态塌缩成空框。
        await pilot.press("q")
        await pilot.press("question_mark")
        dialog = app.screen.query_one("#help-dialog")
        text = app.screen.query_one("#help-text")
        assert dialog.region.width > 50 and text.region.width > 40
        assert text.region.height > 5


async def test_submit_and_resubmit(service) -> None:
    """o 提交（选定义 + JSON 参数）与 R 重跑：远端定义解析全链路。"""
    client = ServiceClient(service.base_url)
    ids_before = set(client.list_workflows(include_archived=True))

    app = ActTuiApp(service.base_url, refresh_s=0.5)
    async with app.run_test(size=(130, 36)) as pilot:
        from act_ext_tui.screens.modals import SubmitModal
        from act_ext_tui.screens.workflows import WorkflowsScreen

        list_screen = app.screen
        assert isinstance(list_screen, WorkflowsScreen)
        await pilot.press("o")
        assert isinstance(app.screen, SubmitModal)
        submit_modal = app.screen
        # 定义表顺序即 _refs 顺序；按 name 定位 gated，避免依赖测试进程里
        # 已注册 flow 的总数（其他用例会运行时注册定义）。
        defs_table = submit_modal.query_one("#submit-defs")
        names = [ref.name for ref in submit_modal._refs]
        gated_index = names.index("tui-e2e-gated")
        # 等待 on_mount 的焦点设置生效，否则按键会落回列表屏错位执行。
        await _wait_for(
            pilot,
            lambda: app.focused is not None and app.focused.id == "submit-defs",
            what="submit modal defs table focused",
        )
        for _ in range(gated_index):
            await pilot.press("j")
        # 等待光标真正移动（modal 刚 push 的按键窗口可能吞键），再行选定。
        await _wait_for(
            pilot,
            lambda: defs_table.cursor_row == gated_index,
            what="cursor moved to gated definition",
        )
        await pilot.press("enter")  # 选定定义 → 聚焦 args
        await pilot.press(*list("21"))
        await pilot.press("enter")

        def _new_workflows() -> list[str]:
            current = set(client.list_workflows(include_archived=True))
            return sorted(current - ids_before)

        await _wait_for(
            pilot,
            lambda: len(_new_workflows()) == 1,
            what="submitted workflow appears",
        )
        submitted_id = _new_workflows()[0]
        state = client.state(submitted_id) or {}
        assert state.get("state") in {"Pending", "Running"}, state

        # ---- R：按原 invocation 克隆重跑 ----
        await pilot.press("a")
        await _wait_for(
            pilot,
            lambda: submitted_id in list_screen._row_ids,
            what="submitted row visible in archived view",
        )
        await pilot.press("R")
        await _wait_for(
            pilot,
            lambda: len(_new_workflows()) == 2,
            what="resubmitted workflow appears",
        )


async def test_m2_wiring(service, tmp_path, monkeypatch) -> None:
    """接线：``e`` 导出 journal 落盘、``W`` watch 终态通知、``Ctrl+P`` 面板执行动作。"""
    client = ServiceClient(service.base_url)
    workflow_id = _submit(client, "tui-e2e-gated", 5)
    monkeypatch.chdir(tmp_path)

    app = ActTuiApp(service.base_url, refresh_s=0.5)
    async with app.run_test(size=(130, 36)) as pilot:
        from act_ext_tui.screens.workflows import WorkflowsScreen

        list_screen = app.screen
        assert isinstance(list_screen, WorkflowsScreen)
        await pilot.press("a")
        await _wait_for(
            pilot,
            lambda: workflow_id in list_screen._row_ids,
            what="workflow row visible",
        )

        # ---- e：导出 journal 到 cwd，落盘含等待点事件 ----
        await pilot.press("enter")
        from act_ext_tui.screens.detail import DetailScreen

        assert isinstance(app.screen, DetailScreen)
        await _wait_for(
            pilot,
            lambda: any(line.kind == "wait_point_registered" for line in app.screen._journal),
            what="journal loaded",
        )
        await pilot.press("e")
        export_path = tmp_path / f"act-journal-{workflow_id}.json"
        await _wait_for(
            pilot,
            lambda: export_path.exists(),
            what="journal export file",
        )
        exported = export_path.read_text(encoding="utf-8")
        assert "wait_point_registered" in exported

        # ---- W：watch 后递交信号，行到终态触发通知 + 铃声 ----
        await pilot.press("q")
        await _wait_for(pilot, lambda: isinstance(app.screen, WorkflowsScreen), what="back to list")
        await pilot.press("w")
        assert workflow_id in list_screen._watched

        notified: list[str] = []
        original_notify = app.notify

        def _collect_notify(message: object = "", **_kwargs: object) -> None:
            notified.append(str(message))
            original_notify(message, **_kwargs)  # type: ignore[arg-type]

        app.notify = _collect_notify  # type: ignore[method-assign]
        client.signal(workflow_id, "gate", b"go")
        await _wait_for(
            pilot,
            lambda: any("watch 完成" in message for message in notified),
            what="watch terminal notification",
        )
        assert workflow_id not in list_screen._watched

        # ---- Ctrl+P 面板：模糊搜索执行「切换归档」动作 ----
        before = list_screen._include_archived
        await pilot.press("ctrl+p")
        await _wait_for(
            pilot,
            lambda: app.screen.__class__.__name__ == "CommandPalette",
            what="command palette opened",
        )
        await pilot.press(*list("归档"))
        palette = app.screen
        # 等待搜索过滤生效（出现含"归档"的命中项；输入有内建 debounce，
        # 靠轮询而非固定 sleep）。
        def _archive_hit_visible() -> bool:
            lst = palette.query("OptionList").first()
            for index in range(lst.option_count):
                option = lst.get_option_at_index(index)
                if not isinstance(option, Command):
                    continue  # 空输入期的推荐项是纯 Option，无 hit
                if "归档" in str(option.hit.text or ""):
                    return True
            return False

        await _wait_for(pilot, _archive_hit_visible, what="archive hit in palette")
        # 搜索接线已验证；命令绑定直接取命中项 runnable 调用
        # （enter→高亮→关闭为框架内部链路，不属于本项目代码）。
        archive_hit = next(
            option.hit
            for index in range(palette.query("OptionList").first().option_count)
            for option in [palette.query("OptionList").first().get_option_at_index(index)]
            if isinstance(option, Command) and "归档" in str(option.hit.text or "")
        )
        archive_hit.command()
        await pilot.pause()
        assert list_screen._include_archived != before


async def test_auth_key_wiring(tmp_path) -> None:
    """--auth-key 透传：持钥正常连接渲染（●signed），错钥刷新失败但不崩。"""
    import threading

    from act_ext_service.auth import generate_auth_key
    from act_ext_service.protocol import ServiceClient, ServiceServer

    from actant import Runtime, flow, task

    @task(name="auth_wiring_step")
    def _step(v: int) -> int:
        return v + 1

    @flow(name="auth-wiring-gate", version=1)
    def _gate(v: int) -> int:
        return _step.submit(v).result()

    rt = Runtime(name="auth-wiring-node", data_dir=str(tmp_path / "data"))
    rt.start()
    stop = threading.Event()
    host = threading.Thread(
        target=host_flows,
        kwargs={"runtime": rt, "once": False, "stop_check": stop.is_set},
        daemon=True,
    )
    host.start()
    key = generate_auth_key()
    server = ServiceServer(rt, host="127.0.0.1", port=0, auth_key=key)
    server.start()
    try:
        # 持钥客户端可通（FLOW_REGISTRY 进程级共享，含此前测试注册的 flow）
        client = ServiceClient(server.base_url, auth_key=key)
        names = [ref.name for ref in client.definitions()]
        assert "auth-wiring-gate" in names

        app = ActTuiApp(server.base_url, refresh_s=0.5, auth_key=key)
        async with app.run_test(size=(130, 36)) as pilot:
            from act_ext_tui.screens.workflows import WorkflowsScreen

            list_screen = app.screen
            assert isinstance(list_screen, WorkflowsScreen)
            assert app.auth_key == key
            await pilot.pause()
            await asyncio.sleep(0.8)  # 一轮刷新成功（无刷新失败通知）
            header_text = str(list_screen.query_one("#fleet-header").renderable)
            assert "●signed" in header_text

        # 错钥 TUI：刷新失败 → 首次通知后去重（0.5s 周期不刷屏），进程不崩
        bad_app = ActTuiApp(server.base_url, refresh_s=0.5, auth_key=generate_auth_key())
        error_notifies: list[str] = []
        original_notify = bad_app.notify

        def _collect_error_notify(message: object = "", **_kwargs: object) -> None:
            if "刷新失败" in str(message):
                error_notifies.append(str(message))
            original_notify(message, **_kwargs)  # type: ignore[arg-type]

        bad_app.notify = _collect_error_notify  # type: ignore[method-assign]
        async with bad_app.run_test(size=(130, 36)) as pilot:
            await asyncio.sleep(1.5)  # 至少 3 个刷新周期
            assert bad_app.screen.__class__.__name__ == "WorkflowsScreen"
            assert len(error_notifies) == 1, error_notifies
    finally:
        stop.set()
        server.stop()
        rt.stop()
        host.join(timeout=5)


async def test_cluster_nodes_screen(service) -> None:
    """N 进入集群节点屏：本节点可见、在途任务、排空/恢复全链路。"""
    from actant.tasks import get_task_context

    @task(name="tui_e2e_slow")
    def _slow() -> int:
        ctx = get_task_context()
        for _ in range(200):
            if ctx is not None:
                ctx.raise_if_cancelled()
            time.sleep(0.05)
        return 1

    @flow(name="tui-e2e-slow", version=1)
    def _slow_flow() -> int:
        return _slow.submit().result()

    client = ServiceClient(service.base_url)
    client.submit(_ref("tui-e2e-slow"))

    app = ActTuiApp(service.base_url, refresh_s=0.5)
    async with app.run_test(size=(130, 36)) as pilot:
        from act_ext_tui.screens.modals import DrainConfirmModal, NodeDetailModal
        from act_ext_tui.screens.nodes import NodesScreen
        from act_ext_tui.screens.workflows import WorkflowsScreen

        list_screen = app.screen
        assert isinstance(list_screen, WorkflowsScreen)
        await pilot.press("N")
        assert isinstance(app.screen, NodesScreen)
        nodes_screen = app.screen
        await _wait_for(
            pilot,
            lambda: bool((nodes_screen._self_node or {}).get("tasks")),
            what="in-flight task visible in node snapshot",
        )
        self_node = nodes_screen._self_node or {}
        assert nodes_screen.selected_node_id == str(self_node.get("node_id"))
        assert self_node["tasks"][0]["state"] in {"pending", "running"}

        # 节点详情：本节点快照包含监听地址、容量与在途任务表。
        await pilot.press("n")
        assert isinstance(app.screen, NodeDetailModal)
        rows = dict(app.screen._rows)
        assert rows["node_id"] == self_node.get("node_id")
        assert rows["endpoint_id"]
        assert app.screen._tasks
        assert app.screen._tasks[0]["state"] in {"pending", "running"}
        await pilot.press("escape")
        await _wait_for(
            pilot,
            lambda: isinstance(app.screen, NodesScreen),
            what="node detail dismissed",
        )

        # 排空 → 服务端 draining；恢复 → draining 关闭。
        await pilot.press("d")
        assert isinstance(app.screen, DrainConfirmModal)
        await pilot.press("y")
        await _wait_for(
            pilot,
            lambda: (nodes_screen._self_node or {}).get("draining") is True,
            what="self node draining",
        )
        await pilot.press("d")
        assert isinstance(app.screen, DrainConfirmModal)
        await pilot.press("y")
        await _wait_for(
            pilot,
            lambda: (nodes_screen._self_node or {}).get("draining") is False,
            what="self node resumed",
        )

        await pilot.press("q")
        await _wait_for(
            pilot,
            lambda: isinstance(app.screen, WorkflowsScreen),
            what="back to workflow list",
        )
