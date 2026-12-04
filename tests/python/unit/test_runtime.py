from __future__ import annotations

import os
import shutil
import tempfile

import pytest

import actant
from actant import Runtime
from actant._internal.context import get_current_runtime, use_runtime
from actant._internal.tasks.result import Future
from actant.actant import _NetworkConfig
from actant.capabilities import TaskEvent
from actant.effects import ask
from actant.exceptions import ConfigError, InvalidStateError


def _endpoint_id() -> str:
    """生成一个语法合法的 iroh endpoint id（用自动临时目录的独立节点）。"""
    rt = Runtime()
    rt.start()
    try:
        return rt.peer_id
    finally:
        rt.stop()


class TestRuntimeLifecycle:
    def test_runtime_starts_and_stops(self):
        rt = Runtime()
        assert not rt._started
        rt.start()
        assert rt._started
        assert get_current_runtime() is rt
        rt.stop()
        assert not rt._started
        assert get_current_runtime() is None

    def test_default_node_id_is_endpoint_id(self):
        """未显式命名时 node_id 取持久身份 endpoint id，避免集群内重名。"""
        rt = Runtime()
        rt.start()
        try:
            assert rt.node_id == rt.peer_id
        finally:
            rt.stop()

    def test_explicit_name_is_kept(self):
        rt = Runtime(name="node-a")
        rt.start()
        try:
            assert rt.node_id == "node-a"
        finally:
            rt.stop()

    def test_runtime_context_manager(self):
        with Runtime() as rt:
            assert get_current_runtime() is rt
        assert get_current_runtime() is None

    def test_use_runtime_restores_previous(self):
        rt1 = Runtime().start()
        rt2 = Runtime()
        with use_runtime(rt2):
            assert get_current_runtime() is rt2
        assert get_current_runtime() is rt1
        rt1.stop()

    def test_runtime_accepts_worker_convenience_params(self):
        """验证 worker 便捷参数能构造 _ActantConfig。"""
        rt = Runtime(
            max_concurrent_tasks=4,
            default_task_timeout_ms=60000,
            drain_timeout_secs=60,
            remote_fallback_delay_ms=1000,
            scheduler="fifo",
        )
        assert rt._config is not None
        assert rt._config.max_concurrent_tasks == 4
        assert rt._config.default_task_timeout_ms == 60000
        assert rt._config.drain_timeout_secs == 60
        assert rt._config.remote_fallback_delay_ms == 1000
        assert rt._config.scheduler == "fifo"

    def test_runtime_config_param_takes_precedence(self):
        """config 与便捷参数互斥：同时给出显式拒绝而非静默忽略。"""
        from actant.actant import _ActantConfig

        cfg = _ActantConfig(payload_signing_key="", max_concurrent_tasks=8)
        with pytest.raises(InvalidStateError, match="mutually exclusive"):
            Runtime(config=cfg, max_concurrent_tasks=2)

    def test_runtime_no_params_uses_test_config(self):
        rt = Runtime()
        # 无参数时 _build_config 仍会构造一个 _ActantConfig，临时 data_dir
        # 使用 preset="none" 避免测试受 P2P 发现抖动影响。
        assert rt._config is not None
        assert rt._config.network.preset == "none"


class TestLayerRegistration:
    def test_builtin_layer_empty_by_default(self):
        rt = Runtime()
        assert len(rt.handlers("Store")) == 0

    def test_chain_appends_handler(self):
        rt = Runtime()
        rt.layer("MyRouter", kind="ask").chain(lambda ctx: "node-a")
        assert len(rt.handlers("MyRouter")) == 1

    def test_custom_capability_requires_kind(self):
        rt = Runtime()
        with pytest.raises(ValueError, match="requires explicit kind"):
            rt.layer("MyCap")

    def test_custom_capability_register_and_call(self):
        rt = Runtime()
        rt.layer("MyCap", "perform").chain(lambda req: f"handled:{req}")
        with rt:
            assert actant.perform("MyCap", "input") == "handled:input"


class TestAskSemantics:
    def test_ask_returns_first_non_none_in_reverse_order(self):
        rt = Runtime()
        rt.layer("MyRouter", "ask").chain(lambda ctx: None)
        rt.layer("MyRouter").chain(lambda ctx: "low-priority")
        rt.layer("MyRouter").chain(lambda ctx: "high-priority")
        with rt:
            result = ask("MyRouter", {"task_name": "t", "local_node": "local"})
            assert result == "high-priority"

    def test_ask_returns_none_when_all_abstain_on_custom_capability(self):
        rt = Runtime()
        rt.layer("CustomAsk", "ask").chain(lambda ctx: None)
        with rt:
            assert ask("CustomAsk", "input") is None

    def test_ask_returns_none_when_python_only_capability_abstains(self):
        """自定义 ask capability 无 Rust fallback，handler 全弃权时返回 None。"""
        rt = Runtime()
        rt.layer("MyRouter", "ask").chain(lambda ctx: None)
        with rt:
            assert ask("MyRouter", {"task_name": "t", "local_node": "fallback"}) is None

    def test_default_constructor_does_not_register_policy_handlers(self):
        rt = Runtime()
        assert "Routing" not in rt.capabilities


class TestPerformSemantics:
    def test_perform_calls_last_handler(self):
        rt = Runtime()
        rt.layer("Codec", "perform").chain(lambda req: b"first")
        rt.chain("Codec", lambda req: b"last")
        with rt:
            assert actant.perform("Codec", {"op": "dump"}) == b"last"

    def test_perform_raises_when_no_handlers_on_custom_capability(self):
        rt = Runtime()
        rt.layer("CustomPerform", "perform")  # 注册 capability，但不附加 handler
        with pytest.raises(RuntimeError, match="has no handlers"), rt:
            actant.perform("CustomPerform", "x")


class TestEmitSemantics:
    def test_emit_calls_all_handlers(self):
        rt = Runtime()
        called: list = []
        rt.layer("TaskLifecycle").chain(lambda e: called.append(1))
        rt.layer("TaskLifecycle").chain(lambda e: called.append(2))
        with rt:
            actant.emit("TaskLifecycle", TaskEvent(kind="started", task_id="t"))
        assert called == [1, 2]

    def test_emit_continues_after_handler_failure(self):
        rt = Runtime()
        called: list = []
        rt.layer("TaskLifecycle").chain(lambda e: (_ for _ in ()).throw(RuntimeError("boom")))
        rt.layer("TaskLifecycle").chain(lambda e: called.append("ok"))
        with rt:
            actant.emit("TaskLifecycle", TaskEvent(kind="started", task_id="t"))
        assert called == ["ok"]


class TestEffectKindValidation:
    def test_ask_rejects_non_ask_capability(self):
        rt = Runtime()
        rt.layer("CustomPerform", "perform").chain(lambda x: x)
        with pytest.raises(RuntimeError, match="not 'ask'"), rt:
            ask("CustomPerform", "x")

    def test_perform_rejects_non_perform_capability(self):
        rt = Runtime()
        rt.layer("CustomAsk", "ask").chain(lambda x: x)
        with pytest.raises(RuntimeError, match="not 'perform'"), rt:
            actant.perform("CustomAsk", "x")


class TestRuntimeCleanup:
    def test_stop_is_idempotent_for_temp_data_dir(self):
        """重复 stop() 不应因临时 data_dir 已清理而报错。"""
        rt = Runtime()
        data_dir = rt._data_dir
        assert data_dir is not None
        rt.start()
        rt.stop()
        assert not rt._started
        assert not os.path.exists(data_dir)
        rt.stop()  # 幂等，不应抛 FileNotFoundError
        assert not os.path.exists(data_dir)

    def test_user_data_dir_not_cleaned(self):
        """用户显式传入的 data_dir 不应被 Runtime 清理。"""
        data_dir = tempfile.mkdtemp()
        try:
            rt = Runtime(data_dir=data_dir)
            rt.start()
            rt.stop()
            assert os.path.exists(data_dir)
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_temp_data_dir_cleaned_even_when_shutdown_fails(self):
        """shutdown 失败不得留下 Runtime 自建的临时 data_dir。

        清理是 stop() 的既定职责；失败路径正是最需要清理的场景（否则每次
        异常退出都在临时目录里留一份 LMDB）。
        """
        rt = Runtime()
        data_dir = rt._data_dir
        rt.start()

        class _Boom:
            def shutdown(self) -> None:
                raise RuntimeError("shutdown boom")

        rt._rust_core = _Boom()
        with pytest.raises(RuntimeError, match="shutdown boom"):
            rt.stop()

        assert not rt._started
        assert not os.path.exists(data_dir)


class TestRuntimeStartRollback:
    """start() 在 serve() 之后失败时必须整体回滚。"""

    def test_failed_serve_does_not_leave_started_state(self, monkeypatch):
        rt = Runtime()
        data_dir = rt._data_dir

        def boom(_self):
            raise RuntimeError("serve boom")

        monkeypatch.setattr(Runtime, "_serve", boom)
        with pytest.raises(RuntimeError, match="serve boom"):
            rt.start()

        assert not rt._started, "启动失败不能留下 _started=True"
        assert rt._rust_core is None
        assert rt._event_grouper is None
        assert rt._terminal is None
        assert get_current_runtime() is None

        # 回滚后重新启动必须干净成功（后台线程不得残留）。
        monkeypatch.undo()
        rt.start()
        try:
            assert rt._started
        finally:
            rt.stop()
        assert not os.path.exists(data_dir)


class TestRuntimeProduction:
    """生产级 Runtime 工厂的契约测试。"""

    def test_production_rejects_empty_signing_key(self):
        with pytest.raises(ConfigError, match="payload_signing_key"):
            Runtime.production(payload_signing_key="", data_dir="/tmp/unused")

    def test_production_rejects_empty_data_dir(self):
        with pytest.raises(ConfigError, match="data_dir"):
            Runtime.production(payload_signing_key="secret", data_dir="")

    def test_production_rejects_empty_allowlist(self):
        """空 allowlist（开放成员身份）在生产语义下必须拒启。"""
        with pytest.raises(ConfigError, match="allowed_peer_ids"):
            Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=tempfile.mkdtemp(),
            )

    def test_production_enforces_require_payload_signing(self):
        """production() 必须设置 require_payload_signing=True。"""
        data_dir = tempfile.mkdtemp()
        try:
            rt = Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=data_dir,
                network=_NetworkConfig(allowed_peer_ids=[_endpoint_id()]),
            )
            assert rt._config is not None
            assert rt._config.require_payload_signing is True
            assert rt._config.payload_signing_key == "cluster-shared-secret"
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_production_enforces_signed_heartbeats(self):
        """production() 必须强制心跳节点记录签名。"""
        data_dir = tempfile.mkdtemp()
        try:
            rt = Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=data_dir,
                network=_NetworkConfig(allowed_peer_ids=[_endpoint_id()]),
            )
            assert rt._config is not None
            assert rt._config.network.require_signed_records is True
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_production_does_not_mutate_caller_network_config(self):
        """强制签名必须作用在副本上。

        同一份 ``_NetworkConfig`` 可能被多个 Runtime 共用；就地置位会把它永久
        改掉，后续以非生产方式启动的实例也会被带上强制签名。
        """
        data_dir = tempfile.mkdtemp()
        network = _NetworkConfig(allowed_peer_ids=[_endpoint_id()])
        assert network.require_signed_records is False
        try:
            rt = Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=data_dir,
                network=network,
            )
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)

        assert network.require_signed_records is False, "调用方传入的配置被就地改写"
        assert rt._config.network.require_signed_records is True

    def test_production_rejects_whitespace_in_allowlist(self):
        """白名单元素是节点身份字符串；含空白/空条目属于配置笔误，启动即失败。"""
        data_dir = tempfile.mkdtemp()
        rt = Runtime.production(
            payload_signing_key="cluster-shared-secret",
            data_dir=data_dir,
            network=_NetworkConfig(allowed_peer_ids=["node a"]),
        )
        try:
            with pytest.raises(ConfigError, match="allowed_peer_ids"):
                rt.start()
        finally:
            rt.stop()
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_production_accepts_plain_node_names_in_allowlist(self):
        """任意非空身份字符串都是合法白名单元素——自定义 fabric 的节点名同样可用。"""
        data_dir = tempfile.mkdtemp()
        rt = Runtime.production(
            payload_signing_key="cluster-shared-secret",
            data_dir=data_dir,
            network=_NetworkConfig(allowed_peer_ids=["node-a", "node-b"]),
        )
        try:
            rt.start()
        finally:
            rt.stop()
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_production_has_no_name_parameter(self):
        """生产模式 node_id 取持久身份：不接受 ``name`` 参数，传入即 TypeError。

        守卫防止重新引入 name——生产模式 node_id 必须取自持久身份
        （endpoint id），保证跨重启稳定且与传输层身份一致，可登记进
        allowed_peer_ids。
        """
        with pytest.raises(TypeError, match="name"):
            Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=tempfile.mkdtemp(),
                name="node-a",
            )

    def test_production_persists_identity_key(self):
        """节点身份密钥持久化于 data_dir/identity.key，endpoint id 跨重启稳定。"""
        data_dir = tempfile.mkdtemp()
        try:
            with Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=data_dir,
                network=_NetworkConfig(allowed_peer_ids=[_endpoint_id()]),
            ) as rt:
                assert rt._started
                identity_path = os.path.join(data_dir, "identity.key")
                assert os.path.exists(identity_path)
                peer_id_first = rt.peer_id
            with Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=data_dir,
                network=_NetworkConfig(allowed_peer_ids=[_endpoint_id()]),
            ) as rt2:
                # 同一 data_dir 重启 → 同一 endpoint id（白名单因此可维护）
                assert rt2.peer_id == peer_id_first
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)

    def test_production_starts_and_stops_cleanly(self):
        """production() 创建的 Runtime 应能正常 start/stop。"""
        data_dir = tempfile.mkdtemp()
        try:
            with Runtime.production(
                payload_signing_key="cluster-shared-secret",
                data_dir=data_dir,
                network=_NetworkConfig(allowed_peer_ids=[_endpoint_id()]),
            ) as rt:
                assert rt._started
                assert get_current_runtime() is rt
            assert get_current_runtime() is None
            # 用户显式 data_dir 不应被清理
            assert os.path.exists(data_dir)
        finally:
            shutil.rmtree(data_dir, ignore_errors=True)


class TestNetworkPresetSelection:
    """网络 preset 选择：仅内部自动生成的临时 data_dir 才禁用 P2P。"""

    def test_auto_data_dir_uses_none_preset(self):
        rt = Runtime()
        assert rt._owns_data_dir is True
        assert rt._config is not None
        assert rt._config.network.preset == "none"

    def test_explicit_temp_data_dir_keeps_local_preset(self, tmp_path):
        """显式传入系统临时目录下的 data_dir 不再被嗅探改写为 preset="none"。"""
        data_dir = tmp_path / "actant-data"
        rt = Runtime(data_dir=str(data_dir))
        assert rt._owns_data_dir is False
        assert rt._config is not None
        assert rt._config.network.preset == "local"

    def test_explicit_data_dir_outside_tempdir_keeps_local_preset(self, tmp_path):
        rt = Runtime(data_dir=str(tmp_path / "prod-data"))
        assert rt._config is not None
        assert rt._config.network.preset == "local"


class TestCancelTask:
    """``Runtime.cancel_task`` 与 ``Future.cancel`` 共用同一份取消协议。"""

    def test_cancel_task_logs_warning_when_rust_cancel_fails(self, caplog):
        import logging

        class _BoomCore:
            def cancel_task(self, task_id: str, force_after_ms: int = 0) -> None:
                raise RuntimeError("rust cancel exploded")

        rt = Runtime()
        rt._rust_core = _BoomCore()
        handle = Future("t-1")
        rt._tasks["t-1"] = handle
        with caplog.at_level(logging.WARNING, logger="actant.runtime"):
            assert rt.cancel_task("t-1") is True
        assert any(
            "cancel_task failed for" in rec.message for rec in caplog.records
        )
        # 取消失败不阻断其余步骤：预取消标记与占位终态照常生效。
        assert rt._is_cancelled("t-1")
        assert handle.state == "cancelled"

    def test_cancel_task_on_flow_task_broadcasts_over_p2p(self):
        """按 id 取消 flow 任务必须广播 P2P，否则远端 Worker 会继续执行。"""

        class _RecordingCore:
            def __init__(self) -> None:
                self.cancelled: list[str] = []
                self.broadcast: list[tuple[str, str]] = []

            def cancel_task(self, task_id: str, force_after_ms: int = 0) -> None:
                self.cancelled.append(task_id)

            def broadcast_cancel(self, task_id: str, workflow_id: str) -> None:
                self.broadcast.append((task_id, workflow_id))

        rt = Runtime()
        core = _RecordingCore()
        rt._rust_core = core
        rt._tasks["t-1"] = Future("t-1", workflow_id="wf-1")
        assert rt.cancel_task("t-1") is True
        assert core.cancelled == ["t-1"]
        assert core.broadcast == [("t-1", "wf-1")]

    def test_cancel_task_unknown_id_returns_false(self):
        """不存在的任务不触碰 Rust：没有句柄就没有取消语义。"""
        rt = Runtime()
        assert rt.cancel_task("missing") is False
        assert not rt._is_cancelled("missing")


class TestResultFrameClassification:
    """结果帧分类必须把**任何**解码异常转成失败终态。

    解码失败若逃出结果回调，Rust 结果泵会丢弃该次事件，句柄与编排工作流
    永久停在 pending。只捕获 UnpicklingError/ValueError/TypeError 不足以覆盖
    模块缺失抛出的 ModuleNotFoundError。
    """

    def test_success_frame_is_completed(self) -> None:
        import cloudpickle

        from actant._internal.tasks.frame import (
            classify_result_frame as _classify_result_frame,
        )
        from actant._internal.tasks.helpers import RESULT_FLAG_SUCCESS

        kind, value, error_text = _classify_result_frame(
            "t-1", RESULT_FLAG_SUCCESS + cloudpickle.dumps(42)
        )
        # 成功帧不在分类阶段物化载荷（大结果据此避免父进程反序列化）。
        assert (kind, value, error_text) == ("completed", None, "")

    def test_success_frame_does_not_decode_payload(self) -> None:
        """成功标志已足够分类；损坏的载荷留给后续按需解码路径报错。"""
        from actant._internal.tasks.frame import (
            classify_result_frame as _classify_result_frame,
        )
        from actant._internal.tasks.helpers import RESULT_FLAG_SUCCESS

        raw = RESULT_FLAG_SUCCESS + b"\x80\x04cmodule_does_not_exist\nClass\n."
        assert _classify_result_frame("t-1", raw) == ("completed", None, "")

    def test_result_ref_frame_is_completed_without_fetch(self) -> None:
        """引用帧恒为已完成：分类阶段不拉取 blob（控制面只传引用）。"""
        from actant._internal.tasks.frame import (
            classify_result_frame as _classify_result_frame,
        )
        from actant._internal.tasks.frame import make_result_ref

        ref_frame = make_result_ref(b"blobref-bytes")
        assert _classify_result_frame("t-1", ref_frame) == ("completed", None, "")

    def test_result_ref_frame_roundtrip(self) -> None:
        """引用帧 = 引用标志 + BlobRef wire 字节，可无损取回。"""
        from actant._internal.tasks.frame import (
            RESULT_FLAG_REF,
            is_result_ref,
            make_result_ref,
        )

        ref_bytes = b"blobref-bytes"
        frame = make_result_ref(ref_bytes)
        assert frame[:1] == RESULT_FLAG_REF
        assert is_result_ref(frame)
        assert frame[1:] == ref_bytes
        assert not is_result_ref(b"blobref-bytes")

    def test_cancelled_frame_is_cancelled(self) -> None:
        import cloudpickle

        from actant._internal.tasks.frame import (
            classify_result_frame as _classify_result_frame,
        )
        from actant._internal.tasks.frame import (
            make_failure_frame,
        )
        from actant.exceptions import TaskCancelledError

        frame = make_failure_frame(
            "TaskCancelledError: stop", cloudpickle.dumps(TaskCancelledError("stop"))
        )
        kind, value, _ = _classify_result_frame("t-1", frame)
        assert kind == "cancelled"
        assert value is None

    def test_business_failure_frame_preserves_exception(self) -> None:
        import cloudpickle

        from actant._internal.tasks.frame import (
            classify_result_frame as _classify_result_frame,
        )
        from actant._internal.tasks.frame import (
            make_failure_frame,
        )

        exc = ValueError("boom")
        frame = make_failure_frame("ValueError: boom", cloudpickle.dumps(exc))
        kind, value, error_text = _classify_result_frame("t-1", frame)
        assert kind == "failed"
        assert isinstance(value, ValueError)
        assert error_text == "ValueError: boom"

    def test_decode_failure_outside_legacy_catch_set_becomes_failed(self) -> None:
        from actant._internal.tasks.frame import (
            classify_result_frame as _classify_result_frame,
        )
        from actant._internal.tasks.frame import (
            make_failure_frame,
        )

        # 引用不存在的模块：cloudpickle.loads 抛 ModuleNotFoundError，
        # 必须同样归类为失败终态。
        raw = make_failure_frame(
            "ImportError: module_does_not_exist",
            b"\x80\x04cmodule_does_not_exist\nClass\n.",
        )
        kind, value, error_text = _classify_result_frame("t-1", raw)
        assert kind == "failed"
        assert "undecodable result for task 't-1'" in error_text
        assert value == error_text


class TestPendingNodesMerge:
    """`pending_nodes` 的合并逻辑：上游明细原样透出，延后原因按 task_id 并入。

    引擎侧只给"未开始节点 + 未满足上游"，延后原因在 Worker 侧，两处都不含
    任务结果；这层合并的形状（字段名、None 语义）是调用方真正消费的契约。
    """

    class _Core:
        def __init__(self, rows: list[dict[str, object]] | None) -> None:
            self.rows = rows

        def _pending_nodes(self, workflow_id: str) -> list[dict[str, object]] | None:
            return self.rows

        def deferred_tasks(self) -> list[dict[str, object]]:
            return [
                {
                    "task_id": "b",
                    "reason": "no node satisfies required placement",
                    "waited_ms": 250,
                }
            ]

    def _runtime(self, monkeypatch, rows: list[dict[str, object]] | None):
        rt = Runtime.__new__(Runtime)
        core = self._Core(rows)
        monkeypatch.setattr(rt, "_require_core", lambda: core)
        return rt

    def test_merges_defer_reason_by_task_id(self, monkeypatch) -> None:
        rows = [
            {
                "task_id": "a",
                "name": "first",
                "waiting_on": [{"task_id": "root", "state": "failed"}],
            },
            {"task_id": "b", "name": "second", "waiting_on": []},
        ]
        assert self._runtime(monkeypatch, rows).pending_nodes("wf") == [
            {
                "task_id": "a",
                "name": "first",
                "waiting_on": [{"task_id": "root", "state": "failed"}],
                "reason": None,
                "waited_ms": None,
            },
            {
                "task_id": "b",
                "name": "second",
                "waiting_on": [],
                "reason": "no node satisfies required placement",
                "waited_ms": 250,
            },
        ]

    def test_unknown_workflow_is_none_and_empty_stays_empty(self, monkeypatch) -> None:
        assert self._runtime(monkeypatch, None).pending_nodes("wf") is None
        assert self._runtime(monkeypatch, []).pending_nodes("wf") == []
