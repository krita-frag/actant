"""多节点可靠性矩阵 e2e：杀节点 / 重启续跑 / 乱序结果 / worker 崩溃隔离。

硬化用例矩阵，全部使用真实 iroh P2P 网络与进程级隔离 worker，
断言以**实际可达成的 failover 语义**为准：

1. ``test_node_kill_mid_workflow``：强杀执行节点，幸存节点降级存活且后续
   任务正常收敛（SLA：集群不因单节点死亡而失联）。
2. ``test_node_kill_inflight_task_terminal_state``：执行节点死亡后在途任务
   最终到达终态。直提任务（``submit(target=...)``）转发时由 origin 登记租约；执行
   节点失联后租约立即到期，Worker 递增 ``attempt`` 重新入队并重投到存活
   节点，旧执行的迟到结果按 attempt fencing 丢弃。语义为 at-least-once：
   重投成功则返回结果，重投预算（``crash_failover_max_attempts``）耗尽
   则以 ``WorkerError`` 终结。
3. ``test_node_restart_resume``：节点重启（store recover）后工作流状态恢复：
   工作流与节点状态跨重启保持 Completed，已完成任务不重跑（副作用计数不变）。
4. ``test_out_of_order_results``：并发提交、乱序完成，结果按句柄正确聚合。
5. ``test_worker_kill_isolated_failure``：worker 子进程被杀属基础设施级失败，
   单任务隔离（重路由成功或终态失败），节点存活、后续任务正常。
6. ``TestOrchestratorTakeover``：强杀**编排节点**，幸存节点接管其工作流并
   重新执行在途任务直至 Completed——故障转移真正闭环的形态。

每个用例自带总超时（≤60s）并使用轮询断言避免固定 sleep 时序脆弱。
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from typing import TYPE_CHECKING

import pytest

import actant
from actant.tasks import gather, task
from tests.python._helpers import reliability_tasks as rt_tasks
from tests.python._helpers import wait_until

if TYPE_CHECKING:
    from collections.abc import Iterator

    from actant._internal.runtime import Runtime

# 用例总时长上限（秒）：含节点启动、故障注入与收敛等待。
CASE_BUDGET_S = 60.0


def _tuned_config():
    """故障转移全链路的短周期配置（与子进程节点的取值保持一致）。

    默认值（心跳 2s、失效 8s、heads 广播 30s）下"检测失联 + 状态副本扩散"
    需要 40s 量级，超出用例预算。约束仍是 ``heartbeat < failure < lease``。
    """
    from actant.actant import _ActantConfig, _FailoverConfig, _GossipConfig

    return _ActantConfig(
        payload_signing_key="",
        max_concurrent_tasks=4,
        failover=_FailoverConfig(
            heartbeat_interval_ms=500,
            failure_timeout_ms=2000,
            lease_duration_ms=4000,
            lease_expiry_check_interval_secs=1,
        ),
        gossip=_GossipConfig(heads_broadcast_interval_ms=1000),
    )

# 任务函数统一定义在规范模块：pytest 把本测试模块导入为 ``python.e2e.*``
# （tests/ 缺少 __init__.py），该非规范名在子进程节点的 worker 中不可导入。
_touch_and_sleep = rt_tasks.touch_and_sleep
_crash_once = rt_tasks.crash_once
_crash_always = rt_tasks.crash_always
_quick = rt_tasks.quick


# ---------------------------------------------------------------------------
# 节点装配辅助
# ---------------------------------------------------------------------------


class ChildNode:
    """子进程节点句柄：进程 + 连接信息 + 强杀/清理。"""

    def __init__(
        self,
        proc: subprocess.Popen[bytes],
        info: dict[str, str],
        log_path: str = "",
    ) -> None:
        self.proc = proc
        self.node_id = info["node_id"]
        self.peer_id = info["peer_id"]
        self.endpoint_addr = info["endpoint_addr"]
        # 仅编排节点模式（``flow_marker``）下非空。
        self.workflow_id = info.get("workflow_id", "")
        # 子进程日志落盘（``workdir/<name>.log``）：失败时唯一能看到的远端视角。
        self.log_path = log_path

    def kill(self) -> None:
        """SIGKILL 强杀节点进程并回收（对应生产中的节点宕机）。"""
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=10)


def _spawn_child_node(
    parent_addr: str,
    workdir: str,
    name: str,
    flow_marker: str | None = None,
    env_extra: dict[str, str] | None = None,
) -> ChildNode:
    """启动一个真实 iroh 子进程节点并 dial 父节点，返回连接信息。

    以 ``python -m`` 从仓库根启动，保证 worker 子进程能按模块路径导入
    测试模块内的任务函数（cloudpickle 按引用序列化）。

    ``flow_marker`` 非空时子节点进入编排节点模式：自己提交一个 ``@flow``
    并上报工作流 ID，用于构造"编排节点被强杀"的接管场景。``env_extra``
    原样并入子进程环境，用于注入只在子进程生效的故障。
    """
    info_path = os.path.join(workdir, f"{name}.json")
    data_dir = os.path.join(workdir, f"data-{name}")
    env = os.environ.copy()
    env["ACTANT_DISCOVERY"] = "none"
    env["RUST_LOG"] = env.get("RUST_LOG", "warn")
    if env_extra:
        env.update(env_extra)
    argv = [
        sys.executable,
        "-m",
        "tests.python.e2e._reliability_child",
        parent_addr,
        info_path,
        data_dir,
        name,
    ]
    if flow_marker is not None:
        argv.append(flow_marker)
    # 子进程日志写入 workdir：远端节点的视角（收到什么、拒绝了什么）
    # 只能从这里看到，DEVNULL 会让跨节点问题的定位完全失去线索。
    log_path = os.path.join(workdir, f"{name}.log")
    with open(log_path, "wb") as log_file:
        proc = subprocess.Popen(
            argv,
            env=env,
            cwd=os.getcwd(),
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )
    # 轮询信息文件：子节点 dial 成功后写入连接信息。
    deadline = time.monotonic() + 20.0
    info: dict[str, str] | None = None
    while time.monotonic() < deadline:
        if os.path.exists(info_path):
            with open(info_path, encoding="utf-8") as f:
                info = json.load(f)
            break
        if proc.poll() is not None:
            raise RuntimeError(f"child node {name} exited early with {proc.returncode}")
        time.sleep(0.1)
    if info is None:
        proc.kill()
        proc.wait(timeout=10)
        raise RuntimeError(f"child node {name} did not report connection info in 20s")
    return ChildNode(proc, info, log_path)


def _connect_bidirectional(rt: Runtime, child: ChildNode, timeout_s: float = 15.0) -> None:
    """父节点 add_gossip_peer 后等待双向发现收敛。"""
    rt.add_gossip_peer(child.peer_id)
    assert wait_until(lambda: child.peer_id in rt.discover_peers(), timeout_s=timeout_s), (
        f"peer discovery did not converge in {timeout_s}s"
    )


def _marker_count(path: str, token: str) -> int:
    if not os.path.exists(path):
        return 0
    with open(path, encoding="utf-8") as f:
        return f.read().count(token)


@pytest.fixture
def node_kill_env(tmp_path) -> Iterator[tuple[Runtime, ChildNode]]:
    """幸存节点（进程内）+ 可强杀子进程节点，测试后保证子进程被回收。"""
    workdir = str(tmp_path)
    rt = actant.Runtime(
        name="survivor",
        data_dir=os.path.join(workdir, "data-survivor"),
        max_concurrent_tasks=4,
    )
    rt.start()
    child: ChildNode | None = None
    try:
        child = _spawn_child_node(rt.listen_addresses()["endpoint_addr"], workdir, "victim")
        _connect_bidirectional(rt, child)
        yield rt, child
    finally:
        if child is not None:
            child.kill()
        rt.stop()


# ---------------------------------------------------------------------------
# 用例 1：工作流执行中途强杀节点
# ---------------------------------------------------------------------------


class TestNodeKill:
    """强杀执行节点：幸存节点降级存活、后续任务收敛。"""

    def test_node_kill_mid_workflow(self, node_kill_env) -> None:
        """节点中途死亡：已完成结果稳定，幸存节点继续收敛后续任务。

        SLA 语义：单执行节点强杀不拖垮集群——已解析的结果不变，
        幸存节点在死亡后仍能完成新提交的任务（降级为单节点运行）。
        """
        rt, victim = node_kill_env
        started = time.monotonic()
        marker_dir = tempfile.mkdtemp(prefix="nkill-markers-")

        with actant.use_runtime(rt):
            # 阶段 1：集群健康，远程 + 本地混合批次全部收敛。
            healthy_remote = [
                task(_touch_and_sleep).submit(
                    os.path.join(marker_dir, f"pre-{i}"),
                    0.1,
                    target=victim.node_id,
                    target_endpoint=victim.endpoint_addr,
                )
                for i in range(3)
            ]
            healthy_local = [task(_quick).submit(i) for i in range(3)]
            results = gather(*healthy_remote, *healthy_local, timeout=30.0)
            assert results == ["ok"] * 3 + [0, 2, 4]

            # 阶段 2：3 个在途任务落在 victim 上，确认已开跑后强杀。
            inflight_markers = [os.path.join(marker_dir, f"inflight-{i}") for i in range(3)]
            for m in inflight_markers:
                task(_touch_and_sleep).submit(
                    m,
                    30.0,
                    target=victim.node_id,
                    target_endpoint=victim.endpoint_addr,
                )
            assert wait_until(
                lambda: all(_marker_count(m, "start") == 1 for m in inflight_markers),
                timeout_s=15.0,
            ), "in-flight tasks did not start on victim node"
            victim.kill()

            # 阶段 3：幸存节点降级存活——新任务正常收敛（不永久挂起）。
            post_kill = [task(_quick).submit(i) for i in range(3)]
            post_results = gather(*post_kill, timeout=30.0)
            assert post_results == [0, 2, 4], (
                "survivor node must keep completing tasks after peer death"
            )

            # 在途直提任务由租约重投到存活节点（见下一用例），
            # 但幸存节点不得被其拖垮：本用例只断言集群降级存活。
            assert time.monotonic() - started < CASE_BUDGET_S

    def test_node_kill_inflight_task_terminal_state(self, node_kill_env) -> None:
        """执行节点死亡后在途任务最终到达终态（SLA：任务不永久挂起）。

        直提任务转发时由 origin 登记租约；peer 被判失联后登记条目立即到期，
        Worker 递增 ``attempt`` 重新入队并重投到存活节点，旧执行的迟到结果
        按 attempt fencing 丢弃。语义为 at-least-once：重投成功则返回结果；
        重投体自身超时则按正常超时失败；重投预算
        （``crash_failover_max_attempts``）耗尽则以 ``WorkerError`` 终结。

        重投会重新执行任务体，副作用可能发生两次——直提任务本就要求幂等。
        """

        rt, victim = node_kill_env
        marker_dir = tempfile.mkdtemp(prefix="nkill-inflight-")
        marker = os.path.join(marker_dir, "inflight")

        with actant.use_runtime(rt):
            handle = task(_touch_and_sleep).submit(
                marker,
                30.0,
                target=victim.node_id,
                target_endpoint=victim.endpoint_addr,
            )
            assert wait_until(lambda: _marker_count(marker, "start") == 1, timeout_s=15.0), (
                "task did not start on victim node"
            )
            victim.kill()

            # 轮询等待终态：失联检测窗口 + 重投后重新执行（任务体 sleep 30s）。
            reached = wait_until(lambda: handle.done(), timeout_s=50.0, interval_s=0.5)
            if not reached:
                pytest.fail(
                    f"in-flight task did not reach terminal state within 50s "
                    f"after executor node kill (state={handle.state!r})"
                )
            # 语义校验：要么重投成功返回结果，要么重投后的执行以异常终结
            # （硬超时 / 重投预算耗尽的 WorkerError）。
            assert handle.exception() is not None or handle.result(timeout=0) == "ok"


# ---------------------------------------------------------------------------
# 用例 1b：编排节点被强杀后的工作流接管
# ---------------------------------------------------------------------------


class TestOrchestratorTakeover:
    """编排节点死亡：幸存节点接管工作流并把它跑完。

    与 ``TestNodeKill`` 的区别在于死的是**编排者**而非执行者：任务状态、
    依赖图都在死者本地，幸存节点必须先有状态副本（heads exchange 拉取），
    再经"失联检测 → 一致性哈希选举 → claim 租约 → 重调度"把在途任务重跑。
    这是故障转移唯一真正闭环的形态，其余用例都只断言"集群不崩"。
    """

    def test_workflow_converges_after_orchestrator_kill(self, tmp_path) -> None:
        marker = str(tmp_path / "takeover.marker")
        rt = actant.Runtime(
            name="takeover-survivor",
            data_dir=str(tmp_path / "data-survivor"),
            config=_tuned_config(),
        )
        rt.start()
        victim: ChildNode | None = None
        try:
            victim = _spawn_child_node(
                rt.listen_addresses()["endpoint_addr"],
                str(tmp_path),
                "orchestrator",
                flow_marker=marker,
            )
            _connect_bidirectional(rt, victim)
            wf_id = victim.workflow_id
            assert wf_id, "编排节点未上报工作流 ID"

            # 接管的前提：幸存节点已持有该工作流的**节点**，而不只是空外壳。
            # 节点是在 flow 函数体里经 add_node 增量加入的，若副本只到外壳，
            # 接管后就没有可重调度的在途任务。
            assert wait_until(
                lambda: ((rt.get_workflow_state(wf_id) or {}).get("total_count") or 0) >= 1,
                timeout_s=30.0,
                interval_s=0.2,
            ), f"幸存节点始终没有拿到工作流节点副本: {rt.get_workflow_state(wf_id)}"

            # 任务已在编排节点上开跑，此刻强杀。
            assert wait_until(
                lambda: _marker_count(marker, "start") >= 1,
                timeout_s=20.0,
                interval_s=0.1,
            ), "工作流任务未在编排节点上开跑"
            victim.kill()

            # 接管后工作流必须在幸存节点收敛到 Completed。
            assert wait_until(
                lambda: (rt.get_workflow_state(wf_id) or {}).get("state") == "Completed",
                timeout_s=60.0,
                interval_s=0.5,
            ), f"工作流未在幸存节点收敛: {rt.get_workflow_state(wf_id)}"

            state = rt.get_workflow_state(wf_id)
            assert state["succeeded_count"] == state["total_count"] == 1, state
            # 重调度会重新执行任务体（at-least-once），副作用计数因此 ≥ 2。
            assert _marker_count(marker, "start") >= 2, (
                "接管后必须由幸存节点重新执行在途任务"
            )
        finally:
            if victim is not None:
                victim.kill()
            rt.stop()

    def test_takeover_when_heartbeat_never_saw_the_workflow(self, tmp_path) -> None:
        """心跳窗口外的孤儿：死者已上报过，但从未上报过**这条**工作流。

        子节点先正常心跳一拍（对端建立 peer 基线），随即暂停对外心跳并提交
        flow，然后被强杀。幸存节点的 peer 视图里这条工作流从未出现过，
        "死者最后一次心跳的活跃集"因此恒为空——按旧判据没有任何接管入口，
        工作流永久停在 Running。判据必须包含「本节点这份副本从谁那里取来」。

        需要 ``test-support`` 构建（``testkit.delay_heartbeat``）。
        """
        from actant.actant import _RuntimeCore

        if not hasattr(_RuntimeCore, "_test_delay_heartbeat"):
            pytest.skip("fault injection needs `maturin develop --features test-support`")

        marker = str(tmp_path / "silent.marker")
        rt = actant.Runtime(
            name="silent-survivor",
            data_dir=str(tmp_path / "data-survivor"),
            config=_tuned_config(),
        )
        rt.start()
        victim: ChildNode | None = None
        try:
            victim = _spawn_child_node(
                rt.listen_addresses()["endpoint_addr"],
                str(tmp_path),
                "silent-orchestrator",
                flow_marker=marker,
                env_extra={"ACTANT_CHILD_HEARTBEAT_STALL_MS": "60000"},
            )
            _connect_bidirectional(rt, victim)
            wf_id = victim.workflow_id
            assert wf_id, "编排节点未上报工作流 ID"

            # 副本必须先落地：没有任何副本时"接管"无从谈起，测的就不是判据了。
            assert wait_until(
                lambda: ((rt.get_workflow_state(wf_id) or {}).get("total_count") or 0) >= 1,
                timeout_s=30.0,
                interval_s=0.2,
            ), f"幸存节点始终没有拿到工作流节点副本: {rt.get_workflow_state(wf_id)}"
            assert wait_until(
                lambda: _marker_count(marker, "start") >= 1,
                timeout_s=20.0,
                interval_s=0.1,
            ), "工作流任务未在编排节点上开跑"
            victim.kill()

            assert wait_until(
                lambda: (rt.get_workflow_state(wf_id) or {}).get("state") == "Completed",
                timeout_s=60.0,
                interval_s=0.5,
            ), f"工作流未在幸存节点收敛: {rt.get_workflow_state(wf_id)}"
            assert _marker_count(marker, "start") >= 2, (
                "接管后必须由幸存节点重新执行在途任务"
            )
        finally:
            if victim is not None:
                victim.kill()
            rt.stop()


# ---------------------------------------------------------------------------
# 用例 2：节点重启（recover）续跑
# ---------------------------------------------------------------------------
class TestNodeRestartResume:
    """节点重启后工作流状态恢复：状态跨重启保持、已完成不重跑。"""

    def test_node_restart_resume(self, tmp_path) -> None:
        """recover 语义：

        1. 工作流及其节点状态跨重启持久恢复（Completed 保持、计数不变）；
        2. 已完成任务不重跑——重启前后副作用计数恒为 1。

        说明：节点由 ``@flow`` 经 ``add_workflow_node`` 真实派发、结果经
        ``report_task_results_batch`` 回灌，故本用例按真实执行路径验证跨重启
        持久性（"缺口补执行 / 重复回灌幂等" 由 ``test_flow_orchestration`` 与
        ``test_flow_ref_chain`` 覆盖）。
        """
        data_dir = str(tmp_path / "data")
        marker = str(tmp_path / "t1.marker")
        wf_ids: list[str] = []
        wf_id = ""

        # ---- 第一次启动：flow 真实执行并收敛到 Completed ----
        rt_a = actant.Runtime(name="restart-node", data_dir=data_dir)
        # WorkflowLifecycle 为 Python emit 能力，需在 start() 前链入。
        rt_a.layer("WorkflowLifecycle", "emit").chain(
            lambda e: wf_ids.append(e.workflow_id)
        )
        rt_a.start()
        try:
            with actant.use_runtime(rt_a):
                # 任务函数取自规范模块，worker 子进程可按引用导入。
                touch_task = task(_touch_and_sleep)
                quick_task = task(_quick)

                @actant.flow(name="restart-resume")
                def pipeline() -> None:
                    touch_task.submit(marker, 0.05)
                    quick_task.submit(1)

                pipeline()

            assert len(set(wf_ids)) == 1, f"expected exactly one workflow, got {wf_ids}"
            wf_id = wf_ids[0]
            state = rt_a.get_workflow_state(wf_id)
            assert state is not None
            assert state["state"] == "Completed", state
            assert state["succeeded_count"] == state["total_count"] == 2, state
            assert _marker_count(marker, "start") == 1
        finally:
            rt_a.stop()

        # ---- 重启（同 data_dir recover）：状态恢复 + 已完成不重跑 ----
        rt_b = actant.Runtime(name="restart-node", data_dir=data_dir)
        rt_b.start()
        try:
            assert wf_id, "workflow id must be captured from the first run"
            # list_workflows() 只返回**非终态**工作流（active 口径）；已完成
            # 工作流不在其中，但状态本身必须已从 store 恢复——以
            # get_workflow_state 为准（recover 全量扫回 DAG/exec）。
            assert wf_id not in rt_b.list_workflows(), rt_b.list_workflows()
            state = rt_b.get_workflow_state(wf_id)
            assert state is not None, "workflow state must be recovered from store"
            assert state["state"] == "Completed", state
            assert state["succeeded_count"] == state["total_count"] == 2, state
            assert len(state["tasks"]) == 2, state
            assert all(t["state"] == "Completed" for t in state["tasks"].values()), state

            # 副作用计数不变：重启后已完成任务未被重新执行。
            assert _marker_count(marker, "start") == 1, (
                "completed task must not re-run after node restart"
            )
        finally:
            rt_b.stop()


# ---------------------------------------------------------------------------
# 用例 3：乱序完成的结果聚合
# ---------------------------------------------------------------------------


_sleep_mult = rt_tasks.sleep_mult


class TestOutOfOrderResults:
    """并发提交、乱序完成，所有结果正确聚合。"""

    def test_out_of_order_results(self, two_local_nodes) -> None:
        """后提交的短任务先完成：结果仍按句柄一一对应。

        提交顺序按 sleep 时长降序排列，天然形成乱序完成；
        断言只关心"句柄 → 结果"映射与零丢失，不断言完成顺序本身
        （完成顺序受 worker 启动时序影响，不具备确定性）。
        """
        rt_a, rt_b = two_local_nodes
        # 6 个任务落在 rt_a，6 个落在 rt_b；sleep 降序 → 乱序完成。
        with actant.use_runtime(rt_a):
            handles_a = [task(_sleep_mult).submit(i, (6 - i) * 0.2) for i in range(6)]
        with actant.use_runtime(rt_b):
            handles_b = [task(_sleep_mult).submit(i + 100, (6 - i) * 0.2) for i in range(6)]
        results = gather(*handles_a, *handles_b, timeout=45.0)
        expected_a = [i * 10 for i in range(6)]
        expected_b = [(i + 100) * 10 for i in range(6)]
        assert results == expected_a + expected_b, (
            f"out-of-order completion must aggregate results by handle, got {results}"
        )


@pytest.fixture
def two_local_nodes():
    """两个进程内节点（沿用 test_multi_node.py 的手动 dial 模式）。"""
    import shutil

    dir_a = tempfile.mkdtemp(prefix="actant-ooo-a-")
    dir_b = tempfile.mkdtemp(prefix="actant-ooo-b-")
    rt_a = actant.Runtime(name="ooo-a", data_dir=dir_a)
    rt_b = actant.Runtime(name="ooo-b", data_dir=dir_b)
    rt_a.start()
    rt_b.start()
    from tests.python._helpers import connect_peers

    try:
        assert connect_peers(rt_a, rt_b, timeout_s=15.0), "P2P connection failed"
        yield rt_a, rt_b
    finally:
        rt_b.stop()
        rt_a.stop()
        shutil.rmtree(dir_a, ignore_errors=True)
        shutil.rmtree(dir_b, ignore_errors=True)


# ---------------------------------------------------------------------------
# 用例 4：worker 进程被杀的故障隔离
# ---------------------------------------------------------------------------


class TestWorkerKillIsolation:
    """随机杀 worker 子进程：单任务隔离，节点存活。"""

    def test_worker_kill_isolated_failure(self, tmp_path) -> None:
        """worker 崩溃语义（进程级隔离的 SLA 契约）：

        1. 崩溃一次的任务重路由后成功（crash failover，副作用计数 = 2）；
        2. 持续崩溃的任务在 crash_failover_max_attempts 内到达终态失败，
           不拖垮批次内其他任务；
        3. 节点存活，后续任务正常执行。
        """
        rt = actant.Runtime(name="worker-kill-node", data_dir=str(tmp_path / "data"))
        rt.start()
        crash_once_marker = str(tmp_path / "crash_once.marker")
        crash_always_marker = str(tmp_path / "crash_always.marker")
        try:
            with actant.use_runtime(rt):
                h_once = task(_crash_once).submit(crash_once_marker)
                h_always = task(_crash_always).submit(crash_always_marker)
                handles = [task(_quick).submit(i) for i in range(4)]

                # 1. 崩溃一次 → 重路由成功。
                assert gather(h_once, timeout=40.0) == ["recovered"], (
                    "task whose worker crashed once must succeed after reroute"
                )
                assert _marker_count(crash_once_marker, "attempt") == 2, (
                    "crash-once task must execute exactly twice "
                    f"(crash + reroute), got {_marker_count(crash_once_marker, 'attempt')}"
                )

                # 2. 持续崩溃 → 有界终态失败，不永久挂起。
                with pytest.raises(Exception, match=r"crash|worker"):
                    h_always.result(timeout=40.0)
                assert h_always.state == "failed"

                # 3. 并发批次不受影响，节点存活。
                assert gather(*handles, timeout=30.0) == [0, 2, 4, 6]
                followup = task(_quick).submit(100)
                assert gather(followup, timeout=20.0) == [200]

                # 4. worker 崩溃事件必须进入指标，而不是只留在日志里。
                text = actant.metrics_text()
                assert "actant_workers_process_lost_total" in text
                assert (
                    'reason="eof"' in text or 'reason="result_read_error"' in text
                )
        finally:
            rt.stop()
