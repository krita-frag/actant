"""Actant CLI — P2P 分布式任务编排引擎的命令行入口。

与 ray/prefect/celery 等中心化编排系统不同，Actant 是 P2P 对等架构：
`actant worker` 启动的节点无需连接中心服务器，通过 iroh 自动发现对端节点。
每个节点同时是编排器与执行器。

CLI 保持极简：只负责 worker 启动、状态查询、节点身份管理与指标导出，不直接
执行或提交任务。任务提交应通过用户代码调用 `task.submit()` / `flow()` 完成；
任务状态由进程内 `Runtime` 管理，不跨进程暴露。
"""

from __future__ import annotations

import argparse
import http.server
import json
import logging
import os
import signal
import sys
import threading
from typing import Any

import actant
from actant.actant import _ensure_identity, _identity_peer_id, metrics_text
from actant.capabilities import BUILTIN_CAPABILITIES, TaskEvent
from actant.driver import EventLoopDriver, shutdown_driver
from actant.workflow import FLOW_REGISTRY

_logger = logging.getLogger("actant.cli")



class _MetricsHandler(http.server.BaseHTTPRequestHandler):
    """Prometheus ``/metrics`` 端点 handler。

    CLI 自有的 HTTP 托管：核心 ``Runtime`` 只提供 ``metrics_text()`` 文本，
    不持有 HTTP server（外置默认守则）。
    """

    def do_GET(self) -> None:
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        body = metrics_text().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        _logger.debug("metrics: " + format, *args)


def _start_metrics_server(port: int) -> tuple[http.server.ThreadingHTTPServer, int]:
    """在 ``port`` 上启动线程化 metrics HTTP 服务器（``0`` = OS 分配端口）。

    返回 ``(server, actual_port)``；调用方负责 ``shutdown()`` + ``server_close()``。
    绑定 ``0.0.0.0``：``--metrics-port`` / ``actant metrics`` 均为显式 opt-in，
    供 Prometheus 跨机抓取；指标端点无认证，网络隔离由部署方负责。
    """
    server = http.server.ThreadingHTTPServer(("0.0.0.0", port), _MetricsHandler)
    return server, server.server_address[1]


def _configure_logging(level: str) -> None:
    """配置 Python 侧日志级别（Rust 侧 tracing 由 RUST_LOG 控制）。"""
    numeric = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(
        level=numeric,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )


def _print_task_event(event: TaskEvent) -> None:
    """默认 TaskLifecycle handler：将任务事件输出到 stderr。"""
    suffix = ""
    if event.kind == "retried":
        suffix = f" attempt={event.attempt} next={event.next_attempt}"
    elif event.attempt > 0:
        suffix = f" attempt={event.attempt}"
    if event.error:
        suffix += f" error={event.error}"
    print(
        f"[task] {event.kind:<10} id={event.task_id} wf={event.workflow_id or '-'}{suffix}",
        file=sys.stderr,
    )


def _payload_signing_key(args: argparse.Namespace) -> str:
    """解析 payload 签名密钥（CLI 参数 > 环境变量；都未提供时为空）。

    密钥是集群共享秘密：空字符串表示禁用签名，由核心在启动时记录 warn。
    不生成随机密钥——各节点独立随机值会让对端 MAC 校验必然失败（见
    ``payload::verify``），单节点改配置就会让整个集群的远端任务不可执行。
    """
    if args.payload_signing_key:
        return str(args.payload_signing_key)
    env_key = os.environ.get("ACTANT_PAYLOAD_KEY", "").strip()
    if env_key:
        return env_key
    return ""


def _build_config(args: argparse.Namespace) -> Any:
    """根据 CLI 参数构造 ``_ActantConfig``；无自定义参数时返回 ``None``（用默认配置）。

    只有 ``--payload-signing-key`` / ``ACTANT_PAYLOAD_KEY`` 也必须构造配置，
    否则密钥会被静默忽略、签名保持关闭。
    """
    network_keys = (
        "bootstrap_nodes",
        "listen_port",
        "listen_ip",
        "gossip_bootstrap_peers",
        "relay_endpoints",
        "discovery",
    )
    signing_key = _payload_signing_key(args)
    has_custom = bool(signing_key) or any(
        getattr(args, k, None) is not None
        for k in (
            *network_keys,
            "max_concurrent_tasks",
            "default_task_timeout_ms",
            "drain_timeout_secs",
            "remote_fallback_delay_ms",
            "scheduler",
            "role",
            "heartbeat_interval_ms",
            "failure_timeout_ms",
        )
    )
    if not has_custom:
        return None

    from actant.actant import (
        _ActantConfig,
        _FailoverConfig,
        _GossipConfig,
        _NetworkConfig,
    )

    network = None
    if any(getattr(args, k, None) is not None for k in network_keys):
        network = _NetworkConfig(
            preset=getattr(args, "discovery", None),
            bootstrap_nodes=_split_comma(getattr(args, "bootstrap_nodes", None)),
            gossip_bootstrap_peers=_split_comma(getattr(args, "gossip_bootstrap_peers", None)),
            relay_endpoints=_split_comma(getattr(args, "relay_endpoints", None)),
            listen_ip=getattr(args, "listen_ip", None) or "",
            listen_port=getattr(args, "listen_port", None) or 0,
        )

    failover = None
    if any(
        getattr(args, k, None) is not None for k in ("heartbeat_interval_ms", "failure_timeout_ms")
    ):
        failover = _FailoverConfig(
            heartbeat_interval_ms=args.heartbeat_interval_ms,
            failure_timeout_ms=args.failure_timeout_ms,
        )

    return _ActantConfig(
        payload_signing_key=signing_key,
        network=network,
        failover=failover,
        gossip=_GossipConfig() if network is not None else None,
        max_concurrent_tasks=args.max_concurrent_tasks,
        default_task_timeout_ms=args.default_task_timeout_ms,
        drain_timeout_secs=args.drain_timeout_secs,
        remote_fallback_delay_ms=args.remote_fallback_delay_ms,
        scheduler=args.scheduler,
        role=args.role,
    )


def _split_comma(value: str | None) -> list[str] | None:
    """将逗号分隔字符串拆分为列表；空值返回 None。"""
    if not value:
        return None
    return [v.strip() for v in value.split(",") if v.strip()]


def cmd_metrics(args: argparse.Namespace) -> int:
    """启动独立的 Prometheus HTTP exporter。

    仅暴露 ``/metrics`` 端点，不启动 worker；适合在边车或测试场景中
    验证 exporter 配置（OTLP 端点、Prometheus 抓取）。无 worker 运行时，
    抓取到的指标只有 SDK 启动时初始化的零值计数器。

    若需在 worker 中同时暴露指标，使用 ``actant worker --metrics-port``。
    """
    _configure_logging(args.log_level)

    # 必须创建一个 _RuntimeCore 以触发 metrics::init()——否则全局 registry 为空，
    # /metrics 返回空字符串。轻量：不订阅任务 topic，不参与 P2P 发现。
    rt = actant.Runtime(name=f"metrics-{os.getpid()}")
    rt.start()
    # start() 会一并拉起 Worker 守护循环；本命令不注册 flow、不投递任务，
    # 循环保持空转即可，进程随后由 stop_event 控制退出。

    try:
        server, actual_port = _start_metrics_server(args.port)
    except OSError:
        # bind 失败时 rt 已 start（worker 循环/LMDB 已就绪）——不收尾会泄漏。
        rt.stop()
        raise
    print(
        f"actant metrics exporter listening on http://0.0.0.0:{actual_port}/metrics",
        file=sys.stderr,
    )
    print("press Ctrl+C to shutdown", file=sys.stderr)

    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: object) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    stop_event.wait()
    print("shutting down...", file=sys.stderr)
    try:
        rt.stop()
    finally:
        server.shutdown()
        server.server_close()
    print("stopped", file=sys.stderr)
    return 0


def _start_flow_host(rt: actant.Runtime, stop_event: threading.Event) -> threading.Thread:
    """在后台线程进入常驻 host 服务（``host_flows(once=False)``）。

    轮询节奏、单轮失败续轮与停止判据由 ``host_flows`` 内部统一管理
    （``stop_check``）。驱动实例在此创建并复用；host loop 退出后在同一线程
    收尾驱动，不在途任务不残留。
    """
    driver = EventLoopDriver()

    def _loop() -> None:
        try:
            rt.host_flows(once=False, driver=driver, stop_check=stop_event.is_set)
        finally:
            try:
                shutdown_driver(driver)
            except Exception:
                _logger.warning("flow host driver shutdown failed", exc_info=True)
            _logger.info("flow host stopped")

    thread = threading.Thread(target=_loop, name="actant-flow-host", daemon=True)
    thread.start()
    return thread


def cmd_worker(args: argparse.Namespace) -> int:
    """启动一个 Worker 节点作为后台常驻进程。

    节点启动后通过 P2P 自动发现对端，订阅任务 topic 并执行分配到本节点的任务。
    SIGINT/SIGTERM 触发优雅 drain（等待在途任务完成）后退出。

    若指定 ``--metrics-port``，会在该端口启动一个 HTTP 服务器暴露
    Prometheus exposition format（``/metrics`` 端点），供 Prometheus 抓取。
    服务器在独立线程中运行，不阻塞 worker 主循环。

    若指定 ``--host-flows``，另起后台线程持续重放本 ``data_dir`` 中未完成的
    工作流（含其他进程提交的），使节点成为常驻 flow host。
    """
    _configure_logging(args.log_level)

    if args.resume and args.host_flows:
        print(
            "error: --resume and --host-flows are mutually exclusive "
            "(--host-flows already covers startup recovery)",
            file=sys.stderr,
        )
        return 1
    if (args.role or "both") == "worker" and (args.resume or args.host_flows):
        print(
            "error: --role worker does not host flows; remove --resume/--host-flows "
            "or use --role orchestrator",
            file=sys.stderr,
        )
        return 1

    config = _build_config(args)
    rt = actant.Runtime(
        name=args.name,
        data_dir=args.data_dir,
        config=config,
    )
    # 默认订阅 TaskLifecycle，将任务事件打印到 stderr。
    rt.layer("TaskLifecycle").chain(_print_task_event)
    # start() 内部已调用 serve() 拉起 Worker 守护循环，此处不要再调一次。
    rt.start(auto_resume=args.resume)

    stop_event = threading.Event()
    flow_host: threading.Thread | None = None
    if args.host_flows:
        flow_host = _start_flow_host(rt, stop_event)

    # 可选：启动 Prometheus HTTP exporter（CLI 自有托管，见 _start_metrics_server）。
    metrics_server: http.server.ThreadingHTTPServer | None = None
    metrics_port = None
    # `--metrics-port 0` 合法（OS 分配端口），必须用 is None 判定而非真值。
    if args.metrics_port is not None:
        try:
            metrics_server, metrics_port = _start_metrics_server(args.metrics_port)
        except OSError:
            # bind 失败收尾：runtime 与 flow host 一并停止后再上抛。
            if flow_host is not None:
                stop_event.set()
                flow_host.join(timeout=5.0)
            rt.stop()
            raise

    node_id = rt.node_id
    print(f"actant worker started: node_id={node_id}", file=sys.stderr)
    if args.data_dir:
        print(f"data_dir: {args.data_dir}", file=sys.stderr)
    if metrics_port is not None:
        print(
            f"metrics: http://0.0.0.0:{metrics_port}/metrics",
            file=sys.stderr,
        )
    if args.host_flows:
        definitions = FLOW_REGISTRY.names()
        print(f"flow host: {len(definitions)} flow definition(s)", file=sys.stderr)
        for flow_name in definitions:
            print(f"  {flow_name}", file=sys.stderr)
    if args.data_dir:
        print(
            "P2P auto-discovery active (no central server needed)",
            file=sys.stderr,
        )
    else:
        # 显式 data_dir 缺省时 Runtime 生成临时目录并以 "none" preset 运行
        # （不启动 iroh）：单进程 worker，不参与 P2P 发现。
        print(
            "P2P disabled: no --data-dir given, running as an isolated single-process worker",
            file=sys.stderr,
        )
    print("press Ctrl+C to drain in-flight tasks and shutdown", file=sys.stderr)

    def _handle_signal(_signum: int, _frame: object) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    stop_event.wait()

    print("draining in-flight tasks and shutting down...", file=sys.stderr)
    if flow_host is not None:
        flow_host.join(timeout=5.0)
        if flow_host.is_alive():
            _logger.warning(
                "flow host thread did not stop within 5s; "
                "an in-flight flow replay will be aborted by shutdown"
            )
    try:
        rt.stop()
    finally:
        # stop 失败（shutdown 错误上抛）时 metrics server 仍须关闭，退出码
        # 由调用方的异常处理决定；跳过关闭会残留监听 socket。
        if metrics_server is not None:
            metrics_server.shutdown()
            metrics_server.server_close()
    print("worker stopped", file=sys.stderr)
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    """查询本地 Runtime 状态（节点 ID、capability、handler 数、任务数）。

    读取 data_dir 元数据而非启动完整 Runtime。
    若未提供 ``--data-dir``，仅打印静态信息（版本、capability 列表）。
    若提供了 ``--data-dir``，尝试从持久化存储中读取节点信息。
    """
    print(f"actant version: {actant.__version__}")
    print(f"capabilities: {len(BUILTIN_CAPABILITIES)}")
    for name in sorted(BUILTIN_CAPABILITIES):
        meta = BUILTIN_CAPABILITIES[name]
        print(f"  {name}: kind={meta.kind}")
    data_dir = getattr(args, "data_dir", None)
    if data_dir:
        print(f"data_dir: {data_dir}")
        meta_path = os.path.join(data_dir, "node_meta.json")
        if os.path.exists(meta_path):
            try:
                with open(meta_path, encoding="utf-8") as f:
                    meta = json.load(f)
                print(f"node_id: {meta.get('node_id', 'unknown')}")
                print(f"last_started: {meta.get('last_started', 'unknown')}")
            except (OSError, ValueError) as e:
                print(f"warning: failed to read node_meta.json: {e}", file=sys.stderr)
        else:
            print(
                "node_meta.json not found (Runtime may not have been started with this data_dir)",
                file=sys.stderr,
            )
    else:
        print("data_dir: (none specified; use --data-dir to inspect a persisted node)")
    return 0


def cmd_identity_show(args: argparse.Namespace) -> int:
    """打印已持久化身份的 endpoint id（只读，不启动 Runtime / 网络）。"""
    try:
        peer_id = _identity_peer_id(args.data_dir)
    except ValueError as e:
        print(f"identity show failed: {e}", file=sys.stderr)
        return 1
    if peer_id is None:
        print(
            f"identity.key not found in {args.data_dir}; run "
            f"`actant identity init --data-dir {args.data_dir}` first",
            file=sys.stderr,
        )
        return 1
    print(peer_id)
    return 0


def cmd_identity_init(args: argparse.Namespace) -> int:
    """确保 data_dir 中存在节点身份并打印 endpoint id。

    部署前用它生成各节点的 endpoint id，再登记到其他节点的
    ``allowed_peer_ids``，无需先启动 Runtime。
    """
    try:
        print(_ensure_identity(args.data_dir))
    except ValueError as e:
        print(f"identity init failed: {e}", file=sys.stderr)
        return 1
    return 0


def cmd_version(_args: argparse.Namespace) -> int:
    print(actant.__version__)
    return 0


def _add_worker_args(p: argparse.ArgumentParser) -> None:
    """worker 子命令共享参数。"""
    p.add_argument(
        "--name",
        default=None,
        help="节点名称（默认取持久身份的 endpoint id，保证集群内唯一且重启稳定）",
    )
    p.add_argument(
        "--data-dir",
        default=None,
        help="持久化数据目录（默认使用系统临时目录）",
    )
    p.add_argument(
        "--log-level",
        default="info",
        choices=["debug", "info", "warning", "error"],
        help="Python 侧日志级别（默认 info；Rust 侧用 RUST_LOG 环境变量）",
    )
    p.add_argument(
        "--max-concurrent-tasks",
        type=int,
        default=None,
        help="单节点最大并发任务数（默认 CPU 核数）",
    )
    p.add_argument(
        "--default-task-timeout-ms",
        type=int,
        default=None,
        help="任务默认超时毫秒（默认 30000）",
    )
    p.add_argument(
        "--drain-timeout-secs",
        type=int,
        default=None,
        help="退出时等待在途任务的最长秒数（默认 30）",
    )
    p.add_argument(
        "--remote-fallback-delay-ms",
        type=int,
        default=None,
        help="本地无法执行时任务重新入队前的延迟毫秒（默认 500）",
    )
    p.add_argument(
        "--scheduler",
        default=None,
        choices=["priority", "fifo"],
        help="调度器类型（默认 priority）",
    )
    p.add_argument(
        "--role",
        default=None,
        choices=["both", "orchestrator", "worker"],
        help=(
            "节点拓扑角色（默认 both）。orchestrator 只编排不执行本地任务；"
            "worker 只执行任务、不 claim workflow、不驱动 flow host"
        ),
    )
    p.add_argument(
        "--payload-signing-key",
        default=None,
        help=(
            "P2P payload 签名密钥（也可用 ACTANT_PAYLOAD_KEY 环境变量）；"
            "集群内所有节点必须一致，未提供则禁用签名。注意：CLI 是通用工具"
            "定位，只设置密钥本身，不强制 Runtime.production() 的生产安全"
            "硬约束（非空 allowed_peer_ids 白名单、强制心跳记录签名）——"
            "生产部署请用 Runtime.production()"
        ),
    )
    p.add_argument(
        "--bootstrap-nodes",
        default=None,
        help=(
            "逗号分隔的 bootstrap 节点地址（完整 endpoint_addr）；其中的 "
            "endpoint id 会自动用于 gossip 引导"
        ),
    )
    p.add_argument(
        "--gossip-bootstrap-peers",
        default=None,
        help=(
            "逗号分隔的 gossip 引导对端 endpoint ID；仅在只有 id、没有地址时"
            "需要，bootstrap-nodes 里的 id 会自动并入"
        ),
    )
    p.add_argument(
        "--discovery",
        default=None,
        choices=["none", "local", "dns"],
        help=(
            "节点发现 preset（默认 none；显式 --data-dir 时为 local）。纯内网/离线用 none；"
            "也可用 ACTANT_DISCOVERY 环境变量覆盖"
        ),
    )
    p.add_argument(
        "--listen-ip",
        default=None,
        help="P2P 监听 IPv4 地址（默认所有接口；内网部署建议显式指定）",
    )
    p.add_argument(
        "--listen-port",
        type=int,
        default=None,
        help="P2P 监听端口（默认随机端口）",
    )
    p.add_argument(
        "--relay-endpoints",
        default=None,
        help="逗号分隔的自建 relay URL 列表（覆盖 preset 自带 relay）",
    )
    p.add_argument(
        "--heartbeat-interval-ms",
        type=int,
        default=None,
        help="故障转移心跳间隔毫秒",
    )
    p.add_argument(
        "--failure-timeout-ms",
        type=int,
        default=None,
        help="故障转移超时判定毫秒",
    )
    p.add_argument(
        "--metrics-port",
        type=int,
        default=None,
        help="若指定，在该端口启动 Prometheus HTTP exporter（/metrics 端点）",
    )
    p.add_argument(
        "--resume",
        action="store_true",
        help=(
            "启动后在后台重放本节点未终态工作流（崩溃恢复闭环）。"
            "会执行已注册的 flow 代码并重新派发任务，默认关闭。"
        ),
    )
    p.add_argument(
        "--host-flows",
        action="store_true",
        help=(
            "常驻 flow host：持续扫描 data_dir 中未完成工作流并从 journal 重放，"
            "包括其他进程 start_flow 提交的工作流。与 --resume 互斥。"
        ),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="actant",
        description="Actant CLI — P2P 分布式任务编排引擎",
    )
    sub = parser.add_subparsers(dest="command")

    p_worker = sub.add_parser(
        "worker",
        help="启动一个 Worker 节点（后台常驻，P2P 自动发现对端）",
    )
    _add_worker_args(p_worker)
    p_worker.set_defaults(func=cmd_worker)

    p_status = sub.add_parser(
        "status",
        help="查询本地 Runtime 状态（版本、capability、持久化节点信息）",
    )
    p_status.add_argument(
        "--data-dir",
        default=None,
        help="持久化数据目录（读取 node_meta.json 获取节点信息）",
    )
    p_status.set_defaults(func=cmd_status)

    p_identity = sub.add_parser(
        "identity",
        help="查看或初始化节点身份（endpoint id，用于 allowed_peer_ids 登记）",
    )
    identity_sub = p_identity.add_subparsers(dest="identity_command", required=True)
    p_identity_show = identity_sub.add_parser(
        "show", help="显示已持久化的 endpoint id（只读）"
    )
    p_identity_show.add_argument("--data-dir", required=True, help="持久化数据目录")
    p_identity_show.set_defaults(func=cmd_identity_show)
    p_identity_init = identity_sub.add_parser(
        "init", help="不存在时生成身份并显示 endpoint id"
    )
    p_identity_init.add_argument("--data-dir", required=True, help="持久化数据目录")
    p_identity_init.set_defaults(func=cmd_identity_init)

    p_version = sub.add_parser("version", help="显示版本号")
    p_version.set_defaults(func=cmd_version)

    p_metrics = sub.add_parser(
        "metrics",
        help="启动独立的 Prometheus HTTP exporter（/metrics 端点）",
    )
    p_metrics.add_argument(
        "--port",
        type=int,
        default=9100,
        help="HTTP 监听端口（默认 9100）",
    )
    p_metrics.add_argument(
        "--log-level",
        default="info",
        choices=["debug", "info", "warning", "error"],
        help="Python 侧日志级别",
    )
    p_metrics.set_defaults(func=cmd_metrics)

    args = parser.parse_args(argv)
    if not hasattr(args, "func"):
        parser.print_help()
        return 1
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
