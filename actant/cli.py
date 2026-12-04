"""Actant CLI — P2P 分布式任务编排引擎的命令行入口。

与 ray/prefect/celery 等中心化编排系统不同，Actant 是 P2P 对等架构：
`actant worker` 启动的节点无需连接中心服务器，通过 iroh 自动发现对端节点。
每个节点同时是编排器与执行器。

命令结构统一为 ``actant <noun> <verb>``：长驻进程是 ``worker`` /
``metrics serve``；本地一次性命令是 ``status`` / ``identity show|init`` /
``backup create|verify|restore`` / ``doctor`` / ``version``。需要连接已启动
服务节点的在线命令（``health`` / ``inspect`` / ``journal`` / ``pending`` /
``deferred`` / ``why`` / ``cancel`` / ``signal`` / ``drain`` / ``submit`` /
``resubmit`` / ``bundle`` / ``tui``）由可选扩展 ``extensions/act-service``
提供 ``actant-service`` 命令；``doctor`` 的服务探针在运行时延迟导入该扩展。

``worker`` 通过 ``--service-host/--service-port`` 可同时暴露 act-service 控制面；
``--import`` 在启动前导入 flow 模块并注册定义。

核心 CLI 的写操作限于 worker 生命周期与 `backup restore`；破坏性写命令要求
显式 ``--yes``。在线写命令的确认语义由 ``actant-service`` 维护。
"""

from __future__ import annotations

import argparse
import base64
import http.server
import importlib
import json
import logging
import os
import signal
import sys
import tempfile
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import actant
from actant._internal.backup import (
    create_backup,
    restore_backup,
    verify_backup,
)
from actant._internal.config import (
    DEFAULT_NODE_ROLE,
    DISCOVERY_MODES,
    NODE_ROLES,
    SCHEDULER_KINDS,
    build_actant_config,
)
from actant._internal.layout import (
    IDENTITY_KEY_FILE,
    NODE_META_FILE,
)
from actant.actant import (
    _ensure_identity,
    _identity_peer_id,
    metrics_text,
)
from actant.capabilities import BUILTIN_CAPABILITIES, TaskEvent
from actant.driver import EventLoopDriver
from actant.exceptions import BackupError
from actant.workflow import FLOW_REGISTRY

_logger = logging.getLogger("actant.cli")

#: ``--json`` 输出的 schema 版本；字段增删必须递增。
CLI_SCHEMA_VERSION = 1

#: 稳定退出码，供脚本判断失败类别。
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2
EXIT_NOT_FOUND = 3
EXIT_UNREACHABLE = 4
EXIT_TIMEOUT = 5
EXIT_CONFIRM_REQUIRED = 6

# --- 通用默认值 ---
DEFAULT_METRICS_PORT = 9100

# --- 超时 ---
DEFAULT_SERVICE_TIMEOUT_S = 30.0
DOCTOR_SERVICE_TIMEOUT_S = 2.0

# --- 环境变量名（运行时代码只在此声明；参考页描述同一组变量） ---
ENV_SERVICE_URL = "ACTANT_SERVICE_URL"
ENV_SERVICE_AUTH_KEY_FILE = "ACT_SERVICE_AUTH_KEY_FILE"
ENV_SERVICE_AUTH_KEY = "ACT_SERVICE_AUTH_KEY"
ENV_PAYLOAD_KEY_FILE = "ACTANT_PAYLOAD_KEY_FILE"
ENV_PAYLOAD_KEY = "ACTANT_PAYLOAD_KEY"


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
    绑定 ``0.0.0.0``：``--metrics-port`` / ``actant metrics serve`` 均为显式
    opt-in，供 Prometheus 跨机抓取；指标端点无认证，网络隔离由部署方负责。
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


def _json_mode(args: argparse.Namespace) -> bool:
    """命令是否请求结构化输出（读取命令共用 ``--json``）。"""
    return bool(getattr(args, "json", False))


def _json_safe(value: Any) -> Any:
    """把服务客户端返回的 Python 对象转为可 JSON 序列化的稳定结构。

    ``bytes`` 统一编码为 ``{"$bytes": "<base64>"}``（与服务协议一致），
    其他不可序列化对象退化为 ``str``，避免诊断命令因单个字段失败。
    """
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$bytes": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return str(value)


def _emit_json(kind: str, data: Any) -> None:
    """输出稳定的单对象 JSON；仅数据写 stdout。"""
    payload = {
        "schema_version": CLI_SCHEMA_VERSION,
        "kind": kind,
        "ok": True,
        "data": _json_safe(data),
    }
    print(json.dumps(payload, ensure_ascii=False))


def _emit_error(
    args: argparse.Namespace,
    kind: str,
    code: str,
    message: str,
    *,
    hint: str = "",
    exit_code: int = EXIT_ERROR,
) -> int:
    """输出稳定错误并返回退出码。

    ``--json`` 时把错误写进 stdout 的 ``error`` 对象；文本模式写 stderr。
    """
    if _json_mode(args):
        payload = {
            "schema_version": CLI_SCHEMA_VERSION,
            "kind": kind,
            "ok": False,
            "data": None,
            "error": {"code": code, "message": message, "hint": hint},
        }
        print(json.dumps(payload, ensure_ascii=False))
    else:
        print(f"error: {message}", file=sys.stderr)
        if hint:
            print(f"hint: {hint}", file=sys.stderr)
    return exit_code


class _CliError(Exception):
    """命令层可预期的失败：带稳定错误码与退出码。"""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        hint: str = "",
        exit_code: int = EXIT_ERROR,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.hint = hint
        self.exit_code = exit_code


def _read_secret_file(path: str) -> str:
    """读取密钥文件并去掉首尾空白；失败转 ``ValueError`` 由命令层报告。"""
    try:
        with open(path, encoding="utf-8") as f:
            return f.read().strip()
    except OSError as e:
        raise ValueError(f"failed to read secret file {path!r}: {e}") from e


def _resolve_service_url(args: argparse.Namespace) -> str:
    """解析服务基地址：``--service-url`` > ``ACTANT_SERVICE_URL``。"""
    url = getattr(args, "service_url", None) or os.environ.get(ENV_SERVICE_URL, "").strip()
    if not url:
        raise _CliError(
            "service_url_missing",
            "service URL is not configured",
            hint="pass --service-url or set ACTANT_SERVICE_URL",
            exit_code=EXIT_USAGE,
        )
    return str(url)


def _resolve_auth_key(
    args: argparse.Namespace, *, key_file_attr: str = "auth_key_file"
) -> str | None:
    """解析鉴权密钥：密钥文件优先，其次 ``ACT_SERVICE_AUTH_KEY``。

    不接受 argv 直接传密钥；``--auth-key-file`` / ``--service-auth-key-file``
    与对应的 ``*_KEY_FILE`` 环境变量避免密钥进入命令历史。
    """
    key_file = getattr(args, key_file_attr, None) or os.environ.get(
        ENV_SERVICE_AUTH_KEY_FILE, ""
    ).strip()
    if key_file:
        try:
            return _read_secret_file(str(key_file))
        except ValueError as e:
            raise _CliError(
                "auth_key_unreadable", str(e), exit_code=EXIT_USAGE
            ) from e
    key = os.environ.get(ENV_SERVICE_AUTH_KEY, "").strip()
    return key or None


def _open_service_client(args: argparse.Namespace) -> Any:
    """构造 act-service 客户端；扩展未安装时给出可执行提示。"""
    url = _resolve_service_url(args)
    try:
        from act_ext_service.protocol import ServiceClient  # type: ignore[import-not-found]
    except ImportError as e:
        raise _CliError(
            "service_client_unavailable",
            "act-service is not installed",
            hint="install it with `pip install -e extensions/act-service`",
            exit_code=EXIT_ERROR,
        ) from e
    return ServiceClient(
        url,
        timeout_s=float(getattr(args, "timeout", DEFAULT_SERVICE_TIMEOUT_S)),
        auth_key=_resolve_auth_key(args),
    )


def _service_failure(exc: Exception) -> tuple[str, int]:
    """把协议客户端异常映射为稳定错误码与退出码。"""
    name = type(exc).__name__
    kind = str(getattr(exc, "kind", ""))
    if name == "NotFoundError" or kind == "not_found":
        return "not_found", EXIT_NOT_FOUND
    if name == "AuthError":
        return "service_unauthorized", EXIT_ERROR
    if name in {"ActantTimeoutError", "TimeoutError"} or isinstance(exc, TimeoutError):
        return "timeout", EXIT_TIMEOUT
    if name == "NetworkError" or kind == "network":
        return "service_unreachable", EXIT_UNREACHABLE
    return "service_error", EXIT_ERROR


def _payload_signing_key(args: argparse.Namespace) -> str:
    """解析 payload 签名密钥。

    优先级：``--payload-signing-key-file`` > ``ACTANT_PAYLOAD_KEY_FILE`` >
    ``--payload-signing-key`` > ``ACTANT_PAYLOAD_KEY``。密钥文件优先，避免
    密钥进入命令历史。

    密钥是集群共享秘密：空字符串表示禁用签名，由核心在启动时记录 warn。
    不生成随机密钥——各节点独立随机值会让对端 MAC 校验必然失败（见
    ``payload::verify``），单节点改配置就会让整个集群的远端任务不可执行。
    """
    key_file = getattr(args, "payload_signing_key_file", None)
    if key_file:
        return _read_secret_file(str(key_file))
    env_file = os.environ.get(ENV_PAYLOAD_KEY_FILE, "").strip()
    if env_file:
        return _read_secret_file(env_file)
    if args.payload_signing_key:
        return str(args.payload_signing_key)
    env_key = os.environ.get(ENV_PAYLOAD_KEY, "").strip()
    if env_key:
        return env_key
    return ""


def _payload_signing_key_for_doctor(args: argparse.Namespace) -> str:
    """``doctor`` 只暴露密钥文件入口，按同一优先级解析。"""
    key_file = getattr(args, "payload_signing_key_file", None)
    if key_file:
        return _read_secret_file(str(key_file))
    env_file = os.environ.get(ENV_PAYLOAD_KEY_FILE, "").strip()
    if env_file:
        return _read_secret_file(env_file)
    return os.environ.get(ENV_PAYLOAD_KEY, "").strip()


def _split_comma(value: str | Sequence[str] | None) -> list[str] | None:
    """将逗号分隔字符串或字符串序列归一化为列表；空值返回 None。"""
    if value is None:
        return None
    if isinstance(value, str):
        if not value:
            return None
        return [v.strip() for v in value.split(",") if v.strip()]
    return [str(v).strip() for v in value if str(v).strip()]


def _as_str(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("expected a string")
    return value


def _as_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("expected an integer")
    return value


def _as_bool(value: Any) -> bool:
    if not isinstance(value, bool):
        raise ValueError("expected a boolean")
    return value


def _as_str_list(value: Any) -> list[str]:
    if isinstance(value, str):
        return _split_comma(value) or []
    if isinstance(value, (list, tuple)) and all(isinstance(item, str) for item in value):
        return [item.strip() for item in value if item.strip()]
    raise ValueError("expected a list of strings")


_ConfigConverter = Callable[[Any], Any]

#: ``--config`` 的 JSON 结构：section -> key -> (argparse dest, 转换器)。
_CONFIG_SECTIONS: dict[str, dict[str, tuple[str, _ConfigConverter]]] = {
    "node": {
        "name": ("name", _as_str),
        "data_dir": ("data_dir", _as_str),
        "role": ("role", _as_str),
    },
    "network": {
        "discovery": ("discovery", _as_str),
        "bootstrap_nodes": ("bootstrap_nodes", _as_str_list),
        "gossip_bootstrap_peers": ("gossip_bootstrap_peers", _as_str_list),
        "relay_endpoints": ("relay_endpoints", _as_str_list),
        "listen_ip": ("listen_ip", _as_str),
        "listen_port": ("listen_port", _as_int),
    },
    "failover": {
        "heartbeat_interval_ms": ("heartbeat_interval_ms", _as_int),
        "failure_timeout_ms": ("failure_timeout_ms", _as_int),
    },
    "execution": {
        "max_concurrent_tasks": ("max_concurrent_tasks", _as_int),
        "default_task_timeout_ms": ("default_task_timeout_ms", _as_int),
        "drain_timeout_secs": ("drain_timeout_secs", _as_int),
        "remote_fallback_delay_ms": ("remote_fallback_delay_ms", _as_int),
        "scheduler": ("scheduler", _as_str),
    },
    "lifecycle": {
        "host_flows": ("host_flows", _as_bool),
    },
    "metrics": {
        "port": ("metrics_port", _as_int),
    },
    "secrets": {
        "payload_signing_key_file": ("payload_signing_key_file", _as_str),
    },
}

_WORKER_CONFIG_EPILOG = """\
--config 的 JSON 键（命令行参数优先）：
  node       {name, data_dir, role}
  network    {discovery, bootstrap_nodes, gossip_bootstrap_peers,
              relay_endpoints, listen_ip, listen_port}
  failover   {heartbeat_interval_ms, failure_timeout_ms}
  execution  {max_concurrent_tasks, default_task_timeout_ms,
              drain_timeout_secs, remote_fallback_delay_ms, scheduler}
  lifecycle  {host_flows}
  metrics    {port}
  secrets    {payload_signing_key_file}
"""


def _load_config_file(path: str) -> dict[str, Any]:
    """读取并校验 worker JSON 配置，返回 ``{argparse dest: value}``。"""
    try:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
    except OSError as e:
        raise ValueError(f"failed to read config file {path!r}: {e}") from e
    except json.JSONDecodeError as e:
        raise ValueError(f"config file {path!r} is not valid JSON: {e}") from e
    if not isinstance(raw, dict):
        raise ValueError(f"config file {path!r} must contain a JSON object")

    values: dict[str, Any] = {}
    for section, entries in raw.items():
        spec = _CONFIG_SECTIONS.get(section)
        if spec is None:
            raise ValueError(
                f"unknown config section {section!r}; expected one of "
                f"{sorted(_CONFIG_SECTIONS)}"
            )
        if not isinstance(entries, dict):
            raise ValueError(f"config section {section!r} must be an object")
        for key, value in entries.items():
            field = spec.get(key)
            if field is None:
                raise ValueError(
                    f"unknown config key {section}.{key}; expected one of {sorted(spec)}"
                )
            dest, convert = field
            try:
                values[dest] = convert(value)
            except ValueError as e:
                raise ValueError(f"config {section}.{key}: {e}") from e
    return values


def _apply_config_file(args: argparse.Namespace) -> argparse.Namespace:
    """把 ``--config`` 的值填入尚未显式指定的参数（命令行优先）。"""
    path = getattr(args, "config", None)
    if not path:
        return args
    for dest, value in _load_config_file(str(path)).items():
        current = getattr(args, dest, None)
        # 布尔参数没有 None 默认值：False 视为未指定，命令行 --flag 可覆盖 true。
        if current is None or (isinstance(value, bool) and current is False):
            setattr(args, dest, value)
    return args


def _build_config(args: argparse.Namespace) -> Any:
    """根据 CLI 参数构造 ``_ActantConfig``；无自定义参数时返回 ``None``（用默认配置）。

    只有 ``--payload-signing-key`` / ``--payload-signing-key-file`` /
    ``ACTANT_PAYLOAD_KEY`` / ``ACTANT_PAYLOAD_KEY_FILE`` 也必须构造配置，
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

    from actant.actant import _FailoverConfig, _GossipConfig, _NetworkConfig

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

    return build_actant_config(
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


def cmd_metrics_serve(args: argparse.Namespace) -> int:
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
    except OSError as e:
        # bind 失败时 rt 已 start（worker 循环/LMDB 已就绪）——不收尾会泄漏。
        rt.stop()
        print(f"error: failed to bind metrics port {args.port}: {e}", file=sys.stderr)
        return EXIT_ERROR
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
    return EXIT_OK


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
                driver.close()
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
    try:
        args = _apply_config_file(args)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return EXIT_USAGE

    _configure_logging(args.log_level)

    for module in getattr(args, "imports", []) or []:
        try:
            importlib.import_module(module)
        except Exception as e:  # 用户模块边界：导入失败直接报错退出
            print(f"error: failed to import {module!r}: {e}", file=sys.stderr)
            return EXIT_ERROR

    service_auth_key: str | None = None
    if getattr(args, "service_host", None):
        try:
            service_auth_key = _resolve_auth_key(
                args, key_file_attr="service_auth_key_file"
            )
        except _CliError as e:
            print(f"error: {e.message}", file=sys.stderr)
            if e.hint:
                print(f"hint: {e.hint}", file=sys.stderr)
            return e.exit_code

    if (args.role or DEFAULT_NODE_ROLE) == "worker" and args.host_flows:
        print(
            "error: --role worker does not host flows; remove --host-flows "
            "or use --role orchestrator",
            file=sys.stderr,
        )
        return EXIT_USAGE

    try:
        config = _build_config(args)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return EXIT_USAGE

    rt = actant.Runtime(
        name=args.name,
        data_dir=args.data_dir,
        config=config,
    )
    # 默认订阅 TaskLifecycle，将任务事件打印到 stderr。
    rt.layer("TaskLifecycle").chain(_print_task_event)
    # start() 内部已调用 serve() 拉起 Worker 守护循环，此处不要再调一次。
    rt.start()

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
        except OSError as e:
            # bind 失败收尾：runtime 与 flow host 一并停止后再报告。
            if flow_host is not None:
                stop_event.set()
                flow_host.join(timeout=5.0)
            rt.stop()
            print(
                f"error: failed to bind metrics port {args.metrics_port}: {e}", file=sys.stderr
            )
            return EXIT_ERROR

    service_server: Any = None
    if getattr(args, "service_host", None):
        try:
            ServiceServer = _service_server_cls()
            service_server = ServiceServer(
                rt,
                host=args.service_host,
                port=args.service_port,
                auth_key=service_auth_key,
                allow_insecure=bool(getattr(args, "service_allow_insecure", False)),
            )
            service_server.start()
        except ValueError as e:
            if flow_host is not None:
                stop_event.set()
                flow_host.join(timeout=5.0)
            if metrics_server is not None:
                metrics_server.shutdown()
                metrics_server.server_close()
            rt.stop()
            print(f"error: invalid service configuration: {e}", file=sys.stderr)
            return EXIT_USAGE
        except Exception as e:  # 服务绑定 / 启动失败：已启动资源一并收尾
            if flow_host is not None:
                stop_event.set()
                flow_host.join(timeout=5.0)
            if metrics_server is not None:
                metrics_server.shutdown()
                metrics_server.server_close()
            rt.stop()
            print(f"error: failed to start service: {e}", file=sys.stderr)
            return EXIT_ERROR

    node_id = rt.node_id
    print(f"actant worker started: node_id={node_id}", file=sys.stderr)
    if args.data_dir:
        print(f"data_dir: {args.data_dir}", file=sys.stderr)
    if service_server is not None:
        print(f"service: {service_server.base_url}", file=sys.stderr)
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
    try:
        if service_server is not None:
            service_server.stop()
        if flow_host is not None:
            flow_host.join(timeout=5.0)
            if flow_host.is_alive():
                _logger.warning(
                    "flow host thread did not stop within 5s; "
                    "an in-flight flow replay will be aborted by shutdown"
                )
        rt.stop()
    finally:
        # stop 失败（shutdown 错误上抛）时 metrics server 仍须关闭，退出码
        # 由调用方的异常处理决定；跳过关闭会残留监听 socket。
        if metrics_server is not None:
            metrics_server.shutdown()
            metrics_server.server_close()
    print("worker stopped", file=sys.stderr)
    return EXIT_OK


def _service_server_cls() -> Any:
    """延迟导入 act-service 的 ServiceServer；测试可替换此入口。"""
    from act_ext_service.protocol import ServiceServer

    return ServiceServer


def _status_data(args: argparse.Namespace) -> dict[str, Any]:
    """收集 ``status`` 的结构化数据（不启动 Runtime）。"""
    capabilities = [
        {"name": name, "kind": BUILTIN_CAPABILITIES[name].kind}
        for name in sorted(BUILTIN_CAPABILITIES)
    ]
    data_dir = getattr(args, "data_dir", None)
    node: dict[str, Any] | None = None
    node_error: str | None = None
    if data_dir:
        meta_path = os.path.join(data_dir, NODE_META_FILE)
        if os.path.exists(meta_path):
            try:
                with open(meta_path, encoding="utf-8") as f:
                    meta = json.load(f)
                if isinstance(meta, dict):
                    node = meta
                else:
                    node_error = "failed to read node_meta.json: expected a JSON object"
            except (OSError, ValueError) as e:
                node_error = f"failed to read node_meta.json: {e}"
        else:
            node_error = (
                "node_meta.json not found "
                "(Runtime may not have been started with this data_dir)"
            )
    return {
        "version": actant.__version__,
        "capabilities": capabilities,
        "data_dir": data_dir,
        "node": node,
        "node_error": node_error,
    }


def cmd_status(args: argparse.Namespace) -> int:
    """查询本地 Runtime 状态（节点 ID、capability、handler 数、任务数）。

    读取 data_dir 元数据而非启动完整 Runtime。
    若未提供 ``--data-dir``，仅打印静态信息（版本、capability 列表）。
    若提供了 ``--data-dir``，尝试从持久化存储中读取节点信息。
    """
    data = _status_data(args)
    if _json_mode(args):
        _emit_json("actant.status", data)
        return EXIT_OK

    print(f"actant version: {data['version']}")
    print(f"capabilities: {len(data['capabilities'])}")
    for capability in data["capabilities"]:
        print(f"  {capability['name']}: kind={capability['kind']}")
    data_dir = data["data_dir"]
    if data_dir:
        print(f"data_dir: {data_dir}")
        node = data["node"]
        if node is not None:
            print(f"node_id: {node.get('node_id', 'unknown')}")
            print(f"last_started: {node.get('last_started', 'unknown')}")
        elif data["node_error"]:
            print(f"warning: {data['node_error']}", file=sys.stderr)
    else:
        print("data_dir: (none specified; use --data-dir to inspect a persisted node)")
    return EXIT_OK


def cmd_identity_show(args: argparse.Namespace) -> int:
    """打印已持久化身份的 endpoint id（只读，不启动 Runtime / 网络）。"""
    try:
        peer_id = _identity_peer_id(args.data_dir)
    except ValueError as e:
        return _emit_error(
            args,
            "actant.identity.show",
            "identity_corrupt",
            f"identity show failed: {e}",
            exit_code=EXIT_ERROR,
        )
    if peer_id is None:
        return _emit_error(
            args,
            "actant.identity.show",
            "identity_not_found",
            f"identity.key not found in {args.data_dir}",
            hint=f"run `actant identity init --data-dir {args.data_dir}` first",
            exit_code=EXIT_NOT_FOUND,
        )
    if _json_mode(args):
        _emit_json("actant.identity.show", {"peer_id": peer_id, "data_dir": args.data_dir})
    else:
        print(peer_id)
    return EXIT_OK


def cmd_identity_init(args: argparse.Namespace) -> int:
    """确保 data_dir 中存在节点身份并打印 endpoint id。

    部署前用它生成各节点的 endpoint id，再登记到其他节点的
    ``allowed_peer_ids``，无需先启动 Runtime。
    """
    try:
        peer_id = _ensure_identity(args.data_dir)
    except ValueError as e:
        return _emit_error(
            args,
            "actant.identity.init",
            "identity_init_failed",
            f"identity init failed: {e}",
            exit_code=EXIT_ERROR,
        )
    if _json_mode(args):
        _emit_json("actant.identity.init", {"peer_id": peer_id, "data_dir": args.data_dir})
    else:
        print(peer_id)
    return EXIT_OK


def cmd_version(args: argparse.Namespace) -> int:
    if _json_mode(args):
        _emit_json("actant.version", {"version": actant.__version__})
    else:
        print(actant.__version__)
    return EXIT_OK


def cmd_backup_create(args: argparse.Namespace) -> int:
    """从 data_dir 创建备份（目标节点需停止）。"""
    kind = "actant.backup.create"
    try:
        result = create_backup(args.data_dir, args.path)
    except BackupError as e:
        return _emit_error(
            args, kind, e.code, e.message, hint=e.hint, exit_code=EXIT_ERROR
        )
    except Exception as exc:  # CLI 边界：备份失败统一转为结构化错误
        return _emit_error(
            args, kind, "backup_create_failed", str(exc), exit_code=EXIT_ERROR
        )
    if _json_mode(args):
        _emit_json(kind, result)
    else:
        print(
            f"backup created: {result['dest_dir']} "
            f"({result['bytes']} bytes)"
        )
    return EXIT_OK


def _backup_exit_code(error: BackupError) -> int:
    if error.code == "confirmation_required":
        return EXIT_CONFIRM_REQUIRED
    return EXIT_NOT_FOUND if error.not_found else EXIT_ERROR


def cmd_backup_verify(args: argparse.Namespace) -> int:
    """校验备份目录；成功时返回工作流与 store 统计。"""
    kind = "actant.backup.verify"
    try:
        result = verify_backup(args.path)
    except BackupError as e:
        return _emit_error(
            args,
            kind,
            e.code,
            e.message,
            hint=e.hint,
            exit_code=_backup_exit_code(e),
        )
    except Exception as exc:  # CLI 边界：校验失败统一转为结构化错误
        return _emit_error(
            args, kind, "backup_verify_failed", str(exc), exit_code=EXIT_ERROR
        )
    if _json_mode(args):
        _emit_json(kind, result)
    else:
        print(f"ok: {result['ok']}")
        print(f"workflows: {result['workflow_count']}")
        for name, entry in result["entries"].items():
            print(f"{name}: {entry['bytes']} bytes")
    return EXIT_OK


def cmd_backup_restore(args: argparse.Namespace) -> int:
    """恢复备份到目标 data_dir；必须显式 --yes。"""
    kind = "actant.backup.restore"
    try:
        result = restore_backup(
            args.path, args.data_dir, confirmed=bool(getattr(args, "yes", False))
        )
    except BackupError as e:
        return _emit_error(
            args,
            kind,
            e.code,
            e.message,
            hint=e.hint,
            exit_code=_backup_exit_code(e),
        )
    except Exception as exc:  # CLI 边界：文件系统失败统一转为结构化错误
        return _emit_error(
            args, kind, "backup_restore_failed", str(exc), exit_code=EXIT_ERROR
        )
    if _json_mode(args):
        _emit_json(kind, result)
    else:
        for restored in result["restored"]:
            print(f"restored: {restored}")
        if result["previous_store_dirs"]:
            for previous in result["previous_store_dirs"]:
                print(f"previous: {previous}")
        if not result["identity_preserved"]:
            print(
                "warning: identity.key not found; the next start creates a new node id",
                file=sys.stderr,
            )
    return EXIT_OK


def _doctor_check(
    checks: list[dict[str, Any]],
    name: str,
    status: str,
    detail: str,
    hint: str = "",
) -> None:
    checks.append({"name": name, "status": status, "detail": detail, "hint": hint})


def cmd_doctor(args: argparse.Namespace) -> int:
    """本地预检：Python / SDK / 平台 / 临时目录 / 目录 / 身份 / 配置 / 密钥 / 服务。"""
    checks: list[dict[str, Any]] = []

    python_version = (
        f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    )
    _doctor_check(checks, "python", "ok", python_version)

    _doctor_check(checks, "actant", "ok", actant.__version__)

    if sys.platform.startswith("win"):
        _doctor_check(
            checks,
            "platform",
            "warn",
            sys.platform,
            "Windows is not covered by the multi-node baseline",
        )
    else:
        _doctor_check(checks, "platform", "ok", sys.platform)

    temp_dir = tempfile.gettempdir()
    if os.path.isdir(temp_dir) and os.access(temp_dir, os.W_OK):
        _doctor_check(checks, "temp_dir", "ok", f"{temp_dir} is writable")
    else:
        _doctor_check(checks, "temp_dir", "fail", f"{temp_dir} is not writable")

    data_dir = getattr(args, "data_dir", None)
    if data_dir:
        if os.path.isdir(data_dir):
            if os.access(data_dir, os.W_OK):
                _doctor_check(checks, "data_dir", "ok", f"{data_dir} is writable")
            else:
                _doctor_check(
                    checks,
                    "data_dir",
                    "fail",
                    f"{data_dir} is not writable",
                    "fix permissions or choose another --data-dir",
                )
            if os.path.exists(os.path.join(data_dir, IDENTITY_KEY_FILE)):
                _doctor_check(checks, "identity", "ok", "identity.key exists")
            else:
                _doctor_check(
                    checks,
                    "identity",
                    "warn",
                    "identity.key is missing",
                    f"run `actant identity init --data-dir {data_dir}`",
                )
        else:
            parent = os.path.dirname(data_dir) or "."
            if os.path.isdir(parent) and os.access(parent, os.W_OK):
                _doctor_check(
                    checks,
                    "data_dir",
                    "warn",
                    f"{data_dir} does not exist yet; parent is writable",
                )
            else:
                _doctor_check(
                    checks,
                    "data_dir",
                    "fail",
                    f"{data_dir} and its parent are not writable",
                )
            _doctor_check(
                checks,
                "identity",
                "warn",
                "data_dir does not exist yet",
                f"run `actant identity init --data-dir {data_dir}`",
            )
    else:
        _doctor_check(checks, "data_dir", "warn", "no --data-dir given")
        _doctor_check(checks, "identity", "warn", "no --data-dir given")

    config_path = getattr(args, "config", None)
    if config_path:
        try:
            _load_config_file(str(config_path))
        except ValueError as e:
            _doctor_check(checks, "config", "fail", str(e))
        else:
            _doctor_check(checks, "config", "ok", f"{config_path} is valid")
    else:
        _doctor_check(checks, "config", "warn", "no --config given")

    try:
        key = _payload_signing_key_for_doctor(args)
    except ValueError as e:
        _doctor_check(checks, "payload_key", "fail", str(e))
    else:
        if key:
            _doctor_check(checks, "payload_key", "ok", "payload signing key configured")
        else:
            _doctor_check(
                checks,
                "payload_key",
                "warn",
                "payload signing is disabled",
                "set --payload-signing-key-file or ACTANT_PAYLOAD_KEY",
            )

    url = getattr(args, "service_url", None) or os.environ.get(
        ENV_SERVICE_URL, ""
    ).strip()

    try:
        auth_key = _resolve_auth_key(args)
    except _CliError as e:
        _doctor_check(checks, "service_auth", "fail", e.message, e.hint)
    else:
        if auth_key:
            _doctor_check(checks, "service_auth", "ok", "auth key configured")
        elif url:
            _doctor_check(
                checks,
                "service_auth",
                "warn",
                "no auth key configured",
                "set --auth-key-file or ACT_SERVICE_AUTH_KEY_FILE",
            )
        else:
            _doctor_check(
                checks,
                "service_auth",
                "ok",
                "no service URL configured; auth key not required",
            )

    if url:
        try:
            health = _open_service_client(args).health()
        except _CliError as e:
            _doctor_check(checks, "service", "fail", e.message, e.hint)
        except Exception as exc:  # CLI 边界：服务检查失败只降级为诊断项
            code, _ = _service_failure(exc)
            # hint 是修复建议字段，不能塞稳定错误码；码放 detail 前缀供检索。
            _doctor_check(
                checks,
                "service",
                "fail",
                f"[{code}] {exc}",
                "检查服务进程是否启动、地址是否正确，以及鉴权密钥是否一致",
            )
        else:
            ready = bool(health.get("ready"))
            _doctor_check(
                checks,
                "service",
                "ok" if ready else "warn",
                f"{url} reachable",
                "" if ready else "service is reachable but not ready",
            )
    else:
        _doctor_check(
            checks,
            "service",
            "warn",
            "service URL not configured",
            "pass --service-url or set ACTANT_SERVICE_URL",
        )

    ok = not any(check["status"] == "fail" for check in checks)
    if _json_mode(args):
        _emit_json("actant.doctor", {"ok": ok, "checks": checks})
    else:
        for check in checks:
            print(f"[{check['status']}] {check['name']}: {check['detail']}")
        print(f"doctor: {'ok' if ok else 'failed'}")
    return EXIT_OK if ok else EXIT_ERROR


def _add_log_level_arg(p: Any) -> None:
    """日志级别参数：长驻命令共用，默认 info。"""
    p.add_argument(
        "--log-level",
        default="info",
        choices=["debug", "info", "warning", "error"],
        help="Python 侧日志级别（默认 info；Rust 侧用 RUST_LOG 环境变量）",
    )


def _add_data_dir_arg(p: Any, help_text: str = "持久化数据目录", *, required: bool = False) -> None:
    """数据目录参数：所有需要持久化路径的命令共用同一默认值与文案。"""
    p.add_argument("--data-dir", default=None, required=required, help=help_text)


def _add_output_args(p: Any, *, ndjson: bool = False) -> None:
    """结构化输出开关：读取命令共用同一组定义。"""
    group = p.add_mutually_exclusive_group()
    group.add_argument(
        "--json",
        action="store_true",
        help="输出稳定 JSON 对象（schema_version/kind/ok/data/error）",
    )
    if ndjson:
        group.add_argument(
            "--ndjson",
            action="store_true",
            help="一行一个 JSON 对象（适合管道与逐条消费）",
        )



def _add_service_args(
    p: Any, *, timeout_default: float = DEFAULT_SERVICE_TIMEOUT_S
) -> None:
    """act-service 连接参数：doctor 的可选服务探针使用。"""
    p.add_argument(
        "--service-url",
        default=None,
        help="服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）",
    )
    p.add_argument(
        "--auth-key-file",
        default=None,
        help=(
            "HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE；"
            "兼容 ACT_SERVICE_AUTH_KEY）"
        ),
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=timeout_default,
        help=f"单次请求超时秒数（默认 {timeout_default:g}）",
    )


def _add_payload_key_file_arg(p: Any) -> None:
    """签名密钥文件入口：worker 与 doctor 共用同一文案。"""
    p.add_argument(
        "--payload-signing-key-file",
        default=None,
        help=(
            "从文件读取 payload 签名密钥（也可用 ACTANT_PAYLOAD_KEY_FILE）；"
            "优先于 --payload-signing-key，避免密钥进入命令历史"
        ),
    )


def _add_worker_args(p: Any) -> None:
    """worker 子命令参数；按主题分组，避免单个扁平命名空间继续膨胀。

    长尾配置由 ``--config`` 承载，高频参数保留为 flag。
    """
    node = p.add_argument_group("节点与生命周期")
    node.add_argument(
        "--name",
        default=None,
        help="节点名称（默认取持久身份的 endpoint id，保证集群内唯一且重启稳定）",
    )
    _add_data_dir_arg(node, "持久化数据目录（默认使用系统临时目录）")
    _add_log_level_arg(node)
    node.add_argument(
        "--role",
        default=None,
        choices=list(NODE_ROLES),
        help=(
            "节点拓扑角色（默认 both）。orchestrator 只编排不执行本地任务；"
            "worker 只执行任务、不 claim workflow、不驱动 flow host"
        ),
    )
    node.add_argument(
        "--config",
        default=None,
        help="JSON 配置文件路径；未显式指定的命令行参数从文件取值，命令行优先",
    )
    node.add_argument(
        "--host-flows",
        action="store_true",
        help=(
            "常驻 flow host：持续扫描 data_dir 中未完成工作流并从 journal 重放，"
            "包括其他进程 start_flow 提交的工作流。"
        ),
    )

    execution = p.add_argument_group("执行与调度")
    execution.add_argument(
        "--max-concurrent-tasks",
        type=int,
        default=None,
        help="单节点最大并发任务数（默认 CPU 核数）",
    )
    execution.add_argument(
        "--default-task-timeout-ms",
        type=int,
        default=None,
        help="任务默认超时毫秒（默认 30000）",
    )
    execution.add_argument(
        "--drain-timeout-secs",
        type=int,
        default=None,
        help="退出时等待在途任务的最长秒数（默认 30）",
    )
    execution.add_argument(
        "--remote-fallback-delay-ms",
        type=int,
        default=None,
        help="本地无法执行时任务重新入队前的延迟毫秒（默认 500）",
    )
    execution.add_argument(
        "--scheduler",
        default=None,
        choices=list(SCHEDULER_KINDS),
        help="调度器类型（默认 priority）",
    )

    network = p.add_argument_group("网络")
    network.add_argument(
        "--bootstrap-nodes",
        default=None,
        help=(
            "逗号分隔的 bootstrap 节点地址（完整 endpoint_addr）；其中的 "
            "endpoint id 会自动用于 gossip 引导"
        ),
    )
    network.add_argument(
        "--gossip-bootstrap-peers",
        default=None,
        help=(
            "逗号分隔的 gossip 引导对端 endpoint ID；仅在只有 id、没有地址时"
            "需要，bootstrap-nodes 里的 id 会自动并入"
        ),
    )
    network.add_argument(
        "--discovery",
        default=None,
        choices=list(DISCOVERY_MODES),
        help=(
            "节点发现 preset（默认 none；显式 --data-dir 时为 local）。纯内网/离线用 none；"
            "也可用 ACTANT_DISCOVERY 环境变量覆盖"
        ),
    )
    network.add_argument(
        "--listen-ip",
        default=None,
        help="P2P 监听 IPv4 地址（默认所有接口；内网部署建议显式指定）",
    )
    network.add_argument(
        "--listen-port",
        type=int,
        default=None,
        help="P2P 监听端口（默认随机端口）",
    )
    network.add_argument(
        "--relay-endpoints",
        default=None,
        help="逗号分隔的自建 relay URL 列表（覆盖 preset 自带 relay）",
    )

    failover = p.add_argument_group("故障转移")
    failover.add_argument(
        "--heartbeat-interval-ms",
        type=int,
        default=None,
        help="故障转移心跳间隔毫秒",
    )
    failover.add_argument(
        "--failure-timeout-ms",
        type=int,
        default=None,
        help="故障转移超时判定毫秒",
    )

    security = p.add_argument_group("安全")
    security.add_argument(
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
    _add_payload_key_file_arg(security)

    metrics = p.add_argument_group("指标")
    metrics.add_argument(
        "--metrics-port",
        type=int,
        default=None,
        help="若指定，在该端口启动 Prometheus HTTP exporter（/metrics 端点）",
    )


def _build_parser() -> argparse.ArgumentParser:
    """构造完整 CLI 解析器（测试与文档生成共用）。"""
    parser = argparse.ArgumentParser(
        prog="actant",
        description="Actant CLI — P2P 分布式任务编排引擎",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {actant.__version__}",
    )
    sub = parser.add_subparsers(dest="command", metavar="<command>")

    p_worker = sub.add_parser(
        "worker",
        help="启动 Worker 节点（可选内嵌 act-service 控制面）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=_WORKER_CONFIG_EPILOG,
    )
    _add_worker_args(p_worker)
    p_worker.add_argument(
        "--import",
        dest="imports",
        action="append",
        default=[],
        help="启动前导入的 Python 模块（可重复；用于注册 flow 定义）",
    )
    p_worker.add_argument(
        "--service-host",
        default=None,
        help="同时启动 act-service 的监听地址（设置后启用内嵌控制面）",
    )
    p_worker.add_argument(
        "--service-port",
        type=int,
        default=8000,
        help="act-service 监听端口（默认 8000；仅 --service-host 时生效）",
    )
    p_worker.add_argument(
        "--service-auth-key-file",
        default=None,
        help="act-service HMAC 密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE / ACT_SERVICE_AUTH_KEY）",
    )
    p_worker.add_argument(
        "--service-allow-insecure",
        action="store_true",
        help="允许 act-service 无鉴权监听非 loopback 地址（仅可信网络）",
    )
    p_worker.set_defaults(func=cmd_worker)

    p_metrics = sub.add_parser(
        "metrics",
        help="指标导出（serve 启动独立 exporter）",
        description=(
            "独立 exporter 仅用于验证 Prometheus/OTLP 抓取配置；"
            "无 worker 时只有零值指标，生产指标请用 `actant worker --metrics-port`。"
        ),
    )
    metrics_sub = p_metrics.add_subparsers(dest="metrics_command", metavar="<action>")
    p_metrics_serve = metrics_sub.add_parser(
        "serve",
        help="启动独立的 Prometheus HTTP exporter（/metrics 端点）",
    )
    _add_log_level_arg(p_metrics_serve)
    p_metrics_serve.add_argument(
        "--port",
        type=int,
        default=DEFAULT_METRICS_PORT,
        help=f"HTTP 监听端口（默认 {DEFAULT_METRICS_PORT}）",
    )
    p_metrics_serve.set_defaults(func=cmd_metrics_serve)

    p_status = sub.add_parser(
        "status",
        help="查询本地 Runtime 离线摘要（版本、capability、持久化节点信息）",
    )
    _add_data_dir_arg(
        p_status,
        "持久化数据目录（读取 node_meta.json 获取节点信息）",
    )
    _add_output_args(p_status)
    p_status.set_defaults(func=cmd_status)

    p_identity = sub.add_parser(
        "identity",
        help="查看或初始化节点身份（endpoint id，用于 allowed_peer_ids 登记）",
    )
    identity_sub = p_identity.add_subparsers(dest="identity_command", metavar="<action>")
    p_identity_show = identity_sub.add_parser(
        "show", help="显示已持久化的 endpoint id（只读）"
    )
    _add_data_dir_arg(p_identity_show, required=True)
    _add_output_args(p_identity_show)
    p_identity_show.set_defaults(func=cmd_identity_show)
    p_identity_init = identity_sub.add_parser(
        "init", help="不存在时生成身份并显示 endpoint id"
    )
    _add_data_dir_arg(p_identity_init, required=True)
    _add_output_args(p_identity_init)
    p_identity_init.set_defaults(func=cmd_identity_init)

    p_backup = sub.add_parser(
        "backup",
        help="备份创建、校验与恢复（create / verify / restore）",
    )
    backup_sub = p_backup.add_subparsers(dest="backup_command", metavar="<action>")
    p_backup_create = backup_sub.add_parser(
        "create", help="从 data_dir 创建备份（目标节点需停止）"
    )
    p_backup_create.add_argument("path", help="备份输出目录（必须为空或不存在）")
    _add_data_dir_arg(p_backup_create, required=True)
    _add_output_args(p_backup_create)
    p_backup_create.set_defaults(func=cmd_backup_create)
    p_backup_verify = backup_sub.add_parser(
        "verify", help="校验备份目录并用临时 Runtime 打开 LMDB"
    )
    p_backup_verify.add_argument("path", help="备份目录（backup_data_dir 的输出）")
    _add_output_args(p_backup_verify)
    p_backup_verify.set_defaults(func=cmd_backup_verify)
    p_backup_restore = backup_sub.add_parser(
        "restore", help="把备份恢复到目标 data_dir（需 --yes，先停止节点）"
    )
    p_backup_restore.add_argument("path", help="备份目录")
    _add_data_dir_arg(p_backup_restore, required=True)
    p_backup_restore.add_argument(
        "--yes",
        action="store_true",
        help="确认覆盖目标 store；旧目录会改名为 store.bak-<时间>",
    )
    _add_output_args(p_backup_restore)
    p_backup_restore.set_defaults(func=cmd_backup_restore)

    p_doctor = sub.add_parser(
        "doctor",
        help="本地预检：Python / SDK / 平台 / 目录 / 身份 / 配置 / 密钥 / 服务",
    )
    _add_data_dir_arg(p_doctor)
    p_doctor.add_argument("--config", default=None, help="worker JSON 配置路径（可选预检）")
    _add_payload_key_file_arg(p_doctor)
    _add_service_args(p_doctor, timeout_default=DOCTOR_SERVICE_TIMEOUT_S)
    _add_output_args(p_doctor)
    p_doctor.set_defaults(func=cmd_doctor)

    p_version = sub.add_parser("version", help="显示版本号")
    _add_output_args(p_version)
    p_version.set_defaults(func=cmd_version)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    func = getattr(args, "func", None)
    if func is None:
        command = getattr(args, "command", None)
        if command:
            print(
                f"error: `actant {command}` requires a subcommand",
                file=sys.stderr,
            )
        else:
            parser.print_help(sys.stderr)
        return EXIT_USAGE
    return int(func(args))


if __name__ == "__main__":
    sys.exit(main())
