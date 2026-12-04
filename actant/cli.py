"""Actant CLI — P2P 分布式任务编排引擎的命令行入口。

与 ray/prefect/celery 等中心化编排系统不同，Actant 是 P2P 对等架构：
`actant worker` 启动的节点无需连接中心服务器，通过 iroh 自动发现对端节点。
每个节点同时是编排器与执行器。

命令结构统一为 ``actant <noun> <verb>``：长驻进程是 ``worker`` /
``metrics serve``；本地一次性命令是 ``status`` / ``identity show|init`` /
``backup create|verify|restore`` / ``doctor`` / ``version``；在线命令经 act-service
协议 v1 访问已启动的服务节点——读命令是 ``health`` / ``inspect``（node /
workflow / workflows / task / result / definitions / wait-points）/ ``journal`` /
``pending`` / ``deferred`` / ``why`` / ``bundle``，写命令是 ``submit`` /
``resubmit`` / ``cancel`` / ``signal`` / ``drain``，以及交互式 ``tui``。读取
命令支持 ``--json``，输出 ``{schema_version, kind, ok, data, error}``，并共用
稳定退出码。

``worker`` 通过 ``--service-host/--service-port`` 可同时暴露 act-service 控制面；
``--import`` 在启动前导入 flow 模块并注册定义。

CLI 的写操作限于 worker 生命周期、`backup restore`、`submit` / `resubmit` /
`cancel` / `signal` / `drain` 与 TUI 内的确认式动作。破坏性写命令要求显式
``--yes``。
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.server
import importlib
import json
import logging
import os
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, cast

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
from actant.exceptions import BackupError, NotFoundError, SerializationError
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

# --- 有界输出默认值 ---
DEFAULT_LIST_LIMIT = 100
# bundle 的默认值与上限的权威源在 act-service 协议层；这里只留**回退值**——
# 扩展未安装（CLI 单测/独立分发）时校验仍可用，扩展已安装时执行期覆盖为
# 协议常量（见 cmd_bundle.action），两端上限漂移不会静默。
BUNDLE_DEFAULT_WORKFLOWS = 20
BUNDLE_MAX_WORKFLOWS = 200
BUNDLE_DEFAULT_EVENTS = 50
BUNDLE_MAX_EVENTS = 1000

# --- 超时 / 轮询 ---
DEFAULT_SERVICE_TIMEOUT_S = 30.0
DOCTOR_SERVICE_TIMEOUT_S = 2.0
DEFAULT_FOLLOW_TIMEOUT_S = 15.0
FOLLOW_POLL_INTERVAL_S = 0.5
TUI_DEFAULT_REFRESH_S = 2.0

# --- 时间换算 ---
NS_PER_SECOND = 1_000_000_000
DURATION_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600}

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


def _contracts() -> Any:
    """CLI 与 TUI 共用的协议语义；仅在 act-service 可用路径内调用。"""
    from act_ext_service import contracts  # type: ignore[import-not-found]

    return contracts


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


def _run_service_command(
    args: argparse.Namespace,
    kind: str,
    action: Callable[[Any], int],
) -> int:
    """执行需要 act-service 的命令，统一转换连接 / 鉴权 / 未找到错误。"""
    try:
        return action(_open_service_client(args))
    except _CliError as e:
        return _emit_error(
            args, kind, e.code, e.message, hint=e.hint, exit_code=e.exit_code
        )
    except Exception as exc:  # CLI 边界：协议异常统一转为结构化错误并以非零退出
        code, exit_code = _service_failure(exc)
        return _emit_error(args, kind, code, str(exc), exit_code=exit_code)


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


def _positive_limit(args: argparse.Namespace) -> int:
    """读取并校验 ``--limit``。"""
    limit = int(getattr(args, "limit", DEFAULT_LIST_LIMIT))
    if limit <= 0:
        raise _CliError("invalid_limit", "--limit must be >= 1", exit_code=EXIT_USAGE)
    return limit


def _parse_cursor(raw: str | None) -> tuple[int, int, int] | None:
    """解析 ``<seq>:<timestamp_ns>:<logical>`` 游标。"""
    if not raw:
        return None
    parts = str(raw).split(":")
    if len(parts) != 3:
        raise _CliError(
            "invalid_cursor",
            f"invalid cursor {raw!r}: expected <seq>:<timestamp_ns>:<logical>",
            exit_code=EXIT_USAGE,
        )
    try:
        cursor = (int(parts[0]), int(parts[1]), int(parts[2]))
    except ValueError as e:
        raise _CliError(
            "invalid_cursor",
            f"invalid cursor {raw!r}: expected integers",
            exit_code=EXIT_USAGE,
        ) from e
    if any(value < 0 for value in cursor):
        raise _CliError(
            "invalid_cursor",
            f"invalid cursor {raw!r}: values must be >= 0",
            exit_code=EXIT_USAGE,
        )
    return cursor


def _event_cursor(event: Mapping[str, Any]) -> tuple[int, int, int] | None:
    """从 journal / history 事件提取下一轮游标；字段缺失时返回 ``None``。"""
    seq = event.get("seq")
    if not isinstance(seq, int):
        seq = event.get("sequence")
    timestamp_ns = event.get("timestamp_ns")
    logical = event.get("logical")
    if isinstance(seq, int) and isinstance(timestamp_ns, int) and isinstance(logical, int):
        return (seq, timestamp_ns, logical)
    return None


def _print_event(event: Mapping[str, Any], *, as_json: bool) -> None:
    """输出单条 journal 事件（NDJSON 或人类可读摘要）。"""
    if as_json:
        print(json.dumps(_json_safe(event), ensure_ascii=False))
        return
    seq = event.get("seq", event.get("sequence", "?"))
    kind = event.get("kind", "")
    task_id = event.get("task_id") or ""
    print(f"{seq} {kind} {task_id}".rstrip())


def _print_row(row: Any) -> None:
    """输出 pending / deferred 的一行人类可读摘要。"""
    if not isinstance(row, Mapping):
        print(row)
        return
    parts = [str(row.get("task_id") or row.get("id") or "?")]
    for key in ("name", "state", "reason", "waited_ms", "workflow_id"):
        value = row.get(key)
        if value is not None:
            parts.append(f"{key}={value}")
    print(" ".join(parts))


def _task_row(task_id: str, task: Any) -> dict[str, Any]:
    """把完整任务快照压成有界诊断行，不输出 result 字节本身。"""
    payload = task if isinstance(task, Mapping) else {}
    result = payload.get("result")
    result_bytes = len(result) if isinstance(result, (bytes, bytearray, memoryview)) else 0
    return {
        "task_id": task_id,
        "state": payload.get("state"),
        "error": payload.get("error"),
        "retry_count": payload.get("retry_count"),
        "attempt": payload.get("attempt"),
        "has_result": result is not None,
        "result_bytes": result_bytes,
    }


def _workflow_summary(state: Mapping[str, Any], limit: int) -> dict[str, Any]:
    """把完整工作流状态压成有界摘要（任务行受 ``limit`` 约束）。"""
    raw_tasks = state.get("tasks")
    tasks: Mapping[str, Any] = raw_tasks if isinstance(raw_tasks, Mapping) else {}
    task_ids = sorted(str(task_id) for task_id in tasks)
    shown = task_ids[:limit]
    data: dict[str, Any] = {
        "workflow_id": state.get("workflow_id"),
        "state": state.get("state"),
        "failure_strategy": state.get("failure_strategy"),
        "error": state.get("error"),
        "succeeded_count": state.get("succeeded_count"),
        "total_count": state.get("total_count"),
        "task_count": len(task_ids),
        "tasks": [_task_row(task_id, tasks[task_id]) for task_id in shown],
        "truncated": len(task_ids) > limit,
    }
    return data


def cmd_health(args: argparse.Namespace) -> int:
    """查询服务节点健康快照。"""
    kind = "actant.health"

    def action(client: Any) -> int:
        health = client.health()
        if _json_mode(args):
            _emit_json(kind, health)
            return EXIT_OK
        for key in (
            "node_id",
            "worker_state",
            "ready",
            "draining",
            "peer_count",
            "lifecycle_dropped",
        ):
            if key in health:
                print(f"{key}: {health[key]}")
        store = health.get("store")
        if store is not None:
            print(f"store: {json.dumps(_json_safe(store), ensure_ascii=False)}")
        if health.get("store_error"):
            print(f"store_error: {health['store_error']}", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_list(args: argparse.Namespace) -> int:
    """列出工作流与状态摘要（单请求，有界输出）。"""
    kind = "actant.list"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        workflow_ids, summaries = client.list_workflows_summaries(
            include_archived=bool(getattr(args, "archived", False))
        )
        selected = workflow_ids[:limit]
        rows: list[dict[str, Any]] = []
        for workflow_id in selected:
            summary = summaries.get(workflow_id)
            if isinstance(summary, Mapping):
                view = _contracts().workflow_view(summary)
                row: dict[str, Any] = {
                    "workflow_id": workflow_id,
                    "state": view["state"],
                    "failure_strategy": view["failure_strategy"],
                    "succeeded_count": view["succeeded_count"],
                    "total_count": view["total_count"],
                    "started_at_ms": view["started_at_ms"],
                    "error": view["error"] or None,
                }
            else:
                row = {
                    "workflow_id": workflow_id,
                    "error": "state summary unavailable",
                }
            rows.append(row)
        truncated = len(workflow_ids) > limit
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflows": rows,
                    "count": len(rows),
                    "total": len(workflow_ids),
                    "truncated": truncated,
                },
            )
        else:
            for row in rows:
                succeeded = row.get("succeeded_count")
                total = row.get("total_count")
                progress = (
                    f"{succeeded}/{total}"
                    if isinstance(succeeded, int) and isinstance(total, int)
                    else "?"
                )
                line = (
                    f"{row['workflow_id']} state={row.get('state') or '?'} "
                    f"progress={progress}"
                )
                if row.get("error"):
                    line += f" error={row['error']}"
                print(line)
        if truncated:
            print(f"warning: truncated to {limit} workflows", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _result_text(value: Any) -> str:
    """CLI 文本模式的结果预览；大字节串只输出长度与头部 hex。"""
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        head = raw[:64].hex()
        return f"<{len(raw)} bytes> {head}{'…' if len(raw) > 64 else ''}"
    text = repr(value)
    if len(text) > 4000:
        text = text[:4000] + " …（已截断）"
    return text


def cmd_result(args: argparse.Namespace) -> int:
    """读取工作流持久化返回值。"""
    kind = "actant.result"

    def action(client: Any) -> int:
        value = client.result(args.workflow_id)
        if _json_mode(args):
            _emit_json(
                kind, {"workflow_id": args.workflow_id, "result": value}
            )
        else:
            print(_result_text(value))
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_definitions(args: argparse.Namespace) -> int:
    """列出宿主已登记的 flow 定义。"""
    kind = "actant.definitions"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        refs = client.definitions()
        selected = refs[:limit]
        rows = [_definition_payload(ref) for ref in selected]
        truncated = len(refs) > limit
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {"definitions": rows, "count": len(rows), "truncated": truncated},
            )
        else:
            for row in rows:
                print(
                    f"{row['name']}@{row['version']} "
                    f"{str(row.get('hash') or '')[:12]}"
                )
        if truncated:
            print(f"warning: truncated to {limit} definitions", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_wait_points(args: argparse.Namespace) -> int:
    """从工作流 journal 提取等待点与活跃状态。"""
    kind = "actant.wait-points"

    def action(client: Any) -> int:
        events = client.journal(args.workflow_id)
        points = _contracts().discover_wait_points(events)
        if getattr(args, "active_only", False):
            points = [item for item in points if item["active"]]
        rows = [
            {"key": item["key"], "active": item["active"] == "1"}
            for item in points
        ]
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflow_id": args.workflow_id,
                    "wait_points": rows,
                    "count": len(rows),
                },
            )
        else:
            for row in rows:
                print(f"{row['key']} {'active' if row['active'] else 'resolved'}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_inspect_node(args: argparse.Namespace) -> int:
    """查询本节点与在线 peer 的视图。"""
    kind = "actant.inspect.node"

    def action(client: Any) -> int:
        nodes = client.nodes()
        if _json_mode(args):
            _emit_json(kind, nodes)
            return EXIT_OK
        self_node = nodes.get("self") or {}
        for key in (
            "node_id",
            "peer_id",
            "name",
            "role",
            "worker_state",
            "ready",
            "draining",
            "peer_count",
            "max_concurrent_tasks",
        ):
            if key in self_node:
                print(f"{key}: {self_node[key]}")
        local_tasks = self_node.get("tasks") or []
        print(f"tasks: {len(local_tasks)}")
        peers = nodes.get("peers") or []
        print(f"peers: {len(peers)}")
        for peer in peers:
            if isinstance(peer, Mapping):
                ident = peer.get("peer_id") or peer.get("node_id") or "?"
                print(
                    f"  {ident} role={peer.get('role', '-')} "
                    f"state={peer.get('worker_state', '-')}"
                )
            else:
                print(f"  {peer}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_inspect_workflow(args: argparse.Namespace) -> int:
    """查询工作流状态与有界任务列表（不输出结果字节）。"""
    kind = "actant.inspect.workflow"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        state = client.state(args.workflow_id)
        if state is None:
            raise _CliError(
                "workflow_not_found",
                f"workflow {args.workflow_id!r} not found",
                exit_code=EXIT_NOT_FOUND,
            )
        data = _workflow_summary(state, limit)
        if _json_mode(args):
            _emit_json(kind, data)
            return EXIT_OK
        for key in (
            "workflow_id",
            "state",
            "failure_strategy",
            "succeeded_count",
            "total_count",
            "task_count",
        ):
            if key in data:
                print(f"{key}: {data[key]}")
        if data.get("error"):
            print(f"error: {data['error']}")
        for row in data["tasks"]:
            line = (
                f"  {row['task_id']} state={row['state']} "
                f"attempt={row['attempt']} retries={row['retry_count']}"
            )
            if row.get("error"):
                line += f" error={row['error']}"
            if row.get("has_result"):
                line += f" result_bytes={row['result_bytes']}"
            print(line)
        if data["truncated"]:
            print(f"warning: truncated to {limit} tasks", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_inspect_task(args: argparse.Namespace) -> int:
    """按 task_id 查询任务；未提供 ``--workflow`` 时扫描最近工作流。"""
    kind = "actant.inspect.task"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        task_id = args.task_id
        workflow_id = getattr(args, "workflow", None)
        state: Mapping[str, Any] | None = None
        if workflow_id:
            state = client.state(workflow_id)
            if state is None:
                raise _CliError(
                    "workflow_not_found",
                    f"workflow {workflow_id!r} not found",
                    exit_code=EXIT_NOT_FOUND,
                )
        else:
            for candidate_id in client.list_workflows(include_archived=True)[:limit]:
                candidate = client.state(candidate_id)
                if candidate is None:
                    continue
                tasks = candidate.get("tasks")
                if isinstance(tasks, Mapping) and task_id in tasks:
                    state = candidate
                    workflow_id = candidate_id
                    break
        tasks = state.get("tasks") if isinstance(state, Mapping) else None
        task = tasks.get(task_id) if isinstance(tasks, Mapping) else None
        if task is None:
            raise _CliError(
                "task_not_found",
                f"task {task_id!r} not found",
                hint="pass --workflow to scope the scan",
                exit_code=EXIT_NOT_FOUND,
            )
        data = _task_row(task_id, task)
        data["workflow_id"] = workflow_id
        if _json_mode(args):
            _emit_json(kind, data)
            return EXIT_OK
        for key in (
            "task_id",
            "workflow_id",
            "state",
            "attempt",
            "retry_count",
            "has_result",
            "result_bytes",
        ):
            if key in data:
                print(f"{key}: {data[key]}")
        if data.get("error"):
            print(f"error: {data['error']}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_journal(args: argparse.Namespace) -> int:
    """读取 journal / history；``--follow`` 按超时轮询增量。"""
    kind = "actant.journal"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        cursor = _parse_cursor(getattr(args, "after", None))
        workflow_id = args.workflow_id
        raw = bool(getattr(args, "raw", False))
        as_json = bool(getattr(args, "ndjson", False))

        if getattr(args, "follow", False):
            if _json_mode(args):
                raise _CliError(
                    "invalid_output",
                    "--follow supports text or --ndjson, not --json",
                    exit_code=EXIT_USAGE,
                )
            timeout = float(getattr(args, "follow_timeout", DEFAULT_FOLLOW_TIMEOUT_S))
            if timeout <= 0:
                raise _CliError(
                    "invalid_timeout",
                    "--follow-timeout must be > 0",
                    exit_code=EXIT_USAGE,
                )
            deadline = time.monotonic() + timeout
            emitted = 0
            while emitted < limit and time.monotonic() < deadline:
                events = client.journal(workflow_id, raw=raw, after=cursor)
                for event in events:
                    if emitted >= limit:
                        break
                    _print_event(event, as_json=as_json)
                    emitted += 1
                    cursor = _event_cursor(event) or cursor
                time.sleep(FOLLOW_POLL_INTERVAL_S)
            return EXIT_OK

        events = client.journal(workflow_id, raw=raw, after=cursor)
        truncated = len(events) > limit
        events = events[:limit]
        if as_json:
            for event in events:
                _print_event(event, as_json=True)
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflow_id": workflow_id,
                    "events": events,
                    "count": len(events),
                    "truncated": truncated,
                },
            )
        else:
            for event in events:
                _print_event(event, as_json=False)
        if truncated:
            print(f"warning: truncated to {limit} events", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_pending(args: argparse.Namespace) -> int:
    """列出尚未开始的节点与阻塞原因。"""
    kind = "actant.pending"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        rows = client.pending(args.workflow_id)
        truncated = len(rows) > limit
        rows = rows[:limit]
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {
                    "workflow_id": args.workflow_id,
                    "pending": rows,
                    "count": len(rows),
                    "truncated": truncated,
                },
            )
        else:
            for row in rows:
                _print_row(row)
        if truncated:
            print(f"warning: truncated to {limit} rows", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_deferred(args: argparse.Namespace) -> int:
    """列出本节点处于放置 / 配额延后的任务。"""
    kind = "actant.deferred"

    def action(client: Any) -> int:
        limit = _positive_limit(args)
        rows = client.deferred()
        truncated = len(rows) > limit
        rows = rows[:limit]
        if getattr(args, "ndjson", False):
            for row in rows:
                print(json.dumps(_json_safe(row), ensure_ascii=False))
        elif _json_mode(args):
            _emit_json(
                kind,
                {"deferred": rows, "count": len(rows), "truncated": truncated},
            )
        else:
            for row in rows:
                _print_row(row)
        if truncated:
            print(f"warning: truncated to {limit} rows", file=sys.stderr)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_why(args: argparse.Namespace) -> int:
    """查询单任务的延后原因。"""
    kind = "actant.why"

    def action(client: Any) -> int:
        reason = client.why(args.task_id)
        if _json_mode(args):
            _emit_json(kind, {"task_id": args.task_id, "reason": reason})
        elif reason:
            print(reason)
        else:
            print("no defer reason recorded")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_cancel(args: argparse.Namespace) -> int:
    """取消工作流；破坏性写操作要求显式 ``--yes``。"""
    kind = "actant.cancel"
    workflow_id = args.workflow_id
    if not getattr(args, "yes", False):
        return _emit_error(
            args,
            kind,
            "confirmation_required",
            f"cancelling workflow {workflow_id!r} requires --yes",
            hint="re-run with --yes to confirm",
            exit_code=EXIT_CONFIRM_REQUIRED,
        )

    def action(client: Any) -> int:
        client.cancel(workflow_id)
        data = {"workflow_id": workflow_id, "requested": True}
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(f"cancel requested: {workflow_id}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _signal_payload(args: argparse.Namespace) -> bytes:
    """信号 payload：文件原始字节优先，其次明文/``base64:`` 文本。"""
    payload_file = getattr(args, "payload_file", None)
    if payload_file:
        try:
            return Path(str(payload_file)).read_bytes()
        except OSError as e:
            raise _CliError(
                "payload_unreadable",
                f"failed to read payload file {payload_file!r}: {e}",
                exit_code=EXIT_ERROR,
            ) from e
    raw = getattr(args, "payload", None)
    if raw is None:
        return b""
    text = str(raw)
    try:
        return cast(bytes, _contracts().decode_signal_payload(text))
    except ValueError as e:
        raise _CliError(
            "invalid_payload",
            f"invalid base64 payload: {e}",
            exit_code=EXIT_USAGE,
        ) from e


def cmd_signal(args: argparse.Namespace) -> int:
    """向工作流等待点递交信号。"""
    kind = "actant.signal"

    def action(client: Any) -> int:
        payload = _signal_payload(args)
        echo = client.signal(args.workflow_id, args.key, payload)
        delivered = echo is not None
        data = {
            "workflow_id": args.workflow_id,
            "key": args.key,
            "payload_bytes": len(payload),
            "delivered": delivered,
            "echo_bytes": len(echo) if delivered else 0,
        }
        if _json_mode(args):
            _emit_json(kind, data)
        elif delivered:
            print(f"delivered: {args.key} (echo {len(echo)} bytes)")
        else:
            print(f"buffered: {args.key} (workflow has no active wait point)")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_drain(args: argparse.Namespace) -> int:
    """排空或恢复本节点；写操作要求显式 ``--yes``。"""
    kind = "actant.drain"
    draining = not bool(getattr(args, "resume", False))
    action_name = "drain" if draining else "resume"
    if not getattr(args, "yes", False):
        return _emit_error(
            args,
            kind,
            "confirmation_required",
            f"{action_name} requires --yes",
            hint=f"re-run with --yes to confirm {action_name}",
            exit_code=EXIT_CONFIRM_REQUIRED,
        )

    def action(client: Any) -> int:
        node = client.set_draining(draining)
        state = node.get("draining")
        if not isinstance(state, bool):
            state = draining
        data = {"node_id": node.get("node_id"), "draining": state}
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(f"node {data['node_id'] or '?'}: draining={state}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _definition_payload(ref: Any) -> dict[str, Any]:
    """定义引用的稳定 JSON 形状。"""
    return {
        "name": getattr(ref, "name", None),
        "version": getattr(ref, "version", None),
        "hash": getattr(ref, "hash", None),
    }


def _resolve_definition(refs: Any, spec: str) -> Any:
    """按 ``<name>`` 或 ``<name>@<version>`` 解析宿主已登记定义。

    同名多版本且未指定版本时拒绝，避免脚本静默提交到非预期定义。
    """
    try:
        name, version = _contracts().parse_definition_spec(spec)
    except ValueError as e:
        raise _CliError(
            "invalid_definition",
            str(e),
            hint="use <name> or <name>@<version>",
            exit_code=EXIT_USAGE,
        ) from e
    candidates = [
        ref
        for ref in refs
        if getattr(ref, "name", None) == name
        and (version is None or getattr(ref, "version", None) == version)
    ]
    if not candidates:
        raise _CliError(
            "definition_not_found",
            f"definition {spec!r} is not registered by the host",
            hint="run `actant submit <name>@<version>` after the host registers it",
            exit_code=EXIT_NOT_FOUND,
        )
    if len(candidates) > 1:
        versions = sorted(
            str(getattr(ref, "version", "?")) for ref in candidates
        )
        raise _CliError(
            "definition_ambiguous",
            f"definition {name!r} has multiple versions: {', '.join(versions)}",
            hint="specify <name>@<version>",
            exit_code=EXIT_USAGE,
        )
    return candidates[0]


def _submit_arguments(args: argparse.Namespace) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """解析 ``--args`` / ``--args-file``：数组=位置参、对象=关键字参、标量=单参。"""
    arguments_file = getattr(args, "arguments_file", None)
    raw_arguments = getattr(args, "arguments", None)
    if arguments_file:
        if str(arguments_file) == "-":
            text = sys.stdin.read()
        else:
            try:
                text = Path(str(arguments_file)).read_text(encoding="utf-8")
            except OSError as e:
                raise _CliError(
                    "arguments_unreadable",
                    f"failed to read arguments file {arguments_file!r}: {e}",
                    exit_code=EXIT_ERROR,
                ) from e
    elif raw_arguments is not None:
        text = str(raw_arguments)
    else:
        return (), {}
    if not text.strip():
        return (), {}
    try:
        return cast(
            "tuple[tuple[Any, ...], dict[str, Any]]",
            _contracts().parse_submit_args(text),
        )
    except ValueError as e:
        raise _CliError(
            "invalid_arguments",
            f"arguments are not valid JSON: {e}",
            exit_code=EXIT_USAGE,
        ) from e


def cmd_submit(args: argparse.Namespace) -> int:
    """按宿主已登记定义提交工作流。"""
    kind = "actant.submit"

    def action(client: Any) -> int:
        ref = _resolve_definition(client.definitions(), args.definition)
        positional, keywords = _submit_arguments(args)
        timeout_ms = getattr(args, "timeout_ms", None)
        if timeout_ms is not None and timeout_ms <= 0:
            raise _CliError(
                "invalid_timeout",
                "--timeout-ms must be >= 1",
                exit_code=EXIT_USAGE,
            )
        failure_strategy = getattr(args, "failure_strategy", None)
        if timeout_ms is not None and "timeout_ms" in keywords:
            raise _CliError(
                "invalid_arguments",
                "keyword argument 'timeout_ms' conflicts with --timeout-ms",
                exit_code=EXIT_USAGE,
            )
        if failure_strategy is not None and "failure_strategy" in keywords:
            raise _CliError(
                "invalid_arguments",
                "keyword argument 'failure_strategy' conflicts with --failure-strategy",
                exit_code=EXIT_USAGE,
            )
        submit_kwargs = dict(keywords)
        if timeout_ms is not None:
            submit_kwargs["timeout_ms"] = timeout_ms
        if failure_strategy is not None:
            submit_kwargs["failure_strategy"] = failure_strategy
        workflow_id = client.submit(ref, *positional, **submit_kwargs)
        data = {
            "workflow_id": workflow_id,
            "definition": _definition_payload(ref),
            "positional_args": len(positional),
            "keyword_args": sorted(keywords),
        }
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(
                f"submitted: {workflow_id} "
                f"({data['definition']['name']}@{data['definition']['version']})"
            )
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_resubmit(args: argparse.Namespace) -> int:
    """按原 invocation 克隆并重跑工作流。"""
    kind = "actant.resubmit"

    def action(client: Any) -> int:
        from act_ext_service.definitions import (  # type: ignore[import-not-found]
            DefinitionNotFoundError,
        )

        workflow_id = args.workflow_id
        try:
            new_workflow_id, ref = client.resubmit_with_definition(workflow_id)
        except NotFoundError as e:
            raise _CliError(
                "invocation_not_found",
                str(e),
                exit_code=EXIT_NOT_FOUND,
            ) from e
        except DefinitionNotFoundError as e:
            raise _CliError(
                "definition_not_found",
                str(e),
                exit_code=EXIT_NOT_FOUND,
            ) from e
        except SerializationError as e:
            raise _CliError(
                "invocation_decode_failed",
                str(e),
                exit_code=EXIT_ERROR,
            ) from e
        data = {
            "workflow_id": new_workflow_id,
            "resubmitted_from": workflow_id,
            "definition": _definition_payload(ref),
        }
        if _json_mode(args):
            _emit_json(kind, data)
        else:
            print(f"resubmitted: {workflow_id} -> {new_workflow_id}")
        return EXIT_OK

    return _run_service_command(args, kind, action)


def _parse_duration_ns(raw: str) -> int:
    """解析 ``30s`` / ``15m`` / ``2h`` 为纳秒。"""
    text = str(raw).strip().lower()
    units = DURATION_UNIT_SECONDS
    if not text or text[-1] not in units:
        raise _CliError(
            "invalid_duration",
            f"invalid duration {raw!r}: expected <number><s|m|h>",
            exit_code=EXIT_USAGE,
        )
    try:
        value = float(text[:-1])
    except ValueError as e:
        raise _CliError(
            "invalid_duration",
            f"invalid duration {raw!r}: expected a number",
            exit_code=EXIT_USAGE,
        ) from e
    if value <= 0:
        raise _CliError(
            "invalid_duration", "--since must be > 0", exit_code=EXIT_USAGE
        )
    return int(value * units[text[-1]] * NS_PER_SECOND)


def _filter_bundle_since(bundle: dict[str, Any], since: str) -> None:
    """按 ``--since`` 裁剪每个工作流的 journal 尾部。"""
    cutoff_ns = time.time_ns() - _parse_duration_ns(since)
    workflows = bundle.get("workflows")
    if not isinstance(workflows, list):
        return
    for workflow in workflows:
        if not isinstance(workflow, dict):
            continue
        tail = workflow.get("journal_tail")
        if not isinstance(tail, list):
            continue
        kept = []
        for event in tail:
            if not isinstance(event, Mapping):
                kept.append(event)
                continue
            timestamp_ns = event.get("timestamp_ns")
            if timestamp_ns is None or (
                isinstance(timestamp_ns, int) and timestamp_ns >= cutoff_ns
            ):
                kept.append(event)
        workflow["journal_tail"] = kept


def cmd_bundle(args: argparse.Namespace) -> int:
    """生成有界诊断包（JSON），写入文件或 stdout。"""
    kind = "actant.bundle"

    def action(client: Any) -> int:
        # bundle 是 act-service 的端点：默认值与上限的权威源在协议层。
        # 扩展已安装时覆盖模块级回退值；未安装（CLI 单测注入 fake client）
        # 时保持回退值，校验语义不变。
        try:
            from act_ext_service.protocol import (
                BUNDLE_DEFAULT_EVENTS as _DEFAULT_EVENTS,
            )
            from act_ext_service.protocol import (
                BUNDLE_DEFAULT_WORKFLOWS as _DEFAULT_WORKFLOWS,
            )
            from act_ext_service.protocol import (
                BUNDLE_MAX_EVENTS as _MAX_EVENTS,
            )
            from act_ext_service.protocol import (
                BUNDLE_MAX_WORKFLOWS as _MAX_WORKFLOWS,
            )
        except ImportError:
            _DEFAULT_WORKFLOWS = BUNDLE_DEFAULT_WORKFLOWS
            _MAX_WORKFLOWS = BUNDLE_MAX_WORKFLOWS
            _DEFAULT_EVENTS = BUNDLE_DEFAULT_EVENTS
            _MAX_EVENTS = BUNDLE_MAX_EVENTS

        workflows = int(getattr(args, "limit", None) or _DEFAULT_WORKFLOWS)
        events = int(getattr(args, "events", None) or _DEFAULT_EVENTS)
        if workflows <= 0 or workflows > _MAX_WORKFLOWS:
            raise _CliError(
                "invalid_limit",
                f"--limit must be between 1 and {_MAX_WORKFLOWS}",
                exit_code=EXIT_USAGE,
            )
        if events < 0 or events > _MAX_EVENTS:
            raise _CliError(
                "invalid_events",
                f"--events must be between 0 and {_MAX_EVENTS}",
                exit_code=EXIT_USAGE,
            )
        output = str(args.output)
        if output == "-" and _json_mode(args):
            raise _CliError(
                "invalid_output",
                "--output - writes the bundle itself; do not combine with --json",
                exit_code=EXIT_USAGE,
            )
        since = getattr(args, "since", None)
        if since:
            _parse_duration_ns(str(since))
        bundle = client.bundle(workflows=workflows, events=events)
        if since:
            _filter_bundle_since(bundle, str(since))
        text = json.dumps(_json_safe(bundle), ensure_ascii=False, indent=2) + "\n"
        encoded = text.encode("utf-8")
        if output == "-":
            sys.stdout.write(text)
            return EXIT_OK
        try:
            with open(output, "wb") as f:
                f.write(encoded)
        except OSError as e:
            raise _CliError(
                "bundle_write_failed", f"failed to write {output!r}: {e}"
            ) from e
        summary = {
            "path": output,
            "bytes": len(encoded),
            "sha256": hashlib.sha256(encoded).hexdigest(),
            "workflows": len(bundle.get("workflows") or []),
            "events_per_workflow": events,
        }
        if _json_mode(args):
            _emit_json(kind, summary)
        else:
            print(output)
        return EXIT_OK

    return _run_service_command(args, kind, action)


def cmd_tui(args: argparse.Namespace) -> int:
    """打开 act-tui 终端控制台（含确认式写操作，不参与 JSON 契约）。"""
    try:
        from act_ext_tui.__main__ import main as tui_main  # type: ignore[import-not-found]
    except ImportError:
        return _emit_error(
            args,
            "actant.tui",
            "tui_unavailable",
            "act-tui is not installed",
            hint="install it with `pip install -e extensions/act-tui`",
            exit_code=EXIT_ERROR,
        )
    try:
        url = _resolve_service_url(args)
        auth_key = _resolve_auth_key(args)
    except _CliError as e:
        return _emit_error(
            args, "actant.tui", e.code, e.message, hint=e.hint, exit_code=e.exit_code
        )
    if auth_key:
        # TUI 本身支持 --auth-key，但密钥不进 argv：经环境变量传递。
        os.environ[ENV_SERVICE_AUTH_KEY] = auth_key
    argv = ["--url", url]
    refresh_s = float(getattr(args, "refresh_s", TUI_DEFAULT_REFRESH_S))
    if refresh_s != TUI_DEFAULT_REFRESH_S:
        argv.extend(["--refresh-s", str(refresh_s)])
    if getattr(args, "archived", False):
        argv.append("--archived")
    return int(tui_main(argv))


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


def _add_limit_arg(
    p: Any, default: int = DEFAULT_LIST_LIMIT, help_text: str | None = None
) -> None:
    """有界输出：所有列表类读取命令共用。"""
    p.add_argument(
        "--limit",
        type=int,
        default=default,
        help=help_text or f"最多返回的行数 / 事件数（默认 {default}）",
    )


def _add_service_args(
    p: Any, *, timeout_default: float = DEFAULT_SERVICE_TIMEOUT_S
) -> None:
    """act-service 连接参数：所有在线诊断命令共用。"""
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

    p_health = sub.add_parser(
        "health",
        help="查询服务节点健康快照（ready / worker / store / lifecycle）",
    )
    _add_service_args(p_health)
    _add_output_args(p_health)
    p_health.set_defaults(func=cmd_health)

    p_inspect = sub.add_parser(
        "inspect",
        help="检查节点 / 工作流 / 任务 / 定义 / 返回值（需要 act-service）",
    )
    inspect_sub = p_inspect.add_subparsers(dest="inspect_command", metavar="<noun>")
    p_inspect_node = inspect_sub.add_parser(
        "node", help="本节点与在线 peer 的视图"
    )
    _add_service_args(p_inspect_node)
    _add_output_args(p_inspect_node)
    p_inspect_node.set_defaults(func=cmd_inspect_node)

    p_inspect_workflows = inspect_sub.add_parser(
        "workflows", help="列出工作流与状态摘要（单请求、有界输出）"
    )
    p_inspect_workflows.add_argument(
        "--archived",
        action="store_true",
        help="包含已归档 / 已淘汰工作流",
    )
    _add_limit_arg(
        p_inspect_workflows,
        help_text=f"最多返回的工作流数（默认 {DEFAULT_LIST_LIMIT}）",
    )
    _add_service_args(p_inspect_workflows)
    _add_output_args(p_inspect_workflows, ndjson=True)
    p_inspect_workflows.set_defaults(func=cmd_list)

    p_inspect_result = inspect_sub.add_parser(
        "result", help="读取工作流持久化返回值（--json 中 bytes 以 $bytes 表示）"
    )
    p_inspect_result.add_argument("workflow_id", help="工作流 ID")
    _add_service_args(p_inspect_result)
    _add_output_args(p_inspect_result)
    p_inspect_result.set_defaults(func=cmd_result)

    p_inspect_definitions = inspect_sub.add_parser(
        "definitions", help="列出宿主已登记的 flow 定义（name / version / hash）"
    )
    _add_limit_arg(
        p_inspect_definitions,
        help_text=f"最多返回的定义数（默认 {DEFAULT_LIST_LIMIT}）",
    )
    _add_service_args(p_inspect_definitions)
    _add_output_args(p_inspect_definitions, ndjson=True)
    p_inspect_definitions.set_defaults(func=cmd_definitions)

    p_inspect_wait_points = inspect_sub.add_parser(
        "wait-points", help="从工作流 journal 提取等待点与活跃状态"
    )
    p_inspect_wait_points.add_argument("workflow_id", help="工作流 ID")
    p_inspect_wait_points.add_argument(
        "--active-only",
        action="store_true",
        help="只输出仍在等待信号的 key",
    )
    _add_service_args(p_inspect_wait_points)
    _add_output_args(p_inspect_wait_points, ndjson=True)
    p_inspect_wait_points.set_defaults(func=cmd_wait_points)

    p_inspect_workflow = inspect_sub.add_parser(
        "workflow", help="工作流状态与有界任务列表（不输出结果字节）"
    )
    p_inspect_workflow.add_argument("workflow_id", help="工作流 ID")
    _add_limit_arg(p_inspect_workflow)
    _add_service_args(p_inspect_workflow)
    _add_output_args(p_inspect_workflow)
    p_inspect_workflow.set_defaults(func=cmd_inspect_workflow)

    p_inspect_task = inspect_sub.add_parser(
        "task", help="按 task_id 查询任务；可用 --workflow 限定扫描范围"
    )
    p_inspect_task.add_argument("task_id", help="任务 ID")
    p_inspect_task.add_argument(
        "--workflow",
        default=None,
        help="工作流 ID（省略时扫描最近 --limit 个工作流）",
    )
    _add_limit_arg(
        p_inspect_task,
        help_text=(
            "省略 --workflow 时最多扫描的工作流数"
            f"（默认 {DEFAULT_LIST_LIMIT}）"
        ),
    )
    _add_service_args(p_inspect_task)
    _add_output_args(p_inspect_task)
    p_inspect_task.set_defaults(func=cmd_inspect_task)

    p_journal = sub.add_parser(
        "journal",
        help="读取工作流 journal / history；支持增量与有界 follow",
    )
    p_journal.add_argument("workflow_id", help="工作流 ID")
    p_journal.add_argument(
        "--raw",
        action="store_true",
        help="读取底层事件历史（get_workflow_history）而不是稳定 journal",
    )
    p_journal.add_argument(
        "--after",
        default=None,
        help="增量游标 <seq>:<timestamp_ns>:<logical>",
    )
    p_journal.add_argument(
        "--follow",
        action="store_true",
        help="轮询增量直到 --follow-timeout 或达到 --limit",
    )
    p_journal.add_argument(
        "--follow-timeout",
        type=float,
        default=DEFAULT_FOLLOW_TIMEOUT_S,
        help=f"--follow 的最长秒数（默认 {DEFAULT_FOLLOW_TIMEOUT_S:g}）",
    )
    _add_limit_arg(p_journal)
    _add_service_args(p_journal)
    _add_output_args(p_journal, ndjson=True)
    p_journal.set_defaults(func=cmd_journal)

    p_pending = sub.add_parser(
        "pending",
        help="列出工作流中尚未开始的节点与阻塞原因",
    )
    p_pending.add_argument("workflow_id", help="工作流 ID")
    _add_limit_arg(p_pending)
    _add_service_args(p_pending)
    _add_output_args(p_pending, ndjson=True)
    p_pending.set_defaults(func=cmd_pending)

    p_deferred = sub.add_parser(
        "deferred",
        help="列出本节点处于放置 / 配额延后的任务",
    )
    _add_limit_arg(p_deferred)
    _add_service_args(p_deferred)
    _add_output_args(p_deferred, ndjson=True)
    p_deferred.set_defaults(func=cmd_deferred)

    p_why = sub.add_parser(
        "why",
        help="查询单任务的放置 / 配额延后原因",
    )
    p_why.add_argument("task_id", help="任务 ID")
    _add_service_args(p_why)
    _add_output_args(p_why)
    p_why.set_defaults(func=cmd_why)

    p_cancel = sub.add_parser(
        "cancel",
        help="取消工作流（破坏性写操作，需 --yes）",
    )
    p_cancel.add_argument("workflow_id", help="工作流 ID")
    p_cancel.add_argument("--yes", action="store_true", help="确认取消")
    _add_service_args(p_cancel)
    _add_output_args(p_cancel)
    p_cancel.set_defaults(func=cmd_cancel)

    p_signal = sub.add_parser(
        "signal",
        help="向工作流等待点递交信号",
    )
    p_signal.add_argument("workflow_id", help="工作流 ID")
    p_signal.add_argument("key", help="等待点 key")
    signal_payload = p_signal.add_mutually_exclusive_group()
    signal_payload.add_argument(
        "--payload",
        default=None,
        help="信号 payload：明文或 base64:… 前缀（默认空）",
    )
    signal_payload.add_argument(
        "--payload-file",
        default=None,
        help="从文件读取二进制 payload",
    )
    _add_service_args(p_signal)
    _add_output_args(p_signal)
    p_signal.set_defaults(func=cmd_signal)

    p_drain = sub.add_parser(
        "drain",
        help="排空或恢复本节点（写操作，需 --yes）",
    )
    p_drain.add_argument(
        "--resume",
        action="store_true",
        help="恢复本节点（默认排空）",
    )
    p_drain.add_argument("--yes", action="store_true", help="确认执行")
    _add_service_args(p_drain)
    _add_output_args(p_drain)
    p_drain.set_defaults(func=cmd_drain)

    p_submit = sub.add_parser(
        "submit",
        help="按宿主已登记定义提交工作流",
    )
    p_submit.add_argument(
        "definition",
        help="定义引用 <name> 或 <name>@<version>",
    )
    submit_args = p_submit.add_mutually_exclusive_group()
    submit_args.add_argument(
        "--args",
        dest="arguments",
        default=None,
        help='JSON 参数：数组=位置参、对象=关键字参、标量=单参（如 \'[1,"x"]\'）',
    )
    submit_args.add_argument(
        "--args-file",
        dest="arguments_file",
        default=None,
        help="从 JSON 文件读取参数（- 读 stdin）",
    )
    p_submit.add_argument(
        "--timeout-ms",
        type=int,
        default=None,
        help="本次工作流超时毫秒（省略用定义 / 引擎默认）",
    )
    p_submit.add_argument(
        "--failure-strategy",
        default=None,
        help="失败策略（省略用定义 / 引擎默认）",
    )
    _add_service_args(p_submit)
    _add_output_args(p_submit)
    p_submit.set_defaults(func=cmd_submit)

    p_resubmit = sub.add_parser(
        "resubmit",
        help="按原 invocation 克隆并重跑工作流",
    )
    p_resubmit.add_argument("workflow_id", help="工作流 ID")
    _add_service_args(p_resubmit)
    _add_output_args(p_resubmit)
    p_resubmit.set_defaults(func=cmd_resubmit)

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

    p_bundle = sub.add_parser(
        "bundle",
        help="生成有界诊断包（health / metrics / store / workflows / journal）",
    )
    p_bundle.add_argument(
        "--output",
        required=True,
        help="输出文件路径，或 - 写 stdout（- 与 --json 互斥）",
    )
    p_bundle.add_argument(
        "--limit",
        type=int,
        default=BUNDLE_DEFAULT_WORKFLOWS,
        help=f"包含的工作流数（默认 {BUNDLE_DEFAULT_WORKFLOWS}）",
    )
    p_bundle.add_argument(
        "--events",
        type=int,
        default=BUNDLE_DEFAULT_EVENTS,
        help=f"每个工作流保留的 journal 事件数（默认 {BUNDLE_DEFAULT_EVENTS}）",
    )
    p_bundle.add_argument(
        "--since",
        default=None,
        help="只保留最近窗口的 journal 事件，如 15m / 2h",
    )
    _add_service_args(p_bundle)
    _add_output_args(p_bundle)
    p_bundle.set_defaults(func=cmd_bundle)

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

    p_tui = sub.add_parser(
        "tui",
        help="打开终端控制台（需要 act-tui 扩展；写操作需确认）",
    )
    p_tui.add_argument(
        "--service-url",
        default=None,
        help="服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）",
    )
    p_tui.add_argument(
        "--auth-key-file",
        default=None,
        help="HMAC 鉴权密钥文件（默认读 ACT_SERVICE_AUTH_KEY_FILE）",
    )
    p_tui.add_argument(
        "--refresh-s",
        type=float,
        default=TUI_DEFAULT_REFRESH_S,
        help=f"列表刷新间隔秒（默认 {TUI_DEFAULT_REFRESH_S:g}）",
    )
    p_tui.add_argument(
        "--archived",
        action="store_true",
        help="启动即包含已归档 / 已淘汰工作流",
    )
    p_tui.set_defaults(func=cmd_tui)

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
