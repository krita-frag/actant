"""``actant`` 与 ``actant-service`` 共用的 CLI 契约。

这里只放两个命令行入口共享的**无状态**工具：结构化输出信封、稳定退出码、
密钥与服务地址解析、公共 argparse 参数。命令实现分别留在 :mod:`actant.cli`
（离线命令）与 :mod:`act_ext_service.cli`（在线命令）。

本模块是核心包面向 CLI 扩展的公开入口；扩展不应导入 ``actant.cli`` 或
``actant._internal``。
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
from collections.abc import Mapping
from typing import Any

__all__ = [
    "CLI_SCHEMA_VERSION",
    "DEFAULT_SERVICE_TIMEOUT_S",
    "ENV_SERVICE_AUTH_KEY",
    "ENV_SERVICE_AUTH_KEY_FILE",
    "ENV_SERVICE_URL",
    "EXIT_CONFIRM_REQUIRED",
    "EXIT_ERROR",
    "EXIT_NOT_FOUND",
    "EXIT_OK",
    "EXIT_TIMEOUT",
    "EXIT_UNREACHABLE",
    "EXIT_USAGE",
    "CliError",
    "add_output_args",
    "add_service_args",
    "emit_error",
    "emit_json",
    "json_mode",
    "json_safe",
    "read_secret_file",
    "resolve_auth_key",
    "resolve_service_url",
]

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

#: 单次服务请求的默认超时秒数。
DEFAULT_SERVICE_TIMEOUT_S = 30.0

#: 服务连接相关的环境变量名；核心与扩展共用同一组声明。
ENV_SERVICE_URL = "ACTANT_SERVICE_URL"
ENV_SERVICE_AUTH_KEY_FILE = "ACT_SERVICE_AUTH_KEY_FILE"
ENV_SERVICE_AUTH_KEY = "ACT_SERVICE_AUTH_KEY"


def json_mode(args: argparse.Namespace) -> bool:
    """命令是否请求结构化输出（读取命令共用 ``--json``）。"""
    return bool(getattr(args, "json", False))


def json_safe(value: Any) -> Any:
    """把服务客户端返回的 Python 对象转为可 JSON 序列化的稳定结构。

    ``bytes`` 统一编码为 ``{"$bytes": "<base64>"}``（与服务协议一致），
    其他不可序列化对象退化为 ``str``，避免诊断命令因单个字段失败。
    """
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$bytes": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, Mapping):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    return str(value)


def emit_json(kind: str, data: Any) -> None:
    """输出稳定的单对象 JSON；仅数据写 stdout。"""
    payload = {
        "schema_version": CLI_SCHEMA_VERSION,
        "kind": kind,
        "ok": True,
        "data": json_safe(data),
    }
    print(json.dumps(payload, ensure_ascii=False))


def emit_error(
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
    if json_mode(args):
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


class CliError(Exception):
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


def read_secret_file(path: str) -> str:
    """读取密钥文件并去掉首尾空白；失败转 ``ValueError`` 由命令层报告。"""
    try:
        with open(path, encoding="utf-8") as f:
            return f.read().strip()
    except OSError as e:
        raise ValueError(f"failed to read secret file {path!r}: {e}") from e


def resolve_service_url(args: argparse.Namespace) -> str:
    """解析服务基地址：``--service-url`` > ``ACTANT_SERVICE_URL``。"""
    url = getattr(args, "service_url", None) or os.environ.get(ENV_SERVICE_URL, "").strip()
    if not url:
        raise CliError(
            "service_url_missing",
            "service URL is not configured",
            hint="pass --service-url or set ACTANT_SERVICE_URL",
            exit_code=EXIT_USAGE,
        )
    return str(url)


def resolve_auth_key(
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
            return read_secret_file(str(key_file))
        except ValueError as e:
            raise CliError("auth_key_unreadable", str(e), exit_code=EXIT_USAGE) from e
    key = os.environ.get(ENV_SERVICE_AUTH_KEY, "").strip()
    return key or None


def add_output_args(p: Any, *, ndjson: bool = False) -> None:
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


def add_service_args(
    p: Any, *, timeout_default: float = DEFAULT_SERVICE_TIMEOUT_S
) -> None:
    """服务连接参数：doctor 与 actant-service 共用。"""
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
