"""服务客户端连接与错误映射。

核心 ``actant`` 只保留离线命令；在线命令与 ``actant doctor`` 的可选服务探针
共用这里的连接逻辑。核心包在函数体内延迟导入本模块，不形成导入期依赖。
"""

from __future__ import annotations

import argparse

from act_ext_service.auth import AuthError
from act_ext_service.protocol import ServiceClient
from actant.cli_common import (
    DEFAULT_SERVICE_TIMEOUT_S,
    EXIT_ERROR,
    EXIT_NOT_FOUND,
    EXIT_TIMEOUT,
    EXIT_UNREACHABLE,
    resolve_auth_key,
    resolve_service_url,
)
from actant.exceptions import ActantTimeoutError, NetworkError, NotFoundError

__all__ = ["open_service_client", "service_failure"]


def open_service_client(args: argparse.Namespace) -> ServiceClient:
    """按命令行参数构造服务客户端。"""
    return ServiceClient(
        resolve_service_url(args),
        timeout_s=float(getattr(args, "timeout", DEFAULT_SERVICE_TIMEOUT_S)),
        auth_key=resolve_auth_key(args),
    )


def service_failure(exc: Exception) -> tuple[str, int]:
    """把协议客户端异常映射为稳定错误码与退出码。"""
    kind = str(getattr(exc, "kind", ""))
    if isinstance(exc, NotFoundError) or kind == "not_found":
        return "not_found", EXIT_NOT_FOUND
    if isinstance(exc, AuthError):
        return "service_unauthorized", EXIT_ERROR
    if isinstance(exc, (ActantTimeoutError, TimeoutError)):
        return "timeout", EXIT_TIMEOUT
    if isinstance(exc, NetworkError) or kind == "network":
        return "service_unreachable", EXIT_UNREACHABLE
    return "service_error", EXIT_ERROR
