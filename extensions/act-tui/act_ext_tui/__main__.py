"""命令行入口：``act-tui`` / ``python -m act_ext_tui``。"""

from __future__ import annotations

import argparse
import os
import sys

from act_ext_tui import __version__
from act_ext_tui.app import ActTuiApp

__all__ = ["main"]


def main(argv: list[str] | None = None) -> int:
    """解析参数并运行 TUI；``--url`` 缺省回退 ``ACTANT_SERVICE_URL``。"""
    parser = argparse.ArgumentParser(
        prog="act-tui",
        description="Actant 终端控制台：act-service 协议 v1 的 vim 风格客户端",
    )
    parser.add_argument(
        "--url",
        default=os.environ.get("ACTANT_SERVICE_URL", ""),
        help="服务协议 v1 基地址（默认读 ACTANT_SERVICE_URL）",
    )
    parser.add_argument(
        "--refresh-s",
        type=float,
        default=2.0,
        help="列表自动刷新间隔秒（默认 2.0）",
    )
    parser.add_argument(
        "--archived",
        action="store_true",
        help="启动即包含已归档/已淘汰工作流",
    )
    parser.add_argument(
        "--auth-key",
        default=os.environ.get("ACT_SERVICE_AUTH_KEY", ""),
        help="HMAC 鉴权密钥（默认读 ACT_SERVICE_AUTH_KEY；"
        "生成：python -m act_ext_service.genkey）",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    args = parser.parse_args(argv)

    if not args.url:
        parser.error("--url 未提供且环境变量 ACTANT_SERVICE_URL 为空")
    if args.refresh_s <= 0:
        parser.error("--refresh-s 必须为正数")

    ActTuiApp(
        args.url,
        refresh_s=args.refresh_s,
        include_archived=args.archived,
        auth_key=args.auth_key or None,
    ).run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
