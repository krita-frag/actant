"""生成 act-service 鉴权密钥：``python -m act_ext_service.genkey``。"""

from __future__ import annotations

from act_ext_service.auth import generate_auth_key


def main() -> None:
    print(generate_auth_key())


if __name__ == "__main__":
    main()
