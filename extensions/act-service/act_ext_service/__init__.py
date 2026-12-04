"""L2 服务层：跨进程提交、定义寻址与协议传输。

服务层把现有 Runtime 原语映射为稳定的进程边界，不新增执行语义。它是**可选的
传输扩展**，不属于 ``actant`` 核心包：核心包只提供引擎与进程内 SDK，HTTP/JSON
入口由本扩展按需安装。包含：

- :mod:`act_ext_service.definitions`：``DefinitionRef`` 与定义校验；
- :mod:`act_ext_service.contracts`：CLI / TUI 共用的纯客户端语义；
- :mod:`act_ext_service.protocol`：HTTP/JSON + SSE 协议 v1；
- :mod:`act_ext_service.client`：服务客户端连接与错误映射；
- :mod:`act_ext_service.cli`：``actant-service`` 在线命令行。

pull worker 与读模型尚未实现；它们依赖的租约语义已在核心侧就绪。

.. danger::
   协议 v1 **默认无鉴权**（设置 ``auth_key`` 后启用 HMAC 请求签名），且会
   ``cloudpickle.loads`` 客户端提交的载荷——能连上端口的人即可执行代码。默认
   配置只允许监听 ``127.0.0.1``，或置于已完成身份认证与网络隔离的可信反向代理
   之后；启用签名后该攻击面收敛为持密钥者，但仍不应暴露到公网或未隔离的容器
   网络。
"""

from __future__ import annotations

from act_ext_service.definitions import (
    DefinitionError,
    DefinitionHashMismatchError,
    DefinitionNotFoundError,
    DefinitionRef,
    DefinitionResolver,
    DefinitionVersionMismatchError,
    definition_hash,
)
from act_ext_service.protocol import PROTOCOL_VERSION, ServiceClient, ServiceServer

__all__ = [
    "PROTOCOL_VERSION",
    "DefinitionError",
    "DefinitionHashMismatchError",
    "DefinitionNotFoundError",
    "DefinitionRef",
    "DefinitionResolver",
    "DefinitionVersionMismatchError",
    "ServiceClient",
    "ServiceServer",
    "definition_hash",
]
