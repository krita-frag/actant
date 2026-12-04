"""流程定义的跨进程寻址与校验。

提交方只需持有 ``DefinitionRef = name + version + hash``，无需在本进程导入
flow 代码；宿主进程用 :class:`DefinitionResolver` 把引用解析回
:class:`~actant.workflow.FlowDefinition`，并在版本或内容不一致时返回
稳定错误码（``kind``），由服务协议原样透传给客户端。

指纹口径：函数字节码 + 嵌套代码 + 常量 + 装饰时声明的执行参数 + 默认参数 +
``where_expr`` + 闭包 cell 的实际值。``co_filename`` 与 ``co_firstlineno`` 在
计算前归一化，故同一份代码部署在不同路径/不同行偏移下指纹一致；被 flow 体
引用的**模块级全局**不在指纹内——那是 Python 导入图的事实，不是定义本身的一部分。
不可 JSON 化或超过大小上限的值只记录类型名/可调用标识（值变化不保证被检测），
避免把内存地址或哈希随机化顺序带进指纹。
"""

from __future__ import annotations

import hashlib
import json
import marshal
import sys
import types
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from actant.exceptions import ActantError
from actant.workflow import (
    FLOW_REGISTRY,
    DefinitionProvider,
    FlowDefinition,
)

__all__ = [
    "DefinitionError",
    "DefinitionHashMismatchError",
    "DefinitionNotFoundError",
    "DefinitionRef",
    "DefinitionResolver",
    "DefinitionVersionMismatchError",
    "definition_hash",
]


class DefinitionError(ActantError):
    """定义解析失败。

    ``kind`` 是跨进程稳定的错误码，服务协议以它为客户端分支依据；不要依赖
    异常消息文本。
    """

    kind = "definition"

    def __init__(self, message: str) -> None:
        super().__init__(message, kind=type(self).kind)


class DefinitionNotFoundError(DefinitionError):
    """当前进程未登记该 flow 定义。"""

    kind = "definition_not_found"


class DefinitionVersionMismatchError(DefinitionError):
    """提交方声明的版本与宿主登记定义的版本不一致。"""

    kind = "definition_version_mismatch"


class DefinitionHashMismatchError(DefinitionError):
    """版本一致但函数内容指纹不一致（定义漂移）。"""

    kind = "definition_hash_mismatch"


@dataclass(frozen=True)
class DefinitionRef:
    """流程定义的跨进程引用。

    Attributes:
        name: ``@flow(name=...)`` 登记的名字。
        version: 提交方认知的定义版本（非负整数）。
        hash: :func:`definition_hash` 的结果，用于检测同版本下的代码漂移。
    """

    name: str
    version: int
    hash: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError("DefinitionRef.name must be a non-empty string")
        if not isinstance(self.version, int) or isinstance(self.version, bool):
            raise ValueError("DefinitionRef.version must be an integer")
        if self.version < 0:
            raise ValueError("DefinitionRef.version must be >= 0")
        if not isinstance(self.hash, str) or not self.hash:
            raise ValueError("DefinitionRef.hash must be a non-empty string")

    @classmethod
    def from_definition(cls, definition: FlowDefinition) -> DefinitionRef:
        """用进程内登记的定义构造引用。"""
        return cls(
            name=definition.name,
            version=definition.version,
            hash=definition_hash(definition),
        )

    def to_dict(self) -> dict[str, object]:
        """转为协议可传输的 JSON 对象。"""
        return {"name": self.name, "version": self.version, "hash": self.hash}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DefinitionRef:
        """从协议对象构造引用；字段缺失或类型错误抛 ``ValueError``。"""
        try:
            name = data["name"]
            version = data["version"]
            digest = data["hash"]
        except KeyError as exc:
            raise ValueError(f"definition reference missed field {exc.args[0]!r}") from exc
        return cls(name=name, version=version, hash=digest)


#: 闭包 cell 值的编码上限（`sys.getsizeof` 浅层估算）。超过上限只记录类型，
#: 避免在每次 reference/resolve 时序列化 MB 级闭包数据。
_CLOSURE_VALUE_MAX_BYTES = 64 * 1024


def _json_default(item: Any) -> str:
    """不可 JSON 化值的稳定占位：bytes 取内容哈希，可调用取 module.qualname。

    不使用 ``repr``：内存地址与哈希随机化顺序会让同一份代码在不同进程算出
    不同指纹。无法识别内容的值只保留类型，内容变化不保证被检测。
    """
    if isinstance(item, (bytes, bytearray, memoryview)):
        return "bytes:" + hashlib.sha256(bytes(item)).hexdigest()
    module = getattr(item, "__module__", None)
    qualname = getattr(item, "__qualname__", None)
    if isinstance(module, str) and isinstance(qualname, str):
        return f"<{module}.{qualname}>"
    return f"<{type(item).__module__}.{type(item).__qualname__}>"


def _canonical_json(value: Any) -> str:
    """把定义参数编码成稳定字符串；不可 JSON 化的值走 `_json_default`。"""
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            default=_json_default,
        )
    except (TypeError, ValueError):
        return f"<{type(value).__module__}.{type(value).__qualname__}>"


def _closure_digest(func: Any) -> str:
    """闭包 cell 值的稳定摘要。

    cell 顺序由 `co_freevars` 固定，按 `__closure__` 顺序编码即可复现。
    空 cell（已释放）与超限值都走稳定占位。
    """
    cells = getattr(func, "__closure__", None) or ()
    encoded: list[str] = []
    for cell in cells:
        try:
            value = cell.cell_contents
        except ValueError:
            encoded.append("<empty>")
            continue
        try:
            too_large = sys.getsizeof(value) > _CLOSURE_VALUE_MAX_BYTES
        except TypeError:
            too_large = False
        if too_large:
            encoded.append(
                f"<large {type(value).__module__}.{type(value).__qualname__}>"
            )
        else:
            encoded.append(_canonical_json(value))
    return _canonical_json(encoded)


def definition_hash(definition: FlowDefinition) -> str:
    """计算定义内容指纹（SHA-256 十六进制）。

    同一份代码在不同部署路径、不同行偏移下指纹一致；修改函数体、常量、
    嵌套函数、装饰参数、默认参数或 ``where_expr`` 都会改变指纹。
    Python 主/次版本升级可能改变字节码，因此跨版本升级应同步提升
    ``version``。
    """
    func = definition.func
    digest = hashlib.sha256()
    parts = (
        definition.name,
        str(definition.version),
        str(definition.timeout_ms),
        definition.failure_strategy or "",
        "async" if definition.is_async else "sync",
        "where_expr:" + _canonical_json(definition.where_expr),
        "defaults:" + _canonical_json(getattr(func, "__defaults__", None)),
        "kwdefaults:" + _canonical_json(getattr(func, "__kwdefaults__", None)),
        "closure:" + _closure_digest(func),
    )
    for part in parts:
        digest.update(part.encode("utf-8"))
        digest.update(b"\x00")
    digest.update(marshal.dumps(_normalized_code(func.__code__)))
    return digest.hexdigest()


def _normalized_code(code: types.CodeType) -> types.CodeType:
    """抹去部署位置差异，只保留与行为相关的代码结构。"""
    consts = tuple(
        _normalized_code(const) if isinstance(const, types.CodeType) else const
        for const in code.co_consts
    )
    return code.replace(co_filename="", co_firstlineno=1, co_consts=consts)


class DefinitionResolver:
    """把 :class:`DefinitionRef` 解析为宿主进程内的定义。

    ``provider`` 默认是进程级 ``FLOW_REGISTRY``；多租户宿主传入
    ``Runtime.definition_provider``，使 service 校验与 host 重放共用同一作用域。
    """

    def __init__(self, provider: DefinitionProvider | None = None) -> None:
        self._provider: DefinitionProvider = (
            FLOW_REGISTRY if provider is None else provider
        )

    @property
    def provider(self) -> DefinitionProvider:
        """解析所用的定义查询面；``ServiceServer`` 提交时原样传给 Runtime。"""
        return self._provider

    def reference(self, name: str) -> DefinitionRef:
        """返回宿主侧对某 flow 的当前引用。"""
        definition = self._provider.get(name)
        if definition is None:
            raise DefinitionNotFoundError(
                f"flow definition {name!r} is not registered in this process; "
                f"known flows: {self._provider.names()}"
            )
        return DefinitionRef.from_definition(definition)

    def references(self) -> list[DefinitionRef]:
        """返回宿主侧全部已登记定义的引用（``name`` 升序）。"""
        return [self.reference(name) for name in self._provider.names()]

    def resolve(self, ref: DefinitionRef) -> FlowDefinition:
        """校验版本与内容指纹，返回宿主登记的定义。

        Raises:
            DefinitionNotFoundError: 宿主未登记该名字。
            DefinitionVersionMismatchError: 版本不一致。
            DefinitionHashMismatchError: 版本一致但内容指纹不一致。
        """
        definition = self._provider.get(ref.name)
        if definition is None:
            raise DefinitionNotFoundError(
                f"flow definition {ref.name!r} is not registered in this process; "
                f"known flows: {self._provider.names()}"
            )
        if definition.version != ref.version:
            raise DefinitionVersionMismatchError(
                f"flow definition {ref.name!r} version mismatch: client declared "
                f"{ref.version}, host has {definition.version}"
            )
        actual = definition_hash(definition)
        if actual != ref.hash:
            raise DefinitionHashMismatchError(
                f"flow definition {ref.name!r} content hash mismatch at version "
                f"{ref.version}: client declared {ref.hash}, host has {actual}"
            )
        return definition
