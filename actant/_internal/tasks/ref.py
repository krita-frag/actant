"""值引用（Ref）：内容寻址的大值句柄。

任务**结果**超过 ``REF_INLINE_THRESHOLD`` 时经 ``ValueStore`` capability 落
本节点内容寻址 blob store，结果位放 ``Ref``（几十字节），消费侧按需拉取。

blob 内容约定：worker 结果帧字节原样（``[1B 成功标志][cloudpickle(payload_obj)]``，
0 次重序列化），解析时跳过标志位。

## Intrusively-linked 数据流

- 结果侧：父进程 ``_on_task_result`` 发现结果帧超阈值 → store →
  ``Future`` 内部持 ``Ref``；``result()`` 透明解析。
- 参数侧：``_collect_dep_ids`` 对大结果保留 ``Ref`` 不取值；
  提交方 ``_submit`` 把 ``Ref`` 解析为 ``_RefArg``（帧内联字节）传给 worker；
  worker 在 ``_execute_with_retries`` 前解哨兵。其余参数由外层 envelope 直接
  序列化一次，不做额外预处理。
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, cast

from actant._internal.base import REF_INLINE_THRESHOLD
from actant._internal.runtime import _require_runtime, get_current_runtime
from actant._internal.tasks.frame import decode_result_value as _decode_result_value
from actant._internal.tasks.walk import walk_args
from actant.capabilities import VALUE_STORE, ValueStoreReq
from actant.exceptions import InvalidStateError

#: `Ref.result()` 的"尚未缓存"哨兵：区分「已缓存 None」与「未解析」。
_UNSET = object()


class _RefArg:
    """dispatch 参数哨兵：携带已解析的结果帧字节，由 worker 侧解包为真实参数。

    提交方父进程把 ``Ref`` 解析为哨兵后内联进 envelope；worker 在执行前经
    :func:`_resolve_ref_arg` 还原。cloudpickle 对模块级类按引用序列化，
    envelope 中哨兵只占字节载荷本身的大小。
    """

    __slots__ = ("payload",)

    def __init__(self, payload: bytes) -> None:
        self.payload = payload


class _DeferredInput:
    """声明式图的数据依赖占位：``index`` 指向派发帧里的上游结果。

    与 :class:`_RefArg` 的区别是**谁去取字节**：``_RefArg`` 由提交方父进程
    取好再内联；本占位只记下标，字节由内核在派发时从前驱结果里搬进帧前缀
    （``[0x03][n][len,data]...``）。提交时不需要上游已存在——这正是声明式图
    能一次建图、数据后到的原因。

    模块级类：cloudpickle 按引用序列化，envelope 里只占一个下标。
    """

    __slots__ = ("index",)

    def __init__(self, index: int) -> None:
        self.index = index

    def __repr__(self) -> str:  # pragma: no cover - 仅调试
        return f"_DeferredInput({self.index})"


def _resolve_ref_arg(value: Any, inputs: Sequence[bytes] = ()) -> Any:
    """worker 侧解哨兵（递归容器）：``_RefArg`` / ``_DeferredInput`` → 真实值。

    两者载荷同为任务结果帧（``[1B 成功标志][cloudpickle(payload_obj)]``），
    直接跳过标志解码。``inputs`` 来自派发帧前缀，下标越界说明提交侧
    ``DagNode::inputs`` 与载荷占位不一致，显式报错而不是喂一个错值。
    """
    def _resolve(value: Any) -> Any:
        if isinstance(value, _RefArg):
            return _decode_result_value(value.payload)
        if isinstance(value, _DeferredInput):
            try:
                raw = inputs[value.index]
            except IndexError:  # pragma: no cover - 由内核对齐，防御损坏帧
                raise IndexError(
                    f"deferred input {value.index} out of range "
                    f"({len(inputs)} inputs carried by dispatch frame)"
                ) from None
            return _decode_result_value(raw)
        return value

    return walk_args(value, _resolve)


def _value_store(data: bytes, runtime: Any = None) -> bytes:
    """经 ``ValueStore`` capability 落 blob，返回 BlobRef wire 编码字节。

    走 capability 分发而非直连 Rust 桥：用户覆盖 ``ValueStore`` handler
    （如 S3 后端）时内部降级路径同样生效。``runtime`` 缺省时取当前线程
    活跃 Runtime；结果回调线程无 Runtime 上下文，由调用方显式传入。
    """
    rt = runtime if runtime is not None else _require_runtime("ValueStore store")
    return cast(bytes, rt._dispatch_perform(VALUE_STORE, ValueStoreReq(op="store", data=data)))


def _value_fetch(ref_bytes: bytes, runtime: Any = None) -> bytes:
    """经 ``ValueStore`` capability 按 BlobRef wire 编码取回值字节。"""
    rt = runtime if runtime is not None else _require_runtime("ValueStore fetch")
    return cast(bytes, rt._dispatch_perform(VALUE_STORE, ValueStoreReq(op="fetch", ref=ref_bytes)))


def _materialize_refs(
    value: Any,
    fetch: Callable[[bytes], bytes],
) -> Any:
    """把参数树中的 :class:`Ref` 解析为 :class:`_RefArg`（提交方父进程代取）。

    ``fetch`` 返回 blob 原始字节（结果帧约定）。按 list / tuple / dict 递归。
    """
    def _materialize(value: Any) -> Any:
        if isinstance(value, Ref):
            return _RefArg(fetch(value._ref_bytes))
        return value

    return walk_args(value, _materialize)


class Ref:
    """内容寻址值引用句柄（公开 API）。

    持有 ``BlobRef`` wire 编码（blake3 hash + 来源节点），可跨节点按需拉取。
    由 ``Future.ref()``（大结果时）产生，可直接作为下游 ``submit`` 参数
    （提交方自动解析为帧内联字节）；解析经 ``ValueStore`` capability 分发，
    用户覆盖存储后端时同样生效。

    用法::

        big = produce.submit(data)
        r = big.ref()          # 大结果时非 None
        if r is not None:
            print(r.hash)      # blake3 hex
        consume.submit(r)      # 或直接传 handle，等价
    """

    __slots__ = ("_cache", "_ref_bytes")

    def __init__(self, ref_bytes: bytes) -> None:
        self._ref_bytes = ref_bytes
        self._cache: Any = _UNSET

    @property
    def hash(self) -> str:
        """内容寻址 blake3 hash（64 字符小写 hex）。"""
        return self._parts()[0]

    @property
    def node(self) -> str:
        """持有该 blob 的来源节点 endpoint 地址。"""
        return self._parts()[1]

    def result(self) -> Any:
        """拉取并反序列化引用的值（幂等：首次后缓存解析结果）。

        引用在结果产生时即已落 blob，解析路径无等待阶段；网络拉取的超时
        由传输层控制。

        Returns:
            引用的任务返回值。
        """
        if self._cache is not _UNSET:
            return self._cache
        value = _decode_result_value(_value_fetch(self._ref_bytes))
        self._cache = value
        return value

    def _parts(self) -> tuple[str, str]:
        core = get_current_runtime()
        if core is None or core._rust_core is None:
            raise InvalidStateError("Ref.hash/node requires an active Runtime")
        return core._rust_core.value_ref_parts(self._ref_bytes)

    def __repr__(self) -> str:
        try:
            return f"Ref(hash={self.hash!r})"
        except Exception:
            return f"Ref(ref_bytes={len(self._ref_bytes)}B, unresolved)"


__all__ = ["REF_INLINE_THRESHOLD", "Ref"]
