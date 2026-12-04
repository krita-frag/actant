"""放置声明的 Python 侧编译器：``where`` 条件与 ``needs`` 资源申请。

引擎的线上表示是嵌套列表形式的 s-表达式（见 ``crates/actant-common``
``placement`` 模块）；本模块把用户写的 Python 表达式——一个
``NodeView -> bool`` 的 callable——编译成同一份数据。集群上只传数据、
只求值数据：本编译器只在任务/工作流装饰与提交边界运行，节点不执行
来自 wire 的代码。

支持子集（超出即 :class:`TypeError`，在装饰期报错并指出位置）：

- 节点读取：``n.<标签键>``（缺失读作 ``""``）、``n.labels["键"]``、
  ``n.resources["键"]``（缺失读作 ``0``）、内置属性
  ``n.id`` / ``n.os`` / ``n.arch`` / ``n.role`` / ``n.draining`` /
  ``n.slots`` / ``n.max_slots``（``NodeView`` 字段 ``node_id`` /
  ``available_slots`` 与 ``id`` / ``slots`` 同义）；
- 常量：模块级 ``str`` / ``int`` / ``bool`` 常量按值折叠为字面量，
  ``lambda n: n.zone == ZONE`` 与直接写字符串等价；其他类型常量报错；
- 比较：``==`` ``!=`` ``<`` ``<=`` ``>`` ``>=`` ``in`` ``not in``；
- 文本方法：``.startswith(s)`` / ``.endswith(s)``（编译为 ``glob``，参数按字面量
  处理）；中段通配没有 Python 方法形态，用嵌套列表
  ``["glob", ["label", "zone"], "us-*-a"]``；
- 组合：``and`` / ``or`` / ``not``（运算符 ``&`` ``|`` ``~`` 会静默改变
  语义，一律拒绝）；非布尔操作数按 Python 真值求值——文本非空、数值非零，
  与 ``NodeView`` 的缺省值逐点一致，``not n.maintenance`` 与
  ``n.gpu and n.zone`` 都是合法写法。真值语义只有引擎一处定义，因此
  手写嵌套列表 ``["not", ["label", "zone"]]`` 与本编译器产出同一棵树；
- 命名函数调用在编译期内联（等价于 Lisp 宏展开），支持直接调用调试。

``needs`` 是 ``键 -> 正整数`` 的映射，在执行节点原子扣减，与只读的
``where`` 严格分离。
"""

from __future__ import annotations

import ast
import inspect
import textwrap
from collections.abc import Callable, Mapping
from typing import Any, cast

from actant.actant import _render_placement, _validate_placement

__all__ = [
    "REPLACEMENT_FORBIDDEN",
    "compile_placement",
    "explain",
    "validate_needs",
    "validate_task_params",
]

#: ``where`` 的公开入参形态：callable / 字典简写 / 嵌套列表 / None。
#: 12 处公开签名共用本别名，避免文档承诺字典形态而注解只列 callable/list。
PlacementDecl = (
    Callable[[Any], bool] | Mapping[str, Any] | list[Any] | tuple[Any, ...] | None
)

#: 任务函数不能占用的参数名：它们是提交入口 ``submit`` / ``map`` 的同名形参，
#: 会优先绑定到提交选项而不进入任务函数。
REPLACEMENT_FORBIDDEN = frozenset(
    {
        "where",
        "needs",
        "placement_wait_ms",
        "idempotency_key",
        "target",
        "target_endpoint",
        "pool",
    }
)

#: 节点属性：Python 属性名 → (wire 名, 类型)。
#:
#: 类型与 Rust ``NodeAttr`` 的 ``infer`` 一一对应；每个 Python 名都必须是
#: ``NodeView`` 上可读的属性（有测试锁定），否则编译出的条件无法直接调用调试。
_NODE_ATTRS: dict[str, tuple[str, str]] = {
    "id": ("id", "text"),
    # NodeView 的同义字段名：直接喂给 callable 调试时，用户会写
    # ``n.node_id`` / ``n.available_slots``；编译器必须与字段同名，
    # 否则它们会被当成标签键（缺失读作 ""）而静默恒假。
    "node_id": ("id", "text"),
    "os": ("os", "text"),
    "arch": ("arch", "text"),
    "role": ("role", "text"),
    "draining": ("draining", "bool"),
    "slots": ("slots", "number"),
    "available_slots": ("slots", "number"),
    "max_slots": ("max-slots", "number"),
}


def _escape_glob(value: str) -> str:
    """转义 glob 元字符，使其按字面量匹配。

    ``str.startswith`` / ``str.endswith`` 的实参是字面量前缀/后缀，而引擎把它们
    编译成 ``glob``：不转义会让 ``startswith("us*")`` 变成"以 us 开头"，
    直接调用与引擎求值在含 ``*`` / ``?`` / ``\\`` 的文本上分叉。
    """
    escaped: list[str] = []
    for char in value:
        if char in "*?\\":
            escaped.append("\\")
        escaped.append(char)
    return "".join(escaped)

#: 展开用户函数的深度上限（防循环 / 防失控展开）。
_MAX_INLINE_DEPTH = 4

# ---------------------------------------------------------------------------
# 编译期中间表示
# ---------------------------------------------------------------------------


class _EngineExpr:
    """已编译的引擎子表达式（区别于字面量 str/int/bool）。

    ``sexp`` 是该子表达式的引擎数据：算子调用为嵌套 list，字面量为
    str / int / bool 标量（与线上 Sexp 的形态一一对应）。
    """

    __slots__ = ("sexp", "ty")

    def __init__(self, sexp: Any, ty: str) -> None:
        self.sexp = sexp
        # "text" | "number" | "bool"（与 Rust 侧 Ty 对齐）
        self.ty = ty


class _NodeRef:
    """lambda 参数（节点视图）标记，只能作为属性/下标的接收者。"""


class _LabelsRef:
    """``n.labels`` 标记，只能作字符串下标。"""


class _ResourcesRef:
    """``n.resources`` 标记，只能作字符串下标。"""


def _reader(kind: str, key: str) -> _EngineExpr:
    if kind == "label":
        return _EngineExpr(["label", key], "text")
    # resource
    return _EngineExpr(["resource", key], "number")


def _binary(op: str, lhs: _EngineExpr, rhs: _EngineExpr) -> _EngineExpr:
    return _EngineExpr([op, lhs.sexp, rhs.sexp], "bool")


# ---------------------------------------------------------------------------
# 类型检查（与 Rust compile 的规则一致）
# ---------------------------------------------------------------------------


def _ty_label(ty: str) -> str:
    """类型的中文名（错误文案统一口径）。"""
    return {"text": "文本", "number": "数值", "bool": "布尔"}[ty]


def _require_same_type(op: str, lhs: _EngineExpr, rhs: _EngineExpr, where: str) -> None:
    if lhs.ty != rhs.ty:
        raise TypeError(
            f"{where}: {op} 两侧类型必须一致"
            f"（左侧 {_ty_label(lhs.ty)}，右侧 {_ty_label(rhs.ty)}）"
        )
    if op in {"<", "<=", ">", ">="} and lhs.ty == "bool":
        raise TypeError(f"{where}: 布尔值不支持大小比较")


# ---------------------------------------------------------------------------
# AST → 引擎表达式
# ---------------------------------------------------------------------------


def _source_location(source: str, node: ast.AST) -> str:
    lines = source.splitlines()
    lineno = getattr(node, "lineno", 1)
    snippet = lines[lineno - 1].strip() if 0 < lineno <= len(lines) else "<源码不可得>"
    return f"第 {lineno} 行（{snippet}）"


def _literal_list(node: ast.AST, source: str) -> list[str] | list[int]:
    if not isinstance(node, (ast.List, ast.Tuple)):
        raise TypeError(f"{_source_location(source, node)}: in / not in 右侧必须是字面量列表")
    values: list[Any] = []
    for element in node.elts:
        if not isinstance(element, ast.Constant) or isinstance(element.value, bool):
            raise TypeError(
                f"{_source_location(source, element)}: 列表元素必须是 str 或 int 字面量"
            )
        values.append(element.value)
    if not values:
        raise TypeError(f"{_source_location(source, node)}: in / not in 列表不能为空")
    if any(isinstance(v, str) != isinstance(values[0], str) for v in values):
        raise TypeError(f"{_source_location(source, node)}: 列表元素类型必须一致")
    return values


class _Compiler:
    def __init__(self, source: str, param: str, globals_env: dict[str, Any]) -> None:
        self.source = source
        self.param = param
        self.globals_env = globals_env
        self.inline_stack: list[int] = []

    def convert(self, node: ast.AST, depth: int = 0) -> Any:
        if isinstance(node, ast.Constant):
            if isinstance(node.value, bool | str | int):
                return node.value
            raise TypeError(
                f"{_source_location(self.source, node)}: 字面量仅支持 str / int / bool"
                f"（得到 {type(node.value).__name__}）"
            )
        if isinstance(node, ast.Name):
            if node.id == self.param:
                return _NodeRef()
            if node.id in self.globals_env:
                constant = self.globals_env[node.id]
                if isinstance(constant, bool | str | int):
                    # 模块级字面量常量按值折叠：``lambda n: n.zone == ZONE``
                    # 与直接写在条件里的字符串等价；非字面量仍然拒绝。
                    return constant
                raise TypeError(
                    f"{_source_location(self.source, node)}: 常量 {node.id!r} 的类型"
                    f"不受支持（{type(constant).__name__}，仅 str / int / bool）"
                )
            raise TypeError(
                f"{_source_location(self.source, node)}: 只能引用节点参数 {self.param!r}"
                f"或模块级 str / int / bool 常量"
                "（通过 n.<标签键> / n.labels[...] / n.resources[...] 读取）"
            )
        if isinstance(node, ast.Attribute):
            return self._convert_attribute(node, depth)
        if isinstance(node, ast.Subscript):
            return self._convert_subscript(node, depth)
        if isinstance(node, ast.Compare):
            return self._convert_compare(node, depth)
        if isinstance(node, ast.BoolOp):
            op = "and" if isinstance(node.op, ast.And) else "or"
            operands = [self._bool_operand(value, depth, op) for value in node.values]
            return _EngineExpr([op, *(operand.sexp for operand in operands)], "bool")
        if isinstance(node, ast.UnaryOp):
            if isinstance(node.op, ast.Not):
                operand = self._bool_operand(node.operand, depth, "not")
                return _EngineExpr(["not", operand.sexp], "bool")
            raise TypeError(
                f"{_source_location(self.source, node)}: 不支持该一元运算（仅 not）"
            )
        if isinstance(node, ast.Call):
            return self._convert_call(node, depth)
        raise TypeError(
            f"{_source_location(self.source, node)}: 不支持的表达式形态。where 只能由"
            " 节点属性读取、字面量、比较、in / not in、and / or / not、"
            " startswith / endswith 组成"
        )

    # -- 属性 / 下标 ---------------------------------------------------------

    def _convert_attribute(self, node: ast.Attribute, depth: int) -> Any:
        value = self.convert(node.value, depth)
        if isinstance(value, _NodeRef):
            if node.attr.startswith("__") and node.attr.endswith("__"):
                raise TypeError(
                    f"{_source_location(self.source, node)}: 不支持 dunder 属性"
                    f" {node.attr!r}（同名标签请用 n.labels[...] 读取）"
                )
            if node.attr in _NODE_ATTRS:
                wire, ty = _NODE_ATTRS[node.attr]
                return _EngineExpr(["node", wire], ty)
            if node.attr == "labels":
                return _LabelsRef()
            if node.attr == "resources":
                return _ResourcesRef()
            return _reader("label", node.attr)
        if isinstance(value, _EngineExpr):
            # 方法调用走 ast.Call；取到属性而不调用说明写法不完整。
            raise TypeError(
                f"{_source_location(self.source, node)}: 文本方法需以调用形式书写"
                "（如 n.zone.startswith('us-')）"
            )
        raise TypeError(
            f"{_source_location(self.source, node)}: 不支持对该值取属性"
        )

    def _convert_subscript(self, node: ast.Subscript, depth: int) -> Any:
        value = self.convert(node.value, depth)
        if isinstance(value, (_LabelsRef, _ResourcesRef)):
            key = node.slice
            if isinstance(key, ast.Constant) and isinstance(key.value, str):
                kind = "label" if isinstance(value, _LabelsRef) else "resource"
                return _reader(kind, key.value)
            raise TypeError(
                f"{_source_location(self.source, node)}: 下标必须是字符串字面量键名"
            )
        raise TypeError(f"{_source_location(self.source, node)}: 不支持对该值做下标访问")

    # -- 比较 / 调用 ---------------------------------------------------------

    def _compare_op(self, op: ast.AST) -> str:
        ops: dict[type[ast.AST], str] = {
            ast.Eq: "=",
            ast.NotEq: "!=",
            ast.In: "in",
            ast.NotIn: "notin",
            ast.Lt: "<",
            ast.LtE: "<=",
            ast.Gt: ">",
            ast.GtE: ">=",
        }
        return ops.get(type(op), "")

    def _convert_compare(self, node: ast.Compare, depth: int) -> Any:
        if len(node.ops) != 1:
            raise TypeError(
                f"{_source_location(self.source, node)}: 不支持链式比较，请用 and 组合"
            )
        op = self._compare_op(node.ops[0])
        where = _source_location(self.source, node)
        if not op:
            raise TypeError(f"{where}: 不支持的比较运算符")
        lhs = self._reader_operand(node.left, depth)
        rhs_node = node.comparators[0]
        if op in {"in", "notin"}:
            values = _literal_list(rhs_node, self.source)
            # 布尔判定必须先于类型比对：布尔槽位没有可用的列表类型，
            # 放到后面会被"元素类型不一致"抢先，给出指向错误根因的文案。
            if lhs.ty == "bool":
                raise TypeError(f"{where}: 布尔值不支持 in / not in，请用 = / !=")
            element_ty = "text" if isinstance(values[0], str) else "number"
            if lhs.ty != element_ty:
                raise TypeError(
                    f"{where}: in / not in 列表元素类型（{_ty_label(element_ty)}）"
                    f"与左侧（{_ty_label(lhs.ty)}）不一致"
                )
            return _EngineExpr([op, lhs.sexp, list(values)], "bool")
        rhs = self.convert(rhs_node, depth)
        if not isinstance(rhs, _EngineExpr):
            literal_ty = "bool" if isinstance(rhs, bool) else (
                "number" if isinstance(rhs, int) else "text"
            )
            rhs = _EngineExpr(rhs, literal_ty)
        _require_same_type(op, lhs, rhs, where)
        return _binary(op, lhs, rhs)

    def _convert_call(self, node: ast.Call, depth: int) -> Any:
        where = _source_location(self.source, node)
        if node.keywords:
            raise TypeError(f"{where}: where 表达式不支持关键字参数")
        # 文本方法：只有真实的 ``str`` 方法，保证直接调用与编译求值同一语义。
        if isinstance(node.func, ast.Attribute):
            receiver = self.convert(node.func.value, depth)
            if isinstance(receiver, _EngineExpr) and receiver.ty == "text":
                method = node.func.attr
                pattern = self._pattern_argument(node, where)
                if method == "startswith":
                    return self._glob(receiver, _escape_glob(pattern) + "*", where)
                if method == "endswith":
                    return self._glob(receiver, "*" + _escape_glob(pattern), where)
            raise TypeError(
                f"{where}: 只支持文本方法 startswith / endswith"
                "（如 n.zone.startswith('us-')）；"
                '中段通配请用嵌套列表形式（["glob", ["label", "zone"], "us-*-a"]）'
            )
        # 命名函数内联（宏展开）：spot(n) → 其函数体表达式。
        if isinstance(node.func, ast.Name) and len(node.args) == 1:
            func = self.globals_env.get(node.func.id)
            if callable(func):
                return self._inline(func, node, depth)
        raise TypeError(
            f"{where}: 不支持的调用。where 只支持文本方法 startswith / endswith"
            " 与模块内命名函数的内联调用"
        )

    def _pattern_argument(self, node: ast.Call, where: str) -> str:
        if len(node.args) != 1:
            raise TypeError(f"{where}: 该方法只接受一个模式参数")
        arg = node.args[0]
        if not isinstance(arg, ast.Constant) or not isinstance(arg.value, str):
            raise TypeError(f"{where}: 模式必须是字符串字面量")
        if "[" in arg.value:
            raise TypeError(
                f"{where}: glob 模式不支持字符类 [...]（只支持 '*'、'?' 与反斜杠转义）"
            )
        return arg.value

    def _glob(self, receiver: _EngineExpr, pattern: str, where: str) -> _EngineExpr:
        _require_same_type("glob", receiver, _EngineExpr("", "text"), where)
        return _binary("glob", receiver, _EngineExpr(pattern, "text"))

    def _reader_operand(self, node: ast.AST, depth: int) -> _EngineExpr:
        where = _source_location(self.source, node)
        converted = self.convert(node, depth)
        if isinstance(converted, _EngineExpr):
            return converted
        raise TypeError(f"{where}: 比较左侧必须是节点属性读取（n.<键> 等）")

    def _bool_operand(self, node: ast.AST, depth: int, op: str) -> _EngineExpr:
        """布尔位的操作数：原样交给引擎，不做真值包装。

        ``not n.maintenance``、``n.gpu and n.zone`` 等惯用写法由引擎的
        真值求值支持（文本非空、数值非零）；包装若在 Python 再做一遍，
        手写嵌套列表与 callable 就会编译出形状不同的树。
        字面量操作数在此折叠（``"x"`` 恒真、``0`` 恒假），少一个节点。
        """
        converted = self.convert(node, depth)
        if isinstance(converted, _EngineExpr):
            return converted
        if isinstance(converted, bool):
            return _EngineExpr(converted, "bool")
        if isinstance(converted, str):
            return _EngineExpr(bool(converted), "bool")
        if isinstance(converted, int):
            return _EngineExpr(converted != 0, "bool")
        raise TypeError(f"{_source_location(self.source, node)}: {op} 操作数类型不支持")

    def _inline(self, func: Callable[..., Any], node: ast.Call, depth: int) -> Any:
        where = _source_location(self.source, node)
        if depth >= _MAX_INLINE_DEPTH:
            raise TypeError(f"{where}: 命名函数展开深度超过 {_MAX_INLINE_DEPTH}（可能递归）")
        key = id(func)
        if key in self.inline_stack:
            raise TypeError(f"{where}: 命名函数递归引用不支持内联")
        try:
            source = textwrap.dedent(inspect.getsource(func))
            tree = ast.parse(source)
        except (OSError, TypeError, SyntaxError) as exc:
            raise TypeError(
                f"{where}: 无法读取函数 {getattr(func, '__name__', '?')!r} 的源码"
                "（交互式定义的函数不可内联，请改用直接表达式）"
            ) from exc
        body = tree.body
        if len(body) != 1 or not isinstance(body[0], ast.FunctionDef) or len(body[0].body) != 1:
            raise TypeError(f"{where}: 内联函数必须是单 return 语句的顶层定义")
        definition = body[0]
        if definition.decorator_list:
            raise TypeError(f"{where}: 内联函数不能带装饰器")
        positional = [*definition.args.posonlyargs, *definition.args.args]
        if (
            len(positional) != 1
            or definition.args.vararg is not None
            or definition.args.kwarg is not None
            or definition.args.kwonlyargs
            or definition.args.defaults
            or definition.args.kw_defaults
        ):
            raise TypeError(f"{where}: 内联函数必须只有一个无默认值的位置参数")
        ret = definition.body[0]
        if not isinstance(ret, ast.Return) or ret.value is None:
            raise TypeError(f"{where}: 内联函数体必须是单个 return 表达式")
        param = positional[0].arg
        saved_param, saved_source = self.param, self.source
        self.inline_stack.append(key)
        try:
            self.param = param
            self.source = source
            return self.convert(ret.value, depth + 1)
        finally:
            self.inline_stack.pop()
            self.param, self.source = saved_param, saved_source


# ---------------------------------------------------------------------------
# 公共入口
# ---------------------------------------------------------------------------


def compile_placement(where: PlacementDecl) -> list[Any] | None:
    """把 ``where`` 编译为引擎 s-表达式（嵌套列表）。

    接受四种形态（非法树在装饰期即抛 ``TypeError`` / ``ValueError``）：

    - ``None`` 或空映射 ``{}``：无条件（空序列 ``[]`` / ``()`` 不是合法表达式）；
    - callable：``NodeView -> bool``，AST 编译为子集表达式（主要形态；
      可引用模块级 ``str`` / ``int`` / ``bool`` 常量，按值折叠为字面量）；
    - 字典：``{标签键: 值}`` 的简写——值为 str 编译为 ``=``，值为非空
      str 列表编译为 ``in``，多项之间 ``and``。适合提交点的动态值
      （``submit(path, where={"gpu": kind})``），不必拼接表达式。键只能是
      标签名：``os`` / ``slots`` 这类节点属性会被拒绝（同名不同义）；
    - 嵌套列表 / 元组：程序化构造的引擎表达式原样提交（递归归一为 list）。

    编译产物同时经 Rust 侧 ``_validate_placement`` 复检结构、算子与类型
    规则；节点属性与算子清单由 ``tests/fixtures/placement_parity.json``
    的跨语言对照测试锁定。
    """
    if where is None:
        return None
    if isinstance(where, Mapping):
        items: list[Any] = []
        for key, value in where.items():
            if not isinstance(key, str):
                raise TypeError(f"where 字典的键必须是 str，得到 {type(key).__name__}: {key!r}")
            # 字典形态只描述标签；``os`` / ``role`` 这类名字在 callable 形态里
            # 指向节点属性，同名不同义会让条件永远不成立（静默饥饿到超时）。
            if key in _NODE_ATTRS:
                raise TypeError(
                    f"where 字典的键 {key!r} 是节点属性，不是标签；"
                    f"字典形态只匹配标签，节点属性请用 callable（lambda n: n.{key} == ...）"
                    f'或嵌套列表（["=", ["node", "{_NODE_ATTRS[key][0]}"], ...]）'
                )
            if isinstance(value, str):
                items.append(["=", ["label", key], value])
            elif isinstance(value, (list, tuple)):
                values = list(value)
                if not values or any(not isinstance(v, str) for v in values):
                    raise TypeError(
                        f"where[{key!r}] 的列表值必须是非空 str 列表，得到 {value!r}"
                    )
                items.append(["in", ["label", key], values])
            else:
                raise TypeError(
                    f"where[{key!r}] 的值必须是 str 或 str 列表，"
                    f"得到 {type(value).__name__}（动态条件请用 callable 形态）"
                )
        if not items:
            return None
        expr = items[0] if len(items) == 1 else ["and", *items]
        _validate_placement(expr)
        return expr
    if isinstance(where, (list, tuple)):
        expr = cast("list[Any]", _normalize_sexp(where))
        _validate_placement(expr)
        return expr
    if not callable(where):
        raise TypeError(
            "where 必须是 NodeView -> bool 的 callable、映射、嵌套列表或 None，"
            f"得到 {type(where).__name__}"
        )
    try:
        source = textwrap.dedent(inspect.getsource(where))
        tree = ast.parse(source)
    except (OSError, TypeError, SyntaxError) as exc:
        raise TypeError(
            "无法读取 where 函数的源码（交互式 / exec 定义的函数不支持编译）；"
            "请改用具名定义或直接构造嵌套列表形式的表达式"
        ) from exc
    first = tree.body[0] if tree.body else None
    if isinstance(first, ast.Lambda):
        func_node: ast.Lambda | None = first
        params = [*func_node.args.posonlyargs, *func_node.args.args]
        body = func_node.body
    elif (
        len(tree.body) == 1
        and isinstance(first, ast.FunctionDef)
        # getsource 对 ``@task(where=lambda ...)`` 返回整个被装饰函数（也是
        # FunctionDef）：带 decorator_list 的一律不是 where 函数本身，走
        # lambda 回找。
        and not first.decorator_list
    ):
        definition = first
        ret = definition.body[0]
        if len(definition.body) != 1 or not isinstance(ret, ast.Return) or ret.value is None:
            raise TypeError("where 函数体必须是单个 return 表达式")
        params = [*definition.args.posonlyargs, *definition.args.args]
        body = ret.value
    else:
        # getsource 对表达式内的 lambda 返回整条语句（`w = f(lambda n: ...)`、
        # 装饰器调用）：在语句中回找唯一的 Lambda 节点。
        lambdas = [node for node in ast.walk(tree) if isinstance(node, ast.Lambda)]
        if len(lambdas) != 1:
            raise TypeError("where 必须是 lambda 或单 return 的函数定义")
        func_node = lambdas[0]
        params = [*func_node.args.posonlyargs, *func_node.args.args]
        body = func_node.body
    if not params:
        raise TypeError("where 函数至少要有一个节点参数")
    param = params[0].arg
    defaults = getattr(where, "__defaults__", None) or ()
    if len(params) != 1 or defaults:
        raise TypeError("where 函数只接受一个位置参数（节点视图），不支持默认值")
    compiler = _Compiler(source, param, dict(getattr(where, "__globals__", {})))
    converted = compiler.convert(body)
    if not isinstance(converted, _EngineExpr):
        raise TypeError("where 的求值结果必须是布尔表达式（如 n.gpu == 'a100'）")
    expr = cast("list[Any]", converted.sexp)
    _validate_placement(expr)
    return expr


def _normalize_sexp(value: Any) -> Any:
    """程序化构造的入口归一：tuple → list，逐层递归。"""
    if isinstance(value, tuple):
        return [_normalize_sexp(item) for item in value]
    if isinstance(value, list):
        return [_normalize_sexp(item) for item in value]
    if isinstance(value, (str, bool)) or (
        isinstance(value, int) and not isinstance(value, bool)
    ):
        return value
    raise TypeError(
        f"表达式元素必须是 str / int / bool / list，得到 {type(value).__name__}"
    )


def validate_needs(needs: Mapping[str, int] | None) -> dict[str, int] | None:
    """校验 ``needs`` 资源申请：``键 -> 正整数``，至多 8 个键。

    返回规整后的新字典（``None`` 原样返回）；缺键视为容量 0，由执行节点
    扣减时判定。
    """
    if needs is None:
        return None
    if not isinstance(needs, Mapping):
        raise TypeError(f"needs 必须是 键 -> 正整数 的映射，得到 {type(needs).__name__}")
    validated: dict[str, int] = {}
    for key, amount in needs.items():
        if not isinstance(key, str):
            raise TypeError(f"needs 的键必须是 str，得到 {type(key).__name__}: {key!r}")
        if not key:
            raise ValueError("needs 的键不能为空（空键永远不会匹配到节点）")
        if isinstance(amount, bool) or not isinstance(amount, int):
            raise TypeError(f"needs[{key!r}] 必须是 int（得到 {type(amount).__name__}）")
        if amount < 1:
            raise ValueError(f"needs[{key!r}] 至少申请 1 个单元，得到 {amount}")
        if amount > 0xFFFF_FFFF:
            raise ValueError(f"needs[{key!r}] 超过 u32 上限，得到 {amount}")
        validated[key] = amount
    if len(validated) > 8:
        raise ValueError(f"needs 至多声明 8 个键，得到 {len(validated)}")
    return validated


def validate_task_params(func: Callable[..., Any]) -> None:
    """任务函数不得占用 :data:`REPLACEMENT_FORBIDDEN` 里的保留参数名。

    装饰期即报错：这些名字被 ``submit`` / ``map`` 的同名形参优先绑定，任务函数
    永远收不到实参，晚到执行期才以"缺参数"暴露。
    """
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):  # 内置对象等无签名场景
        return
    conflicts = sorted(REPLACEMENT_FORBIDDEN & params.keys())
    if conflicts:
        raise TypeError(
            f"任务函数参数名 {', '.join(repr(p) for p in conflicts)} 与提交入口的 "
            "保留关键字冲突，请改名"
        )


def explain(where: PlacementDecl) -> str:
    """渲染 ``where`` 的编译产物（与 wire / 日志同一个渲染器，单行 s-表达式）。

    渲染在引擎侧完成（``_render_placement``）：引号与转义规则只有一份，不会与
    线上数据分叉。``in`` / ``notin`` 的字面量列表渲染为圆括号内的元素序列。
    非布尔操作数按原样渲染（真值由引擎求值），因此这里看到的就是实际下发的树。

    >>> explain(lambda n: n.gpu in ("a100", "h100") and not n.maintenance)
    '(and (in (label gpu) (a100 h100)) (not (label maintenance)))'
    """
    expr = compile_placement(where)
    if expr is None:
        return "true"
    return _render_placement(expr)

