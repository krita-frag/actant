"""``where`` / ``needs`` 编译器单元测试（`actant._internal.placement`）。

覆盖：子集语法矩阵、类型检查报错、真值语义、命名函数内联、``needs``
校验、保留参数名、装饰期报错位置。等价性（直接调用 == 引擎求值）由
``tests/python/e2e/test_multi_node.py`` 的真实放置用例驱动生产路径锁定。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from actant._internal.placement import (
    _NODE_ATTRS,
    compile_placement,
    explain,
    validate_needs,
    validate_task_params,
)
from actant.ext.views import NodeView


# 模块级命名函数：编译期内联的输入（内联要求源码可读，必须模块级定义）。
def _spot(n: NodeView) -> bool:
    return n.pool == "spot"


def _prefer_gpu(n: NodeView) -> bool:
    return _spot(n) or n.gpu != ""


def _gpu_a100(n: NodeView) -> bool:
    return n.gpu == "a100"


def _zone_us(n: NodeView) -> bool:
    return n.zone == "us"


def _compile(fn: Any) -> list[Any]:
    expr = compile_placement(fn)
    assert expr is not None
    return expr


class TestCompileForms:
    def test_none_passthrough(self) -> None:
        assert compile_placement(None) is None

    def test_list_programmatic_form(self) -> None:
        assert _compile(["=", ["label", "gpu"], "a100"]) == [
            "=",
            ["label", "gpu"],
            "a100",
        ]
        # tuple 逐层归一为 list
        assert _compile(("=", ("label", "gpu"), "a100")) == [
            "=",
            ["label", "gpu"],
            "a100",
        ]

    def test_equality_and_absence_reads_empty(self) -> None:
        assert _compile(lambda n: n.gpu == "a100") == [
            "=",
            ["label", "gpu"],
            "a100",
        ]
        # 缺失标签读作 ""：与 NodeView 属性访问一致。
        assert _compile(lambda n: n.pool == "") == ["=", ["label", "pool"], ""]

    def test_in_notin_and_glob(self) -> None:
        assert _compile(lambda n: n.gpu in ("a100", "h100")) == [
            "in",
            ["label", "gpu"],
            ["a100", "h100"],
        ]
        assert _compile(lambda n: n.gpu not in ("v100",)) == [
            "notin",
            ["label", "gpu"],
            ["v100"],
        ]
        assert _compile(lambda n: n.zone.startswith("us-")) == [
            "glob",
            ["label", "zone"],
            "us-*",
        ]
        assert _compile(lambda n: n.zone.endswith("-east")) == [
            "glob",
            ["label", "zone"],
            "*-east",
        ]

    def test_resource_and_node_attrs(self) -> None:
        assert _compile(lambda n: n.resources["gpu"] >= 1) == [
            ">=",
            ["resource", "gpu"],
            1,
        ]
        assert _compile(lambda n: n.id == "worker-7") == ["=", ["node", "id"], "worker-7"]
        assert _compile(lambda n: n.draining == False) == [  # noqa: E712
            # == False 是表达式形态测试：编译器按字面量布尔编译。
            "=",
            ["node", "draining"],
            False,
        ]
        assert _compile(lambda n: n.os == "linux") == ["=", ["node", "os"], "linux"]

    def test_truthiness_semantics(self) -> None:
        # 非布尔操作数原样下发：真值（文本非空 / 数值非零）只在引擎侧求值。
        assert _compile(lambda n: n.gpu) == ["label", "gpu"]
        assert _compile(lambda n: n.resources["gpu"]) == ["resource", "gpu"]
        assert _compile(lambda n: not n.maintenance) == ["not", ["label", "maintenance"]]
        assert _compile(lambda n: n.gpu and n.zone) == [
            "and",
            ["label", "gpu"],
            ["label", "zone"],
        ]
        assert _compile(lambda n: n.gpu or n.zone) == [
            "or",
            ["label", "gpu"],
            ["label", "zone"],
        ]

    def test_raw_sexp_and_callable_compile_to_the_same_tree(self) -> None:
        """手写嵌套列表与 callable 是同一份数据，`explain` 必须逐字相同。"""
        pairs = [
            (lambda n: not n.zone, ["not", ["label", "zone"]]),
            (lambda n: n.gpu and n.zone, ["and", ["label", "gpu"], ["label", "zone"]]),
            (lambda n: n.resources["gpu"], ["resource", "gpu"]),
        ]
        for fn, raw in pairs:
            assert compile_placement(raw) == _compile(fn)
            assert explain(raw) == explain(fn)

    def test_named_function_inlines(self) -> None:
        assert _compile(lambda n: not _spot(n)) == [
            "not",
            ["=", ["label", "pool"], "spot"],
        ]
        assert _compile(_prefer_gpu) == [
            "or",
            ["=", ["label", "pool"], "spot"],
            ["!=", ["label", "gpu"], ""],
        ]

    def test_direct_call_truthiness_matches_node_view_defaults(self) -> None:
        """``where`` callable 的真值语义与 ``NodeView`` 缺省值逐点一致。

        这里锁定的是 Python 侧（直接调用）的一半；引擎侧求值
        （文本非空 / 数值非零）由 ``tests/rust/unit/common/placement.rs`` 的
        ``truthiness_at_boolean_positions_is_python_truth`` 锁定。
        """
        cases = [
            (lambda n: n.gpu, {"labels": {"gpu": "a100"}}, True),
            (lambda n: n.gpu, {}, False),
            (lambda n: not n.maintenance, {"labels": {"maintenance": "1"}}, False),
            (lambda n: not n.maintenance, {}, True),
            (lambda n: n.resources["gpu"], {"available_quotas": {"gpu": 2}}, True),
            (lambda n: n.resources["gpu"], {}, False),
            (lambda n: n.gpu in ("a100", "h100"), {"labels": {"gpu": "h100"}}, True),
            (lambda n: n.zone.startswith("us-"), {"labels": {"zone": "us-east-1"}}, True),
            (lambda n: not _spot(n), {"labels": {"pool": "spot"}}, False),
        ]
        for fn, kwargs, expected in cases:
            view = NodeView(node_id="n1", **kwargs)
            assert bool(fn(view)) is expected, kwargs


# 模块级常量：where 编译器按值折叠为字面量。
_ZONE = "us-east"
_MIN_GPU = 2
_DRAINED = False
_NOT_A_CONSTANT = ["us-east"]


def _in_zone(n: NodeView) -> bool:
    return n.zone == _ZONE


class TestModuleConstants:
    def test_literals_fold_into_expressions(self) -> None:
        assert _compile(lambda n: n.zone == _ZONE) == ["=", ["label", "zone"], "us-east"]
        assert _compile(lambda n: n.resources["gpu"] >= _MIN_GPU) == [
            ">=",
            ["resource", "gpu"],
            2,
        ]
        assert _compile(lambda n: n.draining == _DRAINED) == [
            "=",
            ["node", "draining"],
            False,
        ]

    def test_constants_resolve_inside_inlined_helper(self) -> None:
        assert _compile(_in_zone) == ["=", ["label", "zone"], "us-east"]

    def test_non_literal_global_rejected(self) -> None:
        with pytest.raises(TypeError, match="类型不受支持"):
            compile_placement(lambda n: n.zone == _NOT_A_CONSTANT)


class TestCompileRejections:
    def test_type_mismatch_rejected_at_decoration(self) -> None:
        with pytest.raises(TypeError, match="类型必须一致"):
            compile_placement(lambda n: n.gpu == 100)
        with pytest.raises(TypeError, match="类型必须一致"):
            compile_placement(lambda n: n.resources["gpu"] == "2")
        with pytest.raises(TypeError, match="大小比较"):
            compile_placement(lambda n: n.draining < True)

    def test_unsupported_calls_rejected(self) -> None:
        with pytest.raises(TypeError, match="不支持的调用"):
            compile_placement(lambda n: len(n.gpu) > 2)
        with pytest.raises(TypeError, match="链式比较"):
            compile_placement(lambda n: 0 < n.resources["gpu"] < 4)
        with pytest.raises(TypeError, match="字面量"):
            compile_placement(lambda n: n.gpu in (True,))

    def test_char_class_in_glob_pattern_rejected(self) -> None:
        with pytest.raises(ValueError, match="character classes"):
            compile_placement(["glob", ["label", "gpu"], "a10[0-9]"])
        with pytest.raises(TypeError, match="字符类"):
            compile_placement(lambda n: n.gpu.startswith("a[1"))

    def test_bool_has_no_in_operator(self) -> None:
        # 布尔先判：否则会被"元素类型与左侧不一致"抢先，指向错误根因。
        with pytest.raises(TypeError, match="布尔值不支持 in"):
            compile_placement(lambda n: n.draining in ("a",))

    def test_inline_recursion_rejected(self) -> None:
        with pytest.raises(TypeError, match="递归引用"):
            compile_placement(_infinite_inline)

    def test_inline_helper_with_extra_params_rejected(self) -> None:
        # 只取第一个参数会把一个必失败的调用静默编译成功；这里要求精确的
        # 单参数契约。
        with pytest.raises(TypeError, match="一个无默认值的位置参数"):
            compile_placement(lambda n: _two_args(n))
        with pytest.raises(TypeError, match="一个无默认值的位置参数"):
            compile_placement(lambda n: _default_arg(n))
        with pytest.raises(TypeError, match="装饰器"):
            compile_placement(lambda n: _decorated(n))

    def test_no_source_rejected(self) -> None:
        # exec 定义的函数没有源码：明确报错并指向嵌套列表入口。
        ns: dict[str, Any] = {}
        exec("def where(n):\n return n.gpu == 'a100'", ns)
        with pytest.raises(TypeError, match="源码"):
            compile_placement(ns["where"])

    def test_positional_only_lambda_accepted(self) -> None:
        # 顶层入口曾只取 args.args，lambda n, /: ... 会被误判为"无节点参数"。
        expr = compile_placement(lambda n, /: n.gpu == "a100")
        assert expr == ["=", ["label", "gpu"], "a100"]

    def test_dunder_attribute_rejected(self) -> None:
        with pytest.raises(TypeError, match="dunder"):
            compile_placement(lambda n: n.__class__)


def _infinite_inline(n: NodeView) -> bool:
    return _infinite_inline(n)


def _two_args(n: NodeView, unused: str) -> bool:
    return n.gpu == "a100"


def _default_arg(n: NodeView, x: str = "a100") -> bool:
    return n.gpu == "a100"


def _identity(func: Any) -> Any:
    return func


@_identity
def _decorated(n: NodeView) -> bool:
    return n.gpu == "a100"


class TestNeedsValidation:
    def test_valid_mapping(self) -> None:
        assert validate_needs({"gpu": 2}) == {"gpu": 2}
        assert validate_needs(None) is None

    def test_rejects_zero_bool_non_int_and_overflow(self) -> None:
        with pytest.raises(ValueError, match="至少申请 1"):
            validate_needs({"gpu": 0})
        with pytest.raises(TypeError, match="int"):
            validate_needs({"gpu": True})
        with pytest.raises(TypeError, match="str"):
            validate_needs({1: 1})
        with pytest.raises(ValueError, match="不能为空"):
            validate_needs({"": 1})
        with pytest.raises(ValueError, match="u32"):
            validate_needs({"gpu": 0x1_0000_0000})
        with pytest.raises(ValueError, match="8 个键"):
            validate_needs({f"r{i}": 1 for i in range(9)})


class TestReservedParams:
    def test_task_function_may_not_shadow_where_or_needs(self) -> None:
        def bad(where: str) -> str:
            return where

        with pytest.raises(TypeError, match=r"保留关键字|冲突"):
            validate_task_params(bad)

    def test_clean_function_passes(self) -> None:
        def ok(path: str, *, verbose: bool = False) -> str:
            return path

        validate_task_params(ok)


class TestExplain:
    def test_explain_renders_compact_sexpr(self) -> None:
        rendered = explain(lambda n: n.gpu in ("a100", "h100") and not n.maintenance)
        assert rendered == '(and (in (label gpu) (a100 h100)) (not (label maintenance)))'

    def test_explain_quotes_values_with_spaces(self) -> None:
        rendered = explain(lambda n: n.pool == "gpu spot")
        assert rendered == '(= (label pool) "gpu spot")'

    def test_explain_none_is_true(self) -> None:
        assert explain(None) == "true"


class TestTextMethods:
    def test_startswith_and_endswith_escape_glob_metacharacters(self) -> None:
        """前缀/后缀是字面量：参数里的 ``*`` / ``?`` 必须转义后拼进模式。

        不转义时 ``startswith("us*")`` 编译成 ``us**``，而引擎的 ``*`` 是通配符：
        ``"usx"`` 会被判为匹配，直接调用（Python 的 ``str.startswith`` 按字面量）
        却是否——同一条件两处结论分叉。
        """
        assert _compile(lambda n: n.zone.startswith("us*")) == [
            "glob",
            ["label", "zone"],
            "us\\**",
        ]
        assert _compile(lambda n: n.name.endswith("?")) == [
            "glob",
            ["label", "name"],
            "*\\?",
        ]
        # 中段通配没有 Python 方法形态（str 没有 fnmatch）：报错时指路嵌套列表。
        with pytest.raises(TypeError, match="嵌套列表"):
            _compile(lambda n: n.zone.fnmatch("us-?"))


class TestCascade:
    """调用点 > 任务默认 > flow 默认；只有 ``None`` 才向下回落。"""

    @staticmethod
    def _task():
        from actant import task

        @task(where=_gpu_a100, needs={"gpu": 1})
        def job(x: int) -> int:
            return x

        return job

    def test_unset_falls_back_to_task_default(self) -> None:
        job = self._task()
        assert job._effective_placement(None, None, None) == (
            job.where_expr,
            {"gpu": 1},
            None,
            None,
        )

    def test_debug_properties_expose_compiled_artifacts(self) -> None:
        """`where_expr` / `needs` 是提交前自检面：与装饰参数同源、返回副本。"""
        job = self._task()
        assert job.where_expr == ["=", ["label", "gpu"], "a100"]
        assert job.needs == {"gpu": 1}
        job.needs["gpu"] = 9  # type: ignore[index]
        assert job.needs == {"gpu": 1}, "属性必须返回副本，外部改写不得污染任务默认"

    def test_explicit_empty_clears_task_default(self) -> None:
        job = self._task()
        assert job._effective_placement({}, {}, None) == (None, {}, None, None)

    def test_task_default_beats_flow_default(self) -> None:
        from types import SimpleNamespace

        job = self._task()
        flow_default = SimpleNamespace(where_expr=compile_placement(_zone_us), placement_wait_ms=None)
        assert job._effective_placement(None, None, flow_default)[0] == job.where_expr

    def test_explicit_empty_clears_flow_default(self) -> None:
        """``where={}`` 是"无条件"，不是"未给出"——否则调用点无法取消继承。"""
        from types import SimpleNamespace

        job = self._task()
        flow_default = SimpleNamespace(where_expr=compile_placement(_zone_us), placement_wait_ms=None)
        assert job._effective_placement({}, None, flow_default) == (
            None,
            {"gpu": 1},
            None,
            None,
        )


class TestPoolCascade:
    """执行池级联：调用点 > 任务默认 > flow 默认，池名并入 claim。"""

    @staticmethod
    def _plain():
        from actant import task

        @task
        def job(x: int) -> int:
            return x

        return job

    def test_task_pool_becomes_claim(self) -> None:
        from actant import task

        @task(pool="batch")
        def job(x: int) -> int:
            return x

        _where, needs_map, _wait, pool_name = job._effective_placement(None, None, None)
        assert pool_name == "batch"
        assert needs_map == {"batch": 1}

    def test_call_site_pool_beats_task_and_flow(self) -> None:
        from types import SimpleNamespace

        job = self._plain()
        flow_default = SimpleNamespace(
            where_expr=None, placement_wait_ms=None, pool="flowpool"
        )
        assert job._effective_placement(None, None, flow_default)[3] == "flowpool"
        assert job._effective_placement(None, None, flow_default, None, "call")[3] == "call"

    def test_pool_name_collides_with_needs_key(self) -> None:
        from actant import task

        with pytest.raises(ValueError, match="collides"):
            @task(needs={"gpu": 2}, pool="gpu")
            def job(x: int) -> int:
                return x

            job._effective_placement(None, None, None)


class TestWithVariant:
    """``Task.with_``：共享函数体、独立静态配置；未提供的参数沿用原值。"""

    @staticmethod
    def _task():
        from actant import task

        @task(name="variant-base", where=_gpu_a100, needs={"gpu": 1}, retries=2)
        def job(x: int) -> int:
            return x * 2

        return job

    def test_variant_overrides_only_given_fields(self) -> None:
        job = self._task()
        variant = job.with_(name="variant-cpu", where=_zone_us)

        assert variant is not job
        assert variant.name == "variant-cpu"
        assert variant.where_expr == compile_placement(_zone_us)
        assert variant.needs == {"gpu": 1}, "未提供的 needs 沿用原值"
        assert variant.__call__(3) == 6, "变体共享同一函数体"
        # 原任务不受影响。
        assert job.name == "variant-base"
        assert job.where_expr == compile_placement(_gpu_a100)

    def test_explicit_none_clears_inherited_placement(self) -> None:
        job = self._task()
        cleared = job.with_(where=None, needs=None)

        assert cleared.where_expr is None
        assert cleared.needs is None
        assert job.where_expr == compile_placement(_gpu_a100), "清空只作用于变体"

    def test_variant_inherits_name_by_default(self) -> None:
        job = self._task()
        assert job.with_(retries=0).name == "variant-base"
        assert job.with_(name=None).name.endswith(".job"), "显式 None 回落到默认派生名"

    def test_variant_rejects_invalid_placement(self) -> None:
        job = self._task()
        with pytest.raises(ValueError, match="invalid placement"):
            job.with_(where=[["bogus", ["label", "x"]]])


class TestReservedNames:
    def test_submit_path_keywords_are_reserved(self) -> None:
        from actant._internal.placement import REPLACEMENT_FORBIDDEN

        assert sorted(REPLACEMENT_FORBIDDEN) == [
            "idempotency_key",
            "needs",
            "placement_wait_ms",
            "pool",
            "target",
            "target_endpoint",
            "where",
        ]

        def bad(idempotency_key: str) -> str:
            return idempotency_key

        with pytest.raises(TypeError, match="保留关键字"):
            validate_task_params(bad)

        def bad_target(target: str) -> str:
            return target

        with pytest.raises(TypeError, match="保留关键字"):
            validate_task_params(bad_target)


class TestDictForm:
    """字典简写只描述标签：与节点属性同名时必须拒绝，而不是静默换义。"""

    def test_labels_only(self) -> None:
        assert _compile({"gpu": "a100"}) == ["=", ["label", "gpu"], "a100"]
        assert _compile({"gpu": ["a100", "h100"]}) == [
            "in",
            ["label", "gpu"],
            ["a100", "h100"],
        ]

    def test_node_attributes_rejected(self) -> None:
        # ``n.os`` 读的是节点属性；字典键若被当成标签，条件永远不成立，
        # 只能等到 starvation 超时才暴露。别名（如 ``node_id``）同样拒绝。
        for key in _NODE_ATTRS:
            with pytest.raises(TypeError, match="节点属性"):
                compile_placement({key: "x"})

    def test_empty_mapping_is_unconditional_but_empty_sequence_is_not(self) -> None:
        assert compile_placement({}) is None
        with pytest.raises(ValueError, match="empty list"):
            compile_placement([])


class TestNodeAttributeTable:
    def test_every_attribute_is_readable_with_declared_type(self) -> None:
        """``_NODE_ATTRS`` 的每个 Python 名都必须是 ``NodeView`` 上的同型属性。

        否则编译出的条件无法直接调用复算（Rust 侧新增节点属性时会立刻暴露）。
        """
        view = NodeView(node_id="n1")
        expected = {"text": str, "number": int, "bool": bool}
        for name, (_wire, ty) in _NODE_ATTRS.items():
            assert isinstance(getattr(view, name), expected[ty]), (name, ty)

    def test_node_view_field_aliases_compile_to_node_attrs(self) -> None:
        """``node_id`` / ``available_slots`` 与 ``id`` / ``slots`` 同义。

        它们是 NodeView 的真实字段；若按标签键编译，比较会类型报错、
        真值判断会静默恒假。
        """
        assert compile_placement(lambda n: n.node_id == "n1") == [
            "=",
            ["node", "id"],
            "n1",
        ]
        assert compile_placement(lambda n: n.available_slots > 0) == [
            ">",
            ["node", "slots"],
            0,
        ]


_FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "placement_parity.json"


class TestCrossLanguageParity:
    """与 Rust 共用一份 fixture：节点属性表与算子集合必须两侧同时接受。

    Python 编译器单独维护 ``_NODE_ATTRS`` / 算子分支，Rust 求值器单独维护
    ``NodeAttr`` / ``OPERATORS``；两侧只在 wire 数据上对齐。fixture 是唯一
    共享事实源，任一侧增删而另一侧未跟上时对应测试直接失败。
    """

    @staticmethod
    def _fixture() -> dict[str, Any]:
        return json.loads(_FIXTURE.read_text(encoding="utf-8"))

    def test_node_attr_table_matches_fixture(self) -> None:
        rows = self._fixture()["node_attrs"]
        assert {row["alias"]: (row["wire"], row["ty"]) for row in rows} == _NODE_ATTRS
        for row in rows:
            # 每个属性都要能被两侧共同接受的 wire 形状编译。
            assert compile_placement(["=", ["node", row["wire"]], row["value"]]) == [
                "=",
                ["node", row["wire"]],
                row["value"],
            ]

    def test_shared_expressions_compile(self) -> None:
        for expression in self._fixture()["expressions"]:
            assert compile_placement(expression) == expression


class TestSemanticsSafety:
    """标签是字符串：序比较必须编译期拒绝，避免字典序静默误导。"""

    def test_label_ordinal_rejected(self) -> None:
        with pytest.raises(ValueError, match="lexicographically"):
            compile_placement(["<", ["label", "gpu_count"], "4"])
        with pytest.raises(ValueError, match="lexicographically"):
            compile_placement(lambda n: n.gpu_count >= "4")

    def test_numeric_readers_keep_ordinal(self) -> None:
        assert compile_placement(["<=", ["resource", "gpu"], 4]) == [
            "<=",
            ["resource", "gpu"],
            4,
        ]
        assert compile_placement(lambda n: n.slots >= 2) == [
            ">=",
            ["node", "slots"],
            2,
        ]


class TestPlacementWait:
    """``placement_wait_ms``：调用点 > 任务默认 > flow 默认；0 是不设上限。"""

    @staticmethod
    def _task(**kwargs: Any):
        from actant import task

        @task(**kwargs)
        def job(x: int) -> int:
            return x

        return job

    def test_task_default_and_zero_are_distinct(self) -> None:
        job = self._task(placement_wait_ms=1_500)
        assert job.placement_wait_ms == 1_500
        assert job._effective_placement(None, None, None)[2] == 1_500
        # 0 是显式"不设上限"，不能被当作未给出而回落。
        assert job._effective_placement(None, None, None, 0)[2] == 0

    def test_flow_default_inherited_when_task_has_none(self) -> None:
        from types import SimpleNamespace

        job = self._task()
        flow_default = SimpleNamespace(where_expr=None, placement_wait_ms=5_000)
        assert job._effective_placement(None, None, flow_default)[2] == 5_000
        # 任务级默认优先于 flow 默认。
        own = self._task(placement_wait_ms=200)
        assert own._effective_placement(None, None, flow_default)[2] == 200

    def test_with_variant_inherits_and_overrides(self) -> None:
        job = self._task(placement_wait_ms=1_000)
        assert job.with_().placement_wait_ms == 1_000
        assert job.with_(placement_wait_ms=0).placement_wait_ms == 0
        assert job.with_(placement_wait_ms=None).placement_wait_ms is None

    def test_negative_rejected_at_decoration(self) -> None:
        with pytest.raises(ValueError, match="non-negative"):
            self._task(placement_wait_ms=-1)
        job = self._task()
        with pytest.raises(ValueError, match="non-negative"):
            job._effective_placement(None, None, None, -1)

