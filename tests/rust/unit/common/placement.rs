//! placement 模块单元测试：编译校验、类型检查、求值语义、glob 与 needs 差值。

use std::collections::BTreeMap;

use crate::common::config::NodeRole;
use crate::common::placement::{
    claims_shortfall, compile, eval, glob_match, render, Placement, PlacementView,
    PLACEMENT_MAX_CLAIM_KEYS, PLACEMENT_MAX_NODES, PLACEMENT_MAX_STR,
};

fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn resources(pairs: &[(&str, u32)]) -> BTreeMap<String, u32> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

fn view<'a>(
    node_id: &'a str,
    labels: &'a BTreeMap<String, String>,
    resources: &'a BTreeMap<String, u32>,
) -> PlacementView<'a> {
    PlacementView {
        node_id,
        role: NodeRole::Both,
        draining: false,
        available_slots: 4,
        max_slots: 8,
        os: "linux",
        arch: "aarch64",
        labels,
        resources,
    }
}

fn s(v: i64) -> crate::common::placement::Sexp {
    crate::common::placement::Sexp::Int(v)
}

use crate::common::placement::Sexp;

fn l(items: Vec<Sexp>) -> Sexp {
    Sexp::List(items)
}

fn str_(v: &str) -> Sexp {
    Sexp::Str(v.to_string())
}

fn label(key: &str) -> Sexp {
    l(vec![str_("label"), str_(key)])
}

#[test]
fn equality_and_presence_readers() {
    let ls = labels(&[("gpu", "a100"), ("ssd", "")]);
    let rs = resources(&[]);
    let v = view("n1", &ls, &rs);

    let cases: Vec<(Sexp, bool)> = vec![
        (l(vec![str_("="), label("gpu"), str_("a100")]), true),
        (l(vec![str_("="), label("gpu"), str_("h100")]), false),
        // 缺失标签读作空串。
        (l(vec![str_("="), label("pool"), str_("")]), true),
        // 非空判定：空值标签与缺失标签都读作 ""。
        (l(vec![str_("!="), label("ssd"), str_("")]), false),
        (l(vec![str_("!="), label("gpu"), str_("")]), true),
        (l(vec![str_("!="), label("missing"), str_("")]), false),
        // not / and / or。缺失读作 ""，(= missing "") 成立，not 后为假。
        (
            l(vec![
                str_("not"),
                l(vec![str_("="), label("missing"), str_("")]),
            ]),
            false,
        ),
        (
            l(vec![
                str_("and"),
                l(vec![str_("="), label("gpu"), str_("a100")]),
                l(vec![str_("!="), label("ssd"), str_("")]),
            ]),
            false,
        ),
        (
            l(vec![
                str_("or"),
                l(vec![str_("="), label("gpu"), str_("h100")]),
                l(vec![str_("="), label("pool"), str_("x")]),
            ]),
            false,
        ),
    ];
    for (expr, expected) in cases {
        let compiled = compile(&expr).unwrap_or_else(|e| panic!("compile failed: {e}"));
        assert_eq!(eval(&compiled, &v), expected, "expr: {}", render(&expr));
    }
}

#[test]
fn in_notin_and_numeric_compare() {
    let ls = labels(&[("gpu", "h100"), ("zone", "us-east-2")]);
    let rs = resources(&[("gpu", 2), ("vram", 80)]);
    let v = view("n1", &ls, &rs);

    assert!(eval(
        &compile(&l(vec![
            str_("in"),
            label("gpu"),
            l(vec![str_("a100"), str_("h100")])
        ]))
        .unwrap(),
        &v
    ));
    assert!(!eval(
        &compile(&l(vec![str_("in"), label("gpu"), l(vec![str_("a100")])])).unwrap(),
        &v
    ));
    assert!(eval(
        &compile(&l(vec![str_("notin"), label("gpu"), l(vec![str_("a100")])])).unwrap(),
        &v
    ));
    // 数值比较走资源读取器。
    assert!(eval(
        &compile(&l(vec![str_(">="), label_of("resource", "gpu"), s(1)])).unwrap(),
        &v
    ));
    assert!(!eval(
        &compile(&l(vec![str_(">="), label_of("resource", "vram"), s(96)])).unwrap(),
        &v
    ));
    // 文本字典序比较（节点属性，非标签；标签的序比较已在编译期拒绝）。
    assert!(eval(
        &compile(&l(vec![str_("<"), label_of("node", "id"), str_("zzz")])).unwrap(),
        &v
    ));
    // 节点属性读取器。
    assert!(eval(
        &compile(&l(vec![
            str_("="),
            label_of("node", "arch"),
            str_("aarch64")
        ]))
        .unwrap(),
        &v
    ));
    assert!(eval(
        &compile(&l(vec![str_("="), label_of("node", "role"), str_("both")])).unwrap(),
        &v
    ));
    assert!(eval(
        &compile(&l(vec![
            str_("!="),
            label_of("node", "draining"),
            Sexp::Bool(true)
        ]))
        .unwrap(),
        &v
    ));
    assert!(eval(
        &compile(&l(vec![str_(">"), label_of("node", "slots"), s(0)])).unwrap(),
        &v
    ));
}

fn label_of(kind: &str, key: &str) -> Sexp {
    l(vec![str_(kind), str_(key)])
}

#[test]
fn glob_patterns() {
    let ls = labels(&[("zone", "us-east-1"), ("gpu", "a100")]);
    let rs = resources(&[]);
    let v = view("worker-7", &ls, &rs);

    for (pattern, expected) in [
        ("us-*", true),
        ("us-east-?", true),
        ("us-east", false),
        ("eu-*", false),
        ("*", true),
        ("a10*", false),
    ] {
        assert_eq!(
            eval(
                &compile(&l(vec![str_("glob"), label("zone"), str_(pattern)])).unwrap(),
                &v
            ),
            expected,
            "zone glob {pattern}"
        );
    }
    // node.id 上的 glob。
    assert!(eval(
        &compile(&l(vec![
            str_("glob"),
            label_of("node", "id"),
            str_("worker-*")
        ]))
        .unwrap(),
        &v
    ));
    // 转义与字面量。
    assert!(glob(r"a\*b", "a*b"));
    assert!(!glob(r"a\*b", "axb"));
    assert!(glob("a?c", "abc"));
    assert!(!glob("a?c", "abbc"));
    assert!(glob("*b*c", "aabbbc"));
    // 多星回溯。
    assert!(glob("*a*a*a", "xaxaxaxa"));
    assert!(!glob("*a*a*a", "xaxax"));
}

/// 测试侧把字符串模式转成编译期形态（生产路径直接用 `&[char]`）。
fn glob(pattern: &str, text: &str) -> bool {
    let compiled: Vec<char> = pattern.chars().collect();
    glob_match(&compiled, text)
}

#[test]
fn compile_rejects_bad_trees() {
    let cases: Vec<Sexp> = vec![
        // 未知算子（字面量列表不在 in 右侧）。
        l(vec![str_("frobnicate"), label("gpu")]),
        // 参数个数错误。
        l(vec![str_("="), label("gpu")]),
        l(vec![str_("not")]),
        // label 键缺失。
        l(vec![str_("label")]),
        // 类型不一致的比较。
        l(vec![str_("="), label("gpu"), s(100)]),
        l(vec![str_(">="), label("gpu"), s(1)]),
        // 布尔不支持排序。
        l(vec![
            str_("<"),
            label_of("node", "draining"),
            Sexp::Bool(true),
        ]),
        // in 右侧不是字面量列表 / 为空 / 类型不齐。
        l(vec![str_("in"), label("gpu"), str_("a100")]),
        l(vec![str_("in"), label("gpu"), l(vec![])]),
        l(vec![str_("in"), label("gpu"), l(vec![s(1)])]),
        l(vec![str_("in"), label("gpu"), l(vec![str_("a"), s(1)])]),
        // in 不作用于布尔。
        l(vec![
            str_("in"),
            label_of("node", "draining"),
            l(vec![Sexp::Bool(true)]),
        ]),
        // glob 含字符类。
        l(vec![str_("glob"), label("gpu"), str_("a10[0-9]")]),
        // 未知 node 属性。
        l(vec![str_("node"), str_("flavor")]),
        // 嵌套过深。
        deep(20),
    ];
    for expr in cases {
        assert!(
            compile(&expr).is_err(),
            "expected compile failure for: {}",
            render(&expr)
        );
    }
}

fn deep(n: usize) -> Sexp {
    // 叶子是布尔比较；`not` 可叠加任意表达式，这里只为构造深度。
    let mut expr = l(vec![str_("="), label("gpu"), str_("a100")]);
    for _ in 0..n {
        expr = l(vec![str_("not"), expr]);
    }
    expr
}

#[test]
fn node_limit_enforced() {
    // 64 个 and 操作数（65 节点）超限。
    let mut operands = Vec::new();
    for _ in 0..PLACEMENT_MAX_NODES {
        operands.push(label("gpu"));
    }
    let expr = l(vec![str_("and")]
        .into_iter()
        .chain(operands)
        .collect::<Vec<_>>());
    assert!(compile(&expr).is_err());
    // 深度 16（17 层）超限。
    assert!(compile(&deep(17)).is_err());
    // 深度 16 恰好合法。
    let shallow = compile(&deep(15));
    assert!(shallow.is_ok(), "deep(15) failed unexpectedly: {shallow:?}");
}

#[test]
fn ordinal_comparison_on_label_is_rejected() {
    // 标签是文本：字典序（"10" < "4"）与数值序的静默差异必须在编译期拦下。
    let label_ordinal = l(vec![str_("<"), label("gpu_count"), str_("4")]);
    let err = compile(&label_ordinal).unwrap_err().to_string();
    assert!(err.contains("lexicographically"), "{err}");

    let two_labels = l(vec![str_(">="), label("zone"), label("region")]);
    assert!(compile(&two_labels).is_err());

    // 数值读取器 / 节点属性仍支持序比较。
    assert!(compile(&l(vec![
        str_(">="),
        l(vec![str_("node"), str_("slots")]),
        s(2)
    ]))
    .is_ok());
    assert!(compile(&l(vec![
        str_("<="),
        l(vec![str_("resource"), str_("gpu")]),
        s(2)
    ]))
    .is_ok());
    // 标签的等值 / 集合匹配不受影响。
    assert!(compile(&l(vec![str_("="), label("gpu"), str_("a100")])).is_ok());
    assert!(compile(&l(vec![
        str_("in"),
        label("gpu"),
        l(vec![str_("a100"), str_("h100")])
    ]))
    .is_ok());
}

#[test]
fn claims_shortfall_reports_first_missing_key() {
    let have = resources(&[("gpu", 1), ("license", 0)]);
    // 满足。
    assert!(claims_shortfall(&claim(&[("gpu", 1)]), &have).is_none());
    // 单键缺口（节点已声明该配额键）。
    let f = claims_shortfall(&claim(&[("gpu", 2)]), &have).unwrap();
    assert_eq!(f.key, "gpu");
    assert_eq!((f.need, f.available), (2, 1));
    assert!(f.declared, "gpu 是已声明键，应标记 declared");
    assert!(f.render().contains("1 available"), "{}", f.render());
    // 缺失键：可与「已用尽」区分（否则拼错键名要等满 starvation）。
    let f = claims_shortfall(&claim(&[("tpu", 1)]), &have).unwrap();
    assert_eq!(f.available, 0);
    assert!(!f.declared, "未声明键必须标记 declared=false");
    assert!(f.render().contains("not declared"), "{}", f.render());
    // 已声明但剩余为 0：declared=true，文案给可用量。
    let f = claims_shortfall(&claim(&[("license", 1)]), &have).unwrap();
    assert!(f.declared);
    assert_eq!(f.available, 0);
    assert!(f.render().contains("0 available"), "{}", f.render());
    // 多键取第一个不满足项。
    let f = claims_shortfall(&claim(&[("gpu", 1), ("license", 1)]), &have).unwrap();
    assert_eq!(f.key, "license");
    // 空申请恒满足。
    assert!(claims_shortfall(&BTreeMap::new(), &have).is_none());
}

fn claim(pairs: &[(&str, u32)]) -> BTreeMap<String, u32> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

#[test]
fn placement_validate_claim_enforces_limits() {
    let ok = Placement {
        claim: claim(&[("gpu", 1)]),
        ..Placement::default()
    };
    assert!(ok.validate_claim().is_ok());

    let zero = Placement {
        claim: claim(&[("gpu", 0)]),
        ..Placement::default()
    };
    assert!(zero.validate_claim().is_err());

    let mut many = Placement::default();
    for i in 0..=PLACEMENT_MAX_CLAIM_KEYS {
        many.claim.insert(format!("r{i}"), 1);
    }
    assert!(many.validate_claim().is_err());

    // 空键永远不会匹配任何节点：拒绝，而不是静默饥饿到超时。
    let empty_key = Placement {
        claim: claim(&[("", 1)]),
        ..Placement::default()
    };
    assert!(empty_key.validate_claim().is_err());

    // 键长上限由 Rust 拥有（Python 侧只做形态归一）。
    let long_key = Placement {
        claim: claim(&[("k".repeat(PLACEMENT_MAX_STR + 1).as_str(), 1)]),
        ..Placement::default()
    };
    assert!(long_key.validate_claim().is_err());
}

#[test]
fn render_compact_form() {
    let expr = l(vec![
        str_("and"),
        l(vec![str_("glob"), label("zone"), str_("us-*")]),
        l(vec![
            str_("not"),
            l(vec![str_("="), label("pool"), str_("gpu spot")]),
        ]),
    ]);
    let rendered = render(&expr);
    assert_eq!(
        rendered,
        r#"(and (glob (label zone) us-*) (not (= (label pool) "gpu spot")))"#
    );
}

#[test]
fn sexp_survives_postcard_round_trip() {
    use crate::common::serialization::{decode_postcard, encode_postcard};
    let placement = Placement {
        require: Some(l(vec![
            str_("and"),
            l(vec![
                str_("in"),
                label("gpu"),
                l(vec![str_("a100"), str_("h100")]),
            ]),
            l(vec![str_("<="), label_of("resource", "gpu"), s(1)]),
        ])),
        claim: claim(&[("gpu", 1)]),
        wait_timeout_ms: None,
    };
    let bytes = encode_postcard(&placement).unwrap();
    let back: Placement = decode_postcard(&bytes).unwrap();
    assert_eq!(back, placement);
}

#[test]
fn truthiness_at_boolean_positions_is_python_truth() {
    // 布尔位置（顶层 / and / or / not 的操作数）按 Python 真值求值：
    // 文本非空、数值非零。真值只在这一处定义——编译器不再把操作数改写成
    // `!= ""` / `> 0`，所以手写嵌套列表与 callable 编译出同一棵树。
    let none_labels = labels(&[]);
    let some_labels = labels(&[("gpu", "a100")]);
    let none_resources = resources(&[]);
    let some_resources = resources(&[("gpu", 2)]);

    let text = compile(&label("gpu")).unwrap();
    assert!(!eval(&text, &view("n", &none_labels, &none_resources)));
    assert!(eval(&text, &view("n", &some_labels, &none_resources)));

    let num = compile(&label_of("resource", "gpu")).unwrap();
    assert!(!eval(&num, &view("n", &none_labels, &none_resources)));
    assert!(eval(&num, &view("n", &none_labels, &some_resources)));

    // `not` 作用于文本读取器：空串为假，取反后为真。
    let not_text = compile(&l(vec![str_("not"), label("gpu")])).unwrap();
    assert!(eval(&not_text, &view("n", &none_labels, &none_resources)));
    assert!(!eval(&not_text, &view("n", &some_labels, &none_resources)));

    // `and` 的操作数可以是裸读取器（与 `n.gpu and n.zone` 同一语义）。
    let both = compile(&l(vec![str_("and"), label("gpu"), label("zone")])).unwrap();
    let gpu_only = labels(&[("gpu", "a100")]);
    assert!(!eval(&both, &view("n", &gpu_only, &none_resources)));
    let both_set = labels(&[("gpu", "a100"), ("zone", "us")]);
    assert!(eval(&both, &view("n", &both_set, &none_resources)));

    // 负数字面量的真值按 Python 语义（非零即真），不是 `> 0`。
    assert!(eval(
        &compile(&Sexp::Int(-1)).unwrap(),
        &view("n", &none_labels, &none_resources)
    ));
}

#[test]
fn compile_errors_carry_a_location_path() {
    // 同一个算子在表达式里出现多次时，只报算子名无法定位是哪一处。
    let expr = l(vec![
        str_("and"),
        l(vec![str_("="), label("gpu"), str_("a100")]),
        l(vec![str_("label"), str_("zone"), str_("region")]),
    ]);
    let err = compile(&expr).unwrap_err().to_string();
    assert!(err.contains("label expects 1 operand(s), got 2"), "{err}");
    assert!(err.contains("[at where.and[2].label]"), "{err}");

    // 顶层算子的错误定位到 `where` 本身。
    let err = compile(&l(vec![str_("="), label("gpu")]))
        .unwrap_err()
        .to_string();
    assert!(err.contains("[at where.=]"), "{err}");
}

#[test]
fn placement_survives_rkyv_round_trip() {
    // `Sexp::List` 用 omit_bounds + 手写 serde，归档布局是最容易在后续改字段时
    // 静默破坏存档的形状；快照恢复依赖这条路径，往返与字节稳定性都要锁住。
    let original = Placement {
        require: Some(l(vec![
            str_("and"),
            l(vec![
                str_("in"),
                label("gpu"),
                l(vec![str_("a100"), str_("h100")]),
            ]),
            l(vec![str_("glob"), label_of("node", "os"), str_("lin*")]),
            l(vec![
                str_("not"),
                l(vec![
                    str_("="),
                    label_of("node", "draining"),
                    Sexp::Bool(true),
                ]),
            ]),
        ])),
        claim: claim(&[("gpu", 2)]),
        wait_timeout_ms: None,
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&original).unwrap();
    let decoded: Placement = rkyv::from_bytes::<Placement, rkyv::rancor::Error>(&bytes).unwrap();
    assert_eq!(decoded, original);
    let again = rkyv::to_bytes::<rkyv::rancor::Error>(&original).unwrap();
    assert_eq!(bytes.as_slice(), again.as_slice());
}

/// 共享 fixture（与 `tests/python/unit/test_placement.py` 同一份）。
///
/// Python 编译器与 Rust 求值器各自维护属性/算子清单，只靠 wire 数据对齐；
/// 用同一份文件锁定两侧都必须接受的形状，单侧增删时另一个语言直接失败。
const PARITY_FIXTURE: &str = include_str!("../../../fixtures/placement_parity.json");

fn sexp_from_json(value: &serde_json::Value) -> Sexp {
    match value {
        serde_json::Value::String(text) => str_(text),
        serde_json::Value::Bool(flag) => Sexp::Bool(*flag),
        serde_json::Value::Number(number) => {
            Sexp::Int(number.as_i64().expect("fixture ints fit in i64"))
        }
        serde_json::Value::Array(items) => l(items.iter().map(sexp_from_json).collect()),
        other => panic!("unsupported fixture value: {other}"),
    }
}

#[test]
fn shared_fixture_is_accepted_by_the_rust_compiler() {
    let fixture: serde_json::Value =
        serde_json::from_str(PARITY_FIXTURE).expect("parity fixture is valid JSON");

    // 节点属性：每个 alias 的 wire 键必须被 `node` 读取器识别，且与声明的
    // 类型一致（类型不符时 compile 会拒绝）。
    let attrs = fixture["node_attrs"]
        .as_array()
        .expect("node_attrs is an array");
    assert!(!attrs.is_empty(), "fixture must cover node attributes");
    for row in attrs {
        let wire = row["wire"].as_str().expect("wire is a string");
        let expr = l(vec![
            str_("="),
            l(vec![str_("node"), str_(wire)]),
            sexp_from_json(&row["value"]),
        ]);
        compile(&expr)
            .unwrap_or_else(|error| panic!("fixture node attr {wire:?} must compile: {error}"));
    }

    // 表达式：两侧都必须接受同一棵 s-表达式。
    let expressions = fixture["expressions"]
        .as_array()
        .expect("expressions is an array");
    assert!(!expressions.is_empty(), "fixture must cover operators");
    for expression in expressions {
        let sexp = sexp_from_json(expression);
        compile(&sexp).unwrap_or_else(|error| {
            panic!("fixture expression {} must compile: {error}", render(&sexp))
        });
    }
}
