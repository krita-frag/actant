//! 任务放置：`where` 条件与 `needs` 资源声明的统一表示与求值。
//!
//! ## 表示
//!
//! `where` 是一棵 s-表达式（[`Sexp`]），是**唯一的**线上表示：宿主侧绑定层
//! 在任务提交边界把它构造出来（构造方式属于宿主语义，核心不感知——Python
//! 封装层与 Rust 嵌入方各自产出同一形状的数据），wire / journal / 调试输出 /
//! 各语言嵌入方使用的都是同一份嵌套列表数据。列表首元素是字符串形式的算子名，
//! 其余按位置为操作数：
//!
//! ```text
//! ["and", ["glob", ["label", "zone"], "us-*"], ["=", ["label", "gpu"], "a100"]]
//! ["in", ["label", "gpu"], ["a100", "h100"]]
//! ["not", ["=", ["node", "draining"], true]]
//! ```
//!
//! 算子分三组：
//! - 读取：`label`（标签值，缺失为 `""`）、`resource`（命名资源剩余量，
//!   缺失为 `0`）、`node`（`id` / `os` / `arch` / `role` / `draining` /
//!   `slots` / `max-slots`）；
//! - 比较：`=` `!=` `in` `notin` `<` `<=` `>` `>=` `glob`；
//! - 组合：`and`（≥2）`or`（≥2）`not`（1）。
//!
//! 除列表首元素外，字符串一律是字面量；仅当列表首元素是已知算子名时该列表
//! 才是算子调用，否则视为字面量列表（只允许作 `in` / `notin` 右操作数）。
//! 这消除了"算子名 vs 字面量"的歧义：字面量列表首元素不可能同时是算子。
//!
//! ## 编译与求值
//!
//! 线上传输与持久化的只有 [`Sexp`]；进入求值路径（路由过滤、执行节点准入）
//! 前经 [`compile`] 编译为类型化树 [`Expr`]——编译期同时完成结构校验
//! （算子名、参数个数、字面量类型、深度/规模上限）与类型检查（如
//! `=` 两侧必须是同类：标签是文本、资源是数值），非法树在提交边界即报错，
//! 不进入热路径。求值（[`eval`]）是节点视图上的全函数：线性、无回溯、必终止。
//!
//! `needs` 是命名资源申请（[`Placement::claim`]），与 `where` 严格分离：
//! 申请要在执行节点**原子扣减**（带副作用），表达式只读。
//!
//! ## 语义边界
//!
//! - `glob` 模式只支持 `*`（任意串）、`?`（单字符）、`\x`（字面量转义），
//!   逐字符大小写敏感匹配；**不支持字符类 `[...]`**，含 `[` 的模式编译期拒绝
//!   ——核心刻意收窄语法，使求值行为不依赖任何宿主侧匹配原语的方言差异。
//! - `<` 族比较：两侧同为数值时按数值比较，同为文本时按字典序；编译期
//!   强制两侧类型一致。
//! - 本模块不做"语义标签"解释：`zone` / `gpu` 都只是键名（见
//!   `docs/architecture/framework-contract.md` 「语义中性通用原语」）。

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;

use rkyv::Archive;
use serde::de::{self, EnumAccess, VariantAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

use crate::common::config::NodeRole;

/// 表达式规模上限：深度。
pub const PLACEMENT_MAX_DEPTH: usize = 16;
/// 表达式规模上限：节点总数。
pub const PLACEMENT_MAX_NODES: usize = 64;
/// 表达式规模上限：单个字符串字面量 / 键名 / 模式长度（字节）。
pub const PLACEMENT_MAX_STR: usize = 128;
/// 表达式规模上限：字面量列表长度。
pub const PLACEMENT_MAX_LIST: usize = 32;
/// `needs` 上限：键数（含 Python 层注入的执行池选择键）。
pub const PLACEMENT_MAX_CLAIM_KEYS: usize = 12;
/// `needs` 下限：单项申请量（至少占 1 个单元）。
pub const PLACEMENT_MIN_CLAIM: u32 = 1;

/// s-表达式：`where` 条件的唯一线上表示。
///
/// serde 实现是手写的变体索引编码（u8 判别值 + 载荷，与 postcard 外部标签
/// 枚举二进制一致）：postcard 不支持任何带"标识符"的枚举标签形式（内部/
/// 相邻/无标签都会走 `deserialize_identifier` → WontImplement）。递归经
/// ArchivedVec 的 RelPtr 间接，rkyv derive 配方见下方属性。
#[derive(Debug, Clone, PartialEq, Eq, Archive, rkyv::Serialize, rkyv::Deserialize)]
// 递归类型（`List(Vec<Sexp>)`）的 derive 配方（见 rkyv json_like_schema 示例）：
// `omit_bounds` 断开自动 bound 的求解环后，需手动补回容器所需的
// 非递归 bound，否则 Writer / Allocator / ArchiveContext 缺失。
#[rkyv(serialize_bounds(
    __S: rkyv::ser::Writer + rkyv::ser::Allocator,
    __S::Error: rkyv::rancor::Source,
))]
#[rkyv(deserialize_bounds(__D::Error: rkyv::rancor::Source))]
#[rkyv(bytecheck(bounds(__C: rkyv::validation::ArchiveContext)))]
pub enum Sexp {
    /// 算子调用（首元素为算子名）或字面量列表（仅作 `in` / `notin` 右操作数）。
    ///
    /// 递归字段：归档布局经 ArchivedVec 的 RelPtr 间接展开，derive 自动添加的
    /// `Vec<Sexp>: Archive` bound 会造成求解环，`omit_bounds` 断开。
    List(#[rkyv(omit_bounds)] Vec<Sexp>),
    /// 字符串：算子名、键名、模式或文本字面量（按位置解释）。
    Str(String),
    /// 整数字面量。
    Int(i64),
    /// 布尔字面量。
    Bool(bool),
}

impl Serialize for Sexp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Sexp::List(items) => serializer.serialize_newtype_variant("Sexp", 0, "List", items),
            Sexp::Str(s) => serializer.serialize_newtype_variant("Sexp", 1, "Str", s),
            Sexp::Int(v) => serializer.serialize_newtype_variant("Sexp", 2, "Int", v),
            Sexp::Bool(v) => serializer.serialize_newtype_variant("Sexp", 3, "Bool", v),
        }
    }
}

impl<'de> Deserialize<'de> for Sexp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        const VARIANTS: &[&str] = &["list", "str", "int", "bool"];
        deserializer.deserialize_enum("Sexp", VARIANTS, SexpVisitor)
    }
}

struct SexpVisitor;

impl<'de> Visitor<'de> for SexpVisitor {
    type Value = Sexp;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("s-expression (list | str | int | bool)")
    }

    fn visit_enum<A: EnumAccess<'de>>(self, access: A) -> Result<Self::Value, A::Error> {
        // 变体索引类型固定为 u32：postcard 的变体标签是 varint u32，
        // 该类型选择与非自描述格式对齐；自描述格式同样接受数值标签。
        let (index, variant) = access.variant::<u32>()?;
        match index {
            0 => variant.newtype_variant().map(Sexp::List),
            1 => variant.newtype_variant().map(Sexp::Str),
            2 => variant.newtype_variant().map(Sexp::Int),
            3 => variant.newtype_variant().map(Sexp::Bool),
            other => Err(de::Error::invalid_value(
                de::Unexpected::Unsigned(u64::from(other)),
                &"variant index 0..=3",
            )),
        }
    }
}

/// 任务放置声明：`where` 硬约束 + `needs` 资源申请。
///
/// 空放置（`require: None` 且 `claim: 空`）对任意可执行节点成立。
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
#[rkyv(bytecheck())]
pub struct Placement {
    /// 硬约束表达式；`None` 表示无条件。
    #[serde(default)]
    pub require: Option<Sexp>,
    /// 命名资源申请（键 → 数量），在执行节点本地原子扣减。
    #[serde(default)]
    pub claim: BTreeMap<String, u32>,
    /// 放置等待上限（毫秒），覆盖 Worker 全局 `starvation_timeout_ms`。
    ///
    /// - `None`：继承 Worker 配置（默认 30s）；
    /// - `Some(0)`：不设上限（任务可持续等待配额）；
    /// - `Some(ms)`：本任务等待 `ms` 后仍未放置成功即失败。
    ///
    /// 放在 `Placement` 而非 `TaskDefinition`：放置声明已随 `TaskDefinition`
    /// 与 `DagNode` 走 wire/rkyv，并参与 flow 重放指纹，天然获得跨节点传递
    /// 与重放一致性，无需在两处新增字段与两处指纹。
    #[serde(default)]
    pub wait_timeout_ms: Option<u64>,
}

impl Placement {
    /// 校验 `needs` 声明的规模与取值。
    pub fn validate_claim(&self) -> Result<(), PlacementError> {
        if self.claim.len() > PLACEMENT_MAX_CLAIM_KEYS {
            return Err(PlacementError(format!(
                "needs declares {} keys, limit is {PLACEMENT_MAX_CLAIM_KEYS}",
                self.claim.len()
            )));
        }
        for (key, amount) in &self.claim {
            if key.is_empty() {
                return Err(PlacementError(
                    "needs key must not be empty (an empty key never matches a node)".into(),
                ));
            }
            check_str(key, "needs key").map_err(PlacementError)?;
            if *amount < PLACEMENT_MIN_CLAIM {
                return Err(PlacementError(format!(
                    "needs {key:?} amount {amount} below minimum {PLACEMENT_MIN_CLAIM}"
                )));
            }
        }
        Ok(())
    }

    /// 以紧凑文本渲染（用于错误信息与 `why_pending`）。
    pub fn render(&self) -> String {
        match &self.require {
            Some(sexp) => render(sexp),
            None => String::from("true"),
        }
    }
}

/// 编译或校验失败。
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid placement: {0}")]
pub struct PlacementError(pub String);

impl From<PlacementError> for crate::common::ActantError {
    fn from(err: PlacementError) -> Self {
        crate::common::ActantError::Config(err.to_string())
    }
}

/// 编译期类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ty {
    Str,
    Int,
    Bool,
}

/// 类型化表达式：[`compile`] 的产物，只经 [`eval`] 求值。
///
/// 与 [`Sexp`] 一一对应，但结构合法性、算子名与操作数类型已在编译期定案，
/// 求值路径无分支失败可言。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    Label(String),
    Resource(String),
    NodeAttr(NodeAttr),
    Str(String),
    Int(i64),
    Bool(bool),
    /// `in` / `notin` 右操作数（元素类型已在编译期与左操作数对齐）。
    StrList(Vec<String>),
    IntList(Vec<i64>),
    Eq(Box<Expr>, Box<Expr>),
    Ne(Box<Expr>, Box<Expr>),
    In(Box<Expr>, Box<Expr>),
    NotIn(Box<Expr>, Box<Expr>),
    Lt(Box<Expr>, Box<Expr>),
    Le(Box<Expr>, Box<Expr>),
    Gt(Box<Expr>, Box<Expr>),
    Ge(Box<Expr>, Box<Expr>),
    /// `glob`：已按字符预编译的模式（求值期不再为 pattern 分配）。
    Glob(Box<Expr>, Vec<char>),
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
}

/// `node` 读取器支持的节点属性。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeAttr {
    Id,
    Os,
    Arch,
    Role,
    Draining,
    Slots,
    MaxSlots,
}

/// 求值所需的节点视图快照。
///
/// 路由侧由心跳候选构造，执行侧由本地状态构造；两侧用同一个 [`eval`]，
/// 判定不会漂移。
#[derive(Debug, Clone, Copy)]
pub struct PlacementView<'a> {
    pub node_id: &'a str,
    pub role: NodeRole,
    pub draining: bool,
    pub available_slots: u32,
    pub max_slots: u32,
    pub os: &'a str,
    pub arch: &'a str,
    pub labels: &'a BTreeMap<String, String>,
    pub resources: &'a BTreeMap<String, u32>,
}

/// 求值期的值：字符串一律借用（视图字段 / 表达式字面量），热路径不分配。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Val<'a> {
    Str(&'a str),
    Int(i64),
    Bool(bool),
}

/// 编译上下文：深度、节点计数（防止病态深树在入口逃逸）与出错位置。
struct CompileCx {
    depth: usize,
    nodes: usize,
    /// 当前节点的位置路径（`and[1].label` 形态），只用于错误文案。
    ///
    /// 同一个算子在表达式里可能出现多次，只报算子名无法区分是哪一处；
    /// 路径在进入子表达式时追加、返回时截断，错误在**产生处**就带上路径。
    path: String,
}

impl CompileCx {
    /// 构造带当前位置的错误（位置只在产生处附加，向上传播时不再叠加）。
    fn error(&self, message: impl Into<String>) -> PlacementError {
        PlacementError(format!("{} [at where{}]", message.into(), self.path))
    }

    /// 进入子表达式：追加一段路径，返回截断点供 [`Self::leave`] 还原。
    fn enter(&mut self, segment: &str) -> usize {
        let base = self.path.len();
        self.path.push_str(segment);
        base
    }

    fn leave(&mut self, base: usize) {
        self.path.truncate(base);
    }
}

fn check_str(s: &str, what: &str) -> Result<(), String> {
    if s.len() > PLACEMENT_MAX_STR {
        return Err(format!(
            "{what} is {} bytes, limit is {PLACEMENT_MAX_STR}: {s:?}",
            s.len()
        ));
    }
    Ok(())
}

/// 已知算子名。列表首元素匹配其中之一时该列表按算子调用编译，
/// 否则视为字面量列表。
const OPERATORS: &[&str] = &[
    "=", "!=", "in", "notin", "<", "<=", ">", ">=", "glob", "and", "or", "not", "label",
    "resource", "node",
];

fn parse_node_attr(cx: &CompileCx, s: &str) -> Result<NodeAttr, PlacementError> {
    match s {
        "id" => Ok(NodeAttr::Id),
        "os" => Ok(NodeAttr::Os),
        "arch" => Ok(NodeAttr::Arch),
        "role" => Ok(NodeAttr::Role),
        "draining" => Ok(NodeAttr::Draining),
        "slots" => Ok(NodeAttr::Slots),
        "max-slots" => Ok(NodeAttr::MaxSlots),
        other => Err(cx.error(format!(
            "unknown node attribute {other:?}: expected id / os / arch / role / \
             draining / slots / max-slots"
        ))),
    }
}

/// 编译 [`Sexp`] 为类型化表达式，同时完成结构校验与类型检查。
///
/// 布尔位置（顶层、`and` / `or` / `not` 的操作数）**不要求**操作数是布尔值：
/// 文本非空、数值非零按 Python 真值求值（见 [`eval`]），因此
/// `["not", ["label", "zone"]]` 与 `not n.zone` 是同一棵树。比较算子两侧
/// 的同类性仍在编译期检查——那是真正的类型错误，晚到求值期只会静默恒假。
pub fn compile(sexp: &Sexp) -> Result<Expr, PlacementError> {
    let mut cx = CompileCx {
        depth: 0,
        nodes: 0,
        path: String::new(),
    };
    compile_node(sexp, &mut cx)
}

fn compile_node(sexp: &Sexp, cx: &mut CompileCx) -> Result<Expr, PlacementError> {
    cx.nodes += 1;
    if cx.nodes > PLACEMENT_MAX_NODES {
        return Err(cx.error(format!("expression exceeds {PLACEMENT_MAX_NODES} nodes")));
    }
    if cx.depth > PLACEMENT_MAX_DEPTH {
        return Err(cx.error(format!("expression exceeds depth {PLACEMENT_MAX_DEPTH}")));
    }
    match sexp {
        Sexp::Str(s) => {
            check_str(s, "string literal").map_err(|m| cx.error(m))?;
            Ok(Expr::Str(s.clone()))
        }
        Sexp::Int(v) => Ok(Expr::Int(*v)),
        Sexp::Bool(v) => Ok(Expr::Bool(*v)),
        Sexp::List(items) => compile_list(items, cx),
    }
}

/// 编译列表：首元素是已知算子名时按调用编译，否则按字面量列表编译。
///
/// 字面量列表只在 `in` / `notin` 右操作数位置合法；该分支由 [`compile_in_rhs`]
/// 处理，走到这里即报错。
fn compile_list(items: &[Sexp], cx: &mut CompileCx) -> Result<Expr, PlacementError> {
    let Some(head) = items.first() else {
        return Err(cx.error("empty list is not a valid expression"));
    };
    let head_op = match head {
        Sexp::Str(op) if OPERATORS.contains(&op.as_str()) => Some(op.as_str()),
        _ => None,
    };
    let Some(op) = head_op else {
        return Err(cx.error(format!(
            "literal list is only valid as the right operand of in / notin: {}",
            render(&Sexp::List(items.to_vec()))
        )));
    };
    let args = &items[1..];
    cx.depth += 1;
    let base = cx.enter(&format!(".{op}"));
    let result = (|| match op {
        "label" | "resource" => {
            expect_arity(cx, op, args, 1)?;
            let key = expect_str(cx, &args[0], "key")?;
            check_str(&key, "key").map_err(|m| cx.error(m))?;
            Ok(match op {
                "label" => Expr::Label(key),
                _ => Expr::Resource(key),
            })
        }
        "node" => {
            expect_arity(cx, op, args, 1)?;
            Ok(Expr::NodeAttr(parse_node_attr(
                cx,
                &expect_str(cx, &args[0], "attribute")?,
            )?))
        }
        "=" | "!=" | "<" | "<=" | ">" | ">=" => {
            expect_arity(cx, op, args, 2)?;
            let lhs = compile_arg(items, 0, cx)?;
            let rhs = compile_arg(items, 1, cx)?;
            check_operand_types(cx, op, &lhs, &rhs)?;
            Ok(match op {
                "=" => Expr::Eq(Box::new(lhs), Box::new(rhs)),
                "!=" => Expr::Ne(Box::new(lhs), Box::new(rhs)),
                "<" => Expr::Lt(Box::new(lhs), Box::new(rhs)),
                "<=" => Expr::Le(Box::new(lhs), Box::new(rhs)),
                ">" => Expr::Gt(Box::new(lhs), Box::new(rhs)),
                _ => Expr::Ge(Box::new(lhs), Box::new(rhs)),
            })
        }
        "in" | "notin" => {
            expect_arity(cx, op, args, 2)?;
            let lhs = compile_arg(items, 0, cx)?;
            let rhs = compile_in_rhs(cx, &args[1], &lhs)?;
            Ok(if op == "in" {
                Expr::In(Box::new(lhs), Box::new(rhs))
            } else {
                Expr::NotIn(Box::new(lhs), Box::new(rhs))
            })
        }
        "glob" => {
            expect_arity(cx, op, args, 2)?;
            let lhs = compile_arg(items, 0, cx)?;
            let ty = infer(&lhs)?;
            if ty != Ty::Str {
                return Err(cx.error(format!(
                    "glob left operand must be text, got {}",
                    ty_name(ty)
                )));
            }
            let pattern = expect_str(cx, &args[1], "pattern")?;
            check_str(&pattern, "pattern").map_err(|m| cx.error(m))?;
            // 尾随孤立 `\` 不是完整转义：匹配器的字面量回退语义与「转义必须
            // 成对」的声明矛盾，编译期直接拒绝。
            if pattern.ends_with('\\') {
                return Err(cx.error(
                    "glob pattern must not end with a lone '\\': escape sequences \
                     must be complete (e.g. '\\\\*')",
                ));
            }
            if pattern.contains('[') {
                return Err(cx.error(
                    "glob pattern must not contain '[': character classes are not \
                     supported (only '*', '?' and '\\\\' escapes)",
                ));
            }
            Ok(Expr::Glob(Box::new(lhs), pattern.chars().collect()))
        }
        "and" | "or" => {
            if args.len() < 2 {
                return Err(cx.error(format!(
                    "{op} expects at least 2 operands, got {}",
                    args.len()
                )));
            }
            let mut operands = Vec::with_capacity(args.len());
            // 操作数按 Python 真值求值（文本非空 / 数值非零），不要求是布尔表达式：
            // 与 callable 形态的 `n.gpu and n.zone` 同一语义。
            for i in 0..args.len() {
                operands.push(compile_arg(items, i, cx)?);
            }
            Ok(if op == "and" {
                Expr::And(operands)
            } else {
                Expr::Or(operands)
            })
        }
        "not" => {
            expect_arity(cx, op, args, 1)?;
            Ok(Expr::Not(Box::new(compile_arg(items, 0, cx)?)))
        }
        _ => Err(cx.error(format!("unknown operator {op:?}"))),
    })();
    cx.depth -= 1;
    cx.leave(base);
    result
}

/// 编译第 `index` 个操作数（`items` 含算子首元素，故下标从 1 起）。
///
/// 路径段 `[index]` 只在子表达式编译期间有效：错误在产生处就带上完整路径，
/// 返回后截断，父层的后续判断不会叠加位置。
fn compile_arg(items: &[Sexp], index: usize, cx: &mut CompileCx) -> Result<Expr, PlacementError> {
    let base = cx.enter(&format!("[{}]", index + 1));
    let result = compile_node(&items[index + 1], cx);
    cx.leave(base);
    result
}

/// 编译 `in` / `notin` 右操作数：非空、同质的字面量列表。
fn compile_in_rhs(cx: &CompileCx, sexp: &Sexp, lhs: &Expr) -> Result<Expr, PlacementError> {
    let items = match sexp {
        Sexp::List(items) => items,
        other => {
            return Err(cx.error(format!(
                "in / notin right operand must be a literal list, got {}",
                render(other)
            )))
        }
    };
    if items.is_empty() {
        return Err(cx.error("in / notin right operand must not be empty"));
    }
    if items.len() > PLACEMENT_MAX_LIST {
        return Err(cx.error(format!(
            "in / notin list has {} items, limit is {PLACEMENT_MAX_LIST}",
            items.len()
        )));
    }
    match lhs {
        Expr::Label(_)
        | Expr::NodeAttr(NodeAttr::Id | NodeAttr::Os | NodeAttr::Arch | NodeAttr::Role) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                let s = expect_str(cx, item, "list element")?;
                // 与 key / pattern 同口径：单个元素也受字符串长度上限约束。
                check_str(&s, "list element").map_err(|m| cx.error(m))?;
                values.push(s);
            }
            Ok(Expr::StrList(values))
        }
        Expr::Resource(_) | Expr::NodeAttr(NodeAttr::Slots | NodeAttr::MaxSlots) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Sexp::Int(v) => values.push(*v),
                    other => {
                        return Err(cx.error(format!(
                            "numeric list element expected, got {}",
                            render(other)
                        )))
                    }
                }
            }
            Ok(Expr::IntList(values))
        }
        Expr::NodeAttr(NodeAttr::Draining) => {
            Err(cx.error("in / notin does not apply to boolean attributes; use = / !="))
        }
        other => Err(cx.error(format!(
            "in / notin left operand must be a reader, got {}",
            render_static(other)
        ))),
    }
}

fn expect_arity(cx: &CompileCx, op: &str, args: &[Sexp], n: usize) -> Result<(), PlacementError> {
    if args.len() != n {
        return Err(cx.error(format!("{op} expects {n} operand(s), got {}", args.len())));
    }
    Ok(())
}

fn expect_str(cx: &CompileCx, sexp: &Sexp, what: &str) -> Result<String, PlacementError> {
    match sexp {
        Sexp::Str(s) => Ok(s.clone()),
        other => Err(cx.error(format!("{what} must be a string, got {}", render(other)))),
    }
}

/// 编译期类型推断（读取器与字面量都有确定类型）。
fn infer(expr: &Expr) -> Result<Ty, PlacementError> {
    Ok(match expr {
        Expr::Label(_) => Ty::Str,
        Expr::Resource(_) => Ty::Int,
        Expr::NodeAttr(NodeAttr::Id | NodeAttr::Os | NodeAttr::Arch | NodeAttr::Role) => Ty::Str,
        Expr::NodeAttr(NodeAttr::Draining) => Ty::Bool,
        Expr::NodeAttr(NodeAttr::Slots | NodeAttr::MaxSlots) => Ty::Int,
        Expr::Str(_) => Ty::Str,
        Expr::Int(_) => Ty::Int,
        Expr::Bool(_) => Ty::Bool,
        Expr::StrList(_) | Expr::IntList(_) => {
            return Err(PlacementError(
                "literal list is only valid as the right operand of in / notin".into(),
            ))
        }
        Expr::Eq(..)
        | Expr::Ne(..)
        | Expr::In(..)
        | Expr::NotIn(..)
        | Expr::Lt(..)
        | Expr::Le(..)
        | Expr::Gt(..)
        | Expr::Ge(..)
        | Expr::Glob(..)
        | Expr::And(_)
        | Expr::Or(_)
        | Expr::Not(_) => Ty::Bool,
    })
}

/// 等值/比较算子的两侧类型一致性检查。
fn check_operand_types(
    cx: &CompileCx,
    op: &str,
    lhs: &Expr,
    rhs: &Expr,
) -> Result<(), PlacementError> {
    let lhs_ty = infer(lhs)?;
    let rhs_ty = infer(rhs)?;
    let ordinal = matches!(op, "<" | "<=" | ">" | ">=");
    if lhs_ty != rhs_ty {
        return Err(cx.error(format!(
            "{op} operands must have the same type: left is {}, right is {}",
            ty_name(lhs_ty),
            ty_name(rhs_ty)
        )));
    }
    if ordinal && lhs_ty == Ty::Bool {
        return Err(cx.error("boolean values do not support ordering comparisons"));
    }
    // 标签是字符串：序比较会按字典序（"10" < "4"），与用户预期的数值序不符。
    // 数值条件请读 `n.resources[...]` / `n.slots` / `n.max_slots`；标签保留
    // `=` / `!=` / `in` 等文本判定。
    if ordinal && (matches!(lhs, Expr::Label(_)) || matches!(rhs, Expr::Label(_))) {
        return Err(cx.error(format!(
            "{op} on a label compares text lexicographically; labels are strings — \
             use n.resources[...] / n.slots / n.max_slots for numeric values, \
             or = / in for label matching"
        )));
    }
    Ok(())
}

fn ty_name(ty: Ty) -> &'static str {
    match ty {
        Ty::Str => "text",
        Ty::Int => "number",
        Ty::Bool => "boolean",
    }
}

/// 渲染 [`Expr`]（编译期错误信息里引用操作数用）。
fn render_static(expr: &Expr) -> String {
    match expr {
        Expr::Label(k) => format!("(label {k:?})"),
        Expr::Resource(k) => format!("(resource {k:?})"),
        Expr::NodeAttr(a) => format!("(node {:?})", a),
        Expr::Str(s) => format!("{s:?}"),
        Expr::Int(v) => v.to_string(),
        Expr::Bool(v) => v.to_string(),
        Expr::StrList(_) | Expr::IntList(_) => "[...]".into(),
        Expr::Eq(l, r) => format!("(= {} {})", render_static(l), render_static(r)),
        Expr::Ne(l, r) => format!("(!= {} {})", render_static(l), render_static(r)),
        Expr::In(l, _) => format!("(in {} [...])", render_static(l)),
        Expr::NotIn(l, _) => format!("(notin {} [...])", render_static(l)),
        Expr::Lt(l, r) => format!("(< {} {})", render_static(l), render_static(r)),
        Expr::Le(l, r) => format!("(<= {} {})", render_static(l), render_static(r)),
        Expr::Gt(l, r) => format!("(> {} {})", render_static(l), render_static(r)),
        Expr::Ge(l, r) => format!("(>= {} {})", render_static(l), render_static(r)),
        Expr::Glob(l, p) => format!(
            "(glob {} {:?})",
            render_static(l),
            p.iter().collect::<String>()
        ),
        Expr::And(v) => format!("(and {} operands)", v.len()),
        Expr::Or(v) => format!("(or {} operands)", v.len()),
        Expr::Not(v) => format!("(not {})", render_static(v)),
    }
}

/// 渲染 [`Sexp`] 为紧凑文本（单行、可读、可回粘为程序化构造的输入）。
pub fn render(sexp: &Sexp) -> String {
    match sexp {
        Sexp::List(items) => {
            let mut out = String::from("(");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                out.push_str(&render(item));
            }
            out.push(')');
            out
        }
        Sexp::Str(s) => {
            // 含空白或括号时加引号，保证渲染结果仍可被程序化构造回读。
            if s.is_empty() || s.chars().any(|c| c.is_whitespace() || c == '(' || c == ')') {
                format!("{s:?}")
            } else {
                s.clone()
            }
        }
        Sexp::Int(v) => v.to_string(),
        Sexp::Bool(v) => v.to_string(),
    }
}

/// 求 [`Expr`] 在节点视图上的值。
///
/// 全函数：线性扫描、无回溯、必终止；不存在求值期错误（结构已在编译期定案）。
/// 布尔位置按 Python 真值求值（见 `truthy`），因此 `["not", ["label", "zone"]]`
/// 与 callable 的 `not n.zone` 判定一致。
pub fn eval<'a>(expr: &'a Expr, view: &'a PlacementView<'_>) -> bool {
    match expr {
        Expr::StrList(_) | Expr::IntList(_) => false,
        Expr::Bool(v) => *v,
        // 标量读取器与字面量出现在布尔位时的真值：标签非空、资源非零。
        // 缺失标签读作空串、缺失资源读作 0，与 `NodeView` 的缺省值一致。
        Expr::Label(_) | Expr::Resource(_) | Expr::NodeAttr(_) | Expr::Str(_) | Expr::Int(_) => {
            truthy(expr, view)
        }
        Expr::Eq(l, r) => eval_cmp_eq(l, r, view),
        Expr::Ne(l, r) => !eval_cmp_eq(l, r, view),
        Expr::In(l, list) => eval_in(l, list, view, false),
        Expr::NotIn(l, list) => eval_in(l, list, view, true),
        Expr::Lt(l, r) => eval_ord(l, r, view, |o| o == Ordering::Less),
        Expr::Le(l, r) => eval_ord(l, r, view, |o| o != Ordering::Greater),
        Expr::Gt(l, r) => eval_ord(l, r, view, |o| o == Ordering::Greater),
        Expr::Ge(l, r) => eval_ord(l, r, view, |o| o != Ordering::Less),
        Expr::Glob(l, pattern) => match read(l, view) {
            Some(Val::Str(v)) => glob_match(pattern, v),
            _ => false,
        },
        Expr::And(operands) => operands.iter().all(|op| eval(op, view)),
        Expr::Or(operands) => operands.iter().any(|op| eval(op, view)),
        Expr::Not(operand) => !eval(operand, view),
    }
}

/// 标量在布尔位的真值：Python 语义（文本非空、数值非零）。
///
/// 这是全仓库唯一的真值定义：编译期不把非布尔操作数改写成 `!= ""` / `> 0`，
/// 手写嵌套列表与 callable 编译出同一棵树，`explain` 显示的就是它。
fn truthy<'a>(expr: &'a Expr, view: &'a PlacementView<'_>) -> bool {
    match read(expr, view) {
        Some(Val::Str(s)) => !s.is_empty(),
        Some(Val::Int(v)) => v != 0,
        Some(Val::Bool(b)) => b,
        None => false,
    }
}

fn read<'a>(expr: &'a Expr, view: &'a PlacementView<'_>) -> Option<Val<'a>> {
    match expr {
        // 标签缺失读作空串：`=` / `glob` 对缺失键有确定语义。
        Expr::Label(key) => Some(Val::Str(
            view.labels.get(key).map(String::as_str).unwrap_or(""),
        )),
        Expr::Resource(key) => Some(Val::Int(i64::from(
            view.resources.get(key).copied().unwrap_or(0),
        ))),
        Expr::NodeAttr(NodeAttr::Id) => Some(Val::Str(view.node_id)),
        Expr::NodeAttr(NodeAttr::Os) => Some(Val::Str(view.os)),
        Expr::NodeAttr(NodeAttr::Arch) => Some(Val::Str(view.arch)),
        Expr::NodeAttr(NodeAttr::Role) => Some(Val::Str(view.role.as_str())),
        Expr::NodeAttr(NodeAttr::Draining) => Some(Val::Bool(view.draining)),
        Expr::NodeAttr(NodeAttr::Slots) => Some(Val::Int(i64::from(view.available_slots))),
        Expr::NodeAttr(NodeAttr::MaxSlots) => Some(Val::Int(i64::from(view.max_slots))),
        Expr::Str(s) => Some(Val::Str(s)),
        Expr::Int(v) => Some(Val::Int(*v)),
        Expr::Bool(v) => Some(Val::Bool(*v)),
        Expr::StrList(_) | Expr::IntList(_) => None,
        _ => None,
    }
}

fn eval_cmp_eq<'a>(l: &'a Expr, r: &'a Expr, view: &'a PlacementView<'_>) -> bool {
    match (read(l, view), read(r, view)) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

fn eval_in<'a>(lhs: &'a Expr, list: &'a Expr, view: &'a PlacementView<'_>, negate: bool) -> bool {
    let value = match read(lhs, view) {
        Some(v) => v,
        None => return false,
    };
    let contained = match (value, list) {
        (Val::Str(v), Expr::StrList(items)) => items.iter().any(|item| item.as_str() == v),
        (Val::Int(v), Expr::IntList(items)) => items.contains(&v),
        _ => false,
    };
    contained != negate
}

fn eval_ord<'a>(
    l: &'a Expr,
    r: &'a Expr,
    view: &'a PlacementView<'_>,
    ok: impl Fn(Ordering) -> bool,
) -> bool {
    match (read(l, view), read(r, view)) {
        (Some(Val::Int(a)), Some(Val::Int(b))) => ok(a.cmp(&b)),
        (Some(Val::Str(a)), Some(Val::Str(b))) => ok(a.cmp(b)),
        _ => false,
    }
}

/// `glob` 模式匹配：`*` 任意串、`?` 单字符、`\x` 字面量转义，其余按字面量。
///
/// 模式已在编译期转为 `&[char]`，求值期只为文本分配一份字符缓冲；
/// 经典双指针回溯算法，最坏 O(模式长 × 文本长)，无指数回溯。
pub fn glob_match(pattern: &[char], text: &str) -> bool {
    let p = pattern;
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    // 最近一个 `*` 的位置与其在文本中的当前匹配点（回溯基准）。
    let mut star: Option<usize> = None;
    let mut mark = 0usize;
    while ti < t.len() {
        let matched = if pi < p.len() {
            match p[pi] {
                // `*` 先尝试空匹配；失配时回溯到 star 之后并前进一个文本字符。
                '*' => {
                    star = Some(pi);
                    mark = ti;
                    pi += 1;
                    true
                }
                '?' => {
                    pi += 1;
                    ti += 1;
                    true
                }
                '\\' if pi + 1 < p.len() => {
                    if p[pi + 1] == t[ti] {
                        pi += 2;
                        ti += 1;
                        true
                    } else {
                        false
                    }
                }
                c => {
                    if c == t[ti] {
                        pi += 1;
                        ti += 1;
                        true
                    } else {
                        false
                    }
                }
            }
        } else {
            false
        };
        if !matched {
            match star {
                Some(s) => {
                    pi = s + 1;
                    mark += 1;
                    ti = mark;
                }
                None => return false,
            }
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// `needs` 与节点剩余容量的差值：返回第一个不满足的键。
///
/// `None` 表示全部满足。`claim` 为空时恒满足。
pub fn claims_shortfall(
    claim: &BTreeMap<String, u32>,
    resources: &BTreeMap<String, u32>,
) -> Option<ClaimShortfall> {
    claim.iter().find_map(|(key, need)| {
        let declared = resources.contains_key(key);
        let available = resources.get(key).copied().unwrap_or(0);
        (available < *need).then(|| ClaimShortfall {
            key: key.clone(),
            need: *need,
            available,
            declared,
        })
    })
}

/// 单个 `needs` 键的缺口。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimShortfall {
    pub key: String,
    pub need: u32,
    pub available: u32,
    /// 节点是否声明了该配额键。`false` 说明是配置/拼写问题而非暂时满载，
    /// 二者必须可区分：否则一条拼错的 `needs` 要等满 starvation 才暴露。
    pub declared: bool,
}

impl ClaimShortfall {
    /// 渲染为错误/延后原因片段。
    pub fn render(&self) -> String {
        if self.declared {
            format!(
                "needs {}={}, {} available",
                self.key, self.need, self.available
            )
        } else {
            format!("needs {}={}, key not declared on node", self.key, self.need)
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/rust/unit/common/placement.rs"]
mod tests;
