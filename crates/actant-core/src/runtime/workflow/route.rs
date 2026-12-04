//! 远端任务路由策略（二次开发条件）。
//!
//! 任务在本地无法承接时——角色不执行任务、draining、提交专用节点
//! （`max_slots == 0`）或放置不满足——Worker 需要一个远端转发目标；本地可承接
//! 时默认实现仍会在远端明显更空时转发。选择逻辑经 [`RoutePolicy`] trait 暴露为
//! 扩展缝：默认实现 [`DefaultRoutePolicy`] 复刻内置行为（心跳新鲜度过滤 + 槽位
//! 比较）并叠加放置准入；[`LabelAffinityRoutePolicy`] 满足放置即本地执行。
//! 框架用户可实现自己的策略经 `Worker::with_route_policy` 注入。
//!
//! ## 四态决策
//!
//! [`RouteDecision`] 区分「本地执行」「转发远端」「延后重试」「拒绝」：
//! `Defer` 表达「本节点不适合且暂无可转发目标」，由 Worker 走退避重入队——
//! 不提供「静默本地执行」的退路：不适配节点上的副作用照常发生、结果再被
//! 放置约束拒绝，是纯浪费的执行。`Reject` 表示放置声明本身非法（编译失败 /
//! `needs` 越界），属于配置错误，直接终结任务而不是等到 starvation。
//!
//! ## 放置准入
//!
//! 任务放置声明（`Placement`）的求值只有一个实现 `PlacementCheck`（语义见
//! `crate::common::placement`）：路由期用它过滤候选（`where` + `needs`），执行
//! 节点用它做最终准入（只查 `where`），两侧不会漂移。自定义策略不得绕过——
//! `Local` / `Remote` 决策都会被 `Worker` 用同一实现复核（见 `worker.rs` 的
//! `route_task`）。

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::common::placement::{
    claims_shortfall, compile, eval, Expr, Placement, PlacementError, PlacementView,
};
use crate::common::{NodeId, NodeRole, PlatformInfo};

/// 路由候选：单个 peer 心跳视图的快照。
#[derive(Debug, Clone)]
pub struct RouteCandidate {
    pub node_id: NodeId,
    /// 对端 iroh endpoint 地址（公钥字符串）。
    pub endpoint_addr: Option<String>,
    pub available_slots: u32,
    pub max_slots: u32,
    /// 对端拓扑角色。Orchestrator 不执行任务，不进入候选。
    pub role: NodeRole,
    /// 对端是否正在 draining。draining 节点不接收新任务。
    pub draining: bool,
    /// 对端最近一次心跳的接收时刻（UNIX 毫秒）；0 表示从未收到。
    pub last_heartbeat_ms: u64,
    /// 对端随心跳广播的标签（放置 `where` 求值的数据源）。
    pub labels: BTreeMap<String, String>,
    /// 对端各命名资源的剩余容量（心跳快照，`needs` 扣减的依据）。
    pub available_quotas: BTreeMap<String, u32>,
    /// 对端平台信息（`where` 的 `node.os` / `node.arch` 数据源）。
    pub platform: Option<PlatformInfo>,
}

impl RouteCandidate {
    /// 构造放置求值视图（借用快照，零分配）。
    fn placement_view(&self) -> PlacementView<'_> {
        let platform_os = self.platform.as_ref().map(|p| p.os.as_str());
        let platform_arch = self.platform.as_ref().map(|p| p.arch.as_str());
        PlacementView {
            node_id: self.node_id.as_str(),
            role: self.role,
            draining: self.draining,
            available_slots: self.available_slots,
            max_slots: self.max_slots,
            os: platform_os.unwrap_or(""),
            arch: platform_arch.unwrap_or(""),
            labels: &self.labels,
            resources: &self.available_quotas,
        }
    }
}

/// 路由决策上下文：策略实现所需的调用方状态。
#[derive(Debug, Clone)]
pub struct RouteContext {
    /// 本地节点 ID（`where` 的 `node.id` 在本地求值时的数据源）。
    pub local_node_id: NodeId,
    /// 本地拓扑角色。Orchestrator 不允许本地执行任务。
    pub local_role: NodeRole,
    /// 本地是否正在 draining。draining 时本地不接收新任务。
    pub local_draining: bool,
    /// 本地剩余并发槽位，供"远端是否真的更空"的比较
    /// （内置策略据此避免把任务转发到比本地更拥挤的节点）。
    pub local_available_slots: u32,
    /// 本地最大并发槽位（`max_concurrent_tasks`）。`0` 表示提交专用节点——
    /// 无论何时都不可能本地执行；内置策略据此把"无候选可转"的提交专用
    /// 节点交给 Defer/starvation 语义（30s 上界），而不是落入弹跳预算
    /// （总时长 ≈ 5×500ms，小于一个心跳间隔，健康但慢的环境会把任务
    /// 推入永久 Failed）。与 `local_available_slots == 0`（暂时满载，
    /// 本地排队是合法语义）严格区分。
    pub local_max_slots: u32,
    /// 心跳 TTL（毫秒）：距上次心跳超过该时长的 peer 视为失联。
    /// 与 failover 的 `failure_timeout_ms` 同源，由 Worker 传入。
    pub heartbeat_ttl_ms: u64,
    /// 本地节点标签（本地 `where` 求值的数据源）。
    pub local_labels: BTreeMap<String, String>,
    /// 本地各命名资源的剩余容量。
    pub local_available_quotas: BTreeMap<String, u32>,
    /// 任务放置声明（`where` 条件 + `needs` 申请）。
    ///
    /// 与 [`Self::require`] 成对更新（[`Self::new`]；测试用 `set_placement`），
    /// 保证缓存不会与声明脱节。
    placement: Placement,
    /// `placement.require` 的编译结果：构造时编译一次，路由期的本地判定与
    /// 全部候选复用同一份，避免每个决策点重新编译。
    require: Result<Option<Expr>, PlacementError>,
}

impl RouteContext {
    /// 构造上下文并编译一次 `where`。
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_node_id: NodeId,
        local_role: NodeRole,
        local_draining: bool,
        local_available_slots: u32,
        local_max_slots: u32,
        heartbeat_ttl_ms: u64,
        local_labels: BTreeMap<String, String>,
        local_available_quotas: BTreeMap<String, u32>,
        placement: Placement,
    ) -> Self {
        let require = compiled_require(&placement);
        Self {
            local_node_id,
            local_role,
            local_draining,
            local_available_slots,
            local_max_slots,
            heartbeat_ttl_ms,
            local_labels,
            local_available_quotas,
            placement,
            require,
        }
    }

    /// 任务放置声明（只读；策略不应依赖它做正确性判定）。
    pub(crate) fn placement(&self) -> &Placement {
        &self.placement
    }

    /// 替换放置声明并重新编译（仅测试构造用）。
    #[cfg(test)]
    pub(crate) fn set_placement(&mut self, placement: Placement) {
        self.require = compiled_require(&placement);
        self.placement = placement;
    }

    /// 放置声明本身是否非法（编译失败 / `needs` 越界）；`None` 表示可路由。
    pub(crate) fn invalid_placement(&self) -> Option<String> {
        match &self.require {
            Err(err) => Some(err.to_string()),
            Ok(_) => self
                .placement
                .validate_claim()
                .err()
                .map(|error| error.to_string()),
        }
    }

    /// 复用预编译结果的放置判定。
    pub(crate) fn check(&self) -> PlacementCheck<'_> {
        PlacementCheck::new(&self.placement, &self.require)
    }

    /// 构造本地放置求值视图。
    pub fn local_placement_view(&self) -> PlacementView<'_> {
        PlacementView {
            node_id: self.local_node_id.as_str(),
            role: self.local_role,
            draining: self.local_draining,
            available_slots: self.local_available_slots,
            max_slots: self.local_max_slots,
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            labels: &self.local_labels,
            resources: &self.local_available_quotas,
        }
    }

    /// 本地能否承接该任务：角色可执行 + 未 draining + 有并发槽位 + 放置满足。
    ///
    /// 两个内置策略与 `Worker::route_task` 都走这一处判定，避免"本地是否可用"
    /// 的条件谓词各写一遍后漂移。提交专用节点（`local_max_slots == 0`）永远
    /// 不能本地执行——不排除会让"无候选可转"的任务坠入转发弹跳预算（活性
    /// 缺陷），而非 Defer 的 starvation 上界。`local_available_slots == 0`
    /// （暂时满载）不影响判定：本地排队是合法语义。
    pub fn local_fits(&self) -> bool {
        self.local_role.can_execute_locally()
            && !self.local_draining
            && self.local_max_slots > 0
            && self.check().fits(&self.local_placement_view()).is_none()
    }
}

/// 编译 `where` 条件（`None` 表示无条件）。
///
/// 路由上下文构造时调用一次，结果供本地判定与全部候选复用；执行节点准入
/// 单次判定也走同一函数，保证两侧编译规则不漂移。
pub(crate) fn compiled_require(placement: &Placement) -> Result<Option<Expr>, PlacementError> {
    placement.require.as_ref().map(compile).transpose()
}

/// 路由决策四态。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision {
    /// 本地执行。
    Local,
    /// 转发到指定 peer。
    Remote {
        node_id: NodeId,
        endpoint_addr: String,
    },
    /// 本轮无合适节点，延后重试（由 Worker 走退避重入队）。
    Defer {
        /// 延后原因（用于日志/指标/最终失败信息）。
        reason: String,
    },
    /// 放置声明本身非法（配置错误，不可重试）。
    Reject {
        /// 非法原因（编译失败 / `needs` 越界）。
        reason: String,
    },
}

/// 放置判定的两种口径，共用同一份编译结果。
///
/// 一次路由决策要对本地视图与全部候选反复求值同一个 `where`：本类型持有
/// 编译结果，候选过滤只编译一次、随后逐个候选复用。两种口径的差别是**语义
/// 边界**而非开关：
/// [`Self::where_rejection`] 只查条件（执行节点准入），[`Self::fits`] 连
/// `needs` 一起查（候选过滤与本地路由）。`needs` 不在准入口检查——资源不足
/// 必须落到配额扣减点，走「扣减失败 → 延后 → 归还时唤醒」路径
/// （`QuotaTracker::wait_for_release`），提前拒绝会丢失唤醒语义。
pub(crate) struct PlacementCheck<'a> {
    placement: &'a Placement,
    /// 编译结果：`Ok(None)` 无条件，`Ok(Some(_))` 已编译，`Err(_)` 非法树。
    require: &'a Result<Option<Expr>, PlacementError>,
}

impl<'a> PlacementCheck<'a> {
    pub(crate) fn new(
        placement: &'a Placement,
        require: &'a Result<Option<Expr>, PlacementError>,
    ) -> Self {
        Self { placement, require }
    }

    /// `where` 求值：`Ok(None)` 满足；`Ok(Some(reason))` 不满足；`Err(msg)` 为
    /// 非法树（不可放置也不可重试，调用方应直接失败任务）。
    pub(crate) fn where_rejection(
        &self,
        view: &PlacementView<'_>,
    ) -> Result<Option<String>, String> {
        match &self.require {
            Err(err) => Err(err.to_string()),
            Ok(None) => Ok(None),
            Ok(Some(expr)) => {
                if eval(expr, view) {
                    return Ok(None);
                }
                // `require` 为 Some 时 `Placement::render` 渲染的就是该条件本身。
                Ok(Some(format!(
                    "where not satisfied: {}",
                    self.placement.render()
                )))
            }
        }
    }

    /// 完整放置判定：`where` 与 `needs` 都要满足。
    ///
    /// 非法树按不满足处理（reason 说明根因），作为直接构造上下文的兜底；
    /// 内置路由在进入策略前已由 `Worker::route_task` 返回 `Reject` 拦截。
    pub(crate) fn fits(&self, view: &PlacementView<'_>) -> Option<String> {
        match self.where_rejection(view) {
            Ok(None) => claims_shortfall(&self.placement.claim, view.resources).map(|f| f.render()),
            Ok(Some(reason)) => Some(reason),
            Err(err) => Some(format!("invalid where ({err})")),
        }
    }
}

/// 构造"无节点满足放置诉求"的统一延后原因。
///
/// 只拼出实际声明过的部分：无 `where` 时不出现 `: true`（`Placement::render`
/// 对空条件返回 `"true"`，拼进去会让 `why_pending` 的首句没有信息量）。
pub fn unschedulable_reason(placement: &Placement) -> String {
    let mut reason = String::from("no node satisfies required placement");
    if placement.require.is_some() {
        reason.push_str(": ");
        reason.push_str(&placement.render());
    }
    if !placement.claim.is_empty() {
        let needs = placement
            .claim
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(",");
        reason.push_str(&format!(" needs={{{needs}}}"));
    }
    reason
}

/// 候选的结构性合格：角色可执行、未 draining、有槽位、心跳新鲜。
///
/// 这些条件与放置无关，是「能不能被选中」的前置门槛。候选过滤与 Defer 明细
/// 都从这里取——两处各写一遍会在条件变更时立刻漂移。
fn structurally_eligible(candidate: &RouteCandidate, now_ms: u64, heartbeat_ttl_ms: u64) -> bool {
    candidate.role.can_execute_locally()
        && !candidate.draining
        && candidate.available_slots > 0
        && candidate.max_slots > 0
        && candidate.last_heartbeat_ms > 0
        && now_ms.saturating_sub(candidate.last_heartbeat_ms) <= heartbeat_ttl_ms
}

/// 汇总候选的放置不合格明细（最多 3 条），供 Defer 原因与 starvation
/// 失败信息使用。
///
/// 只统计**结构性合格**但放置不满足的候选——其余已被内置策略过滤，根因不在
/// 放置。
pub(crate) fn placement_reject_details(
    check: &PlacementCheck<'_>,
    candidates: &[RouteCandidate],
    now_ms: u64,
    heartbeat_ttl_ms: u64,
) -> Vec<String> {
    let mut details = Vec::new();
    for candidate in candidates {
        if !structurally_eligible(candidate, now_ms, heartbeat_ttl_ms) {
            continue;
        }
        if let Some(reason) = check.fits(&candidate.placement_view()) {
            details.push(format!("{}: {}", candidate.node_id.as_str(), reason));
            if details.len() >= 3 {
                break;
            }
        }
    }
    details
}

/// 远端路由策略扩展缝。
///
/// `candidates` 是 failover 心跳视图的**全量** peer 快照——新鲜度过滤
/// 也属于策略语义，由实现自行决定是否应用。
pub trait RoutePolicy: Send + Sync + 'static {
    /// 从候选中选择一个转发目标，或决定本地执行 / 延后重试。
    fn select_target(&self, ctx: &RouteContext, candidates: &[RouteCandidate]) -> RouteDecision;
}

/// 候选过滤谓词：心跳新鲜、有可用槽位、角色可执行、未 draining、放置满足。
///
/// `check` 由调用方对 `ctx.placement()` 编译一次后传入——候选过滤与本地判定
/// 求值的是同一份条件，逐候选重编译纯属浪费。
pub(crate) fn is_eligible(
    ctx: &RouteContext,
    check: &PlacementCheck<'_>,
    candidate: &RouteCandidate,
    now_ms: u64,
) -> bool {
    structurally_eligible(candidate, now_ms, ctx.heartbeat_ttl_ms)
        && check.fits(&candidate.placement_view()).is_none()
}

/// 候选的全序：角色优先、槽位降序、最大槽位降序、节点名稳定排序。
///
/// 排序之后的首元素与 [`best_peer`] 的单遍结果一致。
fn compare_candidates(a: &RouteCandidate, b: &RouteCandidate) -> Ordering {
    role_rank(a.role)
        .cmp(&role_rank(b.role))
        .then_with(|| b.available_slots.cmp(&a.available_slots))
        .then_with(|| b.max_slots.cmp(&a.max_slots))
        .then_with(|| a.node_id.as_str().cmp(b.node_id.as_str()))
}

/// 单遍选出最优候选。
///
/// 内置策略只需要一个目标：避免每任务分配 Vec 并对全部候选排序。比较器是
/// 全序，因此结果与「先过滤、再按该序排序后取首元素」完全一致（并列时取
/// 节点名最小者，见 [`compare_candidates`]）。
fn best_peer<'a>(
    ctx: &RouteContext,
    candidates: &'a [RouteCandidate],
) -> Option<&'a RouteCandidate> {
    let now_ms = crate::common::epoch_millis();
    let check = ctx.check();
    candidates
        .iter()
        .filter(|c| is_eligible(ctx, &check, c, now_ms))
        .min_by(|a, b| compare_candidates(a, b))
}

/// 候选排序中的角色优先级：专用 worker 先于 both 节点。
///
/// orchestrator 已在过滤阶段排除，不会进入排序。
fn role_rank(role: NodeRole) -> u8 {
    match role {
        NodeRole::Worker => 0,
        NodeRole::Both => 1,
        NodeRole::Orchestrator => 2,
    }
}

fn remote(candidate: &RouteCandidate) -> RouteDecision {
    match candidate.endpoint_addr.clone() {
        Some(addr) => RouteDecision::Remote {
            node_id: candidate.node_id.clone(),
            endpoint_addr: addr,
        },
        // 与 PyRoutePolicy::remote_decision 同口径：无 endpoint 的候选尚未
        // 完成对端发现，node_id 不是可拨号地址。降级 Defer 走退避重入队，
        // 而不是发起一次必败转发（转发失败要消耗 reroute bounce 上限）。
        None => RouteDecision::Defer {
            reason: format!(
                "candidate {} has no endpoint address yet",
                candidate.node_id.as_str()
            ),
        },
    }
}

/// 内置默认路由策略：槽位比较 + 放置准入。
///
/// 依次应用：心跳 TTL / 角色 draining 槽位过滤 + 放置准入 → 按可用槽位降序
/// （并列取槽位多者、再取节点名稳定排序）。本地满足放置且不比最优
/// peer 更拥挤时本地执行（避免无收益转发）；本地不满足时转发最优
/// 匹配 peer；两者都不满足则 [`RouteDecision::Defer`]。
#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultRoutePolicy;

impl RoutePolicy for DefaultRoutePolicy {
    fn select_target(&self, ctx: &RouteContext, candidates: &[RouteCandidate]) -> RouteDecision {
        let local_ok = ctx.local_fits();
        let best = best_peer(ctx, candidates);
        let Some(best) = best else {
            return if local_ok {
                RouteDecision::Local
            } else {
                RouteDecision::Defer {
                    reason: defer_reason(ctx, candidates),
                }
            };
        };
        if local_ok && best.available_slots <= ctx.local_available_slots {
            return RouteDecision::Local;
        }
        remote(best)
    }
}

/// 标签亲和路由策略：优先本地适配，其次按剩余槽位最大的匹配 peer 转发。
///
/// 与 [`DefaultRoutePolicy`] 的差异：本地满足放置诉求时直接本地执行，不做
/// "远端是否更空"的比较——适合"放置是硬约束、性能次要"的部署。
#[derive(Debug, Clone, Copy, Default)]
pub struct LabelAffinityRoutePolicy;

impl RoutePolicy for LabelAffinityRoutePolicy {
    fn select_target(&self, ctx: &RouteContext, candidates: &[RouteCandidate]) -> RouteDecision {
        if ctx.local_fits() {
            return RouteDecision::Local;
        }
        match best_peer(ctx, candidates) {
            Some(best) => remote(best),
            None => RouteDecision::Defer {
                reason: defer_reason(ctx, candidates),
            },
        }
    }
}

/// 依据本地状态与候选视图构造延后原因（本地根因优先，候选明细次之）。
pub(crate) fn defer_reason(ctx: &RouteContext, candidates: &[RouteCandidate]) -> String {
    if !ctx.local_role.can_execute_locally() {
        return "local node role does not execute tasks".to_string();
    }
    if ctx.local_draining {
        return "local node is draining".to_string();
    }
    let now_ms = crate::common::epoch_millis();
    let check = ctx.check();
    let mut reason = unschedulable_reason(ctx.placement());
    // 本地为什么不行（`where` 不满足 / `needs` 缺口）比"没有节点满足"更具体，
    // 直接给在原因里，`why_pending` 据此回答"为什么没在跑"。
    if let Some(local) = check.fits(&ctx.local_placement_view()) {
        reason.push_str("; local: ");
        reason.push_str(&local);
    }
    let details = placement_reject_details(&check, candidates, now_ms, ctx.heartbeat_ttl_ms);
    if !details.is_empty() {
        reason.push_str("; checked candidates: ");
        reason.push_str(&details.join("; "));
    }
    reason
}

#[cfg(test)]
#[path = "../../../../../tests/rust/unit/runtime/workflow/route.rs"]
mod tests;
