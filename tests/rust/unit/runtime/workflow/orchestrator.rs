use super::*;
use crate::common::should_claim_workflow;
use crate::common::{ActantConfig, ActantError, NodeId, Result, RetryPolicy, TaskId, WorkflowId};
use crate::runtime::network::{
    DirectRequest, DirectResponse, ListenAddresses, NetworkEvent, PeerId, Transport,
};
use crate::runtime::state::Store;
use crate::runtime::workflow::dag::Terminal;
// `WaitCondition` 由下方「统一工作流历史」段落的 import 引入（同一文件作用域），此处不重复导入。
use crate::runtime::workflow::{Dag, DagNode, Phase, WaitPointState};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use tempfile::tempdir;
const TEST_SIGNING_KEY: &[u8] = b"test-key";

fn make_node(id: &str, name: &str) -> DagNode {
    DagNode {
        task_id: TaskId::from(id.to_string()),
        name: name.to_string(),
        // 与生产一致：Python 提交侧存原始字节，签名由 orchestrator 派发时完成。
        payload: Vec::new(),
        retry_policy: None,
        timeout_ms: None,
        priority: 0,
        placement: Default::default(),
        inputs: Vec::new(),
    }
}

fn make_linear_dag() -> Dag {
    // t1 → t2 → t3
    let mut dag = Dag::new();
    dag.add_node(make_node("t1", "first")).unwrap();
    dag.add_node(make_node("t2", "second")).unwrap();
    dag.add_node(make_node("t3", "third")).unwrap();
    dag.add_edge(TaskId::from("t1"), TaskId::from("t2"))
        .unwrap();
    dag.add_edge(TaskId::from("t2"), TaskId::from("t3"))
        .unwrap();
    dag
}

fn make_diamond_dag() -> Dag {
    //     t1
    //    /  \
    //   t2   t3
    //    \  /
    //     t4
    let mut dag = Dag::new();
    dag.add_node(make_node("t1", "root")).unwrap();
    dag.add_node(make_node("t2", "left")).unwrap();
    dag.add_node(make_node("t3", "right")).unwrap();
    dag.add_node(make_node("t4", "join")).unwrap();
    dag.add_edge(TaskId::from("t1"), TaskId::from("t2"))
        .unwrap();
    dag.add_edge(TaskId::from("t1"), TaskId::from("t3"))
        .unwrap();
    dag.add_edge(TaskId::from("t2"), TaskId::from("t4"))
        .unwrap();
    dag.add_edge(TaskId::from("t3"), TaskId::from("t4"))
        .unwrap();
    dag
}
#[tokio::test]
async fn submit_registers_workflow_in_state() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    let dag = make_linear_dag();

    orch.submit(wf.clone(), dag).await.unwrap();

    assert!(orch.has_workflow(&wf));
    let ids = orch.active_workflow_ids();
    assert!(ids.contains(&wf));
}

#[tokio::test]
async fn start_propagates_node_placement() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-placement");
    let mut dag = Dag::new();
    let mut node = make_node("t1", "root");
    use crate::common::placement::{Placement, Sexp};
    let sym = |s: &str| Sexp::Str(s.to_string());
    let placement = Placement {
        require: Some(Sexp::List(vec![
            sym("="),
            Sexp::List(vec![sym("label"), sym("engine")]),
            Sexp::Str("a".into()),
        ])),
        claim: [("gpu".to_string(), 1u32)].into_iter().collect(),
        wait_timeout_ms: None,
    };
    node.placement = placement.clone();
    dag.add_node(node).unwrap();

    let tasks = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();

    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].placement, placement);
    assert_eq!(
        crate::common::payload::verify(TEST_SIGNING_KEY, tasks[0].payload.clone()).unwrap(),
        Vec::<u8>::new(),
        "dispatched payload must be signed exactly once from the unsigned node payload"
    );
}

/// `adopt_workflow` 在无本地 store 数据时插入占位符（`SlotState::Loading`）。
/// 占位符应：`has_workflow` 返回 true，但 `on_task_completed` 返回
/// `InvalidState` 错误，防止在数据到达前误操作。
#[tokio::test]
async fn adopt_workflow_inserts_placeholder_when_no_local_data() {
    // Orchestrator::new() 无 store，adopt_workflow 必走占位符路径。
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-adopted");

    orch.adopt_workflow(&wf).await.unwrap();

    // 占位符已注册 workflow ID
    assert!(orch.has_workflow(&wf));
    assert!(!orch.state.is_ready(&wf));

    // on_task_completed 应拒绝占位符
    let err = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r".to_vec(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, crate::common::ActantError::InvalidState(_)),
        "on_task_completed on placeholder should return InvalidState, got {:?}",
        err
    );
}

/// `submit` 对已就绪的工作流返回 `AlreadyExists`，但对占位符允许覆盖。
#[tokio::test]
async fn submit_rejects_ready_workflow_but_allows_placeholder_override() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-submit");

    // 先 submit 一次，进入 Ready
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    assert!(orch.state.is_ready(&wf));

    // 再次 submit 应返回 AlreadyExists
    let err = orch
        .submit(wf.clone(), make_linear_dag())
        .await
        .unwrap_err();
    assert!(
        matches!(err, crate::common::ActantError::AlreadyExists(_)),
        "second submit on Ready workflow should return AlreadyExists, got {:?}",
        err
    );

    // 另一工作流先 adopt 为占位符，再 submit 应成功（覆盖占位符）
    let wf2 = WorkflowId::from("wf-override");
    orch.adopt_workflow(&wf2).await.unwrap();
    assert!(!orch.state.is_ready(&wf2));
    orch.submit(wf2.clone(), make_linear_dag()).await.unwrap();
    assert!(orch.state.is_ready(&wf2));
}

#[tokio::test]
async fn submit_dag_returns_root_tasks_and_marks_running() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0].id, TaskId::from("t1"));

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Running);
}

#[tokio::test]
async fn completing_task_returns_ready_successors() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    let (ready, terminal) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].id, TaskId::from("t2"));
    assert!(
        !terminal,
        "workflow should not be terminal after completing only the root task"
    );
}

#[tokio::test]
async fn completing_last_task_signals_workflow_terminal() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    orch.on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    orch.on_task_completed(&wf, &TaskId::from("t2"), b"r2".to_vec(), None)
        .await
        .unwrap();
    let (ready, terminal) = orch
        .on_task_completed(&wf, &TaskId::from("t3"), b"r3".to_vec(), None)
        .await
        .unwrap();

    // Terminal: explicit flag set, no more ready tasks.
    // 必须使用显式 terminal 标志而非 `ready.is_empty()`——条件求值器全部跳过
    // 后继时 ready 也会为空，但工作流未必终态。
    assert!(terminal, "explicit workflow_terminal flag must be set");
    assert!(ready.is_empty());

    let state = orch.get_state(&wf).unwrap();
    assert!(state.is_terminal());
    assert_eq!(state.state, Phase::Completed);
}

#[tokio::test]
async fn completing_diamond_join_waits_for_both_predecessors() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    orch.submit_dag(wf.clone(), make_diamond_dag(), None, None)
        .await
        .unwrap();

    // Complete root t1 → t2 and t3 become ready
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 2);

    // Complete t2 → t4 NOT ready (still waiting on t3)
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t2"), b"r2".to_vec(), None)
        .await
        .unwrap();
    assert!(ready.is_empty());

    // Complete t3 → t4 NOW ready
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t3"), b"r3".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].id, TaskId::from("t4"));
}

#[tokio::test]
async fn cancel_marks_workflow_cancelled() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    orch.cancel(&wf).await.unwrap();

    let state = orch.get_state(&wf).unwrap();
    assert!(state.is_terminal());
    assert_eq!(state.state, Phase::Cancelled);
}

#[tokio::test]
async fn fail_workflow_marks_failed_and_preserves_error() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    orch.fail_workflow(&wf, "ValueError: boom".into())
        .await
        .unwrap();

    let state = orch.get_state(&wf).unwrap();
    assert!(state.is_terminal());
    assert_eq!(state.state, Phase::Failed);
    assert_eq!(state.error.as_deref(), Some("ValueError: boom"));
}

#[tokio::test]
async fn cancel_unknown_workflow_returns_not_found() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let err = orch.cancel(&WorkflowId::from("nope")).await.unwrap_err();
    assert!(matches!(err, crate::common::ActantError::NotFound(_)));
}

/// 核心回归（取消传播）：工作流级取消必须把 Running **与 Pending** 任务一并
/// 置为 Cancelled。旧行为 Pending 保持 Pending——排队任务在取消后仍被派发
/// 执行（副作用照做、结果再被终态守卫丢弃）。
#[tokio::test]
async fn cancel_propagates_to_running_and_pending_tasks() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-cancel-propagate");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    // t1 已派发在途（Running），t2/t3 尚未派发（Pending，可能已在调度队列）。
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();

    orch.cancel(&wf).await.unwrap();

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Cancelled);
    for tid in ["t1", "t2", "t3"] {
        assert_eq!(
            state.tasks[&TaskId::from(tid)].state,
            Phase::Cancelled,
            "task {tid} must be cancelled by workflow-level cancel"
        );
    }
}

/// 取消传播的双腿广播：每个非终态任务（Running + Pending）各产生一条
/// gossip 广播与一条本地自投递——本地腿经 `cancelled_tasks` 注册表让排队
/// 任务被派发前短路，缺了它本节点排队任务会照常执行。
#[tokio::test]
async fn cancel_broadcasts_cancels_for_all_non_terminal_tasks() {
    use crate::common::wire::{WireEnvelope, WireMessage, TOPIC_CANCEL};

    let transport = Arc::new(BroadcastCaptureTransport::new("n1"));
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_network(transport.clone());
    let wf = WorkflowId::from("wf-cancel-broadcast");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();

    orch.cancel(&wf).await.unwrap();

    let broadcasts = transport.take_broadcasts();
    let mut cancel_task_ids: Vec<String> = broadcasts
        .iter()
        .filter(|(t, _)| t == TOPIC_CANCEL)
        .map(
            |(_, data)| match WireEnvelope::decode(data).expect("valid envelope").0 {
                WireMessage::CancelBroadcast(m) => m.task_id.0.clone(),
                other => panic!("expected CancelBroadcast, got {other:?}"),
            },
        )
        .collect();
    cancel_task_ids.sort();
    assert_eq!(
        cancel_task_ids,
        vec!["t1", "t2", "t3"],
        "every non-terminal task must receive a cancel broadcast"
    );

    let injected = transport.take_injected();
    let injected_cancels = injected
        .iter()
        .filter_map(|ev| match ev {
            NetworkEvent::Message(m) if m.topic == TOPIC_CANCEL => Some(m.data.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        injected_cancels.len(),
        3,
        "local self-delivery leg must fire for every cancelled task"
    );
}

/// 终态收尾统一广播取消：fail-fast 把工作流翻成 Failed 时，仍在 Running 的
/// 兄弟任务必须收到双腿取消广播。
///
/// `set_failed` 只翻转工作流状态、不动其余任务：不广播时兄弟任务会跑满自身
/// 超时才释放，结果再被终态守卫丢弃——与 `cancel()` 文档批判的行为完全相同。
#[tokio::test]
async fn fail_fast_terminal_broadcasts_cancel_to_running_siblings() {
    use crate::common::wire::{WireEnvelope, WireMessage, TOPIC_CANCEL};

    let transport = Arc::new(BroadcastCaptureTransport::new("n1"));
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_network(transport.clone());
    let wf = WorkflowId::from("wf-failfast-cancel");
    orch.submit_dag(wf.clone(), make_diamond_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.complete_task(&wf, &TaskId::from("t1"), b"ok".to_vec(), Some(0))
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t2")).unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t3")).unwrap();
    // 丢弃完成 t1 之前产生的噪声（若有）。
    transport.take_broadcasts();
    transport.take_injected();

    orch.fail_task(&wf, &TaskId::from("t2"), "boom".to_string(), None)
        .await
        .unwrap();

    // 前提校验：工作流已 Failed，而兄弟任务 t3 仍是 Running（终态守卫之外）。
    let state = orch.get_state(&wf).expect("workflow state");
    assert!(state.is_terminal(), "fail-fast 必须立即封口工作流");
    assert_eq!(
        state.tasks[&TaskId::from("t3")].state,
        Phase::Running,
        "兄弟任务不随 fail-fast 翻转——正因如此才必须广播取消"
    );

    let mut cancel_ids: Vec<String> = transport
        .take_broadcasts()
        .iter()
        .filter(|(t, _)| t == TOPIC_CANCEL)
        .map(
            |(_, data)| match WireEnvelope::decode(data).expect("valid envelope").0 {
                WireMessage::CancelBroadcast(m) => m.task_id.0.clone(),
                other => panic!("expected CancelBroadcast, got {other:?}"),
            },
        )
        .collect();
    cancel_ids.sort();
    // 口径与 `cancel()` 一致：Running 兄弟（t3）与从未派发的下游（t4）都在
    // 传播范围内——Pending 可能已在调度队列或已转发远端，靠 `cancelled_tasks`
    // 注册表在派发前短路。已终态的任务不重复广播。
    assert_eq!(
        cancel_ids,
        vec!["t3", "t4"],
        "收尾必须为所有非终态任务广播取消"
    );

    let injected = transport.take_injected();
    let local_cancels = injected
        .iter()
        .filter(|ev| matches!(ev, NetworkEvent::Message(m) if m.topic == TOPIC_CANCEL))
        .count();
    assert_eq!(local_cancels, 2, "每个非终态任务都要有本地自投递腿");
}

/// Loading 占位符守卫：占位符上的取消必须显式拒绝——静默落空后 gossip 快照
/// 到达会全量覆盖占位符，把已取消的工作流复活为 Running。
#[tokio::test]
async fn cancel_rejects_loading_placeholder() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-cancel-loading");
    orch.adopt_workflow(&wf).await.unwrap();

    let err = orch.cancel(&wf).await.unwrap_err();
    assert!(
        matches!(err, crate::common::ActantError::InvalidState(_)),
        "cancel on Loading placeholder must be rejected, got: {err:?}"
    );
    // 占位符未被改写（仍处 Loading 非终态，等待 gossip 数据填充）。
    let state = orch.get_state(&wf).expect("placeholder slot exists");
    assert!(!state.is_terminal(), "placeholder must stay non-terminal");
}

#[tokio::test]
async fn fail_workflow_rejects_loading_placeholder() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-fail-loading");
    orch.adopt_workflow(&wf).await.unwrap();

    let err = orch.fail_workflow(&wf, "boom".into()).await.unwrap_err();
    assert!(
        matches!(err, crate::common::ActantError::InvalidState(_)),
        "fail_workflow on Loading placeholder must be rejected, got: {err:?}"
    );
    let state = orch.get_state(&wf).expect("placeholder slot exists");
    assert!(!state.is_terminal(), "placeholder must stay non-terminal");
}

#[test]
fn builder_with_node_id_sets_node_id() {
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_node_id(NodeId::from("node-1"));
    assert_eq!(orch.node_id(), Some(&NodeId::from("node-1")));
}

#[test]
fn new_orchestrator_has_no_store() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    assert!(orch.store().is_none());
}

#[tokio::test]
async fn submit_with_timeout_sets_deadline() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    orch.submit_dag(wf.clone(), make_linear_dag(), Some(30), None)
        .await
        .unwrap();

    // deadline 行为化断言：短 deadline + start 后，超过时限 `is_expired` 必须成立
    // （无 deadline 时永远返回 false，两者可区分）。
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    let state = orch.get_state(&wf).unwrap();
    assert!(
        state.is_expired(),
        "submit_with_timeout must set a workflow deadline"
    );
}

// --- 工作流级硬超时主动取消 ---

/// 捕获所有 broadcast 调用的 mock transport，用于断言超时监控发出了取消广播。
struct BroadcastCaptureTransport {
    node_id: NodeId,
    broadcasts: StdMutex<Vec<(String, Vec<u8>)>>,
    /// 自投递到本节点的事件（`inject_local_event`）。gossip 广播不回环，
    /// 所以"本地也要处理"的广播必须从这里进来——记录它才能验证本地腿存在。
    injected: StdMutex<Vec<NetworkEvent>>,
}

impl BroadcastCaptureTransport {
    fn new(node_id: &str) -> Self {
        Self {
            node_id: NodeId::from(node_id.to_string()),
            broadcasts: StdMutex::new(Vec::new()),
            injected: StdMutex::new(Vec::new()),
        }
    }

    fn take_broadcasts(&self) -> Vec<(String, Vec<u8>)> {
        self.broadcasts.lock().unwrap().drain(..).collect()
    }

    fn take_injected(&self) -> Vec<NetworkEvent> {
        self.injected.lock().unwrap().drain(..).collect()
    }
}

#[async_trait::async_trait]
impl Transport for BroadcastCaptureTransport {
    fn node_id(&self) -> &NodeId {
        &self.node_id
    }
    fn local_peer_id(&self) -> &str {
        "capture-peer"
    }
    async fn broadcast(&self, topic: &str, data: Vec<u8>) -> Result<()> {
        self.broadcasts
            .lock()
            .unwrap()
            .push((topic.to_string(), data));
        Ok(())
    }
    async fn subscribe(&self, _topic: &str) -> Result<()> {
        Ok(())
    }
    fn inject_local_event(&self, event: NetworkEvent) -> bool {
        self.injected.lock().unwrap().push(event);
        true
    }
    async fn recv_event(&self) -> Option<NetworkEvent> {
        None
    }
    async fn dial(&self, _addr: &str) -> Result<()> {
        Ok(())
    }
    async fn add_gossip_peer(&self, _peer_id: &str) -> Result<()> {
        Ok(())
    }
    fn listen_addresses(&self) -> Result<ListenAddresses> {
        Ok(ListenAddresses {
            endpoint_id: "capture".to_string(),
            relay_url: None,
            direct_addrs: Vec::new(),
            endpoint_addr: "capture".to_string(),
        })
    }
    async fn send_direct_request(
        &self,
        _peer_id_str: &str,
        _request: &DirectRequest,
    ) -> Result<DirectResponse> {
        Err(ActantError::Internal("not implemented".into()))
    }
    async fn discover_peers(&self) -> Result<Vec<PeerId>> {
        Ok(Vec::new())
    }
    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

/// 关键测试：注入网络后，工作流超时触发 CancelBroadcast 广播。
#[tokio::test]
async fn workflow_timeout_broadcasts_cancel_when_network_set() {
    use crate::common::wire::{WireEnvelope, WireMessage, TOPIC_CANCEL};

    // 配置极短的轮询间隔与超时窗口，确保测试在 1s 内完成。
    let mut config = ActantConfig::default();
    config.workflow.state_poll_interval_ms = 20;
    let transport = Arc::new(BroadcastCaptureTransport::new("n1"));
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_config(config)
        .with_network(transport.clone());

    let wf = WorkflowId::from("wf-timeout");
    // deadline=10ms：start 后立即进入超时。
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), Some(10), None)
        .await
        .unwrap();
    // start 设置 started_at_ms，启动超时计时。
    // 将根任务标记为 Running，使其成为超时时需要取消的运行中任务。
    orch.mark_task_running(&wf, &roots[0].id).unwrap();

    // 启动超时监控。
    let cancel_tx = orch.start_time_watcher();

    // 轮询等待广播发生（最多 2s）。
    let mut captured = Vec::new();
    for _ in 0..200 {
        captured = transport.take_broadcasts();
        if !captured.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let _ = cancel_tx.send(true);

    // 至少应有一条广播到 TOPIC_CANCEL 的消息。
    let cancel_msgs: Vec<&(String, Vec<u8>)> =
        captured.iter().filter(|(t, _)| t == TOPIC_CANCEL).collect();
    assert!(
        !cancel_msgs.is_empty(),
        "timeout watcher should broadcast at least one CancelBroadcast, got: {:?}",
        captured.iter().map(|(t, _)| t).collect::<Vec<_>>()
    );

    // 解码验证内容：全部非终态任务（Running 的 roots[0] + 尚未派发的
    // Pending 后继）必须各收到一条取消广播，workflow_id 匹配超时的工作流。
    // 广播集合 = 超时 watcher 预采集的 Running + complete_terminal 统一收口的
    // 快照非终态任务，顺序不敏感。
    let mut cancelled_task_ids: Vec<String> = Vec::new();
    for (topic, data) in &cancel_msgs {
        assert_eq!(topic, TOPIC_CANCEL);
        match WireEnvelope::decode(data).expect("valid envelope").0 {
            WireMessage::CancelBroadcast(m) => {
                assert_eq!(m.workflow_id, wf);
                cancelled_task_ids.push(m.task_id.0);
            }
            other => panic!("expected CancelBroadcast, got {other:?}"),
        }
    }
    cancelled_task_ids.sort();
    cancelled_task_ids.dedup();
    assert_eq!(
        cancelled_task_ids,
        vec!["t1", "t2", "t3"],
        "every non-terminal task must be broadcast on workflow timeout"
    );

    // 工作流应已进入 Failed 终态。
    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Failed);
}

/// 关键回归：工作流超时不仅 gossip 广播（只到邻居），还必须**自投递**到
/// 本节点事件通道。
///
/// 没有这一腿时，本节点自己执行的在途任务不会被取消：工作流已 `Failed`，而
/// 阻塞在任务等待上的 flow 体永久挂起（实测本地句柄在 10s 观察窗内始终
/// running）。故本测试断言的正是"广播 + 自投递"必须成对出现，且字节一致。
#[tokio::test]
async fn workflow_timeout_self_delivers_cancel_locally() {
    use crate::common::wire::{WireEnvelope, WireMessage, TOPIC_CANCEL};
    use crate::runtime::network::{NetworkEvent, NetworkMessage};

    let mut config = ActantConfig::default();
    config.workflow.state_poll_interval_ms = 20;
    let transport = Arc::new(BroadcastCaptureTransport::new("n1"));
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_config(config)
        .with_network(transport.clone());

    let wf = WorkflowId::from("wf-self-deliver");
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), Some(10), None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();

    let cancel_tx = orch.start_time_watcher();

    let mut injected = Vec::new();
    for _ in 0..200 {
        injected = transport.take_injected();
        if !injected.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let _ = cancel_tx.send(true);

    // 自投递覆盖全部非终态任务：Running 的 roots[0] 由 watcher 预采集，
    // Pending 的 t2/t3 由 complete_terminal 统一收口。
    assert_eq!(
        injected.len(),
        3,
        "timeout watcher must self-deliver one cancel event per non-terminal task; \
         gossip broadcast does NOT loop back to the sender"
    );
    let NetworkEvent::Message(NetworkMessage { topic, data }) = &injected[0] else {
        panic!(
            "expected a self-delivered Message event, got {:?}",
            injected[0]
        );
    };
    assert_eq!(
        topic, TOPIC_CANCEL,
        "self-delivered event must ride the cancel topic so the router's \
         existing TopicRoute::Cancel branch handles it"
    );
    // 自投递腿与广播腿同批产生：注入的事件覆盖全部非终态任务即可，单条
    // 内容断言交给上一测试（同一对生产路径）。
    let decoded = match WireEnvelope::decode(data).expect("valid envelope").0 {
        WireMessage::CancelBroadcast(m) => m,
        other => panic!("expected CancelBroadcast, got {other:?}"),
    };
    assert_eq!(decoded.workflow_id, wf);
}

/// 回归：注入网络后，派发的工作流任务必须携带本节点 endpoint addr。
///
/// `origin_node` 是逻辑名（Python 嵌入下等于 Runtime.name），不能作为网络
/// 地址；远端 completion 会优先使用 `origin_endpoint_addr` 直连回编排节点。
#[tokio::test]
async fn workflow_tasks_carry_origin_endpoint_addr_when_network_set() {
    let transport = Arc::new(BroadcastCaptureTransport::new("n1"));
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_network(transport);

    let wf = WorkflowId::from("wf-origin-addr");
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    assert!(
        !roots.is_empty(),
        "workflow should expose at least one root"
    );
    for task in &roots {
        assert_eq!(
            task.origin_endpoint_addr.as_deref(),
            Some("capture"),
            "dispatched workflow task must carry the local endpoint addr"
        );
    }
}

/// 回归测试：未注入网络时，超时监控仍标记工作流失败但不广播取消。
#[tokio::test]
async fn workflow_timeout_without_network_marks_failed_without_broadcast() {
    let mut config = ActantConfig::default();
    config.workflow.state_poll_interval_ms = 20;
    // 不调用 with_network，模拟无网络场景（单元测试）。
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_config(config);

    let wf = WorkflowId::from("wf-no-net");
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), Some(10), None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();

    let cancel_tx = orch.start_time_watcher();

    // 等待监控至少轮询一次（state_poll_interval_ms=20，等待 100ms 足够）。
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let _ = cancel_tx.send(true);

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(
        state.state,
        Phase::Failed,
        "workflow should be marked Failed even without network"
    );
}

#[tokio::test]
async fn get_dag_returns_submitted_dag() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");
    orch.submit(wf.clone(), make_diamond_dag()).await.unwrap();

    let dag = orch.get_dag(&wf).unwrap();
    assert_eq!(dag.node_count(), 4);
}

#[tokio::test]
async fn get_state_returns_none_for_unknown_workflow() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    assert!(orch.get_state(&WorkflowId::from("nonexistent")).is_none());
}

// get_result 返回 pack_group 打包的所有已完成任务结果（与 store 路径一致）。
// get_results 解包 get_result 的返回值，得到 Vec<Vec<u8>>。
// 结果按 task_id 升序排序，保证确定性（HashMap 迭代顺序未定义）。

#[tokio::test]
async fn get_result_returns_packed_group_after_completion() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");

    let mut dag = Dag::new();
    dag.add_node(make_node("t1", "only")).unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();

    orch.on_task_completed(&wf, &TaskId::from("t1"), b"final".to_vec(), None)
        .await
        .unwrap();

    // get_result 返回 pack_group 编码的字节（与 store 路径一致）。
    let packed = orch.get_result(&wf).await.expect("should have result");
    assert_eq!(
        packed,
        crate::common::pack_group(&[b"final".to_vec()]).unwrap()
    );

    // get_results 解包得到原始任务结果列表。
    let results = orch.get_results(&wf).await.expect("should have results");
    assert_eq!(results, vec![b"final".to_vec()]);
}

#[tokio::test]
async fn get_results_orders_by_task_id_deterministically() {
    // 多任务工作流：验证结果按 task_id 升序排序，而非 HashMap 随机顺序。
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-multi");

    let mut dag = Dag::new();
    // 故意用非字母序的提交顺序，且 task_id 字典序与提交序不同。
    dag.add_node(make_node("t3", "third")).unwrap();
    dag.add_node(make_node("t1", "first")).unwrap();
    dag.add_node(make_node("t2", "second")).unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();

    // 按非字典序完成，排除"提交即排序"的巧合。
    orch.on_task_completed(&wf, &TaskId::from("t2"), b"r2".to_vec(), None)
        .await
        .unwrap();
    orch.on_task_completed(&wf, &TaskId::from("t3"), b"r3".to_vec(), None)
        .await
        .unwrap();
    orch.on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();

    let results = orch.get_results(&wf).await.expect("should have results");
    // 期望按 task_id 升序：t1, t2, t3 → r1, r2, r3
    assert_eq!(
        results,
        vec![b"r1".to_vec(), b"r2".to_vec(), b"r3".to_vec()]
    );
}

/// 结果键只由 `pack_group`（TAG_GROUP）写入：解码失败即数据损坏，必须拒绝
/// 返回，而不是把不可解析的字节当作"单结果"暴露给调用方。
#[tokio::test]
async fn get_results_rejects_corrupt_payload() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let wf = WorkflowId::from("wf-get-results-corrupt");
    store
        .put_batch(&[(super::keys::result_key(&wf), vec![0x7F, 0x01, 0x02])])
        .await
        .unwrap();

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store);
    assert!(
        orch.get_results(&wf).await.is_none(),
        "corrupt result payload must not be surfaced as a single result"
    );
}

/// 打包结果损坏时，恢复不得把整段字节塞成某个完成任务的结果。
#[tokio::test]
async fn corrupt_packed_result_is_not_treated_as_single_result() {
    use crate::runtime::workflow::WorkflowExecution;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let wf = WorkflowId::from("wf-corrupt-packed-result");
    let t1 = TaskId::from("t1");

    let mut exec = WorkflowExecution::new(wf.clone(), vec![t1.clone()]);
    exec.mark_task_completed(&t1, b"r1".to_vec(), None);
    // 模拟 rkyv 快照的形态：Completed 但结果不在执行快照里。
    exec.tasks.get_mut(&t1).unwrap().result = None;
    store
        .put_batch(&[(super::keys::result_key(&wf), vec![0x7F, 0x01, 0x02])])
        .await
        .unwrap();

    let missing = super::persistence::restore_task_results(&store, &wf, &mut exec).await;

    assert_eq!(
        missing,
        vec![t1.clone()],
        "corrupt packed result must count as missing"
    );
    assert!(
        exec.tasks[&t1].result.is_none(),
        "corrupt packed bytes must not be assigned as a task result"
    );
}

#[tokio::test]
async fn get_result_returns_none_when_no_completed_tasks() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-empty");

    let mut dag = Dag::new();
    dag.add_node(make_node("t1", "pending")).unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();

    // 任务未完成，无结果。
    assert_eq!(orch.get_result(&wf).await, None);
    assert_eq!(orch.get_results(&wf).await, None);
}

#[tokio::test]
async fn start_propagates_retry_policy_from_dag_node() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-1");

    let mut dag = Dag::new();
    let mut node = make_node("t1", "retryable");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 5,
        delay_ms: 1000,
        backoff_multiplier: 2.0,
        max_delay_ms: 60000,
    });
    dag.add_node(node).unwrap();

    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();

    assert_eq!(roots.len(), 1);
    let policy = roots[0].retry_policy.as_ref().unwrap();
    assert_eq!(policy.max_retries, 5);
    assert_eq!(policy.delay_ms, 1000);
}

// ---- should_claim_workflow 一致性哈希 vs claim_workflow 退让逻辑对齐性 ----

/// 验证 `should_claim_workflow`（一致性哈希决策）与 `claim_workflow`（租约退让）
/// 两条路径策略对齐：当租约仍有效且不属于本节点时直接退让，仅当租约过期或
/// 归属本节点时才认领，避免一致性哈希指定的认领者因退让逻辑而让权给非指定节点。
#[test]
fn failover_claim_strategy_aligned_with_consistent_hash() {
    // should_claim_workflow 使用一致性哈希决定认领权。
    // claim_workflow 与之一致：当租约仍有效且不属于本节点时直接退让，
    // 仅当租约过期或归属本节点时才认领，两种策略不会矛盾。
    let candidates = vec!["node_a".to_string(), "node_b".to_string()];

    // 暴力搜索一个 key 使一致性哈希指向 node_b 而非 node_a
    let mut conflict_key = String::new();
    for i in 0..10000 {
        let key = format!("wf-{}", i);
        if should_claim_workflow(&key, "node_b", &candidates)
            && !should_claim_workflow(&key, "node_a", &candidates)
        {
            conflict_key = key;
            break;
        }
    }
    assert!(
        !conflict_key.is_empty(),
        "should find a key mapping to node_b via consistent hash"
    );

    assert!(should_claim_workflow(&conflict_key, "node_b", &candidates));
    assert!(!should_claim_workflow(&conflict_key, "node_a", &candidates));
}

/// 高扇出 DAG 基准测试：1 root → N children。
///
/// 测量端到端热点路径（submit → start → complete root → complete all children）
/// 在不同扇出度下的耗时，作为 orchestrator 状态机扩展性能的回归基线。
/// 不做绝对耗时断言（CI 环境噪声大），仅验证正确性与相对增长趋势。
#[tokio::test]
async fn high_fanout_dag_completes_correctly() {
    for &fanout in &[10usize, 100, 500] {
        let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
        let wf = WorkflowId::from(format!("wf-fanout-{fanout}"));

        let mut dag = Dag::new();
        dag.add_node(make_node("root", "root")).unwrap();
        for i in 0..fanout {
            let child_id = format!("c{i}");
            dag.add_node(make_node(&child_id, &child_id)).unwrap();
            dag.add_edge(TaskId::from("root"), TaskId::from(child_id))
                .unwrap();
        }

        let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
        assert_eq!(roots.len(), 1, "fanout={fanout}: single root");

        // 完成 root，应一次性释放全部 fanout 个子任务。
        let (ready, terminal) = orch
            .on_task_completed(&wf, &TaskId::from("root"), b"r".to_vec(), None)
            .await
            .unwrap();
        assert!(
            !terminal,
            "fanout={fanout}: workflow not terminal after root"
        );
        assert_eq!(
            ready.len(),
            fanout,
            "fanout={fanout}: all children ready after root"
        );

        // 逐个完成子任务；最后一个应触发 workflow 终态。
        for i in 0..fanout {
            let child_id = TaskId::from(format!("c{i}"));
            let (_, terminal) = orch
                .on_task_completed(&wf, &child_id, b"c".to_vec(), None)
                .await
                .unwrap();
            let is_last = i == fanout - 1;
            assert_eq!(
                terminal, is_last,
                "fanout={fanout}: terminal flag mismatch at child {i}"
            );
        }

        let state = orch.get_state(&wf).unwrap();
        assert_eq!(
            state.state,
            Phase::Completed,
            "fanout={fanout}: workflow completed"
        );
    }
}

// ---- 持久化恢复（重建 Orchestrator 内存状态 + 运行中任务重置为 Pending）----

/// 恢复出的 ready 任务同样在派发时签名，故恢复配置须与节点侧校验密钥一致。
fn recover_config() -> ActantConfig {
    ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    }
}

/// 进程崩溃后从 Store 恢复：DAG/exec/pending 被重建，已完成任务保留，
/// 运行中任务被重置为 Pending，恢复后的 Orchestrator 可继续推进至终态。
///
/// 模拟时间线：submit → start → 完成 t1 → t2 变为 Running → 未落盘时崩溃。
/// 恢复后 t2 应被重置为 Pending（可重新调度），t1 保持 Completed。
#[tokio::test]
async fn recover_reconstructs_workflow_and_resumes_to_terminal() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();

    // 写入并推进到"崩溃点"：t1 完成、t2 Running。
    let wf = WorkflowId::from("wf-recover-1");
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    assert_eq!(roots.len(), 1);
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 1);
    orch.mark_task_running(&wf, &TaskId::from("t2")).unwrap();
    // 显式落盘非终态进度（模拟后台 flush），相当于崩溃前的最后检查点。
    orch.flush_dirty().await.unwrap();
    drop(orch);

    // 模拟重启：从同一 Store 恢复 Orchestrator 内存状态。
    let recovered = Orchestrator::recover(store, recover_config(), None)
        .await
        .unwrap();
    assert!(recovered.has_workflow(&wf));

    let state = recovered.get_state(&wf).unwrap();
    assert!(
        !state.is_terminal(),
        "recovered workflow must not be terminal"
    );
    assert_eq!(state.state, Phase::Running);
    // t1 已完成 → 保留 Completed；t2 曾 Running → 重置为 Pending。
    assert_eq!(state.tasks[&TaskId::from("t1")].state, Phase::Completed);
    assert_eq!(state.tasks[&TaskId::from("t2")].state, Phase::Pending);
    assert_eq!(state.tasks[&TaskId::from("t3")].state, Phase::Pending);

    // 待调度任务重新浮出为 ready：仅 state == Pending 且 pending == 0 的任务
    // 会被重建派发。t1 已 Completed，绝不能被重跑（副作用重复执行）；
    // t2 曾 Running，恢复时被重置为 Pending，是唯一应重新派发的任务。
    let mut ready_ids: Vec<String> = recovered
        .recover_ready_tasks()
        .into_iter()
        .map(|t| t.id.to_string())
        .collect();
    ready_ids.sort();
    assert_eq!(ready_ids, vec!["t2".to_string()]);

    // 恢复后的 Orchestrator 可继续推进：完成 t2、t3 后工作流进入 Completed。
    recovered
        .on_task_completed(&wf, &TaskId::from("t2"), b"r2".to_vec(), None)
        .await
        .unwrap();
    let (_, terminal) = recovered
        .on_task_completed(&wf, &TaskId::from("t3"), b"r3".to_vec(), None)
        .await
        .unwrap();
    assert!(terminal);
    assert_eq!(recovered.get_state(&wf).unwrap().state, Phase::Completed);
}

// ---- 终态守卫（迟到完成不得复活终态工作流）----

/// 取消后 worker 迟到回传完成：`on_task_completed` 应被守卫拒绝——
/// 工作流保持 Cancelled，任务状态与结果不被改写，不返回任何 ready 后继。
#[tokio::test]
async fn late_completion_after_cancel_does_not_change_terminal_state() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-late-cancel");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.cancel(&wf).await.unwrap();

    let (ready, terminal) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"late".to_vec(), None)
        .await
        .unwrap();

    assert!(ready.is_empty(), "no ready successors may be returned");
    assert!(
        !terminal,
        "skipped late completion must not report a fresh terminal transition"
    );

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(
        state.state,
        Phase::Cancelled,
        "workflow must stay Cancelled"
    );
    let t1 = state.tasks.get(&TaskId::from("t1")).unwrap();
    assert_eq!(t1.state, Phase::Cancelled, "task must stay Cancelled");
    assert!(t1.result.is_none(), "late result must not be attached");
    assert_eq!(state.succeeded_count(), 0);
}

/// 失败（FailFast）后迟到的完成结果不得把 Failed 工作流复活为 Completed。
#[tokio::test]
async fn late_completion_after_failure_does_not_revive_workflow() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-late-fail");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.fail_task(&wf, &TaskId::from("t1"), "boom".to_string(), None)
        .await
        .unwrap();
    assert_eq!(orch.get_state(&wf).unwrap().state, Phase::Failed);

    let (ready, terminal) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"late".to_vec(), None)
        .await
        .unwrap();

    assert!(ready.is_empty());
    assert!(!terminal);
    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Failed, "workflow must stay Failed");
    let t1 = state.tasks.get(&TaskId::from("t1")).unwrap();
    assert_eq!(t1.state, Phase::Failed);
    assert!(t1.result.is_none());
}

// ---- submit_with_timeout 的 deadline 持久化 ----

/// 设置 deadline 后经 flush 落盘，重启 recover 后 deadline 仍在。
#[tokio::test]
async fn submit_with_timeout_persists_deadline_across_recover() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let wf = WorkflowId::from("wf-deadline");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), Some(30), None)
        .await
        .unwrap();
    // deadline 设置晚于 submit 的同步落盘，必须经脏标记随 flush 落盘。
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), None)
        .await
        .unwrap();
    assert!(recovered.has_workflow(&wf));
    // deadline 行为化断言：恢复并等待超过时限后 `is_expired` 必须成立——
    // deadline 未随快照恢复时（None）永远返回 false，两者可区分。
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    let state = recovered.get_state(&wf).unwrap();
    assert!(
        state.is_expired(),
        "deadline must survive persist + recover"
    );
}

// ---- 超时失败的工作流写入 Failed 事件 ----

/// 工作流级硬超时触发后，除状态翻转外还应向 `workflow:{id}` topic 写入
/// `JournalEvent::Failed` 事件（对齐 fail_task 路径）。
#[tokio::test]
async fn workflow_timeout_writes_failed_event_to_event_log() {
    use crate::runtime::state::log::{EventLog, MemoryEventLog};
    use crate::runtime::workflow::orchestrator::types::JournalEvent;

    let mut config = ActantConfig::default();
    config.workflow.state_poll_interval_ms = 20;
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_config(config)
        .with_event_log(event_log.clone());

    let wf = WorkflowId::from("wf-timeout-event");
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), Some(10), None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();

    let cancel_tx = orch.start_time_watcher();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let _ = cancel_tx.send(true);

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Failed);

    let topic = format!("workflow:{}", wf.as_str());
    let entries = event_log.read_after(&topic, None).unwrap();
    let has_failed_event = entries.iter().any(|entry| {
        postcard::from_bytes::<JournalEvent>(&entry.payload)
            .is_ok_and(|p| matches!(p, JournalEvent::Failed { .. }))
    });
    assert!(
        has_failed_event,
        "timeout must append a Failed event to topic {topic}"
    );
}

// ───────────────────────── 派发代数（attempt）递增测试 ─────────────────────────

/// orchestrator 驱动重试：任务失败且节点 RetryPolicy 有余量时，裁决为重试
/// ——任务从 Running 重置回 Pending，attempt 递增并随新派发携带。
#[tokio::test]
async fn handle_task_failure_retries_with_incremented_attempt_and_carries_it_on_dispatch() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-attempt-retry");

    let mut dag = Dag::new();
    let mut node = make_node("t1", "retryable");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 2,
        delay_ms: 0,
        backoff_multiplier: 2.0,
        max_delay_ms: 60000,
    });
    dag.add_node(node).unwrap();
    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    assert_eq!(roots[0].attempt, 0, "first dispatch must carry attempt 0");

    // 真实失败结果只能来自已派发的任务：先标记 Running 再回灌失败。
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    let FailureOutcome::Retry(task_def, _delay_ms) = orch
        .handle_task_failure(&wf, &TaskId::from("t1"), "boom".into(), None)
        .await
        .unwrap()
    else {
        panic!("task with retry budget must be scheduled for orchestrator retry");
    };
    let task_def = *task_def;
    assert_eq!(
        task_def.attempt, 1,
        "retry dispatch must carry the incremented attempt"
    );

    let state = orch.get_state(&wf).unwrap();
    let t1 = &state.tasks[&TaskId::from("t1")];
    assert_eq!(
        t1.attempt(),
        1,
        "TaskState.attempt must record the new dispatch generation"
    );
    assert_eq!(
        t1.state,
        Phase::Pending,
        "orchestrator retry resets the task to Pending (awaiting redispatch)"
    );
}

/// 重试等待按 `backoff_multiplier` 指数增长，并被 `max_delay_ms` 钳制。
#[tokio::test]
async fn handle_task_failure_applies_retry_backoff_and_cap() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-backoff");

    let mut dag = Dag::new();
    let mut node = make_node("t1", "retryable");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 3,
        delay_ms: 100,
        backoff_multiplier: 3.0,
        max_delay_ms: 500,
    });
    dag.add_node(node).unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();

    let mut delays = Vec::new();
    for _ in 0..3 {
        orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
        let FailureOutcome::Retry(_, delay) = orch
            .handle_task_failure(&wf, &TaskId::from("t1"), "boom".into(), None)
            .await
            .unwrap()
        else {
            panic!("retry budget remains");
        };
        delays.push(delay);
    }
    assert_eq!(
        delays,
        vec![100, 300, 500],
        "delay must grow by backoff_multiplier and stop at max_delay_ms"
    );
}

/// 重试余量耗尽后失败为终局（返回 `Final`，fail-fast 下工作流进入 Failed）。
#[tokio::test]
async fn handle_task_failure_exhausts_budget_then_fails_workflow() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-retry-exhausted");

    let mut dag = Dag::new();
    let mut node = make_node("t1", "retryable");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 1,
        delay_ms: 0,
        backoff_multiplier: 2.0,
        max_delay_ms: 60000,
    });
    dag.add_node(node).unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();

    // 第一次失败：余量 1 → 重试。
    let retry = orch
        .handle_task_failure(&wf, &TaskId::from("t1"), "boom-1".into(), None)
        .await
        .unwrap();
    assert!(
        matches!(retry, FailureOutcome::Retry(..)),
        "first failure must be retried"
    );

    // 第二次失败前任务处于重试 Pending：先标记 Running 再失败（余量 0）。
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    let final_verdict = orch
        .handle_task_failure(&wf, &TaskId::from("t1"), "boom-2".into(), None)
        .await
        .unwrap();
    assert!(
        matches!(final_verdict, FailureOutcome::Final),
        "exhausted retry budget must settle the failure terminally"
    );

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Failed);
}

/// 迟到失败守卫：重试在途（Pending 且 retry_count > 0）时到达的重复失败
/// 返回 `Ignored`（与终局可区分——结果回灌是 at-least-once，重复失败不得
/// 被当作终局发布），不得把已排定重试的任务改写为 Failed。
#[tokio::test]
async fn handle_task_failure_ignores_late_duplicate_while_retry_pending() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-retry-late");

    let mut dag = Dag::new();
    let mut node = make_node("t1", "retryable");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 3,
        delay_ms: 0,
        backoff_multiplier: 2.0,
        max_delay_ms: 60000,
    });
    dag.add_node(node).unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();

    let retry = orch
        .handle_task_failure(&wf, &TaskId::from("t1"), "boom".into(), None)
        .await
        .unwrap();
    assert!(
        matches!(retry, FailureOutcome::Retry(..)),
        "first failure schedules a retry"
    );

    // 重试已排定（任务回到 Pending 且 retry_count=1）：迟到重复失败被忽略，
    // 且裁决必须显式为 Ignored——调用方据此不发布终态、不结算句柄。
    let late = orch
        .handle_task_failure(&wf, &TaskId::from("t1"), "boom-duplicate".into(), None)
        .await
        .unwrap();
    assert!(
        matches!(late, FailureOutcome::Ignored),
        "late duplicate failure while retry is pending must be ignored (distinct from final)"
    );

    let state = orch.get_state(&wf).unwrap();
    let t1 = &state.tasks[&TaskId::from("t1")];
    assert_eq!(t1.state, Phase::Pending, "task stays Pending for retry");
    assert_eq!(state.state, Phase::Running, "workflow must not fail");
}

/// 故障转移重派发：Running 任务重置 Pending 时 attempt 递增并随新派发携带。
#[tokio::test]
async fn reschedule_incomplete_tasks_increments_attempt_and_carries_it_on_dispatch() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-attempt-resched");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();

    let rescheduled = orch.reschedule_incomplete_tasks(&wf).unwrap();
    assert_eq!(rescheduled.len(), 1);
    assert_eq!(
        rescheduled[0].id,
        TaskId::from("t1"),
        "only the running task should be rescheduled"
    );
    assert_eq!(
        rescheduled[0].attempt, 1,
        "failover redispatch must carry the incremented attempt"
    );

    // 再次重派发（新一轮故障转移）继续递增。
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    let rescheduled = orch.reschedule_incomplete_tasks(&wf).unwrap();
    assert_eq!(rescheduled[0].attempt, 2);
}

/// 接管方只拿到远端快照时，恢复出来的 Pending 任务必须被重新派发。
///
/// `restore_workflow_from_bytes` 会把非终态任务重置为 Pending 并推进 attempt，
/// 因此"只认 Running"的重派发逻辑在接管路径上一个任务都拿不到——工作流停在
/// Running 却永不推进（现象：接管后任务永久 Pending）。
#[tokio::test]
async fn reschedule_incomplete_tasks_redispatches_pending_tasks_from_remote_snapshot() {
    let wf = WorkflowId::from("wf-resched-pending");

    // 源编排器：t1 在途（Running）。
    let src = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    src.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    src.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    let (dag_bytes, exec_bytes, pending_bytes, result_bytes) = src
        .get_workflow_state_bytes(&wf)
        .await
        .expect("source state bytes");

    // 接管方：只有远端快照，没有本地执行历史。
    let dst = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    dst.restore_workflow_from_bytes(
        &wf,
        Some(dag_bytes),
        Some(exec_bytes),
        Some(pending_bytes),
        Some(result_bytes),
    )
    .await;
    assert_eq!(
        dst.get_state(&wf).unwrap().tasks[&TaskId::from("t1")].state,
        Phase::Pending,
        "恢复后的非终态任务应为 Pending"
    );

    let rescheduled = dst.reschedule_incomplete_tasks(&wf).unwrap();
    assert_eq!(rescheduled.len(), 1, "接管方必须拿到可派发的任务");
    assert_eq!(rescheduled[0].id, TaskId::from("t1"));
    assert_eq!(
        rescheduled[0].attempt, 1,
        "恢复时已推进过 attempt，重派发不得再递增（否则白涨一代）"
    );
}

// ───────────────────────── complete_task 入口 attempt fencing 测试 ─────────────────────────
/// 故障转移重派发后（attempt=1），旧代（attempt=0）在途执行的迟到完成结果在
/// `complete_task` 入口被丢弃：任务保持 Pending、后继不被调度、无终态推进；
/// 当代（attempt=1）结果正常接受并调度后继。
#[tokio::test]
async fn complete_task_drops_stale_attempt_result_and_accepts_current() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-fencing-complete");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();

    // 故障转移：t1 重置 Pending，attempt 0 → 1
    let rescheduled = orch.reschedule_incomplete_tasks(&wf).unwrap();
    assert_eq!(rescheduled[0].attempt, 1);

    // 旧代（attempt 0）迟到完成 → 丢弃：t1 保持 Pending，t2 不 ready。
    let info = orch
        .complete_task(&wf, &TaskId::from("t1"), b"stale".to_vec(), Some(0))
        .await
        .unwrap();
    assert!(
        info.ready_successors.is_empty(),
        "stale result must not schedule successors"
    );
    assert!(!info.workflow_terminal);
    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.tasks[&TaskId::from("t1")].state, Phase::Pending);
    assert!(state.tasks[&TaskId::from("t1")].result.is_none());

    // 当代（attempt 1）完成 → 接受：t2 ready。
    let info = orch
        .complete_task(&wf, &TaskId::from("t1"), b"fresh".to_vec(), Some(1))
        .await
        .unwrap();
    assert_eq!(
        info.ready_successors.len(),
        1,
        "current-generation result must schedule the successor"
    );
    assert_eq!(
        info.ready_successors[0],
        TaskId::from("t2"),
        "current-generation result must schedule the successor"
    );
    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.tasks[&TaskId::from("t1")].state, Phase::Completed);
    assert_eq!(
        state.tasks[&TaskId::from("t1")]
            .result
            .as_deref()
            .map(|v| v.as_slice()),
        Some(b"fresh".as_slice())
    );
}

/// `on_task_completed`（公共入口）在结果通路未携带 attempt 时传 `None`：
/// fencing 放行，行为与协议扩展前一致（向后兼容）。
#[tokio::test]
async fn on_task_completed_without_attempt_info_still_accepts_results() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-fencing-compat");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    let (ready, terminal) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    assert!(!terminal);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].id, TaskId::from("t2"));
}

// ───────────────────────── 统一工作流历史（快照 + 事件重放）─────────────────────────

use crate::runtime::state::log::{EventLog, MemoryEventLog};
use crate::runtime::workflow::orchestrator::types::JournalEvent;
use crate::runtime::workflow::WaitCondition;

/// 读取工作流 topic 的全部事件并解码。
fn read_history(event_log: &MemoryEventLog, wf: &WorkflowId) -> Vec<JournalEvent> {
    let topic = format!("workflow:{}", wf.as_str());
    event_log
        .read_after(&topic, None)
        .unwrap()
        .into_iter()
        .map(|entry| postcard::from_bytes(&entry.payload).unwrap())
        .collect()
}

fn event_names(events: &[JournalEvent]) -> Vec<&'static str> {
    events
        .iter()
        .map(|p| match p {
            JournalEvent::Submitted { .. } => "Submitted",
            JournalEvent::NodeAdded { .. } => "NodeAdded",
            JournalEvent::Started { .. } => "Started",
            JournalEvent::TaskCompleted { .. } => "TaskCompleted",
            JournalEvent::TaskFailed { .. } => "TaskFailed",
            JournalEvent::TaskCancelled { .. } => "TaskCancelled",
            JournalEvent::Completed { .. } => "Completed",
            JournalEvent::Cancelled { .. } => "Cancelled",
            JournalEvent::Failed { .. } => "Failed",
            JournalEvent::WaitPointRegistered { .. } => "WaitPointRegistered",
            JournalEvent::SignalReceived { .. } => "SignalReceived",
            JournalEvent::TimerFired { .. } => "TimerFired",
            JournalEvent::ContextValue { .. } => "ContextValue",
            JournalEvent::Recovered { .. } => "Recovered",
            JournalEvent::NodesSealed { .. } => "NodesSealed",
            JournalEvent::DeadlineSet { .. } => "DeadlineSet",
            JournalEvent::Evicted { .. } => "Evicted",
            JournalEvent::StartedAt { .. } => "StartedAt",
        })
        .collect()
}

/// submit 是节点新增的唯一变更点：整图提交时每个节点追加一条 NodeAdded 事件。
#[tokio::test]
async fn submit_appends_node_added_event_per_node() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-node-added");

    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();

    let names = event_names(&read_history(&event_log, &wf));
    assert_eq!(
        names.iter().filter(|n| **n == "Submitted").count(),
        1,
        "exactly one Submitted event, got {names:?}"
    );
    assert_eq!(
        names.iter().filter(|n| **n == "NodeAdded").count(),
        3,
        "one NodeAdded event per DAG node, got {names:?}"
    );
    // NodeAdded 携带完整节点定义（增量提交的可重建前提）。
    let nodes: Vec<String> = read_history(&event_log, &wf)
        .into_iter()
        .filter_map(|p| match p {
            JournalEvent::NodeAdded { node, .. } => Some(node.task_id.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(nodes.len(), 3);
    assert!(nodes.contains(&"t1".to_string()));
    assert!(nodes.contains(&"t2".to_string()));
    assert!(nodes.contains(&"t3".to_string()));

    // NodeAdded 携带节点定义与实际前驱，journal 可独立重建边与 pending。
    let deps_by_node: Vec<(String, Vec<String>)> = read_history(&event_log, &wf)
        .into_iter()
        .filter_map(|p| match p {
            JournalEvent::NodeAdded { node, deps, .. } => Some((
                node.task_id.to_string(),
                deps.iter().map(|d| d.to_string()).collect(),
            )),
            _ => None,
        })
        .collect();
    assert!(deps_by_node
        .iter()
        .any(|(id, deps)| id == "t1" && deps.is_empty()));
    assert!(deps_by_node
        .iter()
        .any(|(id, deps)| id == "t2" && deps == &vec!["t1".to_string()]));
    assert!(deps_by_node
        .iter()
        .any(|(id, deps)| id == "t3" && deps == &vec!["t2".to_string()]));
}

/// recover = 快照 + 其后事件重放：快照水位之后的 TaskCompleted 事件（携带
/// 结果）被重放，崩溃前未落盘的完成进度得以恢复；恢复后 Pending 且依赖
/// 满足的任务重派发、已完成任务不重跑（红线语义）。
#[tokio::test]
async fn recover_replays_events_after_snapshot_watermark() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-replay-1");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    assert_eq!(roots.len(), 1);
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    // 快照落盘：水位停在 Started（运行态不入 journal）。
    orch.flush_dirty().await.unwrap();
    // 崩溃前未落盘的完成：TaskCompleted 事件只存在于历史。
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 1);
    drop(orch);

    // 历史中确有携带结果的 TaskCompleted 事件。
    let history = read_history(&event_log, &wf);
    assert!(history.iter().any(|p| matches!(
        p,
        JournalEvent::TaskCompleted { result, .. }
            if result.as_slice() == b"r1".as_slice()
    )));

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log.clone()))
        .await
        .unwrap();
    let state = recovered.get_state(&wf).unwrap();
    assert_eq!(
        state.tasks[&TaskId::from("t1")].state,
        Phase::Completed,
        "watermark-beyond TaskCompleted event must be replayed"
    );
    assert_eq!(
        state.tasks[&TaskId::from("t1")]
            .result
            .as_deref()
            .map(|v| v.as_slice()),
        Some(b"r1".as_slice()),
        "replay must restore the result carried by the event"
    );
    assert_eq!(
        state.succeeded_count(),
        1,
        "replay must not double-count completions"
    );

    // 红线：恢复后仅 t2（Pending 且依赖满足）重派发，t1 不重跑，t3 未就绪。
    let mut ready_ids: Vec<String> = recovered
        .recover_ready_tasks()
        .into_iter()
        .map(|t| t.id.to_string())
        .collect();
    ready_ids.sort();
    assert_eq!(ready_ids, vec!["t2".to_string()]);
}

/// 重放幂等：重复应用同一事件（重复 recover、重复投递）不产生二次状态变更。
#[tokio::test]
async fn replay_is_idempotent_for_duplicate_events() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-replay-idem");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let recovered = Orchestrator::recover(store.clone(), recover_config(), Some(event_log))
        .await
        .unwrap();
    let duplicate = JournalEvent::TaskCompleted {
        workflow_id: wf.clone(),
        task_id: TaskId::from("t1"),
        result: b"r1".to_vec().into(),
    };
    // 第一次应用：真正推进（t1 此前是 Pending）。
    recovered.apply_replayed_event(duplicate.clone()).await;
    assert_eq!(
        recovered.get_state(&wf).unwrap().succeeded_count(),
        1,
        "first replay application should transition t1"
    );
    // 第二次应用：终态守卫拒绝，计数不变。
    recovered.apply_replayed_event(duplicate).await;
    let state = recovered.get_state(&wf).unwrap();
    assert_eq!(state.succeeded_count(), 1);
    assert_eq!(
        state.tasks[&TaskId::from("t1")]
            .result
            .as_deref()
            .map(|v| v.as_slice()),
        Some(b"r1".as_slice())
    );

    // 再次 recover（模拟崩溃发生在重放后落盘前）：结果一致。
    drop(recovered);
    let recovered2 = Orchestrator::recover(store, recover_config(), None)
        .await
        .unwrap();
    // 无 event_log 时不重放：快照中 t1 仍 Pending，但重复 recover 的
    // 确定性已由上方重复应用验证。
    assert_eq!(
        recovered2.get_state(&wf).unwrap().tasks[&TaskId::from("t1")].state,
        Phase::Pending
    );
}

/// 全生命周期事件种类齐备：任务路径（派发/运行/完成/失败）与等待点路径
/// （注册/信号/到期）全部进入同一历史。
#[tokio::test]
async fn workflow_history_covers_all_state_transitions() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log.clone());

    // 任务路径：派发事件由 Worker 上报，测试中直接经 orchestrator 记录。
    let wf = WorkflowId::from("wf-history-complete");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "single")).unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("only")).unwrap();
    orch.log_task_dispatched(&wf, &TaskId::from("only"));
    orch.on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
        .await
        .unwrap();

    // 失败路径。
    let wff = WorkflowId::from("wf-history-failed");
    orch.submit_dag(wff.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.fail_task(&wff, &TaskId::from("t1"), "boom".to_string(), None)
        .await
        .unwrap();

    // 等待点路径：信号递交 + 定时到期。
    let wfw = WorkflowId::from("wf-history-wait");
    orch.submit(wfw.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(&wfw, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();
    orch.register_wait_point(
        &wfw,
        "tick",
        WaitCondition::Timer {
            deadline_ms: crate::common::epoch_millis().saturating_sub(100),
        },
    )
    .unwrap();
    orch.signal_wait_point(&wfw, "go", Vec::new())
        .unwrap()
        .unwrap();
    let fired = orch.poll_expired_timers().await.unwrap();
    assert_eq!(fired.len(), 1, "expired timer should fire once");

    for wf_id in [&wf, &wff, &wfw] {
        let names = event_names(&read_history(&event_log, wf_id));
        assert!(!names.is_empty(), "{wf_id:?} history must not be empty");
    }
    let task_names = event_names(&read_history(&event_log, &wf));
    // journal 只承载状态迁移事件：派发/运行态不入历史（重放会把 Running 重置为
    // Pending，追加只是纯审计 fsync）。类型层面已无对应变体，这里只正向断言
    // 关键事件在场。
    for kind in [
        "Submitted",
        "NodeAdded",
        "Started",
        "TaskCompleted",
        "Completed",
    ] {
        assert!(
            task_names.contains(&kind),
            "task lifecycle history missing {kind}, got {task_names:?}"
        );
    }
    let failed_names = event_names(&read_history(&event_log, &wff));
    assert!(
        failed_names.contains(&"TaskFailed") && failed_names.contains(&"Failed"),
        "failure history must contain TaskFailed + Failed, got {failed_names:?}"
    );
    let wait_names = event_names(&read_history(&event_log, &wfw));
    for kind in ["WaitPointRegistered", "SignalReceived", "TimerFired"] {
        assert!(
            wait_names.contains(&kind),
            "waitpoint history missing {kind}, got {wait_names:?}"
        );
    }
}

// ───────────────────────── 持久化等待点原语 ─────────────────────────

/// 注册幂等：同 wait_key 重复注册为 no-op，且只产生一条注册事件。
#[tokio::test]
async fn register_wait_point_is_idempotent() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-wait-register");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();

    let cond = WaitCondition::Signal { name: "go".into() };
    orch.register_wait_point(&wf, "go", cond.clone()).unwrap();
    orch.register_wait_point(&wf, "go", cond).unwrap();

    let names = event_names(&read_history(&event_log, &wf));
    assert_eq!(
        names
            .iter()
            .filter(|n| **n == "WaitPointRegistered")
            .count(),
        1,
        "duplicate register must not append a second event"
    );
}

/// 超过内联上限的信号载荷被显式拒绝，而不是在内存与三份历史副本上放大。
#[tokio::test]
async fn signal_payload_over_inline_limit_is_rejected() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-signal-oversize");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();

    let oversized = vec![0u8; crate::common::MAX_DECODE_SIZE + 1];
    let err = orch
        .signal_wait_point(&wf, "go", oversized)
        .expect_err("oversized signal payload must be rejected");
    assert!(
        matches!(err, ActantError::Serialization(_)),
        "unexpected error: {err:?}"
    );

    // 边界值本身合法（上限为闭区间）。
    let at_limit = vec![0u8; crate::common::MAX_DECODE_SIZE];
    assert!(orch.signal_wait_point(&wf, "go", at_limit).is_ok());
}

/// signal 语义（含信号缓冲）：未知 key → `None` 且**入缓冲并记为独立历史条目**；
/// 等待中 → `Some(payload)` 并记事件；重复 signal → 直接返回（幂等），不重复记事件。
#[tokio::test]
async fn signal_wait_point_none_for_unknown_and_idempotent_on_repeat() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-wait-signal");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();

    // 未知 key → None，且信号**入缓冲**并记为独立历史条目（这是「查历史」
    // 机制的前置条件，故此处明确断言它**入了缓冲**且保留了 payload）。
    assert_eq!(
        orch.signal_wait_point(&wf, "nope", b"buffered".to_vec())
            .unwrap(),
        None
    );
    assert_eq!(
        orch.state
            .pending_signals
            .get(&wf)
            .and_then(|buf| buf.get("nope").map(|v| v.value().clone())),
        Some(b"buffered".to_vec()),
        "未知 key 的信号应入缓冲并保留 payload，而不是被丢弃"
    );

    let first = orch
        .signal_wait_point(&wf, "go", b"first".to_vec())
        .unwrap();
    assert_eq!(first, Some(b"first".to_vec()));
    // 闩锁：重复递交返回首次 payload，不覆盖。
    let second = orch
        .signal_wait_point(&wf, "go", b"second".to_vec())
        .unwrap();
    assert_eq!(first, second, "repeat signal must return the first payload");

    let names = event_names(&read_history(&event_log, &wf));
    // 2 = 缓冲的 "nope"（1）+ 唤醒 "go"（1）；重复递交 "go" 不追加第三条。
    assert_eq!(
        names.iter().filter(|n| **n == "SignalReceived").count(),
        2,
        "repeat signal must not append a second event"
    );
}

/// 等待者唤醒：signal 前注册 → signal 时唤醒；signal 后注册 → 立即唤醒。
#[tokio::test]
async fn wait_point_waiter_wakes_on_signal() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-wait-waiter");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();

    // 先注册后 signal。
    let rx = orch.register_wait_point_waiter(wf.clone(), "go");
    orch.signal_wait_point(&wf, "go", Vec::new()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), rx)
        .await
        .expect("waiter must wake on signal")
        .expect("waiter payload channel closed");

    // 已 Signaled 后注册：立即解决。
    let rx2 = orch.register_wait_point_waiter(wf.clone(), "go");
    tokio::time::timeout(std::time::Duration::from_millis(100), rx2)
        .await
        .expect("already-signaled waitpoint must resolve waiter immediately")
        .unwrap();
}

/// 活跃等待者不被后来者抢占：第二个注册立即得到 `Err`，signal 仍交付给第一个。
///
/// 单槽注册表若用 `insert` 覆盖，先到的 park 方会收到 `Err` 并被调用方当成
/// 「未唤醒」提前返回——信号看似丢失，而真正该被唤醒的线程永远醒来。
#[tokio::test]
async fn wait_point_waiter_rejects_duplicate_live_registration() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-wait-dup");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();

    let first = orch.register_wait_point_waiter(wf.clone(), "go");
    let second = orch.register_wait_point_waiter(wf.clone(), "go");
    let second_outcome = tokio::time::timeout(std::time::Duration::from_millis(100), second)
        .await
        .expect("rejected registration must resolve immediately");
    assert!(
        second_outcome.is_err(),
        "second live registration must be rejected, not silently replace the first"
    );

    orch.signal_wait_point(&wf, "go", b"payload".to_vec())
        .unwrap();
    let first_payload = tokio::time::timeout(std::time::Duration::from_secs(1), first)
        .await
        .expect("first waiter must still wake on signal")
        .expect("first waiter channel closed");
    assert_eq!(first_payload, b"payload");
}

/// 残留句柄必须可被替换：等待超时后 receiver 已 drop，但注册表里的 sender
/// 还在。若把这种条目也当成「活跃等待者」拒绝，超时一次之后该 `wait_key`
/// 永远注册失败，`wait_wait_point` 会立即返回 `None` 并在重试循环里空转。
#[tokio::test]
async fn wait_point_waiter_replaces_stale_receiver_after_timeout() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-wait-stale");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();

    // 模拟一次带超时的等待：receiver 被 drop，sender 仍留在注册表里。
    let abandoned = orch.register_wait_point_waiter(wf.clone(), "go");
    drop(abandoned);

    let fresh = orch.register_wait_point_waiter(wf.clone(), "go");
    orch.signal_wait_point(&wf, "go", b"again".to_vec())
        .unwrap();
    let payload = tokio::time::timeout(std::time::Duration::from_secs(1), fresh)
        .await
        .expect("stale entry must not block re-registration")
        .expect("fresh waiter channel closed");
    assert_eq!(payload, b"again");
}

/// 关停释放：`release_all_wait_point_waiters` 必须唤醒全部 park 中的等待者。
///
/// `wait_wait_point` 的无限 park 语义（`timeout_ms = 0`）使等待者可能永不返回；
/// 若关停不释放，park 线程（可能是主线程）会挂住进程退出。丢弃 sender 后
/// receiver 立即收到 `Err`，park 方据此返回"未唤醒"。
#[tokio::test]
async fn release_all_wait_point_waiters_unblocks_parked_waiters() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-wait-release");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();

    let rx = orch.register_wait_point_waiter(wf.clone(), "go");
    orch.release_all_wait_point_waiters();
    let outcome = tokio::time::timeout(std::time::Duration::from_millis(200), rx)
        .await
        .expect("release must not leave the waiter parked");
    assert!(
        outcome.is_err(),
        "released waiter must observe channel close, not a payload"
    );
}

/// 终态收尾不得被持久化失败打断。
///
/// 收尾要做四件事：落盘终态快照、追加终态事件、更新指标、释放等待者。前两者
/// 依赖 Store，后两者只依赖内存状态。磁盘写满（LMDB MAP_FULL）时若把持久化
/// 错误直接上抛，等待者会一直 park 到超时、`active_workflows` 永久泄漏。
///
/// 触发方式：先用小块数据把 map 写满，再完成末任务，使终态 `put_batch` 必然失败。
#[tokio::test]
async fn terminal_settlement_survives_store_write_failure() {
    let dir = tempdir().unwrap();
    let store = Store::open_with_config(
        dir.path(),
        crate::common::StoreConfig {
            // 小 map：便于在数十次写入内写满，且与生产走同一条 MAP_FULL 路径。
            map_size: 2 * 1024 * 1024,
            ..crate::common::StoreConfig::default()
        },
    )
    .await
    .unwrap();

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    let wf = WorkflowId::from("wf-terminal-full-map");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    assert_eq!(roots.len(), 1);
    orch.mark_task_running(&wf, &roots[0].id).unwrap();

    // 等待点 park 的等待者：终态必须释放它，否则 park 方挂到超时。
    let rx = orch.register_wait_point_waiter(wf.clone(), "go");

    // 写满 map；写失败即达到目标状态（残留空间 < 32 KiB）。
    let mut filled = false;
    for i in 0..4096 {
        if store
            .put(&format!("filler-{i}"), &vec![0u8; 32 * 1024])
            .await
            .is_err()
        {
            filled = true;
            break;
        }
    }
    assert!(filled, "未能写满小 map，测试前提不成立");

    // 末任务结果远大于残留空间 ⇒ 终态快照 put_batch 必然失败。
    let outcome = orch
        .on_task_completed(&wf, &TaskId::from("only"), vec![7u8; 1 << 20], None)
        .await;
    assert!(
        outcome.is_ok(),
        "终态收尾不得因快照落盘失败而上抛（等待者与指标已受影响）: {outcome:?}"
    );
    assert_eq!(
        orch.get_state(&wf).unwrap().state,
        Phase::Completed,
        "内存中的终态必须已结算"
    );

    let released = tokio::time::timeout(std::time::Duration::from_millis(500), rx)
        .await
        .expect("终态收尾必须释放等待点等待者，不得让其 park 到超时");
    assert!(
        released.is_err(),
        "释放语义是丢弃 sender（receiver 收到 Err），不是投递载荷"
    );
}

/// Timer 等待点：仅到期者触发，重复 poll 幂等；未到期的保持 Waiting。
#[tokio::test]
async fn poll_expired_timers_fires_only_due_and_is_idempotent() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-wait-timer");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    let now = crate::common::epoch_millis();
    orch.register_wait_point(
        &wf,
        "due",
        WaitCondition::Timer {
            deadline_ms: now - 100,
        },
    )
    .unwrap();
    orch.register_wait_point(
        &wf,
        "later",
        WaitCondition::Timer {
            deadline_ms: now + 60_000,
        },
    )
    .unwrap();

    let fired = orch.poll_expired_timers().await.unwrap();
    assert_eq!(
        fired,
        vec![(wf.clone(), "due".to_string())],
        "only the due timer fires"
    );
    // 重复 poll：已触发的不再次触发。
    let fired_again = orch.poll_expired_timers().await.unwrap();
    assert!(fired_again.is_empty(), "poll must be idempotent");

    // 未到期等待点保持 Waiting，仍可被 signal 之外的路径查询。
    let table = orch.state.waitpoints.get(&wf).unwrap();
    let later = table.get("later").unwrap();
    assert_eq!(
        format!("{:?}", later.state),
        format!("{:?}", crate::runtime::workflow::WaitPointState::Waiting)
    );
}

/// recover 后等待点保留（快照路径）：快照 + 水位恢复后等待点仍在，
/// signal 可达；到期的 Timer 在恢复后由 poll 触发。
#[tokio::test]
async fn waitpoints_survive_recover_and_stay_reachable() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-wait-recover");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();
    // 快照水位之后的等待点注册：只能靠事件重放恢复（无 flush）。
    drop(orch);
    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    // 事件重放路径：注册事件在水位之后，重放后等待点必须存在。
    // 守卫作用域必须立即关闭：DashMap 的 get 引用跨后续 entry() 调用
    // 会在同分片上自死锁。
    let has_go = recovered
        .state
        .waitpoints
        .get(&wf)
        .map(|table| table.contains_key("go"))
        .unwrap_or(false);
    assert!(
        has_go,
        "waitpoint registered before crash must be rebuilt from history"
    );

    // signal 在恢复后的 orchestrator 上可达。
    let rx = recovered.register_wait_point_waiter(wf.clone(), "go");
    let signaled = recovered
        .signal_wait_point(&wf, "go", b"after-restart".to_vec())
        .unwrap();
    assert_eq!(signaled, Some(b"after-restart".to_vec()));
    tokio::time::timeout(std::time::Duration::from_secs(1), rx)
        .await
        .expect("recovered waitpoint waiter must wake")
        .unwrap();

    // 幂等：恢复后重复注册同 key 仍为 no-op。
    recovered
        .register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();
}

/// 重放遇到无法解码的事件时必须整份丢弃工作流。
///
/// 只跳过该事件会让它的状态变更永久缺失；而 `recover` 已把 Running 重置为
/// Pending，随后 `recover_ready_tasks` 会把「其实已完成」的任务重新派发。
#[tokio::test]
async fn undecodable_journal_event_discards_workflow() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-corrupt-event");
    let topic = format!("workflow:{}", wf.as_str());

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    drop(orch);

    // 注入一条无法解码的事件（模拟位腐或事件布局漂移）。
    event_log.append(&topic, b"\xff\xff\xff").unwrap();

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log.clone()))
        .await
        .unwrap();
    assert!(
        !recovered.has_workflow(&wf),
        "unreplayable workflow must be discarded instead of left half-replayed"
    );

    let entries = event_log.read_after(&topic, None).unwrap();
    let has_tombstone = entries.iter().any(|entry| {
        postcard::from_bytes::<JournalEvent>(&entry.payload)
            .is_ok_and(|event| event.kind() == "evicted")
    });
    assert!(
        has_tombstone,
        "discarding a corrupt workflow must write the eviction tombstone first"
    );
}

/// journal-first 提交在快照落盘前崩溃：快照三键缺失，恢复必须从 journal
/// topic 发现工作流并重放出完整 DAG、任务与 pending。
#[tokio::test]
async fn journal_only_submit_is_recovered_from_event_log() {
    use crate::common::{STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING};

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-journal-only");
    let expected_nodes = make_linear_dag().node_count();

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();

    // 模拟「journal 已落盘、快照尚未写入」的崩溃窗口。
    for prefix in [STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING] {
        for (key, _) in store.scan_prefix(prefix).await.unwrap() {
            store.delete(&key).await.unwrap();
        }
    }
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    let slot = recovered
        .state
        .lock_slot_read(&wf)
        .expect("journal-only workflow must be discovered from event log");
    assert_eq!(slot.dag.node_count(), expected_nodes);
    assert_eq!(slot.execution.tasks.len(), expected_nodes);
    assert_eq!(
        slot.pending.get(&TaskId::from("t1")).copied(),
        Some(0),
        "root task must be ready to dispatch after journal replay"
    );
}

/// recover 后等待点保留（快照路径）：flush 过的等待点经 `orch:wait:` 快照
/// 加载；到期的 Timer 在恢复后被 poll 触发（历史事件 TimerFired 同步进入历史）。
#[tokio::test]
async fn waitpoint_snapshot_survives_recover_and_timer_fires_after_recover() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-wait-snapshot");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.register_wait_point(
        &wf,
        "due-after-restart",
        WaitCondition::Timer {
            deadline_ms: crate::common::epoch_millis().saturating_sub(50),
        },
    )
    .unwrap();
    // 落盘：等待点进入快照，水位覆盖注册事件。
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log.clone()))
        .await
        .unwrap();
    let fired = recovered.poll_expired_timers().await.unwrap();
    assert_eq!(
        fired,
        vec![(wf.clone(), "due-after-restart".to_string())],
        "timer persisted before crash must fire after recover"
    );
    // 触发进入同一历史。
    let names = event_names(&read_history(&event_log, &wf));
    assert!(
        names.contains(&"TimerFired"),
        "post-recover timer firing must append TimerFired event, got {names:?}"
    );
}

/// 接线回归：**超时 watcher 自身**扫描并触发到期的 Timer 等待点。
///
/// 本测试存在的唯一理由是守住"接线"而非"实现"：`poll_expired_timers` 曾长期
/// 只有测试调用者（`grep` 全仓，生产路径零调用），导致 Timer 类等待点永不自动
/// 到期、在等待点 park 的 flow 线程永久挂起。因此本测试**刻意不直接调用**
/// `poll_expired_timers`——唯一驱动源是 `start_time_watcher` 的周期轮询。
/// 它若失败，代表接线再次断裂（不是实现回归）。
///
/// 同时锁定唤醒延迟的机制来源：等待点扫描复用超时 watcher 的轮询周期
/// （`state_poll_interval_ms`），故**唤醒延迟上界 = 该周期**。这里设为 20ms
/// 以便测试快速收敛；生产默认 500ms。
#[tokio::test]
async fn timeout_watcher_fires_expired_timer_wait_point_without_explicit_poll() {
    let mut config = ActantConfig::default();
    config.workflow.state_poll_interval_ms = 20;

    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_config(config)
        .with_event_log(event_log.clone());

    let wf = WorkflowId::from("wf-wait-watcher");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();

    // deadline 已过 → watcher 首次轮询即应触发。
    orch.register_wait_point(
        &wf,
        "tick",
        WaitCondition::Timer {
            deadline_ms: crate::common::epoch_millis().saturating_sub(100),
        },
    )
    .unwrap();

    // "先注册后检查"：句柄须在 watcher 启动前注册，否则首次轮询会因无等待者而空转。
    let rx = orch.register_wait_point_waiter(wf.clone(), "tick");

    let cancel_tx = orch.start_time_watcher();

    let awaited = tokio::time::timeout(std::time::Duration::from_secs(2), rx).await;
    let _ = cancel_tx.send(true);

    assert!(
        awaited.is_ok(),
        "timeout watcher must fire the expired timer wait point without an explicit \
         poll_expired_timers() call (timer wiring regression)"
    );
    assert!(
        awaited.unwrap().is_ok(),
        "wait point waiter must receive the signal payload"
    );

    let names = event_names(&read_history(&event_log, &wf));
    assert!(
        names.contains(&"TimerFired"),
        "watcher-driven timer firing must append TimerFired to the workflow history, \
         got {names:?}"
    );
}

// ---------------------------------------------------------------------------
// 终态释放 park 等待者 / suspend 恢复
// ---------------------------------------------------------------------------

/// 核心不变量：工作流进入终态时必须释放**等待点 park** 的等待者。
///
/// 等待点 park 是独立于 `Future` 的第二条阻塞原语，仅靠运行时关停
/// （`release_all_wait_point_waiters`）释放不够。缺了这一步，cancel / fail /
/// deadline 都到不了 park 中的 flow 体——工作流已终态而函数体永久挂起
///（实测：8s 观察窗内纹丝不动）。
#[tokio::test]
async fn terminal_state_release_unparks_wait_point_waiter() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-park");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    orch.register_wait_point(&wf, "suspend-1", WaitCondition::Suspend)
        .unwrap();
    let parked = orch.register_wait_point_waiter(wf.clone(), "suspend-1");

    // 取消使工作流进入终态 → 必须解阻塞 park，而不是让它等到超时/关停。
    orch.cancel(&wf).await.unwrap();

    // 超时未触发即代表"不再挂起"；释放语义下 receiver 收到的是 Err（无 payload），
    // 由调用方查工作流终态判定真实原因（cancel / failed / deadline）。
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(1), parked).await;
    assert!(
        outcome.is_ok(),
        "park 中的等待点等待者在 cancel 后仍未被释放：flow 函数体会永久挂起"
    );
}

/// 终态工作流拒绝**新**等待点；已存在的等待点仍按幂等返回（重放语义）。
#[tokio::test]
async fn register_wait_point_rejects_new_key_after_terminal() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-terminal-register");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    let cond = WaitCondition::Signal {
        name: "early".into(),
    };
    orch.register_wait_point(&wf, "early", cond.clone())
        .unwrap();
    orch.cancel(&wf).await.unwrap();

    // 既有 key：重放幂等，不因终态拒绝。
    orch.register_wait_point(&wf, "early", cond).unwrap();

    // 新 key：注册后没有任何未来唤醒者，必须显式失败。
    let err = orch
        .register_wait_point(
            &wf,
            "late",
            WaitCondition::Signal {
                name: "late".into(),
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, crate::common::ActantError::InvalidState(_)),
        "terminal workflow must reject new wait point, got {err:?}"
    );
}

/// 工作流终态后才注册的 park 句柄必须立即返回，而不是无限等待一次不会到来的释放。
#[tokio::test]
async fn waiter_registered_after_terminal_resolves_immediately() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-terminal-park");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();
    orch.cancel(&wf).await.unwrap();

    let parked = orch.register_wait_point_waiter(wf.clone(), "go");
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(1), parked).await;
    assert!(
        outcome.is_ok(),
        "park 方在终态后注册仍未被释放：flow 函数体会永久挂起"
    );
    assert!(
        outcome.unwrap().is_err(),
        "终态后注册的句柄应收到 Err（未唤醒），由调用方查终态决定异常类型"
    );
}

/// `resume_suspended` 只唤醒 `Suspend` 条件的等待点：业务信号不得被冒充满足。
#[tokio::test]
async fn resume_suspended_wakes_only_suspend_condition() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-suspend");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    orch.register_wait_point(
        &wf,
        "gate",
        WaitCondition::Signal {
            name: "gate".to_string(),
        },
    )
    .unwrap();
    orch.register_wait_point(&wf, "suspend-1", WaitCondition::Suspend)
        .unwrap();
    let parked = orch.register_wait_point_waiter(wf.clone(), "suspend-1");

    assert_eq!(
        orch.resume_suspended(&wf).unwrap(),
        1,
        "应恰好唤醒 1 个挂起点"
    );

    // 唤醒必须真的解阻塞 park 方（携带空 payload），而非只改状态字段。
    let payload = tokio::time::timeout(std::time::Duration::from_secs(1), parked)
        .await
        .expect("resume 未唤醒 park 中的等待者")
        .expect("park 等待者在 resume 后被丢弃而未投递 payload");
    assert!(payload.is_empty(), "resume 不应伪造业务信号 payload");

    let table = orch.state.waitpoints.get(&wf).expect("waitpoints 表应存在");
    assert!(
        matches!(
            table.get("suspend-1").unwrap().state,
            WaitPointState::Signaled { .. }
        ),
        "Suspend 等待点应已 Signaled"
    );
    assert!(
        matches!(table.get("gate").unwrap().state, WaitPointState::Waiting),
        "业务信号等待点不应被 resume 冒充满足"
    );

    // 幂等：已唤醒的等待点重复 resume 返回 0。
    assert_eq!(
        orch.resume_suspended(&wf).unwrap(),
        0,
        "重复 resume 应返回 0"
    );
}

/// 未知工作流 / 无挂起点时 `resume_suspended` 返回 0（不是错误）。
#[test]
fn resume_suspended_unknown_workflow_returns_zero() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    assert_eq!(orch.resume_suspended(&WorkflowId::from("nope")).unwrap(), 0);
}

// ---------------------------------------------------------------------------
// 信号缓冲：等待点注册前抵达的信号
// ---------------------------------------------------------------------------

/// 缓冲核心：注册前递交 → 注册时立即命中，等待点生成为 `Signaled`。
#[tokio::test]
async fn signal_before_registration_is_buffered_and_consumed() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-buf");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    // 等待点尚未注册 → 入缓冲，返回 None 表示"无等待点被唤醒"。
    assert_eq!(
        orch.signal_wait_point(&wf, "go", b"early".to_vec())
            .unwrap(),
        None
    );
    assert!(
        orch.state
            .pending_signals
            .get(&wf)
            .is_some_and(|buf| buf.contains_key("go")),
        "信号应已入缓冲"
    );

    // 注册即命中：等待点直接生成为已唤醒态（park 方"先注册后检查"会立即返回）。
    orch.register_wait_point(
        &wf,
        "go",
        WaitCondition::Signal {
            name: "go".to_string(),
        },
    )
    .unwrap();
    let table = orch.state.waitpoints.get(&wf).expect("waitpoints 表");
    match &table.get("go").unwrap().state {
        WaitPointState::Signaled { payload } => {
            assert_eq!(payload, b"early", "缓冲命中必须带回首次递交的 payload");
        }
        other => panic!("缓冲命中后等待点应直接为 Signaled，实际 {other:?}"),
    }
    drop(table);
    // 消费后出缓冲。
    assert!(
        !orch
            .state
            .pending_signals
            .get(&wf)
            .is_some_and(|buf| buf.contains_key("go")),
        "缓冲应已被消费"
    );

    // 重复递交（闩锁）：命中已 Signaled 的等待点 → 返回首次 payload，不覆盖。
    assert_eq!(
        orch.signal_wait_point(&wf, "go", b"late".to_vec()).unwrap(),
        Some(b"early".to_vec())
    );
}

/// 闩锁：同一 key 重复递交不重复入历史（重试安全）。
#[tokio::test]
async fn repeated_signal_while_buffered_is_a_no_op() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-latch");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    assert_eq!(
        orch.signal_wait_point(&wf, "go", b"early".to_vec())
            .unwrap(),
        None
    );
    let first_len = orch
        .state
        .pending_signals
        .get(&wf)
        .map(|buf| buf.len())
        .unwrap_or(0);
    // 重试：仍是 None（不报错、不新增条目、不覆盖首次 payload）。
    assert_eq!(
        orch.signal_wait_point(&wf, "go", b"late".to_vec()).unwrap(),
        None
    );
    assert_eq!(
        orch.state
            .pending_signals
            .get(&wf)
            .and_then(|buf| buf.get("go").map(|v| v.value().clone())),
        Some(b"early".to_vec()),
        "闩锁：首次递交的 payload 必须胜出"
    );
    assert_eq!(
        orch.state
            .pending_signals
            .get(&wf)
            .map(|b| b.len())
            .unwrap_or(0),
        first_len,
        "闩锁：重复递交不得新增缓冲条目"
    );
}

/// 只有 `Signal` 条件的等待点消费缓冲：`Suspend` 不得被业务信号顶替。
#[tokio::test]
async fn buffered_signal_is_not_consumed_by_suspend_condition() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-cond");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    assert_eq!(
        orch.signal_wait_point(&wf, "gate", Vec::new()).unwrap(),
        None
    );
    orch.register_wait_point(&wf, "gate", WaitCondition::Suspend)
        .unwrap();

    let table = orch.state.waitpoints.get(&wf).expect("waitpoints 表");
    assert!(
        matches!(table.get("gate").unwrap().state, WaitPointState::Waiting),
        "Suspend 条件的等待点不得消费信号缓冲"
    );
    drop(table);
    assert!(
        orch.state
            .pending_signals
            .get(&wf)
            .is_some_and(|buf| buf.contains_key("gate")),
        "缓冲应仍在，等待后续 Signal 条件的等待点"
    );
}

/// 递交错误：未知工作流 → `NotFound`。终态**不**报错（重试安全）。
#[tokio::test]
async fn signal_to_unknown_workflow_is_not_found() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let err = orch
        .signal_wait_point(&WorkflowId::from("nope"), "go", Vec::new())
        .unwrap_err();
    assert!(
        matches!(err, ActantError::NotFound(_)),
        "递给不存在的工作流应报 NotFound，而不是静默 None：{err:?}"
    );
}

// ---------------------------------------------------------------------------
// 暴露面：DAG 结构快照
// ---------------------------------------------------------------------------

/// `dag_snapshot` 暴露依赖边与两级重试策略；未知工作流返回 `None`。
///
/// 注意：本用例断言的是**暴露面**，不是 `get_dag`（后者另有测试）。两者的数据
/// 相同但用途不同——快照刻意不含 payload，故不搬字节。
#[tokio::test]
async fn dag_snapshot_exposes_deps_and_retry_policies() {
    use crate::common::RetryPolicy;

    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-snap");
    let mut dag = make_diamond_dag();
    // DAG 级默认策略：节点自身没有策略时生效（Python 侧要能还原
    // `effective_retry_policy`，故必须暴露）。
    dag.default_retry_policy = Some(RetryPolicy::default());
    let mut node = make_node("t5", "with-policy");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 7,
        ..RetryPolicy::default()
    });
    dag.add_node(node).unwrap();
    orch.submit(wf.clone(), dag).await.unwrap();

    let snap = orch.dag_snapshot(&wf).expect("dag snapshot should exist");
    assert_eq!(snap.workflow_id, "wf-snap");
    assert_eq!(snap.nodes.len(), 5);
    assert!(
        snap.default_retry_policy.is_some(),
        "DAG 级默认重试策略必须暴露，否则无法还原 effective 策略"
    );

    let by_id: HashMap<String, _> = snap.nodes.iter().map(|n| (n.task_id.clone(), n)).collect();
    // t4 的前驱是 t2 与 t3（菱形汇聚）。
    let mut deps = by_id["t4"].deps.clone();
    deps.sort();
    assert_eq!(deps, vec!["t2".to_string(), "t3".to_string()], "依赖边错误");
    assert!(by_id["t1"].deps.is_empty(), "根节点无前驱");
    // 节点级策略覆盖默认策略。
    assert_eq!(by_id["t5"].retry_policy.as_ref().unwrap().max_retries, 7);
    assert!(by_id["t1"].retry_policy.is_none(), "未设策略的节点为 None");
    // 边：菱形 4 条。
    assert_eq!(snap.edges.len(), 4);

    // 未知工作流 → None（与 get_workflow_state 同款契约）。
    assert!(orch.dag_snapshot(&WorkflowId::from("nope")).is_none());
}

// ---------------------------------------------------------------------------
// 暴露面：未开始节点及其未满足的上游
// ---------------------------------------------------------------------------

/// `pending_nodes` 回答"谁还没跑、卡在谁后面"：只读阶段、不含结果字节。
///
/// 这是 `why_pending` 的盲区补位——节点因上游未完成而停在 `Pending` 时，
/// 它在 Worker 侧从未被派发，单任务查询只能返回 `None`。
#[tokio::test]
async fn pending_nodes_reports_unmet_upstream() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-pending");
    orch.submit(wf.clone(), make_diamond_dag()).await.unwrap();

    let pending = orch.pending_nodes(&wf).expect("workflow exists");
    assert_eq!(pending.len(), 4, "全部节点都还没开始");
    let by_id: HashMap<String, _> = pending.iter().map(|n| (n.task_id.clone(), n)).collect();
    // 根节点无上游：阻塞在调度侧（放置 / 配额），原因由 Python 侧并入。
    assert!(by_id["t1"].waiting_on.is_empty());
    assert_eq!(
        by_id["t2"].waiting_on,
        vec![("t1".to_string(), "Pending".to_string())]
    );
    let mut join = by_id["t4"].waiting_on.clone();
    join.sort();
    assert_eq!(
        join,
        vec![
            ("t2".to_string(), "Pending".to_string()),
            ("t3".to_string(), "Pending".to_string())
        ],
        "汇聚节点必须列出全部未完成上游"
    );
    assert_eq!(by_id["t4"].name, "join");

    // t1 完成后不再出现在待开始列表，下游的上游已满足。
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.complete_task(&wf, &TaskId::from("t1"), b"ok".to_vec(), Some(0))
        .await
        .unwrap();
    let pending = orch.pending_nodes(&wf).expect("workflow exists");
    let by_id: HashMap<String, _> = pending.iter().map(|n| (n.task_id.clone(), n)).collect();
    assert!(!by_id.contains_key("t1"), "已完成节点必须从列表消失");
    assert!(by_id["t2"].waiting_on.is_empty());

    // 失败的上游仍算未满足：据此能看出下游不会再跑。
    orch.mark_task_running(&wf, &TaskId::from("t2")).unwrap();
    orch.fail_task(&wf, &TaskId::from("t2"), "boom".to_string(), None)
        .await
        .unwrap();
    let pending = orch.pending_nodes(&wf).expect("workflow exists");
    let join = pending
        .iter()
        .find(|n| n.task_id == "t4")
        .expect("t4 pending");
    assert!(
        join.waiting_on
            .iter()
            .any(|(id, phase)| id == "t2" && phase == "Failed"),
        "失败的上游必须出现在 waiting_on 里: {:?}",
        join.waiting_on
    );

    assert!(orch.pending_nodes(&WorkflowId::from("nope")).is_none());
}

/// 重放路径上的"信号先于等待点抵达"（残留①）：信号事件早于注册事件时，
/// 重放必须把它**入缓冲**而不是丢弃，否则信号缓冲跨重启失效。
#[tokio::test]
async fn replay_buffers_signal_that_precedes_registration() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-replay-buf");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    orch.flush_dirty().await.unwrap();
    // 信号先到（此时无等待点 → 入缓冲），随后才注册等待点。
    // 两者都在水位之后，故 recover 必须靠重放重建这一顺序。
    assert_eq!(
        orch.signal_wait_point(&wf, "late", b"replayed".to_vec())
            .unwrap(),
        None
    );
    orch.register_wait_point(
        &wf,
        "late",
        WaitCondition::Signal {
            name: "late".into(),
        },
    )
    .unwrap();
    // 确认崩溃前内存态正确（对照）。
    {
        let table = orch.state.waitpoints.get(&wf).unwrap();
        assert!(
            matches!(
                table.get("late").unwrap().state,
                WaitPointState::Signaled { .. }
            ),
            "崩溃前：缓冲命中后应直接为 Signaled"
        );
    }
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log.clone()))
        .await
        .unwrap();
    let table = recovered.state.waitpoints.get(&wf).expect("等待点应被重放");
    let wp = table.get("late").unwrap();
    match &wp.state {
        WaitPointState::Signaled { payload } => assert_eq!(
            payload, b"replayed",
            "重放后：先到信号的 payload 必须原样保留"
        ),
        other => panic!("重放后：先到的信号必须仍生效（Signaled），实际 {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 读取出口 + 历史留存策略
// ---------------------------------------------------------------------------

/// `workflow_history` 读到完整历史；无 event_log 时返回空（可选观测面）。
#[tokio::test]
async fn workflow_history_returns_events_and_empty_without_log() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-hist");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.on_task_completed(&wf, &TaskId::from("t1"), b"r".to_vec(), None)
        .await
        .unwrap();

    let entries = orch.workflow_history(&wf, None);
    assert!(!entries.is_empty(), "有 event_log 时应读到历史");
    assert!(entries.len() >= 6, "应包含 submit/节点/started/完成等事件");

    // 游标：从中间读取应更少。
    let cursor = entries[entries.len() / 2].id;
    let tail = orch.workflow_history(&wf, Some(cursor));
    assert!(tail.len() < entries.len(), "游标之后的事件应更少");

    // 无 event_log → 空（历史是可选观测面，不是错误）。
    let bare = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    bare.submit(wf.clone(), make_linear_dag()).await.unwrap();
    assert!(bare.workflow_history(&wf, None).is_empty());
}

/// 留存策略：裁剪**水位之前**的旧事件，但**绝不**动水位之后的增量——
/// 否则 `replay_events_after_watermarks` 会丢掉恢复所需的事件。
#[tokio::test]
async fn history_trim_only_touches_events_absorbed_by_watermark() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-trim");
    let topic = format!("workflow:{}", wf.as_str());

    let mut config = recover_config();
    config.workflow.event_log_max_events_per_workflow = 2;

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone())
        .with_config(config.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    // 第一条完成后落盘：水位落在"t1 完成"处。
    orch.on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();
    let watermark = orch.state.event_seq(&wf).expect("水位应已记录");
    let total_before = event_log.count(&topic).unwrap();

    // 水位之后再追加事件（模拟崩溃窗口内的增量）。
    orch.on_task_completed(&wf, &TaskId::from("t2"), b"r2".to_vec(), None)
        .await
        .unwrap();
    let after_watermark_before = event_log.read_after(&topic, Some(&watermark)).unwrap();

    // 触发裁剪（flush_dirty 在 put_batch 之后调 trim）。
    orch.flush_dirty().await.unwrap();

    let after_watermark_after = event_log.read_after(&topic, Some(&watermark)).unwrap();
    assert_eq!(
        after_watermark_after.len(),
        after_watermark_before.len(),
        "水位**之后**的事件必须一条不少——重放依赖它们"
    );
    let total_after = event_log.count(&topic).unwrap();
    assert!(
        total_after <= total_before,
        "裁剪只应减少总量：before={total_before} after={total_after}"
    );
}

/// `all_workflow_ids` 返回内存活跃集合与存储 dag 前缀扫描（已完成/历史）的并集，
/// 去重排序；直接写 dag 键模拟"淘汰后仅剩 dag 键"的历史工作流。
#[tokio::test]
async fn all_workflow_ids_unions_active_and_store() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());

    // 内存活跃工作流（submit 时也会落盘 dag 键，但纳入的是内存驻留集合）。
    let active = WorkflowId::from("wf-active");
    orch.submit(active.clone(), make_linear_dag())
        .await
        .unwrap();

    // 两个"已完成/历史"工作流：直接以 dag 前缀写 Store。
    let done_a = WorkflowId::from("wf-done-a");
    let done_b = WorkflowId::from("wf-done-b");
    for wf_id in [&done_a, &done_b] {
        let key = format!("{}{}", crate::common::STORE_KEY_DAG, wf_id.as_str());
        store.put(&key, b"dag-bytes").await.unwrap();
    }

    let ids = orch.all_workflow_ids().await;
    assert_eq!(ids.len(), 3, "active + done_a + done_b");
    assert!(ids.contains(&active));
    assert!(ids.contains(&done_a));
    assert!(ids.contains(&done_b));
    // 结果稳定排序（确定性，便于断言与展示）。
    let mut sorted = ids.clone();
    sorted.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    assert_eq!(ids, sorted);
}

/// 无 store 的 Orchestrator：枚举退化为内存活跃集合，不报错。
#[tokio::test]
async fn all_workflow_ids_without_store_falls_back_to_active() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-only-active");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();

    let ids = orch.all_workflow_ids().await;
    assert_eq!(ids, vec![wf]);
}

/// 上下文值只读查询：缺失返回 `None` 且**不写历史**；已记录返回值字节，
/// 且重复 resolve 命中记录、不追加事件。
#[tokio::test]
async fn get_context_value_reads_without_writing_history() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-ctx-read");
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();

    let ctx_events = || {
        read_history(&event_log, &wf)
            .into_iter()
            .filter(|e| matches!(e, JournalEvent::ContextValue { .. }))
            .count()
    };

    assert_eq!(orch.get_context_value(&wf, "missing").unwrap(), None);
    assert_eq!(ctx_events(), 0, "只读查询不得为缺失键追加事件");

    let resolved = orch
        .resolve_context_value(&wf, "k", "kind", b"v".to_vec())
        .unwrap();
    assert_eq!(resolved, b"v");
    assert_eq!(
        orch.get_context_value(&wf, "k").unwrap(),
        Some(b"v".to_vec())
    );
    assert_eq!(ctx_events(), 1);

    // 重复 resolve 命中已记录值（候选被丢弃），历史不增长。
    let again = orch
        .resolve_context_value(&wf, "k", "kind", b"other".to_vec())
        .unwrap();
    assert_eq!(again, b"v");
    assert_eq!(ctx_events(), 1);
}

/// 重试任务的前驱在首次派发前已全部完成，重试后 pending 必须回到 0；
/// 否则故障转移/接管时该任务永远不会被重新调度。
#[tokio::test]
async fn retry_with_predecessors_remains_reschedulable_after_failover() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-retry-failover");

    let mut dag = Dag::new();
    dag.add_node(make_node("a", "root")).unwrap();
    let mut b = make_node("b", "child");
    b.retry_policy = Some(RetryPolicy {
        max_retries: 2,
        delay_ms: 0,
        backoff_multiplier: 1.0,
        max_delay_ms: 0,
    });
    dag.add_node(b).unwrap();
    dag.add_edge(TaskId::from("a"), TaskId::from("b")).unwrap();

    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    assert_eq!(roots.len(), 1);

    orch.mark_task_running(&wf, &TaskId::from("a")).unwrap();
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("a"), b"r".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 1, "b must become ready after a completes");

    orch.mark_task_running(&wf, &TaskId::from("b")).unwrap();
    let retry = orch
        .handle_task_failure(&wf, &TaskId::from("b"), "boom".into(), None)
        .await
        .unwrap();
    assert!(
        matches!(retry, FailureOutcome::Retry(..)),
        "retry budget must schedule b again"
    );

    // 模拟接管：恢复路径只挑 pending == 0 的 Pending 任务。
    let rescheduled = orch.reschedule_incomplete_tasks(&wf).unwrap();
    assert!(
        rescheduled.iter().any(|t| t.id.as_str() == "b"),
        "retried task must stay reschedulable after failover"
    );
}

/// Continue 策略下（失败任务**无下游**——有下游时级联取消会立即终态化，
/// 见 continue_cascade_cancels_unreachable_descendants）工作流可以带着
/// Failed 任务保持非终态；恢复时不得把 Failed 重置为 Pending，否则失败
/// 任务会在重启后绕过重试预算重跑。
#[tokio::test]
async fn recovery_keeps_failed_tasks_terminal_under_continue() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();

    let wf = WorkflowId::from("wf-recover-failed");
    // 两个互不依赖的独立节点：t1 失败不影响 t2 的可达性。
    let mut dag = Dag::new();
    dag.add_node(make_node("t1", "first")).unwrap();
    dag.add_node(make_node("t2", "independent")).unwrap();
    dag.failure_strategy = crate::runtime::workflow::dag::FailureStrategy::Continue;

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.fail_task(&wf, &TaskId::from("t1"), "boom".into(), None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), None)
        .await
        .unwrap();
    let state = recovered.get_state(&wf).unwrap();
    assert!(
        !state.is_terminal(),
        "continue strategy keeps workflow non-terminal"
    );
    assert_eq!(
        state.tasks[&TaskId::from("t1")].state,
        Phase::Failed,
        "failed task must stay terminal across recovery"
    );

    let ready: Vec<String> = recovered
        .recover_ready_tasks()
        .into_iter()
        .map(|t| t.id.to_string())
        .collect();
    assert!(
        !ready.contains(&"t1".to_string()),
        "failed task must not be redispatched after recovery"
    );
}

/// 核心回归（Continue 卡死）：失败任务的下游节点按「不可达 = 取消」级联
/// 处置，工作流在有限步骤内收敛到终态。旧行为下游永久 Pending、工作流
/// 永久 Running（无任何推进者）。
#[tokio::test]
async fn continue_cascade_cancels_unreachable_descendants() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-continue-cascade");

    // 线性图 t1 → t2 → t3：t1 终局失败后 t2/t3 均不可达。
    let mut dag = make_linear_dag();
    dag.failure_strategy = crate::runtime::workflow::dag::FailureStrategy::Continue;

    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.fail_task(&wf, &TaskId::from("t1"), "boom".into(), None)
        .await
        .unwrap();

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(
        state.state,
        Phase::Failed,
        "continue + failed task with unreachable downstream must converge to Failed"
    );
    assert_eq!(
        state.tasks[&TaskId::from("t1")].state,
        Phase::Failed,
        "failed task stays Failed"
    );
    assert_eq!(
        state.tasks[&TaskId::from("t2")].state,
        Phase::Cancelled,
        "direct downstream must be cascade-cancelled"
    );
    assert_eq!(
        state.tasks[&TaskId::from("t3")].state,
        Phase::Cancelled,
        "transitive downstream must be cascade-cancelled"
    );
}

/// Continue 级联取消经 journal 重放确定性重建：崩溃恢复后 t2/t3 仍是
/// Cancelled，不会复活为 Pending 重新派发。
#[tokio::test]
async fn continue_cascade_survives_journal_replay() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();

    let wf = WorkflowId::from("wf-continue-cascade-replay");
    let mut dag = make_linear_dag();
    dag.failure_strategy = crate::runtime::workflow::dag::FailureStrategy::Continue;

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.fail_task(&wf, &TaskId::from("t1"), "boom".into(), None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), None)
        .await
        .unwrap();
    let state = recovered.get_state(&wf).unwrap();
    assert_eq!(
        state.state,
        Phase::Failed,
        "replay must rebuild the cascade-cancelled terminal state"
    );
    assert_eq!(state.tasks[&TaskId::from("t2")].state, Phase::Cancelled);
    assert_eq!(state.tasks[&TaskId::from("t3")].state, Phase::Cancelled);
    let ready: Vec<String> = recovered
        .recover_ready_tasks()
        .into_iter()
        .map(|t| t.id.to_string())
        .collect();
    assert!(
        !ready.iter().any(|id| id.starts_with("t")),
        "cancelled downstream must not be redispatched after recovery"
    );
}

/// 核心层 `timeout_ms = 0` 必须表示“无 deadline”，与 Python 层语义一致；
/// 写入 Some(0) 会让工作流在提交后立即被 timeout watcher 判定过期。
#[tokio::test]
async fn zero_workflow_timeout_means_no_deadline() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-timeout-zero");

    orch.submit_dag(wf.clone(), make_linear_dag(), Some(0), None)
        .await
        .unwrap();
    // 行为化断言：start 后等待若干毫秒，无 deadline（None）的工作流永不过期；
    // 若错误写入 Some(0)，`is_expired` 会立即成立。
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let state = orch.get_state(&wf).unwrap();
    assert!(
        !state.is_expired(),
        "timeout_ms=0 must not write a deadline"
    );
}

/// 远端恢复缺少 pending 快照时，必须按“未完成前驱数”重建：
/// 已完成前驱不应继续挡住后继，否则恢复后没有任何 ready 任务。
#[tokio::test]
async fn restore_without_pending_bytes_rebuilds_from_unfinished_predecessors() {
    use crate::common::serialization::serialize_rkyv;
    use crate::runtime::workflow::WorkflowExecution;

    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-restore-no-pending");
    let dag = make_linear_dag();

    let mut exec = WorkflowExecution::new(
        wf.clone(),
        vec![TaskId::from("t1"), TaskId::from("t2"), TaskId::from("t3")],
    );
    exec.mark_task_completed(&TaskId::from("t1"), b"r1".to_vec(), None);

    orch.restore_workflow_from_bytes(
        &wf,
        Some(serialize_rkyv(&dag).unwrap()),
        Some(serialize_rkyv(&exec).unwrap()),
        None,
        None,
    )
    .await;

    let ready: Vec<String> = orch
        .recover_ready_tasks()
        .into_iter()
        .map(|t| t.id.to_string())
        .collect();
    assert!(
        ready.contains(&"t2".to_string()),
        "t2 with completed predecessor t1 must be ready, got {ready:?}"
    );
    assert!(!ready.contains(&"t3".to_string()));
}

/// adopt 从本地快照重建时必须保留 Failed 终态，并用持久化 pending 计数；
/// 否则失败任务复活，或已完成前驱继续挡住 ready 任务。
#[tokio::test]
async fn adopt_workflow_preserves_failed_and_recomputes_pending() {
    use crate::runtime::workflow::dag::FailureStrategy;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let wf = WorkflowId::from("wf-adopt-failed");

    let mut dag = make_linear_dag();
    dag.failure_strategy = FailureStrategy::Continue;

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.fail_task(&wf, &TaskId::from("t1"), "boom".into(), None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let fresh = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store);
    fresh.adopt_workflow(&wf).await.unwrap();

    let state = fresh.get_state(&wf).unwrap();
    assert_eq!(
        state.tasks[&TaskId::from("t1")].state,
        Phase::Failed,
        "adopt must not revive a failed task"
    );
}

/// adopt 必须使用持久化的 pending 计数：已完成前驱不应继续挡住 ready 任务。
#[tokio::test]
async fn adopt_workflow_uses_persisted_pending() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let wf = WorkflowId::from("wf-adopt-pending");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 1);
    orch.mark_task_running(&wf, &TaskId::from("t2")).unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let fresh = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store);
    fresh.adopt_workflow(&wf).await.unwrap();

    let state = fresh.get_state(&wf).unwrap();
    assert_eq!(
        state.tasks[&TaskId::from("t2")].state,
        Phase::Pending,
        "adopt must reset running tasks to pending"
    );
    let rescheduled = fresh.reschedule_incomplete_tasks(&wf).unwrap();
    assert!(
        rescheduled.iter().any(|t| t.id.as_str() == "t2"),
        "t2 must be ready after its predecessor completed"
    );
    assert!(!rescheduled.iter().any(|t| t.id.as_str() == "t1"));
}

/// dag 可读但 exec 缺失/损坏时，adopt 不得合成空执行态：那会把全部任务
/// 重置为 Pending 重新派发（重复副作用）。应保留 Loading 占位符，交给
/// gossip 从持有完整副本的对端拉取。
#[tokio::test]
async fn adopt_with_incomplete_snapshot_keeps_placeholder() {
    use crate::common::{STORE_KEY_DAG, STORE_KEY_EXEC};

    for (wf, corrupt_exec) in [
        (WorkflowId::from("wf-adopt-missing-exec"), false),
        (WorkflowId::from("wf-adopt-corrupt-exec"), true),
    ] {
        let dir = tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();

        let orch = Orchestrator::new()
            .with_signing_key(TEST_SIGNING_KEY.to_vec())
            .with_store(store.clone());
        orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
            .await
            .unwrap();
        drop(orch);

        let exec_key = format!("{STORE_KEY_EXEC}{}", wf.as_str());
        if corrupt_exec {
            store
                .put_batch(&[(exec_key, vec![0xDE, 0xAD, 0xBE, 0xEF])])
                .await
                .unwrap();
        } else {
            store.delete_batch(&[exec_key]).await.unwrap();
        }
        assert!(
            store
                .get(&format!("{STORE_KEY_DAG}{}", wf.as_str()))
                .await
                .unwrap()
                .is_some(),
            "test setup: dag snapshot must stay readable"
        );

        let fresh = Orchestrator::new()
            .with_signing_key(TEST_SIGNING_KEY.to_vec())
            .with_store(store);
        fresh.adopt_workflow(&wf).await.unwrap();

        assert!(fresh.has_workflow(&wf), "workflow must stay registered");
        assert!(
            !fresh.state.is_ready(&wf),
            "incomplete snapshot must leave a Loading placeholder, not a Ready slot"
        );
        assert!(
            fresh.recover_ready_tasks().is_empty(),
            "incomplete snapshot must not re-dispatch any task"
        );
    }
}

/// 接管快照缺 exec 或 results 段损坏时，restore 必须整份拒绝：
/// 合成空执行态或丢弃已完成结果都会造成不可恢复的降级。
#[tokio::test]
async fn restore_from_bytes_rejects_incomplete_or_corrupt_snapshot() {
    // 缺 exec 段：只有 dag 到达。
    let wf_missing = WorkflowId::from("wf-restore-missing-exec");
    let src = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    src.submit_dag(wf_missing.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    let (dag, _exec, _pending, _results) = src
        .get_workflow_state_bytes(&wf_missing)
        .await
        .expect("source state bytes");

    let dst = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    dst.restore_workflow_from_bytes(&wf_missing, Some(dag), None, None, None)
        .await;
    assert!(
        !dst.has_workflow(&wf_missing),
        "snapshot without execution must be rejected, not restored as empty"
    );

    // results 段损坏：dag/exec/pending 齐全但结果无法解码。
    let wf_corrupt = WorkflowId::from("wf-restore-corrupt-results");
    src.submit_dag(wf_corrupt.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    let (dag, exec, pending, _results) = src
        .get_workflow_state_bytes(&wf_corrupt)
        .await
        .expect("source state bytes");
    dst.restore_workflow_from_bytes(
        &wf_corrupt,
        Some(dag),
        Some(exec),
        Some(pending),
        Some(vec![0xFF, 0xFF]),
    )
    .await;
    assert!(
        !dst.has_workflow(&wf_corrupt),
        "corrupt results segment must reject the whole snapshot"
    );
}

/// 迟到的全量状态响应不得把本地已完成的进度回退。
#[tokio::test]
async fn restore_stale_full_state_does_not_regress_progress() {
    use crate::runtime::workflow::WorkflowExecution;

    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-stale-restore");

    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(ready.len(), 1);

    // 旧快照：t1 仍在 Running，t2/t3 Pending。
    let mut stale = WorkflowExecution::new(
        wf.clone(),
        vec![TaskId::from("t1"), TaskId::from("t2"), TaskId::from("t3")],
    );
    stale.mark_task_running(&TaskId::from("t1"));
    orch.restore_workflow(&wf, make_linear_dag(), stale, Default::default())
        .await;

    let state = orch.get_state(&wf).unwrap();
    assert_eq!(
        state.tasks[&TaskId::from("t1")].state,
        Phase::Completed,
        "stale full-state response must not regress completed task"
    );
    assert_eq!(state.tasks[&TaskId::from("t2")].state, Phase::Pending);
}

/// `completed_retention_count = 0`：终态即淘汰，事件水位不得留下残留。
///
/// `remove_workflow` 会清理 `event_seqs`；若终态事件在淘汰**之后**才追加，
/// `record_event_seq` 会把它重新插回，条目随每个被淘汰的工作流累积且永不回收。
#[tokio::test]
async fn zero_retention_eviction_leaves_no_event_seq_residue() {
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_config(config)
        .with_event_log(event_log.clone());

    let wf = WorkflowId::from("wf-zero-retention");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    orch.on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
        .await
        .unwrap();

    assert!(!orch.has_workflow(&wf), "retention=0 时终态必须被淘汰");
    assert!(
        orch.state.event_seq(&wf).is_none(),
        "淘汰后不得因终态事件重新写入事件水位"
    );
}

/// 淘汰只删快照并隐藏 topic，事件数据保留——审计出口因此必须仍可读。
///
/// `workflow_history` 曾以「工作流是否仍驻留内存」为前提提前返回空，
/// 使 `get_workflow_journal` 在淘汰后恒为空，与「journal 是唯一事实源」
/// 的承诺（以及 `evict_workflow` 里「不裁剪该 topic 的历史事件」的注释）
/// 直接冲突。
#[tokio::test]
async fn evicted_workflow_history_remains_readable() {
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_config(config)
        .with_event_log(event_log.clone());

    let wf = WorkflowId::from("wf-evicted-history");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    orch.on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
        .await
        .unwrap();

    assert!(!orch.has_workflow(&wf), "retention=0 时终态必须已淘汰");
    let history = orch.workflow_history(&wf, None);
    assert!(
        !history.is_empty(),
        "淘汰后历史仍应可查（journal 是唯一事实源）"
    );
}

// ─────────────── 恢复语义回归：淘汰复活 / journal-only 封口 ───────────────

/// 已淘汰的工作流不能因其 journal topic 仍在而被恢复期误判为
/// 「快照缺失的崩溃窗口」重新补建 slot —— 那会让已完成的任务再次派发。
#[tokio::test]
async fn evicted_workflow_is_not_resurrected_by_recover() {
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let orch = Orchestrator::new()
        .with_config(config.clone())
        .with_store(store.clone())
        .with_event_log(event_log.clone());

    let wf = WorkflowId::from("wf-evicted-not-resurrected");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    orch.on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
        .await
        .unwrap();
    assert!(!orch.has_workflow(&wf), "retention=0 时终态必须已淘汰");
    drop(orch);

    let recovered = Orchestrator::recover(store, config, Some(event_log))
        .await
        .unwrap();
    assert!(
        !recovered.has_workflow(&wf),
        "evicted workflow must not be rebuilt from its residual journal topic"
    );
    assert!(!recovered.active_workflow_ids().contains(&wf));
}

/// journal-first 提交在快照落盘前崩溃：恢复不仅要重建 DAG 与任务，
/// 还必须恢复「节点集已封口」，否则全部任务完成后终态判定永远早退。
#[tokio::test]
async fn journal_only_submit_restores_seal_and_reaches_terminal() {
    use crate::common::{STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING};
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-journal-only-seal");
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit(wf.clone(), make_linear_dag()).await.unwrap();
    for prefix in [STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING] {
        for (key, _) in store.scan_prefix(prefix).await.unwrap() {
            store.delete(&key).await.unwrap();
        }
    }
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    assert!(
        recovered
            .state
            .lock_slot_read(&wf)
            .expect("journal-only workflow must be discovered")
            .execution
            .nodes_sealed(),
        "整图提交的封口状态必须随 journal 恢复"
    );
    for id in ["t1", "t2", "t3"] {
        recovered
            .on_task_completed(&wf, &TaskId::from(id), b"r".to_vec(), None)
            .await
            .unwrap();
    }
    assert_eq!(
        recovered.get_state(&wf).unwrap().state,
        Phase::Completed,
        "恢复后全部任务完成必须收敛到终态"
    );
}

/// journal-only 重建必须应用工作流级终态事件：工作流级 `cancel` /
/// `fail_workflow` 只写工作流级 `Cancelled` / `Failed` 事件（逐任务翻转不经
/// 任务级事件），快照缺失（落盘失败 + 崩溃）时重放侧若 no-op，会把已终态的
/// 工作流复活为 Running 并重派任务。journal-only 重建必须与快照重建收敛到
/// 同一终态，任务不得被重投。
#[tokio::test]
async fn journal_only_recover_applies_workflow_level_terminal_events() {
    use crate::common::{STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING};
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    // 取消路径：终态事实只存在于工作流级 `Cancelled` 事件。
    let wf = WorkflowId::from("wf-journal-only-cancel");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.cancel(&wf).await.unwrap();
    assert_eq!(orch.get_state(&wf).unwrap().state, Phase::Cancelled);
    // 失败路径：错误串只存在于工作流级 `Failed` 事件。
    let wff = WorkflowId::from("wf-journal-only-failed");
    orch.submit_dag(wff.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.fail_workflow(&wff, "boom".to_string()).await.unwrap();
    assert_eq!(orch.get_state(&wff).unwrap().state, Phase::Failed);
    drop(orch);

    // 删除快照三键，仅留 journal：模拟「快照落盘失败 + 崩溃」后只能从
    // journal 重建的恢复路径。
    for prefix in [STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING] {
        for (key, _) in store.scan_prefix(prefix).await.unwrap() {
            store.delete(&key).await.unwrap();
        }
    }

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    let cancelled = recovered.get_state(&wf).unwrap();
    assert_eq!(
        cancelled.state,
        Phase::Cancelled,
        "journal-only rebuild must honor the workflow-level Cancelled event"
    );
    assert!(
        cancelled
            .tasks
            .values()
            .all(|ts| ts.state == Phase::Cancelled),
        "cancelled workflow's tasks must not stay Pending for redispatch"
    );
    let failed = recovered.get_state(&wff).unwrap();
    assert_eq!(
        failed.state,
        Phase::Failed,
        "journal-only rebuild must honor the workflow-level Failed event"
    );
    assert_eq!(
        failed.error.as_deref(),
        Some("boom"),
        "the Failed event's error must land in the workflow error summary"
    );
    // 两条工作流均已终态：恢复期不得重投任何任务。
    let ready = recovered.recover_ready_tasks();
    assert!(
        ready.is_empty(),
        "terminal workflows must not redispatch tasks after journal-only rebuild, got {:?}",
        ready.iter().map(|t| t.id.as_str()).collect::<Vec<_>>()
    );
}

/// `fail_task` 的终态分支必须与其它终态入口共用 `complete_terminal`：
/// retention=0 的淘汰、终态事件与等待者释放不能因走了另一条路径而缺失。
#[tokio::test]
async fn task_failure_terminal_path_shares_terminal_settlement() {
    use crate::runtime::state::log::{EventLog, MemoryEventLog};
    use crate::runtime::workflow::orchestrator::types::JournalEvent;

    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_config(config)
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-fail-task-settlement");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();

    orch.fail_task(&wf, &TaskId::from("only"), "boom".into(), None)
        .await
        .unwrap();

    assert!(
        !orch.has_workflow(&wf),
        "fail_task 终态必须复用 complete_terminal 的淘汰语义"
    );
    let topic = format!("workflow:{}", wf.as_str());
    let entries = event_log.read_after(&topic, None).unwrap();
    assert!(entries.iter().any(|entry| {
        postcard::from_bytes::<JournalEvent>(&entry.payload)
            .is_ok_and(|p| matches!(p, JournalEvent::Failed { .. }))
    }));
}

/// 工作流级硬超时是第四个终态入口：置 Failed 后同样要释放等待点 park 的等待者。
#[tokio::test]
async fn workflow_timeout_releases_parked_wait_point_waiters() {
    let mut config = ActantConfig::default();
    config.workflow.state_poll_interval_ms = 20;
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_config(config);
    let wf = WorkflowId::from("wf-timeout-release-waiters");
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), Some(10), None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    orch.register_wait_point(&wf, "go", WaitCondition::Signal { name: "go".into() })
        .unwrap();
    let rx = orch.register_wait_point_waiter(wf.clone(), "go");

    let cancel_tx = orch.start_time_watcher();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), rx)
        .await
        .expect("超时收尾必须释放 park 中的等待点等待者");
    assert!(
        outcome.is_err(),
        "终态释放是丢弃 sender 使 receiver 收到 Err，而非投递信号"
    );
    let _ = cancel_tx.send(true);
}

/// `completed_retention_count = N > 0`：按终态结算顺序保留最近 N 个工作流，
/// 超出的最旧工作流被淘汰。
#[tokio::test]
async fn retention_count_evicts_oldest_terminal_workflows() {
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 1;
    let orch = Orchestrator::new().with_config(config);

    for name in ["wf-retention-old", "wf-retention-new"] {
        let wf = WorkflowId::from(name);
        let mut dag = Dag::new();
        dag.add_node(make_node("only", "only")).unwrap();
        let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
        orch.mark_task_running(&wf, &roots[0].id).unwrap();
        orch.on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
            .await
            .unwrap();
    }

    assert!(
        !orch.has_workflow(&WorkflowId::from("wf-retention-old")),
        "超出保留数的最旧终态工作流必须被淘汰"
    );
    assert!(orch.has_workflow(&WorkflowId::from("wf-retention-new")));
}

/// deadline 与启动时刻都必须能从 journal 恢复，否则后台 flush 前崩溃后
/// 工作流级硬超时形同虚设。
#[tokio::test]
async fn journal_only_deadline_and_start_time_are_restored() {
    use crate::common::{STORE_KEY_DAG, STORE_KEY_EVENT_SEQ, STORE_KEY_EXEC, STORE_KEY_PENDING};
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-journal-deadline");
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), Some(5), None)
        .await
        .unwrap();
    let original_start = orch
        .get_state(&wf)
        .unwrap()
        .started_at_ms()
        .expect("start 必须记录启动时刻");
    for prefix in [
        STORE_KEY_DAG,
        STORE_KEY_EXEC,
        STORE_KEY_PENDING,
        STORE_KEY_EVENT_SEQ,
    ] {
        for (key, _) in store.scan_prefix(prefix).await.unwrap() {
            store.delete(&key).await.unwrap();
        }
    }
    drop(orch);
    // 拉开时间差：重放 Started 时 mark_running 会填入「当前时刻」，若没有
    // StartedAt 覆盖，硬超时就会从重启时刻重新计时。
    tokio::time::sleep(std::time::Duration::from_millis(8)).await;

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    let state = recovered
        .get_state(&wf)
        .expect("journal-only workflow must be recovered");
    // deadline 行为化断言：重放已把 started_at 回拨为原始时刻，恢复时刻已
    // 超过短 deadline——`is_expired` 成立即同时证明 deadline 与 started_at
    // 都从 journal 恢复（任一缺失，is_expired 恒为 false）。
    assert!(
        state.is_expired(),
        "journal-only deadline must be restored from replay"
    );
    assert_eq!(
        state.started_at_ms(),
        Some(original_start),
        "启动时刻必须是 journal 里的原始值，而不是恢复时刻"
    );
}

// ─────────────── 淘汰语义复查：查询面 / 重启 / id 重用 / 墓碑失败 ───────────────

/// 淘汰是「终态后由别的工作流结算触发」的异步事件。若被淘汰工作流的终态摘要
/// 随之消失，`FlowHandle.result()` 的轮询会抛 NotFound，驱动方会把 Failed
/// 误报成 completed。
#[tokio::test]
async fn evicted_terminal_summary_stays_queryable() {
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 1;
    let orch = Orchestrator::new().with_config(config);

    let failed = WorkflowId::from("wf-summary-failed");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch
        .submit_dag(failed.clone(), dag, None, None)
        .await
        .unwrap();
    orch.mark_task_running(&failed, &roots[0].id).unwrap();
    orch.fail_task(&failed, &TaskId::from("only"), "boom".into(), None)
        .await
        .unwrap();

    // 第二个终态结算把第一个挤淘汰。
    let newer = WorkflowId::from("wf-summary-newer");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch
        .submit_dag(newer.clone(), dag, None, None)
        .await
        .unwrap();
    orch.mark_task_running(&newer, &roots[0].id).unwrap();
    orch.on_task_completed(&newer, &TaskId::from("only"), b"r".to_vec(), None)
        .await
        .unwrap();

    assert!(
        !orch.has_workflow(&failed),
        "超出保留数的终态工作流应被淘汰"
    );
    let summary = orch
        .state_summary(&failed)
        .expect("淘汰后终态摘要仍须可查，否则轮询抛 NotFound / 误报 completed");
    assert_eq!(summary.state, Phase::Failed.as_str());
    assert_eq!(summary.error.as_deref(), Some("boom"));
}

/// 淘汰顺序只统计运行期结算时，重启后从快照加载的历史终态工作流永远进不了
/// 队列，也就永远不会被淘汰——与「最多保留 N 个终态工作流」的契约不符。
#[tokio::test]
async fn recover_rebuilds_terminal_retention_order() {
    use crate::common::STORE_KEY_EXEC;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 2;
    let orch = Orchestrator::new()
        .with_config(config.clone())
        .with_store(store.clone());

    for i in 0..4 {
        let wf = WorkflowId::from(format!("wf-restart-{i}"));
        let mut dag = Dag::new();
        dag.add_node(make_node("only", "only")).unwrap();
        let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
        orch.mark_task_running(&wf, &roots[0].id).unwrap();
        orch.on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
            .await
            .unwrap();
    }
    drop(orch);

    let recovered = Orchestrator::recover(store.clone(), config, None)
        .await
        .unwrap();
    let oldest = WorkflowId::from("wf-restart-2");
    assert!(recovered.has_workflow(&oldest), "快照应恢复历史终态工作流");

    // 重启后第一个新结算的工作流必须触发按 N 淘汰，把最旧的历史工作流清掉。
    let wf = WorkflowId::from("wf-restart-after-recover");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = recovered
        .submit_dag(wf.clone(), dag, None, None)
        .await
        .unwrap();
    recovered.mark_task_running(&wf, &roots[0].id).unwrap();
    recovered
        .on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
        .await
        .unwrap();

    let persisted_terminal = store.scan_prefix(STORE_KEY_EXEC).await.unwrap().len();
    assert!(
        !recovered.has_workflow(&oldest),
        "重启后重建的淘汰顺序必须让最旧的历史终态工作流被淘汰"
    );
    assert!(
        persisted_terminal <= 2,
        "重启后终态快照总数不得超过保留数，实际 {persisted_terminal}"
    );
}

/// 墓碑与 workflow_id 绑定且永久保留：同 id 重新提交后，旧墓碑会让恢复期
/// 跳过补建，新工作流在「快照落盘前崩溃」窗口丢失；同时旧代事件会被全量
/// 重放，污染新代 DAG。
#[tokio::test]
async fn reused_workflow_id_is_not_dropped_by_stale_eviction_marker() {
    use crate::common::{STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING};
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let wf = WorkflowId::from("wf-reused-id");

    // 第一代：整图提交 → 完成 → 淘汰（写墓碑）。
    let first = Orchestrator::new()
        .with_config(config.clone())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let _roots = first
        .submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    for id in ["t1", "t2", "t3"] {
        first.mark_task_running(&wf, &TaskId::from(id)).unwrap();
        first
            .on_task_completed(&wf, &TaskId::from(id), b"r".to_vec(), None)
            .await
            .unwrap();
    }
    assert!(!first.has_workflow(&wf), "retention=0 终态后应已淘汰");
    drop(first);

    // 第二代：同 id、不同 DAG，提交后抹掉快照模拟 journal-only 崩溃。
    let second = Orchestrator::new()
        .with_config(config)
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let mut dag = Dag::new();
    dag.add_node(make_node("fresh", "fresh")).unwrap();
    second.submit(wf.clone(), dag).await.unwrap();
    for prefix in [STORE_KEY_DAG, STORE_KEY_EXEC, STORE_KEY_PENDING] {
        for (key, _) in store.scan_prefix(prefix).await.unwrap() {
            store.delete(&key).await.unwrap();
        }
    }
    drop(second);

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    assert!(
        recovered.has_workflow(&wf),
        "同 id 新代不能被旧墓碑挡住 journal-only 补建"
    );
    assert_eq!(
        recovered.get_dag(&wf).map(|d| d.node_count()),
        Some(1),
        "只应重放新一代的事件，旧代 NodeAdded 不得污染新 DAG"
    );
}

/// 只在 append 上注入失败的 EventLog，其余委托给内存实现。
struct FailingAppendEventLog {
    inner: crate::runtime::state::log::MemoryEventLog,
    fail: std::sync::atomic::AtomicBool,
}

impl crate::runtime::state::log::EventLog for FailingAppendEventLog {
    fn append(&self, topic: &str, payload: &[u8]) -> Result<crate::runtime::state::log::EventId> {
        if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(ActantError::Internal("injected append failure".into()));
        }
        self.inner.append(topic, payload)
    }
    fn append_events(
        &self,
        events: &[(&str, &[u8])],
    ) -> Result<Vec<crate::runtime::state::log::EventId>> {
        if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(ActantError::Internal("injected append failure".into()));
        }
        self.inner.append_events(events)
    }
    fn read_after(
        &self,
        topic: &str,
        after: Option<&crate::runtime::state::log::EventId>,
    ) -> Result<Vec<crate::runtime::state::log::LogEntry>> {
        self.inner.read_after(topic, after)
    }
    fn list_topics(&self) -> Result<Vec<String>> {
        self.inner.list_topics()
    }
    fn trim_absorbed(
        &self,
        topic: &str,
        up_to: &crate::runtime::state::log::EventId,
        keep: usize,
    ) -> Result<usize> {
        self.inner.trim_absorbed(topic, up_to, keep)
    }
    fn hide_topic(&self, topic: &str) -> Result<()> {
        self.inner.hide_topic(topic)
    }
}

/// 墓碑是「已淘汰」的唯一凭据：写入失败时若仍删除快照，重启会把已完成
/// 任务重建为 Pending 并重新派发。
#[tokio::test]
async fn eviction_marker_failure_does_not_delete_snapshot() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let log = Arc::new(FailingAppendEventLog {
        inner: Default::default(),
        fail: std::sync::atomic::AtomicBool::new(false),
    });
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let orch = Orchestrator::new()
        .with_config(config)
        .with_store(store.clone())
        .with_event_log(log.clone());
    let wf = WorkflowId::from("wf-marker-failure");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    orch.submit(wf.clone(), dag).await.unwrap();

    log.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    orch.evict_workflow(&wf).await;

    assert!(
        orch.has_workflow(&wf),
        "墓碑写入失败时不得淘汰，否则重启会复活并重跑已完成任务"
    );
}

// ─────────────── 遗留项：水位 / schema 1 / 淘汰 topic 扫描 ───────────────

/// id 重用且新代快照已落盘、但 `event_seq_key` 尚未 flush 时，恢复期没有
/// 水位，会从头全量重放同一 topic 里的旧代事件，把旧节点插进新 DAG。
#[tokio::test]
async fn reused_id_with_snapshot_but_no_watermark_replays_only_current_generation() {
    use crate::common::{STORE_KEY_DAG, STORE_KEY_EVENT_SEQ, STORE_KEY_EXEC, STORE_KEY_PENDING};
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let wf = WorkflowId::from("wf-reused-with-snapshot");

    // 第一代：整图提交 → 完成 → 淘汰。
    let first = Orchestrator::new()
        .with_config(config.clone())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let _roots = first
        .submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    for id in ["t1", "t2", "t3"] {
        first.mark_task_running(&wf, &TaskId::from(id)).unwrap();
        first
            .on_task_completed(&wf, &TaskId::from(id), b"r".to_vec(), None)
            .await
            .unwrap();
    }
    assert!(!first.has_workflow(&wf));
    drop(first);

    // 第二代：同 id、不同 DAG。submit 只写 dag/exec/pending 快照，不写
    // event_seq_key，模拟后台 flush 之前的崩溃窗口。
    let second = Orchestrator::new()
        .with_config(config)
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let mut dag = Dag::new();
    dag.add_node(make_node("fresh", "fresh")).unwrap();
    second.submit(wf.clone(), dag).await.unwrap();
    for prefix in [STORE_KEY_EVENT_SEQ] {
        for (key, _) in store.scan_prefix(prefix).await.unwrap() {
            store.delete(&key).await.unwrap();
        }
    }
    drop(second);
    // 确认快照确实在（否则测的是 journal-only 场景而非本例）。
    assert!(
        !store.scan_prefix(STORE_KEY_DAG).await.unwrap().is_empty()
            || !store.scan_prefix(STORE_KEY_EXEC).await.unwrap().is_empty()
            || !store
                .scan_prefix(STORE_KEY_PENDING)
                .await
                .unwrap()
                .is_empty(),
        "第二代快照应已落盘"
    );

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    assert_eq!(
        recovered.get_dag(&wf).map(|d| d.node_count()),
        Some(1),
        "有快照但无水位时也必须只重放当前代事件"
    );
}

/// 淘汰后 topic 不应再出现在 list_topics 中，否则恢复期要对每个历史
/// 工作流全量读一遍事件；但历史事件本身仍须可查（审计面）。
#[tokio::test]
async fn evicted_topic_leaves_topic_list_but_keeps_journal_history() {
    use crate::runtime::state::log::{EventLog, MemoryEventLog};

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let orch = Orchestrator::new()
        .with_config(config)
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-hidden-topic");
    let topic = format!("workflow:{}", wf.as_str());
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    orch.on_task_completed(&wf, &TaskId::from("only"), b"r".to_vec(), None)
        .await
        .unwrap();
    assert!(!orch.has_workflow(&wf));

    let topics = event_log.list_topics().unwrap();
    assert!(
        !topics.contains(&topic),
        "已淘汰 topic 不应再被 list_topics 返回，实际 {topics:?}"
    );
    let entries = event_log.read_after(&topic, None).unwrap();
    assert!(
        entries.iter().any(|e| {
            postcard::from_bytes::<JournalEvent>(&e.payload)
                .is_ok_and(|ev| matches!(ev, JournalEvent::Completed { .. }))
        }),
        "淘汰不得删掉审计历史"
    );

    drop(orch);
    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    assert!(!recovered.has_workflow(&wf), "淘汰工作流不得被补建复活");
}

/// workflow_id 的约束只有两条：非空、不超过 `workflow:{id}` 话题预算。
///
/// 字符集不设限——存储层（event_log 键、结果分槽键）用长度前缀编码 topic，
/// `:` 不再造成前缀互相包含，因此 `team:job` 一类外部标识可直接使用。
#[tokio::test]
async fn submit_validates_workflow_id_shape() {
    let orch = Orchestrator::new();

    // 空 id 拒绝。
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let err = orch
        .submit(WorkflowId::from(String::new()), dag)
        .await
        .unwrap_err();
    assert!(matches!(err, ActantError::Config(_)), "empty: {err}");

    // 超长 id 拒绝：超出后 journal topic 会被 `Topic::from` 降级为无效话题，
    // 跨节点同步静默失效，故在提交期报错。
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    let too_long = "w".repeat(crate::common::MAX_WORKFLOW_ID_LEN + 1);
    let err = orch
        .submit(WorkflowId::from(too_long.clone()), dag)
        .await
        .unwrap_err();
    assert!(
        matches!(err, ActantError::Config(_)) && err.to_string().contains("budget"),
        "{too_long:?}: {err}"
    );

    // 含 ':' 的 id 合法。
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    orch.submit(WorkflowId::from("team:job".to_string()), dag)
        .await
        .expect("colon in workflow id must be accepted");
}

/// corrupt 清理与 evict 同口径：墓碑先行。快照损坏的工作流在恢复期被
/// 移除后，journal topic 必须带 Evicted 墓碑且从 list_topics 隐藏，否则
/// 下次恢复会补建空 slot 并重放旧事件重新派发已完成的任务。
#[tokio::test]
async fn corrupt_workflow_cleanup_writes_eviction_marker() {
    use crate::common::STORE_KEY_EXEC;
    use crate::runtime::state::log::{EventLog, MemoryEventLog};

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-corrupt-tombstone");

    // 直接写入损坏的 exec 快照，触发恢复期的 corrupt 清理路径。
    store
        .put_batch(&[(
            format!("{STORE_KEY_EXEC}{}", wf.as_str()),
            vec![0xDE, 0xAD, 0xBE, 0xEF],
        )])
        .await
        .unwrap();

    let _orch = Orchestrator::recover(store, recover_config(), Some(event_log.clone()))
        .await
        .unwrap();

    let topic = format!("workflow:{}", wf.as_str());
    let entries = event_log.read_after(&topic, None).unwrap();
    assert!(
        entries.iter().any(|e| {
            postcard::from_bytes::<JournalEvent>(&e.payload)
                .is_ok_and(|ev| matches!(ev, JournalEvent::Evicted { .. }))
        }),
        "corrupt 清理必须写 Evicted 墓碑"
    );
    assert!(
        !event_log.list_topics().unwrap().contains(&topic),
        "corrupt 清理后 topic 应从恢复期扫描中隐藏"
    );
}

/// journal 是唯一事实源：dag 快照缺失时，恢复必须能由 journal 重建节点集，
/// 而不是丢掉整个工作流。
///
/// 这条契约决定「提交路径能否不再同步写全量 dag 快照」——如果快照缺失等于
/// 数据丢失，那么每次 `add_node` 都必须同步重编码全量 DAG（提交成本 O(N²)）；
/// 如果 journal 足够，快照就只是缓存，可以退化为后台批量写。
#[tokio::test]
async fn recover_rebuilds_dag_from_journal_when_dag_snapshot_missing() {
    use crate::common::STORE_KEY_DAG;
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-journal-only-dag");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let roots = orch
        .submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    orch.mark_task_running(&wf, &roots[0].id).unwrap();
    orch.on_task_completed(&wf, &TaskId::from("t1"), b"r1".to_vec(), None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    // 模拟「journal 已落盘、dag 快照落后或丢失」。
    store
        .delete_batch(&[format!("{STORE_KEY_DAG}{}", wf.as_str())])
        .await
        .unwrap();

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    assert!(
        recovered.has_workflow(&wf),
        "dag 快照缺失时工作流被整体丢弃：journal 未能补建节点集"
    );
    let state = recovered.get_state(&wf).unwrap();
    assert_eq!(
        state.tasks.len(),
        3,
        "由 journal 重建的节点集应包含全部 3 个节点"
    );
    assert_eq!(
        state.tasks[&TaskId::from("t1")].state,
        Phase::Completed,
        "已完成节点不得因快照缺失而被重置为 Pending（会重复执行副作用）"
    );
}

// ───────────────────────── 过期代数结果丢弃（attempt fencing） ─────────────────────────

/// 重试把任务推进到 attempt=1 后，attempt=0 的迟到完成结果必须被丢弃：
/// 不写任务结果、不推进后继。回灌路径若传 `None`（放行），旧代结果会被
/// 当作合法完成写入——本用例是 fencing 生效的行为判据。
#[tokio::test]
async fn stale_generation_completion_is_dropped_after_retry() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-attempt-fence");

    let mut dag = Dag::new();
    let mut node = make_node("t1", "retryable");
    node.retry_policy = Some(RetryPolicy {
        max_retries: 2,
        delay_ms: 0,
        backoff_multiplier: 1.0,
        max_delay_ms: 0,
    });
    dag.add_node(node).unwrap();
    dag.add_node(make_node("t2", "successor")).unwrap();
    dag.add_edge(TaskId::from("t1"), TaskId::from("t2"))
        .unwrap();
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();

    // 第一次执行失败 → 重试裁决，attempt 推进到 1。
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();
    orch.handle_task_failure(&wf, &TaskId::from("t1"), "boom".into(), Some(0))
        .await
        .unwrap();
    orch.mark_task_running(&wf, &TaskId::from("t1")).unwrap();

    // 旧代（attempt 0）结果迟到：入口裁决拒绝，且状态推进路径同样拒绝。
    assert!(
        !orch.result_attempt_accepted(&wf, &TaskId::from("t1"), 0),
        "stale generation must be rejected at the entry decision"
    );
    let (ready, terminal) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"stale".to_vec(), Some(0))
        .await
        .unwrap();
    assert!(ready.is_empty(), "过期结果不得推进后继");
    assert!(!terminal, "过期结果不得封口工作流");

    let state = orch.get_state(&wf).unwrap();
    let t1 = &state.tasks[&TaskId::from("t1")];
    assert_eq!(t1.state, Phase::Running, "过期结果不得改变任务状态");
    assert!(
        t1.result.is_none(),
        "过期结果不得写入任务结果（旧执行已被放弃）"
    );
    assert_eq!(
        state.tasks[&TaskId::from("t2")].state,
        Phase::Pending,
        "后继必须仍等待新一代结果"
    );

    // 新一代结果正常生效。
    assert!(orch.result_attempt_accepted(&wf, &TaskId::from("t1"), 1));
    let (ready, _) = orch
        .on_task_completed(&wf, &TaskId::from("t1"), b"ok".to_vec(), Some(1))
        .await
        .unwrap();
    assert_eq!(ready.len(), 1, "当前代结果必须推进后继");
    assert_eq!(ready[0].id.as_str(), "t2");
}

// ───────────────────────── 结果分槽（R-1）：快照不含结果、恢复从分槽重建 ─────────────────────────

/// 执行快照不得内嵌任务结果：大结果只写入分槽键，快照体积与结果大小无关。
#[tokio::test]
async fn exec_snapshot_size_does_not_include_task_results() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let wf = WorkflowId::from("wf-result-slot-size");
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    let t1 = TaskId::from("t1");
    orch.mark_task_running(&wf, &t1).unwrap();

    let big = vec![7u8; 2 * 1024 * 1024];
    orch.on_task_completed(&wf, &t1, big.clone(), None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();

    let exec_key = format!("{}{}", crate::common::STORE_KEY_EXEC, wf.as_str());
    let exec_bytes = store
        .get(&exec_key)
        .await
        .unwrap()
        .expect("exec snapshot must exist");
    assert!(
        exec_bytes.len() < 64 * 1024,
        "exec snapshot must not embed task results, got {} bytes",
        exec_bytes.len()
    );

    // 结果分槽键的格式由 keys 模块生成（带 workflow_id 长度前缀），
    // 这里直接取同一函数，避免测试自写一份格式后随实现漂移。
    let slot_key = super::keys::task_result_key(&wf, &t1);
    let slot_bytes = store
        .get(&slot_key)
        .await
        .unwrap()
        .expect("task result slot must exist");
    assert_eq!(slot_bytes, big, "result slot must carry the exact payload");
}

/// 重启恢复：非终态工作流的结果从分槽重建（执行快照本身不含结果）。
#[tokio::test]
async fn recovery_restores_task_results_from_slots() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-recover-slots");
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    let t1 = TaskId::from("t1");
    orch.mark_task_running(&wf, &t1).unwrap();
    let result = vec![3u8; 128 * 1024];
    orch.on_task_completed(&wf, &t1, result.clone(), None)
        .await
        .unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    let state = recovered
        .get_state(&wf)
        .expect("workflow must be recovered");
    assert_eq!(
        state.tasks[&t1].result.as_deref().map(|v| v.as_slice()),
        Some(result.as_slice()),
        "recovered result must match the persisted payload"
    );
}

/// 终态 Completed：分槽被删除，聚合结果按 task_id 升序回填到各任务。
#[tokio::test]
async fn recovery_restores_terminal_completed_results_from_packed_group() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-recover-terminal");
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();

    let results: Vec<(TaskId, Vec<u8>)> = vec![
        (TaskId::from("t1"), b"r1".to_vec()),
        (TaskId::from("t2"), b"r2".to_vec()),
        (TaskId::from("t3"), b"r3".to_vec()),
    ];
    for (task_id, bytes) in &results {
        orch.mark_task_running(&wf, task_id).unwrap();
        orch.on_task_completed(&wf, task_id, bytes.clone(), None)
            .await
            .unwrap();
    }
    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Completed);
    drop(orch);

    let slot_prefix = format!("{}{}:", crate::common::STORE_KEY_TASK_RESULT, wf.as_str());
    let slots = store.scan_prefix(&slot_prefix).await.unwrap();
    assert!(
        slots.is_empty(),
        "Completed terminal workflows keep only the packed result, found {} slots",
        slots.len()
    );

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    let state = recovered
        .get_state(&wf)
        .expect("workflow must be recovered");
    for (task_id, bytes) in &results {
        assert_eq!(
            state.tasks[task_id].result.as_deref().map(|v| v.as_slice()),
            Some(bytes.as_slice()),
            "packed result must be re-split back to task {task_id}"
        );
    }
}

/// 终态 Failed：没有聚合结果，已完成节点的分槽必须保留并在重启后恢复。
#[tokio::test]
async fn recovery_keeps_results_for_failed_workflows() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-recover-failed");
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    let t1 = TaskId::from("t1");
    orch.mark_task_running(&wf, &t1).unwrap();
    let result = b"kept-result".to_vec();
    orch.on_task_completed(&wf, &t1, result.clone(), None)
        .await
        .unwrap();
    orch.handle_task_failure(&wf, &TaskId::from("t2"), "boom".to_string(), None)
        .await
        .unwrap();
    drop(orch);

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    let state = recovered
        .get_state(&wf)
        .expect("workflow must be recovered");
    assert_eq!(state.state, Phase::Failed);
    assert_eq!(
        state.tasks[&t1].result.as_deref().map(|v| v.as_slice()),
        Some(result.as_slice()),
        "failed workflows must keep completed task results"
    );
}

// ───────────────────────── 活跃清单代际缓存（R-2） ─────────────────────────

/// 清单快照在代际未变时复用同一 `Arc`；插入工作流后代际变化并重建。
#[tokio::test]
async fn active_inventory_snapshot_is_reused_until_state_changes() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf1 = WorkflowId::from("wf-inventory-1");
    orch.submit(wf1.clone(), make_linear_dag()).await.unwrap();

    let inventory = orch.active_inventory_handle();
    let first = inventory.snapshot();
    let second = inventory.snapshot();
    assert!(
        Arc::ptr_eq(&first, &second),
        "unchanged generation must reuse the cached snapshot"
    );
    assert_eq!(first.ids, vec![wf1.clone()]);

    let wf2 = WorkflowId::from("wf-inventory-2");
    orch.submit(wf2.clone(), make_linear_dag()).await.unwrap();
    let third = inventory.snapshot();
    assert!(
        !Arc::ptr_eq(&first, &third),
        "state change must invalidate the cached snapshot"
    );
    assert_eq!(third.ids.len(), 2);
    assert!(third.set.contains(&wf2));
}

/// 工作流进入终态后必须立即离开清单（心跳据此停止为它上报孤儿归属）。
#[tokio::test]
async fn active_inventory_drops_terminal_workflow() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-inventory-terminal");
    orch.submit_dag(wf.clone(), make_linear_dag(), None, None)
        .await
        .unwrap();
    for task in ["t1", "t2", "t3"] {
        let task_id = TaskId::from(task);
        orch.mark_task_running(&wf, &task_id).unwrap();
        orch.on_task_completed(&wf, &task_id, b"r".to_vec(), None)
            .await
            .unwrap();
    }
    assert_eq!(orch.get_state(&wf).unwrap().state, Phase::Completed);

    let snapshot = orch.active_inventory_handle().snapshot();
    assert!(
        !snapshot.set.contains(&wf),
        "terminal workflow must leave the active inventory"
    );
}

/// 整图提交并启动：一个 journal 批次、根任务返回、状态立即 Running。
///
/// 「一个批次」是声明式 DAG 的核心收益（N 节点一次 fsync，而不是逐节点一次），
/// 用 `MemoryEventLog::batch_appends` 直接计数——事件内容与逐条 append 完全相同，
/// 只有落盘次数不同，靠事件列表断言不出来。
#[tokio::test]
async fn submit_dag_writes_single_batch_and_returns_roots() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log.clone());
    let wf = WorkflowId::from("wf-submit-dag");

    // a、b 为根，c 依赖二者（菱形的一半）。
    let mut dag = Dag::new();
    dag.add_node(make_node("a", "a")).unwrap();
    dag.add_node(make_node("b", "b")).unwrap();
    dag.add_node(make_node("c", "c")).unwrap();
    dag.add_edge(TaskId::from("a".to_string()), TaskId::from("c".to_string()))
        .unwrap();
    dag.add_edge(TaskId::from("b".to_string()), TaskId::from("c".to_string()))
        .unwrap();

    let roots = orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    let mut root_ids: Vec<String> = roots.iter().map(|t| t.id.to_string()).collect();
    root_ids.sort();
    assert_eq!(root_ids, vec!["a", "b"], "只有根任务应被返回");

    // 提交后立即 Running：不存在「已登记但未启动」的中间态。
    let state = orch
        .state
        .lock_slot_read(&wf)
        .expect("workflow slot")
        .execution
        .state;
    assert_eq!(state, Phase::Running);

    // journal：写入只经过一次 append_events。
    assert_eq!(event_log.batch_appends(), 1, "整图提交必须只落一个批次");
    let names = event_names(&read_history(&event_log, &wf));
    assert_eq!(
        names.iter().filter(|n| **n == "NodeAdded").count(),
        3,
        "got {names:?}"
    );
    for expected in ["Submitted", "NodesSealed", "Started"] {
        assert!(names.contains(&expected), "missing {expected}: {names:?}");
    }

    // 根任务 payload 已签名：未签名会被 `require_payload_signing` 节点拒绝。
    for task in &roots {
        assert!(
            !task.payload.is_empty(),
            "root {} payload must be signed",
            task.id
        );
    }
}

/// 空图不能走 `submit_dag`：空 DAG 是 flow 增量提交的外壳，没有根任务。
#[tokio::test]
async fn submit_dag_rejects_empty_graph() {
    let orch = Orchestrator::new();
    let err = orch
        .submit_dag(WorkflowId::from("wf-empty-dag"), Dag::new(), None, None)
        .await
        .unwrap_err();
    assert!(matches!(err, ActantError::Config(_)), "{err}");
}

/// 图语义随 journal 恢复：Dag 快照缺失时也不能退回默认语义。
///
/// `any_of` 与 `all_of` 的差别只在「有前驱失败」后显现：前者留着合流，
/// 后者立刻剪掉。语义若丢失，重启后的工作流会按错误规则收尾——而这件事
/// 在状态里看不出来（任务还没失败），所以直接断言恢复出的声明。
#[tokio::test]
async fn recover_keeps_graph_semantics_when_dag_snapshot_missing() {
    use crate::common::STORE_KEY_DAG;
    use crate::runtime::state::log::MemoryEventLog;
    use crate::runtime::workflow::GraphSemanticsSpec;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let event_log = Arc::new(MemoryEventLog::default());
    let wf = WorkflowId::from("wf-journal-only-semantics");

    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_store(store.clone())
        .with_event_log(event_log.clone());
    let mut dag = make_linear_dag();
    dag.graph_semantics = GraphSemanticsSpec::AnyOf;
    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.flush_dirty().await.unwrap();
    drop(orch);

    store
        .delete_batch(&[format!("{STORE_KEY_DAG}{}", wf.as_str())])
        .await
        .unwrap();

    let recovered = Orchestrator::recover(store, recover_config(), Some(event_log))
        .await
        .unwrap();
    let dag = recovered.get_dag(&wf).expect("dag rebuilt from journal");
    assert_eq!(
        dag.graph_semantics,
        GraphSemanticsSpec::AnyOf,
        "语义声明未随 journal 恢复：重启后会按 all_of 静默继续"
    );
    let state = recovered.get_state(&wf).unwrap();
    assert_eq!(state.graph_semantics().name(), "any_of");
}

// ───────────────────────── 声明式图的数据依赖（输入随派发帧搬运） ─────────────────────────

/// 前驱完成后，后继的派发载荷前缀携带前驱结果字节，顺序与 `DagNode::inputs` 一致。
///
/// 这是「提交时不需要上游值」的唯一证据：整图在 `src` 完成前就已登记，载荷里
/// 只有一个下标；字节是派发前一刻才被搬进去的。
#[tokio::test]
async fn dispatch_payload_carries_upstream_results() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-deferred-inputs");

    let mut dag = Dag::new();
    dag.add_node(make_node("src", "src")).unwrap();
    dag.add_node(make_node("other", "other")).unwrap();
    let mut join = make_node("join", "join");
    join.payload = b"\x02body".to_vec();
    // 顺序即编号：先 other 再 src，前缀里也按这个顺序。
    join.inputs = vec![TaskId::from("other"), TaskId::from("src")];
    dag.add_node(join).unwrap();
    dag.add_edge(TaskId::from("src"), TaskId::from("join"))
        .unwrap();
    dag.add_edge(TaskId::from("other"), TaskId::from("join"))
        .unwrap();

    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("src")).unwrap();
    let (after_src, _) = orch
        .on_task_completed(&wf, &TaskId::from("src"), b"R-".to_vec(), None)
        .await
        .unwrap();
    assert!(
        after_src.is_empty(),
        "还有 other 未完成，join 不应就绪: {:?}",
        after_src.iter().map(|t| t.id.as_str()).collect::<Vec<_>>()
    );
    // 两个前驱都完成后 join 才就绪。
    orch.mark_task_running(&wf, &TaskId::from("other")).unwrap();
    let (ready, _terminal) = orch
        .on_task_completed(&wf, &TaskId::from("other"), b"OTHER".to_vec(), None)
        .await
        .unwrap();
    let join_task = ready
        .iter()
        .find(|t| t.id.as_str() == "join")
        .expect("join should be ready once both predecessors completed");

    let body = crate::common::payload::verify(TEST_SIGNING_KEY, join_task.payload.clone())
        .expect("dispatch payload must be signed");
    assert_eq!(body[0], crate::common::payload::INPUTS_FRAME_VERSION);
    assert_eq!(&body[1..5], &2u32.to_le_bytes(), "inputs count");
    let first_len = u32::from_le_bytes(body[5..9].try_into().unwrap()) as usize;
    assert_eq!(
        &body[9..9 + first_len],
        b"OTHER",
        "第一个输入是 other 的结果"
    );
    let second_len_off = 9 + first_len;
    let second_len =
        u32::from_le_bytes(body[second_len_off..second_len_off + 4].try_into().unwrap()) as usize;
    assert_eq!(
        &body[second_len_off + 4..second_len_off + 4 + second_len],
        b"R-",
        "第二个输入是 src 的结果"
    );
    assert_eq!(&body[second_len_off + 4 + second_len..], b"\x02body");
}

/// 上游结果超过派发帧上限时，工作流以 `Failed` 收尾而不是停在 `Running`。
///
/// 载荷构造失败发生在「前驱已完成、后继已就绪」的交界处：错误若只是冒给
/// 调用方，合流节点永远等不到派发，工作流既不终态也没有指向原因的错误。
#[tokio::test]
async fn oversized_upstream_result_fails_workflow_instead_of_stalling() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-oversized-input");

    let mut dag = Dag::new();
    dag.add_node(make_node("src", "src")).unwrap();
    let mut join = make_node("join", "join");
    join.inputs = vec![TaskId::from("src")];
    dag.add_node(join).unwrap();
    dag.add_edge(TaskId::from("src"), TaskId::from("join"))
        .unwrap();

    orch.submit_dag(wf.clone(), dag, None, None).await.unwrap();
    orch.mark_task_running(&wf, &TaskId::from("src")).unwrap();
    let big = vec![0u8; crate::common::MAX_DECODE_SIZE];
    let (_ready, terminal) = orch
        .on_task_completed(&wf, &TaskId::from("src"), big, None)
        .await
        .expect("dispatch failure must be absorbed into the workflow state");

    assert!(terminal, "working must terminate instead of stalling");
    let state = orch.get_state(&wf).unwrap();
    assert_eq!(state.state, Phase::Failed);
    let error = state.error.unwrap_or_default();
    assert!(error.contains("decode limit"), "{error}");
    assert!(error.contains("Ref"), "错误要给出替代路径: {error}");
}

/// 数据依赖必须同时是边：只有 `inputs` 没有边的图，提交期就要拒绝。
///
/// 放过它会怎样：节点在前驱尚未执行时就被判就绪，派发期才发现上游结果
/// 缺失，整图在运行中途失败——错误信息还只有一句「result is unavailable」。
#[tokio::test]
async fn submit_dag_rejects_data_dependency_without_edge() {
    let event_log = Arc::new(MemoryEventLog::default());
    let orch = Orchestrator::new()
        .with_signing_key(TEST_SIGNING_KEY.to_vec())
        .with_event_log(event_log);
    let wf = WorkflowId::from("wf-submit-dag-bad-inputs");

    let mut dag = Dag::new();
    dag.add_node(make_node("a", "a")).unwrap();
    let mut consumer = make_node("b", "b");
    consumer.inputs = vec![TaskId::from("a".to_string())];
    dag.add_node(consumer).unwrap();

    let err = orch
        .submit_dag(wf.clone(), dag, None, None)
        .await
        .expect_err("inputs without an edge must be rejected at submit time");
    let message = err.to_string();
    assert!(
        message.contains("no edge"),
        "error must explain the missing edge: {message}"
    );
    // 拒绝必须发生在落盘之前：工作流不得处于已提交状态。
    assert!(
        orch.get_workflow_state_bytes(&wf).await.is_none(),
        "rejected submission must not create workflow state"
    );
}

/// 未知任务作为数据依赖同样在提交期拒绝（而不是派发期整图失败）。
#[tokio::test]
async fn submit_dag_rejects_unknown_data_dependency() {
    let orch = Orchestrator::new().with_signing_key(TEST_SIGNING_KEY.to_vec());
    let wf = WorkflowId::from("wf-submit-dag-unknown-input");

    let mut dag = Dag::new();
    let mut consumer = make_node("b", "b");
    consumer.inputs = vec![TaskId::from("missing".to_string())];
    dag.add_node(consumer).unwrap();

    let err = orch
        .submit_dag(wf, dag, None, None)
        .await
        .expect_err("unknown input must be rejected");
    assert!(
        err.to_string().contains("unknown task"),
        "error must name the unknown input: {err}"
    );
}

/// 水位只前进：并发追加时旧事件后记录不得覆盖更大的 EventId。
#[test]
fn record_event_seq_never_moves_backwards() {
    use crate::common::HlcTimestamp;
    use crate::runtime::state::log::EventId;

    let orch = Orchestrator::new();
    let wf = WorkflowId::from("wf-watermark-monotonic");
    let newer = EventId {
        timestamp: HlcTimestamp::from_parts(200, 0),
        sequence: 1,
    };
    let older = EventId {
        timestamp: HlcTimestamp::from_parts(100, 0),
        sequence: 9,
    };

    orch.state.record_event_seq(&wf, newer);
    orch.state.record_event_seq(&wf, older);
    assert_eq!(orch.state.event_seq(&wf), Some(newer));
}

/// 非终态淘汰合成 Cancelled 终态摘要：删除运行中工作流后 `state_summary`
/// 不得永远返回幽灵 Running（SSE 等待终态的轮询会永不收敛）；同时摘要必须
/// 存在——迟到结果守卫按 `has_evicted_summary` 把结果按终局吞掉，删掉摘要
/// 会让结果进入无终结的重投循环。
#[tokio::test]
async fn evicting_running_workflow_synthesizes_cancelled_summary() {
    use crate::runtime::state::log::MemoryEventLog;

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let log = Arc::new(MemoryEventLog::default());
    let mut config = ActantConfig {
        payload_signing_key: TEST_SIGNING_KEY.to_vec(),
        ..ActantConfig::default()
    };
    config.workflow.completed_retention_count = 0;
    let orch = Orchestrator::new()
        .with_config(config)
        .with_store(store.clone())
        .with_event_log(log.clone());
    let wf = WorkflowId::from("wf-ghost-summary");
    let mut dag = Dag::new();
    dag.add_node(make_node("only", "only")).unwrap();
    orch.submit(wf.clone(), dag).await.unwrap();

    // 提交后未推进任何任务：slot 处于非终态。
    assert!(!orch.state_summary(&wf).unwrap().state.is_empty());
    orch.evict_workflow(&wf).await;

    let summary = orch
        .state_summary(&wf)
        .expect("淘汰后摘要必须保留（迟到结果守卫依赖）");
    assert_eq!(
        summary.state,
        crate::runtime::workflow::dag::phase_str::CANCELLED,
        "非终态淘汰必须合成终态摘要，不得留存 Running"
    );
    assert!(
        summary
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("deleted before completion"),
        "合成摘要应注明删除原因: {:?}",
        summary.error
    );
    assert!(orch.has_evicted_summary(&wf));
}
