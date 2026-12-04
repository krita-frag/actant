//! 第三方扩展的契约验收示例（纯 Rust，不依赖 Python）。
//!
//! 目标：证明 **发布形态**下 `actant-core` 的扩展承诺可用——即
//! `feature = "test-support"` 暴露的契约测试，第三方实现自己的 `Scheduler` /
//! `Transport` / `TaskDispatcher` / `BlobStream` 后能直接把文档里的语义跑成
//! 断言，而不是只能靠人读文档。
//!
//! 示例实现一个最小 FIFO 调度器与一个行为可编程的 puppet dispatcher（第三方
//! 视角），用框架自带的 `assert_*_contract` 逐条验收；`Transport` 复用
//! `test_support` 的 `MockTransport` 展示"契约对内置替身同样成立"，直连应答
//! 腿与 blob 流契约用两个 `MemoryFabric` 端点演示。
//!
//! 运行：`cargo run -p actant-core --features test-support --example seam_contract`
//!
//! 这个示例同时是发布门禁：它的源文件在 `src/test_support.rs`，随发布包分发；
//! 一旦有人把该模块挪回 `tests/`，本示例在发布包形态下将无法编译。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};

use std::time::{Duration, Instant};

use actant_core::common::{ActantError, Result, TaskDefinition, TaskOutcome, WorkflowId};
use actant_core::runtime::dispatcher::{CancelFlag, TaskDispatcher};
use actant_core::runtime::network::Transport;
use actant_core::runtime::state::log::MemoryEventLog;
use actant_core::runtime::workflow::{EnqueueFailure, Scheduler};
use actant_core::test_support::{
    assert_blob_fetch_contract, assert_direct_request_leg, assert_dispatcher_contract,
    assert_event_log_contract, assert_scheduler_contract, assert_transport_contract,
    DispatcherProbes, MemoryFabricHub, MockTransport,
};
use parking_lot::Mutex;

/// 最小 FIFO 调度器：只满足 `Scheduler` 的公共语义契约。
///
/// 刻意不做优先级、不做去重——契约测试只覆盖"计数自洽、出队、按工作流撤销、
/// close 幂等与 drain"，实现方各自的特有语义需要自己的测试。
struct VecScheduler {
    queue: Mutex<VecDeque<TaskDefinition>>,
    closed: AtomicBool,
}

impl VecScheduler {
    fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            closed: AtomicBool::new(false),
        }
    }
}

#[async_trait::async_trait]
impl Scheduler for VecScheduler {
    async fn enqueue_batch(
        &self,
        tasks: Vec<TaskDefinition>,
    ) -> std::result::Result<(), EnqueueFailure> {
        if self.closed.load(Ordering::Acquire) {
            return Err(EnqueueFailure::new(
                ActantError::InvalidState("scheduler is closed".into()),
                tasks,
            ));
        }
        self.queue.lock().extend(tasks);
        Ok(())
    }

    async fn dequeue_batch(&self, limit: usize) -> Result<Vec<TaskDefinition>> {
        let mut queue = self.queue.lock();
        let take = limit.min(queue.len());
        Ok(queue.drain(..take).collect())
    }

    async fn remove_workflow_tasks(&self, workflow_id: &WorkflowId) -> usize {
        // 只摘编排归属该工作流的任务：纯队列操作，不发事件、不重排、不重试。
        let mut queue = self.queue.lock();
        let before = queue.len();
        queue.retain(|task| task.workflow_id.as_ref() != Some(workflow_id));
        before - queue.len()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

/// 行为可编程的最小 dispatcher：按任务名切换行为，满足契约所需的探针语义。
///
/// 第三方适配器（K8s / Slurm / 任意语言 runner）的真实实现复杂得多，但契约
/// 验收的接口面与此一致：实现方提供两个行为探针，`assert_dispatcher_contract`
/// 逐条跑语义结局 / 硬超时 / 取消 / 关闭四类承诺。
struct PuppetDispatcher {
    closed: AtomicBool,
}

#[async_trait::async_trait]
impl TaskDispatcher for PuppetDispatcher {
    async fn dispatch(
        &self,
        task: &TaskDefinition,
        cancel_flag: CancelFlag,
        timeout: Duration,
    ) -> Result<TaskOutcome> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ActantError::InvalidState("dispatcher shut down".into()));
        }
        match task.name.as_str() {
            "instant" => Ok(TaskOutcome::Completed(b"probe-done".to_vec())),
            "long" => {
                // 每 10ms 检查一次取消与硬超时：取消 → 协作终止（Cancelled）；
                // 超时 → 基础设施故障（Err），即契约要求的硬超时强杀。
                let deadline = Instant::now() + timeout;
                loop {
                    if cancel_flag.is_cancelled() {
                        return Ok(TaskOutcome::Cancelled);
                    }
                    if Instant::now() >= deadline {
                        return Err(ActantError::Timeout(format!(
                            "task {} exceeded its hard timeout of {timeout:?}",
                            task.id.as_str()
                        )));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            other => Err(ActantError::InvalidState(format!(
                "puppet dispatcher: unexpected probe task '{other}'"
            ))),
        }
    }

    fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let scheduler = VecScheduler::new();
    assert_scheduler_contract(&scheduler).await;

    let transport = MockTransport::new("seam-contract-node");
    assert_transport_contract(&transport, "seam:contract").await;

    // EventLog：契约覆盖追加/游标/批量原子可见/话题隔离。内存实现由框架提供，
    // 第三方自有后端（Kafka / PG）跑同一组断言。
    let event_log = MemoryEventLog::default();
    assert_event_log_contract(&event_log, "seam:contract-topic");

    // TaskDispatcher：探针任务由实现方提供（payload 解释权在实现方），
    // 契约只跑行为承诺——语义结局、硬超时强杀、取消宽限、关闭后拒绝。
    // 注意契约最后会 shutdown，dispatcher 运行后不可再用。
    let dispatcher = PuppetDispatcher {
        closed: AtomicBool::new(false),
    };
    let probes = DispatcherProbes {
        instant: actant_core::test_support::contract_task("instant", 0),
        long: actant_core::test_support::contract_task("long", 0),
    };
    assert_dispatcher_contract(&dispatcher, &probes, Duration::from_millis(200)).await;

    // 直连应答腿与 blob 流契约需要两个端点：MemoryFabric 是框架自带的最小
    // 可工作实现，第三方 fabric 以同一接口面验收。
    let hub = std::sync::Arc::new(MemoryFabricHub::new());
    let peer_a = hub.connect("contract-peer-a");
    let peer_b = hub.connect("contract-peer-b");
    assert_direct_request_leg(peer_a.as_ref(), peer_b.as_ref(), "contract-peer-b").await;

    let payload = vec![0x5Au8; 300 * 1024];
    let hash = peer_b
        .blob_store(payload.clone())
        .await
        .expect("contract blob store");
    let stream = peer_b
        .blob_fetch(&peer_b.node_id().clone(), hash)
        .await
        .expect("contract blob fetch");
    assert_blob_fetch_contract(stream, &payload).await;

    println!(
        "seam contract: scheduler + transport + event log + dispatcher + direct leg + blob stream OK"
    );
}
