//! 调度队列基准测试。
//!
//! 测量 [`TaskQueue`] 的热点路径（生产唯一的队列实现）：
//! - `enqueue` / `enqueue_batch` — 优先级与 FIFO
//! - `try_dequeue` / `dequeue_batch` — 单条与批量出队
//! - 多生产者并发 enqueue — 揭示队列锁争用开销
//!
//! 运行：`cargo bench --bench scheduler`

use std::sync::Arc;

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use tokio::runtime::Runtime;

use actant_core::common::{RetryPolicy, TaskDefinition, TaskId, WorkflowId};
use actant_core::runtime::workflow::{Scheduler, TaskQueue};

fn make_task(idx: usize, priority: i32) -> TaskDefinition {
    TaskDefinition {
        id: TaskId::new(format!("task-{idx}")),
        name: format!("task-{idx}"),
        payload: vec![0u8; 64],
        workflow_id: Some(WorkflowId::new("wf-bench".into())),
        target_node: None,
        origin_node: None,
        retry_policy: Some(RetryPolicy::default()),
        priority,
        timeout_ms: Some(30_000),
        attempt: 0,
        enqueued_at_ms: 0,
        target_endpoint_addr: None,
        origin_endpoint_addr: None,
        tags: Vec::new(),
        quota: None,
        pinned_target: false,
        lease_deadline_ms: 0,
    }
}

fn priority_queue() -> Arc<TaskQueue> {
    Arc::new(TaskQueue::priority_with_notify(Arc::new(
        tokio::sync::Notify::new(),
    )))
}

fn fifo_queue() -> Arc<TaskQueue> {
    Arc::new(TaskQueue::fifo_with_notify(Arc::new(
        tokio::sync::Notify::new(),
    )))
}

fn bench_enqueue_priority(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("scheduler/priority/enqueue");
    for &n in &[1_000usize, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter(|| {
                let sched = priority_queue();
                rt.block_on(async {
                    for i in 0..n {
                        let _ = sched.enqueue(make_task(i, (i % 10) as i32 - 5)).await;
                    }
                    black_box(&sched);
                });
            });
        });
    }
    group.finish();
}

fn bench_dequeue_priority(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("scheduler/priority/dequeue");
    for &n in &[1_000usize, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter_batched(
                || {
                    let sched = priority_queue();
                    rt.block_on(async {
                        for i in 0..n {
                            let _ = sched.enqueue(make_task(i, (i % 10) as i32 - 5)).await;
                        }
                    });
                    sched
                },
                |sched| {
                    rt.block_on(async {
                        let mut count = 0;
                        while sched
                            .try_dequeue()
                            .await
                            .expect("try_dequeue must succeed")
                            .is_some()
                        {
                            count += 1;
                        }
                        black_box(count);
                    });
                },
                criterion::BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

fn bench_enqueue_batch_priority(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("scheduler/priority/enqueue_batch");
    for &n in &[1_000usize, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter_batched(
                || {
                    (0..n)
                        .map(|i| make_task(i, (i % 10) as i32 - 5))
                        .collect::<Vec<_>>()
                },
                |tasks| {
                    let sched = priority_queue();
                    rt.block_on(async {
                        let _ = sched.enqueue_batch(tasks).await;
                        black_box(&sched);
                    });
                },
                criterion::BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

fn bench_enqueue_fifo(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("scheduler/fifo/enqueue");
    for &n in &[1_000usize, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter(|| {
                let sched = fifo_queue();
                rt.block_on(async {
                    for i in 0..n {
                        let _ = sched.enqueue(make_task(i, 0)).await;
                    }
                    black_box(&sched);
                });
            });
        });
    }
    group.finish();
}

fn bench_dequeue_batch_priority(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("scheduler/priority/dequeue_batch_256");
    for &n in &[1_000usize, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter_batched(
                || {
                    let sched = priority_queue();
                    rt.block_on(async {
                        for i in 0..n {
                            let _ = sched.enqueue(make_task(i, (i % 10) as i32 - 5)).await;
                        }
                    });
                    sched
                },
                |sched| {
                    rt.block_on(async {
                        let mut total = 0;
                        loop {
                            let batch = sched
                                .dequeue_batch(256)
                                .await
                                .expect("dequeue_batch must succeed");
                            if batch.is_empty() {
                                break;
                            }
                            total += batch.len();
                        }
                        black_box(total);
                    });
                },
                criterion::BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

/// 多生产者并发 enqueue：`TaskQueue` 的队列锁争用开销。
fn bench_enqueue_multi_producer(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("scheduler/priority/multi_producer");
    for &producers in &[2usize, 4, 8] {
        let total = 10_000;
        group.bench_with_input(
            BenchmarkId::new("10k_total", producers),
            &(producers, total),
            |b, &(producers, total)| {
                b.iter(|| {
                    let sched = priority_queue();
                    rt.block_on(async {
                        let per_producer = total / producers;
                        let mut handles = Vec::new();
                        for p in 0..producers {
                            let sched = sched.clone();
                            handles.push(tokio::spawn(async move {
                                let base = p * per_producer;
                                for i in base..base + per_producer {
                                    let _ = sched.enqueue(make_task(i, (i % 10) as i32 - 5)).await;
                                }
                            }));
                        }
                        for h in handles {
                            let _ = h.await;
                        }
                        black_box(&sched);
                    });
                });
            },
        );
    }
    group.finish();
}

criterion_group!(
    scheduler_benches,
    bench_enqueue_priority,
    bench_dequeue_priority,
    bench_enqueue_batch_priority,
    bench_enqueue_fifo,
    bench_dequeue_batch_priority,
    bench_enqueue_multi_producer,
);
criterion_main!(scheduler_benches);
