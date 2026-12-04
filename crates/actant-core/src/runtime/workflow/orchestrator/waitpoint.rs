//! Orchestrator 的 `waitpoint` 职责子模块（持久化等待点原语）。
//!
//! 等待点是 orchestrator 状态机的挂起原语：持久化
//! `(workflow_id, wait_key, 条件)` 三元组，条件满足（信号递交 / 定时到期）
//! 时追加唤醒事件进入同一工作流历史。事实源是事件历史；随快照落盘的
//! 等待点条目是重放加速缓存（见 [`super::persistence`]）。
//!
//! 等待点 API 天然幂等以支撑重放语义：同 key 重复注册为 no-op，
//! 重复 signal 直接返回已收到的 payload（重放体"已收到 → 直接返回"）。

use crate::common::{ActantError, Result, WorkflowId};
use crate::runtime::workflow::{Terminal, WaitCondition, WaitPoint, WaitPointState};

use super::{types::*, Orchestrator};

impl Orchestrator {
    /// 注册等待点（幂等：同 `wait_key` 已注册则直接返回 `Ok(())`）。
    ///
    /// 注册即追加 [`JournalEvent::WaitPointRegistered`] 事件进入
    /// 工作流历史，并标记工作流脏（等待点随下一次 flush 并入快照）。
    pub fn register_wait_point(
        &self,
        workflow_id: &WorkflowId,
        wait_key: &str,
        condition: WaitCondition,
    ) -> Result<()> {
        if wait_key.is_empty() {
            return Err(ActantError::Config("wait_key must not be empty".into()));
        }
        let slot = self.ready_slot(workflow_id, "register wait point")?;
        let terminal = slot.execution.is_terminal();
        drop(slot);
        // 幂等命中优先于终态拒绝：重放已完成工作流时既存等待点必须原样返回。
        if self
            .state
            .waitpoints
            .get(workflow_id)
            .is_some_and(|table| table.contains_key(wait_key))
        {
            return Ok(());
        }
        // 终态工作流上的**新**等待点没有任何未来唤醒者：注册成功后 park 会
        // 永远等不到 signal/release（release 只在进入终态那一刻执行一次）。
        // 必须在产生缓冲消费/历史写入等副作用前拒绝。
        if terminal {
            return Err(ActantError::InvalidState(format!(
                "workflow {} is already terminal, cannot register wait point {}",
                workflow_id.as_str(),
                wait_key
            )));
        }
        // 缓冲命中：注册前已抵达的信号（与等待点同批恢复）。
        // 只有 `Signal` 条件的等待点消费缓冲——`Suspend` 是操作员指令、`Timer`
        // 是时钟事件，都不该被一个业务信号顶替。
        let buffered = matches!(condition, WaitCondition::Signal { .. })
            .then(|| {
                self.state
                    .pending_signals
                    .get(workflow_id)
                    .and_then(|buf| buf.remove(wait_key).map(|(_, payload)| payload))
            })
            .flatten();

        // 先落内存、后写历史。flush 在序列化快照**之前**读取事件水位，若事件
        // 先入历史而等待点尚未插入，就会产出「水位已吸收该事件、快照不含该
        // 等待点」的组合：崩溃恢复只重放水位之后的事件，该等待点永久丢失，
        // 阻塞其上的 flow 体永久 park（timer 扫描与 deadline 都看不到它）。
        {
            let table = self
                .state
                .waitpoints
                .entry(workflow_id.clone())
                .or_default();
            if table.contains_key(wait_key) {
                // 幂等：同 wait_key 已注册 → 不重复追加事件、不改写条件。
                // 本方消费到的缓冲 payload 必须回填：信号可能在「已注册等待点
                // 尚未消费（仍 Waiting）」与「本方 remove 缓冲」之间抵达——
                // 已注册等待点从未收到该信号，丢弃会让 park 在其上的 flow 体
                // 永久阻塞。回填后 signal 原语从缓冲返回同一 payload（历史里
                // 的 `SignalReceived` 条目不变，重放一致）；若等待点已
                // Signaled，回填的 payload 与其一致，无副作用。缓冲条目
                // 随工作流删除一并回收，生命周期有界。
                if let Some(payload) = buffered {
                    if let Some(buf) = self.state.pending_signals.get(workflow_id) {
                        buf.insert(wait_key.to_string(), payload);
                    }
                }
                return Ok(());
            }
            table.insert(
                wait_key.to_string(),
                WaitPoint {
                    condition: condition.clone(),
                    // 缓冲命中 → 直接生成为已唤醒态：历史里那条 `SignalReceived`
                    // 早于本条 `WaitPointRegistered` 存在，重放会按同样
                    // 顺序收敛到同一结果（"查历史——已收到 → 直接返回 payload"）。
                    state: match buffered {
                        Some(payload) => WaitPointState::Signaled { payload },
                        None => WaitPointState::Waiting,
                    },
                },
            );
        }
        // 插入 Waiting 后复查信号缓冲（与 waiter 侧"先注册后检查"同构）：
        // direct-handle 交错序下，信号可能在「缓冲已消费、等待点未插入」的
        // 窗口内抵达并被缓冲（其 `SignalReceived` 历史条目已由 `buffer_signal`
        // 写入）。不复查会让该信号滞留缓冲，flow 体在等待点上永久 park。
        // 命中则转 Signaled；历史无需追加事件——缓冲时已写入 `SignalReceived`。
        // 若此刻已被并发信号唤醒，首次递交胜出，本次缓冲信号不覆盖已有 payload。
        if matches!(condition, WaitCondition::Signal { .. }) {
            let raced = self
                .state
                .pending_signals
                .get(workflow_id)
                .and_then(|buf| buf.remove(wait_key).map(|(_, payload)| payload));
            if let Some(payload) = raced {
                if let Some(table) = self.state.waitpoints.get(workflow_id) {
                    if let Some(mut wp) = table.get_mut(wait_key) {
                        if wp.state == WaitPointState::Waiting {
                            wp.state = WaitPointState::Signaled { payload };
                        }
                    }
                }
            }
        }
        // 事件在守卫之外追加：append 是同步 LMDB 写，不应持分片写锁执行。
        self.log_event(JournalEvent::WaitPointRegistered {
            workflow_id: workflow_id.clone(),
            wait_key: wait_key.to_string(),
            condition,
        });
        self.state.mark_dirty(workflow_id);
        Ok(())
    }

    /// 递交信号，唤醒条件为 `Signal` 的等待点。
    ///
    /// - 无该 `wait_key` 的等待点 → `Ok(None)`；
    /// - 已被唤醒 → `Ok(Some(payload))`（重放体幂等：历史中已收到 → 直接返回）；
    /// - 等待中 → 追加 [`JournalEvent::SignalReceived`] 事件、标记
    ///   Signaled、唤醒 oneshot 等待者，返回 `Ok(Some(payload))`。
    ///
    /// `payload` 是递交方携带的任意字节（业务数据由第 2 层解释）；它随
    /// `SignalReceived` 进入工作流历史，重放与跨重启恢复返回**同一份**字节。
    ///
    /// 契约：**信号缓冲**。返回值含义：
    ///
    /// - `Ok(Some(payload))`：有等待点被本次递交唤醒（或历史中已收到）；
    /// - `Ok(None)`：此刻**没有等待点可被唤醒**，信号已入缓冲，将来
    ///   [`Self::register_wait_point`] 注册同 `wait_key` 时会立即命中；
    /// - `Err(NotFound)`：工作流不存在——递交错误，信号无处可去
    ///   （不静默返回 `None`）。已终态的工作流**不拒绝**递交，缓冲随工作流移除清除。
    /// - `Err(Serialization)`：`payload` 超过 [`crate::common::MAX_DECODE_SIZE`]
    ///   （4 MiB）内联上限。信号在内存缓冲与历史中各有副本，更大载荷应改传
    ///   Ref/值句柄，而不是整体内联。
    ///
    /// 缓冲是**闩锁**：同一 `wait_key` 已有缓冲或已唤醒时重复递交不追加事件、
    /// **不覆盖已有 payload**（首次递交胜出），这让"按返回值重试"变安全。
    ///
    /// **持久性边界**：缓冲写 event_log（独立 `SignalReceived` 历史条目）+ 内存表，
    /// 缓冲与等待点同批落盘（`orch:sigbuf:` 与 `orch:wait:`），故**跨重启存活**；
    /// 重放路径同样会缓冲"先到的信号"（`apply_replayed_event` 的 `SignalReceived`
    /// 分支），两条路互为纵深防御。唯一会丢的窗口是"缓冲写入后、尚未落盘就崩溃"。
    pub fn signal_wait_point(
        &self,
        workflow_id: &WorkflowId,
        wait_key: &str,
        payload: Vec<u8>,
    ) -> Result<Option<Vec<u8>>> {
        // 递交错误的显式路径：让"递错 id"与"递给已结束的工作流"
        // 不再与"缓冲成功"同形于 `None`。
        if wait_key.is_empty() {
            return Err(ActantError::Config("wait_key must not be empty".into()));
        }
        // 信号载荷会同时进入内存缓冲与三处 `SignalReceived` 历史副本，且核心
        // 没有其它上限。与 actor 报文一致地卡在 `MAX_DECODE_SIZE`，避免一条
        // 超大信号在执行路径上放大成数倍峰值内存；大载荷应改传 Ref/值句柄。
        if payload.len() > crate::common::MAX_DECODE_SIZE {
            return Err(ActantError::Serialization(format!(
                "signal payload for wait key {wait_key:?} is {} bytes, exceeding the \
                 {} byte inline limit; pass a Ref/value handle instead",
                payload.len(),
                crate::common::MAX_DECODE_SIZE
            )));
        }
        if !self.state.slots.contains_key(workflow_id) {
            return Err(ActantError::NotFound(format!(
                "workflow {} not found",
                workflow_id.as_str()
            )));
        }
        // 终态**不拒绝**。递交方重试时，前一次递交可能已被缓冲命中、flow 已
        // 跑完并让工作流进入终态；此处若拒绝，重试会撞上"已终态"而报错——
        // 明明送到了却报错，破坏本项的"重试安全"。缓冲边界由"随工作流移除
        // 而清除"承担，不靠拒绝递交。

        // 已缓冲：闩锁，不重复入历史、不覆盖首次 payload。
        if let Some(buf) = self.state.pending_signals.get(workflow_id) {
            if buf.contains_key(wait_key) {
                return Ok(None);
            }
        }

        // **不要**写成"先判存在、再 get().expect()"：两次取表之间有窗口，
        // 并发的 `evict_workflow` / `remove_workflow` 会让第二次拿到 `None`
        // 然后 panic。这里**一次取表到底**（先取后验，避免 TOCTOU）。
        // 守卫内只做状态翻转：`log_event` 是同步 journal 写，持分片守卫执行
        // 会让同分片的其它工作流无法推进（与 `complete_task` 同口径），事件、
        // 标脏与等待者唤醒统一收集到守卫释放后执行。
        let mut newly_signaled = false;
        let delivered: Option<Vec<u8>> = {
            match self.state.waitpoints.get(workflow_id) {
                None => None,
                Some(table) => match table.get_mut(wait_key) {
                    Some(mut wp) => match &wp.state {
                        // 重放体幂等：历史中已收到 → 直接返回 payload（首次递交胜出）。
                        WaitPointState::Signaled { payload } => Some(payload.clone()),
                        WaitPointState::Waiting => {
                            wp.state = WaitPointState::Signaled {
                                payload: payload.clone(),
                            };
                            newly_signaled = true;
                            Some(payload.clone())
                        }
                    },
                    // 等待点不存在 → 信号入缓冲（守卫在块尾释放后才走缓冲路径）。
                    None => None,
                },
            }
        };
        let Some(payload) = delivered else {
            // 等待点不存在（含整表不存在）：缓冲，守卫已释放，`buffer_signal`
            // 的 journal 写不会持有等待点分片守卫。
            return self.buffer_signal(workflow_id, wait_key, payload);
        };
        if !newly_signaled {
            // 已 Signaled：返回已收到的 payload，不重复入历史。
            return Ok(Some(payload));
        }
        // 状态已翻转为 Signaled：发布事件并唤醒等待者。
        // 终态守卫复查（evict 复活窗口）：`evict_workflow` 之后若再
        // 写事件，`record_event_seq` 会把已清理的事件水位插回并永久
        // 残留——发布前确认工作流仍存在，已淘汰则跳过事件与唤醒
        // （守卫内的状态翻转随淘汰一并移除，无残留）。
        if !self.state.contains_workflow(workflow_id) {
            return Ok(Some(payload));
        }
        self.log_event(JournalEvent::SignalReceived {
            workflow_id: workflow_id.clone(),
            wait_key: wait_key.to_string(),
            payload: payload.clone(),
        });
        self.state.mark_dirty(workflow_id);
        self.state
            .fire_wait_waiter(workflow_id, wait_key, payload.clone());
        Ok(Some(payload))
    }

    /// 缓冲一个"等待点尚未注册"的信号（与等待点同批恢复）。
    ///
    /// 追加**独立** `SignalReceived` 历史条目（`SignalReceived` 因此可作为早于
    /// 任何等待点的历史事件存在，满足"查历史"的前置要求），并写入内存
    /// 缓冲表供 `register_wait_point` 命中。
    ///
    /// 调用方保证：工作流存在，且同 `wait_key` 尚无缓冲。终态工作流不拒绝
    /// 信号递交（见 `signal_wait_point`），因此这里不假设非终态。
    fn buffer_signal(
        &self,
        workflow_id: &WorkflowId,
        wait_key: &str,
        payload: Vec<u8>,
    ) -> Result<Option<Vec<u8>>> {
        // evict 复活窗口：进入本函数前工作流可能已被并发淘汰。此时写缓冲会
        // 重建已被清理的 `pending_signals` 条目，写事件还会让 `record_event_seq`
        // 把已清理的水位插回并永久残留（与 `poll_expired_timers` 同口径）。
        if !self.state.contains_workflow(workflow_id) {
            return Ok(None);
        }
        // 与 `register_wait_point` 同一写序：先落缓冲、后写历史。否则水位可能
        // 先吸收 `SignalReceived`，而快照里还没有这条缓冲信号。
        self.state
            .pending_signals
            .entry(workflow_id.clone())
            .or_default()
            .insert(wait_key.to_string(), payload.clone());
        self.log_event(JournalEvent::SignalReceived {
            workflow_id: workflow_id.clone(),
            wait_key: wait_key.to_string(),
            payload: payload.clone(),
        });
        // 镜像 register_wait_point 的复查：入口处「查表判 None」与「落缓冲」
        // 两步之间，并发的 register 可能把等待点插入为 Waiting——不复查会让
        // 信号永久滞留缓冲（register 的幂等早退发生在缓冲消费之前，重注册
        // 救不回来），park 其上的 flow 体等到 deadline/cancel 才被释放。
        // 命中则翻 Signaled、清缓冲条目并唤醒等待者；历史无需追加事件
        // （SignalReceived 已在上方写入），重放按「等待点已存在 + 已收到」
        // 收敛到同一结果。锁序与 register 的复查一致（waitpoints → 缓冲）。
        // 锁序与 register 的复查一致（waitpoints 外层、缓冲内层）。
        let mut raced_payload: Option<Vec<u8>> = None;
        if let Some(table) = self.state.waitpoints.get(workflow_id) {
            if let Some(mut wp) = table.get_mut(wait_key) {
                if wp.state == WaitPointState::Waiting {
                    wp.state = WaitPointState::Signaled {
                        payload: payload.clone(),
                    };
                    raced_payload = Some(payload.clone());
                    if let Some(buf) = self.state.pending_signals.get(workflow_id) {
                        buf.remove(wait_key);
                    }
                }
            }
        }
        if let Some(signaled_payload) = raced_payload {
            self.state
                .fire_wait_waiter(workflow_id, wait_key, signaled_payload.clone());
            tracing::debug!(
                workflow = %workflow_id.as_str(),
                wait_key = %wait_key,
                "buffered signal raced with concurrent register; delivered"
            );
            return Ok(Some(signaled_payload));
        }
        tracing::debug!(
            workflow = %workflow_id.as_str(),
            wait_key = %wait_key,
            "signal buffered: no wait point registered yet"
        );
        Ok(None)
    }

    /// 扫描并触发所有到期的 `Timer` 等待点（复用超时 watcher 的轮询模式；
    /// 生产环境由定时任务周期调用）。
    ///
    /// 到期的等待点追加 [`JournalEvent::TimerFired`] 事件并标记
    /// Signaled。返回本轮触发的 `(workflow_id, wait_key)` 列表；重复调用
    /// 幂等（已 Signaled 的等待点不会再次触发）。
    pub async fn poll_expired_timers(&self) -> Result<Vec<(WorkflowId, String)>> {
        let now_ms = crate::common::epoch_millis();
        // 先只读收集到期等待点，再逐个翻转并发布：分片守卫（含外层 iter 的
        // 读守卫）不得跨越 `log_event`——journal 同步写持分片守卫会让同分片
        // 的其它工作流无法推进（与 `complete_task` 同口径）。
        let due: Vec<(WorkflowId, String)> = self
            .state
            .waitpoints
            .iter()
            .flat_map(|entry| {
                let workflow_id = entry.key().clone();
                entry
                    .value()
                    .iter()
                    .filter_map(move |wp| match (&wp.state, &wp.condition) {
                        (WaitPointState::Waiting, WaitCondition::Timer { deadline_ms }) => (now_ms
                            >= *deadline_ms)
                            .then(|| (workflow_id.clone(), wp.key().clone())),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .collect();

        let mut fired = Vec::new();
        for (workflow_id, wait_key) in due {
            {
                let Some(table) = self.state.waitpoints.get(&workflow_id) else {
                    continue;
                };
                let Some(mut wp) = table.get_mut(&wait_key) else {
                    continue;
                };
                // 双重检查：收集与改写之间等待点可能已被唤醒。
                if wp.state != WaitPointState::Waiting {
                    continue;
                }
                wp.state = WaitPointState::Signaled {
                    payload: Vec::new(),
                };
            }
            // evict 复活窗口：淘汰后写事件会让 `record_event_seq` 把已清理的
            // 事件水位插回并永久残留——已淘汰的工作流跳过事件与唤醒。
            if !self.state.contains_workflow(&workflow_id) {
                continue;
            }
            self.log_event(JournalEvent::TimerFired {
                workflow_id: workflow_id.clone(),
                wait_key: wait_key.clone(),
            });
            self.state.mark_dirty(&workflow_id);
            self.state
                .fire_wait_waiter(&workflow_id, &wait_key, Vec::new());
            fired.push((workflow_id, wait_key));
        }
        Ok(fired)
    }

    /// 恢复挂起：唤醒该工作流所有 `Waiting` 的 [`WaitCondition::Suspend`] 等待点。
    ///
    /// 返回本次唤醒的等待点数量；`0` 表示该工作流当前没有处于挂起中的挂起点
    /// （幂等——重复调用第二次返回 0，不重复追加事件）。
    ///
    /// **只匹配 `Suspend` 条件**，不触碰 `Signal` / `Timer`：`resume` 是操作员的
    /// 恢复指令，不得冒名顶替一个业务信号。
    /// 唤醒事件复用 [`JournalEvent::SignalReceived`]——其载荷语义本就是
    /// "等待点被外部满足"，由 `condition` 字段区分是 signal 还是 resume，故
    /// 不新增事件变体、重放路径零改动。
    ///
    /// 按 `workflow_id` 而非按键唤醒，是"多周期挂起/恢复"成立的前提：调用方
    /// 无需知道 flow 内部给挂起点分配了什么键。
    pub fn resume_suspended(&self, workflow_id: &WorkflowId) -> Result<usize> {
        // 先只读收集挂起中的等待点，再逐个翻转并发布：分片守卫不得跨越
        // `log_event`——journal 同步写持分片守卫会让同分片的其它工作流无法
        // 推进（与 `complete_task` 同口径）。
        let pending: Vec<String> = self
            .state
            .waitpoints
            .get(workflow_id)
            .map(|table| {
                table
                    .iter()
                    .filter_map(|wp| match (&wp.state, &wp.condition) {
                        (WaitPointState::Waiting, WaitCondition::Suspend) => Some(wp.key().clone()),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();

        let mut resumed = 0usize;
        for wait_key in pending {
            {
                let Some(table) = self.state.waitpoints.get(workflow_id) else {
                    continue;
                };
                let Some(mut wp) = table.get_mut(&wait_key) else {
                    continue;
                };
                // 双重检查：收集与改写之间等待点可能已被唤醒（信号/取消路径）。
                if wp.state != WaitPointState::Waiting {
                    continue;
                }
                wp.state = WaitPointState::Signaled {
                    payload: Vec::new(),
                };
            }
            // evict 复活窗口：淘汰后写事件会让 `record_event_seq` 把已清理的
            // 事件水位插回并永久残留——已淘汰的工作流跳过事件与唤醒。
            if !self.state.contains_workflow(workflow_id) {
                continue;
            }
            self.log_event(JournalEvent::SignalReceived {
                workflow_id: workflow_id.clone(),
                wait_key: wait_key.clone(),
                payload: Vec::new(),
            });
            self.state.mark_dirty(workflow_id);
            self.state
                .fire_wait_waiter(workflow_id, &wait_key, Vec::new());
            resumed += 1;
        }
        Ok(resumed)
    }

    /// 释放所有等待点等待者（运行时关停时调用）。
    ///
    /// `wait_wait_point` 的无限 park 语义（`timeout_ms = 0`）意味着等待者可能
    /// 永远不返回；关停时必须主动唤醒它们，否则 park 线程（可能是主线程）会挂住
    /// 进程退出。丢弃 sender 后 receiver 立即收到 `Err` → park 方返回"未唤醒"。
    pub fn release_all_wait_point_waiters(&self) {
        self.state.clear_wait_waiters();
    }

    /// 注册等待点唤醒句柄（oneshot），条件满足时收到 payload。
    ///
    /// 供 flow 线程在等待点 park：先注册后检查——若等待点已 Signaled，
    /// 句柄立即被触发，关闭竞态窗口。
    pub fn register_wait_point_waiter(
        &self,
        workflow_id: WorkflowId,
        wait_key: &str,
    ) -> tokio::sync::oneshot::Receiver<Vec<u8>> {
        let rx = self
            .state
            .register_wait_waiter(workflow_id.clone(), wait_key);
        // "先注册后检查"：已 Signaled 的等待点立即触发刚注册的句柄。
        let signaled_payload: Option<Vec<u8>> =
            self.state.waitpoints.get(&workflow_id).and_then(|table| {
                table.get(wait_key).and_then(|wp| match &wp.state {
                    WaitPointState::Signaled { payload } => Some(payload.clone()),
                    _ => None,
                })
            });
        if let Some(payload) = signaled_payload {
            self.state.fire_wait_waiter(&workflow_id, wait_key, payload);
            return rx;
        }
        // 注册与 park 之间工作流可能已终态/被移除：终态释放（release_wait_waiters）
        // 只发生在进入终态那一刻，此后注册的句柄不会被任何路径唤醒。注销刚注册
        // 的 sender（receiver 立即得到 Err），让 park 方走"未唤醒 → 查终态"路径。
        let terminal_or_missing = match self.state.lock_slot_read(&workflow_id) {
            Some(slot) => slot.execution.is_terminal(),
            None => true,
        };
        if terminal_or_missing {
            self.state.cancel_wait_waiter(&workflow_id, wait_key);
        }
        rx
    }
}
