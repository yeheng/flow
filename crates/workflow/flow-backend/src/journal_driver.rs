//! V2 coordinator. Persistent waits occupy no active execution task.
//! Node execution semantics live only in the executor: every platform drives
//! them through the subprocess pool (unix socketpair, others loopback dialback)
//! or remote agents; the coordinator never runs node logic in-process.
//!
//! 本模块是协调循环：把「已提交事实」推进成「下一步动作」，并把每一次
//! 推进写成新的 journal 事实。它守护的核心不变量是「没有事实就没有决策」
//! 与「不知道就不动」——推进只依据已提交的当前状态，所有副作用都落在
//! 事实上，节点语义则一律交给执行器子进程（C2）。
//! 需要它，是因为外部副作用无法纳入本地事务：只有把意图、授权与结果
//! 分成三个可裁决的阶段（C3/C4），崩溃后的未知结果才有一个明确的出口。
use crate::execution::ports::{ExecutionPort, NodeDispatch};
use crate::execution::remote::{AgentManager, RemoteDispatcher, RemoteListeners, RemoteOptions};
use crate::execution::{ExecutionMode, IpcDispatcher, IpcOptions};
use crate::journal::{JournalBackend, JournalError};
use crate::journal_commands::node_event;
use crate::journal_commands::runtime_mismatched;
use crate::journal_execution::Attempt;
use flow_application::execution::{ExecutionService, NodeKey, Recovery};
use flow_domain::journal_state::{Node as NodeState, Run, RunStatus, Wait, WaitKind};
use flow_domain::progression::{node_gate, run_settlement, NodeGate, RunSettlement};
use flow_domain::Definition;
use flow_engine::{LogLevel, LogLine, LogStream};
use flow_journal::{Event, EventKind, StoredValue};
use futures::FutureExt;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::task::JoinSet;

/// 一个在飞节点尝试的归还键与结果。
type NodeTask = (NodeKey, Result<()>);

struct Coordinator {
    tasks: JoinSet<NodeTask>,
    service: ExecutionService,
}

impl Coordinator {
    fn new(limit: usize) -> Self {
        Self {
            tasks: JoinSet::new(),
            service: ExecutionService::new(limit),
        }
    }
}

fn parked_count(port: &ExecutionPort) -> usize {
    match port {
        ExecutionPort::Local { dispatcher, .. } => dispatcher.parked_count(),
        ExecutionPort::Remote(_) => 0,
    }
}

type Result<T> = std::result::Result<T, JournalError>;

/// 统一错误构造（参数/合同类问题）。
fn invalid(s: impl Into<String>) -> flow_journal::Error {
    flow_journal::Error::Invalid(s.into())
}

impl JournalBackend {
    /// 二期 IPC 模式：先持久提交新 master_epoch，再创建进程池与派发器
    /// （取得独占写权后持久提交新任期，再派发任务；二期 §3.2）。
    /// 全平台：unix 走 socketpair + argv 传通道 FD，其余平台走 loopback
    /// 回连（承载差异在 pool 内部收口）。
    pub async fn start_execution_ipc(self: &Arc<Self>, mode: ExecutionMode) -> Result<()> {
        self.start_execution_ipc_prewarm(mode, false).await
    }

    /// 同 [`Self::start_execution_ipc`]，但可在启动时预热一个空闲执行器
    /// （桌面 app 用；来源 `flow_config::ExecutionConfig::prewarm`）。
    /// 预热在协调器任务内、开始调度前执行一次：串行于后续派发，不与
    /// `acquire` 竞争槽位；失败只告警，首次派发仍会懒加载。
    pub async fn start_execution_ipc_prewarm(
        self: &Arc<Self>,
        mode: ExecutionMode,
        prewarm: bool,
    ) -> Result<()> {
        let ExecutionMode::Ipc(options) = mode;
        check_executor(&options)?;
        self.activate_ipc(options, prewarm).await
    }

    pub(crate) async fn activate_ipc(
        self: &Arc<Self>,
        options: IpcOptions,
        prewarm: bool,
    ) -> Result<()> {
        let plugin_executor_program = options.executor.program.clone();
        let epoch = self.bump_master_epoch().await?;
        // 协调器的派发窗口与执行槽位是同一个旋钮：IPC 的 x_max 同时是池容量与
        // A_max。16 是协议上限。
        let limit = options.x_max.clamp(1, 16);
        let pool = crate::execution::ExecutorPool::new(options, self.journal().id().into(), epoch);
        let dispatcher = Arc::new(IpcDispatcher::new(pool));
        if self
            .start_execution_with_port(
                limit,
                ExecutionPort::Local {
                    dispatcher,
                    prewarm,
                },
                Weak::new(),
            )
            .await
        {
            *self
                .plugin_executor_program
                .write()
                .unwrap_or_else(|e| e.into_inner()) = Some(plugin_executor_program);
        }
        Ok(())
    }

    /// 持久提交新任期并返回新 epoch。
    ///
    /// 任期号是执行器的「写权凭证」：新任期提交后，旧执行器即使还活着
    /// 也会因为任期不符而被拒绝提交结果。
    pub(crate) async fn bump_master_epoch(self: &Arc<Self>) -> Result<u64> {
        self.internal(|state| {
            let epoch = state.master_epoch + 1;
            Ok((
                vec![Event::new(
                    EventKind::MasterEpochStarted,
                    json!({"epoch": epoch.to_string()}),
                )],
                epoch,
            ))
        })
        .await
    }

    /// 三期远程模式：epoch + TLS 监听 + 远程派发器（R1）。
    pub async fn start_execution_remote(self: &Arc<Self>, options: RemoteOptions) -> Result<()> {
        let listeners = RemoteListeners::bind(&options).await?;
        self.activate_remote(options, listeners).await
    }

    pub(crate) async fn activate_remote(
        self: &Arc<Self>,
        options: RemoteOptions,
        listeners: RemoteListeners,
    ) -> Result<()> {
        let epoch = self.bump_master_epoch().await?;
        let manager = crate::execution::remote::AgentManager::new(
            self.clone(),
            self.journal().id().into(),
            epoch,
        );
        listeners.start(&manager, options.wss_agents.clone());
        let dispatcher = Arc::new(RemoteDispatcher::new(manager.clone(), options));
        if self
            .start_execution_with_port(
                16,
                ExecutionPort::Remote(dispatcher),
                Arc::downgrade(&manager),
            )
            .await
        {
            *self
                .plugin_executor_program
                .write()
                .unwrap_or_else(|e| e.into_inner()) = None;
        } else {
            manager.shutdown().await;
        }
        Ok(())
    }

    /// 三期远程（测试/in-process 入口）：用既有 manager 启动远程端口。
    pub async fn start_execution_remote_manager(
        self: &Arc<Self>,
        manager: Arc<crate::execution::remote::AgentManager>,
        options: RemoteOptions,
    ) -> Result<()> {
        let dispatcher = Arc::new(RemoteDispatcher::new(manager.clone(), options));
        if self
            .start_execution_with_port(
                16,
                ExecutionPort::Remote(dispatcher),
                Arc::downgrade(&manager),
            )
            .await
        {
            *self
                .plugin_executor_program
                .write()
                .unwrap_or_else(|e| e.into_inner()) = None;
        }
        Ok(())
    }

    /// 启动协调循环任务（唯一持有执行端口的任务）。
    ///
    /// 端口归这一个任务所有：它负责派发、回收与关闭，别的任务不碰
    /// 执行器，避免两个任务同时 acquire 造成槽位超发。
    async fn start_execution_with_port(
        self: &Arc<Self>,
        limit: usize,
        port: ExecutionPort,
        remote_manager: Weak<AgentManager>,
    ) -> bool {
        let mut driver = self.execution.lock().await;
        if driver.as_ref().is_some_and(|handle| !handle.is_finished()) {
            // 已有在跑的协调器：直接复用，不重复起第二个派发者。
            return false;
        }
        *self.custom_node_remote_manager.write().unwrap() = remote_manager;
        let observation = self.observations.clone();
        let weak = Arc::downgrade(self);
        let cancel = self.cancellation();
        let notify = self.execution_notification();
        notify.notify_one();
        *driver = Some(tokio::spawn(async move {
            let outcome = AssertUnwindSafe(async {
            // 预热只在协调器任务启动时执行一次（不随 panic 重启重复）。
            // 本任务独占 `port` 且尚未进入调度循环，故不与任何 acquire 竞争。
            if let ExecutionPort::Local { dispatcher, prewarm: true } = &port {
                match dispatcher.prewarm(1).await {
                    Ok(warmed) => tracing::info!(warmed, "executor prewarmed"),
                    Err(error) => tracing::warn!(
                        %error,
                        "executor prewarm failed; first dispatch will spawn lazily"
                    ),
                }
            }
            loop {
                let restarted = AssertUnwindSafe(async {
            let mut coord = Coordinator::new(limit);
            loop {
                // 睡眠时长由最近的持久唤醒时刻决定：没有等待时退到 60s，
                // 避免空转烧 CPU；有到期唤醒时精确等到那一刻。
                let delay = coord.service.delay(chrono::Utc::now().timestamp_millis());
                let mut finished = None;
                tokio::select! {
                    _=cancel.cancelled()=>{coord.tasks.abort_all();while coord.tasks.join_next().await.is_some(){}return},
                    completed=coord.tasks.join_next(),if !coord.tasks.is_empty()=>{
                        match completed {
                            Some(Ok((key,result)))=>{coord.service.finish(&key);finished=Some(key.0);if let Err(error)=result {tracing::error!(%error,"v2 node task stopped; failure evidence handling ran inside the attempt");}},
                            // 任务本身崩溃（不是节点失败）：放弃本轮协调器，
                            // 从已提交事实重建——内存里的在飞记账已不可信。
                            Some(Err(error))=>{tracing::error!(%error,"v2 task exited unexpectedly; rebuilding coordinator");coord.tasks.abort_all();while coord.tasks.join_next().await.is_some(){}return},
                            None=>{}
                        }
                    },
                    _=notify.notified()=>{},
                    _=tokio::time::sleep(delay)=>{}
                }
                let Some(backend) = weak.upgrade() else {
                    return;
                };
                backend
                    .coordinator_ticks
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                backend.coordinator_last_tick_ms.store(
                    chrono::Utc::now().timestamp_millis(),
                    std::sync::atomic::Ordering::Relaxed,
                );
                if let Some(failure) = backend.journal().stats().failure {
                    // journal 写入永久故障：协调循环持续空转，不吭声会让停摆
                    // 看起来像挂死。限频报错（每 2s 至多一条）。
                    static FAILURE_LOGGED_AT: std::sync::atomic::AtomicI64 =
                        std::sync::atomic::AtomicI64::new(0);
                    let now = chrono::Utc::now().timestamp_millis();
                    let last = FAILURE_LOGGED_AT.load(std::sync::atomic::Ordering::Relaxed);
                    if now.saturating_sub(last) > 2000 {
                        FAILURE_LOGGED_AT.store(now, std::sync::atomic::Ordering::Relaxed);
                        tracing::error!(%failure, "coordinator stalled: journal writer failed");
                    }
                    continue;
                }
                if let Some(run) = finished {
                    backend.defer_run(run).await;
                }
                if backend.draining() {
                    // 每次提交都会唤醒本循环，等到没有已授权的操作在飞就退出。
                    if external_operation_in_flight(&backend, &coord.service).await {
                        continue;
                    }
                    coord.tasks.abort_all();
                    while coord.tasks.join_next().await.is_some() {}
                    return;
                }
                let now = chrono::Utc::now().timestamp_millis();
                // 到期的持久唤醒：把这些 run 重新放回 dirty 集。
                let due = coord.service.due(now);
                if !due.is_empty() {backend.defer_runs(due).await;}
                let mut runs = backend.take_dirty_runs().await.into_iter();
                while let Some(run_id) = runs.next() {
                    if !coord.service.has_slot(parked_count(&port)) {
                        // 槽位已满：把本批剩余 run 全部退回 dirty 集，
                        // 等下一轮再调度，避免部分推进造成顺序不公。
                        backend
                            .defer_runs(std::iter::once(run_id).chain(runs).collect())
                            .await;
                        break;
                    }
                    // 旧执行器 runtime 的在途 run 永远无法被当前执行器恢复
                    // （执行身份随快照锁死）：跳过——保持非终态原样（不隔离、
                    // 不判死，用户可手动取消），也不调度重试（advance 对它
                    // 必败，重试就是无限空转）。新事件把它带回 dirty 集时
                    // 仍会走到这里同样跳过，代价一次内存读。
                    if backend
                        .inspect(|s| {
                            s.runs.get(&run_id).is_some_and(runtime_mismatched)
                        })
                        .await
                    {
                        continue;
                    }
                    let result = AssertUnwindSafe(advance_run(
                        &backend,
                        &port,
                        &observation,
                        &run_id,
                        &mut coord,
                    ))
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| {
                        Err(invalid("coordinator panicked while advancing run").into())
                    });
                    if let Err(error) = result {
                        tracing::error!(%run_id,%error,"v2 coordinator will retry from committed evidence");
                        // Retry reads/coordination with a delay; new events may also wake the run.
                        coord.service.schedule(&run_id,chrono::Utc::now().timestamp_millis().saturating_add(1000));
                    }
                }
            }
            }).catch_unwind().await;
                if cancel.is_cancelled() {
                    return;
                }
                let Some(backend) = weak.upgrade() else {
                    return;
                };
                if backend.draining() {
                    return;
                }
                tracing::error!(
                    panicked = restarted.is_err(),
                    "restarting v2 coordinator from committed state"
                );
                // 重建：把所有在飞 run 重新标为 dirty，从已提交事实重新推导，
                // 而不是沿用崩溃前的内存记账。
                let pending = backend
                    .inspect(|state| {
                        state
                            .runs
                            .values()
                            .filter(|run| !run.terminal())
                            .map(|run| run.run_id.clone())
                            .collect()
                    })
                    .await;
                backend.defer_runs(pending).await;
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                notify.notify_one();
            }
            }).catch_unwind().await;
            // The driver owns the execution port. Close must await its tracked
            // sessions, including idle/prewarmed children and cancelled starts.
            port.shutdown().await;
            if outcome.is_err() {
                tracing::error!("coordinator exited unexpectedly; execution port reaped");
            }
        }));
        true
    }
}

pub(crate) fn check_executor(options: &IpcOptions) -> Result<()> {
    if !options.executor.program.is_file() {
        return Err(invalid(format!(
            "executor binary missing: {}",
            options.executor.program.display()
        ))
        .into());
    }
    Ok(())
}

/// 是否还有节点带着已授权的外部操作在跑。
///
/// 只看本进程在飞的派发：等待裁决、旧 runtime 遗留的操作不会自己结束，不能等。
/// 判据是「授权过」而不是「没结果」：结果已捕获而节点还没落账时被打断，
/// 重启后同样要人工裁决。
async fn external_operation_in_flight(
    backend: &JournalBackend,
    service: &ExecutionService,
) -> bool {
    backend
        .inspect(|state| {
            service.active_nodes().any(|(run, node)| {
                state
                    .runs
                    .get(run)
                    .and_then(|run| run.nodes.get(node))
                    .is_some_and(|node| node.operation.is_some())
            })
        })
        .await
}

/// Drive one dirty run as far as committed facts allow: parent-cancel
/// propagation, waiting nodes, ready gates, task spawn and terminal
/// settlement. Every mutation lands as journal facts; transient errors
/// surface to the coordinator loop for a delayed retry.
///
/// 推进一个 run 直到「已提交事实允许的尽头」：父级取消传播、等待中的节点、
/// 就绪闸门、任务派发与终态收口。每一次变更都写成 journal 事实；
/// 瞬时错误上抛给协调循环，由它延迟重试。
async fn advance_run(
    backend: &Arc<JournalBackend>,
    port: &ExecutionPort,
    observation: &Option<crate::observation::ObservationStore>,
    run_id: &str,
    coord: &mut Coordinator,
) -> Result<()> {
    let Some(run) = backend.inspect(|s| s.runs.get(run_id).cloned()).await else {
        backend.evict_definition(run_id).await;
        return Ok(());
    };
    if run.terminal() {
        // 终态 run 的定义缓存条目随之逐出（定义不可变，重进即重物化）。
        backend.evict_definition(run_id).await;
        return Ok(());
    }
    if cancel_if_parent_cancelled(backend, &run).await? {
        return Ok(());
    }
    if run
        .execution
        .as_ref()
        .is_some_and(|snapshot| snapshot.agent_selection.is_some())
        && !backend
            .workflow_agent
            .get()
            .is_some_and(|gate| gate.allows(run_id))
    {
        return Ok(());
    }
    let definition = backend
        .cached_frozen_definition(&run.run_id, &run.definition)
        .await?;
    for node in &definition.nodes {
        if coord.service.active(&(run_id.to_owned(), node.id.clone())) {
            continue;
        }
        // Earlier nodes may have committed during this pass. Read each node and
        // its gate from the same fresh snapshot without copying the full run.
        let Some((record, gate)) = backend
            .inspect(|state| -> flow_journal::Result<_> {
                let run = state
                    .runs
                    .get(run_id)
                    .ok_or_else(|| invalid("run missing"))?;
                Ok((!run.terminal()).then(|| {
                    (
                        run.nodes.get(&node.id).cloned(),
                        node_gate(&definition, &run.nodes, node),
                    )
                }))
            })
            .await?
        else {
            break;
        };
        if let Some(record) = record {
            if advance_committed_node(backend, run_id, node, &record, &mut coord.service).await? {
                continue;
            }
        }
        match gate {
            NodeGate::Skip(reason) => {
                backend
                    .internal_for_run(run_id, |s| {
                        Ok((
                            vec![node_event(
                                &s.runs[run_id],
                                &node.id,
                                EventKind::NodeSkipped,
                                json!({"reason": reason}),
                                true,
                            )],
                            (),
                        ))
                    })
                    .await?;
            }
            NodeGate::Blocked => {}
            NodeGate::Ready(predecessors) => {
                if !coord
                    .service
                    .can_dispatch(node.is_harness_agent(), parked_count(port))
                {
                    // 槽位不足：本轮不派发，把 run 退回 dirty 集等下一轮。
                    backend.defer_run(run_id.to_owned()).await;
                    continue;
                }
                #[cfg(feature = "fault-injection")]
                crate::execution::dispatch::fault::checkpoint_for("dispatch:before", &node.id)
                    .await;
                spawn_node_attempt(
                    backend,
                    port,
                    observation,
                    run_id,
                    node,
                    predecessors,
                    coord,
                )
                .await?;
            }
        }
    }
    settle_run(backend, run_id, &definition).await
}

/// A cancelled parent durably drives bounded one-child cancellation, so
/// restart resumes propagation without a giant transaction.
///
/// 父 run 被取消时，子 run 的取消必须「每次只推进一个」的粒度落盘，
/// 否则一次级联取消会变成一个巨大的事务。
async fn cancel_if_parent_cancelled(backend: &Arc<JournalBackend>, run: &Run) -> Result<bool> {
    if let Some(parent) = &run.parent {
        let cancelled = backend.run_status(&parent.run_id).await? == Some(RunStatus::Cancelled);
        if cancelled {
            backend
                .run_cancel(&run.run_id, Some("parent-cancel"))
                .await?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// Advance a node that already has committed facts. Returns true when this
/// pass fully handled the node (still waiting, terminal, or uncertain-op
/// bookkeeping); false means gate evaluation may proceed.
///
/// 处理「已经有事实」的节点：等待、终态、重试授权与未决操作的恢复。
/// 返回 true 表示本轮已完整处理该节点，无需再走闸门判定。
async fn advance_committed_node(
    backend: &Arc<JournalBackend>,
    run_id: &str,
    node: &flow_domain::Node,
    record: &NodeState,
    service: &mut ExecutionService,
) -> Result<bool> {
    let now = chrono::Utc::now().timestamp_millis();
    let action = ExecutionService::recover(node, record, now)?;
    match action {
        Recovery::Proceed => return Ok(false),
        Recovery::Hold => {}
        Recovery::Schedule(at) => service.schedule(run_id, at),
        Recovery::AuthorizeRetry(_)
        | Recovery::CheckSignal
        | Recovery::CheckChild(_)
        | Recovery::ResolveDelay(_) => {
            // A child may already have been evicted. Load it outside the
            // commit guard and only carry an immutable terminal result across.
            let child = if let Recovery::CheckChild(id) = action {
                let child = backend
                    .run_snapshot(id)
                    .await?
                    .ok_or_else(|| invalid("waiting child missing"))?;
                if !child.terminal() {
                    service.schedule(run_id, now.saturating_add(1000));
                    return Ok(true);
                }
                Some(child)
            } else {
                None
            };
            backend
                .internal_for_run(run_id, |state| {
                    let run = &state.runs[run_id];
                    let events = action
                        .fact(node, &record.dispatch_id, run, child.as_ref(), now)?
                        .into_iter()
                        .map(|(kind, payload)| node_event(run, &node.id, kind, payload, true))
                        .collect();
                    Ok((events, ()))
                })
                .await?;
        }
        Recovery::Uncertain { outcome_retained } => {
            let attempt = Attempt {
                backend: backend.clone(),
                run_id: run_id.to_owned(),
                node_id: node.id.clone(),
                dispatch_id: record.dispatch_id.clone(),
            };
            let integrity = if outcome_retained {
                "outcome_retained"
            } else {
                "unknown"
            };
            attempt
                .finish(
                    EventKind::WaitRegistered,
                    json!({"wait": Wait::Uncertain,"integrity":integrity}),
                )
                .await?;
        }
    }
    Ok(true)
}

/// Reserve one dispatch slot and spawn the node attempt; in-flight
/// bookkeeping (active key, peak gauge) happens before the task ever runs.
///
/// 先占槽位与在飞记账，再启动任务：任务一旦运行就可能立刻回写结果，
/// 记账必须先于它完成，否则会漏掉这次尝试。
async fn spawn_node_attempt(
    backend: &Arc<JournalBackend>,
    port: &ExecutionPort,
    observation: &Option<crate::observation::ObservationStore>,
    run_id: &str,
    node: &flow_domain::Node,
    predecessors: BTreeMap<String, StoredValue>,
    coord: &mut Coordinator,
) -> Result<()> {
    let dispatch = match port {
        ExecutionPort::Local { dispatcher, .. } => Ok(NodeDispatch::Local(dispatcher.clone())),
        ExecutionPort::Remote(dispatcher) => {
            let plugin_binding = if let Some(node_type) = node.plugin_type() {
                backend
                    .inspect(|state| {
                        let run = state.runs.get(run_id)?;
                        // Replaying a stored outcome does not invoke the plugin.
                        let recorded = run
                            .execution
                            .as_ref()
                            .is_some_and(|snapshot| snapshot.regression.is_some())
                            || run
                                .nodes
                                .get(&node.id)
                                .and_then(|record| record.operation.as_ref()?.outcome.as_ref())
                                .is_some();
                        if recorded {
                            return None;
                        }
                        run.plugin_bindings.as_ref()?.get(node_type).cloned()
                    })
                    .await
            } else {
                None
            };
            match dispatcher
                .reserve_node(run_id, node, plugin_binding.as_ref())
                .await
            {
                Ok(Some(reservation)) => Ok(NodeDispatch::Remote(dispatcher.clone(), reservation)),
                Ok(None) => {
                    backend.defer_run(run_id.to_owned()).await;
                    return Ok(());
                }
                // A failed reservation still gets an attempt to record its failure.
                Err(error) => Err(error.into()),
            }
        }
    };
    let dispatch_id = dispatch
        .as_ref()
        .ok()
        .and_then(NodeDispatch::dispatch_id)
        .map(str::to_owned);
    // The remote reservation stays owned here until commit succeeds or this call exits.
    let attempt = match dispatch_id {
        Some(id) => {
            Attempt::begin_with_id(backend.clone(), run_id.to_owned(), node.id.clone(), id).await?
        }
        None => Attempt::begin(backend.clone(), run_id.to_owned(), node.id.clone()).await?,
    };
    let key: NodeKey = (run_id.to_owned(), node.id.clone());
    coord.service.start(key, node.is_harness_agent());
    backend
        .execution_peak
        .fetch_max(coord.tasks.len() + 1, std::sync::atomic::Ordering::Relaxed);
    let node = node.clone();
    let observation = observation.clone();
    coord.tasks.spawn(async move {
        execute_node(dispatch, attempt, node, predecessors, observation).await
    });
    Ok(())
}

/// One node attempt through the execution port. Failures and panics are
/// converted into committed evidence: uncertain operations wait for
/// adjudication, prepare-stage script/condition failures schedule a retry
/// wake, everything else lands as NodeFailed.
///
/// 一次节点尝试的执行包装：把失败与 panic 都转成可提交的事实。
/// 关键是「不把平台故障写成业务失败」——已授权外部操作的节点在断链时
/// 必须落到 Uncertain 等待人工裁决。
async fn execute_node(
    dispatch: Result<NodeDispatch>,
    attempt: Attempt,
    node: flow_domain::Node,
    predecessors: BTreeMap<String, StoredValue>,
    observation: Option<crate::observation::ObservationStore>,
) -> NodeTask {
    let key: NodeKey = (attempt.run_id.clone(), attempt.node_id.clone());
    let execution = AssertUnwindSafe(async {
        dispatch?
            .execute(&attempt, &node, predecessors.clone(), observation.clone())
            .await
    })
    .catch_unwind();
    let revoked = async {
        match attempt.backend.workflow_agent.get() {
            Some(gate) => gate.denied(&attempt.run_id).await,
            None => std::future::pending().await,
        }
    };
    let result = tokio::select! {
        result = execution => result.unwrap_or_else(|_| {
            Err(invalid("node execution panicked; committed operation evidence retained").into())
        }),
        // Master 明确撤销授权：立刻停手，只停这个 Run。不替它写失败或结果，
        // 已提交的事实留给恢复流程——重新获准后，已授权的操作转人工裁决，
        // 其余重新派发。
        () = revoked => {
            return (key, Err(flow_journal::Error::Forbidden(
                "workflow agent authorization revoked by master".into(),
            ).into()));
        }
    };
    if let Err(error) = &result {
        if let Ok(snapshot) = attempt.snapshot().await {
            let Some(n) = snapshot.nodes.get(&attempt.node_id) else {
                return (key, Err(invalid("dispatch node missing").into()));
            };
            // 铁律 2:已授权外部操作的节点在执行期断链/崩溃属于平台故障面,
            // 不得写成 NodeFailed。两种形态都折进 Uncertain 等待:
            // - outcome 为 None:请求可能已发出,结果未知(unknown);
            // - outcome 已提交:外部结果已被审计事实捕获,只是输出推导/
            //   Result 未送达(outcome_retained)——写成失败等于把可能已
            //   成功的外部调用冒充成工作流失败,且节点 Failed 后
            //   run_adjudicate 不再有出口。
            let operation = n.operation.as_ref();
            let uncertain = operation.is_some();
            // 节点级审批等待中断链/会话死亡（操作未授权、无副作用风险）：
            // 不写失败事实——保持 Approval 等待，交回调度器重派发（执行器沿用
            // 原 operation_id 重新登记、继承原 deadline）。TTL 到期后 G3 直接
            // Deny，因此重派发不会无限循环。
            let awaiting_approval = !uncertain
                && n.wait
                    .as_ref()
                    .is_some_and(|wait| wait.kind() == WaitKind::Approval);
            if awaiting_approval {
                tracing::warn!(run_id = %attempt.run_id, node_id = %attempt.node_id,
                    error = %error, "session lost while awaiting approval; redispatching");
                return (key, result);
            }
            let mut payload = if uncertain {
                let integrity = if operation.is_some_and(|o| o.outcome.is_none()) {
                    "unknown"
                } else {
                    "outcome_retained"
                };
                json!({"wait": Wait::Uncertain, "integrity": integrity, "delivery_error": error.to_string()})
            } else {
                crate::journal_execution::failure_evidence(
                    &error.to_string(),
                    n.prepared.is_none(),
                    &snapshot.input,
                    &predecessors,
                )
            };
            if let Some(delay) = crate::journal_execution::pure_retry_delay(&node, n) {
                payload["retry_wake_at"] =
                    json!(chrono::Utc::now().timestamp_millis().saturating_add(delay));
                if let Some(store) = &observation {
                    let line = LogLine::new(
                        attempt.node_id.clone(),
                        n.attempt,
                        LogLevel::Warn,
                        LogStream::Engine,
                        &format!("第 {} 次尝试失败，{}ms 后自动重试", n.attempt, delay),
                    );
                    store
                        .logger(attempt.run_id.clone(), attempt.dispatch_id.clone())
                        .emit(line);
                }
            }
            // 失败证据落账失败必须留痕（铁律 1 的运维面）：吞错会让节点
            // 保持 Running、下一轮重派发——至少把错误打出来，避免「不知
            // 道却不报」。
            if let Err(finish_error) = attempt
                .finish(
                    if uncertain {
                        EventKind::WaitRegistered
                    } else {
                        EventKind::NodeFailed
                    },
                    payload,
                )
                .await
            {
                tracing::error!(
                    error = %finish_error,
                    run_id = %attempt.run_id,
                    node_id = %attempt.node_id,
                    "node failure evidence could not be committed"
                );
            }
        }
    }
    (key, result)
}

/// Materialize and commit the outcome selected by the workflow rules.
async fn settle_run(
    backend: &Arc<JournalBackend>,
    run_id: &str,
    definition: &Definition,
) -> Result<()> {
    let settlement = backend
        .inspect(|state| {
            let run = state.runs.get(run_id).filter(|run| !run.terminal())?;
            run_settlement(definition, &run.nodes)
        })
        .await;
    let ends = match settlement {
        None => return Ok(()),
        Some(RunSettlement::Failed(error)) => {
            return finish_run(backend, run_id, None, error).await;
        }
        Some(RunSettlement::Completed(ends)) => ends,
    };
    let output = join_values(backend, ends).await?;
    if let Some(schema) = &definition.output_schema {
        // 输出合同不满足时 run 失败，而不是把不合规的输出交给调用方。
        let actual = match flow_journal::value::materialize(
            backend.journal().root(),
            backend.journal().durable_lsn(),
            &output,
            flow_journal::VALUE_BUDGET,
        ) {
            Ok(value) => value,
            Err(flow_journal::Error::Limit(_)) => {
                return finish_run(
                    backend,
                    run_id,
                    None,
                    Some("output contract exceeds 8 MiB validation budget".into()),
                )
                .await
            }
            Err(e) => return Err(e.into()),
        };
        if let Err(error) = flow_domain::schema::validate(schema, &actual) {
            return finish_run(
                backend,
                run_id,
                None,
                Some(format!("output contract: {error}")),
            )
            .await;
        }
    }
    finish_run(backend, run_id, Some(output), None).await
}

/// 把多个 end 输出合成一个 run 输出值。
///
/// 单值直接复用；多值合成一个流式对象并落成正文引用——多个 end 的
/// 输出不能塞进一行事务。
async fn join_values(
    backend: &JournalBackend,
    mut values: BTreeMap<String, StoredValue>,
) -> Result<StoredValue> {
    if values.len() == 1 {
        return Ok(values.pop_first().unwrap().1);
    }
    if values.is_empty() {
        return Ok(StoredValue::Inline(Value::Null));
    }
    let (mut reader, producer) = flow_journal::value::compose_object(
        backend.journal().root().into(),
        backend.journal().durable_lsn(),
        values.into_iter().collect(),
    );
    let result = backend
        .store_stream(&mut reader, flow_journal::value::ValueCodec::Json)
        .await;
    drop(reader);
    let production = producer.await.map_err(|e| invalid(e.to_string()))?;
    let value = result?;
    production?;
    Ok(StoredValue::Ref(value))
}

/// 收口一个 run：写 RunCompleted / RunFailed 事实，并顺带唤醒父 run。
///
/// 父 run 的等待节点在子 run 终态时立刻得到结论：成功则传输出，
/// 失败则传错误——父节点不必等到下一轮轮询才发现子 run 已结束。
async fn finish_run(
    backend: &JournalBackend,
    run_id: &str,
    output: Option<StoredValue>,
    error: Option<String>,
) -> Result<()> {
    backend.internal_for_run(run_id, |s|{
        let run=&s.runs[run_id];if run.terminal(){return Ok((vec![],()))}
        let mut event=Event::new(if error.is_some(){EventKind::RunFailed}else{EventKind::RunCompleted},json!({"output":output,"error":error}));event.run_id=Some(run_id.into());event.run_seq=run.last_run_seq+1;
        let mut events=vec![event];
        if let Some(parent)=&run.parent {
            if let Some(parent_run)=s.runs.get(&parent.run_id).filter(|r| !r.terminal()) {
                let node=&parent_run.nodes[&parent.node_id];
                let payload=if error.is_some(){json!({"error":error,"sealed_through":node.attempts[&node.dispatch_id].audit_seq.to_string()})}else{json!({"output":output})};
                events.push(node_event(parent_run,&parent.node_id,if error.is_some(){EventKind::NodeFailed}else{EventKind::WaitResolved},payload,true));
            }
        }
        Ok((events,()))
    }).await
}

#[cfg(test)]
mod regression_tests {
    use super::*;
    /// T7：本地执行只有 IPC（进程内路径已全平台删除）。单测显式指向工作区
    /// 产出的真实执行器（`cargo build --workspace --bins` 先产出）。
    async fn start_local(backend: &Arc<JournalBackend>, x_max: usize) {
        backend
            .start_execution_ipc(crate::execution::ExecutionMode::Ipc(
                crate::execution::IpcOptions {
                    executor:
                        flow_dispatcher::execution_protocol::contract::ExecutorInvocation::explicit(
                            flow_test_support::io::executor_bin(),
                        ),
                    x_max,
                    tag: None,
                },
            ))
            .await
            .unwrap();
    }
    /// 装一个工作流（创建 → 更新 → 发布）并启动一次 run，返回 run_id。
    async fn install(backend: &JournalBackend, definition: Value) -> String {
        let created = backend
            .workflow_create("driver-regression", None)
            .await
            .unwrap();
        let id = created.result["workflow_id"].as_str().unwrap();
        backend.workflow_update(id, definition, None).await.unwrap();
        backend.workflow_publish(id, 1, None).await.unwrap();
        let started = backend
            .run_start(id, None, json!(null), "manual", None, None)
            .await
            .unwrap();
        started.result["run_id"].as_str().unwrap().into()
    }
    /// 轮询等待 run 进入终态（超时即失败）。
    async fn terminal(backend: &JournalBackend, id: &str) -> Run {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let run = backend.state().await.unwrap().runs[id].clone();
                if run.terminal() {
                    return run;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    /// 等到 run 满足条件（超时即失败）。
    async fn until(backend: &JournalBackend, id: &str, ready: impl Fn(&Run) -> bool) -> Run {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let run = backend.run_snapshot(id).await.unwrap().unwrap();
                if ready(&run) {
                    return run;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    /// 收到请求后先记数、等放行再应答的 HTTP 端点。
    async fn gated_http() -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::sync::watch::Sender<bool>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/op", listener.local_addr().unwrap());
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (release, gate) = tokio::sync::watch::channel(false);
        let counter = hits.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let (counter, mut gate) = (counter.clone(), gate.clone());
                tokio::spawn(async move {
                    let mut request = [0u8; 4096];
                    if socket.read(&mut request).await.unwrap_or(0) == 0 {
                        return;
                    }
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if gate.wait_for(|open| *open).await.is_ok() {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                            .await;
                    }
                });
            }
        });
        (url, hits, release)
    }

    /// 一次外部调用后面跟一个纯计算节点。
    fn call_then_compute(url: &str) -> Value {
        json!({
            "nodes":[{"id":"s","type":"start"},
                {"id":"n","type":"http_call","params":{"url":url,"timeout_ms":20000}},
                {"id":"after","type":"script","params":{"code":"return 1;"}},
                {"id":"e","type":"end"}],
            "edges":[{"from":"s","to":"n"},{"from":"n","to":"after"},{"from":"after","to":"e"}],
            "permissions":{"version":1,"mode":"execute","allow":[
                {"id":"net","action":"net","methods":["GET"],"url_prefix":url,"approval":"auto"}]},
        })
    }

    /// 替 Master 放行全部凭据请求。
    fn approve_everything(
        mut master: tokio::sync::mpsc::Receiver<crate::workflow_agent_control::ControlCall>,
    ) {
        tokio::spawn(async move {
            while let Some(call) = master.recv().await {
                crate::workflow_run::test_support::answer(call, 200);
            }
        });
    }

    /// 失联只拦新动作：在飞的外部调用照常完成并落账，后继节点等租约恢复。
    #[tokio::test]
    async fn losing_the_master_does_not_interrupt_a_call_in_flight() {
        let root = tempfile::tempdir().unwrap();
        let mut runner =
            crate::workflow_run::test_support::DelegatedRunner::open(root.path()).await;
        let (url, hits, release) = gated_http().await;
        let id = runner.assign(call_then_compute(&url)).await;
        let (_, unused) = tokio::sync::mpsc::channel(1);
        approve_everything(std::mem::replace(&mut runner.master, unused));
        let backend = runner.backend.clone();
        start_local(&backend, 2).await;
        let online = runner.stay_online(&id).await;
        until(&backend, &id, |run| {
            run.nodes.get("n").is_some_and(|n| n.operation.is_some())
        })
        .await;
        while hits.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        drop(online);
        runner.disconnect(&id).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        release.send_replace(true);
        let run = until(&backend, &id, |run| run.nodes["n"].output.is_some()).await;
        assert_eq!(run.status, RunStatus::Running);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let run = backend.run_snapshot(&id).await.unwrap().unwrap();
        assert!(
            !run.nodes.contains_key("after"),
            "no new work without a lease"
        );

        let _online = runner.stay_online(&id).await;
        let run = terminal(&backend, &id).await;
        assert_eq!(run.status, RunStatus::Succeeded, "run={run:?}");
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        backend.close().await.unwrap();
    }

    /// 撤销一个 Run 的授权只停它自己：同机其他 Run 的调用不受影响；被停的
    /// 操作保留授权事实，重新获准后转人工裁决而不是重做或判失败。
    #[tokio::test]
    async fn revoking_one_run_leaves_the_others_on_the_same_runner_alone() {
        let root = tempfile::tempdir().unwrap();
        let mut runner =
            crate::workflow_run::test_support::DelegatedRunner::open(root.path()).await;
        let (url, hits, release) = gated_http().await;
        let revoked = runner.assign(call_then_compute(&url)).await;
        let healthy = runner.assign(call_then_compute(&url)).await;
        let (_, unused) = tokio::sync::mpsc::channel(1);
        approve_everything(std::mem::replace(&mut runner.master, unused));
        let backend = runner.backend.clone();
        start_local(&backend, 2).await;
        let losing = runner.stay_online(&revoked).await;
        let _online = runner.stay_online(&healthy).await;
        while hits.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        drop(losing);
        backend.agent_deny_offline(&revoked).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        release.send_replace(true);
        let run = terminal(&backend, &healthy).await;
        assert_eq!(run.status, RunStatus::Succeeded, "run={run:?}");
        let run = backend.run_snapshot(&revoked).await.unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Running);
        let stopped = &run.nodes["n"];
        assert!(stopped.operation.as_ref().unwrap().outcome.is_none());
        assert!(stopped.attempts[&stopped.dispatch_id].result.is_none());

        let _online = runner.stay_online(&revoked).await;
        let run = until(&backend, &revoked, |run| {
            run.status == RunStatus::AwaitingResume
        })
        .await;
        assert!(matches!(run.nodes["n"].wait, Some(Wait::Uncertain)));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
        backend.close().await.unwrap();
    }

    /// 替 Master 答凭据请求：前 `pending` 次答「等人工批准」，之后放行。返回问过的次数。
    fn answer_after_approval(
        mut master: tokio::sync::mpsc::Receiver<crate::workflow_agent_control::ControlCall>,
        pending: usize,
    ) -> Arc<std::sync::atomic::AtomicUsize> {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = asked.clone();
        tokio::spawn(async move {
            while let Some(call) = master.recv().await {
                let seen = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                crate::workflow_run::test_support::answer(
                    call,
                    if seen < pending { 409 } else { 200 },
                );
            }
        });
        asked
    }

    /// 等到问过第 `n` 次，返回从调用起过了多久。
    async fn wait_for_asks(asked: &std::sync::atomic::AtomicUsize, n: usize) -> Duration {
        let started = tokio::time::Instant::now();
        while asked.load(std::sync::atomic::Ordering::SeqCst) < n {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "10 秒内没问到第 {n} 次"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        started.elapsed()
    }

    /// 等人工批准时不要每 250ms 问一次 Master：间隔逐次拉长。放行后照常执行，外呼只发生一次。
    #[tokio::test]
    async fn waiting_for_approval_asks_the_master_less_and_less_often() {
        let root = tempfile::tempdir().unwrap();
        let mut runner =
            crate::workflow_run::test_support::DelegatedRunner::open(root.path()).await;
        let (url, hits, release) = gated_http().await;
        let id = runner.assign(call_then_compute(&url)).await;
        let (_, unused) = tokio::sync::mpsc::channel(1);
        let asked = answer_after_approval(std::mem::replace(&mut runner.master, unused), 3);
        let backend = runner.backend.clone();
        start_local(&backend, 2).await;
        let _online = runner.stay_online(&id).await;

        // 前 3 次都答「等批准」。等到问完第 3 次，再量它到第 4 次的间隔：
        // 逐次加倍后是 1 秒左右；固定 250ms 的话只有 0.25 到 0.35 秒。
        wait_for_asks(&asked, 3).await;
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "没放行之前不外呼"
        );
        let gap = wait_for_asks(&asked, 4).await;
        assert!(
            gap >= Duration::from_millis(800),
            "第 3、4 次只隔了 {gap:?}"
        );

        release.send_replace(true);
        let run = terminal(&backend, &id).await;
        assert_eq!(run.status, RunStatus::Succeeded, "run={run:?}");
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        backend.close().await.unwrap();
    }

    /// 观测管道回归：生命周期行 + console 行都到齐，且归属正确的节点。
    /// （跨通道乱序的尾批归属由 dispatch::resolve_dispatch 兜底，此处
    /// 钉住端到端可见性。）
    #[tokio::test]
    async fn observations_attributed_to_node_with_lifecycle_lines() {
        let root = tempfile::tempdir().unwrap();
        let backend = JournalBackend::open(root.path(), Default::default())
            .await
            .unwrap();
        let id = install(
            &backend,
            json!({
                "nodes":[{"id":"s","type":"start"},{"id":"n","type":"script","params":{"code":"for (let i=0;i<5;i++) { console.log('line', i); }\nreturn 1;"}},{"id":"e","type":"end"}],
                "edges":[{"from":"s","to":"n"},{"from":"n","to":"e"}],
            }),
        )
        .await;
        start_local(&backend, 16).await;
        let run = terminal(&backend, &id).await;
        assert_eq!(run.status, RunStatus::Succeeded, "run={run:?}");
        let store = backend.observations.as_ref().expect("observation store");
        store.flush();
        let records = store.page(&id, None, 0, 256).unwrap();
        let attributed: Vec<String> = records
            .iter()
            .map(|r| format!("{}|{}", r.line.node_id, r.line.message))
            .collect();
        assert!(
            attributed.iter().any(|m| m.starts_with("n|开始执行：脚本")),
            "缺少归属 n 的开始行：{attributed:?}"
        );
        assert!(
            attributed.iter().any(|m| m.starts_with("n|执行完成（")),
            "缺少归属 n 的完成行：{attributed:?}"
        );
        for i in 0..5 {
            assert!(
                attributed.iter().any(|m| m == &format!("n|line {i}")),
                "缺少归属 n 的 console 行 line {i}：{attributed:?}"
            );
        }
        backend.close().await.unwrap();
    }

    /// 定义物化瞬时失败后应能自动重试，不应产生额外命令。
    #[tokio::test]
    async fn transient_materialize_error_retries_without_another_command() {
        let root = tempfile::tempdir().unwrap();
        let backend = JournalBackend::open(root.path(), Default::default())
            .await
            .unwrap();
        // The definition is a BLOB reference while each executable node stays small.
        // Temporarily corrupt only its bytes: current-state queries and writer admission
        // remain available, but materialization must fail and later retry without a command.
        let id = install(
            &backend,
            json!({
                "nodes":[{"id":"s","type":"start"},{"id":"n","type":"script","params":{"code":"return 1;"}},{"id":"e","type":"end"}],
                "edges":[{"from":"s","to":"n"},{"from":"n","to":"e"}],
                "_padding": "x".repeat(128 * 1024),
            }),
        )
        .await;
        use sqlx::Row as _;
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite://{}",
            root.path().join("flow.sqlite").display()
        ))
        .await
        .unwrap();
        let row = sqlx::query(
            "SELECT output_id,chunk_index,bytes FROM value_chunks ORDER BY lsn LIMIT 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let output: String = row.get("output_id");
        let chunk: i64 = row.get("chunk_index");
        let bytes: Vec<u8> = row.get("bytes");
        sqlx::query("UPDATE value_chunks SET bytes=zeroblob(length(bytes)) WHERE output_id=? AND chunk_index=?").bind(&output).bind(chunk).execute(&pool).await.unwrap();
        start_local(&backend, 16).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            backend.state().await.unwrap().runs[&id].nodes.is_empty(),
            "unavailable-definition nodes: {:?}",
            backend.state().await.unwrap().runs[&id].nodes
        );
        sqlx::query("UPDATE value_chunks SET bytes=? WHERE output_id=? AND chunk_index=?")
            .bind(bytes)
            .bind(output)
            .bind(chunk)
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let run = terminal(&backend, &id).await;
        assert_eq!(run.status, RunStatus::Succeeded, "run={run:?}");
        backend.close().await.unwrap();
    }
}
