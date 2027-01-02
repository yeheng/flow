//! Single-coordinator decisions. SQLite atomically owns facts and current execution state.
//!
//! 本模块是 journal 的唯一权威后端：产品命令、协调循环与执行端口的记账都
//! 经过这里，把「事实、当前状态、永久回执、待处理动作」放进同一个 SQLite
//! 事务。它守护的核心不变量是「没有事实就没有决策」与「同一提交决定」——
//! 内存里的 `State` 只是已提交事实的缓存，崩溃后一律以 SQLite 为准。
//! 需要它，是因为 SQLite 单写者 + 排他锁是当前唯一的权威边界（C1/C5）：
//! 任何绕过本模块直写数据库的路径都会让状态与事实失去对应关系。
use std::collections::BTreeSet;

/// 在飞（非终态）run 状态数上限：约束主进程 run 状态内存与调度表。
/// 这是后端状态内存约束，不是协议量——协议并发面（A_max/X_max）见
/// `flow_dispatcher::execution_protocol::contract`，两者不得互相代用。
/// 执行点：`journal_commands::run_start` 与 `execution::dispatch::register_child_run`
/// （同一常量，不另写数字）。
pub const R_MAX: usize = 1000;

/// 定义缓存硬顶：正常路径靠 run 终态逐出，这里只兜底防泄漏
/// （超过即任意逐出——缓存只省磁盘读，正确性不依赖它）。
const DEFINITION_CACHE_MAX: usize = 128;
use std::path::Path;
use std::sync::{
    atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    Arc,
};

use flow_application::commit::{
    self, CommitRuntime, DurableTransition, TransitionWriter, WriteFailure,
};
use flow_domain::journal_state::{CommandRecord, State};
use flow_journal::page::CommitCursor;
use flow_journal::query::{EntityChange, Store};
use flow_journal::{Event, EventKind, Journal, JournalOptions, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex, Notify, RwLock};
use tokio_util::sync::CancellationToken;

/// 命令提交后的永久回执：`scope` + `request_id` 命中同一条已提交命令时
/// 返回同一份内容，因此调用方可以安全重试而不会重复产生副作用。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandReceipt {
    pub committed: bool,
    pub commit_cursor: CommitCursor,
    pub request_id: Option<String>,
    pub result: Value,
    pub visible: bool,
}

/// A preflight either replays the durable receipt or returns the validated
/// decision needed to stage a value outside the journal guard.
pub(crate) enum Preflight<T> {
    Replay(CommandReceipt),
    Ready(T),
}

/// 后端统一错误面：`LinkClosed` 表示执行端口断开，`Journal` 透传 journal
/// 的类型化错误（Invalid/Conflict/Limit/NotFound…），`Storage` 覆盖读侧
/// 与提交后置失败的兜底——读面与写面共享同一套错误分类，RPC 层才能把
/// 存储故障与业务拒绝区分开。
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    #[error("execution link closed: {0}")]
    LinkClosed(String),
    #[error("{0}")]
    Journal(#[from] flow_journal::Error),
    #[error("storage: {0}")]
    Storage(String),
}
impl JournalError {
    pub fn is_command_rejection(&self) -> bool {
        use flow_journal::Error::*;
        matches!(
            self,
            Self::Journal(Invalid(_) | Forbidden(_) | NotFound(_) | Limit(_) | Conflict(_))
        )
    }
}

impl From<serde_json::Error> for JournalError {
    fn from(e: serde_json::Error) -> Self {
        Self::Journal(e.into())
    }
}
type Result<T> = std::result::Result<T, JournalError>;

struct JournalWriter(Journal);

impl TransitionWriter for JournalWriter {
    type Changes = Vec<EntityChange>;
    type Values = Vec<flow_journal::value::StagedValue>;

    async fn write(
        self,
        transaction: Transaction,
        changes: Self::Changes,
        values: Self::Values,
    ) -> std::result::Result<DurableTransition, WriteFailure> {
        self.0
            .submit_prepared_values(transaction, changes, values)
            .await
            .map(|commit| DurableTransition {
                transaction: commit.transaction,
                value_prefix: commit.value_prefix,
            })
            .map_err(|error| WriteFailure {
                error,
                writer_failed: self.0.stats().failure.is_some(),
            })
    }
}

/// 校验命令身份（幂等键）的形状：scope 与 request_id 的长度上限是
/// 索引键与回执存储的预算边界，越界直接拒绝而不是截断——截断会让两个
/// 不同请求撞上同一个幂等键。
fn validate_command_identity(scope: &str, request_id: Option<&str>) -> flow_journal::Result<()> {
    if scope.is_empty()
        || scope.len() > 256
        || request_id.is_some_and(|s| s.is_empty() || s.len() > 128)
    {
        return Err(flow_journal::Error::Invalid(
            "invalid request identity".into(),
        ));
    }
    Ok(())
}

/// 写者的只读视图。事实提交仍走 [`CommitRuntime`]，这里不能 `submit`。
pub struct JournalView<'a> {
    journal: &'a Journal,
}

impl JournalView<'_> {
    pub fn id(&self) -> &str {
        self.journal.id()
    }

    pub fn root(&self) -> &Path {
        self.journal.root()
    }

    pub fn durable_lsn(&self) -> u64 {
        self.journal.durable_lsn()
    }

    pub fn stats(&self) -> flow_journal::writer::WriterStats {
        self.journal.stats()
    }
}

/// journal 权威后端：持有 writer、只读 store 与内存状态投影。
///
/// 锁序固定为 `workflow_metadata → decision → state`：`decision` 把写决策、
/// 持久化与状态发布串成一段临界区，`state` 只保护同步内存访问，任何
/// 跨 SQLite 查询或落盘等待都不得持有 `state`。
pub struct JournalBackend {
    pub(crate) debug_sessions: crate::node_debug::Sessions,
    /// 权威写者。本模块以外通过 [`Self::journal`] 读取身份和统计。
    journal: Journal,
    workflow_dispatcher: tokio::sync::OnceCell<crate::dispatcher_manager::DispatcherManager>,
    pub(crate) delivery_worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) workflow_assignment: flow_application::run_command::RunCommandService,
    pub(crate) workflow_agent: std::sync::OnceLock<crate::workflow_run::AgentRunGate>,
    pub service_ui: tokio::sync::Mutex<std::collections::BTreeMap<String, (String, String)>>,
    pub(crate) services: tokio::sync::Mutex<
        std::collections::BTreeMap<String, Arc<crate::resident_service::ResidentService>>,
    >,
    /// Plugin ids whose start is past the admission check and not yet installed.
    /// This is a std mutex so a guard can release the reservation on drop.
    pub(crate) plugin_executor_program: std::sync::RwLock<Option<std::path::PathBuf>>,
    pub(crate) custom_node_remote_manager:
        std::sync::RwLock<std::sync::Weak<crate::execution::remote::AgentManager>>,
    pub plugin_ops: std::sync::Mutex<std::collections::BTreeSet<String>>,
    plugin_ops_changed: Notify,
    /// Serialize managed plugin publication with the snapshot and commit of new runs.
    pub(crate) custom_node_catalog_lock: RwLock<()>,
    pub(crate) environment_metadata: RwLock<()>,
    pub(crate) schedule_errors: RwLock<std::collections::BTreeMap<String, String>>,
    pub environments: std::sync::OnceLock<Arc<crate::environments::EnvironmentStore>>,
    pub store: Arc<Store>,
    pub observations: Option<crate::observation::ObservationStore>,
    commits: CommitRuntime,
    // Lock order: workflow_metadata → decision → state. Never await IO with state held.
    /// Workflow mutations take the write guard before the state lock. Dependency
    /// freezing holds a read guard, so it can copy only selected versions while
    /// retaining one consistent metadata view across asynchronous value reads.
    pub(crate) workflow_metadata: RwLock<()>,
    pub(crate) execution: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// 停机收尾中：不再开始新的外部操作。只在持有决策锁时置位。
    draining: AtomicBool,
    /// 从快照恢复后等人核对（见 [`Self::freeze`]）。
    frozen: AtomicBool,
    pub(crate) execution_peak: AtomicUsize,
    /// 诊断：协调循环心跳（每轮 select 醒来自增；挂死排查用）。
    pub(crate) coordinator_ticks: AtomicU64,
    pub(crate) coordinator_last_tick_ms: AtomicI64,
    /// 物化后的 run 定义缓存：definition 随 run 钉死版本、创建后不可变，
    /// 是天然缓存键——每个 run 只物化一次（从 journal 值目录拼 chunk），
    /// 终态即逐出。调度循环每个 tick 都要用定义，不该每趟重读磁盘。
    definitions: Mutex<std::collections::HashMap<String, Arc<flow_domain::Definition>>>,
    /// 启动时安装的 `[harness.agent]` 运行配置：**新 run 快照的唯一来源**。
    /// 派发时从 `run.execution.agent` 读冻结值，不从这里现取——配置在进程
    /// 重启后修改只影响新 run，in-flight run 的重试/恢复身份不变。
    harness_agent: std::sync::OnceLock<Option<crate::custom_node_config::InstalledHarnessAgent>>,
    /// 审批等待 TTL（09 §6，`[permissions] approval_ttl_ms`）：新询问的绝对
    /// deadline = 询问时刻 + 该值；已登记的询问 deadline 随事实持久，配置
    /// 修改与重启都不刷新它（I34）。
    approval_ttl_ms: AtomicU64,
}

/// Clears a [`JournalBackend::reserve_service_start`] reservation on drop.
pub struct ServiceStartGuard {
    backend: Arc<JournalBackend>,
    id: String,
}

impl Drop for ServiceStartGuard {
    fn drop(&mut self) {
        let mut starts = self
            .backend
            .plugin_ops
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        starts.remove(&self.id);
        self.backend.plugin_ops_changed.notify_waiters();
    }
}

/// harness agent 自定义节点包的快照元数据（五元组命名别名，避免长元组类型）。
pub(crate) struct HarnessAgentMeta {
    pub id: String,
    pub version: String,
    pub ui: Option<serde_json::Value>,
    pub permissions: Option<serde_json::Value>,
    pub content_hash: Option<String>,
}

/// 审批 TTL 缺省（24h）与夹紧范围（60s..=7d）。
pub const APPROVAL_TTL_DEFAULT_MS: u64 = 24 * 60 * 60 * 1000;
const APPROVAL_TTL_RANGE_MS: (u64, u64) = (60 * 1000, 7 * 24 * 60 * 60 * 1000);

impl JournalBackend {
    pub async fn workflow_dispatcher(
        &self,
    ) -> std::result::Result<
        &crate::dispatcher_manager::DispatcherManager,
        crate::dispatcher_manager::DispatchError,
    > {
        self.workflow_dispatcher
            .get_or_try_init(|| {
                crate::dispatcher_manager::DispatcherManager::open(self.journal.root())
            })
            .await
    }

    pub fn journal(&self) -> JournalView<'_> {
        JournalView {
            journal: &self.journal,
        }
    }

    /// 把大值暂存到匿名文件。正文要等命令提交才进入事实账本。
    pub(crate) async fn prepare_json(
        &self,
        value: serde_json::Value,
        limit: usize,
    ) -> Result<flow_journal::value::PreparedValue> {
        Ok(self.journal.prepare_json(value, limit).await?)
    }

    pub async fn delete_environment(&self, id: &str, revision: u64) -> Result<()> {
        let _metadata = self.environment_metadata.write().await;
        let referenced = self
            .inspect(|state| {
                state
                    .schedules
                    .values()
                    .chain(state.webhooks.values())
                    .any(|v| v["deleted"] != true && v["environment_id"].as_str() == Some(id))
            })
            .await;
        if referenced {
            return Err(flow_journal::Error::Invalid(
                "environment is referenced by a trigger".into(),
            )
            .into());
        }
        if self
            .store
            .environment_in_use(id)
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))?
        {
            return Err(
                flow_journal::Error::Invalid("environment is referenced by a run".into()).into(),
            );
        }
        self.environments
            .get()
            .ok_or_else(|| flow_journal::Error::Invalid("environment store unavailable".into()))?
            .delete(id, revision)
            .map_err(|e| flow_journal::Error::Invalid(e).into())
    }

    /// 设置新审批的 TTL（来自 `[permissions] approval_ttl_ms`；夹紧到
    /// 60s..=7d）。`FLOW_APPROVAL_TTL_MS` 环境变量仅供测试缩短等待（夹紧
    /// 下限 1s），不进配置文件契约。
    pub fn set_approval_ttl_ms(&self, ttl_ms: u64) {
        let (low, high) = APPROVAL_TTL_RANGE_MS;
        self.approval_ttl_ms
            .store(ttl_ms.clamp(low, high), Ordering::Relaxed);
    }

    /// 当前审批 TTL（毫秒）。
    pub fn approval_ttl_ms(&self) -> u64 {
        if let Some(ms) = std::env::var("FLOW_APPROVAL_TTL_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
        {
            return ms.clamp(1000, APPROVAL_TTL_RANGE_MS.1);
        }
        self.approval_ttl_ms.load(Ordering::Relaxed)
    }
}

impl JournalBackend {
    /// 安装启动时解析的 `[harness.agent]` 配置（`start_execution` 的唯一
    /// 调用点；重复调用是编程错误，fail loud）。`None` = 未启用。
    ///
    /// 用 `OnceLock` 而不是可写字段：快照来源必须唯一，否则同一个 run
    /// 的两处 agent 配置会分叉，冻结语义随之失效。
    pub fn install_harness_agent(
        &self,
        config: Option<flow_dto::AgentRunConfig>,
    ) -> std::result::Result<(), &'static str> {
        // typed 注入（e2e/dev）：补齐自定义节点包元数据——manifest 坏时降级为
        // 无元数据（typed 值自身已过校验，快照只少冻结展示层），warn 留痕。
        let installed = match config {
            Some(run_config) => {
                let meta = crate::custom_node_config::harness_agent_manifest()
                    .ok()
                    .map(|manifest| {
                        let ui = serde_json::to_value(manifest.ui_projection()).ok();
                        let (permissions, content_hash) =
                            crate::custom_node_config::harness_agent_identity(&manifest, None);
                        (
                            manifest.package.id,
                            manifest.package.version,
                            ui,
                            permissions,
                            content_hash,
                        )
                    });
                match meta {
                    Some((plugin_id, version, ui, permissions, content_hash)) => {
                        Some(crate::custom_node_config::InstalledHarnessAgent {
                            run_config,
                            plugin_id,
                            version,
                            ui,
                            permissions,
                            content_hash,
                        })
                    }
                    None => {
                        tracing::warn!(
                            "harness agent 自定义节点包元数据补齐失败（快照将缺 UI 投影）"
                        );
                        Some(crate::custom_node_config::InstalledHarnessAgent {
                            run_config,
                            plugin_id: "harness-agent".into(),
                            version: "unknown".into(),
                            ui: None,
                            permissions: None,
                            content_hash: None,
                        })
                    }
                }
            }
            None => None,
        };
        self.install_harness_agent_package(installed)
    }

    /// resolved 形态的安装口（start_execution 走这里，无二次转换）。
    pub fn install_harness_agent_package(
        &self,
        installed: Option<crate::custom_node_config::InstalledHarnessAgent>,
    ) -> std::result::Result<(), &'static str> {
        self.harness_agent
            .set(installed)
            .map(|_| ())
            .map_err(|_| "harness agent config installed twice; startup path must call this once")
    }

    /// 新 run 快照的 agent 配置来源：未安装（旧调用路径/测试）视为未启用。
    pub(crate) fn harness_agent_config(&self) -> Option<flow_dto::AgentRunConfig> {
        self.harness_agent
            .get()
            .cloned()
            .flatten()
            .map(|installed| installed.run_config)
    }

    /// 新 run 快照冻结的自定义节点包声明元数据（U1：历史渲染自持）。
    pub(crate) fn harness_agent_meta(&self) -> Option<HarnessAgentMeta> {
        self.harness_agent
            .get()
            .cloned()
            .flatten()
            .map(|installed| HarnessAgentMeta {
                id: installed.plugin_id,
                version: installed.version,
                ui: installed.ui,
                permissions: installed.permissions,
                content_hash: installed.content_hash,
            })
    }

    /// 打开（或创建）数据目录上的权威库，并从已提交的当前行恢复内存状态。
    ///
    /// 启动只加载当前实体，不全量回放历史（ADR 0002）：回放会让启动时间
    /// 与历史长度成正比，而当前行本来就是事实的物化结果。
    pub async fn open(root: &Path, options: JournalOptions) -> Result<Arc<Self>> {
        let journal = Journal::open(root, options).await?;
        let store = Arc::new(
            Store::open(&root.join(flow_journal::sqlite::DATABASE), journal.id())
                .await
                .map_err(|e| JournalError::Storage(e.to_string()))?,
        );
        // 恢复出的 run 集合即当前的 dirty 集：启动后协调循环要先看一遍
        // 在飞 run，才能把中断的等待与派发接上。
        let state =
            crate::journal_history::load(&store, journal.id(), journal.durable_lsn()).await?;
        let backend = Arc::new(Self {
            commits: CommitRuntime::new(state),
            workflow_metadata: RwLock::new(()),
            observations: crate::observation::ObservationStore::open(
                root.join("observations"),
                Default::default(),
            )
            .ok(),
            journal,
            workflow_dispatcher: tokio::sync::OnceCell::new(),
            delivery_worker: Mutex::new(None),
            workflow_assignment: Default::default(),
            workflow_agent: std::sync::OnceLock::new(),
            store,
            execution: Mutex::new(None),
            draining: AtomicBool::new(false),
            frozen: AtomicBool::new(false),
            execution_peak: AtomicUsize::new(0),
            coordinator_ticks: AtomicU64::new(0),
            coordinator_last_tick_ms: AtomicI64::new(0),
            definitions: Mutex::new(std::collections::HashMap::new()),
            harness_agent: std::sync::OnceLock::new(),
            services: tokio::sync::Mutex::new(Default::default()),
            debug_sessions: Default::default(),
            plugin_executor_program: std::sync::RwLock::new(None),
            custom_node_remote_manager: std::sync::RwLock::default(),
            plugin_ops: std::sync::Mutex::new(std::collections::BTreeSet::new()),
            plugin_ops_changed: Notify::new(),
            custom_node_catalog_lock: RwLock::default(),
            service_ui: tokio::sync::Mutex::new(Default::default()),
            environments: std::sync::OnceLock::new(),
            environment_metadata: RwLock::new(()),
            schedule_errors: Default::default(),
            approval_ttl_ms: AtomicU64::new(APPROVAL_TTL_DEFAULT_MS),
        });
        backend.start_delivery_recovery().await?;
        Ok(backend)
    }

    /// Explicit whole-history diagnostic export. Production reads use run_snapshot,
    /// metadata queries or fact pages instead of allocating this export.
    ///
    /// Dev/诊断便捷入口：存储故障以 Err 上抛而不是 panic——这是 pub API，
    /// 一旦被 RPC 层引入，expect 就成了远程可触发的进程崩溃。
    pub async fn state(&self) -> Result<State> {
        self.full_state().await
    }

    /// 组装包含全部历史工作流与 run 的完整状态快照（诊断/导出用）。
    ///
    /// 与启动恢复的差别在于：这里把每个工作流的全部版本和每个 run 的完整
    /// 记录都拼出来，代价随历史增长，因此生产读面不得走这条路径。
    pub async fn full_state(&self) -> Result<State> {
        let _decision = self.begin_decision().await?;
        let mut state = self.inspect(Clone::clone).await;
        let upper = state.applied_lsn;
        // Explicit diagnostic export may assemble history; normal recovery and
        // command decisions retain only the two hot versions per workflow.
        for (id, workflow) in &mut state.workflows {
            if let Some(row) = self
                .store
                .get("workflow", id)
                .await
                .map_err(|e| JournalError::Storage(e.to_string()))?
                .1
            {
                *workflow = serde_json::from_value(row)?;
            }
        }
        let mut after = String::new();
        loop {
            let keys = self
                .store
                .current_keys("run", None, &after, upper, 256)
                .await
                .map_err(|e| JournalError::Storage(e.to_string()))?;
            if keys.is_empty() {
                break;
            }
            for id in &keys {
                if let Some(run) =
                    crate::journal_history::run_at(&self.store, id, upper, true).await?
                {
                    state.runs.insert(id.clone(), run);
                }
            }
            after = keys.last().unwrap().clone();
        }
        Ok(state)
    }

    pub(crate) async fn next_delegation_candidate(
        &self,
        after: &str,
        eligible: impl Fn(&flow_domain::journal_state::Run) -> bool,
    ) -> Option<flow_domain::journal_state::Run> {
        self.commits
            .next_delegation_candidate(after, eligible)
            .await
    }

    pub(crate) async fn delegation_candidates(
        &self,
        eligible: impl Fn(&flow_domain::journal_state::Run) -> bool,
    ) -> Vec<String> {
        self.commits.delegation_candidates(eligible).await
    }

    /// 读单个 run 的当前状态；内存里没有时回落到只读 store。
    pub(crate) async fn run_status(
        &self,
        id: &str,
    ) -> Result<Option<flow_domain::journal_state::RunStatus>> {
        if let Some(status) = self.inspect(|s| s.runs.get(id).map(|run| run.status)).await {
            return Ok(Some(status));
        }
        let _decision = self.begin_decision().await?;
        let upper = self.inspect(|s| s.applied_lsn).await;
        self.store
            .current_at("run", id, upper)
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))?
            .map(|v| serde_json::from_value(v["status"].clone()).map_err(JournalError::from))
            .transpose()
    }

    /// 读单个 run 的当前快照（内存优先，回落只读 store）。
    pub async fn run_snapshot(&self, id: &str) -> Result<Option<flow_domain::journal_state::Run>> {
        Ok(self.run_snapshot_with_cursor(id).await?.1)
    }

    /// 同 [`Self::run_snapshot`]，但一并返回读取所依据的 LSN 游标。
    ///
    /// 游标必须与快照同源：读面用它来定位「快照之后的新事实」，跨游标读取
    /// 会让调用方看到拼接出来的、不属于任何单一提交的状态。
    pub(crate) async fn run_snapshot_with_cursor(
        &self,
        id: &str,
    ) -> Result<(u64, Option<flow_domain::journal_state::Run>)> {
        let (upper, run) = self
            .inspect(|s| (s.applied_lsn, s.runs.get(id).cloned()))
            .await;
        if run.is_some() {
            return Ok((upper, run));
        }
        let _decision = self.begin_decision().await?;
        let upper = self.inspect(|s| s.applied_lsn).await;
        Ok((
            upper,
            crate::journal_history::run_at(&self.store, id, upper, false).await?,
        ))
    }

    /// 列出该 run 直接创建的子 run（按节点 ID 索引）。
    pub(crate) async fn run_children(
        &self,
        id: &str,
        upper: u64,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        Ok(self
            .store
            .children(id, upper)
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))?
            .into_iter()
            .collect())
    }

    /// 查某个 dispatch 的归属（run、node、attempt），用于迟到结果的归属对账。
    pub(crate) async fn dispatch_owner(
        &self,
        dispatch: &str,
    ) -> Result<Option<(String, String, u32)>> {
        let owner = self
            .store
            .dispatch_owner(dispatch)
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))?;
        owner
            .map(|owner| {
                let run = flow_domain::journal_state::string(&owner, "run_id")?;
                let node = flow_domain::journal_state::string(&owner, "node_id")?;
                // attempt 缺失或不可解析说明索引行畸形，宁可报错也不猜。
                let attempt = owner["attempt"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| JournalError::Storage("invalid indexed attempt".into()))?;
                Ok((run, node, attempt))
            })
            .transpose()
    }

    /// 确保被命令选中的 run 已载入内存状态（否则决策会看到「run 不存在」）。
    async fn load_selected(&self, id: Option<&str>) -> Result<()> {
        if let Some(id) = id {
            let missing = self.inspect(|s| !s.runs.contains_key(id)).await;
            if missing {
                let upper = self.inspect(|s| s.applied_lsn).await;
                if let Some(run) =
                    crate::journal_history::run_at(&self.store, id, upper, false).await?
                {
                    self.update_state(|s| {
                        s.runs.insert(id.into(), run);
                    })
                    .await;
                }
            }
        }
        Ok(())
    }

    /// 在状态锁保护下修改内存状态投影。
    ///
    /// 调用方必须已持有 `decision` 锁；本函数自身不落盘，持久化由后续
    /// 提交路径负责——内存先行、落盘随后是崩溃语义的关键（未提交的状态
    /// 在重启后自然消失）。
    pub(crate) async fn update_state<T>(&self, update: impl FnOnce(&mut State) -> T) -> T {
        self.commits.update_cache(update).await
    }

    /// 取得决策锁，并在权威库已不可信时 fail closed。
    ///
    /// `failure` 表示 writer 或 reducer 在提交后永久失败，`pending` 表示
    /// 某个提交任务在落盘途中被中止——两种情况下的内存状态都不再可信，
    /// 必须拒绝新决策，而不是基于可能过期的状态继续迁移。
    async fn begin_decision(&self) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        self.commits.begin().await.map_err(JournalError::Storage)
    }

    /// 历史上同时在飞的执行器数量峰值（诊断用）。
    pub fn execution_peak(&self) -> usize {
        self.execution_peak.load(Ordering::Relaxed)
    }

    /// 只读地观察当前已提交状态。
    pub(crate) async fn inspect<T>(&self, read: impl FnOnce(&State) -> T) -> T {
        self.commits.inspect(read).await
    }

    /// Finish any commit whose caller was cancelled before its receipt arrived.
    /// Workflow preflight must see that committed version before storing values.
    pub(crate) async fn inspect_committed<T>(
        &self,
        read: impl FnOnce(&State) -> flow_journal::Result<T>,
    ) -> Result<T> {
        let _decision = self.begin_decision().await?;
        Ok(self.inspect(read).await?)
    }

    /// Read a historical definition without growing the coordinator's hot state.
    pub(crate) async fn definition_version(
        &self,
        workflow: &str,
        version: Option<u64>,
    ) -> Result<Option<flow_domain::journal_state::DefinitionVersion>> {
        let _decision = self.begin_decision().await?;
        let selected = self
            .inspect(|state| {
                let metadata = state.workflows.get(workflow)?;
                let version =
                    version.or_else(|| metadata.versions.last_key_value().map(|(v, _)| *v))?;
                Some((
                    version,
                    metadata.versions.get(&version).cloned(),
                    state.applied_lsn,
                ))
            })
            .await;
        let Some((version, hit, upper)) = selected else {
            return Ok(None);
        };
        if hit.is_some() {
            return Ok(hit);
        }
        self.store
            .current_at(
                "workflow_version",
                &crate::journal_history::version_key(workflow, version)?,
                upper,
            )
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))?
            .map(serde_json::from_value)
            .transpose()
            .map_err(JournalError::from)
    }

    /// 读某个工作流的全部已发布/草稿版本（历史 UI 用）。
    pub(crate) async fn definition_versions(
        &self,
        workflow: &str,
    ) -> Result<Vec<flow_domain::journal_state::DefinitionVersion>> {
        // Store::get assembles versions in one bounded SQLite read transaction.
        // Historical UI reads must not hold the coordinator's decision lock.
        let row = self
            .store
            .get("workflow", workflow)
            .await
            .map_err(|error| match error {
                flow_journal::query::Error::ResponseTooLarge => {
                    JournalError::Journal(flow_journal::Error::Limit("RESPONSE_TOO_LARGE".into()))
                }
                other => JournalError::Storage(other.to_string()),
            })?
            .1
            .ok_or_else(|| flow_journal::Error::NotFound("workflow not found".into()))?;
        let workflow: flow_domain::journal_state::Workflow = serde_json::from_value(row)?;
        Ok(workflow.versions.into_values().rev().collect())
    }

    /// Load a definition for design-time checks or admission of a new run.
    pub(crate) async fn cached_definition(
        &self,
        run_id: &str,
        definition: &flow_journal::StoredValue,
    ) -> Result<Arc<flow_domain::Definition>> {
        self.load_cached_definition(run_id, definition, true).await
    }

    /// Load the accepted graph for an existing run. Worker admission checks
    /// whether a compatible implementation of a dynamic type is available.
    pub(crate) async fn cached_frozen_definition(
        &self,
        key: &str,
        definition: &flow_journal::StoredValue,
    ) -> Result<Arc<flow_domain::Definition>> {
        self.load_cached_definition(key, definition, false).await
    }

    async fn load_cached_definition(
        &self,
        run_id: &str,
        definition: &flow_journal::StoredValue,
        check_installed_types: bool,
    ) -> Result<Arc<flow_domain::Definition>> {
        if let Some(hit) = self.definitions.lock().await.get(run_id) {
            return Ok(hit.clone());
        }
        let root = self.journal.root().to_path_buf();
        let upper = self.journal.durable_lsn();
        let stored = definition.clone();
        let defaults = check_installed_types.then(|| self.custom_node_defaults());
        let parsed = tokio::task::spawn_blocking(move || {
            let value = flow_journal::value::materialize(
                &root,
                upper,
                &stored,
                flow_journal::MAX_LINE_BYTES,
            )?;
            let definition: flow_domain::Definition =
                serde_json::from_value(value).map_err(|error| {
                    flow_journal::Error::Invalid(format!("definition 结构不符：{error}"))
                })?;
            let dynamic = match defaults {
                Some(defaults) => {
                    crate::custom_node_registry::installed_snapshot_with_defaults(&defaults)
                        .dynamic_types()
                }
                // Previously accepted types are part of the frozen graph, independently
                // of whether a compatible worker is available for the next dispatch.
                None => definition
                    .nodes
                    .iter()
                    .filter(|node| node.kind().is_none())
                    .map(|node| node.node_type.clone())
                    .collect(),
            };
            definition
                .validate_with_dynamic(&dynamic)
                .map_err(flow_journal::Error::Invalid)?;
            Ok::<_, flow_journal::Error>(definition)
        })
        .await
        .map_err(|error| flow_journal::Error::Unavailable(error.to_string()))??;
        let parsed = Arc::new(parsed);
        let mut cache = self.definitions.lock().await;
        cache.insert(run_id.to_owned(), parsed.clone());
        while cache.len() > DEFINITION_CACHE_MAX {
            if let Some(oldest) = cache.keys().next().cloned() {
                cache.remove(&oldest);
            } else {
                break;
            }
        }
        Ok(parsed)
    }

    /// run 终态后逐出其定义缓存条目。
    pub(crate) async fn evict_definition(&self, run_id: &str) {
        self.definitions.lock().await.remove(run_id);
    }
    /// 为某个 run 提交一条内部事实（协调器专用路径，无命令回执）。
    pub(crate) async fn internal_for_run<T>(
        &self,
        id: &str,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, T)>,
    ) -> Result<T> {
        self.internal_selected(Some(id), None, decide).await
    }

    /// 提交一条内部事实（不针对特定 run）。
    pub(crate) async fn internal<T>(
        &self,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, T)>,
    ) -> Result<T> {
        self.internal_selected(None, None, decide).await
    }

    /// 提交一条内部事实，并附带一个待发布的业务值（与事实同事务落盘）。
    pub(crate) async fn internal_for_run_with_value<T>(
        &self,
        id: &str,
        value: Option<flow_journal::value::PreparedValue>,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, T)>,
    ) -> Result<T> {
        self.internal_selected(Some(id), value, decide).await
    }

    /// 内部事实的提交路径：决策 → 提交 → 发布状态。
    ///
    /// 关键顺序：`decide` 在状态锁下算出事件，`trim` 立即裁剪热状态，
    /// 随后才把事件与正文一起提交。未提交的事实与状态在崩溃后自然消失，
    /// 这正是「内存先行、落盘随后」想要的崩溃语义。
    async fn internal_selected<T>(
        &self,
        selected: Option<&str>,
        value: Option<flow_journal::value::PreparedValue>,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, T)>,
    ) -> Result<T> {
        let guard = self.begin_decision().await?;
        self.load_selected(selected).await?;
        let decision = self
            .update_state(|state| {
                let result = decide(state);
                commit::trim_hot_state(state);
                result
            })
            .await;
        let (mut events, result) = decision?;
        if !events.is_empty() {
            let values: Vec<_> = value
                .and_then(|value| value.into_staged())
                .into_iter()
                .collect();
            // 值发布事件必须排在最前：reducer 只有先看到 ValuePublished，
            // 才能把后续引用它的事件还原出来。
            for value in &values {
                events.insert(0, value.publication()?);
            }
            self.commit_values(guard, events, values).await?;
        }
        Ok(result)
    }

    /// The decision and conflicting command are serialized until durability and reducer apply.
    /// Facts, current state and permanent receipts share one SQLite commit.
    pub async fn command(
        &self,
        scope: &str,
        request_id: Option<&str>,
        request: &Value,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, Value)>,
    ) -> Result<CommandReceipt> {
        self.command_selected(scope, request_id, request, None, Vec::new(), decide)
            .await
    }
    /// 针对某个 run 的命令提交（会先把该 run 载入内存再决策）。
    pub(crate) async fn command_for_run(
        &self,
        run_id: &str,
        scope: &str,
        request_id: Option<&str>,
        request: &Value,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, Value)>,
    ) -> Result<CommandReceipt> {
        self.command_selected(scope, request_id, request, Some(run_id), Vec::new(), decide)
            .await
    }
    /// 带业务值的命令提交：值与事实同事务落盘，不会出现「事实已提交、
    /// 正文未发布」的中间态。
    pub(crate) async fn command_with_value(
        &self,
        scope: &str,
        request_id: Option<&str>,
        request: &Value,
        selected: Option<&str>,
        value: flow_journal::value::PreparedValue,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, Value)>,
    ) -> Result<CommandReceipt> {
        self.command_selected(scope, request_id, request, selected, vec![value], decide)
            .await
    }
    /// 所有产品命令的共同入口：幂等校验 → 决策 → 事实 + 回执 + 正文同事务提交。
    ///
    /// 幂等语义由 `scope` + `request_id` + 请求指纹三者共同定义：命中已有
    /// 回执且指纹相同则原样返回；指纹不同则报 Conflict——同一身份携带不同
    /// 参数说明调用方有 bug，静默挑一个结果比报错危险。
    pub(crate) async fn command_selected(
        &self,
        scope: &str,
        request_id: Option<&str>,
        request: &Value,
        selected: Option<&str>,
        values: Vec<flow_journal::value::PreparedValue>,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, Value)>,
    ) -> Result<CommandReceipt> {
        self.commit_command(scope, request_id, request, selected, values, None, decide)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_command(
        &self,
        scope: &str,
        request_id: Option<&str>,
        request: &Value,
        selected: Option<&str>,
        values: Vec<flow_journal::value::PreparedValue>,
        delivery: Option<crate::dispatcher_manager::Delivery>,
        decide: impl FnOnce(&State) -> flow_journal::Result<(Vec<Event>, Value)>,
    ) -> Result<CommandReceipt> {
        validate_command_identity(scope, request_id)?;
        // 指纹预算取 9 MiB：略大于单条值的 8 MiB 上限，保证大输入也能
        // 参与幂等比较，而不是因为超预算而跳过去重。
        let fingerprint = flow_journal::codec::fingerprint(request, 9 * 1024 * 1024)?;
        let guard = self.begin_decision().await?;
        if let Some(id) = request_id {
            if let Some(original) = self.command_record(scope, id).await? {
                if original.fingerprint != fingerprint {
                    return Err(flow_journal::Error::Conflict(
                        "same request identity with different arguments".into(),
                    )
                    .into());
                }
                return self.visible(self.receipt(&original)).await;
            }
        }
        self.load_selected(selected).await?;
        crate::journal_history::prepare_command(self, scope, request).await?;
        let decision = self
            .update_state(|state| {
                let result = decide(state);
                commit::trim_hot_state(state);
                result
            })
            .await;
        let (mut events, result) = decision?;
        // 回执正文必须能内联进一行事务，超限就报错而不是让提交在写者侧失败。
        flow_journal::codec::bounded_json(&result, flow_journal::INLINE_BYTES)?;
        let record = CommandRecord {
            scope: scope.into(),
            request_id: request_id.map(str::to_owned),
            fingerprint,
            result,
            lsn: 0,
        };
        let mut payload = serde_json::to_value(&record)?;
        // Delivery belongs to the durable fact, never the public receipt.
        if let Some(delivery) = delivery {
            payload["delivery"] = serde_json::to_value(delivery)?;
        }
        events.push(Event::new(EventKind::Command, payload));
        let values: Vec<_> = values
            .into_iter()
            .filter_map(|value| value.into_staged())
            .collect();
        // 值发布排在最前，与 internal_selected 保持同一条 reducer 约定。
        for value in &values {
            events.insert(0, value.publication()?);
        }
        let commit = self.commit_values(guard, events, values).await?;
        let mut receipt = self.receipt(&record);
        receipt.commit_cursor.lsn = commit;
        self.visible(receipt).await
    }

    /// 直接追加原始事实（离线导入与维护路径）。
    ///
    /// 走的是与命令完全相同的提交协议，因此离线维护写入的事实同样受
    /// 「事实 → 当前行」同一提交约束，不能绕过投影。
    pub async fn append(&self, events: Vec<Event>) -> Result<u64> {
        // Raw metadata facts (offline import/maintenance) obey the same ordering.
        let _metadata = if events.iter().any(|e| {
            matches!(
                e.kind,
                EventKind::WorkflowCreated
                    | EventKind::WorkflowUpdated
                    | EventKind::WorkflowPublished
                    | EventKind::WorkflowDeleted
            )
        }) {
            Some(self.workflow_metadata.write().await)
        } else {
            None
        };
        let guard = self.begin_decision().await?;
        if let [event] = events.as_slice() {
            if event.audit_seq > 0 {
                // 审计事件按身份幂等：同一审计身份且内容一致时直接返回原
                // 回执，内容不同则报冲突——审计行是永久回执，不能被改写。
                let (_, original) = self
                    .store
                    .get("audit", &audit_key(event)?)
                    .await
                    .map_err(|e| JournalError::Storage(e.to_string()))?;
                if let Some(original) = original {
                    let incoming = flow_journal::codec::digest(&flow_journal::codec::bounded_json(
                        event,
                        flow_journal::MAX_LINE_BYTES,
                    )?);
                    if original["digest"].as_str() != Some(incoming.as_str()) {
                        return Err(flow_journal::Error::Conflict(
                            "same audit identity with different content".into(),
                        )
                        .into());
                    }
                    return original["lsn"]
                        .as_str()
                        .and_then(|s| s.parse().ok())
                        .ok_or_else(|| {
                            JournalError::Storage("invalid original audit receipt".into())
                        });
                }
            }
        }
        self.commit_values(guard, events, Vec::new()).await
    }

    /// 把一条字节流写成正文并返回其引用（分块落盘后发布 ValuePublished）。
    pub async fn store_stream(
        &self,
        input: &mut (impl tokio::io::AsyncRead + Unpin),
        codec: flow_journal::value::ValueCodec,
    ) -> Result<flow_journal::ValueRef> {
        flow_journal::value::store_stream_using(self.journal.id(), input, codec, |event| async {
            self.append(vec![event]).await.map(|_| ())
        })
        .await
    }

    /// 按大小选择内联或落盘：超过内联上限的值走正文分块，避免撑爆事务行。
    pub async fn store_json(
        &self,
        value: Value,
        limit: usize,
    ) -> Result<flow_journal::StoredValue> {
        let bytes = flow_journal::codec::bounded_json(&value, limit)?;
        if bytes.len() <= flow_journal::INLINE_BYTES {
            return Ok(flow_journal::StoredValue::Inline(value));
        }
        Ok(flow_journal::StoredValue::Ref(
            self.store_stream(&mut bytes.as_slice(), flow_journal::value::ValueCodec::Json)
                .await?,
        ))
    }

    /// 查一条已提交命令的永久回执（内存优先，回落只读 store）。
    async fn command_record(&self, scope: &str, id: &str) -> Result<Option<CommandRecord>> {
        if let Some(record) = self.inspect(|s| s.command_record(scope, id).cloned()).await {
            return Ok(Some(record));
        }
        let value = self
            .store
            .get(
                "command",
                &flow_domain::journal_state::command_key(scope, id),
            )
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))?
            .1;
        value
            .map(serde_json::from_value)
            .transpose()
            .map_err(JournalError::from)
    }

    /// Preview against committed state and use the same single writer for the whole transition.
    async fn commit_values(
        &self,
        decision: tokio::sync::OwnedMutexGuard<()>,
        events: Vec<Event>,
        values: Vec<flow_journal::value::StagedValue>,
    ) -> Result<u64> {
        let upper = self.inspect(|s| s.applied_lsn).await;
        let chunks = values.iter().map(|value| value.chunk_count()).sum();
        let tx = commit::transaction(self.journal.id(), upper, chunks, events)?;
        crate::journal_history::prepare(self, &tx).await?;
        let mut transactions = Vec::new();
        for value in &values {
            transactions.extend(value.prefix(upper + transactions.len() as u64 + 1));
        }
        transactions.push(tx.clone());
        let rows = self
            .commits
            .preview(&transactions, |next| {
                crate::journal_history::index_rows(next, &tx)
            })
            .await?;
        self.commits
            .persist(
                decision,
                JournalWriter(self.journal.clone()),
                tx,
                rows,
                values,
            )
            .await
            .map_err(|error| match error {
                commit::CommitError::Facts(error) => error.into(),
                commit::CommitError::Task(error) => JournalError::Storage(error.to_string()),
            })
    }

    /// 由已提交的命令记录构造回执（`visible` 由调用方按可见性设置）。
    fn receipt(&self, record: &CommandRecord) -> CommandReceipt {
        CommandReceipt {
            committed: true,
            commit_cursor: CommitCursor {
                journal_id: self.journal.id().into(),
                lsn: record.lsn,
            },
            request_id: record.request_id.clone(),
            result: record.result.clone(),
            visible: false,
        }
    }

    /// 标记回执可见：当前行与回执在同一次 COMMIT 里可见，没有投影追赶窗口。
    async fn visible(&self, mut receipt: CommandReceipt) -> Result<CommandReceipt> {
        // The current rows and receipt became visible at the same COMMIT as their facts.
        receipt.visible = true;
        Ok(receipt)
    }

    /// 按 scope + request_id 查历史命令回执（供不确定交付后的重试核对）。
    pub async fn command_status(
        &self,
        scope: &str,
        request_id: &str,
    ) -> Result<Option<CommandReceipt>> {
        let _decision = self.begin_decision().await?;
        let receipt = self
            .command_record(scope, request_id)
            .await?
            .map(|r| self.receipt(&r));
        let Some(mut receipt) = receipt else {
            return Ok(None);
        };
        // 可见性以已应用 LSN 为准：回执已写入但状态尚未应用时不能对外
        // 声称「已可见」。
        receipt.visible = self
            .store
            .applied_lsn()
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))?
            >= receipt.commit_cursor.lsn;
        Ok(Some(receipt))
    }

    /// 幂等前置检查（含业务指纹校验）：命中已提交命令返回回执，调用方
    /// 据此跳过输入值的重复 store；同身份不同参数 → Conflict（与 command()
    /// 内部去重同一语义，重试路径不得绕过指纹校验）。
    pub async fn deduped_command(
        &self,
        scope: &str,
        request_id: Option<&str>,
        request: &Value,
    ) -> Result<Option<CommandReceipt>> {
        if request_id.is_none() {
            validate_command_identity(scope, request_id)?;
            return Ok(None);
        }
        Ok(
            match self
                .preflight_command(scope, request_id, request, None, |_| Ok(()))
                .await?
            {
                Preflight::Replay(receipt) => Some(receipt),
                Preflight::Ready(()) => None,
            },
        )
    }

    /// Check permanent receipts and current state under the decision guard. A concurrent
    /// duplicate must return its receipt before checking a now-terminal state.
    pub(crate) async fn preflight_command<T>(
        &self,
        scope: &str,
        request_id: Option<&str>,
        request: &Value,
        selected: Option<&str>,
        validate: impl FnOnce(&State) -> flow_journal::Result<T>,
    ) -> Result<Preflight<T>> {
        validate_command_identity(scope, request_id)?;
        let fingerprint = flow_journal::codec::fingerprint(request, 9 * 1024 * 1024)?;
        let _decision = self.begin_decision().await?;
        if let Some(id) = request_id {
            if let Some(original) = self.command_record(scope, id).await? {
                if original.fingerprint != fingerprint {
                    return Err(flow_journal::Error::Conflict(
                        "same request identity with different arguments".into(),
                    )
                    .into());
                }
                return Ok(Preflight::Replay(
                    self.visible(self.receipt(&original)).await?,
                ));
            }
        }
        self.load_selected(selected).await?;
        let target = self
            .update_state(|state| {
                let result = validate(state);
                commit::trim_hot_state(state);
                result
            })
            .await?;
        Ok(Preflight::Ready(target))
    }
    pub fn accepts_services(&self) -> bool {
        !self.cancellation().is_cancelled()
    }

    /// Reserve one in-flight start for `id`. The reservation clears when the guard drops.
    pub fn reserve_service_start(
        self: &Arc<Self>,
        id: &str,
    ) -> std::result::Result<ServiceStartGuard, &'static str> {
        self.reserve_custom_node_operation(id).map_err(|error| {
            if error == "custom-node operation in progress" {
                "service start already in progress"
            } else {
                error
            }
        })
    }
    pub fn reserve_custom_node_operation(
        self: &Arc<Self>,
        id: &str,
    ) -> std::result::Result<ServiceStartGuard, &'static str> {
        let mut operations = self.plugin_ops.lock().unwrap_or_else(|p| p.into_inner());
        if !self.accepts_services() {
            return Err("host is shutting down");
        }
        if !operations.insert(id.into()) {
            return Err("custom-node operation in progress");
        }
        Ok(ServiceStartGuard {
            backend: self.clone(),
            id: id.into(),
        })
    }
    async fn drain_custom_node_operations(&self) {
        loop {
            let notified = self.plugin_ops_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self
                .plugin_ops
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty()
            {
                return;
            }
            notified.await;
        }
    }
    /// 计划内停机的第一步：不再开始新的外部操作，等已经发出去的跑完，最多等 `grace`。
    ///
    /// 已授权的操作一旦被打断，重启后只能转人工裁决；其余步骤重启后都能从已提交
    /// 事实接着跑，不必等。返回后仍须调用 [`Self::close`]。
    pub async fn drain_execution(&self, grace: std::time::Duration) {
        {
            // 授权在决策锁内检查这个标志：拿到锁以后就不会再有新的授权提交。
            let _decision = self.commits.quiesce().await;
            self.draining.store(true, Ordering::Relaxed);
        }
        self.execution_notification().notify_one();
        let mut execution = self.execution.lock().await;
        let Some(coordinator) = execution.as_mut() else {
            return;
        };
        if tokio::time::timeout(grace, coordinator).await.is_ok() {
            *execution = None;
        }
    }

    /// 是否正在为停机收尾（见 [`Self::drain_execution`]）。
    pub fn draining(&self) -> bool {
        self.draining.load(Ordering::Relaxed)
    }

    /// 从快照恢复后先冻结：各入口只放行查看和取消，直到进程重启。
    ///
    /// 快照之后的授权和外部操作没有记录，照常运行会把它们再做一遍，得先由人核对。
    /// 触发过的定时时刻同样没有记录，所以一并作废，放行后不补跑。调用方不得再启动执行。
    pub async fn freeze(&self) -> Result<()> {
        self.frozen.store(true, Ordering::Relaxed);
        self.hold_restored_runs().await?;
        self.restart_schedules().await
    }

    /// 是否冻结（见 [`Self::freeze`]）。
    pub fn frozen(&self) -> bool {
        self.frozen.load(Ordering::Relaxed)
    }

    /// 关闭后端：停协调循环、等待在途执行会话回收、再关闭写者与读侧。
    ///
    /// 顺序不可颠倒：必须先让执行端口停下并回收子进程，再关写者——
    /// 反过来会让执行器在权威库关闭后仍尝试写入。
    pub async fn close(&self) -> Result<()> {
        self.cancellation().cancel();
        if let Some(task) = self.delivery_worker.lock().await.take() {
            let _ = task.await;
        }
        self.drain_custom_node_operations().await;
        let services = std::mem::take(&mut *self.services.lock().await);
        for (_, service) in services {
            service.shutdown().await;
        }
        self.service_ui.lock().await.clear();
        if let Some(task) = self.execution.lock().await.take() {
            let _ = task.await;
        }
        // 取决策锁确保没有提交在途，然后读出永久失败原因（如有）。
        let _decision = self.commits.quiesce().await;
        let failure = self.commits.failure().await;
        let closed = self.journal.close().await;
        self.store.close().await;
        if let Some(error) = failure {
            return Err(JournalError::Storage(error));
        }
        closed?;
        Ok(())
    }

    /// 对 SQLite 做一次 WAL checkpoint（离线维护用）。
    pub async fn checkpoint(&self) -> Result<()> {
        let root = self.journal.root().to_path_buf();
        tokio::task::spawn_blocking(move || flow_journal::maintenance::checkpoint(&root))
            .await
            .map_err(|e| JournalError::Storage(e.to_string()))??;
        Ok(())
    }

    /// 停机信号：权威库不可信时会被取消，协调循环随即退出。
    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.commits.cancellation()
    }

    /// 状态变更通知（提交完成或协调器需要重新调度时唤醒）。
    pub(crate) fn execution_notification(&self) -> Arc<Notify> {
        self.commits.notify_execution()
    }

    /// 订阅提交完成事件（每次成功提交后发一次）。
    pub(crate) fn subscribe_commits(&self) -> tokio::sync::watch::Receiver<()> {
        self.commits.subscribe()
    }

    /// 取走需要重新调度的 run 集合（协调循环每轮取一次）。
    pub(crate) async fn take_dirty_runs(&self) -> Vec<String> {
        self.commits.take_dirty_runs().await
    }

    /// 把一个非终态 run 标记为待重新调度。
    pub(crate) async fn defer_run(&self, id: String) {
        self.commits.defer_runs(std::iter::once(id)).await;
    }

    /// 批量把非终态 run 标记为待重新调度。
    pub(crate) async fn defer_runs(&self, ids: Vec<String>) {
        self.commits.defer_runs(ids).await;
    }

    /// 诊断快照：挂死排查用（零日志冻结时看内部游标、队列与等待者）。
    ///
    /// 字段刻意保持诊断语义而非业务语义：`applied_lsn` 与 `durable_lsn`
    /// 的差距直接指向「已提交但未应用」的裂缝。
    pub async fn diagnostics(&self) -> serde_json::Value {
        let (
            applied_lsn,
            resident_runs,
            resident_waiting_nodes,
            resident_definition_versions,
            resident_attempts,
            cached_publications,
            pending,
            dirty_count,
            dirty,
        ) = self
            .commits
            .diagnostics(|state, pending, dirty_runs| {
                let resident_waiting_nodes = state
                    .runs
                    .values()
                    .flat_map(|run| run.nodes.values())
                    .filter(|node| node.status == flow_domain::journal_state::NodeStatus::Waiting)
                    .count();
                let resident_definition_versions: usize = state
                    .workflows
                    .values()
                    .map(|workflow| workflow.versions.len())
                    .sum();
                let resident_attempts: usize = state
                    .runs
                    .values()
                    .flat_map(|run| run.nodes.values())
                    .map(|node| node.attempts.len())
                    .sum();
                (
                    state.applied_lsn,
                    state.runs.len(),
                    resident_waiting_nodes,
                    resident_definition_versions,
                    resident_attempts,
                    state.values.cached_publications(),
                    pending,
                    dirty_runs.len(),
                    dirty_runs.iter().take(256).cloned().collect::<Vec<_>>(),
                )
            })
            .await;
        let stats = self.journal.stats();
        let delivery = match self.workflow_dispatcher.get() {
            Some(manager) => manager
                .delivery_diagnostics()
                .await
                .unwrap_or_else(|_| serde_json::json!({"unavailable":true})),
            None => Value::Null,
        };
        serde_json::json!({
            "workflow_delivery":delivery,
            "applied_lsn": applied_lsn,
            "resident_definition_versions": resident_definition_versions,
            "resident_waiting_nodes": resident_waiting_nodes,
            "resident_runs":resident_runs,"resident_attempts":resident_attempts,"cached_publications":cached_publications,
            "projected_lsn": stats.durable_lsn,
            "durable_lsn": stats.durable_lsn,
            "writer_failure": stats.failure,
            "commit_pending": pending,
            "peak_queued_requests": stats.peak_queued_requests,
            "dirty_runs": dirty,
            "dirty_run_count": dirty_count,
            "projection_error": Option::<String>::None,
            "executor_peak": self.execution_peak(),
            "coordinator_ticks": self.coordinator_ticks.load(Ordering::Relaxed),
            "coordinator_last_tick_ms": self.coordinator_last_tick_ms.load(Ordering::Relaxed),
            "now_ms": chrono::Utc::now().timestamp_millis(),
        })
    }
}

/// 审计事件的索引键：run + node + dispatch + audit_seq。
///
/// 四个字段缺一不可——同一节点的不同尝试必须落到不同的审计行上，
/// 否则后一次尝试的证据会覆盖前一次。
fn audit_key(event: &Event) -> flow_journal::Result<String> {
    let run = event
        .run_id
        .as_deref()
        .ok_or_else(|| flow_journal::Error::Invalid("audit missing run".into()))?;
    let node = event
        .node_id
        .as_deref()
        .or_else(|| event.payload["node_id"].as_str())
        .ok_or_else(|| flow_journal::Error::Invalid("audit missing node".into()))?;
    let dispatch = event
        .dispatch_id
        .as_deref()
        .ok_or_else(|| flow_journal::Error::Invalid("audit missing dispatch".into()))?;
    Ok(serde_json::to_string(&(
        run,
        node,
        dispatch,
        event.audit_seq,
    ))?)
}

#[cfg(test)]
mod tests;

/// 审计事件投影出的永久回执行：只保存内容摘要与 LSN，不复制累积历史。
pub(crate) fn audit_rows(tx: &Transaction) -> flow_journal::Result<Vec<EntityChange>> {
    tx.events.iter().filter(|event| event.audit_seq > 0).map(|event| {
        Ok(EntityChange { kind: flow_journal::sqlite::EntityKind::Audit, key: audit_key(event)?, value: Some(serde_json::json!({
            "digest": flow_journal::codec::digest(&flow_journal::codec::bounded_json(event, flow_journal::MAX_LINE_BYTES)?),
            "lsn": tx.lsn.to_string(),
        })) })
    }).collect()
}

/// run 的当前行内容（产品面读的是摘要，不是完整执行历史）。
fn run_row(run: &flow_domain::journal_state::Run) -> flow_journal::Result<Value> {
    Ok(serde_json::to_value(run.summary())?)
}

/// 把一个事务涉及的事件翻译成要写入 `current_entities` 的行。
///
/// 只写「受影响实体」而不是全量重写：事务行必须与事实一一对应，
/// 否则投影检查（`projection_check`）就无法证明当前行可由事实重放得到。
pub(crate) fn project_rows(
    state: &State,
    tx: &Transaction,
) -> flow_journal::Result<Vec<EntityChange>> {
    let mut keys = BTreeSet::new();
    for e in &tx.events {
        if let Some(id) = &e.run_id {
            // Audit payloads update the permanent receipt index, not the product run row.
            if !e.is_audit_only() {
                keys.insert(("run", id.clone()));
                if e.kind == EventKind::RunStarted {
                    // run 启动时一次性铺开全部节点行，之后的节点事件只需
                    // 更新自己那一行。
                    if let Some(run) = state.runs.get(id) {
                        for node_id in run.nodes.keys() {
                            keys.insert(("run_node", serde_json::to_string(&(id, node_id))?));
                        }
                    }
                } else if let Some(node_id) = e
                    .node_id
                    .as_deref()
                    .or_else(|| e.payload["node_id"].as_str())
                {
                    keys.insert(("run_node", serde_json::to_string(&(id, node_id))?));
                }
            }
        }
        if let (Some(run), Some(node), Some(dispatch)) = (
            e.run_id.as_deref(),
            e.node_id
                .as_deref()
                .or_else(|| e.payload["node_id"].as_str()),
            e.dispatch_id.as_deref(),
        ) {
            keys.insert((
                "run_attempt",
                serde_json::to_string(&(run, node, dispatch))?,
            ));
        }
        if e.run_seq > 0 {
            if let Some(id) = &e.run_id {
                keys.insert(("run", id.clone()));
            }
        }
        match e.kind {
            EventKind::LegacyImport => {
                keys.insert((
                    "legacy",
                    flow_domain::journal_state::string(&e.payload, "key")?,
                ));
            }
            EventKind::WorkflowCreated
            | EventKind::WorkflowUpdated
            | EventKind::WorkflowPublished
            | EventKind::WorkflowDeleted => {
                if let Some(id) = e.payload["workflow_id"].as_str() {
                    keys.insert(("workflow", id.into()));
                    let version = match e.kind {
                        EventKind::WorkflowUpdated => e.payload["version"]["version"].as_u64(),
                        EventKind::WorkflowPublished => {
                            Some(flow_domain::journal_state::number(&e.payload, "version")?)
                        }
                        _ => None,
                    };
                    if let Some(version) = version {
                        keys.insert((
                            "workflow_version",
                            // 版本号补零到 20 位：索引键按字典序排序，
                            // 补零后字典序即数值序。
                            serde_json::to_string(&(id, format!("{version:020}")))?,
                        ));
                    }
                }
            }
            EventKind::ScheduleChanged => {
                keys.insert((
                    "schedule",
                    flow_domain::journal_state::string(&e.payload, "id")?,
                ));
            }
            EventKind::WebhookChanged => {
                keys.insert((
                    "webhook",
                    flow_domain::journal_state::string(&e.payload, "token")?,
                ));
            }
            EventKind::TemplateChanged => {
                keys.insert((
                    "template",
                    flow_domain::journal_state::string(&e.payload, "id")?,
                ));
            }
            _ => {}
        }
    }
    keys.into_iter()
        .map(|(kind, key)| {
            // 每行的值都从「已应用本次事务后的 state」现取，保证写入的
            // 当前行与事实严格对应，而不是用事件载荷反推。
            let value = match kind {
                "run" => state.runs.get(&key).map(run_row).transpose()?,
                "run_node" => {
                    let (run_id, node_id): (String, String) = serde_json::from_str(&key)?;
                    state
                        .runs
                        .get(&run_id)
                        .and_then(|r| r.nodes.get(&node_id))
                        .map(|node| {
                            serde_json::to_value(node.summary())
                        })
                        .transpose()?
                }
                "run_attempt" => {
                    let (run, node, dispatch): (String, String, String) =
                        serde_json::from_str(&key)?;
                    state
                        .runs
                        .get(&run)
                        .and_then(|r| r.nodes.get(&node))
                        .and_then(|n| n.attempts.get(&dispatch))
                        .map(serde_json::to_value)
                        .transpose()?
                }
                "workflow" => state.workflows.get(&key).map(|workflow| {
                    let mut summary=serde_json::json!({"workflow_id":workflow.workflow_id,"name":workflow.name,"created_at":workflow.created_at,"versions":{}});
                    summary["deleted"]=serde_json::json!(workflow.deleted);
                    summary["latest_version"]=serde_json::json!(workflow.versions.last_key_value().map_or(0,|(v,_)|*v));
                    summary["published_version"]=serde_json::json!(workflow.versions.iter().rev().find(|(_,v)|v.published).map(|(v,_)|*v));
                    summary
                }),
                "workflow_version" => {
                    let (id,version):(String,String)=serde_json::from_str(&key)?;
                    let version=version.parse::<u64>().map_err(|_|flow_journal::Error::Invalid("invalid version key".into()))?;
                    state.workflows.get(&id).and_then(|w|w.versions.get(&version)).map(serde_json::to_value).transpose()?
                },
                "schedule" => state.schedules.get(&key).cloned(),
                "webhook" => state.webhooks.get(&key).cloned(),
                "template" => state.templates.get(&key).cloned(),
                "legacy" => state.legacy.get(&key).cloned(),
                _ => return Err(flow_journal::Error::Invalid(format!("unknown projected entity kind: {kind}"))),
            };
            Ok(EntityChange {
                kind: flow_journal::sqlite::EntityKind::parse(kind)?,
                key,
                value,
            })
        })
        .collect()
}

#[cfg(test)]
mod plugin_operation_tests {
    use super::*;
    #[tokio::test]
    async fn close_drains_owned_operations_and_rejects_new_reservations() {
        let dir = flow_test_support::io::TempDir::new("plugin-operations");
        let backend = JournalBackend::open(dir.path(), Default::default())
            .await
            .unwrap();
        let operation = backend.reserve_custom_node_operation("example").unwrap();
        assert_eq!(
            backend.reserve_service_start("example").err(),
            Some("service start already in progress")
        );
        assert_eq!(
            backend.reserve_custom_node_operation("example").err(),
            Some("custom-node operation in progress")
        );
        let another = backend.reserve_custom_node_operation("another").unwrap();
        drop(another);
        let closing = backend.clone();
        let mut close = tokio::spawn(async move { closing.close().await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut close)
                .await
                .is_err()
        );
        assert_eq!(
            backend.reserve_service_start("new").err(),
            Some("host is shutting down")
        );
        drop(operation);
        tokio::time::timeout(std::time::Duration::from_secs(2), close)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
