//! Durable registration and admission of agents that execute complete workflows.

use std::{collections::HashMap, path::Path, time::Duration};

use crate::workflow_agent_control::{
    valid_digest, valid_name, valid_tag, AgentInvitation, AgentReport, AgentState, AgentView,
    Enrollment, ExecutionPolicyView, OfflinePolicyView, AGENT_ONLINE_SECS,
};
use crate::{
    journal::JournalBackend,
    workflow_run::{RunBundle, MAX_BUNDLE_BYTES},
};
use sha2::{Digest, Sha256};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
    Row, SqlitePool,
};

const INVITATION_MS: i64 = 15 * 60 * 1000;
pub(crate) const MAX_OFFLINE_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("unknown workflow agent")]
    NotFound,
    #[error("invalid or revoked workflow agent credential")]
    Unauthorized,
    #[error("{0}")]
    Conflict(&'static str),
    #[error("workflow operation is awaiting master approval")]
    ApprovalPending,
    #[error("workflow agent store: {0}")]
    Storage(#[from] sqlx::Error),
    #[error("workflow agent record: {0}")]
    Json(#[from] serde_json::Error),
    #[error("workflow agent journal: {0}")]
    Journal(#[from] crate::journal::JournalError),
    #[error("cannot generate workflow agent credential")]
    Entropy,
}

type Result<T> = std::result::Result<T, DispatchError>;

mod assignment;
mod authorization;
mod delivery;
mod progress;
pub(crate) use delivery::Delivery;

pub struct DispatcherManager {
    pool: SqlitePool,
    // Limit bundle preparation to one export per Master, independent of
    // command routing. Always acquire this before workflow_assignment.
    pickup_gate: tokio::sync::Mutex<()>,
    // Set before the commit await and reset only after durable projection.
    // Access serialized by workflow_assignment, including cancellation recovery.
    delivery_dirty: std::sync::atomic::AtomicBool,
}

// Commands belong to a root Run, even while there is no eligible assignment.
async fn migrate_workflow_commands(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await?;
    let legacy: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('workflow_commands')
                       WHERE name = 'assignment_id')",
    )
    .fetch_one(&mut *tx)
    .await?;
    if legacy {
        sqlx::query("ALTER TABLE workflow_commands RENAME TO workflow_commands_legacy")
            .execute(&mut *tx)
            .await?;
    }
    // acknowledged: 0 pending, 1 Agent ACK (possibly rejected), 2 terminal without ACK.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS workflow_commands (
             position INTEGER PRIMARY KEY AUTOINCREMENT,
             command_id TEXT NOT NULL UNIQUE,
             root_run_id TEXT NOT NULL,
             run_id TEXT NOT NULL,
             request_key TEXT NOT NULL,
             command TEXT NOT NULL,
             acknowledged INTEGER NOT NULL DEFAULT 0,
             error TEXT,
             UNIQUE (run_id, request_key)
         )",
    )
    .execute(&mut *tx)
    .await?;
    if legacy {
        sqlx::query(
            "INSERT INTO workflow_commands
                 (position, command_id, root_run_id, run_id, request_key, command, acknowledged, error)
             SELECT c.position, c.command_id, a.run_id, c.run_id, c.request_key,
                    c.command, c.acknowledged, c.error
             FROM workflow_commands_legacy c JOIN workflow_assignments a USING (assignment_id)",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("DROP TABLE workflow_commands_legacy")
            .execute(&mut *tx)
            .await?;
    }
    // Older agents acknowledged cancellation even when their local commit failed.
    sqlx::query("UPDATE workflow_commands SET acknowledged=0
                 WHERE acknowledged=1 AND error IS NOT NULL AND json_extract(command,'$.kind')='cancel'
                   AND root_run_id IN (SELECT run_id FROM workflow_assignments WHERE finished=0)")
        .execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

impl DispatcherManager {
    pub async fn open(root: &Path) -> Result<Self> {
        let path = root.join(flow_journal::maintenance::WORKFLOW_DISPATCH_DATABASE);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(&path)
                .map_err(sqlx::Error::Io)?;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(sqlx::Error::Io)?;
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_agents (
                agent_id TEXT PRIMARY KEY,
                state TEXT NOT NULL CHECK (state IN ('pending', 'active', 'draining', 'removed')),
                labels TEXT NOT NULL,
                slot_limit INTEGER NOT NULL CHECK (slot_limit BETWEEN 1 AND 256),
                invite_hash TEXT,
                invite_until_ms INTEGER,
                credential_hash TEXT UNIQUE,
                report TEXT,
                last_seen_ms INTEGER,
                drain_until_ms INTEGER
            )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_assignments (
                assignment_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL UNIQUE,
                agent_id TEXT NOT NULL REFERENCES workflow_agents(agent_id),
                bundle TEXT NOT NULL,
                received INTEGER NOT NULL DEFAULT 0,
                finished INTEGER NOT NULL DEFAULT 0
            )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_triggers (
                assignment_id TEXT NOT NULL REFERENCES workflow_assignments(assignment_id),
                path TEXT NOT NULL,
                run_id TEXT NOT NULL,
                PRIMARY KEY (assignment_id, path),
                UNIQUE (assignment_id, run_id)
            )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_offline_policies (
                 agent_id TEXT NOT NULL REFERENCES workflow_agents(agent_id),
                 workflow_id TEXT NOT NULL,
                 ttl_ms INTEGER NOT NULL,
                 PRIMARY KEY (agent_id, workflow_id)
             )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_execution_policies (
                 agent_id TEXT NOT NULL REFERENCES workflow_agents(agent_id),
                 workflow_id TEXT NOT NULL,
                 allowed INTEGER NOT NULL CHECK (allowed IN (0, 1)),
                 PRIMARY KEY (agent_id, workflow_id)
             )",
        )
        .execute(&pool)
        .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS workflow_dispatch_identity (key_id INTEGER PRIMARY KEY, seed BLOB NOT NULL)")
            .execute(&pool).await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_operation_grants (
                assignment_id TEXT NOT NULL REFERENCES workflow_assignments(assignment_id),
                operation_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                fingerprint TEXT NOT NULL,
                decision TEXT NOT NULL CHECK(decision IN ('pending','approved','denied','granted')),
                PRIMARY KEY (assignment_id, operation_id)
            )",
        )
        .execute(&pool)
        .await?;
        let has_deadline: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('workflow_operation_grants')
                           WHERE name = 'deadline_ms')",
        )
        .fetch_one(&pool)
        .await?;
        if !has_deadline {
            sqlx::query("ALTER TABLE workflow_operation_grants ADD COLUMN deadline_ms INTEGER")
                .execute(&pool)
                .await?;
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_restore_holds (
            run_id TEXT PRIMARY KEY, review_id TEXT NOT NULL
        )",
        )
        .execute(&pool)
        .await?;
        sqlx::query("CREATE VIEW IF NOT EXISTS workflow_released_assignments AS
            SELECT * FROM workflow_assignments WHERE run_id NOT IN (SELECT run_id FROM workflow_restore_holds)")
            .execute(&pool).await?;
        migrate_workflow_commands(&pool).await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_assignment_rejections (
                run_id TEXT NOT NULL,
                agent_id TEXT NOT NULL REFERENCES workflow_agents(agent_id),
                report TEXT,
                PRIMARY KEY (run_id, agent_id)
            )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_run_progress (
                 assignment_id TEXT NOT NULL REFERENCES workflow_assignments(assignment_id),
                 run_id TEXT NOT NULL,
                 sequence INTEGER NOT NULL,
                 body TEXT NOT NULL,
                 PRIMARY KEY (assignment_id, run_id)
             )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workflow_fact_pages (
                 assignment_id TEXT NOT NULL REFERENCES workflow_assignments(assignment_id),
                 run_id TEXT NOT NULL,
                 from_lsn INTEGER NOT NULL,
                 from_index INTEGER NOT NULL,
                 next_lsn INTEGER NOT NULL,
                 next_index INTEGER NOT NULL,
                 body TEXT NOT NULL,
                 PRIMARY KEY (assignment_id, run_id, from_lsn, from_index)
             )",
        )
        .execute(&pool)
        .await?;
        sqlx::query("CREATE INDEX IF NOT EXISTS workflow_pending_commands ON workflow_commands(root_run_id,position) WHERE acknowledged=0").execute(&pool).await?;
        sqlx::query("CREATE INDEX IF NOT EXISTS workflow_active_assignments ON workflow_assignments(agent_id,run_id) WHERE finished=0").execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS workflow_delivery_cursor (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), journal_id TEXT NOT NULL, lsn TEXT NOT NULL
        )").execute(&pool).await?;
        Ok(Self {
            pool,
            pickup_gate: Default::default(),
            delivery_dirty: true.into(),
        })
    }

    pub async fn invite(
        &self,
        agent_id: Option<&str>,
        labels: Vec<String>,
        slot_limit: u32,
    ) -> Result<AgentInvitation> {
        let id = agent_id
            .map(str::to_owned)
            .unwrap_or_else(crate::journal_commands::id);
        if !valid_name(&id) {
            return Err(DispatchError::Invalid("invalid workflow agent ID"));
        }
        validate_settings(&labels, slot_limit)?;
        let token = random_token()?;
        let expires_at_ms = now_ms() + INVITATION_MS;
        let changed = sqlx::query(
            "INSERT INTO workflow_agents
                 (agent_id, state, labels, slot_limit, invite_hash, invite_until_ms)
             VALUES (?, 'pending', ?, ?, ?, ?)
             ON CONFLICT(agent_id) DO NOTHING",
        )
        .bind(&id)
        .bind(serde_json::to_string(&labels)?)
        .bind(slot_limit)
        .bind(token_hash(&token))
        .bind(expires_at_ms)
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::Conflict("workflow agent ID already exists"));
        }
        Ok(AgentInvitation {
            agent_id: id,
            enrollment_token: token,
            expires_at_ms,
        })
    }

    pub async fn rotate(&self, id: &str) -> Result<AgentInvitation> {
        let token = random_token()?;
        let expires_at_ms = now_ms() + INVITATION_MS;
        let changed = sqlx::query(
            "UPDATE workflow_agents
             SET invite_hash = ?, invite_until_ms = ?, credential_hash = NULL,
                 state = 'pending', last_seen_ms = NULL, report = NULL, drain_until_ms = NULL
             WHERE agent_id = ? AND state != 'removed'",
        )
        .bind(token_hash(&token))
        .bind(expires_at_ms)
        .bind(id)
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::NotFound);
        }
        Ok(AgentInvitation {
            agent_id: id.into(),
            enrollment_token: token,
            expires_at_ms,
        })
    }

    pub async fn enroll(&self, token: &str, registration: Enrollment) -> Result<()> {
        if !valid_name(&registration.agent_id)
            || !valid_digest(token)
            || !valid_digest(&registration.credential)
        {
            return Err(DispatchError::Unauthorized);
        }
        let credential = token_hash(&registration.credential);
        // Retain the hashed invite until expiry to acknowledge the same enrollment
        // if a successful response is lost. It cannot bind a second credential.
        let changed = sqlx::query(
            "UPDATE workflow_agents SET
                 credential_hash = ?, state = CASE WHEN state = 'pending' THEN 'active' ELSE state END
             WHERE agent_id = ? AND invite_hash = ? AND invite_until_ms >= ?
               AND state IN ('pending', 'active', 'draining')
               AND (credential_hash IS NULL OR credential_hash = ?)",
        )
        .bind(&credential)
        .bind(registration.agent_id)
        .bind(token_hash(token))
        .bind(now_ms())
        .bind(&credential)
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        Ok(())
    }

    pub async fn report(&self, credential: &str, report: AgentReport) -> Result<()> {
        if !valid_digest(credential) {
            return Err(DispatchError::Unauthorized);
        }
        report.validate().map_err(DispatchError::Invalid)?;
        let changed = sqlx::query(
            "UPDATE workflow_agents SET report = ?, last_seen_ms = ?
             WHERE credential_hash = ? AND state IN ('active','draining')",
        )
        .bind(serde_json::to_string(&report)?)
        .bind(now_ms())
        .bind(token_hash(credential))
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        Ok(())
    }

    pub async fn configure(&self, id: &str, labels: Vec<String>, slot_limit: u32) -> Result<()> {
        validate_settings(&labels, slot_limit)?;
        let changed = sqlx::query(
            "UPDATE workflow_agents SET labels = ?, slot_limit = ?
             WHERE agent_id = ? AND state != 'removed'",
        )
        .bind(serde_json::to_string(&labels)?)
        .bind(slot_limit)
        .bind(id)
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::NotFound);
        }
        Ok(())
    }

    pub async fn set_offline_policy(
        &self,
        agent: &str,
        workflow: &str,
        seconds: u32,
    ) -> Result<()> {
        let ttl_ms = i64::from(seconds) * 1000;
        if !valid_name(workflow) || ttl_ms > MAX_OFFLINE_MS {
            return Err(DispatchError::Invalid("invalid workflow offline policy"));
        }
        let changed = sqlx::query(
            "INSERT INTO workflow_offline_policies (agent_id, workflow_id, ttl_ms)
             SELECT agent_id, ?, ? FROM workflow_agents WHERE agent_id = ? AND state != 'removed'
             ON CONFLICT(agent_id, workflow_id) DO UPDATE SET ttl_ms = excluded.ttl_ms",
        )
        .bind(workflow)
        .bind(ttl_ms)
        .bind(agent)
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::NotFound);
        }
        Ok(())
    }

    pub async fn set_execution_policy(
        &self,
        agent: &str,
        workflow: &str,
        allow: bool,
    ) -> Result<()> {
        if !valid_name(workflow) {
            return Err(DispatchError::Invalid("invalid workflow execution policy"));
        }
        let changed = sqlx::query(
            "INSERT INTO workflow_execution_policies (agent_id, workflow_id, allowed)
             SELECT agent_id, ?, ? FROM workflow_agents WHERE agent_id = ? AND state != 'removed'
             ON CONFLICT(agent_id, workflow_id) DO UPDATE SET allowed = excluded.allowed",
        )
        .bind(workflow)
        .bind(allow)
        .bind(agent)
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::NotFound);
        }
        Ok(())
    }

    pub async fn set_state(
        &self,
        id: &str,
        state: AgentState,
        force: bool,
        grace_seconds: u32,
    ) -> Result<()> {
        let changed = match state {
            AgentState::Active | AgentState::Draining => {
                sqlx::query(
                    "UPDATE workflow_agents SET state = ?, drain_until_ms = ?
                     WHERE agent_id = ? AND state IN ('active','draining')",
                )
                .bind(if state == AgentState::Active {
                    "active"
                } else {
                    "draining"
                })
                .bind((state == AgentState::Draining).then(|| now_ms() + i64::from(grace_seconds.min(86_400)) * 1000))
                .bind(id)
                .execute(&self.pool)
                .await?
            }
            AgentState::Removed => {
                sqlx::query(
                    "UPDATE workflow_agents
                     SET state = 'removed', credential_hash = NULL, invite_hash = NULL,
                         invite_until_ms = NULL, last_seen_ms = NULL
                     WHERE agent_id = ? AND (? OR NOT EXISTS (
                        SELECT 1 FROM workflow_assignments a WHERE a.agent_id = workflow_agents.agent_id
                            AND a.finished = 0))",
                )
                .bind(id)
                .bind(force)
                .execute(&self.pool)
                .await?
            }
            AgentState::Pending => {
                return Err(DispatchError::Invalid("use invitation to enroll agent"))
            }
        };
        if changed.rows_affected() == 0 {
            if state == AgentState::Removed
                && self.list().await?.iter().any(|agent| agent.agent_id == id)
            {
                return Err(DispatchError::Conflict(
                    "workflow agent has unfinished runs",
                ));
            }
            return Err(DispatchError::NotFound);
        }
        Ok(())
    }

    pub async fn list(&self) -> Result<Vec<AgentView>> {
        let now = now_ms();
        let rows = sqlx::query(
            "SELECT agent_id, state, labels, slot_limit, report, last_seen_ms
             FROM workflow_agents ORDER BY agent_id",
        )
        .fetch_all(&self.pool)
        .await?;
        // 策略按 agent 一次取齐再分组，避免 N+1；主键 (agent_id, workflow_id) 保证同 agent 内有序
        let policies = sqlx::query(
            "SELECT agent_id, workflow_id, allowed FROM workflow_execution_policies
             ORDER BY agent_id, workflow_id",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut execution: HashMap<String, Vec<ExecutionPolicyView>> = HashMap::new();
        for row in policies {
            execution
                .entry(row.try_get("agent_id")?)
                .or_default()
                .push(ExecutionPolicyView {
                    workflow_id: row.try_get("workflow_id")?,
                    allowed: row.try_get::<i64, _>("allowed")? != 0,
                });
        }
        let policies = sqlx::query(
            "SELECT agent_id, workflow_id, ttl_ms FROM workflow_offline_policies
             ORDER BY agent_id, workflow_id",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut offline: HashMap<String, Vec<OfflinePolicyView>> = HashMap::new();
        for row in policies {
            let ttl_ms: i64 = row.try_get("ttl_ms")?;
            offline
                .entry(row.try_get("agent_id")?)
                .or_default()
                .push(OfflinePolicyView {
                    workflow_id: row.try_get("workflow_id")?,
                    seconds: u32::try_from(ttl_ms.div_euclid(1000)).unwrap_or(0),
                });
        }
        rows.into_iter()
            .map(|row| {
                let state = match row.try_get::<&str, _>("state")? {
                    "pending" => AgentState::Pending,
                    "active" => AgentState::Active,
                    "draining" => AgentState::Draining,
                    "removed" => AgentState::Removed,
                    _ => {
                        return Err(DispatchError::Invalid(
                            "invalid stored workflow agent state",
                        ))
                    }
                };
                let labels = serde_json::from_str(row.try_get("labels")?)?;
                let report = row
                    .try_get::<Option<&str>, _>("report")?
                    .map(serde_json::from_str)
                    .transpose()?;
                let last_seen_ms: Option<i64> = row.try_get("last_seen_ms")?;
                let agent_id: String = row.try_get("agent_id")?;
                Ok(AgentView {
                    execution_policies: execution.remove(agent_id.as_str()).unwrap_or_default(),
                    offline_policies: offline.remove(agent_id.as_str()).unwrap_or_default(),
                    agent_id,
                    state,
                    labels,
                    report,
                    last_seen_ms,
                    slot_limit: row.try_get::<u32, _>("slot_limit")?,
                    online: last_seen_ms.is_some_and(|seen| {
                        matches!(state, AgentState::Active | AgentState::Draining)
                            && seen <= now
                            && now - seen < AGENT_ONLINE_SECS * 1000
                    }),
                })
            })
            .collect()
    }

    pub async fn authenticate(&self, credential: &str) -> Result<String> {
        sqlx::query_scalar(
            "SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
             AND state IN ('active','draining')",
        )
        .bind(token_hash(credential))
        .fetch_optional(&self.pool)
        .await?
        .ok_or(DispatchError::Unauthorized)
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn validate_settings(labels: &[String], slots: u32) -> Result<()> {
    if !(1..=256).contains(&slots)
        || labels.len() > 128
        || labels
            .iter()
            .any(|tag| !valid_tag(tag) || !tag.starts_with("pool:"))
    {
        return Err(DispatchError::Invalid("invalid agent labels or slot limit"));
    }
    Ok(())
}

fn random_token() -> Result<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| DispatchError::Entropy)?;
    Ok(hex::encode(bytes))
}

fn token_hash(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

#[cfg(test)]
mod delivery_tests;

#[cfg(test)]
mod tests;
