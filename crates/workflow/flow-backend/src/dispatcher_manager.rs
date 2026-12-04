//! Durable registration and admission of agents that execute complete workflows.

use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};

use crate::workflow_agent_control::{
    valid_digest, valid_name, valid_tag, AgentInvitation, AgentReport, AgentState, AgentView,
    Enrollment, ExecutionPolicyView, OfflinePolicyView, AGENT_ONLINE_SECS,
};
use crate::{
    journal::JournalBackend,
    workflow_run::{RunBundle, MAX_BUNDLE_BYTES},
};
use flow_domain::journal_state::Run;
use ring::signature::{Ed25519KeyPair, KeyPair};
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

pub struct DispatcherManager {
    pool: SqlitePool,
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
        Ok(Self { pool })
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

    async fn signer(&self) -> Result<Ed25519KeyPair> {
        let mut seed = [0; 32];
        getrandom::fill(&mut seed).map_err(|_| DispatchError::Entropy)?;
        sqlx::query(
            "INSERT OR IGNORE INTO workflow_dispatch_identity (key_id, seed) VALUES (1, ?)",
        )
        .bind(seed.as_slice())
        .execute(&self.pool)
        .await?;
        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT seed FROM workflow_dispatch_identity WHERE key_id = 1")
                .fetch_one(&self.pool)
                .await?;
        Ed25519KeyPair::from_seed_unchecked(&stored)
            .map_err(|_| DispatchError::Invalid("invalid offline signing key"))
    }

    async fn delegate_offline(&self, agent: &str, bundle: &mut RunBundle) -> Result<i64> {
        let ttl = sqlx::query_scalar::<_, i64>(
            "SELECT o.ttl_ms FROM workflow_offline_policies o JOIN workflow_execution_policies p
                 USING (agent_id, workflow_id) WHERE o.agent_id = ? AND o.workflow_id = ? AND p.allowed = 1",
        ).bind(agent).bind(&bundle.run.workflow_id).fetch_optional(&self.pool).await?.unwrap_or(0);
        if ttl == 0 {
            return Ok(0);
        }
        let key = self.signer().await?;
        let issued_ms = now_ms();
        let bundle_digest = crate::workflow_run::bundle_digest(bundle)?;
        let mut grant = flow_domain::journal_state::OfflineGrant {
            agent_id: agent.into(),
            assignment_id: bundle.assignment_id.clone(),
            root_run_id: bundle.run.run_id.clone(),
            bundle_digest,
            issued_ms,
            expires_ms: issued_ms + ttl,
            public_key: hex::encode(key.public_key().as_ref()),
            signature: String::new(),
        };
        grant.signature = hex::encode(
            key.sign(&crate::workflow_run::grant_message(&grant))
                .as_ref(),
        );
        bundle
            .run
            .execution
            .as_mut()
            .expect("exported run has snapshot")
            .offline_grant = Some(grant);
        Ok(ttl)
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

    pub async fn pickup(
        &self,
        backend: &JournalBackend,
        credential: &str,
    ) -> Result<Option<RunBundle>> {
        let id = self.authenticate(credential).await?;
        // Serialize ownership changes with local command routing and result acceptance.
        let _assignment = backend.workflow_assignment.lock().await;
        let outstanding = sqlx::query_scalar::<_, String>(
            "SELECT bundle FROM workflow_assignments
             WHERE agent_id = ? AND received = 0 AND finished = 0 ORDER BY assignment_id LIMIT 1",
        )
        .bind(&id)
        .fetch_optional(&self.pool)
        .await?;
        if let Some(bundle) = outstanding {
            return Ok(Some(serde_json::from_str(&bundle)?));
        }
        let agents = self.list().await?;
        let agent = agents
            .iter()
            .find(|agent| agent.agent_id == id)
            .ok_or(DispatchError::Unauthorized)?;
        if !agent.online || agent.state != AgentState::Active {
            return Ok(None);
        }
        let Some(report) = &agent.report else {
            return Ok(None);
        };
        let report_json = serde_json::to_string(report)?;
        for run in backend.pending_agent_runs().await {
            if !matches_requirements(&run, agent) {
                continue;
            }
            if !self
                .can_offer(&run, &id, &report_json, agent.slot_limit.min(report.slots))
                .await?
            {
                continue;
            }
            let assignment_id = crate::journal_commands::id();
            let run_id = run.run_id.clone();
            let mut bundle = match backend.export_run_bundle(run, assignment_id.clone()).await {
                Ok(bundle) => bundle,
                Err(crate::journal::JournalError::Journal(flow_journal::Error::Limit(_))) => {
                    backend
                        .fail_agent_admission(
                            &run_id,
                            "workflow run bundle exceeds transfer budget",
                        )
                        .await?;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let offline_ttl = self.delegate_offline(&id, &mut bundle).await?;
            let body = serde_json::to_string(&bundle)?;
            if body.len() > MAX_BUNDLE_BYTES {
                return Err(DispatchError::Invalid(
                    "workflow run bundle exceeds transfer budget",
                ));
            }
            let written = sqlx::query(
                "INSERT INTO workflow_assignments (assignment_id, run_id, agent_id, bundle)
                 SELECT ?, ?, agent_id, ? FROM workflow_agents
                 WHERE agent_id = ? AND credential_hash = ? AND state = 'active'
                   AND last_seen_ms >= ? AND report = ? AND labels = ?
                   AND slot_limit = ?
                   AND EXISTS (SELECT 1 FROM workflow_execution_policies p
                               WHERE p.agent_id = workflow_agents.agent_id AND p.workflow_id = ? AND p.allowed = 1)
                   AND COALESCE((SELECT o.ttl_ms FROM workflow_offline_policies o
                        JOIN workflow_execution_policies p USING (agent_id, workflow_id)
                        WHERE o.agent_id = workflow_agents.agent_id AND o.workflow_id = ? AND p.allowed = 1), 0) = ?
                   AND (SELECT count(*) FROM workflow_assignments
                        WHERE agent_id = workflow_agents.agent_id AND finished = 0) < ?
                 ON CONFLICT(run_id) DO NOTHING",
            )
            .bind(&assignment_id)
            .bind(&bundle.run.run_id)
            .bind(body)
            .bind(&id)
            .bind(token_hash(credential))
            .bind(now_ms() - AGENT_ONLINE_SECS * 1000)
            .bind(&report_json)
            .bind(serde_json::to_string(&agent.labels)?)
            .bind(agent.slot_limit)
            .bind(&bundle.run.workflow_id)
            .bind(&bundle.run.workflow_id)
            .bind(offline_ttl)
            .bind(agent.slot_limit.min(report.slots))
            .execute(&self.pool)
            .await?;
            if written.rows_affected() == 1 {
                return Ok(Some(bundle));
            }
        }
        Ok(None)
    }

    async fn can_offer(&self, run: &Run, agent: &str, report: &str, slots: u32) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let eligible: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM workflow_execution_policies
                WHERE agent_id = ? AND workflow_id = ? AND allowed = 1
            ) AND NOT EXISTS (
                SELECT 1 FROM workflow_assignment_rejections
                WHERE run_id = ? AND agent_id = ? AND (report IS NULL OR report = ?)
            ) AND (
                SELECT count(*) FROM workflow_assignments
                WHERE agent_id = ? AND finished = 0
            ) < ?",
        )
        .bind(agent)
        .bind(&run.workflow_id)
        .bind(&run.run_id)
        .bind(agent)
        .bind(report)
        .bind(agent)
        .bind(slots)
        .fetch_one(&mut *tx)
        .await?;
        if !eligible {
            return Ok(false);
        }

        // An old offer can be reclaimed if a different eligible Agent is ready
        // and the original owner was never allowed to execute, even offline.
        let owner: Option<(String, String, bool)> = sqlx::query_as(
            "SELECT a.assignment_id, a.agent_id,
                    a.agent_id != ? AND a.finished = 0
                    AND json_extract(a.bundle, '$.run.execution.offline_grant') IS NULL
                    AND NOT EXISTS (SELECT 1 FROM workflow_execution_policies p
                                    WHERE p.agent_id = a.agent_id AND p.workflow_id = ? AND p.allowed = 1)
                    AND NOT EXISTS (SELECT 1 FROM workflow_triggers t WHERE t.assignment_id = a.assignment_id)
                    AND NOT EXISTS (SELECT 1 FROM workflow_operation_grants g WHERE g.assignment_id = a.assignment_id)
             FROM workflow_assignments a WHERE a.run_id = ?",
        )
        .bind(agent)
        .bind(&run.workflow_id)
        .bind(&run.run_id)
        .fetch_optional(&mut *tx)
        .await?;
        match owner {
            None => return Ok(true),
            Some((_, _, false)) => return Ok(false),
            Some((assignment, previous, true)) => {
                // The previous Agent may have imported and synced admission facts.
                // No execution was authorized and the old copy cannot be reused.
                sqlx::query("DELETE FROM workflow_run_progress WHERE assignment_id = ?")
                    .bind(&assignment)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM workflow_fact_pages WHERE assignment_id = ?")
                    .bind(&assignment)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM workflow_assignments WHERE assignment_id = ?")
                    .bind(assignment)
                    .execute(&mut *tx)
                    .await?;
                // Signals and cancels may have reached the old local journal
                // before it received an execution lease. Replay them on the new owner.
                sqlx::query(
                    "UPDATE workflow_commands SET acknowledged = 0, error = NULL
                     WHERE root_run_id = ? AND acknowledged = 1",
                )
                .bind(&run.run_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "INSERT INTO workflow_assignment_rejections (run_id, agent_id, report)
                     VALUES (?, ?, NULL)
                     ON CONFLICT(run_id, agent_id) DO UPDATE SET report = NULL",
                )
                .bind(&run.run_id)
                .bind(previous)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
            }
        }
        Ok(true)
    }

    /// The authenticated Agent confirms it did not durably import this offer.
    pub async fn reject(
        &self,
        backend: &JournalBackend,
        credential: &str,
        assignment: &str,
        report: &AgentReport,
    ) -> Result<()> {
        let _assignment = backend.workflow_assignment.lock().await;
        let report = serde_json::to_string(report)?;
        let mut tx = self.pool.begin().await?;
        let rejected: Option<(String, String)> = sqlx::query_as(
            "DELETE FROM workflow_assignments
             WHERE assignment_id = ? AND received = 0 AND finished = 0
               AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                               AND report = ? AND state IN ('active','draining'))
             RETURNING run_id, agent_id",
        )
        .bind(assignment)
        .bind(token_hash(credential))
        .bind(&report)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((run, agent)) = rejected else {
            return Err(DispatchError::Unauthorized);
        };
        sqlx::query(
            "INSERT INTO workflow_assignment_rejections (run_id, agent_id, report)
             VALUES (?, ?, ?)
             ON CONFLICT(run_id, agent_id) DO UPDATE SET report = excluded.report",
        )
        .bind(run)
        .bind(agent)
        .bind(report)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn acknowledge(&self, credential: &str, assignment: &str) -> Result<()> {
        let changed = sqlx::query(
            "UPDATE workflow_assignments SET received = 1 WHERE assignment_id = ?
             AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                              AND state IN ('active','draining'))",
        )
        .bind(assignment)
        .bind(token_hash(credential))
        .execute(&self.pool)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        Ok(())
    }

    pub async fn authorize(
        &self,
        backend: &JournalBackend,
        credential: &str,
        authorization: &crate::workflow_run::TriggerAuthorization,
    ) -> Result<()> {
        let (root, received): (String, bool) = sqlx::query_as(
            "SELECT run_id, received FROM workflow_assignments WHERE assignment_id = ?
             AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                             AND state IN ('active','draining'))",
        )
        .bind(&authorization.assignment_id)
        .bind(token_hash(credential))
        .fetch_optional(&self.pool)
        .await?
        .ok_or(DispatchError::Unauthorized)?;
        if !received {
            // A renewal can race with acknowledgement of a durable local import.
            return Err(DispatchError::Conflict("workflow offer awaiting receipt"));
        }
        let run = backend
            .run_snapshot(&root)
            .await?
            .ok_or(DispatchError::Unauthorized)?;
        if run.terminal() || !authorization.matches(&run) {
            return Err(DispatchError::Unauthorized);
        }
        let mut tx = self.pool.begin().await?;
        // Preserve pre-start command ordering while renewing independently of
        // command delivery. A queued cancel also blocks later renewals.
        let commands_pending: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM workflow_commands
                            WHERE root_run_id = ? AND run_id = ? AND acknowledged = 0
                              AND (json_extract(command, '$.kind') = 'cancel'
                                OR NOT EXISTS (SELECT 1 FROM workflow_triggers
                                               WHERE assignment_id = ? AND path = '[]')))",
        )
        .bind(&root)
        .bind(&root)
        .bind(&authorization.assignment_id)
        .fetch_one(&mut *tx)
        .await?;
        if commands_pending {
            return Err(DispatchError::Conflict(
                "workflow commands pending delivery",
            ));
        }
        let written = sqlx::query(
            "INSERT INTO workflow_triggers (assignment_id, path, run_id)
             SELECT assignment_id, ?, ? FROM workflow_assignments
             WHERE assignment_id = ? AND received = 1 AND finished = 0
               AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                               AND (state = 'active' OR (state = 'draining' AND drain_until_ms > ?)))
               AND EXISTS (SELECT 1 FROM workflow_execution_policies p
                           WHERE p.agent_id = workflow_assignments.agent_id AND p.workflow_id = ? AND p.allowed = 1)
             ON CONFLICT(assignment_id, path) DO UPDATE SET run_id = excluded.run_id
                 WHERE workflow_triggers.run_id = excluded.run_id",
        )
        .bind(serde_json::to_string(&authorization.path)?)
        .bind(&authorization.run_id)
        .bind(&authorization.assignment_id)
        .bind(token_hash(credential))
        .bind(now_ms())
        .bind(&run.workflow_id)
        .execute(&mut *tx)
        .await?;
        if written.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn assigned_run(&self, credential: &str, assignment: &str) -> Result<String> {
        sqlx::query_scalar(
            "SELECT run_id FROM workflow_assignments WHERE assignment_id = ? AND received = 1
             AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                              AND state IN ('active','draining'))",
        )
        .bind(assignment)
        .bind(token_hash(credential))
        .fetch_optional(&self.pool)
        .await?
        .ok_or(DispatchError::Unauthorized)
    }

    pub async fn finish(
        &self,
        backend: &JournalBackend,
        credential: &str,
        result: crate::workflow_run::AgentRunResult,
    ) -> Result<()> {
        let _assignment = backend.workflow_assignment.lock().await;
        let assignment = result.assignment_id.clone();
        let root = self.assigned_run(credential, &assignment).await?;
        backend.accept_agent_result(&root, result).await?;
        sqlx::query("UPDATE workflow_assignments SET finished = 1 WHERE assignment_id = ?")
            .bind(assignment)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn outstanding_runs(&self, credential: &str) -> Result<Vec<String>> {
        let id = self.authenticate(credential).await?;
        Ok(sqlx::query_scalar(
            "SELECT run_id FROM workflow_assignments WHERE agent_id = ? AND received = 1 AND finished = 0
             ORDER BY assignment_id",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn progress(
        &self,
        backend: &JournalBackend,
        credential: &str,
        report: crate::workflow_run::AgentRunProgress,
    ) -> Result<()> {
        let root = self
            .assigned_run(credential, &report.trigger.assignment_id)
            .await?;
        let run = backend
            .run_snapshot(&root)
            .await?
            .ok_or(DispatchError::NotFound)?;
        if !report.trigger.matches(&run) || report.run_seq < 2 || report.nodes.len() > 1024 {
            return Err(DispatchError::Invalid(
                "invalid workflow execution progress",
            ));
        }
        let seq = i64::try_from(report.run_seq)
            .map_err(|_| DispatchError::Invalid("invalid workflow sequence"))?;
        sqlx::query(
            "INSERT INTO workflow_run_progress (assignment_id, run_id, sequence, body)
             SELECT assignment_id, ?, ?, ? FROM workflow_assignments
             WHERE assignment_id = ? AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                                                     AND state IN ('active','draining'))
             ON CONFLICT(assignment_id, run_id) DO UPDATE SET sequence = excluded.sequence, body = excluded.body
               WHERE workflow_run_progress.sequence < excluded.sequence",
        )
        .bind(&report.trigger.run_id).bind(seq).bind(serde_json::to_string(&report)?)
        .bind(&report.trigger.assignment_id).bind(token_hash(credential))
        .execute(&self.pool).await?;
        Ok(())
    }

    pub async fn run_status(&self, run_id: &str) -> Result<serde_json::Value> {
        let Some(row) = sqlx::query(
            "SELECT a.agent_id, a.received, a.finished, n.last_seen_ms, n.state, p.body,
                    EXISTS (SELECT 1 FROM workflow_triggers t
                            JOIN workflow_execution_policies p ON p.agent_id=a.agent_id
                            WHERE t.assignment_id=a.assignment_id AND t.path='[]'
                            AND p.workflow_id=json_extract(a.bundle, '$.run.workflow_id') AND p.allowed=1) AS authorized
             FROM workflow_assignments a JOIN workflow_agents n ON n.agent_id=a.agent_id
             LEFT JOIN workflow_run_progress p ON p.assignment_id=a.assignment_id AND p.run_id=a.run_id
             WHERE a.run_id = ?",
        ).bind(run_id).fetch_optional(&self.pool).await? else {
            return Ok(serde_json::json!({"state":"waiting_for_matching_agent"}));
        };
        let last_seen: Option<i64> = row.try_get("last_seen_ms")?;
        let online = last_seen
            .is_some_and(|seen| (0..AGENT_ONLINE_SECS * 1000).contains(&(now_ms() - seen)));
        let finished: bool = row.try_get("finished")?;
        let received: bool = row.try_get("received")?;
        let authorized: bool = row.try_get("authorized")?;
        let state = if finished {
            "finished"
        } else if row.try_get::<&str, _>("state")? == "removed" || !online {
            "execution_unknown"
        } else if !received {
            "assigned"
        } else if !authorized {
            "awaiting_authorization"
        } else {
            "received"
        };
        let progress: Option<serde_json::Value> = row
            .try_get::<Option<&str>, _>("body")?
            .map(serde_json::from_str)
            .transpose()?;
        Ok(serde_json::json!({
            "agent_id": row.try_get::<&str,_>("agent_id")?,
            "state": state,
            "agent_online": online,
            "last_seen_ms": last_seen,
            "progress": progress,
        }))
    }

    pub async fn fact_cursor(
        &self,
        credential: &str,
        trigger: &crate::workflow_run::TriggerAuthorization,
    ) -> Result<crate::workflow_run::AgentFactCursor> {
        self.assigned_run(credential, &trigger.assignment_id)
            .await?;
        Ok(sqlx::query_as::<_, (i64, i64)>(
            "SELECT next_lsn, next_index FROM workflow_fact_pages WHERE assignment_id = ? AND run_id = ?
             ORDER BY from_lsn DESC, from_index DESC LIMIT 1",
        ).bind(&trigger.assignment_id).bind(&trigger.run_id).fetch_optional(&self.pool).await?
            .map(|(lsn, index)| crate::workflow_run::AgentFactCursor { lsn: lsn as u64, event_index: index as usize })
            .unwrap_or_default())
    }

    pub async fn record_facts(
        &self,
        backend: &JournalBackend,
        credential: &str,
        batch: crate::workflow_run::AgentFactBatch,
    ) -> Result<()> {
        let root = self
            .assigned_run(credential, &batch.trigger.assignment_id)
            .await?;
        let run = backend
            .run_snapshot(&root)
            .await?
            .ok_or(DispatchError::NotFound)?;
        let from = (batch.from.lsn, batch.from.event_index);
        let next = (batch.next.lsn, batch.next.event_index);
        if !batch.trigger.matches(&run)
            || from.0 == 0
            || from >= next
            || next.0 > i64::MAX as u64
            || from.1 > i64::MAX as usize
            || next.1 > i64::MAX as usize
            || batch.events.len() > 64
            || batch.events.iter().any(|event| {
                let position = (event.lsn, event.event_index);
                position < from
                    || position >= next
                    || event.event.run_id.as_deref() != Some(&batch.trigger.run_id)
            })
            || batch.events.windows(2).any(|events| {
                (events[0].lsn, events[0].event_index) >= (events[1].lsn, events[1].event_index)
            })
        {
            return Err(DispatchError::Invalid("invalid workflow fact batch"));
        }
        let mut tx = self.pool.begin().await?;
        let current = sqlx::query_as::<_, (i64, i64)>(
            "SELECT next_lsn, next_index FROM workflow_fact_pages WHERE assignment_id = ? AND run_id = ?
             ORDER BY from_lsn DESC, from_index DESC LIMIT 1",
        ).bind(&batch.trigger.assignment_id).bind(&batch.trigger.run_id).fetch_optional(&mut *tx).await?
            .unwrap_or((1, 0));
        let from = (from.0 as i64, from.1 as i64);
        let next = (next.0 as i64, next.1 as i64);
        if current >= next {
            return Ok(());
        }
        if current != from {
            return Err(DispatchError::Conflict("workflow fact cursor mismatch"));
        }
        let written = sqlx::query(
            "INSERT INTO workflow_fact_pages (assignment_id, run_id, from_lsn, from_index, next_lsn, next_index, body)
             SELECT assignment_id, ?, ?, ?, ?, ?, ? FROM workflow_assignments
             WHERE assignment_id = ? AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                                                     AND state IN ('active','draining'))",
        ).bind(&batch.trigger.run_id).bind(from.0).bind(from.1).bind(next.0).bind(next.1)
            .bind(serde_json::to_string(&batch.events)?)
            .bind(&batch.trigger.assignment_id).bind(token_hash(credential)).execute(&mut *tx).await?;
        if written.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn run_facts(
        &self,
        run: &str,
        after_lsn: i64,
        after_index: i64,
    ) -> Result<serde_json::Value> {
        let row = sqlx::query(
            "SELECT body, next_lsn, next_index FROM workflow_fact_pages
             WHERE run_id = ? AND (from_lsn, from_index) >= (?, ?)
             ORDER BY from_lsn, from_index LIMIT 1",
        )
        .bind(run)
        .bind(after_lsn)
        .bind(after_index)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(serde_json::json!({"events":[],"next_cursor":null}));
        };
        Ok(serde_json::json!({
            "events": serde_json::from_str::<serde_json::Value>(row.try_get("body")?)?,
            "next_cursor": {"lsn":row.try_get::<i64,_>("next_lsn")?,"event_index":row.try_get::<i64,_>("next_index")?},
        }))
    }

    pub(crate) async fn queue_command(
        &self,
        run_id: &str,
        request_id: Option<&str>,
        command: crate::workflow_run::AgentRunCommand,
    ) -> Result<bool> {
        let id = crate::journal_commands::id();
        let kind = match &command {
            crate::workflow_run::AgentRunCommand::Cancel => "cancel",
            crate::workflow_run::AgentRunCommand::Signal { .. } => "signal",
            crate::workflow_run::AgentRunCommand::Adjudicate { .. } => "adjudicate",
        };
        let key = format!("{kind}:{}", request_id.unwrap_or(&id));
        let body = serde_json::to_string(&command)?;
        let written = sqlx::query(
            "INSERT INTO workflow_commands (command_id, root_run_id, run_id, request_key, command)
             SELECT ?, a.run_id, ?, ?, ? FROM workflow_assignments a
             WHERE (a.run_id = ? OR EXISTS (SELECT 1 FROM workflow_triggers t
                    WHERE t.run_id = ? AND t.assignment_id = a.assignment_id)) AND a.finished = 0
             ON CONFLICT(run_id, request_key) DO UPDATE SET command = excluded.command
                 WHERE workflow_commands.command = excluded.command",
        )
        .bind(&id)
        .bind(run_id)
        .bind(&key)
        .bind(&body)
        .bind(run_id)
        .bind(run_id)
        .execute(&self.pool)
        .await?;
        if written.rows_affected() == 1 {
            return Ok(true);
        }
        let previous: Option<String> = sqlx::query_scalar(
            "SELECT command FROM workflow_commands WHERE run_id = ? AND request_key = ?",
        )
        .bind(run_id)
        .bind(&key)
        .fetch_optional(&self.pool)
        .await?;
        match previous {
            Some(previous) if previous == body => Ok(true),
            Some(_) => Err(DispatchError::Conflict(
                "same request ID with different workflow command",
            )),
            None => Ok(false),
        }
    }

    pub async fn commands(
        &self,
        credential: &str,
    ) -> Result<Vec<crate::workflow_run::QueuedRunCommand>> {
        let agent = self.authenticate(credential).await?;
        let rows = sqlx::query(
            "SELECT c.command_id, c.run_id, c.command FROM workflow_commands c
             JOIN workflow_assignments a ON a.run_id = c.root_run_id
             WHERE a.agent_id = ? AND a.received = 1 AND a.finished = 0 AND c.acknowledged = 0
             ORDER BY c.position LIMIT 32",
        )
        .bind(agent)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(crate::workflow_run::QueuedRunCommand {
                    command_id: row.try_get("command_id")?,
                    run_id: row.try_get("run_id")?,
                    command: serde_json::from_str(row.try_get("command")?)?,
                })
            })
            .collect()
    }

    pub async fn acknowledge_command(
        &self,
        credential: &str,
        command: &str,
        error: Option<&str>,
    ) -> Result<()> {
        let agent = self.authenticate(credential).await?;
        let written = sqlx::query(
            "UPDATE workflow_commands SET acknowledged = 1, error = COALESCE(error, ?)
             WHERE command_id = ? AND root_run_id IN (SELECT run_id FROM workflow_assignments
                                                       WHERE agent_id = ? AND received = 1 AND finished = 0)",
        ).bind(error).bind(command).bind(agent).execute(&self.pool).await?;
        if written.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        Ok(())
    }

    pub async fn authorize_operation(
        &self,
        backend: &Arc<JournalBackend>,
        credential: &str,
        command: &crate::workflow_run::AgentOperation,
    ) -> Result<Vec<flow_dispatcher::execution_protocol::message::PermitCredential>> {
        if !valid_name(&command.operation_id)
            || !valid_name(&command.dispatch_id)
            || command.node_id.is_empty()
            || command.node_id.len() > 128
        {
            return Err(DispatchError::Invalid(
                "invalid workflow operation identity",
            ));
        }
        self.authorize(backend, credential, &command.trigger)
            .await?;
        let root = self
            .assigned_run(credential, &command.trigger.assignment_id)
            .await?;
        let run = backend
            .run_snapshot(&root)
            .await?
            .filter(|run| !run.terminal())
            .ok_or(DispatchError::Unauthorized)?;
        let fingerprint = flow_dto::permission::canonical_digest(&serde_json::json!({
            "request": command.request,
            "node": command.node_id,
            "run": command.trigger.run_id,
            "dispatch": command.dispatch_id,
        }));
        let prior = sqlx::query(
            "SELECT fingerprint, decision FROM workflow_operation_grants
             WHERE assignment_id = ? AND operation_id = ?",
        )
        .bind(&command.trigger.assignment_id)
        .bind(&command.operation_id)
        .fetch_optional(&self.pool)
        .await?;
        let approved = if let Some(prior) = prior {
            if prior.try_get::<&str, _>("fingerprint")? != fingerprint
                || prior.try_get::<&str, _>("decision")? == "denied"
            {
                return Err(DispatchError::Unauthorized);
            }
            matches!(
                prior.try_get::<&str, _>("decision")?,
                "approved" | "granted"
            )
        } else {
            false
        };
        let values = crate::execution::dispatch::workflow_operation_requirements(
            backend, run, command, approved,
        )
        .await?;
        let changed = sqlx::query(
            "INSERT INTO workflow_operation_grants (assignment_id, operation_id, run_id, node_id, fingerprint, decision)
             SELECT assignment_id, ?, ?, ?, ?, ? FROM workflow_assignments
             WHERE assignment_id = ? AND finished = 0 AND received = 1
               AND agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                               AND state IN ('active','draining'))
             ON CONFLICT(assignment_id, operation_id) DO UPDATE SET decision = CASE
                WHEN workflow_operation_grants.decision IN ('approved','granted') THEN workflow_operation_grants.decision
                ELSE excluded.decision END
             WHERE workflow_operation_grants.fingerprint = excluded.fingerprint
               AND workflow_operation_grants.decision != 'denied'",
        )
        .bind(&command.operation_id).bind(&command.trigger.run_id).bind(&command.node_id)
        .bind(&fingerprint).bind(if values.is_some() { "granted" } else { "pending" })
        .bind(&command.trigger.assignment_id).bind(token_hash(credential))
        .execute(&self.pool).await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        values.ok_or(DispatchError::ApprovalPending)
    }

    pub async fn pending_operations(&self) -> Result<Vec<serde_json::Value>> {
        let rows = sqlx::query(
            "SELECT g.assignment_id, g.operation_id, g.run_id, g.node_id, g.fingerprint, a.agent_id
             FROM workflow_operation_grants g
             JOIN workflow_assignments a ON a.assignment_id = g.assignment_id
             WHERE g.decision = 'pending' AND a.finished = 0
             ORDER BY g.assignment_id, g.operation_id LIMIT 256",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(serde_json::json!({
                    "assignment_id": row.try_get::<&str, _>("assignment_id")?,
                    "operation_id": row.try_get::<&str, _>("operation_id")?,
                    "run_id": row.try_get::<&str, _>("run_id")?,
                    "node_id": row.try_get::<&str, _>("node_id")?,
                    "fingerprint": row.try_get::<&str, _>("fingerprint")?,
                    "agent_id": row.try_get::<&str, _>("agent_id")?,
                }))
            })
            .collect()
    }

    pub async fn decide_operation(
        &self,
        assignment: &str,
        operation: &str,
        fingerprint: &str,
        allow: bool,
    ) -> Result<()> {
        let decision = if allow { "approved" } else { "denied" };
        let changed = sqlx::query(
            "UPDATE workflow_operation_grants SET decision = ?
             WHERE assignment_id = ? AND operation_id = ? AND fingerprint = ?
               AND decision IN ('pending', ?)
               AND EXISTS (SELECT 1 FROM workflow_assignments a WHERE a.assignment_id = ? AND a.finished = 0)",
        )
        .bind(decision).bind(assignment).bind(operation).bind(fingerprint).bind(decision).bind(assignment)
        .execute(&self.pool).await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::NotFound);
        }
        Ok(())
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

fn matches_requirements(run: &Run, agent: &AgentView) -> bool {
    let Some(report) = &agent.report else {
        return false;
    };
    let Some(snapshot) = &run.execution else {
        return false;
    };
    let Some(selection) = &snapshot.agent_selection else {
        return false;
    };
    let tags: std::collections::BTreeSet<_> = report
        .offered_tags()
        .chain(agent.labels.iter().cloned())
        .collect();
    report.runtime == snapshot.runtime
        && selection.tags.iter().all(|tag| tags.contains(tag))
        && run
            .plugin_bindings
            .iter()
            .flat_map(|bindings| bindings.iter())
            .all(|(kind, binding)| {
                report.custom_nodes.iter().any(|node| {
                    node.node_type == *kind
                        && node.package_id == binding.plugin_id
                        && node.content_hash == binding.content_hash
                })
            })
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
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn rejected_offer_releases_owner_and_preserves_pending_commands() {
        let root = tempfile::tempdir().unwrap();
        let backend = JournalBackend::open(root.path(), Default::default())
            .await
            .unwrap();
        let manager = backend.workflow_dispatcher().await.unwrap();
        let report = AgentReport {
            runtime: flow_dispatcher::execution_protocol::contract::RUNTIME_ID.into(),
            slots: 1,
            tags: vec![],
            custom_nodes: vec![],
        };
        let a = "a".repeat(64);
        let b = "b".repeat(64);
        for (name, credential) in [("agent-a", &a), ("agent-b", &b)] {
            let invite = manager
                .invite(Some(name), vec!["pool:build".into()], 1)
                .await
                .unwrap();
            manager
                .enroll(
                    &invite.enrollment_token,
                    Enrollment {
                        agent_id: name.into(),
                        credential: credential.clone(),
                    },
                )
                .await
                .unwrap();
            manager.report(credential, report.clone()).await.unwrap();
        }
        let receipt = backend.workflow_create("rejection", None).await.unwrap();
        let workflow = receipt.result["workflow_id"].as_str().unwrap();
        backend
            .workflow_update(
                workflow,
                json!({
                    "semantics": 2,
                    "runs_on": {"tags": ["pool:build"]},
                    "nodes": [{"id":"s","type":"start"}, {"id":"e","type":"end"}],
                    "edges": [{"from":"s","to":"e"}]
                }),
                None,
            )
            .await
            .unwrap();
        backend.workflow_publish(workflow, 1, None).await.unwrap();
        manager
            .set_execution_policy("agent-b", workflow, true)
            .await
            .unwrap();
        let receipt = backend
            .run_start(workflow, None, json!(null), "manual", None, None)
            .await
            .unwrap();
        let run = receipt.result["run_id"].as_str().unwrap();
        assert!(manager.pickup(&backend, &a).await.unwrap().is_none());
        manager
            .set_execution_policy("agent-a", workflow, true)
            .await
            .unwrap();
        let offered = manager.pickup(&backend, &a).await.unwrap().unwrap();

        let queued = backend
            .run_cancel(run, Some("cancel-pending"))
            .await
            .unwrap();
        assert_eq!(queued.result["status"], "queued");
        assert!(matches!(
            manager
                .reject(&backend, &b, &offered.assignment_id, &report)
                .await,
            Err(DispatchError::Unauthorized)
        ));
        let mut stale = report.clone();
        stale.slots = 2;
        assert!(matches!(
            manager
                .reject(&backend, &a, &offered.assignment_id, &stale)
                .await,
            Err(DispatchError::Unauthorized)
        ));
        manager
            .reject(&backend, &a, &offered.assignment_id, &report)
            .await
            .unwrap();
        assert!(manager.pickup(&backend, &a).await.unwrap().is_none());
        assert!(manager
            .acknowledge(&a, &offered.assignment_id)
            .await
            .is_err());

        let assigned = manager.pickup(&backend, &b).await.unwrap().unwrap();
        assert_eq!(assigned.run.run_id, run);
        assert_ne!(assigned.assignment_id, offered.assignment_id);
        manager
            .acknowledge(&b, &assigned.assignment_id)
            .await
            .unwrap();
        assert!(manager
            .reject(&backend, &b, &assigned.assignment_id, &report)
            .await
            .is_err());
        assert!(manager.commands(&a).await.unwrap().is_empty());
        let commands = manager.commands(&b).await.unwrap();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0].run_id, run);
        assert_eq!(
            commands[0].command,
            crate::workflow_run::AgentRunCommand::Cancel
        );
        let trigger = crate::workflow_run::TriggerAuthorization {
            assignment_id: assigned.assignment_id,
            run_id: run.into(),
            path: vec![],
        };
        assert!(matches!(
            manager.authorize(&backend, &b, &trigger).await,
            Err(DispatchError::Conflict(_))
        ));
        manager
            .acknowledge_command(&b, &commands[0].command_id, None)
            .await
            .unwrap();

        // A revoked owner without a trigger or signed grant is safe to reclaim.
        manager
            .set_execution_policy("agent-b", workflow, false)
            .await
            .unwrap();
        manager.report(&a, stale).await.unwrap();
        let moved = manager.pickup(&backend, &a).await.unwrap().unwrap();
        assert_eq!(moved.run.run_id, run);
        assert!(manager
            .assigned_run(&b, &trigger.assignment_id)
            .await
            .is_err());
        manager.acknowledge(&a, &moved.assignment_id).await.unwrap();
        let replayed = manager.commands(&a).await.unwrap();
        assert_eq!(replayed[0].command_id, commands[0].command_id);
        backend.close().await.unwrap();
    }

    #[tokio::test]
    async fn workflow_agent_assignment_needs_explicit_permission_and_offline_grant_is_bound() {
        let root = tempfile::tempdir().unwrap();
        let backend = JournalBackend::open(root.path(), Default::default())
            .await
            .unwrap();
        let manager = backend.workflow_dispatcher().await.unwrap();
        let invitation = manager
            .invite(Some("agent-a"), vec!["pool:build".into()], 2)
            .await
            .unwrap();
        let credential = "a".repeat(64);
        for _ in 0..2 {
            manager
                .enroll(
                    &invitation.enrollment_token,
                    Enrollment {
                        agent_id: invitation.agent_id.clone(),
                        credential: credential.clone(),
                    },
                )
                .await
                .unwrap();
        }
        assert!(matches!(
            manager
                .enroll(
                    &invitation.enrollment_token,
                    Enrollment {
                        agent_id: invitation.agent_id,
                        credential: "b".repeat(64),
                    }
                )
                .await,
            Err(DispatchError::Unauthorized)
        ));
        manager
            .report(
                &credential,
                AgentReport {
                    runtime: flow_dispatcher::execution_protocol::contract::RUNTIME_ID.into(),
                    slots: 1,
                    tags: vec!["os:linux".into()],
                    custom_nodes: Vec::new(),
                },
            )
            .await
            .unwrap();

        let receipt = backend.workflow_create("managed", None).await.unwrap();
        let workflow = receipt.result["workflow_id"].as_str().unwrap();
        backend
            .workflow_update(
                workflow,
                json!({
                    "semantics": 2,
                    "runs_on": {"tags": ["pool:build", "os:linux"]},
                    "nodes": [{"id":"s","type":"start"}, {"id":"e","type":"end"}],
                    "edges": [{"from":"s","to":"e"}]
                }),
                None,
            )
            .await
            .unwrap();
        backend.workflow_publish(workflow, 1, None).await.unwrap();

        let start = || async {
            backend
                .run_start(workflow, None, json!(null), "manual", None, None)
                .await
                .unwrap()
                .result["run_id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let run = start().await;
        assert!(manager
            .pickup(&backend, &credential)
            .await
            .unwrap()
            .is_none());
        manager
            .set_execution_policy("agent-a", workflow, true)
            .await
            .unwrap();
        let bundle = manager
            .pickup(&backend, &credential)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bundle.run.run_id, run);
        assert!(bundle
            .run
            .execution
            .as_ref()
            .unwrap()
            .offline_grant
            .is_none());
        assert_eq!(
            manager
                .pickup(&backend, &credential)
                .await
                .unwrap()
                .unwrap()
                .assignment_id,
            bundle.assignment_id
        );
        manager
            .acknowledge(&credential, &bundle.assignment_id)
            .await
            .unwrap();
        let trigger = crate::workflow_run::TriggerAuthorization {
            assignment_id: bundle.assignment_id,
            run_id: run,
            path: Vec::new(),
        };
        manager
            .set_execution_policy("agent-a", workflow, false)
            .await
            .unwrap();
        assert!(matches!(
            manager.authorize(&backend, &credential, &trigger).await,
            Err(DispatchError::Unauthorized)
        ));
        manager
            .set_execution_policy("agent-a", workflow, true)
            .await
            .unwrap();
        manager
            .set_offline_policy("agent-a", workflow, 60)
            .await
            .unwrap();
        manager
            .authorize(&backend, &credential, &trigger)
            .await
            .unwrap();
        manager
            .set_state("agent-a", AgentState::Draining, false, 0)
            .await
            .unwrap();
        assert!(matches!(
            manager.authorize(&backend, &credential, &trigger).await,
            Err(DispatchError::Unauthorized)
        ));
        manager
            .set_state("agent-a", AgentState::Active, false, 0)
            .await
            .unwrap();
        manager
            .authorize(&backend, &credential, &trigger)
            .await
            .unwrap();
        assert!(manager
            .pickup(&backend, &credential)
            .await
            .unwrap()
            .is_none());
        manager
            .finish(
                &backend,
                &credential,
                crate::workflow_run::AgentRunResult {
                    assignment_id: trigger.assignment_id,
                    status: flow_dto::RunStatus::Cancelled,
                    output: None,
                    error: None,
                },
            )
            .await
            .unwrap();

        let second = start().await;
        let mut signed = manager
            .pickup(&backend, &credential)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(signed.run.run_id, second);
        assert!(signed
            .run
            .execution
            .as_ref()
            .unwrap()
            .offline_grant
            .is_some());
        signed.verify_offline_grant("agent-a").unwrap();
        assert!(signed.verify_offline_grant("agent-b").is_err());
        signed.run.input = flow_journal::StoredValue::Inline(json!("tampered"));
        assert!(signed.verify_offline_grant("agent-a").is_err());

        assert!(matches!(
            manager
                .set_state("agent-a", AgentState::Removed, false, 0)
                .await,
            Err(DispatchError::Conflict(_))
        ));
        manager
            .set_state("agent-a", AgentState::Removed, true, 0)
            .await
            .unwrap();
        assert!(matches!(
            manager
                .acknowledge(&credential, &signed.assignment_id)
                .await,
            Err(DispatchError::Unauthorized)
        ));
        backend.close().await.unwrap();
    }

    #[tokio::test]
    async fn list_exposes_execution_and_offline_policies_per_agent() {
        let root = tempfile::tempdir().unwrap();
        let backend = JournalBackend::open(root.path(), Default::default())
            .await
            .unwrap();
        let manager = backend.workflow_dispatcher().await.unwrap();
        for name in ["agent-a", "agent-b"] {
            manager.invite(Some(name), vec![], 1).await.unwrap();
        }
        manager
            .set_execution_policy("agent-a", "wf-zeta", true)
            .await
            .unwrap();
        manager
            .set_execution_policy("agent-a", "wf-alpha", false)
            .await
            .unwrap();
        manager
            .set_offline_policy("agent-a", "wf-zeta", 90)
            .await
            .unwrap();

        let list = manager.list().await.unwrap();
        let a = list.iter().find(|a| a.agent_id == "agent-a").unwrap();
        // 按 workflow_id 升序回显，allow=false 的显式拒绝也要看得到
        assert_eq!(
            a.execution_policies,
            vec![
                ExecutionPolicyView {
                    workflow_id: "wf-alpha".into(),
                    allowed: false
                },
                ExecutionPolicyView {
                    workflow_id: "wf-zeta".into(),
                    allowed: true
                },
            ]
        );
        assert_eq!(
            a.offline_policies,
            vec![OfflinePolicyView {
                workflow_id: "wf-zeta".into(),
                seconds: 90
            }]
        );
        let b = list.iter().find(|a| a.agent_id == "agent-b").unwrap();
        assert!(b.execution_policies.is_empty());
        assert!(b.offline_policies.is_empty());
        backend.close().await.unwrap();
    }
}
