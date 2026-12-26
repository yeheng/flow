//! Offline grants, online trigger leases and operation grants for whole-workflow agents.
use super::{
    now_ms, token_hash, valid_name, DispatchError, DispatcherManager, JournalBackend, Result,
    RunBundle,
};
use crate::execution::dispatch::WorkflowPermit;
use flow_application::delegation::{LeaseEvidence, OperationReview};
use ring::signature::{Ed25519KeyPair, KeyPair};
use sqlx::Row;
use std::sync::Arc;

impl DispatcherManager {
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

    pub(super) async fn delegate_offline(
        &self,
        agent: &str,
        bundle: &mut RunBundle,
    ) -> Result<i64> {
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

    pub async fn authorize(
        &self,
        backend: &JournalBackend,
        credential: &str,
        authorization: &crate::workflow_run::TriggerAuthorization,
    ) -> Result<()> {
        let _assignment = backend.workflow_assignment.lock().await;
        self.flush_delivery(backend).await?;
        let (root, received): (String, bool) = sqlx::query_as(
            "SELECT run_id, received FROM workflow_released_assignments WHERE assignment_id = ?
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
        let (root_started, pending_command, pending_cancel): (bool, bool, bool) = sqlx::query_as(
            "SELECT EXISTS (SELECT 1 FROM workflow_triggers WHERE assignment_id = ?1 AND path = '[]'),
                    EXISTS (SELECT 1 FROM workflow_commands
                            WHERE root_run_id = ?2 AND run_id = ?2 AND acknowledged = 0),
                    EXISTS (SELECT 1 FROM workflow_commands
                            WHERE root_run_id = ?2 AND run_id = ?2 AND acknowledged = 0
                              AND json_extract(command, '$.kind') = 'cancel')",
        )
        .bind(&authorization.assignment_id)
        .bind(&root)
        .fetch_one(&mut *tx)
        .await?;
        let lease = LeaseEvidence {
            root_started,
            pending_command,
            pending_cancel,
        };
        if lease.blocks_execution() {
            return Err(DispatchError::Conflict(
                "workflow commands pending delivery",
            ));
        }
        let path = serde_json::to_string(&authorization.path)?;
        let known: Option<String> = sqlx::query_scalar(
            "SELECT (SELECT t.run_id FROM workflow_triggers t
                     WHERE t.assignment_id = a.assignment_id AND t.path = ?)
             FROM workflow_released_assignments a
             WHERE a.assignment_id = ? AND a.received = 1 AND a.finished = 0
               AND a.agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                                 AND (state = 'active' OR (state = 'draining' AND drain_until_ms > ?)))
               AND EXISTS (SELECT 1 FROM workflow_execution_policies p
                           WHERE p.agent_id = a.agent_id AND p.workflow_id = ? AND p.allowed = 1)",
        )
        .bind(&path)
        .bind(&authorization.assignment_id)
        .bind(token_hash(credential))
        .bind(now_ms())
        .bind(&run.workflow_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DispatchError::Unauthorized)?;
        // 续租没有新事实，不写库：每个在飞 Run 每两秒续一次，写了就是一次刷盘。
        // Master 是否还能落盘由每轮的 report 证明。
        if let Some(run_id) = known {
            return (run_id == authorization.run_id)
                .then_some(())
                .ok_or(DispatchError::Unauthorized);
        }
        sqlx::query("INSERT INTO workflow_triggers (assignment_id, path, run_id) VALUES (?, ?, ?)")
            .bind(&authorization.assignment_id)
            .bind(path)
            .bind(&authorization.run_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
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
        let prior: Option<(String, String)> = sqlx::query_as(
            "SELECT fingerprint, CASE WHEN decision='pending' AND COALESCE(deadline_ms,0) <= ?
                                       THEN 'denied' ELSE decision END FROM workflow_operation_grants
             WHERE assignment_id = ? AND operation_id = ?",
        )
        .bind(now_ms())
        .bind(&command.trigger.assignment_id)
        .bind(&command.operation_id)
        .fetch_optional(&self.pool)
        .await?;
        let approved = match OperationReview::from_prior(
            &fingerprint,
            prior
                .as_ref()
                .map(|(old, decision)| (old.as_str(), decision.as_str())),
        ) {
            OperationReview::Reject => return Err(DispatchError::Unauthorized),
            OperationReview::Approved => true,
            OperationReview::Evaluate => false,
        };
        let values = crate::execution::dispatch::workflow_operation_requirements(
            backend, run, command, approved,
        )
        .await?;
        let (values, decision, deadline) = match values {
            WorkflowPermit::Granted(values) => (Some(values), "granted", None),
            WorkflowPermit::Pending { deadline } => (None, "pending", Some(deadline)),
        };
        // 决定没变就不写库：等人工批准时 Runner 每 250ms 问一次。
        let unchanged: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM workflow_operation_grants g
                 JOIN workflow_released_assignments a USING (assignment_id)
                 WHERE g.assignment_id = ? AND g.operation_id = ? AND g.fingerprint = ?
                   AND (g.decision IN ('approved','granted') OR g.decision = ?)
                   AND a.finished = 0 AND a.received = 1
                   AND a.agent_id = (SELECT agent_id FROM workflow_agents WHERE credential_hash = ?
                                     AND state IN ('active','draining')))",
        )
        .bind(&command.trigger.assignment_id)
        .bind(&command.operation_id)
        .bind(&fingerprint)
        .bind(decision)
        .bind(token_hash(credential))
        .fetch_one(&self.pool)
        .await?;
        if unchanged {
            return values.ok_or(DispatchError::ApprovalPending);
        }
        let changed = sqlx::query(
            "INSERT INTO workflow_operation_grants (assignment_id, operation_id, run_id, node_id, fingerprint, decision, deadline_ms)
             SELECT assignment_id, ?, ?, ?, ?, ?, ? FROM workflow_released_assignments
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
        .bind(&fingerprint).bind(decision).bind(deadline)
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
             JOIN workflow_released_assignments a ON a.assignment_id = g.assignment_id
             WHERE g.decision = 'pending' AND g.deadline_ms > ? AND a.finished = 0
             ORDER BY g.assignment_id, g.operation_id LIMIT 256",
        )
        .bind(now_ms())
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
               AND (decision = ? OR (decision = 'pending' AND deadline_ms > unixepoch('subsec') * 1000))
               AND EXISTS (SELECT 1 FROM workflow_released_assignments a WHERE a.assignment_id = ? AND a.finished = 0)",
        )
        .bind(decision).bind(assignment).bind(operation).bind(fingerprint).bind(decision).bind(assignment)
        .execute(&self.pool).await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::NotFound);
        }
        Ok(())
    }
}
