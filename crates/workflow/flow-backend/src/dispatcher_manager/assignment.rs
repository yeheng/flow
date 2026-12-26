//! Whole-run pickup, atomic reassignment and receipt handling.
use super::{
    now_ms, token_hash, AgentReport, DispatchError, DispatcherManager, JournalBackend, Result,
    RunBundle, AGENT_ONLINE_SECS, MAX_BUNDLE_BYTES,
};
use flow_application::delegation::{DelegationService, OwnerEvidence};
use flow_domain::journal_state::Run;
use sqlx::{Row, SqliteConnection};
use std::{collections::HashMap, sync::Arc};

#[derive(PartialEq, Eq)]
enum OfferPlan {
    Blocked,
    Free,
    Replace {
        assignment: String,
        previous: String,
    },
}

impl DispatcherManager {
    pub(super) async fn held_for_restore(&self, run: &str) -> Result<bool> {
        Ok(
            sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM workflow_restore_holds WHERE run_id=?)",
            )
            .bind(run)
            .fetch_one(&self.pool)
            .await?,
        )
    }

    pub async fn restore_holds(&self) -> Result<Vec<serde_json::Value>> {
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT run_id, review_id, agent_id FROM workflow_restore_holds
             LEFT JOIN workflow_assignments USING (run_id) ORDER BY run_id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(run_id, review_id, agent_id)| {
                serde_json::json!({
                    "run_id": run_id, "review_id": review_id, "agent_id": agent_id
                })
            })
            .collect())
    }

    pub async fn confirm_restore(
        &self,
        backend: &JournalBackend,
        run: &str,
        review: &str,
    ) -> Result<()> {
        let _assignment = backend.workflow_assignment.lock().await;
        if backend.frozen()
            || !backend
                .run_status(run)
                .await?
                .is_some_and(|s| !s.terminal())
        {
            return Err(DispatchError::Conflict("restored run cannot be released"));
        }
        let changed =
            sqlx::query("DELETE FROM workflow_restore_holds WHERE run_id=? AND review_id=?")
                .bind(run)
                .bind(review)
                .execute(&self.pool)
                .await?;
        if changed.rows_affected() == 0 {
            return Err(DispatchError::Conflict("unknown or stale restore review"));
        }
        Ok(())
    }

    pub async fn assigned_run(&self, credential: &str, assignment: &str) -> Result<String> {
        sqlx::query_scalar(
            "SELECT run_id FROM workflow_released_assignments WHERE assignment_id = ? AND received = 1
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
        self.flush_delivery(backend).await?;
        self.close_assignment(&root).await
    }

    pub async fn outstanding_runs(&self, credential: &str) -> Result<Vec<String>> {
        let id = self.authenticate(credential).await?;
        Ok(sqlx::query_scalar(
            "SELECT run_id FROM workflow_released_assignments WHERE agent_id = ? AND received = 1 AND finished = 0
             ORDER BY assignment_id",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn pickup(
        &self,
        backend: &Arc<JournalBackend>,
        credential: &str,
    ) -> Result<Option<RunBundle>> {
        let _pickup = self.pickup_gate.lock().await;
        let id = self.authenticate(credential).await?;
        backend.ensure_delivery_worker().await;
        // Serialize ownership changes with local command routing and result acceptance.
        let mut assignment = backend.workflow_assignment.lock().await;
        self.flush_delivery(backend).await?;
        // A retry must get its original bundle even if that offer took the
        // last slot. Fetch capacity and receipt state for this identity only.
        let row = sqlx::query(
            "SELECT state, labels, slot_limit, report, last_seen_ms,
                    (SELECT bundle FROM workflow_released_assignments
                     WHERE agent_id = a.agent_id AND received = 0 AND finished = 0
                     ORDER BY assignment_id LIMIT 1) AS outstanding,
                    (SELECT count(*) FROM workflow_assignments
                     WHERE agent_id = a.agent_id AND finished = 0) AS used
             FROM workflow_agents a WHERE agent_id = ? AND credential_hash = ?
               AND state IN ('active','draining')",
        )
        .bind(&id)
        .bind(token_hash(credential))
        .fetch_optional(&self.pool)
        .await?
        .ok_or(DispatchError::Unauthorized)?;
        if let Some(bundle) = row.try_get::<Option<&str>, _>("outstanding")? {
            return Ok(Some(serde_json::from_str(bundle)?));
        }
        let now = now_ms();
        if row.try_get::<&str, _>("state")? != "active"
            || !row
                .try_get::<Option<i64>, _>("last_seen_ms")?
                .is_some_and(|seen| seen <= now && seen > now - AGENT_ONLINE_SECS * 1000)
        {
            return Ok(None);
        }
        let Some(report_json) = row.try_get::<Option<&str>, _>("report")? else {
            return Ok(None);
        };
        let report: AgentReport = serde_json::from_str(report_json)?;
        let slot_limit: u32 = row.try_get("slot_limit")?;
        let used: u32 = row.try_get("used")?;
        if DelegationService::available_limit(&report, slot_limit, used as usize).is_none() {
            return Ok(None);
        }
        let labels_json: &str = row.try_get("labels")?;
        let labels: Vec<String> = serde_json::from_str(labels_json)?;
        // Only the candidate and existing owners can affect eligibility.
        // Administrative views and unrelated offline grants are not needed.
        let allowed: Vec<(String, String)> = sqlx::query_as(
            "SELECT agent_id,workflow_id FROM workflow_execution_policies
             WHERE allowed=1 AND agent_id IN (
                SELECT ? UNION SELECT agent_id FROM workflow_assignments WHERE finished=0
             ) AND workflow_id IN (
                SELECT workflow_id FROM workflow_execution_policies WHERE agent_id=? AND allowed=1
             )",
        )
        .bind(&id)
        .bind(&id)
        .fetch_all(&self.pool)
        .await?;
        if allowed.is_empty() {
            return Ok(None);
        }
        let owners: HashMap<String, String> = sqlx::query_as::<_, (String, String)>(
            "SELECT run_id,agent_id FROM workflow_assignments WHERE finished=0",
        )
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .collect();
        let Some(selection) = DelegationService::for_pickup(
            &id,
            &report,
            &labels,
            slot_limit,
            owners,
            allowed
                .iter()
                .map(|(agent, workflow)| (agent.as_str(), workflow.as_str())),
        ) else {
            return Ok(None);
        };
        // Bound a poll even if new Runs keep arriving while we export.
        let mut run_id = String::new();
        for _ in 0..crate::journal::R_MAX {
            let Some(run) = backend
                .next_delegation_candidate(&run_id, |run| selection.accepts(run))
                .await
            else {
                break;
            };
            run_id.clone_from(&run.run_id);
            let plan = {
                let mut conn = self.pool.acquire().await?;
                Self::offer_plan(&mut conn, &run, &id, report_json, selection.slots()).await?
            };
            if plan == OfferPlan::Blocked {
                continue;
            }
            let assignment_id = crate::journal_commands::id();
            // The pickup gate prevents another offer during export. Commands
            // can proceed, so recheck the committed sequence before assigning.
            let seq = run.last_run_seq;
            drop(assignment);
            let prepared = backend.export_run_bundle(run, assignment_id.clone()).await;
            assignment = backend.workflow_assignment.lock().await;
            self.flush_delivery(backend).await?;
            let unchanged = backend
                .inspect_committed(|state| {
                    Ok(state
                        .runs
                        .get(&run_id)
                        .is_some_and(|r| !r.terminal() && r.last_run_seq == seq))
                })
                .await?;
            if backend.frozen() {
                return Ok(None);
            }
            if !unchanged {
                continue;
            }
            let mut bundle = match prepared {
                Ok(bundle) => bundle,
                // A failed replacement export must not terminalize a Run
                // that still has an owner. Only fresh admission can fail here.
                Err(crate::journal::JournalError::Journal(flow_journal::Error::Limit(_)))
                    if plan == OfferPlan::Free =>
                {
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
            // Never revoke the old owner before export. The old receipt,
            // command ACKs and progress survive any rejected or failed INSERT.
            let mut tx = self.pool.begin().await?;
            if let OfferPlan::Replace {
                ref assignment,
                ref previous,
            } = plan
            {
                let current =
                    Self::offer_plan(&mut tx, &bundle.run, &id, report_json, selection.slots())
                        .await?;
                if current != plan {
                    tx.rollback().await?;
                    continue;
                }
                Self::release_owner(&mut tx, &run_id, assignment, previous).await?;
            }
            let written = sqlx::query(
                "INSERT INTO workflow_assignments (assignment_id, run_id, agent_id, bundle)
                 SELECT ?, ?, agent_id, ? FROM workflow_agents
                 WHERE agent_id = ? AND credential_hash = ? AND state = 'active'
                   AND last_seen_ms >= ? AND report = ? AND labels = ?
                   AND slot_limit = ?
                   AND NOT EXISTS (SELECT 1 FROM workflow_assignment_rejections r
                                   WHERE r.run_id = ? AND r.agent_id = workflow_agents.agent_id
                                     AND (r.report IS NULL OR r.report = workflow_agents.report))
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
            .bind(report_json)
            .bind(labels_json)
            .bind(slot_limit)
            .bind(&run_id)
            .bind(&bundle.run.workflow_id)
            .bind(&bundle.run.workflow_id)
            .bind(offline_ttl)
            .bind(selection.slots())
            .execute(&mut *tx)
            .await?;
            if written.rows_affected() == 1 {
                tx.commit().await?;
                return Ok(Some(bundle));
            }
            tx.rollback().await?;
        }
        Ok(None)
    }

    // Read-only, both before export and under the final replacement transaction.
    async fn offer_plan(
        conn: &mut SqliteConnection,
        run: &Run,
        agent: &str,
        report: &str,
        slots: u32,
    ) -> Result<OfferPlan> {
        let eligible: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM workflow_execution_policies
                WHERE agent_id = ? AND workflow_id = ? AND allowed = 1
            ) AND NOT EXISTS (
                SELECT 1 FROM workflow_restore_holds WHERE run_id = ?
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
        .bind(&run.run_id)
        .bind(agent)
        .bind(report)
        .bind(agent)
        .bind(slots)
        .fetch_one(&mut *conn)
        .await?;
        if !eligible {
            return Ok(OfferPlan::Blocked);
        }

        // An old offer can be reclaimed if a different eligible Agent is ready
        // and the original owner was never allowed to execute, even offline.
        let owner = sqlx::query(
            "SELECT a.assignment_id, a.agent_id, a.finished,
                    json_extract(a.bundle, '$.run.execution.offline_grant') IS NOT NULL AS offline,
                    EXISTS (SELECT 1 FROM workflow_execution_policies p
                            WHERE p.agent_id = a.agent_id AND p.workflow_id = ? AND p.allowed = 1) AS allowed,
                    EXISTS (SELECT 1 FROM workflow_triggers t WHERE t.assignment_id = a.assignment_id) AS triggered,
                    EXISTS (SELECT 1 FROM workflow_operation_grants g WHERE g.assignment_id = a.assignment_id) AS granted
             FROM workflow_assignments a WHERE a.run_id = ?",
        )
        .bind(&run.workflow_id)
        .bind(&run.run_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some(owner) = owner else {
            return Ok(OfferPlan::Free);
        };
        let previous: String = owner.try_get("agent_id")?;
        let evidence = OwnerEvidence {
            finished: owner.try_get("finished")?,
            offline_grant: owner.try_get("offline")?,
            permission: owner.try_get("allowed")?,
            triggered: owner.try_get("triggered")?,
            operation_grant: owner.try_get("granted")?,
        };
        if !evidence.reclaimable(&previous, agent) {
            return Ok(OfferPlan::Blocked);
        }
        let assignment: String = owner.try_get("assignment_id")?;
        Ok(OfferPlan::Replace {
            assignment,
            previous,
        })
    }

    async fn release_owner(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        assignment: &str,
        previous: &str,
    ) -> Result<()> {
        // The previous Agent may have imported and synced admission facts.
        // No execution was authorized and the old copy cannot be reused.
        sqlx::query("DELETE FROM workflow_run_progress WHERE assignment_id = ?")
            .bind(assignment)
            .execute(&mut **tx)
            .await?;
        sqlx::query("DELETE FROM workflow_fact_pages WHERE assignment_id = ?")
            .bind(assignment)
            .execute(&mut **tx)
            .await?;
        sqlx::query("DELETE FROM workflow_assignments WHERE assignment_id = ?")
            .bind(assignment)
            .execute(&mut **tx)
            .await?;
        // Signals and cancels may have reached the old local journal
        // before it received an execution lease. Replay them on the new owner.
        sqlx::query(
            "UPDATE workflow_commands SET acknowledged = 0, error = NULL
                     WHERE root_run_id = ? AND acknowledged = 1",
        )
        .bind(run_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO workflow_assignment_rejections (run_id, agent_id, report)
                     VALUES (?, ?, NULL)
                     ON CONFLICT(run_id, agent_id) DO UPDATE SET report = NULL",
        )
        .bind(run_id)
        .bind(previous)
        .execute(&mut **tx)
        .await?;
        Ok(())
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
               AND run_id NOT IN (SELECT run_id FROM workflow_restore_holds)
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
             AND run_id NOT IN (SELECT run_id FROM workflow_restore_holds)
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
}
