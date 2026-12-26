//! Journal-owned delivery intents and the restartable Dispatch projection.
//! All routing, projection and assignment closure share workflow_assignment.
use super::{DispatchError, DispatcherManager, JournalBackend, Result, MAX_BUNDLE_BYTES};
use crate::journal::{CommandReceipt, JournalError};
use crate::workflow_run::AgentRunCommand;
use flow_journal::{StoredValue, VALUE_BUDGET};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use std::sync::atomic::Ordering;
use std::{sync::Arc, time::Duration};

#[derive(Serialize, Deserialize)]
pub(crate) struct Delivery {
    command_id: String,
    root_run_id: String,
    run_id: String,
    request_key: String,
    body: StoredValue,
}

fn storage(error: impl std::fmt::Display) -> JournalError {
    JournalError::Storage(error.to_string())
}

impl JournalBackend {
    pub(crate) async fn hold_restored_runs(&self) -> std::result::Result<(), JournalError> {
        let _assignment = self.workflow_assignment.lock().await;
        // The backup can predate even the first offer, including its offline grant.
        let runs = self.delegation_candidates(|_| true).await;
        if !runs.is_empty() {
            let manager = self.workflow_dispatcher().await.map_err(storage)?;
            sqlx::query(
                "INSERT OR REPLACE INTO workflow_restore_holds (run_id, review_id)
                         SELECT value, ? FROM json_each(?)",
            )
            .bind(crate::journal_commands::id())
            .bind(serde_json::to_string(&runs)?)
            .execute(&manager.pool)
            .await
            .map_err(storage)?;
        }
        Ok(())
    }

    pub(crate) async fn start_delivery_recovery(
        self: &Arc<Self>,
    ) -> std::result::Result<(), JournalError> {
        if self
            .journal()
            .root()
            .join(flow_journal::maintenance::WORKFLOW_DISPATCH_DATABASE)
            .is_file()
        {
            self.reconcile_delivery().await.map_err(storage)?;
            self.ensure_delivery_worker().await;
        }
        Ok(())
    }

    pub(super) async fn ensure_delivery_worker(self: &Arc<Self>) {
        let mut worker_slot = self.delivery_worker.lock().await;
        if worker_slot.is_some() || self.cancellation().is_cancelled() {
            return;
        }
        let weak = Arc::downgrade(self);
        let cancel = self.cancellation();
        let worker = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(10)) => {}
                }
                let Some(backend) = weak.upgrade() else { break };
                if let Err(error) = backend.reconcile_delivery().await {
                    tracing::warn!(%error, "workflow delivery reconciliation failed");
                }
            }
        });
        *worker_slot = Some(worker);
    }

    pub(super) async fn reconcile_delivery(&self) -> Result<()> {
        let _assignment = self.workflow_assignment.lock().await;
        let manager = self.workflow_dispatcher().await?;
        manager.flush_delivery(self).await?;
        // A rejected offer can have pending commands without an owner.
        let active: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT a.run_id, CASE n.state WHEN 'removed' THEN a.assignment_id END
             FROM workflow_assignments a JOIN workflow_agents n USING (agent_id)
             WHERE a.finished=0
             UNION SELECT run_id, NULL FROM workflow_restore_holds
             UNION SELECT root_run_id, NULL FROM workflow_commands WHERE acknowledged=0",
        )
        .fetch_all(&manager.pool)
        .await?;
        for (run, abandoned) in active {
            let status = self.run_status(&run).await?;
            let mut over = status.is_some_and(|status| status.terminal());
            if let Some(assignment_id) = abandoned.filter(|_| !over) {
                // 强制移除的 Runner 不会再交回结果，取消和裁决也只会一直排队等它，
                // 所以它手上的 Run 就地了结。
                let error = "执行它的 Agent 已被强制移除，进度无法取回；\
                             已授权的外部操作可能已经发生，请到对方系统核对";
                let lost = crate::workflow_run::AgentRunResult {
                    assignment_id,
                    status: flow_dto::RunStatus::Failed,
                    output: None,
                    error: Some(error.into()),
                };
                self.accept_agent_result(&run, lost).await?;
                over = true;
            }
            if over {
                manager.close_assignment(&run).await?;
            }
        }
        Ok(())
    }
}

impl DispatcherManager {
    pub async fn commands(
        &self,
        credential: &str,
    ) -> Result<Vec<crate::workflow_run::QueuedRunCommand>> {
        let agent = self.authenticate(credential).await?;
        let rows = sqlx::query(
            // Bound the FIFO prefix in bytes as well as count. Reserve space
            // for the two identifiers, JSON envelope and array delimiters.
            "WITH pending AS (
               SELECT c.position, length(CAST(c.command AS BLOB)) + 2048 AS bytes
               FROM workflow_commands c
               JOIN workflow_released_assignments a ON a.run_id = c.root_run_id
               WHERE a.agent_id = ? AND a.received = 1 AND a.finished = 0 AND c.acknowledged = 0
               ORDER BY c.position LIMIT 32
             ), batch AS (
               SELECT position, SUM(bytes) OVER (ORDER BY position) AS total FROM pending
             )
             SELECT c.command_id,c.run_id,c.command FROM batch b JOIN workflow_commands c USING(position)
             WHERE b.total <= ? ORDER BY c.position",
        )
        .bind(agent)
        .bind(MAX_BUNDLE_BYTES as i64)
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
            "UPDATE workflow_commands SET
                acknowledged = CASE WHEN ?1 IS NOT NULL AND json_extract(command, '$.kind') = 'cancel'
                                    THEN acknowledged ELSE 1 END,
                error = CASE WHEN acknowledged = 0 THEN ?1 ELSE error END
             WHERE command_id = ?2 AND root_run_id IN (SELECT run_id FROM workflow_released_assignments
                                                       WHERE agent_id = ?3 AND received = 1 AND finished = 0)",
        ).bind(error).bind(command).bind(agent).execute(&self.pool).await?;
        if written.rows_affected() == 0 {
            return Err(DispatchError::Unauthorized);
        }
        Ok(())
    }

    pub(crate) async fn delivery_diagnostics(&self) -> Result<Value> {
        let (active, queued, cursor): (i64, i64, Option<String>) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM workflow_assignments WHERE finished=0),
                    (SELECT COUNT(*) FROM workflow_commands WHERE acknowledged=0),
                    (SELECT lsn FROM workflow_delivery_cursor WHERE singleton=1)",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(
            json!({"active_assignments":active,"pending_commands":queued,
            "projection_lsn":cursor,"projection_pending":self.delivery_dirty.load(Ordering::Relaxed)}),
        )
    }

    /// Live projection status is separate from the immutable acceptance receipt.
    pub async fn delivery_state(&self, scope: &str, request_id: &str) -> Result<&'static str> {
        let (kind, run) = scope
            .strip_prefix("run.")
            .and_then(|s| s.split_once(':'))
            .ok_or(DispatchError::Invalid("invalid command scope"))?;
        let row: Option<(i64, Option<String>)> = sqlx::query_as(
            "SELECT acknowledged,error FROM workflow_commands WHERE run_id=? AND request_key=?",
        )
        .bind(run)
        .bind(format!("{kind}:{request_id}"))
        .fetch_optional(&self.pool)
        .await?;
        Ok(match row {
            None => "pending_projection",
            Some((0, _)) => "queued",
            Some((1, None)) => "acknowledged",
            Some((1, Some(_))) => "rejected",
            Some((2, _)) => "unconfirmed",
            Some(_) => return Err(DispatchError::Invalid("invalid delivery state")),
        })
    }

    pub(super) async fn close_assignment(&self, root: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM workflow_restore_holds WHERE run_id=?")
            .bind(root)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE workflow_assignments SET finished=1 WHERE run_id=? AND finished=0")
            .bind(root)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE workflow_commands SET acknowledged=2
                     WHERE root_run_id=? AND acknowledged=0",
        )
        .bind(root)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn route_command(
        &self,
        backend: &JournalBackend,
        run: &str,
        request_id: Option<&str>,
        scope: &str,
        request: &Value,
        command: &AgentRunCommand,
    ) -> std::result::Result<Option<CommandReceipt>, JournalError> {
        let root: Option<String> = sqlx::query_scalar(
            "SELECT a.run_id FROM workflow_assignments a WHERE a.finished=0 AND
             (a.run_id=? OR EXISTS (SELECT 1 FROM workflow_triggers t
              WHERE t.run_id=? AND t.assignment_id=a.assignment_id))",
        )
        .bind(run)
        .bind(run)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        let root_id = root.as_deref().unwrap_or(run);
        if self.held_for_restore(root_id).await.map_err(storage)? {
            if run == root_id && matches!(command, AgentRunCommand::Cancel) {
                return Ok(None);
            }
            return Err(
                flow_journal::Error::Conflict("restored run awaiting review".into()).into(),
            );
        }
        let Some(root_run_id) = root else {
            return Ok(None);
        };
        // The result commit may have outlived its caller, leaving the
        // assignment open until reconciliation. Don't route to a dead owner.
        backend.inspect_committed(|_| Ok(())).await?;
        if backend
            .run_status(&root_run_id)
            .await?
            .is_some_and(|s| s.terminal())
        {
            return Ok(None);
        }
        let command_id = crate::journal_commands::id();
        let kind = command.kind();
        let request_key = format!("{kind}:{}", request_id.unwrap_or(&command_id));
        // A pre-upgrade crash could leave a queue row without a receipt.
        let legacy: Option<(String, String)> = sqlx::query_as(
            "SELECT command_id,command FROM workflow_commands WHERE run_id=? AND request_key=?",
        )
        .bind(run)
        .bind(&request_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        let command_id = if let Some((id, body)) = legacy {
            if serde_json::from_str::<AgentRunCommand>(&body)? != *command {
                return Err(
                    flow_journal::Error::Conflict("different workflow command".into()).into(),
                );
            }
            id
        } else {
            command_id
        };
        let value = backend
            .prepare_json(serde_json::to_value(command)?, VALUE_BUDGET)
            .await?;
        let delivery = Delivery {
            command_id,
            root_run_id,
            run_id: run.into(),
            request_key,
            body: value.stored().clone(),
        };
        self.delivery_dirty.store(true, Ordering::Relaxed);
        let receipt = backend
            .commit_command(
                scope,
                request_id,
                request,
                Some(run),
                vec![value],
                Some(delivery),
                |_| {
                    Ok((
                        vec![],
                        json!({"delivered":false,"status":"queued","signal_id":request_id}),
                    ))
                },
            )
            .await?;
        // After acceptance a projection error cannot undo the receipt.
        if let Err(error) = self.flush_delivery(backend).await {
            tracing::warn!(%error, "workflow delivery deferred");
        }
        Ok(Some(receipt))
    }

    pub(super) async fn flush_delivery(&self, backend: &JournalBackend) -> Result<()> {
        if !self.delivery_dirty.load(Ordering::Relaxed) {
            return Ok(());
        }
        // Wait for an accepted transaction even if its caller was cancelled.
        let upper = backend
            .inspect_committed(|state| Ok(state.applied_lsn))
            .await?;
        let journal = backend.journal();
        let identity = journal.id();
        let cursor: Option<(String, String)> =
            sqlx::query_as("SELECT journal_id,lsn FROM workflow_delivery_cursor WHERE singleton=1")
                .fetch_optional(&self.pool)
                .await?;
        let mut after = match cursor {
            None => 0,
            Some((id, lsn)) if id == identity => lsn
                .parse()
                .map_err(|_| DispatchError::Invalid("invalid delivery cursor"))?,
            _ => return Err(DispatchError::Invalid("foreign dispatch database")),
        };
        if after > upper {
            return Err(DispatchError::Invalid("dispatch ahead of journal"));
        }
        while after < upper {
            let root = backend.journal().root().to_owned();
            let id = identity.to_owned();
            let next = tokio::task::spawn_blocking(move || -> Result<_> {
                let Some(tx) = flow_journal::tail::next_delivery(&root, &id, after, upper)
                    .map_err(JournalError::from)?
                else {
                    return Ok(None);
                };
                let event = tx
                    .events
                    .into_iter()
                    .find(|e| {
                        e.kind == flow_journal::EventKind::Command
                            && e.payload.get("delivery").is_some()
                    })
                    .ok_or(DispatchError::Invalid("missing delivery intent"))?;
                let intent: Delivery = serde_json::from_value(event.payload["delivery"].clone())?;
                let body =
                    flow_journal::value::materialize(&root, tx.lsn, &intent.body, VALUE_BUDGET)
                        .map_err(JournalError::from)?;
                let command = serde_json::from_value::<AgentRunCommand>(body)?;
                Ok(Some((tx.lsn, intent, serde_json::to_string(&command)?)))
            })
            .await
            .map_err(storage)??;
            let mut tx = self.pool.begin().await?;
            if let Some((lsn, intent, body)) = next {
                let written = sqlx::query(
                    "INSERT INTO workflow_commands(command_id,root_run_id,run_id,request_key,command)
                     VALUES(?,?,?,?,?) ON CONFLICT(run_id,request_key) DO UPDATE SET command=excluded.command
                     WHERE workflow_commands.command_id=excluded.command_id AND workflow_commands.root_run_id=excluded.root_run_id")
                    .bind(intent.command_id).bind(intent.root_run_id).bind(intent.run_id)
                    .bind(intent.request_key).bind(body).execute(&mut *tx).await?;
                if written.rows_affected() != 1 {
                    return Err(DispatchError::Conflict("delivery identity mismatch"));
                }
                after = lsn;
            } else {
                after = upper;
            }
            sqlx::query(
                "INSERT INTO workflow_delivery_cursor(singleton,journal_id,lsn) VALUES(1,?,?)
                         ON CONFLICT(singleton) DO UPDATE SET lsn=excluded.lsn",
            )
            .bind(identity)
            .bind(after.to_string())
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
        }
        self.delivery_dirty.store(false, Ordering::Relaxed);
        Ok(())
    }
}
