//! Runner progress, synchronization cursors and fact pages.
use super::{
    now_ms, token_hash, DispatchError, DispatcherManager, JournalBackend, Result, AGENT_ONLINE_SECS,
};
use sqlx::Row;

impl DispatcherManager {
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

    /// Runner 对根 Run 的最近一次上报；没有分配或尚未上报时为空。
    pub(crate) async fn reported_progress(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::workflow_run::AgentRunProgress>> {
        let body: Option<String> = sqlx::query_scalar(
            "SELECT p.body FROM workflow_assignments a JOIN workflow_run_progress p
                 ON p.assignment_id = a.assignment_id AND p.run_id = a.run_id
             WHERE a.run_id = ?",
        )
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(body.map(|body| serde_json::from_str(&body)).transpose()?)
    }

    pub async fn run_status(&self, run_id: &str) -> Result<serde_json::Value> {
        if self.held_for_restore(run_id).await? {
            return Ok(serde_json::json!({"state":"awaiting_review"}));
        }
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
}
