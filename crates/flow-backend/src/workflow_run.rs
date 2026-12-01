//! Portable run snapshots and the execution gate for complete workflow agents.

use std::{
    collections::BTreeMap,
    sync::RwLock,
    time::{Duration, Instant},
};

use flow_dispatcher::execution_protocol::message::PermitCredential;
use flow_domain::journal_state::OfflineGrant;
use flow_domain::journal_state::Run;
use flow_journal::{value::PreparedValue, Event, EventKind, StoredValue, VALUE_BUDGET};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::journal::{JournalBackend, JournalError};

pub const MAX_BUNDLE_BYTES: usize = 32 * 1024 * 1024;
pub const ONLINE_LEASE: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunBundle {
    pub assignment_id: String,
    pub run: Run,
    pub values: BTreeMap<String, Value>,
}

pub(crate) fn bundle_digest(bundle: &RunBundle) -> Result<String, JournalError> {
    let mut unsigned = bundle.clone();
    if let Some(execution) = &mut unsigned.run.execution {
        execution.offline_grant = None;
    }
    Ok(flow_journal::codec::fingerprint(
        &serde_json::to_value(unsigned)?,
        MAX_BUNDLE_BYTES,
    )?)
}

pub(crate) fn grant_message(grant: &OfflineGrant) -> Vec<u8> {
    serde_json::to_vec(&(
        "flow.workflow.offline/v1",
        &grant.agent_id,
        &grant.assignment_id,
        &grant.root_run_id,
        &grant.bundle_digest,
        grant.issued_ms,
        grant.expires_ms,
    ))
    .expect("offline grant fields serialize")
}

impl RunBundle {
    /// The grant and verification key arrive together on the authenticated master link.
    pub fn verify_offline_grant(&self, agent: &str) -> Result<(), JournalError> {
        let Some(grant) = self
            .run
            .execution
            .as_ref()
            .and_then(|execution| execution.offline_grant.as_ref())
        else {
            return Ok(());
        };
        if grant.agent_id != agent
            || grant.root_run_id != self.run.run_id
            || grant.assignment_id != self.assignment_id
            || grant.bundle_digest != bundle_digest(self)?
            || !valid_grant(grant)
        {
            return Err(invalid("invalid offline workflow authorization"));
        }
        Ok(())
    }
}

fn valid_grant(grant: &OfflineGrant) -> bool {
    let ttl = grant.expires_ms.saturating_sub(grant.issued_ms);
    if !(1..=crate::dispatcher_manager::MAX_OFFLINE_MS).contains(&ttl) {
        return false;
    }
    let (Ok(key), Ok(signature)) = (
        hex::decode(&grant.public_key),
        hex::decode(&grant.signature),
    ) else {
        return false;
    };
    ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, key)
        .verify(&grant_message(grant), &signature)
        .is_ok()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerAuthorization {
    pub assignment_id: String,
    pub run_id: String,
    pub path: Vec<String>,
}

impl TriggerAuthorization {
    pub(crate) fn matches(&self, root: &Run) -> bool {
        if self.path.is_empty() {
            return self.run_id == root.run_id;
        }
        if self.run_id == root.run_id
            || !flow_dispatcher::workflow_agent::valid_name(&self.run_id)
            || self.path.len() > flow_domain::MAX_SUB_WORKFLOW_DEPTH as usize
        {
            return false;
        }
        let Some(execution) = &root.execution else {
            return false;
        };
        let root_key = format!("{}@{}", root.workflow_id, root.workflow_version);
        let mut definition = root_key.as_str();
        for node in &self.path {
            let Some(child) = execution.bindings.get(&format!("{definition}/{node}")) else {
                return false;
            };
            definition = child;
        }
        true
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRunResult {
    pub assignment_id: String,
    pub status: flow_dto::RunStatus,
    pub output: Option<AgentOutput>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRunProgress {
    pub trigger: TriggerAuthorization,
    pub run_seq: u64,
    pub status: flow_dto::RunStatus,
    pub nodes: Vec<AgentNodeProgress>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AgentFactCursor {
    pub lsn: u64,
    pub event_index: usize,
}

impl Default for AgentFactCursor {
    fn default() -> Self {
        Self {
            lsn: 1,
            event_index: 0,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentFactBatch {
    pub trigger: TriggerAuthorization,
    pub from: AgentFactCursor,
    pub next: AgentFactCursor,
    pub events: Vec<flow_journal::page::PositionedEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentNodeProgress {
    pub node_id: String,
    pub status: flow_domain::journal_state::NodeStatus,
    pub dispatch_id: String,
    pub operation_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentOutput {
    value: Value,
}

pub(crate) struct AgentRunGate {
    leases: RwLock<BTreeMap<String, Instant>>,
    client: reqwest::Client,
    credentials_url: reqwest::Url,
    credential: String,
}

impl AgentRunGate {
    pub(crate) fn allows(&self, run_id: &str) -> bool {
        self.leases
            .read()
            .unwrap()
            .get(run_id)
            .is_some_and(|until| Instant::now() < *until)
    }

    pub(crate) async fn operation_credentials(
        &self,
        request: &AgentOperation,
    ) -> Result<Vec<PermitCredential>, JournalError> {
        while self.allows(&request.trigger.run_id) {
            let response = self
                .client
                .post(self.credentials_url.clone())
                .bearer_auth(&self.credential)
                .json(request)
                .send()
                .await;
            if let Ok(response) = response {
                match response.status() {
                    reqwest::StatusCode::OK => {
                        let mut response = response;
                        let mut bytes = Vec::new();
                        while let Some(chunk) = response
                            .chunk()
                            .await
                            .map_err(|_| invalid("master credential delivery interrupted"))?
                        {
                            if chunk.len() > (128 * 1024usize).saturating_sub(bytes.len()) {
                                return Err(invalid(
                                    "master credential response exceeds byte limit",
                                ));
                            }
                            bytes.extend_from_slice(&chunk);
                        }
                        if self.allows(&request.trigger.run_id) {
                            return Ok(serde_json::from_slice(&bytes)?);
                        }
                        break;
                    }
                    reqwest::StatusCode::UNAUTHORIZED
                    | reqwest::StatusCode::FORBIDDEN
                    | reqwest::StatusCode::BAD_REQUEST => {
                        return Err(flow_journal::Error::Forbidden(
                            "master denied node operation".into(),
                        )
                        .into());
                    }
                    _ => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Err(invalid("workflow agent execution authorization expired"))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentOperation {
    pub trigger: TriggerAuthorization,
    pub node_id: String,
    pub dispatch_id: String,
    pub operation_id: String,
    pub request: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentRunCommand {
    Cancel,
    Signal {
        node_id: String,
        payload: Value,
        expected_dispatch: Option<String>,
        #[serde(default)]
        invocation: bool,
    },
    Adjudicate {
        node_id: String,
        operation_id: String,
        reason: String,
        output: Value,
        decision: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedRunCommand {
    pub command_id: String,
    pub run_id: String,
    pub command: AgentRunCommand,
}

impl JournalBackend {
    pub async fn agent_fact_page(
        &self,
        trigger: TriggerAuthorization,
        from: AgentFactCursor,
    ) -> Result<Option<AgentFactBatch>, JournalError> {
        use flow_journal::page::{self, Cursor, Filter};
        let journal_id = self.journal().id().to_owned();
        let root = self.journal().root().to_owned();
        let upper = self.journal().durable_lsn();
        if from.lsn > upper {
            return Ok(None);
        }
        let mut cursor = Cursor::first(
            journal_id.clone(),
            trigger.run_id.clone(),
            Filter::All,
            upper,
        )
        .with_next_lsn(from.lsn);
        cursor.event_index = from.event_index;
        tokio::task::spawn_blocking(move || {
            let page = page::page(
                &root,
                &journal_id,
                &trigger.run_id,
                Filter::All,
                cursor,
                upper,
                64,
            )?;
            let next = page.next_cursor.map_or(
                AgentFactCursor {
                    lsn: upper.saturating_add(1),
                    event_index: 0,
                },
                |cursor| AgentFactCursor {
                    lsn: cursor.next_lsn,
                    event_index: cursor.event_index,
                },
            );
            Ok(Some(AgentFactBatch {
                trigger,
                from,
                next,
                events: page.events,
            }))
        })
        .await
        .map_err(|error| JournalError::Storage(error.to_string()))?
    }

    pub async fn agent_run_tree(
        &self,
        root: &str,
    ) -> Result<Vec<TriggerAuthorization>, JournalError> {
        let mut pending = vec![root.to_owned()];
        let mut result = Vec::new();
        while let Some(id) = pending.pop() {
            if let Some(progress) = self.agent_progress(&id).await? {
                result.push(progress.trigger);
                pending.extend(
                    self.run_children(&id, self.journal().durable_lsn())
                        .await?
                        .into_values(),
                );
            }
        }
        Ok(result)
    }
    pub(crate) async fn queue_agent_command(
        &self,
        run_id: &str,
        request_id: Option<&str>,
        scope: &str,
        request: &Value,
        command: AgentRunCommand,
    ) -> Result<Option<crate::journal::CommandReceipt>, JournalError> {
        if self.workflow_agent.get().is_some() {
            return Ok(None);
        }
        if !self
            .journal()
            .root()
            .join("workflow-dispatch.sqlite")
            .is_file()
        {
            return Ok(None);
        }
        let manager = self
            .workflow_dispatcher()
            .await
            .map_err(|error| JournalError::Storage(error.to_string()))?;
        let queued = manager
            .queue_command(run_id, request_id, command)
            .await
            .map_err(|error| JournalError::Storage(error.to_string()))?;
        if !queued {
            return Ok(None);
        }
        Ok(Some(
            self.command_for_run(run_id, scope, request_id, request, |_| {
                Ok((
                    vec![],
                    json!({"delivered":false,"status":"queued","signal_id":request_id}),
                ))
            })
            .await?,
        ))
    }

    pub async fn apply_agent_command(&self, command: QueuedRunCommand) -> Result<(), JournalError> {
        match command.command {
            AgentRunCommand::Cancel => {
                self.run_cancel(&command.run_id, Some(&command.command_id))
                    .await?
            }
            AgentRunCommand::Signal {
                node_id,
                payload,
                expected_dispatch,
                invocation,
            } => {
                if invocation {
                    self.invocation_signal(&command.run_id, &node_id, payload, &command.command_id)
                        .await?
                } else {
                    self.run_signal_bound(
                        &command.run_id,
                        &node_id,
                        payload,
                        Some(&command.command_id),
                        expected_dispatch.as_deref(),
                    )
                    .await?
                }
            }
            AgentRunCommand::Adjudicate {
                node_id,
                operation_id,
                reason,
                output,
                decision,
            } => {
                self.run_adjudicate(
                    &command.run_id,
                    &node_id,
                    &operation_id,
                    &reason,
                    output,
                    &decision,
                    &command.command_id,
                )
                .await?
            }
        };
        Ok(())
    }
    /// Enable the external execution gate before starting the local coordinator.
    pub fn enable_workflow_agent(
        &self,
        client: reqwest::Client,
        credentials_url: reqwest::Url,
        credential: String,
    ) -> Result<(), JournalError> {
        self.workflow_agent
            .set(AgentRunGate {
                leases: RwLock::default(),
                client,
                credentials_url,
                credential,
            })
            .map_err(|_| invalid("workflow agent already enabled"))
    }

    pub async fn agent_runs(&self) -> Vec<TriggerAuthorization> {
        self.inspect(|state| {
            state
                .runs
                .values()
                .filter(|run| !run.terminal())
                .filter_map(|run| {
                    let snapshot = run.execution.as_ref()?;
                    Some(TriggerAuthorization {
                        assignment_id: snapshot.agent_assignment.clone()?,
                        run_id: run.run_id.clone(),
                        path: snapshot.path.clone(),
                    })
                })
                .collect()
        })
        .await
    }

    pub async fn agent_result(&self, run_id: &str) -> Result<Option<AgentRunResult>, JournalError> {
        let Some(run) = self
            .run_snapshot(run_id)
            .await?
            .filter(|run| run.terminal())
        else {
            return Ok(None);
        };
        let assignment_id = run
            .execution
            .and_then(|snapshot| snapshot.agent_assignment)
            .ok_or_else(|| invalid("missing workflow agent assignment"))?;
        let root = self.journal().root().to_owned();
        let upper = self.journal().durable_lsn();
        let output = tokio::task::spawn_blocking(move || {
            run.output
                .as_ref()
                .map(|stored| flow_journal::value::materialize(&root, upper, stored, VALUE_BUDGET))
                .transpose()
        })
        .await
        .map_err(|error| JournalError::Storage(error.to_string()))??;
        Ok(Some(AgentRunResult {
            assignment_id,
            status: run.status,
            output: output.map(|value| AgentOutput { value }),
            error: run.error,
        }))
    }

    pub async fn agent_progress(
        &self,
        run_id: &str,
    ) -> Result<Option<AgentRunProgress>, JournalError> {
        let Some(run) = self.run_snapshot(run_id).await? else {
            return Ok(None);
        };
        let Some(execution) = &run.execution else {
            return Ok(None);
        };
        let Some(assignment_id) = &execution.agent_assignment else {
            return Ok(None);
        };
        Ok(Some(AgentRunProgress {
            trigger: TriggerAuthorization {
                assignment_id: assignment_id.clone(),
                run_id: run.run_id.clone(),
                path: execution.path.clone(),
            },
            run_seq: run.last_run_seq,
            status: run.status,
            nodes: run
                .nodes
                .iter()
                .map(|(id, node)| AgentNodeProgress {
                    node_id: id.clone(),
                    status: node.status,
                    dispatch_id: node.dispatch_id.clone(),
                    operation_id: node
                        .operation
                        .as_ref()
                        .map(|operation| operation.operation_id.clone()),
                })
                .collect(),
        }))
    }

    pub(crate) async fn accept_agent_result(
        &self,
        id: &str,
        result: AgentRunResult,
    ) -> Result<(), JournalError> {
        use flow_dto::RunStatus;
        let staged = result
            .output
            .clone()
            .map(|output| self.prepare_json(output.value, VALUE_BUDGET));
        let staged = match staged {
            Some(value) => Some(value.await?),
            None => None,
        };
        let output = staged.as_ref().map(|prepared| prepared.stored().clone());
        let (kind, payload) = match result.status {
            RunStatus::Succeeded if output.is_some() && result.error.is_none() => {
                (EventKind::RunCompleted, json!({"output":output}))
            }
            RunStatus::Failed if output.is_none() => {
                let error = result
                    .error
                    .as_deref()
                    .filter(|error| !error.is_empty() && error.len() <= 8192)
                    .ok_or_else(|| invalid("invalid workflow agent failure"))?;
                (EventKind::RunFailed, json!({"error":error}))
            }
            RunStatus::Cancelled if output.is_none() && result.error.is_none() => {
                (EventKind::RunCancelled, json!({}))
            }
            _ => return Err(invalid("invalid workflow agent result")),
        };
        let request =
            json!({"run_id":id,"status":result.status,"output":result.output,"error":result.error});
        self.command_selected(
            "workflow.agent.finish",
            Some(&result.assignment_id),
            &request,
            Some(id),
            staged.into_iter().collect(),
            |state| {
                let run = state
                    .runs
                    .get(id)
                    .ok_or_else(|| flow_journal::Error::NotFound("run not found".into()))?;
                if run.terminal() {
                    return Ok((vec![], json!({"run_id":id,"status":run.status})));
                }
                let mut event = Event::new(kind, payload);
                event.run_id = Some(id.to_owned());
                event.run_seq = run.last_run_seq + 1;
                Ok((vec![event], json!({"run_id":id,"status":result.status})))
            },
        )
        .await?;
        Ok(())
    }

    pub async fn agent_lease(
        &self,
        run_id: &str,
        lease: Option<Duration>,
    ) -> Result<(), JournalError> {
        let gate = self
            .workflow_agent
            .get()
            .ok_or_else(|| invalid("workflow agent not enabled"))?;
        {
            let mut leases = gate.leases.write().unwrap();
            let now = Instant::now();
            leases.retain(|_, until| *until > now);
            if let Some(valid_for) = lease {
                leases.insert(run_id.to_owned(), now + valid_for.min(ONLINE_LEASE));
            } else {
                leases.remove(run_id);
            }
        }
        self.defer_run(run_id.to_owned()).await;
        self.execution_notification().notify_one();
        Ok(())
    }

    pub async fn agent_deny_offline(&self, run_id: &str) -> Result<(), JournalError> {
        self.agent_lease(run_id, None).await?;
        self.command(
            "workflow.agent.deny",
            Some(run_id),
            &json!({"run_id":run_id}),
            |_| Ok((vec![], json!({"denied":true}))),
        )
        .await?;
        Ok(())
    }

    pub async fn agent_offline_lease(
        &self,
        agent: &str,
        trigger: &TriggerAuthorization,
    ) -> Result<(), JournalError> {
        let run = self.run_snapshot(&trigger.run_id).await?;
        let grant = run
            .as_ref()
            .and_then(|run| run.execution.as_ref()?.offline_grant.as_ref());
        let lease = if let Some(grant) = grant.filter(|grant| {
            grant.agent_id == agent
                && grant.assignment_id == trigger.assignment_id
                && valid_grant(grant)
        }) {
            let now = chrono::Utc::now().timestamp_millis();
            if now >= grant.issued_ms
                && now < grant.expires_ms
                && self
                    .command_status("workflow.agent.deny", &trigger.run_id)
                    .await?
                    .is_none()
                && (trigger.path.is_empty()
                    || self
                        .command_status("workflow.agent.deny", &grant.root_run_id)
                        .await?
                        .is_none())
            {
                Some(Duration::from_millis((grant.expires_ms - now) as u64))
            } else {
                None
            }
        } else {
            None
        };
        self.agent_lease(&trigger.run_id, lease).await
    }

    pub async fn pending_agent_runs(&self) -> Vec<Run> {
        self.inspect(|state| {
            state
                .runs
                .values()
                .filter(|run| !run.terminal() && run.parent.is_none())
                .filter(|run| {
                    run.execution.as_ref().is_some_and(|snapshot| {
                        snapshot.agent_selection.is_some() && snapshot.agent_assignment.is_none()
                    })
                })
                .cloned()
                .collect()
        })
        .await
    }

    pub(crate) async fn fail_agent_admission(
        &self,
        id: &str,
        message: &str,
    ) -> Result<(), JournalError> {
        self.internal_for_run(id, |state| {
            let Some(run) = state.runs.get(id).filter(|run| !run.terminal()) else {
                return Ok((vec![], ()));
            };
            let mut event = Event::new(EventKind::RunFailed, json!({"error": message}));
            event.run_id = Some(id.to_owned());
            event.run_seq = run.last_run_seq + 1;
            Ok((vec![event], ()))
        })
        .await
    }

    /// Translate journal-local value references before transmission.
    pub async fn export_run_bundle(
        &self,
        mut run: Run,
        assignment_id: String,
    ) -> Result<RunBundle, JournalError> {
        let root = self.journal().root().to_owned();
        let upper = self.journal().durable_lsn();
        tokio::task::spawn_blocking(move || {
            let mut budget = MAX_BUNDLE_BYTES;
            let mut values = BTreeMap::new();
            let mut portable = |stored: &StoredValue| -> Result<(), JournalError> {
                if let StoredValue::Ref(reference) = stored {
                    if !values.contains_key(&reference.output_id) {
                        let value =
                            flow_journal::value::materialize(&root, upper, stored, VALUE_BUDGET)?;
                        let bytes = flow_journal::codec::bounded_json(&value, budget)?;
                        budget -= bytes.len();
                        values.insert(reference.output_id.clone(), value);
                    }
                }
                Ok(())
            };
            portable(&run.definition)?;
            portable(&run.input)?;
            for signal in run.signals.values() {
                portable(signal)?;
            }
            let snapshot = run
                .execution
                .as_mut()
                .ok_or_else(|| invalid("missing frozen workflow"))?;
            if snapshot.regression.is_some() {
                return Err(invalid(
                    "agent execution does not support recorded regression runs",
                ));
            }
            for definition in snapshot.definitions.values() {
                portable(&definition.definition)?;
            }
            if let Some(environment) = &mut snapshot.environment {
                environment.config = Value::Null;
            }
            snapshot.agent_assignment = Some(assignment_id.clone());
            let bundle = RunBundle {
                assignment_id,
                run,
                values,
            };
            flow_journal::codec::bounded_json(&bundle, MAX_BUNDLE_BYTES - 4096)?;
            Ok(bundle)
        })
        .await
        .map_err(|error| JournalError::Storage(error.to_string()))?
    }

    /// Import one immutable assignment without granting execution permission.
    pub async fn receive_run_bundle(
        &self,
        bundle: RunBundle,
        environment: Option<Value>,
    ) -> Result<(), JournalError> {
        if self.workflow_agent.get().is_none() {
            return Err(invalid("workflow agent not enabled"));
        }
        let RunBundle {
            assignment_id,
            mut run,
            values,
        } = bundle;
        let id = run.run_id.clone();
        let snapshot = run
            .execution
            .as_mut()
            .ok_or_else(|| invalid("missing frozen workflow"))?;
        if run.parent.is_some()
            || run.depth != 0
            || run.status != flow_dto::RunStatus::Running
            || !run.nodes.is_empty()
            || snapshot.agent_selection.is_none()
            || snapshot.agent_assignment.as_deref() != Some(&assignment_id)
            || snapshot.runtime != flow_dispatcher::execution_protocol::contract::RUNTIME_ID
            || snapshot.regression.is_some()
        {
            return Err(invalid("invalid workflow agent bundle"));
        }
        if let Some(existing) = self.run_snapshot(&id).await? {
            if existing
                .execution
                .and_then(|snapshot| snapshot.agent_assignment)
                .as_deref()
                == Some(&assignment_id)
            {
                return Ok(());
            }
            return Err(invalid("workflow Run already has a different assignment"));
        }
        let mut staged = Vec::new();
        let mut imported = BTreeMap::new();
        self.stage_value(&mut run.definition, &values, &mut imported, &mut staged)
            .await?;
        self.stage_value(&mut run.input, &values, &mut imported, &mut staged)
            .await?;
        for signal in run.signals.values_mut() {
            self.stage_value(signal, &values, &mut imported, &mut staged)
                .await?;
        }
        for definition in snapshot.definitions.values_mut() {
            self.stage_value(
                &mut definition.definition,
                &values,
                &mut imported,
                &mut staged,
            )
            .await?;
        }
        if let Some(values) = environment {
            let name = snapshot
                .environment
                .as_ref()
                .map_or("default", |binding| binding.id.as_str());
            let revision = snapshot
                .environment
                .as_ref()
                .map_or(0, |binding| binding.revision);
            snapshot.environment = Some(flow_domain::EnvironmentBinding {
                id: name.into(),
                revision,
                config: values,
            });
        }
        let mut started = Event::new(EventKind::RunStarted, serde_json::to_value(&run)?);
        started.run_id = Some(id.clone());
        started.run_seq = 1;
        let policy = run
            .policy
            .ok_or_else(|| invalid("missing frozen workflow policy"))?;
        let mut frozen = Event::new(
            EventKind::PolicyFrozen,
            json!({
                "policy_digest": policy.digest,
                "permission_schema_version": flow_dto::permission::PERMISSION_SCHEMA_VERSION,
                "legacy": policy.legacy,
            }),
        );
        frozen.run_id = Some(id.clone());
        frozen.run_seq = 2;
        self.command_selected(
            "workflow.agent.receive",
            Some(&assignment_id),
            &json!({"run_id":id}),
            Some(&id),
            staged,
            |state| {
                if state.runs.contains_key(&id) {
                    return Err(flow_journal::Error::Conflict(
                        "workflow Run already received".into(),
                    ));
                }
                Ok((vec![started, frozen], json!({"run_id":id})))
            },
        )
        .await?;
        Ok(())
    }

    async fn stage_value(
        &self,
        value: &mut StoredValue,
        values: &BTreeMap<String, Value>,
        imported: &mut BTreeMap<String, StoredValue>,
        staged: &mut Vec<PreparedValue>,
    ) -> Result<(), JournalError> {
        let StoredValue::Ref(reference) = value else {
            return Ok(());
        };
        let id = reference.output_id.clone();
        if let Some(existing) = imported.get(&id) {
            *value = existing.clone();
            return Ok(());
        }
        let inline = values
            .get(&id)
            .cloned()
            .ok_or_else(|| invalid("workflow bundle is missing a referenced value"))?;
        let prepared = self.prepare_json(inline, VALUE_BUDGET).await?;
        *value = prepared.stored().clone();
        imported.insert(id, value.clone());
        staged.push(prepared);
        Ok(())
    }
}

fn invalid(message: &str) -> JournalError {
    flow_journal::Error::Invalid(message.into()).into()
}
