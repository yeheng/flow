//! Scheduling and recovery decisions over committed state. The adapter supplies
//! time, parked worker counts, and commits the returned actions.
use flow_domain::{
    journal_state::{Node as Record, NodeStatus, Run, RunStatus, Wait},
    progression::is_settled,
    Node,
};
use flow_facts::{EventKind, StoredValue};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

pub type NodeKey = (String, String);

pub struct ExecutionService {
    limit: usize,
    active: HashMap<NodeKey, bool>,
    wakes: BTreeMap<i64, BTreeSet<String>>,
}

#[derive(Debug, PartialEq)]
pub enum Recovery<'a> {
    Proceed,
    Hold,
    Schedule(i64),
    CheckSignal,
    CheckChild(&'a str),
    ResolveDelay(Option<&'a flow_facts::StoredValue>),
    AuthorizeRetry(i64),
    Uncertain { outcome_retained: bool },
}

impl ExecutionService {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            active: HashMap::new(),
            wakes: BTreeMap::new(),
        }
    }

    pub fn has_slot(&self, parked: usize) -> bool {
        self.active.len().saturating_sub(parked) < self.limit
    }

    pub fn can_dispatch(&self, harness: bool, parked: usize) -> bool {
        self.has_slot(parked)
            && (!harness
                || self.active.values().filter(|agent| **agent).count() < self.limit.div_ceil(2))
    }

    pub fn start(&mut self, key: NodeKey, harness: bool) {
        self.active.insert(key, harness);
    }

    pub fn finish(&mut self, key: &NodeKey) {
        self.active.remove(key);
    }

    pub fn active(&self, key: &NodeKey) -> bool {
        self.active.contains_key(key)
    }

    pub fn active_runs(&self) -> impl Iterator<Item = &str> {
        self.active.keys().map(|(run, _)| run.as_str())
    }

    pub fn schedule(&mut self, run: &str, at: i64) {
        self.wakes.entry(at).or_default().insert(run.to_owned());
    }

    pub fn delay(&self, now: i64, runner: bool) -> Duration {
        let delay = self
            .wakes
            .first_key_value()
            .map_or(Duration::from_secs(60), |(at, _)| {
                Duration::from_millis(at.saturating_sub(now).max(0) as u64)
            });
        if runner && !self.active.is_empty() {
            delay.min(Duration::from_millis(100))
        } else {
            delay
        }
    }

    pub fn due(&mut self, now: i64) -> Vec<String> {
        let mut runs = BTreeSet::new();
        while self
            .wakes
            .first_key_value()
            .is_some_and(|(at, _)| *at <= now)
        {
            if let Some((_, batch)) = self.wakes.pop_first() {
                runs.extend(batch);
            }
        }
        runs.into_iter().collect()
    }

    /// A recovered attempt has no active task. Only an explicit, bounded
    /// repeatable policy can authorize retry of an unknown external outcome.
    pub fn recover<'a>(
        node: &Node,
        record: &'a Record,
        now: i64,
    ) -> flow_facts::Result<Recovery<'a>> {
        if is_settled(record.status) {
            return Ok(Recovery::Hold);
        }
        if node.params["effect_policy"] == "repeatable"
            && record
                .operation
                .as_ref()
                .is_some_and(|op| op.outcome.is_none())
            && record.attempt < node.retry().max_attempts.min(100)
        {
            return Ok(Recovery::AuthorizeRetry(
                now.saturating_add_unsigned(node.retry().backoff_ms),
            ));
        }
        if record.status == NodeStatus::Waiting {
            match record
                .wait
                .as_ref()
                .ok_or_else(|| flow_facts::Error::Invalid("waiting node missing wait".into()))?
            {
                Wait::Signal { .. } => return Ok(Recovery::CheckSignal),
                Wait::Child { child_run_id } => return Ok(Recovery::CheckChild(child_run_id)),
                Wait::Delay { wake_at, .. } | Wait::Retry { wake_at } if *wake_at > now => {
                    return Ok(Recovery::Schedule(*wake_at))
                }
                Wait::Delay { output, .. } => return Ok(Recovery::ResolveDelay(output.as_ref())),
                Wait::Uncertain => return Ok(Recovery::Hold),
                // Approval before authorization can resume. An authorized tool
                // call must preserve its evidence instead of rerunning the turn.
                Wait::Approval { .. } | Wait::Retry { .. } => {}
            }
        }
        Ok(match &record.operation {
            Some(op) => Recovery::Uncertain {
                outcome_retained: op.outcome.is_some(),
            },
            None => Recovery::Proceed,
        })
    }
}

/// Revalidate the planned action under the caller's commit guard. A replaced
/// dispatch, changed wait, or completed run consumes no sequence number.
impl Recovery<'_> {
    pub fn fact(
        &self,
        node: &Node,
        dispatch: &str,
        run: &Run,
        child: Option<&Run>,
        now: i64,
    ) -> flow_facts::Result<Option<(EventKind, Value)>> {
        let Some(current) = run.nodes.get(&node.id) else {
            return Ok(None);
        };
        if run.terminal()
            || current.dispatch_id != dispatch
            || ExecutionService::recover(node, current, now)? != *self
        {
            return Ok(None);
        }
        let resolved = |output: Option<&StoredValue>| {
            (
                EventKind::WaitResolved,
                json!({"output": output.cloned().unwrap_or(StoredValue::Inline(Value::Null))}),
            )
        };
        Ok(match self {
            Self::CheckSignal => run
                .signals
                .get(&node.id)
                .map(|output| resolved(Some(output))),
            Self::ResolveDelay(output) => Some(resolved(*output)),
            Self::AuthorizeRetry(deadline) => current.operation.as_ref().map(|op| {
                (
                    EventKind::OperationRetryAuthorized,
                    json!({
                        "operation_id": op.operation_id, "fingerprint": op.fingerprint,
                        "policy": "repeatable", "wake_at": deadline,
                    }),
                )
            }),
            Self::CheckChild(id) => {
                let Some(child) = child.filter(|child| child.run_id == *id && child.terminal())
                else {
                    return Ok(None);
                };
                if child.status == RunStatus::Succeeded {
                    Some(resolved(child.output.as_ref()))
                } else {
                    let attempt = current.attempts.get(dispatch).ok_or_else(|| {
                        flow_facts::Error::Invalid("waiting child missing parent attempt".into())
                    })?;
                    Some((
                        EventKind::NodeFailed,
                        json!({
                            "error": child.error.clone().unwrap_or_else(||format!("child run {}",child.status)),
                            "sealed_through": attempt.audit_seq.to_string(),
                        }),
                    ))
                }
            }
            // Uncertain operations require the attempt's finalization protocol.
            Self::Uncertain { .. } | Self::Schedule(_) | Self::Hold | Self::Proceed => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn returned_slot_available_across_runs_without_exceeding_agent_quota() {
        let mut service = ExecutionService::new(1);
        let key = ("first".into(), "node".into());
        service.start(key.clone(), true);
        assert!(!service.has_slot(0));
        assert!(service.has_slot(1));
        assert!(service.can_dispatch(false, 1));
        assert!(!service.can_dispatch(true, 1));
        service.finish(&key);
        assert!(service.can_dispatch(true, 0));
    }

    #[test]
    fn wakeups_are_ordered_and_lease_checks_are_bounded() {
        let mut service = ExecutionService::new(2);
        service.schedule("a", 1099);
        service.schedule("a", 1100);
        service.schedule("b", 1200);
        service.start(("r".into(), "n".into()), false);
        assert_eq!(service.delay(0, true), Duration::from_millis(100));
        assert_eq!(service.delay(1000, true), Duration::from_millis(99));
        assert_eq!(service.due(1100), ["a"]);
        assert_eq!(service.delay(1201, false), Duration::ZERO);
        assert_eq!(service.due(1201), ["b"]);
    }

    fn waiting_record() -> Record {
        serde_json::from_value(json!({
            "node_execution_id":"n", "attempt":1, "dispatch_id":"d",
            "status":"waiting", "attempts":{}
        }))
        .unwrap()
    }

    fn waiting_run(wait: Wait) -> Run {
        let mut run: Run = serde_json::from_value(json!({
            "run_id":"parent", "workflow_id":"wf", "workflow_version":1,
            "definition": StoredValue::Inline(json!({})), "input": StoredValue::Inline(Value::Null),
            "source":"manual", "depth":0, "created_at":"2026-01-01T00:00:00Z",
            "status":"running", "last_run_seq":"4", "nodes":{}
        }))
        .unwrap();
        let mut record = waiting_record();
        record.wait = Some(wait);
        run.nodes.insert("n".into(), record);
        run
    }

    #[test]
    fn signal_uses_commit_time_inbox_and_rejects_stale_dispatches() {
        let node: Node =
            serde_json::from_value(json!({"id":"n","type":"human_task","params":{}})).unwrap();
        let mut run = waiting_run(Wait::Signal { output: None });
        let decide = |run: &Run| {
            Recovery::CheckSignal
                .fact(&node, "d", run, None, 10)
                .unwrap()
        };
        assert_eq!(decide(&run), None);
        let output = StoredValue::Inline(json!({"answer":true}));
        run.signals.insert("n".into(), output.clone());
        assert_eq!(
            decide(&run),
            Some((EventKind::WaitResolved, json!({"output":output})))
        );
        run.nodes.get_mut("n").unwrap().dispatch_id = "new".into();
        assert_eq!(decide(&run), None);
        run.nodes.get_mut("n").unwrap().dispatch_id = "d".into();
        run.status = RunStatus::Cancelled;
        assert_eq!(decide(&run), None);
    }

    #[test]
    fn child_must_match_the_live_wait_and_failure_seals_the_current_attempt() {
        let node: Node =
            serde_json::from_value(json!({"id":"n","type":"sub_workflow","params":{}})).unwrap();
        let mut parent = waiting_run(Wait::Child {
            child_run_id: "child".into(),
        });
        let mut child = parent.clone();
        let decide = |run: &Run, child: &Run| {
            Recovery::CheckChild("child").fact(&node, "d", run, Some(child), 10)
        };
        child.status = RunStatus::Succeeded;
        assert_eq!(decide(&parent, &child).unwrap(), None);
        child.run_id = "child".into();
        assert_eq!(
            decide(&parent, &child).unwrap(),
            Some((
                EventKind::WaitResolved,
                json!({"output":StoredValue::Inline(Value::Null)})
            ))
        );
        child.status = RunStatus::Failed;
        child.error = Some("failed downstream".into());
        assert!(decide(&parent, &child).is_err());
        parent.nodes.get_mut("n").unwrap().attempts.insert(
            "d".into(),
            serde_json::from_value(json!({
                "audit_seq":42,"audit_digests":{},"sealed":false,"integrity":"complete"
            }))
            .unwrap(),
        );
        assert_eq!(
            decide(&parent, &child).unwrap(),
            Some((
                EventKind::NodeFailed,
                json!({"error":"failed downstream","sealed_through":"42"})
            ))
        );
        parent.nodes.get_mut("n").unwrap().wait = Some(Wait::Child {
            child_run_id: "different".into(),
        });
        assert_eq!(decide(&parent, &child).unwrap(), None);
    }

    #[test]
    fn delay_requires_a_due_unchanged_value() {
        let node: Node =
            serde_json::from_value(json!({"id":"n","type":"script","params":{}})).unwrap();
        let run = waiting_run(Wait::Delay {
            wake_at: 10,
            output: None,
        });
        let delay = Recovery::ResolveDelay(None);
        assert_eq!(delay.fact(&node, "d", &run, None, 9).unwrap(), None);
        assert!(delay.fact(&node, "d", &run, None, 10).unwrap().is_some());
        let changed = waiting_run(Wait::Delay {
            wake_at: 10,
            output: Some(StoredValue::Inline(json!(1))),
        });
        assert_eq!(delay.fact(&node, "d", &changed, None, 10).unwrap(), None);
    }

    #[test]
    fn committed_waits_only_advance_on_their_own_trigger() {
        let node: Node =
            serde_json::from_value(json!({"id":"n","type":"script","params":{}})).unwrap();
        let mut record = waiting_record();
        record.wait = Some(Wait::Retry { wake_at: 10 });
        assert_eq!(
            ExecutionService::recover(&node, &record, 9).unwrap(),
            Recovery::Schedule(10)
        );
        assert_eq!(
            ExecutionService::recover(&node, &record, 10).unwrap(),
            Recovery::Proceed
        );
        record.wait = Some(Wait::Delay {
            wake_at: 10,
            output: None,
        });
        assert_eq!(
            ExecutionService::recover(&node, &record, 9).unwrap(),
            Recovery::Schedule(10)
        );
        assert_eq!(
            ExecutionService::recover(&node, &record, 10).unwrap(),
            Recovery::ResolveDelay(None)
        );
        record.wait = Some(Wait::Signal { output: None });
        assert_eq!(
            ExecutionService::recover(&node, &record, 10).unwrap(),
            Recovery::CheckSignal
        );
        record.wait = Some(Wait::Child {
            child_run_id: "child".into(),
        });
        assert_eq!(
            ExecutionService::recover(&node, &record, 10).unwrap(),
            Recovery::CheckChild("child")
        );
        record.wait = Some(Wait::Uncertain);
        assert_eq!(
            ExecutionService::recover(&node, &record, 10).unwrap(),
            Recovery::Hold
        );
    }

    #[test]
    fn approval_recovery_preserves_unknown_and_retained_outcomes() {
        let mut node: Node =
            serde_json::from_value(json!({"id":"n","type":"http_call","params":{}})).unwrap();
        let mut record = waiting_record();
        assert!(ExecutionService::recover(&node, &record, 0).is_err());
        record.wait = Some(Wait::Approval {
            operation_id: "op".into(),
            request_hash: "hash".into(),
            deadline: 100,
        });
        assert_eq!(
            ExecutionService::recover(&node, &record, 0).unwrap(),
            Recovery::Proceed
        );
        record.operation = Some(flow_domain::journal_state::Operation {
            operation_id: "op".into(),
            fingerprint: "f".into(),
            permit_id: "p".into(),
            request: flow_facts::StoredValue::Inline(json!(null)),
            outcome: None,
        });
        assert_eq!(
            ExecutionService::recover(&node, &record, 0).unwrap(),
            Recovery::Uncertain {
                outcome_retained: false
            }
        );
        node.params =
            json!({"effect_policy":"repeatable","retry":{"max_attempts":200,"backoff_ms":25}});
        assert_eq!(
            ExecutionService::recover(&node, &record, 10).unwrap(),
            Recovery::AuthorizeRetry(35)
        );
        let mut run = waiting_run(Wait::Uncertain);
        run.nodes.insert("n".into(), record.clone());
        let retry = Recovery::AuthorizeRetry(35);
        assert_eq!(
            retry.fact(&node, "d", &run, None, 10).unwrap(),
            Some((
                EventKind::OperationRetryAuthorized,
                json!({"operation_id":"op","fingerprint":"f","policy":"repeatable","wake_at":35})
            ))
        );
        run.nodes
            .get_mut("n")
            .unwrap()
            .operation
            .as_mut()
            .unwrap()
            .outcome = Some(StoredValue::Inline(json!(42)));
        assert_eq!(retry.fact(&node, "d", &run, None, 10).unwrap(), None);
        record.attempt = 100;
        assert_eq!(
            ExecutionService::recover(&node, &record, 0).unwrap(),
            Recovery::Uncertain {
                outcome_retained: false
            }
        );
        record.attempt = 1;
        record.operation.as_mut().unwrap().outcome =
            Some(flow_facts::StoredValue::Inline(json!(42)));
        assert_eq!(
            ExecutionService::recover(&node, &record, 0).unwrap(),
            Recovery::Uncertain {
                outcome_retained: true
            }
        );
        record.status = NodeStatus::Succeeded;
        assert_eq!(
            ExecutionService::recover(&node, &record, 0).unwrap(),
            Recovery::Hold
        );
    }
}
