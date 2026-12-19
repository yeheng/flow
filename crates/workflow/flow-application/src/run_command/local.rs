//! Local decisions are evaluated against committed state both before staging
//! a value and while holding the journal decision guard.
use super::AgentRunCommand;
use flow_domain::{
    journal_state::{adjudicate_guard, NodeStatus, Run, WaitKind},
    NodeType,
};
use flow_facts::{Error, Event, EventKind, Result, StoredValue};
use serde_json::{json, Value};

fn invalid(message: &str) -> Error {
    Error::Invalid(message.into())
}

/// Signal payloads and adjudication outputs have different persisted shapes.
/// An implicit adjudication must still address the same operation at commit.
#[derive(Debug, PartialEq, Eq)]
pub enum ValueTarget {
    Signal,
    Operation { dispatch: String, operation: String },
}

enum Action<'a> {
    Queue(&'a str),
    Resolve(&'a str),
    Adjudicate {
        node_id: &'a str,
        dispatch: &'a str,
        operation: &'a str,
        decision: &'a str,
        reason: &'a str,
    },
}

impl Action<'_> {
    fn target(&self) -> ValueTarget {
        match self {
            Self::Queue(_) | Self::Resolve(_) => ValueTarget::Signal,
            Self::Adjudicate {
                dispatch,
                operation,
                ..
            } => ValueTarget::Operation {
                dispatch: (*dispatch).into(),
                operation: (*operation).into(),
            },
        }
    }
}

pub struct LocalCommand<'a> {
    command: &'a AgentRunCommand,
    request_id: Option<&'a str>,
    inbox: bool,
}

impl<'a> LocalCommand<'a> {
    pub fn new(
        command: &'a AgentRunCommand,
        request_id: Option<&'a str>,
        node_type: Option<NodeType>,
    ) -> Result<Self> {
        let inbox = matches!(node_type, Some(NodeType::HumanTask | NodeType::Input));
        if let AgentRunCommand::Signal {
            expected_dispatch,
            invocation,
            ..
        } = command
        {
            if expected_dispatch.is_some() && !inbox {
                return Err(invalid(
                    "bound service signals require an input or human_task node",
                ));
            }
            if *invocation && !inbox {
                return Err(Error::Forbidden(
                    "business signals require an input or human_task node".into(),
                ));
            }
        }
        Ok(Self {
            command,
            request_id,
            inbox,
        })
    }

    pub fn value(&self, target: &ValueTarget) -> Value {
        match self.command {
            AgentRunCommand::Signal { payload, .. }
                if matches!(target, ValueTarget::Operation { .. }) =>
            {
                payload.get("output").cloned().unwrap_or(Value::Null)
            }
            AgentRunCommand::Signal { payload, .. } => payload.clone(),
            AgentRunCommand::Adjudicate { output, .. } => output.clone(),
            AgentRunCommand::Cancel => Value::Null,
        }
    }

    pub fn preflight(&self, run: &Run) -> Result<ValueTarget> {
        Ok(self.action(run)?.target())
    }

    pub fn commit(
        &self,
        run: &Run,
        expected: &ValueTarget,
        output: &StoredValue,
    ) -> Result<(Vec<Event>, Value)> {
        let action = self.action(run)?;
        if &action.target() != expected {
            return Err(Error::Conflict(
                "signal target changed before commit".into(),
            ));
        }
        let request_id = self.request_id;
        let mut receipt = json!({"delivered":true,"status":"applied","signal_id":request_id});
        let events = match action {
            Action::Queue(node_id) => {
                let mut event = Event::new(
                    EventKind::SignalReceived,
                    json!({"payload":output,"queued":true}),
                );
                event.run_id = Some(run.run_id.clone());
                event.node_id = Some(node_id.into());
                event.run_seq = run.last_run_seq + 1;
                receipt["status"] = json!("queued");
                vec![event]
            }
            Action::Resolve(node_id) => {
                let signal = node_event(
                    run,
                    node_id,
                    EventKind::SignalReceived,
                    json!({"payload":output}),
                    true,
                );
                let mut resolved = node_event(
                    run,
                    node_id,
                    EventKind::WaitResolved,
                    json!({"output":output}),
                    true,
                );
                resolved.run_seq = run.last_run_seq + 2;
                vec![signal, resolved]
            }
            Action::Adjudicate {
                node_id,
                operation,
                decision,
                reason,
                ..
            } => {
                if matches!(self.command, AgentRunCommand::Adjudicate { .. }) {
                    receipt = json!({"resolved":true,"decision":decision});
                }
                vec![node_event(
                    run,
                    node_id,
                    EventKind::Adjudicated,
                    json!({
                        "operation_id":operation,"reason":reason,"decision":decision,"output":output
                    }),
                    true,
                )]
            }
        };
        Ok((events, receipt))
    }

    fn action<'b>(&'b self, run: &'b Run) -> Result<Action<'b>> {
        let (node_id, payload, expected_dispatch, invocation) = match self.command {
            AgentRunCommand::Cancel => return Err(invalid("cancel has no value")),
            AgentRunCommand::Adjudicate {
                node_id,
                operation_id,
                decision,
                reason,
                ..
            } => {
                let node = run
                    .nodes
                    .get(node_id)
                    .ok_or_else(|| invalid("node not found"))?;
                adjudicate_guard(run.terminal(), node, operation_id, decision, reason)?;
                return Ok(Action::Adjudicate {
                    node_id,
                    dispatch: &node.dispatch_id,
                    operation: operation_id,
                    decision,
                    reason,
                });
            }
            AgentRunCommand::Signal {
                node_id,
                payload,
                expected_dispatch,
                invocation,
            } => (node_id, payload, expected_dispatch, *invocation),
        };
        let node = run.nodes.get(node_id);
        if expected_dispatch
            .as_ref()
            .is_some_and(|id| node.is_none_or(|n| &n.dispatch_id != id))
        {
            return Err(Error::Conflict("stale node binding".into()));
        }
        let wait = node.and_then(|n| n.wait.as_ref()).map(|w| w.kind());
        if invocation && wait == Some(WaitKind::Uncertain) {
            return Err(Error::Forbidden(
                "business signals cannot adjudicate".into(),
            ));
        }
        if run.terminal() {
            return Err(Error::Conflict(
                "run is terminal; cannot deliver signal".into(),
            ));
        }
        if wait == Some(WaitKind::Uncertain) {
            let node = &run.nodes[node_id];
            let op = node
                .operation
                .as_ref()
                .filter(|op| op.outcome.is_none())
                .ok_or_else(|| invalid("current uncertain operation required"))?;
            let (decision, reason) = match payload["action"].as_str().unwrap_or("succeeded") {
                "retry" => ("retry", "manual retry via run.signal"),
                "failed" => (
                    "failed",
                    payload["error"]
                        .as_str()
                        .unwrap_or("manual failure via run.signal"),
                ),
                "succeeded" => ("accept_output", "manual acceptance via run.signal"),
                _ => return Err(invalid("action must be succeeded | failed | retry")),
            };
            adjudicate_guard(run.terminal(), node, &op.operation_id, decision, reason)?;
            return Ok(Action::Adjudicate {
                node_id,
                dispatch: &node.dispatch_id,
                operation: &op.operation_id,
                decision,
                reason,
            });
        }
        let waiting = wait == Some(WaitKind::Signal);
        if !waiting
            && (!self.inbox
                || self.request_id.is_none()
                || node.is_some_and(|n| {
                    matches!(
                        n.status,
                        NodeStatus::Succeeded | NodeStatus::Failed | NodeStatus::Skipped
                    )
                }))
        {
            return Err(invalid("node does not accept a pending signal"));
        }
        // WaitRegistered and consumption are separate commits. The accepted
        // value owns this slot even during the gap between those commits.
        if run.signals.contains_key(node_id) {
            return Err(Error::Conflict("signal already queued for node".into()));
        }
        Ok(if waiting {
            Action::Resolve(node_id)
        } else {
            Action::Queue(node_id)
        })
    }
}

pub fn cancel(run: &Run, request_id: Option<&str>) -> (Vec<Event>, Value) {
    let mut events = Vec::new();
    if !run.terminal() {
        let mut event = Event::new(EventKind::RunCancelled, json!({"cancel_children":true}));
        event.run_id = Some(run.run_id.clone());
        event.run_seq = run.last_run_seq + 1;
        events.push(event);
    }
    (
        events,
        json!({"delivered":true,"status":"applied","signal_id":request_id}),
    )
}

/// 构造一个节点事件（带 run/node/dispatch 归属与 run_seq）。
///
/// `public=true` 表示这条事实进入产品面的公开序列（run_seq 递增）；
/// 内部审计事实不递增，避免污染公开的运行序号。
pub fn node_event(
    run: &Run,
    node_id: &str,
    kind: EventKind,
    payload: Value,
    public: bool,
) -> Event {
    let mut event = Event::new(kind, payload);
    event.run_id = Some(run.run_id.clone());
    event.node_id = Some(node_id.into());
    // dispatch_id 缺失时留空：它用于对账 attempt，没有 attempt 的
    // 事件（如跳过）本来就没有对应的 dispatch。
    event.dispatch_id = run
        .nodes
        .get(node_id)
        .map(|n| n.dispatch_id.clone())
        .filter(|s| !s.is_empty());
    if public {
        event.run_seq = run.last_run_seq + 1;
    }
    event
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_domain::journal_state::{Operation, RunStatus, Wait};

    fn run() -> Run {
        serde_json::from_value(json!({
            "run_id":"r", "workflow_id":"wf", "workflow_version":1,
            "definition": StoredValue::Inline(json!({})), "input": StoredValue::Inline(Value::Null),
            "source":"manual", "depth":0, "created_at":"2026-01-01T00:00:00Z",
            "status":"running", "last_run_seq":"4", "nodes":{"n":{
                "node_execution_id":"n", "attempt":1, "dispatch_id":"d",
                "status":"waiting", "attempts":{}, "wait": Wait::Signal{output:None}
            }}
        }))
        .unwrap()
    }

    fn signal(invocation: bool) -> AgentRunCommand {
        AgentRunCommand::Signal {
            node_id: "n".into(),
            payload: json!({"output":42}),
            expected_dispatch: None,
            invocation,
        }
    }

    #[test]
    fn signal_can_reach_wait_while_staging_and_keeps_sequence_contiguous() {
        let cmd = signal(false);
        let local = LocalCommand::new(&cmd, Some("one"), Some(NodeType::HumanTask)).unwrap();
        let waiting = run();
        let mut early = waiting.clone();
        early.nodes.clear();
        let target = local.preflight(&early).unwrap();
        let output = StoredValue::Inline(local.value(&target));
        assert_eq!(output, StoredValue::Inline(json!({"output":42})));
        let (events, receipt) = local.commit(&waiting, &target, &output).unwrap();
        assert_eq!(receipt["status"], "applied");
        assert_eq!(events.len(), 2);
        assert_eq!(
            (events[0].kind, events[0].run_seq),
            (EventKind::SignalReceived, 5)
        );
        assert_eq!(
            (events[1].kind, events[1].run_seq),
            (EventKind::WaitResolved, 6)
        );
        assert_eq!(events[1].payload["output"], json!(output));
    }

    #[test]
    fn implicit_adjudication_cannot_move_to_another_dispatch_or_operation() {
        let mut run = run();
        let node = run.nodes.get_mut("n").unwrap();
        node.wait = Some(Wait::Uncertain);
        node.operation = Some(Operation {
            operation_id: "op".into(),
            fingerprint: "f".into(),
            permit_id: "p".into(),
            request: StoredValue::Inline(Value::Null),
            outcome: None,
        });
        let invocation = signal(true);
        let business = LocalCommand::new(&invocation, Some("one"), Some(NodeType::Input)).unwrap();
        assert!(matches!(business.preflight(&run), Err(Error::Forbidden(_))));
        let cmd = signal(false);
        let local = LocalCommand::new(&cmd, Some("two"), Some(NodeType::HttpCall)).unwrap();
        let target = local.preflight(&run).unwrap();
        assert_eq!(local.value(&target), json!(42));
        let output = StoredValue::Inline(json!(42));
        let (events, receipt) = local.commit(&run, &target, &output).unwrap();
        assert_eq!(events[0].kind, EventKind::Adjudicated);
        assert_eq!(events[0].payload["operation_id"], "op");
        assert_eq!(receipt["status"], "applied");
        for replace_dispatch in [true, false] {
            let mut changed = run.clone();
            let node = changed.nodes.get_mut("n").unwrap();
            if replace_dispatch {
                node.dispatch_id = "next".into()
            } else {
                node.operation.as_mut().unwrap().operation_id = "next".into();
            }
            assert!(matches!(
                local.commit(&changed, &target, &output),
                Err(Error::Conflict(_))
            ));
        }
    }

    #[test]
    fn repeated_cancel_after_termination_emits_no_new_fact() {
        let mut run = run();
        let (events, receipt) = cancel(&run, Some("one"));
        assert_eq!(events[0].kind, EventKind::RunCancelled);
        assert_eq!(events[0].run_seq, 5);
        run.status = RunStatus::Cancelled;
        let (again, replay) = cancel(&run, Some("one"));
        assert!(again.is_empty());
        assert_eq!(receipt, replay);
    }
}
