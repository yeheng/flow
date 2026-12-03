//! In-memory workflow runner sharing graph decisions and node outcomes with
//! the managed coordinator. Script execution is supplied by the caller.

use std::{collections::BTreeMap, future::Future};

use flow_domain::{
    journal_state::RunStatus,
    progression::{node_gate, run_settlement, NodeGate, NodeOutcome, RunSettlement},
    schema,
    script::{condition_outcome, ScriptTask},
    Definition, Node, NodeType,
};
use flow_facts::{codec::bounded_json, Error, Result, StoredValue, INLINE_BYTES};
use serde::Serialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "ipc")]
mod ipc;

#[derive(Debug)]
pub enum ExecutionError {
    Cancelled,
    Unavailable(String),
    Unsettled(String),
}

/// The executor calls `accept` before it acknowledges the result to its worker.
pub trait NodeExecutor: Sync {
    fn execute(
        &self,
        task: ScriptTask,
        cancel: &CancellationToken,
        accept: impl FnOnce(std::result::Result<Value, String>) -> Result<()> + Send,
    ) -> impl Future<Output = std::result::Result<(), ExecutionError>> + Send;
}

#[derive(Debug, Serialize)]
pub struct RunReport {
    pub run_id: String,
    pub created_at: String,
    pub status: RunStatus,
    pub output: Option<StoredValue>,
    pub error: Option<String>,
    pub nodes: BTreeMap<String, NodeOutcome>,
}

/// Run an inline JSON workflow with Start, Script, Condition and End nodes.
pub async fn run(
    definition: &Definition,
    input: Value,
    executor: &impl NodeExecutor,
    cancel: &CancellationToken,
) -> Result<RunReport> {
    validate(definition, &input)?;
    bounded_json(definition, INLINE_BYTES)?;
    let mut memory = MemoryRun {
        id: uuid::Uuid::now_v7().to_string(),
        created_at: chrono::Utc::now().to_rfc3339(),
        input: StoredValue::inline(input)?,
        nodes: BTreeMap::new(),
    };
    loop {
        let mut advanced = false;
        for node in &definition.nodes {
            if cancel.is_cancelled() {
                return Ok(memory.report(RunStatus::Cancelled, None, None));
            }
            match node_gate(definition, &memory.nodes, node) {
                NodeGate::Blocked => continue,
                NodeGate::Skip(reason) => {
                    memory.accept(
                        node,
                        NodeOutcome::Skipped {
                            skip_reason: Some(reason.into()),
                        },
                    )?;
                }
                NodeGate::Ready(predecessors) => {
                    let kind = node.kind().expect("validated node kind");
                    match kind {
                        NodeType::Start => {
                            memory.complete_node(node, Ok(memory.input.clone()), None)?;
                        }
                        NodeType::End => {
                            let outcome = join(predecessors)
                                .and_then(StoredValue::inline)
                                .map_err(|error| error.to_string());
                            memory.complete_node(node, outcome, None)?;
                        }
                        NodeType::Script | NodeType::Condition => {
                            match memory
                                .dispatch_script(executor, cancel, node, kind, predecessors)
                                .await
                            {
                                Ok(_) => {}
                                Err(ExecutionError::Cancelled) => {
                                    return Ok(memory.report(RunStatus::Cancelled, None, None));
                                }
                                Err(ExecutionError::Unavailable(error)) => {
                                    return Err(Error::Unavailable(error));
                                }
                                Err(ExecutionError::Unsettled(error)) => {
                                    return Err(Error::Invalid(error));
                                }
                            }
                        }
                        _ => unreachable!("validated node kind"),
                    }
                }
            }
            advanced = true;
        }
        match run_settlement(definition, &memory.nodes) {
            Some(RunSettlement::Failed(error)) => {
                return Ok(memory.report(RunStatus::Failed, None, error));
            }
            Some(RunSettlement::Completed(ends)) => {
                let output = join(ends).and_then(|value| {
                    if let Some(schema) = &definition.output_schema {
                        schema::validate(schema, &value)
                            .map_err(|error| Error::Invalid(format!("output contract: {error}")))?;
                    }
                    StoredValue::inline(value)
                });
                return Ok(match output {
                    Ok(value) => memory.report(RunStatus::Succeeded, Some(value), None),
                    Err(error) => memory.report(RunStatus::Failed, None, Some(error.to_string())),
                });
            }
            None if !advanced => return Err(Error::Invalid("workflow cannot advance".into())),
            None => {}
        }
    }
}

fn validate(definition: &Definition, input: &Value) -> Result<()> {
    definition.validate().map_err(Error::Invalid)?;
    if definition.permissions.is_some() {
        return Err(Error::Invalid(
            "workflow permissions require managed execution".into(),
        ));
    }
    for node in &definition.nodes {
        match node.kind() {
            Some(NodeType::Start | NodeType::End) => {}
            Some(NodeType::Script | NodeType::Condition) => {
                if node.retry().max_attempts > 1 {
                    return Err(Error::Invalid(format!(
                        "node {} requires managed retry scheduling",
                        node.id
                    )));
                }
                if node
                    .params
                    .get("timeout_ms")
                    .is_some_and(|v| !v.is_null() && !v.is_u64())
                {
                    return Err(Error::Invalid(format!(
                        "node {} requires a literal timeout_ms for inline execution",
                        node.id
                    )));
                }
            }
            _ => {
                return Err(Error::Invalid(format!(
                    "node {} ({}) requires managed execution",
                    node.id, node.node_type
                )))
            }
        }
    }
    if let Some(schema) = &definition.input_schema {
        bounded_json(input, INLINE_BYTES)?;
        schema::validate(schema, input)
            .map_err(|error| Error::Invalid(format!("input contract: {error}")))?;
    }
    Ok(())
}

fn inline_json(value: StoredValue) -> Result<Value> {
    match value {
        StoredValue::Inline(value) => Ok(value),
        StoredValue::Ref(_) => Err(Error::Invalid(
            "inline execution requires JSON values".into(),
        )),
    }
}

fn object(values: BTreeMap<String, StoredValue>) -> Result<Value> {
    values
        .into_iter()
        .map(|(key, value)| Ok((key, inline_json(value)?)))
        .collect::<Result<serde_json::Map<_, _>>>()
        .map(Value::Object)
}

fn join(mut values: BTreeMap<String, StoredValue>) -> Result<Value> {
    match values.len() {
        0 => Ok(Value::Null),
        1 => inline_json(values.pop_first().unwrap().1),
        _ => object(values),
    }
}

struct MemoryRun {
    id: String,
    created_at: String,
    input: StoredValue,
    nodes: BTreeMap<String, NodeOutcome>,
}

impl MemoryRun {
    async fn dispatch_script(
        &mut self,
        executor: &impl NodeExecutor,
        cancel: &CancellationToken,
        node: &Node,
        kind: NodeType,
        predecessors: BTreeMap<String, StoredValue>,
    ) -> std::result::Result<(), ExecutionError> {
        let unavailable = |error: Error| ExecutionError::Unavailable(error.to_string());
        let script = ScriptTask::from_prepared(
            kind,
            &node.params,
            inline_json(self.input.clone()).map_err(unavailable)?,
            object(predecessors).map_err(unavailable)?,
            None,
        )
        .expect("validated compute node");
        executor
            .execute(script, cancel, |outcome| {
                self.complete_script(node, kind, outcome)
            })
            .await?;
        if !self.nodes.contains_key(&node.id) {
            return Err(ExecutionError::Unsettled(format!(
                "executor returned without settling node {}",
                node.id
            )));
        }
        Ok(())
    }

    fn complete_script(
        &mut self,
        node: &Node,
        kind: NodeType,
        outcome: std::result::Result<Value, String>,
    ) -> Result<()> {
        match outcome {
            Ok(value) => {
                // condition 的输出是命中分支的值，端口名由同一份规则换算。
                let (value, branch) = if kind == NodeType::Condition {
                    condition_outcome(&node.params, value)
                        .map_err(|error| Error::Invalid(format!("node {}: {error}", node.id)))?
                } else {
                    (value, None)
                };
                let output = StoredValue::inline(value).map_err(|error| error.to_string());
                self.complete_node(node, output, branch)
            }
            Err(error) => self.complete_node(node, Err(error), None),
        }
    }

    fn complete_node(
        &mut self,
        node: &Node,
        output: std::result::Result<StoredValue, String>,
        branch: Option<String>,
    ) -> Result<()> {
        let outcome = match output {
            Ok(output) => NodeOutcome::Succeeded { output, branch },
            Err(error) => NodeOutcome::Failed { error },
        };
        self.accept(node, outcome)
    }

    fn accept(&mut self, node: &Node, outcome: NodeOutcome) -> Result<()> {
        let std::collections::btree_map::Entry::Vacant(entry) = self.nodes.entry(node.id.clone())
        else {
            return Err(Error::Conflict(format!("node {} already settled", node.id)));
        };
        entry.insert(outcome);
        Ok(())
    }

    fn report(
        self,
        status: RunStatus,
        output: Option<StoredValue>,
        error: Option<String>,
    ) -> RunReport {
        RunReport {
            run_id: self.id,
            created_at: self.created_at,
            status,
            output,
            error,
            nodes: self.nodes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct Executor {
        cancel_in_flight: bool,
    }

    impl NodeExecutor for Executor {
        async fn execute(
            &self,
            task: ScriptTask,
            cancel: &CancellationToken,
            accept: impl FnOnce(std::result::Result<Value, String>) -> Result<()> + Send,
        ) -> std::result::Result<(), ExecutionError> {
            if self.cancel_in_flight {
                cancel.cancel();
                return Err(ExecutionError::Cancelled);
            }
            let result = match task.code.as_str() {
                "return (true);" => json!(true),
                "return 42;" => json!(42),
                "return 1;" => json!(1),
                "return 2;" => json!(2),
                // 多分支 condition 的生成脚本（真实求值见 flow-builtin-nodes）：
                // 这里只模拟「input.n > 10 命中第二条，否则全不命中」。
                code if code.starts_with("var __f = [") => {
                    if task.input["n"].as_i64().is_some_and(|n| n > 10) {
                        json!({"__flow_condition": 1, "value": true})
                    } else {
                        json!({"__flow_condition": -1, "value": null})
                    }
                }
                _ => panic!("the inactive branch must not reach the executor"),
            };
            accept(Ok(result)).unwrap();
            Ok(())
        }
    }

    fn branch_and_join() -> Definition {
        serde_json::from_value(json!({
            "semantics": 2,
            "nodes": [
                {"id":"start", "type":"start"},
                {"id":"branch", "type":"condition", "params":{"expr":"true"}},
                {"id":"yes", "type":"script", "params":{"code":"return 42;"}},
                {"id":"no", "type":"script", "params":{"code":"return 0;"}},
                {"id":"end", "type":"end"}
            ],
            "edges": [
                {"from":"start", "to":"branch"},
                {"from":"branch", "port":"true", "to":"yes"},
                {"from":"branch", "port":"false", "to":"no"},
                {"from":"yes", "to":"end"},
                {"from":"no", "to":"end"}
            ]
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn application_advances_branch_and_join_with_an_in_memory_executor() {
        let report = run(
            &branch_and_join(),
            Value::Null,
            &Executor {
                cancel_in_flight: false,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(report.status, RunStatus::Succeeded);
        assert_eq!(report.output, Some(StoredValue::Inline(json!(42))));
        assert!(matches!(report.nodes["no"], NodeOutcome::Skipped { .. }));
    }

    /// 扇出不需要显式分叉节点：任何节点的多条出边都会并行触发下游。
    #[tokio::test]
    async fn multiple_outgoing_edges_fork_and_join_at_the_end() {
        let definition = serde_json::from_value(json!({
            "semantics": 2,
            "nodes": [
                {"id":"start", "type":"start"},
                {"id":"a", "type":"script", "params":{"code":"return 1;"}},
                {"id":"b", "type":"script", "params":{"code":"return 2;"}},
                {"id":"end", "type":"end", "params":{"join":"all"}}
            ],
            "edges": [
                {"from":"start", "to":"a"},
                {"from":"start", "to":"b"},
                {"from":"a", "to":"end"},
                {"from":"b", "to":"end"}
            ]
        }))
        .unwrap();
        let report = run(
            &definition,
            json!({"seed": true}),
            &Executor {
                cancel_in_flight: false,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(report.status, RunStatus::Succeeded);
        assert_eq!(
            report.output,
            Some(StoredValue::Inline(json!({"a": 1, "b": 2})))
        );
    }

    /// 多分支 condition：命中第二条时只有它的下游执行，选中端口是分支 id；
    /// 全不命中走 else。
    #[tokio::test]
    async fn multi_branch_condition_routes_to_the_matching_port() {
        async fn run_with(n: i64) -> Result<RunReport> {
            let definition: Definition = serde_json::from_value(json!({
                "semantics": 2,
                "nodes": [
                    {"id":"start", "type":"start"},
                    {"id":"pick", "type":"condition", "params":{"cases":[
                        {"id":"big", "expr":"input.n > 100"},
                        {"id":"mid", "expr":"input.n > 10"}
                    ]}},
                    {"id":"big_out", "type":"script", "params":{"code":"return 42;"}},
                    {"id":"mid_out", "type":"script", "params":{"code":"return 1;"}},
                    {"id":"else_out", "type":"script", "params":{"code":"return 2;"}},
                    {"id":"end", "type":"end"}
                ],
                "edges": [
                    {"from":"start", "to":"pick"},
                    {"from":"pick", "to":"big_out", "port":"big"},
                    {"from":"pick", "to":"mid_out", "port":"mid"},
                    {"from":"pick", "to":"else_out", "port":"else"},
                    {"from":"big_out", "to":"end"},
                    {"from":"mid_out", "to":"end"},
                    {"from":"else_out", "to":"end"}
                ]
            }))
            .unwrap();
            run(
                &definition,
                json!({"n": n}),
                &Executor {
                    cancel_in_flight: false,
                },
                &CancellationToken::new(),
            )
            .await
        }
        let report = run_with(50).await.unwrap();
        assert_eq!(report.status, RunStatus::Succeeded);
        assert!(
            matches!(report.nodes["pick"], NodeOutcome::Succeeded { branch: Some(ref b), .. } if b == "mid")
        );
        assert!(matches!(
            report.nodes["big_out"],
            NodeOutcome::Skipped { .. }
        ));
        // 单 end 单前驱：输出直通命中分支的脚本结果
        assert_eq!(report.output, Some(StoredValue::Inline(json!(1))));
        let report = run_with(1).await.unwrap();
        assert!(
            matches!(report.nodes["pick"], NodeOutcome::Succeeded { branch: Some(ref b), .. } if b == "else")
        );
        assert!(matches!(
            report.nodes["big_out"],
            NodeOutcome::Skipped { .. }
        ));
        assert!(matches!(
            report.nodes["mid_out"],
            NodeOutcome::Skipped { .. }
        ));
        assert_eq!(report.output, Some(StoredValue::Inline(json!(2))));
    }

    #[tokio::test]
    async fn cancellation_during_execution_does_not_settle_the_node() {
        let report = run(
            &branch_and_join(),
            Value::Null,
            &Executor {
                cancel_in_flight: true,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(report.status, RunStatus::Cancelled);
        assert!(!report.nodes.contains_key("branch"));
    }

    struct SilentExecutor;

    impl NodeExecutor for SilentExecutor {
        async fn execute(
            &self,
            _task: ScriptTask,
            _cancel: &CancellationToken,
            _accept: impl FnOnce(std::result::Result<Value, String>) -> Result<()> + Send,
        ) -> std::result::Result<(), ExecutionError> {
            Ok(())
        }
    }

    #[test]
    fn executor_ok_without_a_node_outcome_fails() {
        let definition = serde_json::from_value(json!({
            "semantics": 2,
            "nodes": [
                {"id":"start", "type":"start"},
                {"id":"work", "type":"script", "params":{"code":"return 1;"}},
                {"id":"end", "type":"end"}
            ],
            "edges": [
                {"from":"start", "to":"work"},
                {"from":"work", "to":"end"}
            ]
        }))
        .unwrap();
        // A ready executor that never settles does not yield, so an in-task
        // timeout cannot interrupt it. Bound the wait on another thread.
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let outcome = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("runtime")
                .block_on(run(
                    &definition,
                    Value::Null,
                    &SilentExecutor,
                    &CancellationToken::new(),
                ));
            let _ = sender.send(outcome);
        });
        let error = receiver
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("run must stop")
            .expect_err("missing outcome is an error");
        match error {
            Error::Invalid(message) => assert!(
                message.contains("work"),
                "error should name the unsettled node: {message}"
            ),
            other => panic!("expected Invalid, got {other}"),
        }
    }
}
