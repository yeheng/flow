//! Disposable, local evaluations. No run creation, operation permits, or credentials.
use crate::journal::{JournalBackend, JournalError};
use flow_domain::{
    progression::{incoming_gate, NodeGate},
    Edge, Node,
};
use flow_journal::{Error, StoredValue};
use serde_json::{json, Value};
use std::{collections::HashMap, process::Stdio, sync::Mutex, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};
use tokio_util::sync::CancellationToken;

const LIMIT: usize = 8 * 1024 * 1024;
type Result<T> = std::result::Result<T, JournalError>;
fn invalid(msg: impl ToString) -> JournalError {
    Error::Invalid(msg.to_string()).into()
}

#[derive(Default)]
pub(crate) struct Sessions(Mutex<HashMap<String, CancellationToken>>);
struct Ticket<'a>(&'a Sessions, &'a str);
impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.0
             .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(self.1);
    }
}

impl JournalBackend {
    pub fn cancel_debug(&self, id: &str) -> bool {
        if let Some(token) = self
            .debug_sessions
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
        {
            token.cancel();
            true
        } else {
            false
        }
    }

    pub async fn debug_node(&self, workflow: &str, id: &str, params: &Value) -> Result<Value> {
        if id.is_empty() || id.len() > 128 || params["mode"] != "simulate" {
            return Err(invalid("expected a debug id and simulate mode"));
        }
        let token = CancellationToken::new();
        {
            let mut sessions = self
                .debug_sessions
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if sessions.len() >= 2 || sessions.contains_key(id) {
                return Err(Error::Conflict("debug slot busy".into()).into());
            }
            sessions.insert(id.into(), token.clone());
        }
        let _ticket = Ticket(&self.debug_sessions, id);
        let executable = self
            .plugin_executor_program
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| invalid("单节点调试需要本地 IPC 执行器"))?;
        let evaluate = async {
            let payload = self.debug_context(workflow, params).await?;
            let bytes = flow_facts::codec::bounded_json(&payload, LIMIT)?;
            let mut child = Command::new(executable)
                .arg("--debug-node-v1")
                .env_clear()
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .map_err(invalid)?;
            let mut pipe = child
                .stdin
                .take()
                .ok_or_else(|| invalid("debug input unavailable"))?;
            pipe.write_all(&bytes).await.map_err(invalid)?;
            drop(pipe);
            let mut out = Vec::new();
            child
                .stdout
                .take()
                .ok_or_else(|| invalid("debug output unavailable"))?
                .take(LIMIT as u64 + 1)
                .read_to_end(&mut out)
                .await
                .map_err(invalid)?;
            if out.len() > LIMIT {
                return Err(invalid("debug result exceeds budget"));
            }
            if !child.wait().await.map_err(invalid)?.success() {
                return Err(invalid("调试执行器异常退出或结果超限"));
            }
            let mut reply: Value = serde_json::from_slice(&out)?;
            if reply["runtime"] != flow_dispatcher::execution_protocol::contract::RUNTIME_ID {
                return Err(invalid("debug runtime mismatch"));
            }
            reply["debug_id"] = json!(id);
            Ok(reply)
        };
        tokio::select! {
        _=token.cancelled()=>Err(invalid("调试已取消")),
        result=tokio::time::timeout(Duration::from_secs(35),evaluate)=>result.map_err(|_|invalid("调试超时"))?,
        }
    }

    async fn debug_context(&self, workflow: &str, p: &Value) -> Result<Value> {
        // Deserialize and re-serialize only a domain Node. No internal task fields pass through.
        let mut node: Node = serde_json::from_value(p["draft_node"].clone())?;
        node.permissions = None;
        if node.id.is_empty()
            || node.id.len() > 256
            || p["node_id"] != node.id
            || !node.params.is_object()
        {
            return Err(invalid("invalid debug node"));
        }
        if let Some(kind) = node.kind() {
            flow_domain::model::validate_params(&node, kind).map_err(invalid)?;
        }
        let ctx = &p["context"];
        let mut job = json!({"node":node,"runtime":flow_dispatcher::execution_protocol::contract::RUNTIME_ID});
        if let Some(value) = p.get("mock_output") {
            job["mock_output"] = value.clone();
        }
        if ctx["kind"] == "manual" {
            if !ctx["predecessors"].is_object() {
                return Err(invalid("predecessors must be an object"));
            }
            job["input"] = ctx["input"].clone();
            job["nodes"] = ctx["predecessors"].clone();
            job["clock_ms"] = json!(ctx["clock_ms"]
                .as_i64()
                .unwrap_or_else(|| chrono::Utc::now().timestamp_millis()));
            job["seed"] = json!(format!(
                "{}:{}",
                ctx["seed"].as_str().unwrap_or("debug"),
                serde_json::to_string(&[&node.id])?
            ));
            job["source"] = json!("manual");
            return Ok(job);
        }
        if ctx["kind"] != "history" {
            return Err(invalid("unknown debug context"));
        }
        let id = ctx["run_id"]
            .as_str()
            .ok_or_else(|| invalid("run_id required"))?;
        let run = self
            .run_snapshot(id)
            .await?
            .ok_or_else(|| invalid("run not found"))?;
        if run.workflow_id != workflow || !run.terminal() || run.parent.is_some() {
            return Err(invalid("请选择当前工作流已结束的根运行"));
        }
        let snapshot = run
            .execution
            .as_ref()
            .ok_or_else(|| invalid("历史缺少执行快照"))?;
        if snapshot.runtime != flow_dispatcher::execution_protocol::contract::RUNTIME_ID {
            return Err(invalid("历史执行器版本不兼容"));
        }
        let definition = self.cached_frozen_definition(id, &run.definition).await?;
        let old = definition.node(&node.id);
        if old.is_some_and(|n| n.node_type != node.node_type) {
            return Err(invalid("节点类型已变化，请使用手工输入"));
        }
        let mut graph = serde_json::to_value(&*definition)?;
        let mut incoming_changed = false;
        if let Some(edges) = p.get("incoming") {
            let incoming: Vec<Edge> = serde_json::from_value(edges.clone())?;
            if incoming
                .iter()
                .any(|e| e.to != node.id || definition.node(&e.from).is_none() || e.from == node.id)
            {
                return Err(invalid("上游已变化，请使用手工输入"));
            }
            incoming_changed = definition
                .incoming(&node.id)
                .into_iter()
                .cloned()
                .collect::<Vec<_>>()
                != incoming;
            if incoming_changed {
                let list = graph["edges"]
                    .as_array_mut()
                    .ok_or_else(|| invalid("invalid graph"))?;
                list.retain(|e| e["to"] != node.id);
                list.extend(incoming.iter().map(|e| json!(e)));
            }
        }
        let record = run.nodes.get(&node.id);
        let prepared = record.and_then(|r| r.prepared.as_ref()).filter(|_| {
            !incoming_changed && old.is_some_and(|n| n.params["join"] == node.params["join"])
        });
        let predecessors;
        let (input, values) = if let Some(face) = prepared {
            job["source"] = json!("prepared");
            (&face.input, &face.predecessors)
        } else {
            let nodes = graph["nodes"]
                .as_array_mut()
                .ok_or_else(|| invalid("invalid graph"))?;
            nodes.retain(|n| n["id"] != node.id);
            nodes.push(json!(node));
            let current: flow_domain::Definition = serde_json::from_value(graph)?;
            let NodeGate::Ready(active) = incoming_gate(&current, &run.nodes, &node) else {
                return Err(invalid("历史分支未命中或数据不完整，请改用手工输入"));
            };
            predecessors = active;
            job["source"] = json!("reconstructed");
            (&run.input, &predecessors)
        };
        let mut budget = LIMIT;
        let mut materialize = |value: &StoredValue| -> Result<Value> {
            let data = flow_journal::value::materialize(
                self.journal().root(),
                self.journal().durable_lsn(),
                value,
                budget,
            )?;
            budget -= flow_facts::codec::bounded_json(&data, budget)?.len();
            Ok(data)
        };
        job["input"] = materialize(input)?;
        let mut nodes = serde_json::Map::new();
        for (key, value) in values {
            nodes.insert(key.clone(), materialize(value)?);
        }
        job["nodes"] = Value::Object(nodes);
        job["clock_ms"] = json!(snapshot.clock_ms);
        job["seed"] = json!(format!("{}:{}", snapshot.seed, snapshot.node_key(&node.id)));
        job["config"] = snapshot
            .environment
            .as_ref()
            .map(|e| e.config.clone())
            .unwrap_or_default();
        if let Some(binding) = run
            .plugin_bindings
            .as_ref()
            .and_then(|bindings| bindings.get(&node.node_type))
        {
            job["plugin"] = json!({"id":binding.plugin_id,"content_hash":binding.content_hash});
        }
        if let Some(record) = record {
            if let Some(output) = &record.output {
                job["previous"] = materialize(output)?;
                job["previous_branch"] = json!(record.branch);
                if let Some(fixture) = snapshot
                    .regression
                    .as_ref()
                    .and_then(|r| r.fixtures.get(&snapshot.node_key(&node.id)))
                {
                    job["fingerprint"] = json!(fixture.fingerprint);
                }
                if let Some(op) = &record.operation {
                    if op.outcome.is_some() {
                        job["fingerprint"] = json!(op.fingerprint);
                    }
                }
            }
        }
        Ok(job)
    }
}
