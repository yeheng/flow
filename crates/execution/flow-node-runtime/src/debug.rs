//! One bounded request per process. There is no dispatcher, plugin registry or operation channel.
use crate::{
    evaluate,
    task::{TaskError, INPUT_BUDGET},
};
use flow_domain::{Node, NodeType};
use flow_engine::{nodelog::redact_snapshot, NodeLogger};
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    process::ExitCode,
    time::Instant,
};

pub fn run() -> ExitCode {
    let mut bytes = Vec::new();
    if std::io::stdin()
        .take(INPUT_BUDGET as u64 + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() > INPUT_BUDGET
    {
        return ExitCode::FAILURE;
    }
    let Ok(job) = serde_json::from_slice::<Value>(&bytes) else {
        return ExitCode::FAILURE;
    };
    let runtime = flow_dispatcher::execution_protocol::contract::RUNTIME_ID;
    if job["runtime"] != runtime {
        return ExitCode::FAILURE;
    }
    let start = Instant::now();
    let (tx, mut rx) = tokio::sync::mpsc::channel(128);
    let logger = NodeLogger::bounded(tx, Default::default());
    let mut result = match evaluate_job(&job, &logger) {
        Ok(value) => value,
        Err(error) => json!({"status":"failed","error":error.to_string()}),
    };
    let mut logs = vec![];
    while let Ok(line) = rx.try_recv() {
        logs.push(line);
    }
    result["logs"] = json!(logs);
    result["runtime"] = json!(runtime);
    result["duration_ms"] = json!(start.elapsed().as_millis());
    result["context_source"] = job["source"].clone();
    result["input"] = job["input"].clone();
    result["predecessors"] = job["nodes"].clone();
    if let Some(previous) = job.get("previous") {
        result["previous"] = previous.clone();
        result["previous_branch"] = job["previous_branch"].clone();
    }
    let Ok(response) = flow_facts::codec::bounded_json(&redact_snapshot(&result), INPUT_BUDGET)
    else {
        return ExitCode::FAILURE;
    };
    if std::io::stdout().write_all(&response).is_err() {
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn evaluate_job(job: &Value, logger: &NodeLogger) -> Result<Value, TaskError> {
    let node: Node = serde_json::from_value(job["node"].clone())?;
    let input = &job["input"];
    let nodes = &job["nodes"];
    let d = evaluate::determinism(job);
    let params = if serde_json::to_string(&node.params)?.contains("${") {
        evaluate::expand(&node, input, nodes, d, &job["config"])?
    } else {
        node.params.clone()
    };
    let mut result = json!({"status":"succeeded","prepared_params":params,"external_operations":0});
    let output = match node.kind() {
        Some(NodeType::Start) => input.clone(),
        Some(NodeType::End) => match nodes.as_object().map_or(0, |v| v.len()) {
            0 => Value::Null,
            1 => nodes.as_object().unwrap().values().next().unwrap().clone(),
            _ => nodes.clone(),
        },
        Some(kind @ (NodeType::Script | NodeType::Condition)) => {
            let (value, branch) =
                evaluate::compute(kind, &params, input.clone(), nodes.clone(), d, logger)?;
            result["branch"] = json!(branch);
            value
        }
        Some(NodeType::Input) => match evaluate::resolve_input(&params, input)? {
            Some(value) => value,
            None => {
                result["status"] = json!("incomplete");
                result["reason"] = json!("缺少字段输入");
                return Ok(result);
            }
        },
        _ => {
            result["status"] = json!("incomplete");
            result["reason"] = json!("该节点需要模拟输出，不会进行真实调用");
            return Ok(result);
        }
    };
    result["output"] = output;
    Ok(result)
}
