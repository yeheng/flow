//! Side-effect-free preparation shared by the normal IPC runner and disposable debugger.
use crate::task::TaskError;
use flow_builtin_nodes::JsDeterminism;
use flow_domain::{Node, NodeType, HTTP_METHODS};
use flow_engine::NodeLogger;
use serde_json::{json, Value};
use std::time::Duration;

pub(crate) fn determinism(context: &Value) -> Option<JsDeterminism> {
    let digest = flow_facts::codec::digest(context["seed"].as_str()?.as_bytes());
    Some(flow_builtin_nodes::JsDeterminism {
        clock_ms: context["clock_ms"].as_i64()?,
        seed: u32::from_str_radix(&digest[..8], 16).ok()?,
    })
}

pub(crate) fn expand(
    node: &Node,
    input: &Value,
    nodes: &Value,
    determinism: Option<JsDeterminism>,
    config: &Value,
) -> Result<Value, TaskError> {
    let mut params = node.params.clone();
    let mut opaque = Vec::new();
    if let Some(map) = params.as_object_mut() {
        for key in node.kind().map(NodeType::opaque_params).unwrap_or_default() {
            if let Some(value) = map.remove(key) {
                opaque.push((key.to_string(), value));
            }
        }
    }
    let mut expanded = flow_builtin_nodes::expand_templates_with_config(
        &params,
        input,
        nodes,
        Duration::from_secs(2),
        determinism,
        config,
    )
    .map_err(|e| TaskError::Invalid(e.to_string()))?;
    if let Some(map) = expanded.as_object_mut() {
        map.extend(opaque);
    }
    Ok(expanded)
}

pub(crate) fn compute(
    kind: NodeType,
    params: &Value,
    input: Value,
    nodes: Value,
    determinism: Option<JsDeterminism>,
    logger: &NodeLogger,
) -> Result<(Value, Option<String>), TaskError> {
    let script = flow_builtin_nodes::script::ScriptTask::from_prepared(
        kind,
        params,
        input,
        nodes,
        determinism,
    )
    .ok_or_else(|| TaskError::Invalid(format!("unsupported compute node kind: {kind:?}")))?;
    let result = flow_builtin_nodes::script::execute_script(&script, logger)
        .map_err(|e| TaskError::Business(e.to_string()))?;
    if kind == NodeType::Condition {
        flow_builtin_nodes::condition_outcome(params, result).map_err(TaskError::Invalid)
    } else {
        Ok((result, None))
    }
}

pub(crate) fn egress_request(
    kind: NodeType,
    params: &mut Value,
    logger: &NodeLogger,
) -> Result<(String, String, Value), TaskError> {
    if kind == NodeType::Email {
        // 收件人列表压平成一行，仅用于日志展示；实际请求体由
        // email_request 构造。
        let recipients = match &params["to"] {
            Value::Array(list) => list
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", "),
            other => other.as_str().unwrap_or("").to_owned(),
        };
        logger.info(format!("→ email to {recipients}"));
        // 这里取的是密钥**名称**（secret_ref），不是密钥值：值要等
        // 授权许可回传，密钥材料绝不进节点参数与审计。
        let name = params["api_key"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| TaskError::Business("api_key secret reference required".into()))?
            .to_owned();
        let (url, body) = flow_builtin_nodes::email_request(params)
            .map_err(|e| TaskError::Business(e.message))?;
        // 改写成统一形态的 HTTP 请求：邮件服务只是「一个 HTTP 端点 +
        // bearer 凭据」，复用同一条授权与 Outcome 路径。
        *params = json!({
            "method": "POST",
            "url": url,
            "body": body,
            "timeout_ms": params["timeout_ms"],
            "credential": {"scheme": "bearer", "secret_ref": name},
        });
    }
    if kind == NodeType::Llm {
        // 原生模型节点固定 POST（请求体是供应商 JSON）。
        params["method"] = json!("POST");
    }
    let method = params["method"].as_str().unwrap_or("GET").to_uppercase();
    // 方法白名单：不在清单内即拒绝，不做「猜测意图」——发出去的
    // 方法一旦猜错，副作用后果无法撤回。
    if !HTTP_METHODS.contains(&method.as_str()) {
        return Err(TaskError::Invalid("invalid HTTP method".into()));
    }
    let url = params["url"]
        .as_str()
        .ok_or_else(|| TaskError::Business("HTTP URL missing".into()))?
        .to_owned();
    let mut request = json!({
        "method": method,
        "url": url,
        "headers": params.get("headers").cloned().unwrap_or(json!({})),
        "body": params.get("body").cloned().unwrap_or(Value::Null),
        "proxy": params.get("proxy").cloned().unwrap_or(Value::Null),
        "credential": params.get("credential").cloned().unwrap_or(Value::Null),
    });
    if kind == NodeType::Llm {
        request["adapter"] = json!("llm");
    }

    Ok((method, url, request))
}

pub(crate) fn resolve_input(params: &Value, input: &Value) -> Result<Option<Value>, TaskError> {
    // 建图期已校验 fields 为数组；走到这里还不是数组，只可能是
    // ${} 模板展开出了非数组——不能静默放空，按业务错误失败
    let Some(fields) = params["fields"].as_array() else {
        return Err(TaskError::Business(
            "input 节点的 fields 必须是数组（模板展开后亦然）".into(),
        ));
    };
    let run_input = input.as_object();
    let mut resolved = serde_json::Map::new();
    let mut waiting = false;
    for field in fields {
        // 缺 key 的字段无法交付，静默跳过（不算「待填写」）：
        // 否则一个坏字段会让节点永远挂起。
        let Some(key) = field.get("key").and_then(Value::as_str) else {
            continue;
        };
        // null 视为未提供：JSON 里 null 与「没这个键」语义相同。
        let value = run_input
            .and_then(|o| o.get(key))
            .filter(|v| !v.is_null())
            .or_else(|| field.get("default"));
        match value {
            Some(v) => {
                resolved.insert(key.to_string(), v.clone());
            }
            // 缺字段只记「待填写」，不提前返回：其余字段能解析
            // 的先解析，交付对象才是完整的。
            None => waiting = true,
        }
    }

    Ok((!waiting).then_some(Value::Object(resolved)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn opaque_code_and_repeatable_context() {
        let node:Node=serde_json::from_value(json!({"id":"n","type":"script","params":{"code":"return [`v${input.x}`,Date.now(),Math.random()];","extra":"${input.x}"}})).unwrap();
        let input = json!({"x":9});
        let d = determinism(&json!({"clock_ms":123,"seed":"test"}));
        let params = expand(&node, &input, &json!({}), d, &Value::Null).unwrap();
        assert_eq!(node.params["code"], params["code"]);
        let run = || {
            compute(
                NodeType::Script,
                &params,
                input.clone(),
                json!({}),
                d,
                &NodeLogger::disabled(),
            )
            .unwrap()
        };
        assert_eq!(run(), run());
        assert_eq!(run().0[0], "v9");
    }
}
