//! Prepared input for the script worker, shared by local and managed execution.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{condition_cases, condition_default_port, NodeType};

/// 多分支 condition 求值结果里标记「选中下标」的键；宿主据此取端口名。
/// 用户表达式返回的是自己的值（包在 `value` 里），不会与这个顶层键混淆。
pub const CONDITION_MARKER: &str = "__flow_condition";

pub const SCRIPT_V1_HANDLER: &str = "script.v1";

/// Frozen clock and seed for reproducible script evaluation.
#[derive(Clone, Copy, Deserialize, Serialize)]
pub struct JsDeterminism {
    pub clock_ms: i64,
    pub seed: u32,
}

#[derive(Deserialize, Serialize)]
pub struct ScriptTask {
    pub code: String,
    pub input: Value,
    pub nodes: Value,
    pub timeout_ms: Option<u64>,
    pub determinism: Option<JsDeterminism>,
}

impl ScriptTask {
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms.unwrap_or(2000).min(30_000))
    }

    pub fn from_prepared(
        kind: NodeType,
        params: &Value,
        input: Value,
        nodes: Value,
        determinism: Option<JsDeterminism>,
    ) -> Option<Self> {
        let code = match kind {
            NodeType::Script => params["code"].as_str().unwrap_or("").to_owned(),
            NodeType::Condition => condition_code(params)?,
            _ => return None,
        };
        Some(Self {
            code,
            input,
            nodes,
            timeout_ms: params["timeout_ms"].as_u64(),
            determinism,
        })
    }
}

/// condition 的求值脚本。
///
/// 旧版单条件写法保持 `return (expr);` 原样——输出字节与回归指纹不能因为
/// 重构而变。多分支按定义顺序**短路**求值：后一条表达式可能抛错，前面的
/// 分支命中后不该再去碰它；命中时返回下标与值，全不命中返回 -1，由
/// [`condition_outcome`] 换算成端口名。
fn condition_code(params: &Value) -> Option<String> {
    let cases = condition_cases(params)?;
    if params.get("cases").is_none() {
        return Some(format!("return ({});", cases[0].expr));
    }
    let mut code = String::from("var __f = [\n");
    for case in &cases {
        code.push_str("  function () { return (");
        code.push_str(&case.expr);
        code.push_str("); },\n");
    }
    code.push_str("];\n");
    code.push_str("for (var __i = 0; __i < __f.length; __i++) {\n");
    code.push_str("  var __v = __f[__i]();\n");
    code.push_str("  if (__v) return { \"");
    code.push_str(CONDITION_MARKER);
    code.push_str("\": __i, \"value\": __v };\n");
    code.push_str("}\n");
    code.push_str("return { \"");
    code.push_str(CONDITION_MARKER);
    code.push_str("\": -1, \"value\": null };\n");
    Some(code)
}

/// 把 condition 的脚本结果换算成（节点输出，选中的端口名）。
///
/// 旧版写法：输出就是表达式原值，按真值选 `true` / `false` 端口。多分支：
/// 输出是命中分支的值（兜底为 null），端口是分支 id 或兜底端口。
///
/// # Errors
/// 参数不合法（建图期已拒）或结果缺少宿主标记时返回错误文本。
pub fn condition_outcome(params: &Value, result: Value) -> Result<(Value, Option<String>), String> {
    let cases = condition_cases(params).ok_or_else(|| "condition has no branches".to_owned())?;
    if params.get("cases").is_none() {
        let port = if truthy(&result) { "true" } else { "false" };
        return Ok((result, Some(port.to_owned())));
    }
    let selected = result
        .get(CONDITION_MARKER)
        .and_then(Value::as_i64)
        .ok_or_else(|| "condition result missing the branch marker".to_owned())?;
    let value = result.get("value").cloned().unwrap_or(Value::Null);
    let port = match usize::try_from(selected) {
        Ok(index) => cases
            .get(index)
            .map(|case| case.id.clone())
            .ok_or_else(|| "condition selected an unknown branch".to_owned())?,
        Err(_) => condition_default_port(params).to_owned(),
    };
    Ok((value, Some(port)))
}

/// JavaScript truthiness for JSON values, including empty arrays and objects.
pub fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 旧版单条件写法的脚本与结果换算保持原样：输出是表达式原值，端口按真值
    /// 二选一——存量定义的输出字节与回归指纹不随重构变化。
    #[test]
    fn legacy_condition_keeps_its_original_shape() {
        let params = serde_json::json!({"expr": "input.n >= 10"});
        let task =
            ScriptTask::from_prepared(NodeType::Condition, &params, Value::Null, Value::Null, None)
                .unwrap();
        assert_eq!(task.code, "return (input.n >= 10);");
        assert_eq!(
            condition_outcome(&params, serde_json::json!(false)).unwrap(),
            (serde_json::json!(false), Some("false".into()))
        );
        assert_eq!(
            condition_outcome(&params, serde_json::json!({ "mark": true })).unwrap(),
            (serde_json::json!({ "mark": true }), Some("true".into()))
        );
    }

    /// 多分支：脚本按顺序短路求值并把命中下标带回；换算成端口名与命中值，
    /// 全不命中走 else、输出 null。
    #[test]
    fn multi_branch_condition_reports_the_selected_port() {
        let params = serde_json::json!({"cases": [
            {"id": "big", "expr": "input.n > 100"},
            {"id": "mid", "expr": "input.n > 10"}
        ]});
        let task =
            ScriptTask::from_prepared(NodeType::Condition, &params, Value::Null, Value::Null, None)
                .unwrap();
        assert!(task
            .code
            .contains("function () { return (input.n > 100); }"));
        assert!(task.code.contains("function () { return (input.n > 10); }"));
        assert!(task.code.starts_with("var __f = ["));
        let hit = |index: i64, value: Value| serde_json::json!({ CONDITION_MARKER: index, "value": value });
        assert_eq!(
            condition_outcome(&params, hit(1, serde_json::json!(42))).unwrap(),
            (serde_json::json!(42), Some("mid".into()))
        );
        assert_eq!(
            condition_outcome(&params, hit(-1, Value::Null)).unwrap(),
            (Value::Null, Some("else".into()))
        );
        // 结果缺标记 / 下标越界：不猜，报错
        assert!(condition_outcome(&params, serde_json::json!(true)).is_err());
        assert!(condition_outcome(&params, hit(2, Value::Null)).is_err());
        // 参数不合法：脚本都构造不出来
        assert!(ScriptTask::from_prepared(
            NodeType::Condition,
            &serde_json::json!({}),
            Value::Null,
            Value::Null,
            None
        )
        .is_none());
    }
}
