//! `flow-cli run`：手动触发 run + 运行记录查询/取消。
//!
//! 触发（`run start`）与服务端 `run.start` 一对一：CLI 只负责收集参数与
//! 轮询终态，「草稿试运行准入」「创建前校验定义」仍由服务端单点裁决
//! （DESIGN.md §11 的 `resolve_runnable_definition`）。
//!
//! 等待策略是有意的简单：`run.get` 300ms 轮询到终态或超时。订阅流
//! （`run.subscribe`）能把等待降到事件驱动，但那是服务端推送优化，对 CLI
//! 的一次性等待没有收益，反而多一条会断开的通道要兜底。

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use jsonrpsee::ws_client::WsClient;
use serde_json::{json, Value};

use crate::cli::{RunCommand, StartArgs};
use crate::client::{call, object};
use crate::error::CliError;
use crate::output::{
    duration_text, load_json_arg, local_time, note, print_json, short_id, table, truncate_chars,
};

/// 分派 run 子命令到各自的实现。
pub async fn dispatch(client: &WsClient, json: bool, command: RunCommand) -> Result<(), CliError> {
    match command {
        RunCommand::Start(args) => start(client, json, args).await,
        RunCommand::Wait { run_id, timeout } => wait(client, json, run_id, timeout).await,
        RunCommand::List {
            workflow_id,
            status,
            source,
            limit,
        } => list(client, json, workflow_id, status, source, limit).await,
        RunCommand::Get { run_id } => get(client, json, &run_id).await,
        RunCommand::Events { run_id, from_seq } => events(client, &run_id, from_seq).await,
        RunCommand::OtelLogs {
            run_id,
            from_seq,
            limit,
            include_body,
        } => crate::otel::logs(client, &run_id, from_seq, limit, include_body).await,
        RunCommand::Timeline { run_id } => timeline(client, json, &run_id).await,
        RunCommand::Cancel { run_id } => cancel(client, json, &run_id).await,
        RunCommand::Approvals { run_id, all } => approvals(client, json, run_id, all).await,
        RunCommand::Approve {
            run_id,
            node_id,
            operation_id,
            request_hash,
            scope,
        } => {
            decide(
                client,
                json,
                true,
                &run_id,
                &node_id,
                &operation_id,
                &request_hash,
                &scope,
                None,
            )
            .await
        }
        RunCommand::Deny {
            run_id,
            node_id,
            operation_id,
            request_hash,
            reason,
        } => {
            decide(
                client,
                json,
                false,
                &run_id,
                &node_id,
                &operation_id,
                &request_hash,
                "once",
                Some(&reason),
            )
            .await
        }
        RunCommand::ApprovalsRevoke {
            run_id,
            node_id,
            digest,
        } => approvals_revoke(client, json, &run_id, &node_id, &digest).await,
    }
}

/// 待审批收件箱：表格输出操作摘要（命令全文在 JSON 面里）。
async fn approvals(
    client: &WsClient,
    json: bool,
    run_id: Option<String>,
    all: bool,
) -> Result<(), CliError> {
    let mut params = Vec::new();
    if let Some(run_id) = run_id {
        params.push(("run_id", json!(run_id)));
    }
    if all {
        params.push(("all", json!(true)));
    }
    let result = call(client, "approvals.list", object(params)).await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    let items = result["items"].as_array().cloned().unwrap_or_default();
    if items.is_empty() {
        note("没有待审批的操作");
        return Ok(());
    }
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|item| {
            let summary = item["specs"]
                .as_array()
                .map(|specs| {
                    specs
                        .iter()
                        .map(spec_summary)
                        .collect::<Vec<_>>()
                        .join(" + ")
                })
                .unwrap_or_default();
            vec![
                short_id(item["run_id"].as_str().unwrap_or_default()),
                item["node_id"].as_str().unwrap_or_default().to_string(),
                item["status"].as_str().unwrap_or_default().to_string(),
                summary,
                item["operation_id"]
                    .as_str()
                    .map(short_id)
                    .unwrap_or_default(),
            ]
        })
        .collect();
    println!(
        "{}",
        table(&["RUN", "节点", "状态", "操作", "OPERATION"], &rows,)
    );
    note(
        "flow-cli run approve/deny 需要 operation_id 与 request_hash（run approvals --json 查看）",
    );
    Ok(())
}

/// 单条需求的人类摘要（http/命令/密钥名……）。
fn spec_summary(spec: &Value) -> String {
    match spec["action"].as_str() {
        Some("net") => format!(
            "{} {}",
            spec["method"].as_str().unwrap_or("?"),
            spec["url"].as_str().unwrap_or("?")
        ),
        Some("exec") => format!(
            "{} {}",
            spec["executable"].as_str().unwrap_or("?"),
            spec["argv"]
                .as_array()
                .map(|argv| {
                    argv.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .unwrap_or_default()
        ),
        Some("shell") => format!("sh -c {}", spec["script_digest"].as_str().unwrap_or("?")),
        Some("secret") => format!("secret {}", spec["secret_name"].as_str().unwrap_or("?")),
        Some("llm_call") => format!(
            "llm {} {}",
            spec["provider"].as_str().unwrap_or("?"),
            spec["model"].as_str().unwrap_or("?")
        ),
        Some("send_email") => format!(
            "email → {}",
            spec["recipients"]
                .as_array()
                .map(|to| to
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(","))
                .unwrap_or_default()
        ),
        Some("file_write") => format!("write {}", spec["path"].as_str().unwrap_or("?")),
        Some("file_read") => format!("read {}", spec["path"].as_str().unwrap_or("?")),
        Some("file_delete") => format!("delete {}", spec["path"].as_str().unwrap_or("?")),
        _ => spec.to_string(),
    }
}

/// run.approve / run.deny。
#[allow(clippy::too_many_arguments)]
async fn decide(
    client: &WsClient,
    json: bool,
    allow: bool,
    run_id: &str,
    node_id: &str,
    operation_id: &str,
    request_hash: &str,
    scope: &str,
    reason: Option<&str>,
) -> Result<(), CliError> {
    let method = if allow { "run.approve" } else { "run.deny" };
    let mut params = vec![
        ("run_id", json!(run_id)),
        ("node_id", json!(node_id)),
        ("operation_id", json!(operation_id)),
        ("request_hash", json!(request_hash)),
    ];
    if allow {
        params.push(("scope", json!(scope)));
    }
    if let Some(reason) = reason {
        params.push(("reason", json!(reason)));
    }
    let result = call(client, method, object(params)).await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    let decided = if allow {
        format!(
            "已批准（{}）",
            result["decision"].as_str().unwrap_or("allowed")
        )
    } else {
        "已拒绝".to_string()
    };
    note(format!(
        "{decided}：run {} 节点 {}",
        short_id(run_id),
        node_id
    ));
    Ok(())
}

/// run.approvals.revoke。
async fn approvals_revoke(
    client: &WsClient,
    json: bool,
    run_id: &str,
    node_id: &str,
    digest: &str,
) -> Result<(), CliError> {
    let result = call(
        client,
        "run.approvals.revoke",
        object(vec![
            ("run_id", json!(run_id)),
            ("node_id", json!(node_id)),
            ("digest", json!(digest)),
        ]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    note(format!(
        "已撤销 run {} 节点 {} 的 Run 精确授权",
        short_id(run_id),
        node_id
    ));
    Ok(())
}

/// 手动触发：接受 workflow_id 或 name（name 在本地解析成 id），默认等终态。
async fn start(client: &WsClient, json: bool, args: StartArgs) -> Result<(), CliError> {
    let StartArgs {
        workflow,
        input,
        version,
        preview,
        detach,
        timeout,
    } = args;
    let workflow_id = crate::workflow::resolve_workflow_id(client, &workflow).await?;
    let input = match input {
        Some(raw) => load_json_arg(&raw, "run 输入")?,
        None => Value::Null,
    };

    let mut params = vec![("workflow_id", json!(workflow_id))];
    if let Some(version) = version {
        params.push(("version", json!(version)));
    }
    if preview {
        params.push(("preview", json!(true)));
    }
    params.push(("input", input));
    let timer = flow_telemetry::Timer::start();
    let created = call(client, "run.start", object(params)).await?;
    let run_id = created["run_id"].as_str().unwrap_or_default().to_string();
    timer.finish(&run_id, flow_telemetry::Operation::Client, false);
    let version = created["workflow_version"].as_i64().unwrap_or_default();
    note(format!(
        "触发 workflow {workflow_id} v{version} → run {run_id}"
    ));

    if detach {
        if json {
            print_json(&created);
        } else {
            // detach 模式 stdout 只留 run_id，方便 `$(flow-cli run start … --detach)` 取用
            println!("{run_id}");
        }
        return Ok(());
    }

    wait(client, json, run_id, timeout).await
}

async fn wait(client: &WsClient, json: bool, run_id: String, timeout: u64) -> Result<(), CliError> {
    let run = wait_terminal(client, &run_id, Duration::from_secs(timeout)).await?;
    let status = run["status"].as_str().unwrap_or_default().to_string();
    note(format!(
        "run {run_id} {status}（耗时 {}）",
        run_seconds(&run)
            .map(duration_text)
            .unwrap_or_else(|| "未知".to_string())
    ));

    if status == "succeeded" {
        if json {
            print_json(&run);
        } else {
            print_json(run.get("output").unwrap_or(&Value::Null));
        }
        return Ok(());
    }
    if json {
        print_json(&run);
    }
    Err(CliError::RunFailed {
        run_id,
        status,
        error: run["error"].as_str().map(str::to_string),
    })
}

/// 轮询到终态。`awaiting_resume`（human_task 等待 / 待人工裁决）**不是**终态，
/// CLI 会一直等到超时——想在等待期间交付信号或裁决，用别的客户端
/// （web 前端 / run.signal）；CLI 只覆盖触发与查询，不引入第二条写入路径。
async fn wait_terminal(
    client: &WsClient,
    run_id: &str,
    timeout: Duration,
) -> Result<Value, CliError> {
    let started = Instant::now();
    loop {
        let run = run_record(client, run_id).await?;
        let status = run["status"].as_str().unwrap_or_default();
        if flow_dto::RunStatus::is_terminal_str(status) {
            return Ok(run);
        }
        if started.elapsed() >= timeout {
            return Err(CliError::local(format!(
                "run {run_id} 在 {} 秒内未终结（当前 {status}），运行未取消。继续等待请用 run wait {run_id} --timeout 秒数",
                timeout.as_secs()
            )));
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// 读取一次运行记录（取响应里的 `run` 字段）。
async fn run_record(client: &WsClient, run_id: &str) -> Result<Value, CliError> {
    Ok(call(
        client,
        "run.get.view",
        object(vec![("run_id", json!(run_id))]),
    )
    .await?
    .get("run")
    .cloned()
    .unwrap_or(Value::Null))
}

/// run 耗时（秒）。两端都可能缺（未 started_at 或未 ended_at）时返回 None。
fn run_seconds(run: &Value) -> Option<f64> {
    let started = parse_time(run.get("started_at")?.as_str()?)?;
    let ended = parse_time(run.get("ended_at")?.as_str()?)?;
    Some((ended - started).num_milliseconds() as f64 / 1000.0)
}

/// 解析 RFC3339 时间戳；格式不认识就返回 None（不猜）。
fn parse_time(iso: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(iso)
        .ok()
        .map(|time| time.with_timezone(&Utc))
}

/// 列出运行记录（新的在前），支持按工作流/状态/来源过滤。
async fn list(
    client: &WsClient,
    json: bool,
    workflow_id: Option<String>,
    status: Option<String>,
    source: Option<String>,
    limit: i64,
) -> Result<(), CliError> {
    let mut params: Vec<(&str, Value)> = vec![];
    if let Some(workflow_id) = &workflow_id {
        params.push(("workflow_id", json!(workflow_id)));
    }
    if let Some(status) = &status {
        params.push(("status", json!(status)));
    }
    if let Some(source) = &source {
        params.push(("source", json!(source)));
    }
    params.push(("limit", json!(limit)));
    let result = call(client, "run.list.view", object(params)).await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    let runs = result["runs"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let rows: Vec<Vec<String>> = runs
        .iter()
        .map(|run| {
            vec![
                short_id(run["id"].as_str().unwrap_or_default()),
                short_id(run["workflow_id"].as_str().unwrap_or_default()),
                format!("v{}", run["workflow_version"].as_i64().unwrap_or_default()),
                run["status"].as_str().unwrap_or_default().to_string(),
                run["source"].as_str().unwrap_or_default().to_string(),
                local_time(run["started_at"].as_str().unwrap_or_default()),
            ]
        })
        .collect();
    note(format!(
        "共 {} 条运行记录（id 已截断至 12 字符，全量用 --json）",
        runs.len()
    ));
    println!(
        "{}",
        table(
            &[
                "RUN_ID",
                "WORKFLOW_ID",
                "VERSION",
                "STATUS",
                "SOURCE",
                "STARTED AT"
            ],
            &rows
        )
    );
    Ok(())
}

/// 查看一次运行的完整记录。
async fn get(client: &WsClient, json: bool, run_id: &str) -> Result<(), CliError> {
    let result = call(
        client,
        "run.get.view",
        object(vec![("run_id", json!(run_id))]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    let run = result.get("run").cloned().unwrap_or(Value::Null);
    let live = result["live"].as_bool().unwrap_or(false);
    note(format!(
        "# run {} {}｜live={}｜workflow {} v{}",
        run_id,
        run["status"].as_str().unwrap_or_default(),
        live,
        run["workflow_id"].as_str().unwrap_or_default(),
        run["workflow_version"].as_i64().unwrap_or_default()
    ));
    print_json(&result);
    Ok(())
}

/// 原始事件：一行一个 compact JSON（JSONL），可直接 jq / 落盘再分析。
async fn events(client: &WsClient, run_id: &str, from_seq: Option<u64>) -> Result<(), CliError> {
    let mut cursor = Value::Null;
    let mut count = 0;
    loop {
        let result = call(
            client,
            "run.events.page",
            object(vec![
                ("run_id", json!(run_id)),
                ("cursor", cursor),
                ("limit", json!(256)),
            ]),
        )
        .await?;
        for event in result["events"]
            .as_array()
            .ok_or_else(|| CliError::local("invalid event page"))?
        {
            let seq = event["event"]["run_seq"]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| CliError::local("invalid run sequence"))?;
            if from_seq.is_none_or(|from| seq >= from) {
                println!("{event}");
                count += 1;
            }
        }
        cursor = result["next_cursor"].clone();
        if cursor.is_null() {
            break;
        }
    }
    note(format!("共 {count} 条事件"));
    Ok(())
}

/// 查看运行时间线：整体状态 + 每个节点的最终态。
async fn timeline(client: &WsClient, json: bool, run_id: &str) -> Result<(), CliError> {
    let result = call(
        client,
        "run.timeline",
        object(vec![("run_id", json!(run_id))]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    note(format!(
        "run {} {}（phase {}｜seq {}｜{} → {}）",
        run_id,
        result["status"].as_str().unwrap_or_default(),
        result["phase"].as_str().unwrap_or_default(),
        result["last_seq"].as_i64().unwrap_or_default(),
        local_time(result["started_at"].as_str().unwrap_or_default()),
        result["ended_at"]
            .as_str()
            .map(local_time)
            .unwrap_or_else(|| "未结束".to_string())
    ));
    let nodes = result["nodes"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let rows: Vec<Vec<String>> = nodes
        .iter()
        .map(|node| {
            vec![
                node["id"].as_str().unwrap_or_default().to_string(),
                node["state"].as_str().unwrap_or_default().to_string(),
                node["attempts"].as_i64().unwrap_or_default().to_string(),
                node["duration_ms"]
                    .as_i64()
                    .map(|ms| format!("{ms}ms"))
                    .unwrap_or_else(|| "-".to_string()),
                node_outcome(node),
            ]
        })
        .collect();
    println!(
        "{}",
        table(
            &["NODE", "STATE", "ATTEMPTS", "DURATION", "OUTPUT / ERROR"],
            &rows
        )
    );
    Ok(())
}

/// 时间线最后一列：优先错误，其次输出（都压缩成单行并截断，完整值走 --json）。
fn node_outcome(node: &Value) -> String {
    if let Some(error) = node["error"].as_str() {
        return format!("✘ {}", truncate_chars(error, 60));
    }
    if let Some(reason) = node["reason"].as_str() {
        return format!("跳过：{}", truncate_chars(reason, 60));
    }
    match node.get("output") {
        Some(Value::Null) | None => "-".to_string(),
        Some(output) => truncate_chars(&serde_json::to_string(output).unwrap_or_default(), 60),
    }
}

/// 取消一次仍在运行的 run。
///
/// `pending=true` 表示取消请求已入队但尚未生效，
/// 需要用 `run get` 再确认一次。
async fn cancel(client: &WsClient, json: bool, run_id: &str) -> Result<(), CliError> {
    let result = call(
        client,
        "run.cancel",
        object(vec![("run_id", json!(run_id))]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    if result["pending"].as_bool() == Some(true) {
        note(format!(
            "run {run_id} 取消请求已入队（pending，用 run get 确认）"
        ));
    } else {
        note(format!("已取消 run {run_id}"));
    }
    Ok(())
}

#[cfg(test)]
/// run 展示逻辑的回归测试。
///
/// 这些用例守的是「缺字段时返回 None 而不是 0」这类约定——
/// 把未知耗时显示成 0 秒会让用户误判运行是瞬时完成的。
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn run_seconds_prefers_logged_timestamps() {
        let run = json!({
            "started_at": "2026-01-01T00:00:00+00:00",
            "ended_at": "2026-01-01T00:00:02.500+00:00",
        });
        assert_eq!(run_seconds(&run), Some(2.5));
    }

    #[test]
    fn run_seconds_is_none_for_unfinished_run() {
        assert_eq!(
            run_seconds(&json!({"started_at": "2026-01-01T00:00:00+00:00"})),
            None
        );
        assert_eq!(run_seconds(&json!({})), None);
    }

    #[test]
    fn node_outcome_prefers_error_then_reason_then_output() {
        assert!(node_outcome(&json!({"error": "boom", "output": {"a": 1}})).contains("boom"));
        assert!(node_outcome(&json!({"reason": "upstream_skipped"})).contains("跳过"));
        assert_eq!(
            node_outcome(&json!({"output": {"ok": true}})),
            "{\"ok\":true}"
        );
        assert_eq!(node_outcome(&json!({"output": null})), "-");
    }
}
