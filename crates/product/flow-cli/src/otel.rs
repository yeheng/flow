//! Read-only projection of one observation page into an OTLP/JSON
//! ExportLogsServiceRequest. No collector or extra network destination.
use crate::{
    client::{call, object},
    error::{io_err, CliError},
};
use chrono::{DateTime, Utc};
use flow_telemetry::{span_id, trace_id};
use jsonrpsee::ws_client::WsClient;
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::Write;

#[derive(Deserialize)]
struct Observation {
    seq: String,
    run_id: String,
    ts: DateTime<Utc>,
    line: Line,
}

#[derive(Deserialize)]
struct Line {
    node_id: String,
    attempt: u32,
    level: String,
    stream: String,
    message: String,
}

fn project(
    run: &str,
    from: u64,
    rows: Vec<Observation>,
    include_body: bool,
) -> Result<(Value, Option<u64>), CliError> {
    let trace = trace_id(run);
    let mut records = Vec::with_capacity(rows.len());
    let mut next = None;
    for row in rows {
        let seq = row
            .seq
            .parse::<u64>()
            .map_err(|_| CliError::local("观测序号无效"))?;
        if row.run_id != run || seq < next.unwrap_or(from) {
            return Err(CliError::local("观测记录的 Run 或顺序不匹配"));
        }
        next = Some(
            seq.checked_add(1)
                .ok_or_else(|| CliError::local("观测序号溢出"))?,
        );
        let line = row.line;
        let severity = match line.level.as_str() {
            "debug" => 5,
            "info" => 9,
            "warn" => 13,
            "error" => 17,
            _ => return Err(CliError::local("未知日志级别")),
        };
        if !matches!(line.stream.as_str(), "engine" | "stdout" | "stderr") {
            return Err(CliError::local("未知日志来源"));
        }
        let observed = row
            .ts
            .timestamp_nanos_opt()
            .filter(|ts| *ts > 0)
            .ok_or_else(|| CliError::local("无效观测时间"))?;
        // ts records observation at the store, not the node's event time.
        let mut record = json!({
            "observedTimeUnixNano":observed.to_string(),
            "traceId":hex::encode(trace),
            "spanId":span_id(trace,&line.node_id,line.attempt),
            "severityNumber":severity,
            "severityText":line.level,
            "attributes":[
                {"key":"flow.node.id","value":{"stringValue":line.node_id}},
                {"key":"flow.node.attempt","value":{"intValue":line.attempt.to_string()}},
                {"key":"flow.log.stream","value":{"stringValue":line.stream}},
                {"key":"flow.observation.seq","value":{"stringValue":row.seq}}
            ]
        });
        if include_body {
            record["body"] = json!({"stringValue":line.message});
        }
        records.push(record);
    }
    Ok((
        json!({"resourceLogs":[{
            "resource":{"attributes":[{"key":"service.name","value":{"stringValue":"flow-journal-server"}}]},
            "scopeLogs":[{"scope":{"name":"flow.observation"},"logRecords":records}]
        }]}),
        next,
    ))
}

pub async fn logs(
    client: &WsClient,
    run: &str,
    from: u64,
    limit: u64,
    include_body: bool,
) -> Result<(), CliError> {
    let mut page = call(
        client,
        "run.observations.page",
        object(vec![
            ("run_id", json!(run)),
            ("from_seq", json!(from.to_string())),
            ("limit", json!(limit)),
        ]),
    )
    .await?;
    let rows = serde_json::from_value(page["records"].take())
        .map_err(|_| CliError::local("无法解析观测记录"))?;
    let (request, next) = project(run, from, rows, include_body)?;
    let loss = &page["loss"];
    if loss["history_incomplete"] == true
        || page["store_loss"]["history_incomplete"] == true
        || ["queue_dropped", "retention_dropped", "storage_dropped"]
            .iter()
            .any(|k| loss[*k].as_u64().unwrap_or(0) > 0)
    {
        eprintln!("观测记录可能不完整，请检查日志留存及丢弃计数");
    }
    writeln!(std::io::stdout().lock(), "{request}")
        .map_err(|e| io_err("写入 OTLP JSON 失败", e))?;
    if let Some(seq) = next {
        eprintln!("继续读取可使用 --from-seq {seq}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(seq: u64) -> Observation {
        serde_json::from_value(json!({"run_id":"run-1","seq":seq.to_string(),"ts":"2026-01-01T00:00:00Z",
            "line":{"node_id":"node","attempt":1,"level":"warn","stream":"engine","message":"private text"},
            "output":{"token":"secret"}})).unwrap()
    }
    #[test]
    fn stable_ids_and_explicit_body_opt_in() {
        let (out, next) = project("run-1", 2, vec![row(2), row(8)], false).unwrap();
        assert_eq!(next, Some(9));
        assert!(!out.to_string().contains("private text"));
        assert!(!out.to_string().contains("secret"));
        let log = &out["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0];
        assert_eq!(log["traceId"], "4e65d3fbe8ad6535681b021b30785b12");
        assert_eq!(log["spanId"], "560000a4b38a2690");
        assert_eq!(log["severityNumber"], 13);
        assert_eq!(log["observedTimeUnixNano"], "1767225600000000000");
        assert!(log.get("timeUnixNano").is_none());
        assert_ne!(log["spanId"], span_id(trace_id("run-1"), "node", 2));
        let (out, _) = project("run-1", 0, vec![row(1)], true).unwrap();
        assert_eq!(
            out["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]["body"]["stringValue"],
            "private text"
        );
    }
    #[test]
    fn reject_mixed_or_repeated_pages() {
        assert!(project("other", 1, vec![row(1)], false).is_err());
        assert!(project("run-1", 1, vec![row(1), row(1)], false).is_err());
        assert!(project("run-1", 2, vec![row(1)], false).is_err());
        assert_ne!(trace_id("00000000-0000-0000-0000-000000000000"), [0; 16]);
    }
}
