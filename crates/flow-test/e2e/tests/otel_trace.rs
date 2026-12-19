//! Exercise real CLI, backend and executor processes, without a collector.
use flow_test_support::{
    io::{cli_bin, server_bin, TempDir},
    wire::{spawn_reporting_ports, ServerProc, TOKEN},
};
use serde_json::{json, Value};
use std::{
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn spans(text: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|line| line.strip_prefix("FLOW_OTLP "))
        .map(|line| {
            assert!(!line.contains("private-input") && !line.contains(TOKEN));
            let mut request: Value = serde_json::from_str(line).unwrap();
            request["resourceSpans"][0]["scopeSpans"][0]["spans"][0].take()
        })
        .collect()
}

#[test]
fn trace_links_cli_admission_dispatch_and_attempt_logs() {
    let tmp = TempDir::new("flow-trace");
    let dir = tmp.path();
    let log = dir.join("server.log");
    let mut command = Command::new(server_bin());
    command
        .env("FLOW_JOURNAL_DATA_DIR", dir.join("journal"))
        .env("FLOW_DATA_DIR", dir.join("secrets"))
        .env("FLOW_HOME", dir.join("home"))
        .env("FLOW_JOURNAL_TOKEN", TOKEN)
        .env("FLOW_OTEL_STDERR", "1")
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap());
    let (child, ports) = spawn_reporting_ports(
        &mut command,
        "FLOW_JOURNAL_ADDR",
        "FLOW_JOURNAL_HTTP_ADDR",
        None,
    )
    .unwrap();
    let server = ServerProc::from_parts(child, ports.rpc, ports.http);
    let cli = |args: &[&str], enabled: bool| {
        let out = Command::new(cli_bin())
            .env("FLOW_HOME", dir.join("home"))
            .env("FLOW_RPC", format!("ws://{}", server.addr()))
            .env("FLOW_JOURNAL_TOKEN", TOKEN)
            .env("FLOW_OTEL_STDERR", if enabled { "1" } else { "0" })
            .args(args)
            .output()
            .unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(out.status.success(), "{stderr}");
        (
            serde_json::from_slice::<Value>(&out.stdout).unwrap(),
            spans(&stderr),
        )
    };
    let file = dir.join("trace.json");
    std::fs::write(&file,json!({"name":"trace-demo","definition":{
        "nodes":[{"id":"s","type":"start"},{"id":"work","type":"script","params":{"code":"return {ok:true};"}},{"id":"e","type":"end"}],
        "edges":[{"from":"s","to":"work"},{"from":"work","to":"e"}]
    }}).to_string()).unwrap();
    cli(
        &["workflow", "import", file.to_str().unwrap(), "--json"],
        false,
    );
    let (_, untraced) = cli(
        &["run", "start", "trace-demo", "--json", "--timeout", "10"],
        false,
    );
    assert!(untraced.is_empty());
    let (run, client) = cli(
        &[
            "run",
            "start",
            "trace-demo",
            "--input",
            r#"{"key":"private-input"}"#,
            "--json",
            "--timeout",
            "10",
        ],
        true,
    );
    assert_eq!(client.len(), 1);
    let run_id = run["id"].as_str().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let records = loop {
        let text = std::fs::read_to_string(&log).unwrap();
        let mut rows = spans(&text[..text.rfind('\n').unwrap_or(0)]);
        rows.retain(|s| s["traceId"] == client[0]["traceId"]);
        if ["node.dispatch", "node.execute"]
            .iter()
            .all(|name| rows.iter().filter(|s| s["name"] == *name).count() >= 3)
        {
            break rows;
        }
        assert!(Instant::now() < deadline, "missing spans: {rows:?}");
        std::thread::sleep(Duration::from_millis(20));
    };
    let root = records.iter().find(|s| s["name"] == "run.admit").unwrap();
    assert_eq!(client[0]["links"][0]["spanId"], root["spanId"]);
    for row in records.iter().chain(&client) {
        assert_eq!(row["traceId"], run_id.replace('-', ""));
        let ns = |key: &str| row[key].as_str().unwrap().parse::<u64>().unwrap();
        assert!(ns("endTimeUnixNano") >= ns("startTimeUnixNano"));
    }
    let node = records
        .iter()
        .find(|s| {
            s["name"] == "node.execute" && s["attributes"][0]["value"]["stringValue"] == "work"
        })
        .unwrap();
    assert!(records.iter().any(|s| s["name"] == "node.dispatch"
        && s["spanId"] == node["parentSpanId"]
        && s["parentSpanId"] == root["spanId"]));
    loop {
        let (logs, emitted) = cli(&["run", "otel-logs", run_id], false);
        assert!(emitted.is_empty());
        if logs["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l["spanId"] == node["spanId"] && l["traceId"] == node["traceId"])
        {
            break;
        }
        assert!(Instant::now() < deadline, "missing correlated logs: {logs}");
        std::thread::sleep(Duration::from_millis(50));
    }
}
