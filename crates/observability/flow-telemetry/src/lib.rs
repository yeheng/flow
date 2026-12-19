//! Optional local OTLP JSON spans. Run/dispatch identities already cross IPC,
//! so no ambient context can leak between concurrent tasks or reused workers.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    io::Write,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub fn trace_id(run: &str) -> [u8; 16] {
    if let Ok(id) = uuid::Uuid::parse_str(run) {
        if !id.is_nil() {
            return id.into_bytes();
        }
    }
    let mut id = [0; 16];
    id.copy_from_slice(&Sha256::digest(run.as_bytes())[..16]);
    if id == [0; 16] {
        id[15] = 1;
    }
    id
}

pub fn span_id(trace: [u8; 16], node: &str, attempt: u32) -> String {
    let hash = Sha256::new()
        .chain_update(trace)
        .chain_update([0])
        .chain_update(node.as_bytes())
        .chain_update([0])
        .chain_update(attempt.to_be_bytes())
        .finalize();
    if hash[..8] == [0; 8] {
        "0000000000000001".into()
    } else {
        hex::encode(&hash[..8])
    }
}

fn scoped(trace: [u8; 16], role: &str, key: &str) -> String {
    let hash = Sha256::new()
        .chain_update(trace)
        .chain_update([1])
        .chain_update(role)
        .chain_update([0])
        .chain_update(key)
        .finalize();
    hex::encode(
        u64::from_be_bytes(hash[..8].try_into().unwrap())
            .max(1)
            .to_be_bytes(),
    )
}

pub enum Operation<'a> {
    Client,
    Start,
    Import(&'a str),
    Dispatch {
        id: &'a str,
        assignment: Option<&'a str>,
        resume: bool,
    },
    Node {
        dispatch: &'a str,
        node: &'a str,
        attempt: u32,
    },
}

/// A timer is deliberately not a drop guard. Cancellation or SIGKILL must
/// never manufacture a completed span.
pub struct Timer(Option<(SystemTime, Instant)>);

impl Timer {
    pub fn start() -> Self {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        Self(
            ENABLED
                .get_or_init(|| std::env::var("FLOW_OTEL_STDERR").as_deref() == Ok("1"))
                .then(|| (SystemTime::now(), Instant::now())),
        )
    }

    pub fn finish(self, run: &str, operation: Operation<'_>, failed: bool) {
        let Some((clock, instant)) = self.0 else {
            return;
        };
        let Ok(start) = clock.duration_since(UNIX_EPOCH) else {
            return;
        };
        let Ok(start) = u64::try_from(start.as_nanos()) else {
            return;
        };
        let Ok(duration) = u64::try_from(instant.elapsed().as_nanos()) else {
            return;
        };
        let Some(end) = start.checked_add(duration) else {
            return;
        };
        if run.is_empty() {
            return;
        }
        let client = matches!(operation, Operation::Client);
        let line = format!(
            "FLOW_OTLP {}\n",
            project(run, operation, failed, start, end)
        );
        // Keep one short write even when several executors inherit stderr.
        if line.len() > 4096 {
            return;
        }
        if client {
            // A detached CLI can exit immediately after printing its receipt.
            let _ = std::io::stderr().write_all(line.as_bytes());
        } else if let Some(writer) = writer() {
            let _ = writer.try_send(line);
        }
    }
}

// Backpressure on a diagnostic pipe must not block dispatch or hold a
// transaction open. One bounded queue per process, best effort on shutdown.
fn writer() -> Option<&'static std::sync::mpsc::SyncSender<String>> {
    use std::sync::{mpsc, OnceLock};
    static WRITER: OnceLock<Option<mpsc::SyncSender<String>>> = OnceLock::new();
    WRITER
        .get_or_init(|| {
            let (tx, rx) = mpsc::sync_channel::<String>(256);
            std::thread::Builder::new()
                .name("flow-otel".into())
                .spawn(move || {
                    for line in rx {
                        if std::io::stderr().write_all(line.as_bytes()).is_err() {
                            break;
                        }
                    }
                })
                .ok()?;
            Some(tx)
        })
        .as_ref()
}

fn project(run: &str, operation: Operation<'_>, failed: bool, start: u64, end: u64) -> Value {
    let trace = trace_id(run);
    let root = scoped(trace, "start", "");
    let mut extra = json!({});
    let (service, name, kind, id, parent) = match operation {
        // The RPC client learns the Run ID only on receipt. Link the client
        // to admission without inventing a client parent for API-only runs.
        Operation::Client => {
            extra["links"] = json!([{"traceId":hex::encode(trace),"spanId":root}]);
            (
                "flow-cli",
                "run.start",
                3,
                scoped(trace, "client", ""),
                None,
            )
        }
        Operation::Start => ("flow-backend", "run.admit", 1, root, None),
        Operation::Import(id) => (
            "flow-agent",
            "run.import",
            5,
            scoped(trace, "import", id),
            Some(root),
        ),
        Operation::Dispatch {
            id,
            assignment,
            resume,
        } => {
            let dispatch = scoped(trace, "dispatch", id);
            if resume {
                (
                    "flow-backend",
                    "dispatch.resume",
                    1,
                    scoped(trace, "resume", &uuid::Uuid::now_v7().to_string()),
                    Some(dispatch),
                )
            } else {
                (
                    "flow-backend",
                    "node.dispatch",
                    4,
                    dispatch,
                    Some(assignment.map_or(root, |a| scoped(trace, "import", a))),
                )
            }
        }
        Operation::Node {
            dispatch,
            node,
            attempt,
        } => {
            extra["attributes"] = json!([
                {"key":"flow.node.id","value":{"stringValue":node}},
                {"key":"flow.node.attempt","value":{"intValue":attempt.to_string()}}
            ]);
            (
                "flow-executor",
                "node.execute",
                5,
                span_id(trace, node, attempt),
                Some(scoped(trace, "dispatch", dispatch)),
            )
        }
    };
    let mut span = json!({"traceId":hex::encode(trace),"spanId":id,"name":name,"kind":kind,
        "startTimeUnixNano":start.to_string(),"endTimeUnixNano":end.to_string(),
        "status":{"code":if failed {2} else {0}}});
    if let Some(parent) = parent {
        span["parentSpanId"] = json!(parent);
    }
    span.as_object_mut()
        .unwrap()
        .append(extra.as_object_mut().unwrap());
    json!({"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":service}}]},
        "scopeSpans":[{"scope":{"name":"flow.execution"},"spans":[span]}]}]})
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(run: &str, op: Operation<'_>, failed: bool) -> Value {
        project(run, op, failed, 100, 200)["resourceSpans"][0]["scopeSpans"][0]["spans"][0].take()
    }

    #[test]
    fn reconnect_has_a_unique_span_and_reuses_dispatch_parent() {
        let drive = |resume| {
            span(
                "run-1",
                Operation::Dispatch {
                    id: "dispatch-1",
                    assignment: Some("offer-1"),
                    resume,
                },
                !resume,
            )
        };
        let dispatch = drive(false);
        let import = span("run-1", Operation::Import("offer-1"), false);
        assert_eq!(dispatch["status"]["code"], 2);
        assert_eq!(dispatch["parentSpanId"], import["spanId"]);
        let resume = drive(true);
        assert_eq!(resume["parentSpanId"], dispatch["spanId"]);
        assert_eq!(resume["traceId"], dispatch["traceId"]);
        assert_ne!(resume["spanId"], drive(true)["spanId"]);
        assert!(!resume.to_string().contains("dispatch-1"));
    }

    #[test]
    fn attempts_match_log_ids_across_processes_and_separate_retries() {
        let node = |attempt| {
            span(
                "run-1",
                Operation::Node {
                    dispatch: "dispatch-1",
                    node: "node",
                    attempt,
                },
                attempt == 1,
            )
        };
        assert_eq!(node(1)["spanId"], "560000a4b38a2690");
        assert_eq!(node(1)["status"]["code"], 2);
        assert_ne!(node(1)["spanId"], node(2)["spanId"]);
        assert_eq!(node(1)["traceId"], node(2)["traceId"]);
        assert_eq!(node(2)["startTimeUnixNano"], "100");
        assert_eq!(node(2)["endTimeUnixNano"], "200");
    }
}
