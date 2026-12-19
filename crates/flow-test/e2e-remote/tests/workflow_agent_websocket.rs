use flow_backend::workflow_agent_control::CONTROL_PATH;
use flow_test_support::{
    call_json, io, publish_workflow, run_case_with_env, start_run, try_call_json,
    wait_run_terminal, Conn,
};
use serde_json::json;
use std::{fs, path::Path, time::Duration};
use tokio::process::{Child, Command};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Error};

const AGENT_ID: &str = "runner-a";

fn runner(program: &Path, state: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .current_dir(state)
        .env_clear()
        .env("FLOW_HOME", state)
        .arg("--state-dir")
        .arg(state)
        .kill_on_drop(true);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    command
}

async fn run_and_verify(client: &Conn, workflow_id: &str) -> String {
    let run_id = start_run(client, workflow_id, json!({"test": "websocket"})).await;
    let result = wait_run_terminal(client, &run_id, Duration::from_secs(25)).await;
    assert_eq!(result["run"]["status"], "succeeded", "{result}");
    let facts = call_json(client, "run.agent_facts", json!({"run_id": run_id})).await;
    assert!(
        facts["events"]
            .as_array()
            .is_some_and(|events| !events.is_empty()),
        "{facts}"
    );
    run_id
}

async fn stop(child: &mut Child) {
    child.kill().await.unwrap();
}

#[tokio::test]
async fn workflow_runner_registers_over_websocket_and_reuses_its_saved_identity() {
    let server = io::journal_server_bin();
    run_case_with_env(
        server.to_str().unwrap(),
        &[("FLOW_EXECUTION_MODE", "ipc")],
        |ctx| {
            Box::pin(async move {
                let client = ctx.client().await;
                let url = format!("ws://{}{CONTROL_PATH}", ctx.http_addr());
                let state = tempfile::tempdir().unwrap();
                let bin = state.path().join("bin");
                fs::create_dir(&bin).unwrap();
                let agent = io::agent_bin();
                let executor = io::executor_bin();
                let program = bin.join(agent.file_name().unwrap());
                fs::copy(&agent, &program).unwrap();
                fs::copy(&executor, bin.join(executor.file_name().unwrap())).unwrap();
                let invitation = try_call_json(
                    &client,
                    "agents.invite",
                    json!({
                        "agent_id": AGENT_ID, "labels": ["pool:e2e"], "slot_limit": 2
                    }),
                )
                .await
                .unwrap();
                let mut anonymous = url.as_str().into_client_request().unwrap();
                anonymous
                    .headers_mut()
                    .insert("x-flow-agent-id", AGENT_ID.parse().unwrap());
                assert!(matches!(
                    tokio_tungstenite::connect_async(anonymous).await,
                    Err(Error::Http(response)) if response.status().as_u16() == 401
                ));

                let log = state.path().join("runner.log");
                let mut child = runner(&program, state.path())
                    .env("FLOW_OTEL_STDERR", "1")
                    .stderr(fs::File::create(&log).unwrap())
                    .args(["--master-url", &url, "--agent-id", AGENT_ID, "--slots", "2"])
                    .env(
                        "FLOW_AGENT_ENROLLMENT_TOKEN",
                        invitation["enrollment_token"].as_str().unwrap(),
                    )
                    .spawn()
                    .unwrap();
                let (workflow_id, _) = publish_workflow(
                    &client,
                    "WebSocket Runner",
                    json!({
                        "semantics": 2,
                        "runs_on": {"tags": ["pool:e2e"]},
                        "nodes": [{"id":"s","type":"start"}, {"id":"e","type":"end"}],
                        "edges": [{"from":"s","to":"e"}]
                    }),
                )
                .await;
                try_call_json(
                    &client,
                    "agents.permission",
                    json!({
                        "agent_id": AGENT_ID, "workflow_id": workflow_id, "allow": true
                    }),
                )
                .await
                .unwrap();
                let traced_run = run_and_verify(&client, &workflow_id).await;
                let saved: serde_json::Value = serde_json::from_slice(
                    &std::fs::read(state.path().join("credential")).unwrap(),
                )
                .unwrap();
                for (claimed_id, expected_status) in [("another-runner", 401), (AGENT_ID, 409)] {
                    let mut duplicate = url.as_str().into_client_request().unwrap();
                    duplicate
                        .headers_mut()
                        .insert("x-flow-agent-id", claimed_id.parse().unwrap());
                    duplicate.headers_mut().insert(
                        "authorization",
                        format!("Bearer {}", saved["credential"].as_str().unwrap())
                            .parse()
                            .unwrap(),
                    );
                    assert!(matches!(
                        tokio_tungstenite::connect_async(duplicate).await,
                        Err(Error::Http(response)) if response.status().as_u16() == expected_status
                    ));
                }
                stop(&mut child).await;
                let text = fs::read_to_string(log).unwrap();
                let spans: Vec<_> = text
                    .lines()
                    .filter_map(|s| s.strip_prefix("FLOW_OTLP "))
                    .map(|s| {
                        assert!(!s.contains(saved["credential"].as_str().unwrap()));
                        let mut request: serde_json::Value = serde_json::from_str(s).unwrap();
                        request["resourceSpans"][0]["scopeSpans"][0]["spans"][0].take()
                    })
                    .collect();
                let import = spans.iter().find(|s| s["name"] == "run.import").unwrap();
                assert_eq!(import["traceId"], traced_run.replace('-', ""));
                assert!(
                    spans.iter().any(|d| d["name"] == "node.dispatch"
                        && d["parentSpanId"] == import["spanId"]
                        && d["traceId"] == import["traceId"]
                        && spans.iter().any(|n| n["name"] == "node.execute"
                            && n["parentSpanId"] == d["spanId"]
                            && n["traceId"] == d["traceId"])),
                    "{spans:?}"
                );

                let mut child = runner(&program, state.path()).spawn().unwrap();
                run_and_verify(&client, &workflow_id).await;
                let registry = call_json(&client, "agents.list", json!({})).await;
                assert_eq!(registry["agents"][0]["agent_id"], AGENT_ID);
                assert_eq!(registry["agents"][0]["report"]["slots"], 2);
                stop(&mut child).await;
            })
        },
    )
    .await;
}

#[tokio::test]
async fn workflow_offer_rejection_over_websocket_requeues_the_run_and_its_commands() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

    type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
    async fn request(
        socket: &mut Socket,
        method: &str,
        params: serde_json::Value,
    ) -> serde_json::Value {
        socket
            .send(Message::Text(
                json!({"method":method,"params":params}).to_string().into(),
            ))
            .await
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(response.to_text().unwrap()).unwrap()
    }

    let server = io::journal_server_bin();
    run_case_with_env(
        server.to_str().unwrap(),
        &[("FLOW_EXECUTION_MODE", "ipc")],
        |ctx| {
            Box::pin(async move {
                let client = ctx.client().await;
                let url = format!("ws://{}{CONTROL_PATH}", ctx.http_addr());
                let (workflow, _) = publish_workflow(
                    &client,
                    "offer rejection",
                    json!({
                        "semantics": 2,
                        "runs_on": {"tags": ["pool:e2e"]},
                        "nodes": [{"id":"s","type":"start"}, {"id":"e","type":"end"}],
                        "edges": [{"from":"s","to":"e"}]
                    }),
                )
                .await;
                let report = json!({
                    "runtime": flow_dispatcher::execution_protocol::contract::RUNTIME_ID,
                    "slots": 1, "tags": [], "custom_nodes": []
                });
                let enroll = |agent: &'static str, credential: String| {
                    let client = &client;
                    let url = &url;
                    let report = &report;
                    let workflow = &workflow;
                    async move {
                        let invitation = try_call_json(
                            client,
                            "agents.invite",
                            json!({
                                "agent_id": agent, "labels": ["pool:e2e"], "slot_limit": 1
                            }),
                        )
                        .await
                        .unwrap();
                        let mut handshake = url.as_str().into_client_request().unwrap();
                        handshake
                            .headers_mut()
                            .insert("x-flow-agent-id", agent.parse().unwrap());
                        handshake.headers_mut().insert(
                            "authorization",
                            format!("Bearer {credential}").parse().unwrap(),
                        );
                        handshake.headers_mut().insert(
                            "x-flow-enrollment-token",
                            invitation["enrollment_token"]
                                .as_str()
                                .unwrap()
                                .parse()
                                .unwrap(),
                        );
                        let (mut socket, _) =
                            tokio_tungstenite::connect_async(handshake).await.unwrap();
                        assert_eq!(
                            request(&mut socket, "report", report.clone()).await["status"],
                            204
                        );
                        call_json(
                            client,
                            "agents.permission",
                            json!({
                                "agent_id": agent, "workflow_id": workflow, "allow": true
                            }),
                        )
                        .await;
                        socket
                    }
                };
                let mut first = enroll("first", "a".repeat(64)).await;
                let mut second = enroll("second", "b".repeat(64)).await;
                let run = start_run(&client, &workflow, json!(null)).await;

                let offer = request(&mut first, "pickup", json!(null)).await;
                assert_eq!(offer["value"]["run"]["run_id"], run);
                call_json(
                    &client,
                    "run.cancel",
                    json!({"run_id":run,"request_id":"cancel-test"}),
                )
                .await;
                let status =
                    json!({"scope":format!("run.cancel:{run}"),"request_id":"cancel-test"});
                assert_eq!(
                    call_json(&client, "command.status", status.clone()).await["delivery_state"],
                    "queued"
                );
                let revoked = request(
                    &mut first,
                    "reject",
                    json!({
                        "assignment_id": offer["value"]["assignment_id"], "report": report
                    }),
                )
                .await;
                assert_eq!(revoked["status"], 204);
                assert!(request(&mut first, "pickup", json!(null)).await["value"].is_null());

                let replacement = request(&mut second, "pickup", json!(null)).await;
                assert_eq!(replacement["value"]["run"]["run_id"], run);
                assert_ne!(
                    replacement["value"]["assignment_id"],
                    offer["value"]["assignment_id"]
                );
                assert_eq!(
                    request(
                        &mut second,
                        "received",
                        json!({
                            "assignment_id": replacement["value"]["assignment_id"]
                        })
                    )
                    .await["status"],
                    204
                );
                let commands = request(&mut second, "commands", json!(null)).await;
                assert_eq!(commands["value"][0]["run_id"], run);
                assert_eq!(commands["value"][0]["command"]["kind"], "cancel");
                let ack = request(
                    &mut second,
                    "command-ack",
                    json!({"command_id":commands["value"][0]["command_id"],"error":null}),
                )
                .await;
                assert_eq!(ack["status"], 204);
                let receipt = call_json(&client, "command.status", status).await;
                assert_eq!(receipt["delivery_state"], "acknowledged");
                assert_eq!(receipt["result"]["status"], "queued");
            })
        },
    )
    .await;
}
