use flow_backend::workflow_agent_control::CONTROL_PATH;
use flow_test_support::{
    call_json,
    fixtures::{timeline_node, StubHttp},
    io, publish_workflow, run_case_with_env, start_run, try_call_json, wait_run_terminal, Conn,
};
use serde_json::json;
use std::{
    fs,
    net::SocketAddr,
    path::Path,
    time::{Duration, Instant},
};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::watch;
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
                // 跨度由后台线程写进日志，Run 结束时可能还没写完：等它们连成一条链再停。
                let trace = traced_run.replace('-', "");
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    let text = fs::read_to_string(&log).unwrap();
                    // 最后一行可能只写了一半。
                    let spans: Vec<_> = text[..text.rfind('\n').unwrap_or(0)]
                        .lines()
                        .filter_map(|s| s.strip_prefix("FLOW_OTLP "))
                        .map(|s| {
                            let mut request: serde_json::Value = serde_json::from_str(s).unwrap();
                            request["resourceSpans"][0]["scopeSpans"][0]["spans"][0].take()
                        })
                        .filter(|s| s["traceId"] == trace)
                        .collect();
                    let children = |name: &str, parent: &serde_json::Value| {
                        spans
                            .iter()
                            .filter(|s| s["name"] == name && s["parentSpanId"] == *parent)
                            .map(|s| s["spanId"].clone())
                            .collect::<Vec<_>>()
                    };
                    let linked = spans
                        .iter()
                        .filter(|s| s["name"] == "run.import")
                        .flat_map(|import| children("node.dispatch", &import["spanId"]))
                        .any(|dispatch| !children("node.execute", &dispatch).is_empty());
                    if linked {
                        break;
                    }
                    assert!(Instant::now() < deadline, "跨度没有连成一条链：{text}");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                stop(&mut child).await;
                assert!(fs::read_to_string(&log)
                    .unwrap()
                    .lines()
                    .filter(|s| s.contains("FLOW_OTLP "))
                    .all(|s| !s.contains(saved["credential"].as_str().unwrap())));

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

/// 固定地址的 TCP 转发：Master 换端口重启后，Runner 仍连同一个地址。
///
/// 目标为 `None` 时像对端断电：新旧连接都不关闭，但一个字节也不转发。
async fn relay(target: watch::Receiver<Option<SocketAddr>>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let mut target = target.clone();
            tokio::spawn(async move {
                let current = *target.borrow();
                let forward = async {
                    if let Some(address) = current {
                        if let Ok(mut outbound) = TcpStream::connect(address).await {
                            let _ =
                                tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                        }
                    }
                };
                tokio::pin!(forward);
                let power_off = async { target.wait_for(Option::is_none).await.is_ok() };
                tokio::select! {
                    biased;
                    // 停在这里：连接还握着，只是没人再搬运字节。
                    true = power_off => std::future::pending::<()>().await,
                    () = &mut forward => {}
                }
            });
        }
    });
    address
}

/// 注册并启动一个 Runner；`url` 是它连接 Master 的地址。
async fn start_runner(client: &Conn, url: &str, state: &Path) -> Child {
    let invitation = try_call_json(
        client,
        "agents.invite",
        json!({"agent_id": AGENT_ID, "labels": ["pool:e2e"], "slot_limit": 2}),
    )
    .await
    .unwrap();
    runner(&io::agent_bin(), state)
        .args(["--master-url", url, "--agent-id", AGENT_ID, "--slots", "2"])
        .arg("--executor-bin")
        .arg(io::executor_bin())
        .env("FLOW_SHUTDOWN_GRACE_SECS", "60")
        .env(
            "FLOW_AGENT_ENROLLMENT_TOKEN",
            invitation["enrollment_token"].as_str().unwrap(),
        )
        .spawn()
        .unwrap()
}

/// 委托执行时密钥只在 Master 上：没配置就不外呼，节点的失败信息说得清缺哪个。
#[tokio::test]
async fn unconfigured_secret_fails_the_delegated_node_before_the_call() {
    let server = io::journal_server_bin();
    run_case_with_env(
        server.to_str().unwrap(),
        &[("FLOW_EXECUTION_MODE", "ipc")],
        |ctx| {
            Box::pin(async move {
                let client = ctx.client().await;
                let url = format!("ws://{}{CONTROL_PATH}", ctx.http_addr());
                let state = tempfile::tempdir().unwrap();
                let mut child = start_runner(&client, &url, state.path()).await;
                let (external, _release) = StubHttp::gated().await;
                let (workflow_id, _) = publish_workflow(
                    &client,
                    "unconfigured secret",
                    json!({
                        "semantics": 2,
                        "runs_on": {"tags": ["pool:e2e"]},
                        "nodes": [{"id":"s","type":"start"},
                            {"id":"call","type":"http_call","params": {
                                "url": external.url("/call"),
                                "credential": {"scheme": "bearer",
                                    "secret_ref": "REMOTE_UNCONFIGURED"}}},
                            {"id":"e","type":"end"}],
                        "edges": [{"from":"s","to":"call"}, {"from":"call","to":"e"}]
                    }),
                )
                .await;
                call_json(
                    &client,
                    "agents.permission",
                    json!({"agent_id": AGENT_ID, "workflow_id": workflow_id, "allow": true}),
                )
                .await;
                let run_id = start_run(&client, &workflow_id, json!({})).await;
                let result = wait_run_terminal(&client, &run_id, Duration::from_secs(25)).await;
                assert_eq!(result["run"]["status"], "failed", "{result}");
                assert!(
                    result["run"]["error"]
                        .as_str()
                        .is_some_and(|error| error.contains("REMOTE_UNCONFIGURED")),
                    "{result}"
                );
                assert!(external.paths().is_empty());
                stop(&mut child).await;
            })
        },
    )
    .await;
}

/// 一个 Runner 正在跑 first → compute → second，两头是外部调用，中间是纯计算。
/// first 已经发出、还没有结果。
struct CallInFlight {
    run_id: String,
    external: StubHttp,
    /// 发送 `true` 后外部系统才应答。
    release: watch::Sender<bool>,
    runner: Child,
    state: tempfile::TempDir,
}

/// `url` 是 Runner 连接 Master 的地址；`offline_seconds` 大于 0 时先配置离线许可。
async fn call_in_flight(client: &Conn, url: &str, offline_seconds: u32) -> CallInFlight {
    let state = tempfile::tempdir().unwrap();
    let runner = start_runner(client, url, state.path()).await;
    let (external, release) = StubHttp::gated().await;
    let step = |id: &str| {
        json!({"id": id, "type": "http_call",
            "params": {"url": external.url(&format!("/{id}")), "timeout_ms": 60000}})
    };
    let (workflow_id, _) = publish_workflow(
        client,
        "two calls",
        json!({
            "semantics": 2,
            "runs_on": {"tags": ["pool:e2e"]},
            "nodes": [{"id":"s","type":"start"}, step("first"),
                {"id":"compute","type":"script","params":{"code":"return 1;"}},
                step("second"), {"id":"e","type":"end"}],
            "edges": [{"from":"s","to":"first"}, {"from":"first","to":"compute"},
                {"from":"compute","to":"second"}, {"from":"second","to":"e"}]
        }),
    )
    .await;
    call_json(
        client,
        "agents.permission",
        json!({"agent_id": AGENT_ID, "workflow_id": workflow_id, "allow": true}),
    )
    .await;
    if offline_seconds > 0 {
        call_json(
            client,
            "agents.offline",
            json!({"agent_id": AGENT_ID, "workflow_id": workflow_id, "seconds": offline_seconds}),
        )
        .await;
    }
    let run_id = start_run(client, &workflow_id, json!({})).await;
    external.wait_requests(1).await;
    CallInFlight {
        run_id,
        external,
        release,
        runner,
        state,
    }
}

/// Master 被 SIGKILL 后重启：Runner 上正在进行的外部调用照常完成，恰好一次，
/// 停机期间不开始新的调用，恢复后接着跑完。
#[tokio::test]
async fn master_restart_leaves_the_runner_call_in_flight_alone() {
    let server = io::journal_server_bin();
    run_case_with_env(
        server.to_str().unwrap(),
        &[("FLOW_EXECUTION_MODE", "ipc")],
        |ctx| {
            Box::pin(async move {
                let client = ctx.client().await;
                let (target, current) = watch::channel(Some(ctx.http_addr()));
                let url = format!("ws://{}{CONTROL_PATH}", relay(current).await);
                let mut call = call_in_flight(&client, &url, 0).await;

                ctx.restart().await;
                call.release.send_replace(true);
                // Master 还不可达：第一个调用完成，第二个必须等。
                tokio::time::sleep(Duration::from_secs(3)).await;
                assert_eq!(call.external.paths(), ["/first"]);

                target.send_replace(Some(ctx.http_addr()));
                let client = ctx.client().await;
                let result =
                    wait_run_terminal(&client, &call.run_id, Duration::from_secs(25)).await;
                assert_eq!(result["run"]["status"], "succeeded", "{result}");
                assert_eq!(call.external.paths(), ["/first", "/second"]);
                stop(&mut call.runner).await;
            })
        },
    )
    .await;
}

/// Master 所在机器断电：没人拒绝连接，只有超时。有离线许可的 Run 照样跑完不碰外部
/// 系统的步骤；外部调用每次都要 Master 在线授权，等到恢复。
#[tokio::test]
async fn offline_license_covers_a_master_that_stops_answering() {
    let server = io::journal_server_bin();
    run_case_with_env(
        server.to_str().unwrap(),
        &[("FLOW_EXECUTION_MODE", "ipc")],
        |ctx| {
            Box::pin(async move {
                let client = ctx.client().await;
                let (target, current) = watch::channel(Some(ctx.http_addr()));
                let url = format!("ws://{}{CONTROL_PATH}", relay(current).await);
                let mut call = call_in_flight(&client, &url, 120).await;

                target.send_replace(None);
                // 等在线租约（5 秒）过期，之后的步骤只能靠离线许可。
                tokio::time::sleep(Duration::from_secs(6)).await;
                call.release.send_replace(true);
                tokio::time::sleep(Duration::from_secs(8)).await;
                assert_eq!(call.external.paths(), ["/first"]);

                let restored = uuid::Uuid::now_v7().to_string();
                target.send_replace(Some(ctx.http_addr()));
                // Master 要等旧连接空闲超时，才接受同一个 Runner 重连。
                let result =
                    wait_run_terminal(&client, &call.run_id, Duration::from_secs(45)).await;
                assert_eq!(result["run"]["status"], "succeeded", "{result}");
                assert_eq!(call.external.paths(), ["/first", "/second"]);
                // 操作号是按时间排序的 UUID v7。second 在恢复之前就排到了授权这一步，
                // 说明它前面的 compute 是断电期间跑完的。
                let timeline =
                    call_json(&client, "run.timeline", json!({"run_id": call.run_id})).await;
                let requested = timeline_node(&timeline, "second")["operation_id"]
                    .as_str()
                    .unwrap();
                assert!(requested < restored.as_str(), "{timeline}");
                stop(&mut call.runner).await;
            })
        },
    )
    .await;
}

/// 停 Runner 时等在飞的调用落账，不开始下一个；重启后接着跑完。
#[cfg(unix)]
#[tokio::test]
async fn planned_runner_stop_lets_the_call_in_flight_finish() {
    let server = io::journal_server_bin();
    run_case_with_env(
        server.to_str().unwrap(),
        &[("FLOW_EXECUTION_MODE", "ipc")],
        |ctx| {
            Box::pin(async move {
                let client = ctx.client().await;
                let url = format!("ws://{}{CONTROL_PATH}", ctx.http_addr());
                let mut call = call_in_flight(&client, &url, 0).await;

                io::terminate(call.runner.id().unwrap());
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert!(call.runner.try_wait().unwrap().is_none());
                call.release.send_replace(true);
                let status = tokio::time::timeout(Duration::from_secs(15), call.runner.wait())
                    .await
                    .expect("the runner exits once the call has finished")
                    .unwrap();
                assert!(status.success(), "{status}");
                assert_eq!(call.external.paths(), ["/first"]);

                let mut restarted = runner(&io::agent_bin(), call.state.path())
                    .arg("--executor-bin")
                    .arg(io::executor_bin())
                    .spawn()
                    .unwrap();
                let result =
                    wait_run_terminal(&client, &call.run_id, Duration::from_secs(45)).await;
                assert_eq!(result["run"]["status"], "succeeded", "{result}");
                assert_eq!(call.external.paths(), ["/first", "/second"]);
                stop(&mut restarted).await;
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
