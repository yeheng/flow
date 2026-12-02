use flow_dispatcher::workflow_agent::CONTROL_PATH;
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

async fn run_and_verify(client: &Conn, workflow_id: &str) {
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

                let mut child = runner(&program, state.path())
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
                run_and_verify(&client, &workflow_id).await;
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
