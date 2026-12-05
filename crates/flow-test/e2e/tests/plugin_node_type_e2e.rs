//! 动态节点类型 e2e：manifest 声明全新 node type → listing → publish →
//! 运行时派发进 python echo 节点包进程 → 输出落 journal → run 详情带投影。
//!
//! 这是「自定义节点包 UI 层 + 动态节点类型」整条特性的验收用例。

use flow_backend::journal::JournalBackend;
use flow_test_support::client::{call_json, connect};
use serde_json::{json, Value};

const ECHO_MANIFEST: &str = r#"
[custom_node]
id = "echo-plugin"
name = "Echo"
version = "0.1.0"
entry = "{ENTRY}"
protocol = 2
node_types = ["echo"]

[methods]
invoke = "node/invoke"

[[ui.params]]
for = "echo"
[[ui.params.field]]
key = "text"
type = "code"
format = "text"
required = true
[[ui.params.field]]
key = "times"
type = "number"
min = 1
max = 5
default = "1"
[[ui.params.field]]
key = "mode"
type = "enum"
values = ["upper", "lower"]
default = "upper"

[ui]
[ui.palette]
category = "plugin"
icon_key = "echo"

[ui.run_view]
summary_keys = ["echo", "mode"]
"#;

#[tokio::test]
async fn plugin_declared_node_type_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let plugins_home = tempfile::tempdir().unwrap();
    let plugins = plugins_home.path().join("custom-nodes");
    let plugin_dir = plugins.join("echo-plugin").join("bin");
    std::fs::create_dir_all(&plugin_dir).unwrap();

    // 入口脚本：绝对路径引用仓库内的 python 参考实现（解释器自定义节点包无
    // manifest args 字段，用 shell 包装器落地——真实部署是自带解释器的
    // 单文件二进制）。
    let python = std::process::Command::new("python3")
        .arg("-c")
        .arg("import sys; print(sys.executable)")
        .output()
        .expect("probe python3");
    let python = String::from_utf8_lossy(&python.stdout).trim().to_string();
    let script = flow_test_support::io::repo_root()
        .join("crates/custom-nodes/flow-custom-node-sdk/tests/fixtures/python/echo_node.py");
    assert!(
        script.is_file(),
        "echo plugin missing: {}",
        script.display()
    );
    let entry = plugin_dir.join("echo-node");
    std::fs::write(
        &entry,
        format!("#!/bin/sh\nexec '{python}' '{}'\n", script.display()),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&entry, std::fs::Permissions::from_mode(0o755)).unwrap();
    let manifest = ECHO_MANIFEST.replace("{ENTRY}", &entry.display().to_string());
    std::fs::write(
        plugins.join("echo-plugin").join("custom-node.toml"),
        manifest,
    )
    .unwrap();
    // A later manifest claims the same node with an entry that cannot serve it.
    // Listing, validation and worker dispatch must all keep the first owner.
    let shadow = plugins.join("zz-shadow");
    std::fs::create_dir(&shadow).unwrap();
    std::fs::write(shadow.join("entry"), b"not an echo plugin").unwrap();
    std::fs::write(
        shadow.join("custom-node.toml"),
        ECHO_MANIFEST
            .replace("echo-plugin", "zz-shadow")
            .replace("{ENTRY}", "entry"),
    )
    .unwrap();
    std::env::set_var("FLOW_CUSTOM_NODES_DIR", &plugins);

    let backend: std::sync::Arc<JournalBackend> =
        JournalBackend::open(dir.path(), Default::default())
            .await
            .unwrap();
    backend
        .start_execution_ipc(flow_backend::execution::ExecutionMode::Ipc(
            flow_backend::execution::IpcOptions {
                executor:
                    flow_dispatcher::execution_protocol::contract::ExecutorInvocation::explicit(
                        flow_test_support::io::executor_bin(),
                    ),
                x_max: 1,
                tag: None,
            },
        ))
        .await
        .unwrap();

    // ---- listing：echo 类型出现，且携带 manifest 表单转换的 schema ----
    let plugins_dir = plugins.display().to_string();
    flow_test_support::server::run_case_with_env(
        ::flow_test_support::io::server_bin(),
        &[("FLOW_CUSTOM_NODES_DIR", plugins_dir.as_str())],
        |ctx| Box::pin(async move {
            let client = connect(ctx.addr(), ctx.token()).await;
            let types: Value =
                call_json(&client, "nodetypes.list", json!({})).await;
            let echo = types["node_types"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["type"] == "echo")
                .expect("echo 类型必须出现在 listing");
            assert_eq!(echo["x-plugin"], "echo-plugin");
            assert_eq!(echo["params_schema"]["properties"]["mode"]["enum"][0], "upper");
            assert_eq!(echo["params_schema"]["properties"]["times"]["minimum"].as_f64(), Some(1.0));

            // plugins.list：发现条目。
            let plugin_list: Value =
                call_json(&client, "plugins.list", json!({})).await;
            assert!(plugin_list["plugins"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["id"] == "echo-plugin"));
            let shadow = plugin_list["plugins"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["id"] == "zz-shadow")
                .expect("overlapping plugin remains visible in diagnostics");
            assert_eq!(shadow["load_state"], "broken");
            assert_eq!(shadow["load_error"], "node type overlaps plugin echo-plugin");


            // ---- publish：动态类型被接受；参数违反 manifest 闭集被拒 ----
            let wf = call_json(&client, "workflow.create", json!({"name": "echo-e2e"})).await;
            let workflow_id = wf["workflow_id"].as_str().unwrap().to_owned();

            let bad = flow_test_support::client::call_err(&client, "workflow.update", json!({
                "workflow_id": workflow_id,
                "definition": {
                    "semantics": 2,
                    "nodes": [
                        {"id": "s", "type": "start"},
                        {"id": "n", "type": "echo", "params": {"text": "hi", "times": 99}},
                        {"id": "e", "type": "end"}
                    ],
                    "edges": [{"from": "s", "to": "n"}, {"from": "n", "to": "e"}]
                }
            }))
            .await;
            assert!(bad.message().contains("上限"), "times=99 超上限必须被拒：{bad}");

            let _: Value = call_json(&client, "permissions.grant", json!({
                "plugin_id": "echo-plugin", "legacy_confirm": true,
            })).await;
            let good = call_json(&client, "workflow.update", json!({
                "workflow_id": workflow_id,
                "definition": {
                    "semantics": 2,
                    "permissions": {"version": 1, "mode": "execute", "allow": []},
                    "nodes": [
                        {"id": "s", "type": "start"},
                        {"id": "n", "type": "echo", "params": {"text": "flow", "times": 3, "mode": "upper"}},
                        {"id": "e", "type": "end"}
                    ],
                    "edges": [{"from": "s", "to": "n"}, {"from": "n", "to": "e"}]
                }
            }))
            .await;
            assert!(good.get("error").is_none(), "合法 echo 定义必须被接受：{good}");
            call_json(&client, "workflow.publish", json!({"workflow_id": workflow_id, "version": 1})).await;

            // ---- run：运行时经节点包进程执行 ----
            let run = call_json(&client, "run.start", json!({
                "workflow_id": workflow_id, "input": {}
            })).await;
            let run_id = run["run_id"].as_str().unwrap().to_owned();

            let pending = flow_test_support::wait_pending_approval(
                &client, &run_id, "n", flow_test_support::TIMEOUT,
            ).await;
            flow_test_support::approve(
                &client,
                &run_id,
                "n",
                pending["operation_id"].as_str().unwrap(),
                pending["request_hash"].as_str().unwrap(),
                "once",
            ).await;
            let terminal = flow_test_support::wait_run_terminal(
                &client, &run_id, flow_test_support::TIMEOUT,
            ).await;
            assert_eq!(
                terminal["run"]["status"], "succeeded",
                "echo 自定义节点应成功：{terminal}"
            );

            // 输出来自 python 节点包进程（文本重复 3 次 + 大写）。
            // 节点输出走 timeline（run.get.view 的 RunRecord 不含台账）。
            let timeline = call_json(&client, "run.timeline", json!({"run_id": run_id})).await;
            let node_output = timeline["nodes"]
                .as_array()
                .and_then(|nodes| {
                    nodes
                        .iter()
                        .find(|entry| entry["id"] == "n")
                        .map(|entry| entry["output"].clone())
                })
                .expect("timeline 应含 echo 节点输出");
            let inline = node_output;
            assert_eq!(inline["echo"], "FLOW FLOW FLOW");
            assert_eq!(inline["mode"], "upper");
            assert_eq!(inline["via"], "python-echo");

            // run 详情携带冻结的自定义节点包投影（历史渲染自持）。
            let projections = terminal["plugin_projections"].as_array().cloned().unwrap_or_default();
            assert!(
                projections.iter().any(|projection| projection["id"] == "echo-plugin"),
                "run 详情应冻结 echo 自定义节点包投影：{projections:?}"
            );

            // ---- recheck：当前 manifest 下无违规 ----
            let recheck = call_json(&client, "plugins.recheck", json!({})).await;
            assert_eq!(recheck["violations"].as_array().map(Vec::len), Some(0), "{recheck}");

            // Invocation authorization applies to the signal target, even if a different
            // branch or later node in the frozen workflow is a dynamic plugin.
            const BUSINESS_KEY: &str = "dynamic-node-invocation-fixture-key";
            let signal_workflow = call_json(&client, "workflow.create", json!({
                "name": "dynamic with signal",
            })).await;
            let signal_id = signal_workflow["workflow_id"].as_str().unwrap();
            let _: Value = call_json(&client, "workflow.update", json!({
                "workflow_id": signal_id,
                "definition": {
                    "semantics": 2,
                    "permissions": {"version": 1, "mode": "execute", "allow": []},
                    "nodes": [
                        {"id": "s", "type": "start"},
                        {"id": "h", "type": "human_task", "params": {"prompt": "Continue"}},
                        {"id": "p", "type": "echo", "params": {"text": "fixture"}},
                        {"id": "e", "type": "end"}
                    ],
                    "edges": [{"from":"s","to":"h"}, {"from":"h","to":"p"}, {"from":"p","to":"e"}]
                }
            })).await;
            let _: Value = call_json(&client, "workflow.publish", json!({
                "workflow_id": signal_id, "version": 1,
            })).await;
            let _: Value = call_json(&client, "webhook.change", json!({
                "key": "dynamic-signal",
                "patch": {
                    "workflow_id": signal_id, "enabled": true, "invoke_version": 1,
                    "invoke_key_hash": flow_journal::codec::digest(BUSINESS_KEY.as_bytes()),
                }
            })).await;
            let http = reqwest::Client::new();
            let origin = format!("http://{}", ctx.http_addr());
            let invoked = http.post(format!("{origin}/invoke/dynamic-signal"))
                .bearer_auth(BUSINESS_KEY).header("Idempotency-Key", "invoke")
                .json(&json!({})).send().await.unwrap();
            assert_eq!(invoked.status(), 202);
            let invoked: Value = invoked.json().await.unwrap();
            let run_id = invoked["run_id"].as_str().unwrap();
            let token = invoked["run_token"].as_str().unwrap();
            let signal = |node: &str| http.post(format!("{origin}/invocations/{run_id}/signals/{node}"))
                .bearer_auth(token).header("Idempotency-Key", "signal").json(&json!({}));
            assert_eq!(signal("p").send().await.unwrap().status(), 403);
            let delivered = signal("h").send().await.unwrap();
            assert_eq!(delivered.status(), 200);
            let receipt: Value = delivered.json().await.unwrap();
            let retried: Value = signal("h").send().await.unwrap()
                .error_for_status().unwrap().json().await.unwrap();
            assert_eq!(retried, receipt);

            // Remove both manifests so no installed plugin owns echo.
            std::fs::remove_dir_all(plugins.join("zz-shadow")).unwrap();
            std::fs::remove_dir_all(plugins.join("echo-plugin")).unwrap();
            let recheck = call_json(&client, "plugins.recheck", json!({})).await;
            assert!(
                recheck["violations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|violation| violation["node_type"] == "echo"),
                "自定义节点包下架后 recheck 必须点名 echo 引用：{recheck}"
            );
        }),
    )
    .await;

    backend.close().await.unwrap();
    std::env::remove_var("FLOW_CUSTOM_NODES_DIR");
    drop(plugins_home);
}
