//! 发布布局回归：发行目录里与 `flow-executor` 同目录的内置自定义节点包
//! （harness、llm；清单编译期嵌入）在没有任何人工授予、也没有
//! `<FLOW_HOME>/custom-nodes` 部署目录的机器上，启动即自动授予。
//!
//! 这条契约同时依赖三件事：节点二进制与主进程同目录、清单用内置副本、
//! 启动自动授予。任何一处错位，用户端只表现为「没有这个节点」，所以这里
//! 直接拿 `status` 投影里的 plugin_grants 断言。

use flow_test_support::io::LocalDeployment;
use serde_json::json;
use std::time::Duration;

async fn local_output(cmd: &mut tokio::process::Command) -> std::process::Output {
    tokio::time::timeout(Duration::from_secs(30), cmd.output())
        .await
        .expect("local deployment command must finish")
        .expect("spawn local deployment command")
}

#[tokio::test]
async fn bundled_siblings_are_auto_granted_without_deployment() {
    let root = tempfile::tempdir().unwrap();
    let deployment = LocalDeployment::copy_to(&root.path().join("local bundle")).unwrap();
    deployment.copy_bundled_custom_nodes();
    let data = root.path().join("data");
    let definition = root.path().join("definition.json");
    std::fs::write(
        &definition,
        serde_json::to_vec(&json!({
            "nodes": [
                {"id": "s", "type": "start"},
                {"id": "n", "type": "script", "params": {"code": "return {ok: true};"}},
                {"id": "e", "type": "end"}
            ],
            "edges": [{"from": "s", "to": "n"}, {"from": "n", "to": "e"}]
        }))
        .unwrap(),
    )
    .unwrap();

    // 一次普通运行就会走启动路径上的内置授予。
    let output = local_output(
        deployment
            .journal(&data)
            .arg("run")
            .arg("--definition")
            .arg(&definition),
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let status = local_output(deployment.journal(&data).arg("status")).await;
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let state: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    let grants = state["plugin_grants"]
        .as_object()
        .expect("status projection carries plugin_grants");
    for plugin in ["harness-agent", "llm"] {
        assert!(
            grants
                .keys()
                .any(|key| key.starts_with(&format!("{plugin}:"))),
            "{plugin} 未自动授予：{grants:?}"
        );
    }
}
