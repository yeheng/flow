//! flow-playwright-node 端到端自测：真实 spawn 本二进制 + 真实 node
//! 子进程，覆盖握手 → invoke → 信封 → 各错误码。
//!
//! 这是插件进程的**协议级**验收：宿主侧（runtime plugin_node）由
//! backend-e2e 覆盖，两侧各自钉住自己的一半契约。
//!
//! 分层与跳过策略（照 python_e2e 惯例：缺环境自动跳过，不算失败）：
//! - 协议层（握手/畸形参数/未知方法）：无需 node；
//! - 执行层（成功/脚本失败）：需要 node；wrapper 用**契约一致的迷你
//!   假实现**（无浏览器，信封语义相同）；
//! - 冒烟层（真浏览器）：需要 node + runtime 里装好 playwright + 浏览器
//!   二进制；用仓库 `custom-nodes/playwright/runtime` 真.wrapper。

use std::path::{Path, PathBuf};
use std::time::Duration;

use flow_custom_node_sdk::ipc::SpawnConfig;
use flow_custom_node_sdk::protocol::envelope::{read_frame, write_frame, Frame, FrameKind};
use flow_custom_node_sdk::protocol::handshake::{
    initialize_request, Capability, InitializeParams, PROTOCOL_VERSION,
};
use flow_custom_node_sdk::protocol::jsonrpc::{ErrorCode, Id, Message, Request};
use serde_json::json;

fn plugin_bin() -> PathBuf {
    // 同包 bin。Cargo 注入最终产物路径。1.100 起测试二进制在
    // build/<pkg>/<hash>/out/，不能再从测试路径上溯两级找兄弟文件。
    PathBuf::from(env!("CARGO_BIN_EXE_flow-playwright-node"))
}

fn fixture() -> tempfile::TempDir {
    let binary = plugin_bin();
    // On Linux a parallel fork can briefly inherit the writable copy's fd,
    // causing exec to fail with ETXTBSY. Link the completed Cargo binary on
    // the same filesystem, preserving each fixture's own current_exe() path.
    #[cfg(target_os = "linux")]
    let dir = tempfile::tempdir_in(binary.parent().unwrap()).unwrap();
    #[cfg(not(target_os = "linux"))]
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("bin")).unwrap();
    std::fs::create_dir(root.join("runtime")).unwrap();
    let entry = root.join("bin").join(binary.file_name().unwrap());
    #[cfg(target_os = "linux")]
    std::fs::hard_link(binary, entry).unwrap();
    #[cfg(not(target_os = "linux"))]
    std::fs::copy(binary, entry).unwrap();
    std::fs::write(
        root.join("custom-node.toml"),
        include_str!("../custom-node.toml"),
    )
    .unwrap();
    dir
}

/// 仓库源头的真 runtime（wrapper.js + package.json + node_modules）。
fn repo_runtime() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../runtime")
}

fn node_available() -> bool {
    std::process::Command::new("node")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// 契约一致的迷你 wrapper（无浏览器）：跑 script 函数体，成功/失败
/// 信封语义与真 wrapper 相同。node 缺席时返回 false（测试跳过）。
fn install_fake_wrapper(root: &Path) -> bool {
    if !node_available() {
        return false;
    }
    let dir = root.join("runtime");
    let fake = r#"'use strict';
const chunks = [];
process.stdin.on('data', (d) => chunks.push(d));
process.stdin.on('end', async () => {
  const req = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  const envelope = {
    status: 'success', browser: req.browser, headless: req.headless,
    duration_ms: 1, logs: [], result: null, error: undefined,
  };
  try {
    const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
    envelope.result = await new AsyncFunction(req.script)();
    if (envelope.result === undefined) envelope.result = null;
  } catch (error) {
    envelope.status = 'failed';
    envelope.error = String(error);
  }
  process.stdout.write('__FLOW_PW__' + JSON.stringify(envelope) + '\n');
  process.exit(0);
});
"#;
    std::fs::write(dir.join("wrapper.js"), fake).expect("写假 wrapper");
    true
}

/// 真 runtime 冒烟前置：node + 仓库 runtime 的 playwright 装好。
/// 浏览器二进制缺失不在这里判（启动失败时按环境跳过）。
fn real_runtime_ready() -> bool {
    node_available() && repo_runtime().join("node_modules/playwright").is_dir()
}

async fn open_plugin(root: &Path) -> flow_custom_node_sdk::ipc::Session {
    let mut config = SpawnConfig::new(root.join("bin").join(plugin_bin().file_name().unwrap()));
    config.new_session = false;
    // 非 unix 回连承载必须提供会话令牌（生产 spawn 同款），否则 spawn 失败。
    config.challenge =
        Some(flow_custom_node_sdk::ipc::Challenge::generate().expect("session token"));
    // 与生产同源：宿主 spawn 插件时环境是白名单注入（plugin_env：
    // PATH/HOME/TMPDIR…），插件再原样传给 node 子进程。测试注入同款
    // 最小集，否则插件里找不到 node。
    for name in [
        "PATH",
        "HOME",
        "TMPDIR",
        "SYSTEMROOT",
        "USERPROFILE",
        "LOCALAPPDATA",
        "TEMP",
        "TMP",
        "XDG_CACHE_HOME",
        "PLAYWRIGHT_BROWSERS_PATH",
    ] {
        if let Some(value) = std::env::var_os(name) {
            config.env.push((name.into(), value));
        }
    }
    let mut session = flow_custom_node_sdk::ipc::Session::spawn(config)
        .await
        .expect("spawn plugin");
    let params = InitializeParams {
        protocol_version: PROTOCOL_VERSION,
        capabilities: vec![Capability::BinaryBlocks, Capability::MasterPermitV1],
        client_info: json!({"name": "self-test"}),
    };
    let initialize = Message::Request(initialize_request(Id::Number(1), &params));
    write(initialize, &mut session).await;
    let response = expect_rpc(&mut session).await;
    match response {
        Message::Response(response) => {
            assert!(response.error.is_none(), "握手被拒：{:?}", response.error);
            let result = response.result.expect("握手 result");
            assert_eq!(result["server_info"]["name"], "flow-playwright-node");
            // 受管插件必须协商 master_permit_v1（wire.md §3.3）。
            let capabilities = result["capabilities"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            assert!(
                capabilities.iter().any(|c| c == "master_permit_v1"),
                "capabilities 缺 master_permit_v1：{capabilities:?}"
            );
        }
        other => panic!("握手必须得到响应：{other:?}"),
    }
    session
}

async fn write(message: Message, session: &mut flow_custom_node_sdk::ipc::Session) {
    let frame = Frame {
        kind: FrameKind::Rpc,
        payload: message.to_vec().expect("encode"),
    };
    write_frame(session.channel_mut(), &frame)
        .await
        .expect("write");
}

async fn expect_rpc(session: &mut flow_custom_node_sdk::ipc::Session) -> Message {
    let frame = tokio::time::timeout(Duration::from_secs(10), read_frame(session.channel_mut()))
        .await
        .expect("frame within timeout")
        .expect("read");
    assert_eq!(frame.kind, FrameKind::Rpc, "只期望 rpc 帧");
    frame.as_rpc().expect("rpc frame")
}

/// 一次 invoke：`{params: <节点参数>}` → 响应。
async fn invoke(
    session: &mut flow_custom_node_sdk::ipc::Session,
    node_params: serde_json::Value,
) -> Message {
    let request = Message::Request(Request {
        jsonrpc: "2.0",
        id: Id::Number(2),
        method: "playwright/invoke".into(),
        params: Some(json!({"params": node_params})),
    });
    write(request, session).await;
    expect_rpc(session).await
}

fn error_code_and_message(message: &Message) -> (i64, String) {
    match message {
        Message::Response(response) => {
            let error = response.error.as_ref().expect("expected error response");
            let code = match error.code {
                ErrorCode::Application(code) => code,
                other => other.code(),
            };
            (code, error.message.clone())
        }
        other => panic!("expected response: {other:?}"),
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn parallel_fixtures_share_only_the_finished_executable() {
    use std::os::unix::fs::MetadataExt;

    let first = fixture();
    let second = fixture();
    assert_ne!(first.path(), second.path());
    let binary = plugin_bin();
    let original = binary.metadata().unwrap();
    for dir in [&first, &second] {
        let entry = dir.path().join("bin").join(binary.file_name().unwrap());
        let linked = entry.metadata().unwrap();
        assert_eq!(linked.dev(), original.dev());
        assert_eq!(linked.ino(), original.ino());
    }
    let (a, b) = tokio::join!(open_plugin(first.path()), open_plugin(second.path()));
    a.shutdown().await.unwrap();
    b.shutdown().await.unwrap();
}

#[tokio::test]
async fn unknown_method_is_rejected_not_swallowed() {
    let dir = fixture();
    let mut session = open_plugin(dir.path()).await;
    let request = Message::Request(Request {
        jsonrpc: "2.0",
        id: Id::Number(9),
        method: "no/such-method".into(),
        params: None,
    });
    write(request, &mut session).await;
    let response = expect_rpc(&mut session).await;
    let (code, _) = error_code_and_message(&response);
    assert_eq!(code, -32601);
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_params_map_to_32022() {
    // 协议层：无需 node / runtime fixture（校验在最前面）。
    let dir = fixture();
    let mut session = open_plugin(dir.path()).await;
    let response = invoke(&mut session, json!({"browser": "ie"})).await;
    let (code, message) = error_code_and_message(&response);
    assert_eq!(code, -32022, "message: {message}");
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn happy_path_returns_output_envelope() {
    let dir = fixture();
    if !install_fake_wrapper(dir.path()) {
        eprintln!("跳过：本机无 node");
        return;
    }
    let mut session = open_plugin(dir.path()).await;
    let response = invoke(
        &mut session,
        json!({"script": "return 41 + 1;", "browser": "firefox", "headless": false}),
    )
    .await;
    match response {
        Message::Response(response) => {
            let output = response.result.expect("成功响应")["output"].clone();
            assert_eq!(output["status"], "success");
            assert_eq!(output["browser"], "firefox");
            assert_eq!(output["headless"], false);
            assert_eq!(output["result"], 42);
            assert!(
                output["duration_ms"].as_u64().is_some(),
                "duration_ms 必须有"
            );
        }
        other => panic!("期望成功响应：{other:?}"),
    }
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn script_failure_maps_to_32020_with_detail() {
    let dir = fixture();
    if !install_fake_wrapper(dir.path()) {
        eprintln!("跳过：本机无 node");
        return;
    }
    let mut session = open_plugin(dir.path()).await;
    let response = invoke(
        &mut session,
        json!({"script": "throw new Error('boom-42');"}),
    )
    .await;
    let (code, message) = error_code_and_message(&response);
    assert_eq!(code, -32020);
    assert!(message.contains("boom-42"), "错误详情必须透传：{message}");
    session.shutdown().await.unwrap();
}

/// 缺 runtime → 环境错误（确定类），message 带修复指引。
#[tokio::test]
async fn missing_runtime_maps_to_32024() {
    let dir = fixture();
    let mut session = open_plugin(dir.path()).await;
    let response = invoke(&mut session, json!({"script": "return 1;"})).await;
    let (code, message) = error_code_and_message(&response);
    assert_eq!(code, -32024, "message: {message}");
    assert!(
        message.contains("runtime"),
        "message 必须带 runtime 修复指引：{message}"
    );
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn browser_launch_failure_is_actionable_before_any_user_script_runs() {
    if !node_available() {
        return;
    }
    let dir = fixture();
    let runtime = dir.path().join("runtime");
    std::fs::copy(
        repo_runtime().join("wrapper.js"),
        runtime.join("wrapper.js"),
    )
    .unwrap();
    let fake = runtime.join("node_modules/playwright");
    std::fs::create_dir_all(&fake).unwrap();
    std::fs::write(
        fake.join("index.js"),
        "exports.webkit = { launch() { throw Error('missing browser'); } };",
    )
    .unwrap();
    let mut session = open_plugin(dir.path()).await;
    let response = invoke(
        &mut session,
        json!({"script":"return 1;", "browser":"webkit"}),
    )
    .await;
    let (code, message) = error_code_and_message(&response);
    assert_eq!(code, -32024);
    assert!(
        message.contains("missing browser") && message.contains("node setup.cjs webkit"),
        "{message}"
    );
    session.shutdown().await.unwrap();
}

/// 真浏览器冒烟：chromium 打开 data: 页面，脚本 return title。浏览器
/// 二进制缺失（`Executable doesn't exist`）按环境跳过，其余失败照常红。
#[tokio::test]
async fn real_browser_smoke() {
    let dir = fixture();
    if !real_runtime_ready() {
        eprintln!("跳过：playwright 未安装（npm install）或本机无 node");
        return;
    }
    // 直接加载仓库的 wrapper，让 Node 从其自身目录解析依赖，Windows 无需创建符号链接。
    std::fs::write(
        dir.path().join("runtime/wrapper.js"),
        format!("require({})", json!(repo_runtime().join("wrapper.js"))),
    )
    .unwrap();
    let mut session = open_plugin(dir.path()).await;
    let script = r#"
        await page.goto('data:text/html,<title>flow-pw-smoke</title><h1>ok</h1>');
        return { title: await page.title(), heading: await page.locator('h1').textContent() };
    "#;
    let response = invoke(
        &mut session,
        json!({"script": script, "browser": "chromium", "headless": true, "timeout_ms": 60000}),
    )
    .await;
    match response {
        Message::Response(response) => match response.error {
            None => {
                let output = response.result.expect("成功响应")["output"].clone();
                assert_eq!(output["status"], "success");
                assert_eq!(output["result"]["title"], "flow-pw-smoke");
                assert_eq!(output["result"]["heading"], "ok");
                assert_eq!(output["browser"], "chromium");
                assert!(output["duration_ms"].as_u64().is_some());
            }
            Some(error) => {
                if error.message.contains("Executable doesn't exist") {
                    eprintln!("跳过：浏览器二进制未安装（playwright install）");
                } else {
                    panic!("冒烟失败：{}", error.message);
                }
            }
        },
        other => panic!("期望响应：{other:?}"),
    }
    session.shutdown().await.unwrap();
}
