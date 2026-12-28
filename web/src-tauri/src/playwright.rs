//! Prepare only the reviewed, bundled browser runtime. Workflows never trigger downloads.
use crate::service::{Host, Result, Service};
use flow_config::custom_node_fs::DesktopPlaywright;
use serde_json::json;
use std::{path::Path, process::Stdio, sync::Arc, time::Duration};
use tauri::{ipc::Channel, State};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

static PREPARING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn command(program: &Path, root: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.current_dir(root)
        .env_clear()
        .kill_on_drop(true)
        .stdin(Stdio::null());
    for name in flow_backend::execution::EXECUTOR_ENV_WHITELIST {
        if let Some(value) = std::env::var_os(name) {
            cmd.env(name, value);
        }
    }
    #[cfg(windows)]
    cmd.creation_flags(0x08000000);
    cmd
}

async fn check(files: &DesktopPlaywright, browser: &str) -> Result<()> {
    let output = command(&files.entry, &files.root)
        .args(["--check", browser])
        .output()
        .await
        .map_err(|e| e.to_string())?;
    if output.status.success() {
        return Ok(());
    }
    Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
}

async fn prepare(
    files: &DesktopPlaywright,
    browser: &str,
    progress: &Channel<String>,
) -> Result<()> {
    let _ = progress.send(format!("正在检查 {browser}…"));
    match check(files, browser).await {
        Ok(()) => return Ok(()),
        Err(e) if !e.contains("Executable doesn't exist") => return Err(e),
        Err(_) => {}
    }
    let _ = progress.send(format!("正在下载 {browser}…"));
    let mut install = command(&files.node, &files.root);
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "PLAYWRIGHT_DOWNLOAD_HOST",
        "NODE_EXTRA_CA_CERTS",
    ] {
        if let Some(value) = std::env::var_os(name) {
            install.env(name, value);
        }
    }
    let mut child = install
        .args(["runtime/node_modules/playwright/cli.js", "install", browser])
        .env("PLAYWRIGHT_SKIP_BROWSER_GC", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    while let Some(line) = lines.next_line().await.map_err(|e| e.to_string())? {
        if let Some((before, _)) = line.split_once('%') {
            if let Some(percent) = before
                .split_whitespace()
                .last()
                .and_then(|s| s.parse::<u8>().ok())
                .filter(|n| *n <= 100)
            {
                let _ = progress.send(format!("正在下载 {browser} · 当前文件 {percent}%"));
            }
        }
    }
    if !child.wait().await.map_err(|e| e.to_string())?.success() {
        return Err("浏览器下载失败，请检查网络、代理、磁盘空间和缓存目录权限后重试".into());
    }
    let _ = progress.send("正在启动浏览器验证离线页面…".into());
    check(files, browser).await
}

#[tauri::command]
pub async fn flow_prepare_playwright(
    host: State<'_, Arc<Host>>,
    browser: String,
    hash: String,
    progress: Channel<String>,
) -> Result<()> {
    let services = host.services.clone();
    host.runtime
        .spawn(async move { prepare_reviewed(&services, &browser, &hash, &progress).await })
        .await
        .map_err(|e| e.to_string())?
}

pub(crate) async fn prepare_reviewed(
    services: &crate::service::Services,
    browser: &str,
    hash: &str,
    progress: &Channel<String>,
) -> Result<()> {
    if !matches!(browser, "chromium" | "firefox" | "webkit") {
        return Err("不支持的浏览器".into());
    }
    let _guard = PREPARING
        .try_lock()
        .map_err(|_| "正在准备浏览器，请稍后重试")?;
    let (reply, _) = services
        .request(Service::Flow, "custom_nodes.list".into(), json!({}))
        .await?;
    if !reply["result"]["plugins"].as_array().is_some_and(|items| {
        items.iter().any(|p| {
            p["id"] == "playwright"
                && p["origin"] == "bundled"
                && p["content_hash"] == hash
                && p["grant_state"] == "granted"
                && p["paused"] == false
                && p["entry_executable"] == true
        })
    }) {
        return Err("请先审核并启用当前版本的内置 Playwright 节点".into());
    }
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let files = exe
        .parent()
        .and_then(DesktopPlaywright::locate)
        .ok_or("内置 Playwright 文件缺失，请重新安装 Flow")?;
    tokio::time::timeout(Duration::from_secs(900), prepare(&files, browser, progress))
        .await
        .map_err(|_| "浏览器准备超时，请检查网络后重试")?
}
