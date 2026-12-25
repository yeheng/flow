//! 被测 `flow-journal-server` 进程管理 + 用例上下文。
//!
//! - journal 是唯一后端：每用例独占临时目录即 journal 根（全新数据集，
//!   历史不迁移）；v2 部署 token 每用例随机生成；
//! - `Ctx::restart` 换新端口重新拉起同一份 journal 目录——崩溃恢复用例的
//!   「重启」。

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use futures::FutureExt;

use crate::client;
use crate::io::{spawn_reporting_ports, TempDir};

/// 一个用例的上下文：v2 服务进程 + journal 目录 + 部署 token。
pub struct Ctx {
    bin: PathBuf,
    server: ServerProc,
    journal_dir: PathBuf,
    token: String,
    /// 启动时透传给被测进程的额外环境变量（重启时保持一致）。
    extra_env: Vec<(String, String)>,
}

impl Ctx {
    /// 拉起被测服务进程，返回测试上下文。
    pub async fn start(bin: impl AsRef<Path>) -> Ctx {
        Self::start_with(bin, &[]).await
    }

    /// extra_env 透传给被测进程（如 FLOW_EXECUTION_MODE / FLOW_X_MAX）。
    pub async fn start_with(bin: impl AsRef<Path>, extra_env: &[(&str, &str)]) -> Ctx {
        // v2 部署 token 随机（≥32 字节）
        let dir = std::env::temp_dir().join(format!("flow-e2e-j-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).expect("创建 journal 临时目录失败");
        let token = uuid::Uuid::now_v7().simple().to_string();
        let bin_path = bin.as_ref().to_path_buf();
        let server = ServerProc::spawn(&bin_path, &dir, &token, extra_env);
        Ctx {
            bin: bin_path,
            server,
            journal_dir: dir,
            token,
            extra_env: extra_env
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    /// 被测服务的 RPC 监听地址。
    pub fn addr(&self) -> SocketAddr {
        self.server.addr
    }

    /// 被测服务的 HTTP 监听地址。
    pub fn http_addr(&self) -> SocketAddr {
        self.server.http_addr
    }

    /// journal 根目录（崩溃恢复用例检查落盘事实用）。
    pub fn journal_dir(&self) -> &std::path::Path {
        &self.journal_dir
    }

    /// v2 部署 token（webhook HTTP 的 Bearer 凭据）。
    pub fn token(&self) -> &str {
        &self.token
    }

    /// 建立一个连到被测服务的 v2 客户端。
    pub async fn client(&self) -> client::Conn {
        client::connect(self.addr(), &self.token).await
    }

    /// SIGKILL 当前服务进程并用同一份 journal 目录重新拉起（崩溃恢复的
    /// 「重启」）。
    pub async fn restart(&mut self) {
        self.server
            .restart(&self.bin, &self.journal_dir, &self.token, &self.extra_env)
            .await;
    }

    /// 停掉服务，复制一份数据目录：同一时间点的卷快照。
    pub fn snapshot(&mut self) -> TempDir {
        self.server.kill();
        let copy = TempDir::new("snapshot");
        copy_dir(&self.journal_dir, copy.path());
        copy
    }

    /// 数据目录换成快照的内容，按新的环境变量重新拉起（从快照恢复）。
    pub async fn restore(&mut self, snapshot: &TempDir, extra_env: &[(&str, &str)]) {
        self.server.kill();
        std::fs::remove_dir_all(&self.journal_dir).expect("清空数据目录失败");
        std::fs::create_dir(&self.journal_dir).expect("重建数据目录失败");
        copy_dir(snapshot.path(), &self.journal_dir);
        self.restart_with(extra_env).await;
    }

    /// 换一组环境变量再重启。
    pub async fn restart_with(&mut self, extra_env: &[(&str, &str)]) {
        let owned = |(k, v): &(&str, &str)| (k.to_string(), v.to_string());
        self.extra_env = extra_env.iter().map(owned).collect();
        self.restart().await;
    }

    /// 换一把管理令牌再重启（令牌轮换）。
    pub async fn rotate_token(&mut self) {
        self.token = uuid::Uuid::now_v7().simple().to_string();
        self.restart().await;
    }

    /// 发停机信号（SIGTERM），不等它退出。
    #[cfg(unix)]
    pub fn terminate(&self) {
        crate::io::terminate(self.server.child.id());
    }

    /// 被测进程是否已退出及其退出状态。
    pub fn exit_status(&mut self) -> Option<std::process::ExitStatus> {
        self.server.exit_status()
    }

    /// 结束用例：杀进程 + 删临时目录。正常与 panic 路径都会调用。
    pub async fn finish(self) {
        let Ctx {
            mut server,
            journal_dir,
            ..
        } = self;
        server.kill();
        drop(server);
        let _ = std::fs::remove_dir_all(&journal_dir);
    }
}

fn copy_dir(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).expect("读取目录失败") {
        let entry = entry.expect("读取目录项失败");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("读取文件类型失败").is_dir() {
            std::fs::create_dir(&target).expect("创建目录失败");
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("复制文件失败");
        }
    }
}

/// 同 [`run_case`]，但可向被测进程注入额外环境变量。
pub async fn run_case_with_env<F>(bin: impl AsRef<Path>, extra_env: &[(&str, &str)], body: F)
where
    F: FnOnce(&mut Ctx) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + '_>>,
{
    let mut ctx = Ctx::start_with(bin, extra_env).await;
    let outcome = std::panic::AssertUnwindSafe(body(&mut ctx))
        .catch_unwind()
        .await;
    let cleanup = std::panic::AssertUnwindSafe(ctx.finish())
        .catch_unwind()
        .await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
    if let Err(payload) = cleanup {
        std::panic::resume_unwind(payload);
    }
}

/// 跑一个用例体并保证清理（panic 也先清理再恢复 unwind，绝不漏进程/目录）。
///
/// 用例体签名：`|ctx: &Ctx| Box::pin(async move { ... })`——box 之后的 future
/// 生命周期与 `&Ctx` 借用绑定。
pub async fn run_case<F>(bin: impl AsRef<Path>, body: F)
where
    F: FnOnce(&mut Ctx) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + '_>>,
{
    let mut ctx = Ctx::start(bin).await;
    let outcome = std::panic::AssertUnwindSafe(body(&mut ctx))
        .catch_unwind()
        .await;
    let cleanup = std::panic::AssertUnwindSafe(ctx.finish())
        .catch_unwind()
        .await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
    if let Err(payload) = cleanup {
        std::panic::resume_unwind(payload);
    }
}

/// 一个被测 flow-journal-server 进程。Drop 保证 SIGKILL + wait（不漏僵尸）。
pub struct ServerProc {
    child: Child,
    addr: SocketAddr,
    http_addr: SocketAddr,
}

impl ServerProc {
    /// 由已启动的子进程与报出的端口组装（自定义环境形态的 spawn 用，
    /// 如 wire 契约测试与远程执行用例自带 FLOW_* 环境变量起进程）。
    pub fn from_parts(child: Child, addr: SocketAddr, http_addr: SocketAddr) -> Self {
        ServerProc {
            child,
            addr,
            http_addr,
        }
    }

    /// 被测服务的 RPC 监听地址（进程视角）。
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// 被测服务的 HTTP 监听地址（进程视角）。
    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    /// 被测进程是否已退出及其退出状态。
    pub fn exit_status(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().expect("check server process")
    }

    /// wire 客户端（固定 TOKEN 的 v2 协议助手，见 [`crate::wire`]）。
    pub async fn client(&self) -> jsonrpsee::ws_client::WsClient {
        crate::wire::connect(self.addr).await
    }

    /// 拉起被测服务进程并等待它就绪。
    fn spawn(
        bin: &std::path::Path,
        journal_dir: &std::path::Path,
        token: &str,
        extra_env: &[(&str, &str)],
    ) -> Self {
        let mut cmd = Command::new(bin);
        cmd.env("FLOW_JOURNAL_DATA_DIR", journal_dir)
            .env("FLOW_JOURNAL_TOKEN", token)
            // 持久化密钥存储（storage.data_dir）也落在临时目录，别污染 CWD
            .env("FLOW_DATA_DIR", journal_dir)
            // flow 主目录（harness 沙箱、缺省 journal/data/config 落点）
            // 也钉在临时区——executor 经 env 白名单继承，别碰真实 ~/.flow
            .env("FLOW_HOME", journal_dir.join("home"))
            .env(
                "RUST_LOG",
                format!(
                    "{},flow_rpc=info",
                    std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into())
                ),
            )
            .stdin(Stdio::null());
        let log_path = std::env::var_os("FLOW_E2E_SERVER_LOG").map(PathBuf::from);
        if let Some(path) = &log_path {
            cmd.stderr(Stdio::from(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .expect("open server log"),
            ));
        } else {
            cmd.stderr(Stdio::inherit());
        }
        // T6：默认执行模式已切 ipc。被测 server 的二进制位于 deps/ 目录，
        // locate() 找不到同目录兄弟 flow-executor——注入工作区构建产物路径
        // （workspace_bin 逻辑：优先同 profile 目录，回退 target/debug）。
        // 显式 extra_env 的 FLOW_EXECUTOR_BIN 优先，不覆盖。
        if !extra_env.iter().any(|(key, _)| *key == "FLOW_EXECUTOR_BIN")
            && std::env::var_os("FLOW_EXECUTOR_BIN").is_none()
        {
            cmd.env("FLOW_EXECUTOR_BIN", crate::io::executor_bin());
        }
        for (key, value) in extra_env {
            cmd.env(key, value);
        }
        let (child, ports) = spawn_reporting_ports(
            &mut cmd,
            "FLOW_JOURNAL_ADDR",
            "FLOW_JOURNAL_HTTP_ADDR",
            log_path,
        )
        .unwrap_or_else(|e| panic!("启动 flow-journal-server 失败：{e}"));
        Self {
            child,
            addr: ports.rpc,
            http_addr: ports.http,
        }
    }

    /// 杀掉并重新拉起被测进程（保持同一个数据目录）。
    async fn restart(
        &mut self,
        bin: &std::path::Path,
        journal_dir: &std::path::Path,
        token: &str,
        extra_env: &[(String, String)],
    ) {
        self.kill();
        let env: Vec<(&str, &str)> = extra_env
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        *self = Self::spawn(bin, journal_dir, token, &env);
    }

    /// 杀掉被测进程（SIGKILL，真崩溃语义）。
    pub fn kill(&mut self) {
        // SIGKILL：崩溃恢复必须是「没机会做任何清理」的死法
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ServerProc {
    /// 兜底清理：进程还活着就杀掉。
    fn drop(&mut self) {
        self.kill();
    }
}
