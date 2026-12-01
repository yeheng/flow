//! flow-agent：受信任的远程执行中继（bin: flow-agent）。
//!
//! 单条 mTLS 上联（v4 单流，帧内通道标签，CN 映射 agent_id）+ 本机执行器池。
//! 参数解析：CLI flag > env（clap env 属性已合并）> 配置文件 [agent] > 报错。
//! executor 缺省定位：同目录兄弟 `flow-executor`（ExecutorInvocation::locate），
//! FLOW_EXECUTOR_BIN / [agent].executor_bin / [execution].executor_bin 可覆盖。
//!
//! 运行：cargo run -p flow-agent -- --control-addr ...

use std::path::PathBuf;

use clap::Parser;
use flow_config::Config;
use flow_dispatcher::execution_protocol::contract::ExecutorInvocation;

/// flow-agent：受信任的远程执行中继（单条 mTLS 上联 + 本机执行器池）。
#[derive(Parser)]
#[command(
    name = "flow-agent",
    version,
    about = "flow 受信任远程执行中继",
    long_about = "flow 受信任远程执行中继。\n\n\
                  单条 mTLS 上联主进程（v4 单流，证书 CN 须与 agent_id 一致），\
                  本机维护执行器子进程池。参数缺省回落配置文件 [agent] 分区\
                  （flag > env > 配置文件 > 报错）。",
    arg_required_else_help = true
)]
struct Agent {
    /// 统一配置文件路径（缺省：FLOW_CONFIG → ./flow.toml → 平台配置目录）。
    #[arg(long, global = true, env = "FLOW_CONFIG")]
    config: Option<PathBuf>,
    /// 主进程 control TLS 地址（v4 起这是唯一的上联地址）。
    #[arg(long, env = "FLOW_AGENT_CONTROL_ADDR")]
    control_addr: Option<String>,
    /// 已废弃：v4 起上联收敛为单条 TLS 连接，本参数被忽略（兼容保留，
    /// 存量启动脚本不因此报错）。
    #[arg(long, env = "FLOW_AGENT_DATA_ADDR")]
    data_addr: Option<String>,
    /// agent 身份（须与客户端证书 CN 一致）。
    #[arg(long, env = "FLOW_AGENT_ID")]
    agent_id: Option<String>,
    #[arg(long, env = "FLOW_AGENT_CA")]
    ca_cert: Option<String>,
    #[arg(long, env = "FLOW_AGENT_CERT")]
    cert: Option<String>,
    #[arg(long, env = "FLOW_AGENT_KEY")]
    key: Option<String>,
    /// mTLS 服务端证书校验名/SNI（缺省 flow-server，对应服务端证书 SAN）。
    #[arg(long, env = "FLOW_AGENT_SNI")]
    sni: Option<String>,
    /// 本机执行器二进制。缺省定位同目录兄弟 flow-executor；
    /// FLOW_EXECUTOR_BIN 环境变量同样生效。
    #[arg(long)]
    executor_bin: Option<String>,
    /// 本机执行槽位。
    #[arg(long, env = "FLOW_AGENT_SLOTS")]
    slots: Option<u32>,
    /// WSS 上联地址（T13，代理终止 TLS 场景）；设置后优先于 mTLS 直连。
    #[arg(long, env = "FLOW_AGENT_WSS_URL")]
    wss_url: Option<String>,
    /// WSS 共享令牌（与 agent_id 一起做显式认证映射）。
    #[arg(long, env = "FLOW_AGENT_TOKEN")]
    token: Option<String>,
    /// HTTPS URL of the master for complete workflow execution.
    #[arg(long, env = "FLOW_AGENT_MASTER_URL")]
    master_url: Option<String>,
    /// One-time enrollment token issued by the master.
    #[arg(long, env = "FLOW_AGENT_ENROLLMENT_TOKEN", hide_env_values = true)]
    enrollment_token: Option<String>,
    /// Local identity and execution state for complete workflow execution.
    #[arg(long, env = "FLOW_AGENT_STATE_DIR")]
    state_dir: Option<PathBuf>,
}

/// 进程入口：解析参数 → 加载配置 → 启动 agent。
///
/// 配置必须在构造 tokio runtime 之前同步加载：配置加载失败要能在
/// 没有任何副作用之前就退出。
fn main() -> std::process::ExitCode {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let agent = match Agent::try_parse() {
        Ok(args) => args,
        Err(error) => {
            let success = matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            );
            let _ = error.print();
            std::process::exit(if success { 0 } else { 1 });
        }
    };
    // 配置文件在构造 runtime 之前同步加载。
    let loaded = match Config::load(agent.config.as_deref()) {
        Ok(loaded) => loaded,
        Err(err) => return exit_fail(&err),
    };
    let Agent {
        control_addr,
        data_addr,
        agent_id,
        ca_cert,
        cert,
        key,
        sni,
        executor_bin,
        slots,
        wss_url,
        token,
        master_url,
        enrollment_token,
        state_dir,
        ..
    } = agent;
    // data_addr 已废弃（v4 单条 TLS 上联）：仅为存量启动参数兼容保留，忽略。
    let _ = data_addr;
    if let Some(master_url) = master_url {
        let code = workflow_agent_main(loaded.config, master_url, agent_id, enrollment_token, state_dir, executor_bin, slots);
        return std::process::ExitCode::from(code.clamp(0, 255) as u8);
    }
    let code = agent_main(
        loaded.config,
        control_addr,
        agent_id,
        ca_cert,
        cert,
        key,
        sni,
        executor_bin,
        slots,
        wss_url,
        token,
    );
    if code != 0 {
        return std::process::ExitCode::from(code.clamp(0, 255) as u8);
    }
    std::process::ExitCode::SUCCESS
}

/// 配置加载失败的统一出口（main 返回 ExitCode）。
fn exit_fail(err: &dyn std::fmt::Display) -> std::process::ExitCode {
    eprintln!("error: {err}");
    std::process::ExitCode::FAILURE
}

#[allow(clippy::too_many_arguments)]
/// 组装运行期配置并启动 agent runtime。
///
/// 参数优先级：CLI flag > 环境变量（clap 已合并）> 配置文件 `[agent]` > 报错。
fn agent_main(
    config: Config,
    flag_control_addr: Option<String>,
    flag_agent_id: Option<String>,
    flag_ca_cert: Option<String>,
    flag_cert: Option<String>,
    flag_key: Option<String>,
    flag_sni: Option<String>,
    flag_executor_bin: Option<String>,
    flag_slots: Option<u32>,
    flag_wss_url: Option<String>,
    flag_token: Option<String>,
) -> i32 {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .try_init();
    let agent = &config.agent;
    let required =
        |flag: Option<String>, configured: Option<String>, name: &str| -> Result<String, String> {
            flag.or(configured).ok_or_else(|| {
                format!("缺少 {name}：用 CLI 参数、{name} 对应环境变量或配置文件 [agent] 分区提供")
            })
        };
    // WSS 模式（T13）：走代理承载，mTLS 证书与 control_addr 不必配置。
    let wss_url = flag_wss_url.or(agent.wss_url.clone());
    let token = flag_token.or(agent.token.clone());
    let wss_mode = wss_url.is_some();
    let control_addr = if wss_mode {
        flag_control_addr
            .or(agent.control_addr.clone())
            .unwrap_or_default()
    } else {
        match required(
            flag_control_addr,
            agent.control_addr.clone(),
            "control_addr",
        ) {
            Ok(v) => v,
            Err(err) => return fail(&err),
        }
    };
    let agent_id = match required(flag_agent_id, agent.agent_id.clone(), "agent_id") {
        Ok(v) => v,
        Err(err) => return fail(&err),
    };
    let optional_path =
        |flag: Option<String>, configured: Option<PathBuf>, name: &str| -> Result<String, String> {
            if wss_mode {
                return Ok(flag
                    .or(configured.map(|p| p.to_string_lossy().into_owned()))
                    .unwrap_or_else(|| "unused".into()));
            }
            required(
                flag,
                configured.map(|p| p.to_string_lossy().into_owned()),
                name,
            )
        };
    let ca_cert = match optional_path(flag_ca_cert, agent.ca_cert.clone(), "ca_cert") {
        Ok(v) => v,
        Err(err) => return fail(&err),
    };
    let cert = match optional_path(flag_cert, agent.cert.clone(), "cert") {
        Ok(v) => v,
        Err(err) => return fail(&err),
    };
    let key = match optional_path(flag_key, agent.key.clone(), "key") {
        Ok(v) => v,
        Err(err) => return fail(&err),
    };
    let slots = flag_slots.unwrap_or(agent.slots);
    // executor_bin 优先级：CLI flag > [agent].executor_bin > [execution].executor_bin
    // （FLOW_EXECUTOR_BIN env 已在加载时合并进 execution 侧）
    let executor_bin = flag_executor_bin
        .or(agent.executor_bin.clone())
        .or(config.execution.executor_bin.clone());
    let executor = match executor_bin {
        Some(bin) => ExecutorInvocation::explicit(bin),
        None => match ExecutorInvocation::locate() {
            Ok(executor) => executor,
            Err(err) => {
                eprintln!("error: {err}");
                return 1;
            }
        },
    };
    let config = flow_agent::runtime::AgentConfig {
        agent_id,
        control_addr,
        ca_cert: ca_cert.into(),
        cert: cert.into(),
        key: key.into(),
        sni: flag_sni.or(agent.sni.clone()),
        executor,
        slots,
        wss_url,
        token,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("agent tokio runtime");
    let shutdown = tokio_util::sync::CancellationToken::new();
    let reason = runtime.block_on(async move {
        let stop = shutdown.clone();
        let signal = tokio::spawn(async move {
            #[cfg(unix)]
            {
                let mut terminate =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("SIGTERM handler");
                tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
            }
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
            stop.cancel();
        });
        let reason = flow_agent::runtime::run_agent(config, shutdown).await;
        signal.abort();
        reason
    });
    eprintln!("flow-agent exiting: {reason}");
    0
}

/// 打印错误并返回失败退出码。
fn fail(err: &dyn std::fmt::Display) -> i32 {
    eprintln!("error: {err}");
    1
}

#[cfg(feature = "workflow")]
fn workflow_agent_main(
    config: Config,
    master_url: String,
    id: Option<String>,
    enrollment_token: Option<String>,
    state_dir: Option<PathBuf>,
    executor: Option<String>,
    slots: Option<u32>,
) -> i32 {
    let Some(agent_id) = id.or(config.agent.agent_id) else {
        return fail(&"workflow execution requires an agent ID");
    };
    let Some(state_dir) = state_dir.or_else(|| flow_config::flow_home().map(|home| home.join("workflow-agent"))) else {
        return fail(&"workflow execution requires an agent state directory");
    };
    let executor = match executor.or(config.agent.executor_bin).or(config.execution.executor_bin) {
        Some(program) => ExecutorInvocation::explicit(program),
        None => match ExecutorInvocation::locate() {
            Ok(executor) => executor,
            Err(error) => return fail(&error),
        },
    };
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("agent tokio runtime");
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .try_init();
    let result = runtime.block_on(flow_agent::workflow_agent::run(
        &master_url, &agent_id, enrollment_token.as_deref(), &state_dir, executor,
        slots.unwrap_or(config.agent.slots),
    ));
    match result {
        Ok(()) => 0,
        Err(error) => fail(&error),
    }
}

#[cfg(not(feature = "workflow"))]
fn workflow_agent_main(
    _: Config, _: String, _: Option<String>, _: Option<String>,
    _: Option<PathBuf>, _: Option<String>, _: Option<u32>,
) -> i32 {
    fail(&"this build contains the legacy agent relay only")
}
