use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use flow_backend::workflow_agent_control::{
    valid_digest, valid_name, AgentReport, ControlCall, ControlClient, ControlReply,
    CustomNodeOffer, CONTROL_PATH, MAX_CONTROL_BYTES, REPORT_INTERVAL_SECS,
};
use flow_backend::{
    execution::{ExecutionMode, IpcOptions},
    journal::JournalBackend,
    workflow_run::{AgentFactCursor, QueuedRunCommand, RunBundle, MAX_BUNDLE_BYTES, ONLINE_LEASE},
};
use flow_dispatcher::execution_protocol::contract::{ExecutorInvocation, RUNTIME_ID};
use futures::{SinkExt, StreamExt};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::{
    tungstenite::{
        client::IntoClientRequest, http::StatusCode, protocol::WebSocketConfig, Error as WireError,
        Message,
    },
    MaybeTlsStream, WebSocketStream,
};
use url::Url;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub async fn run(
    url: Option<&str>,
    agent_id: Option<&str>,
    enrollment_token: Option<&str>,
    state_dir: &Path,
    executor: ExecutorInvocation,
    slots: Option<u32>,
    shutdown_grace: Duration,
) -> Result<()> {
    std::fs::create_dir_all(state_dir)?;
    let state_lock = private_file(&state_dir.join("process.lock"))?;
    fs2::FileExt::try_lock_exclusive(&state_lock)?;
    let identity = local_identity(
        state_dir,
        url.map(control_url).transpose()?,
        agent_id,
        enrollment_token,
        slots,
    )?;
    let base = control_url(&identity.master)?;
    let slots = slots.or(identity.slots).unwrap_or(4);
    if !(1..=256).contains(&slots) {
        return Err("invalid runner slot count".into());
    }
    let report = probe(&executor, slots).await?;
    let environment: serde_json::Value = match std::env::var("FLOW_AGENT_WORKFLOW_ENV") {
        Ok(config) => serde_json::from_str(&config)?,
        Err(std::env::VarError::NotPresent) => serde_json::json!({}),
        Err(error) => return Err(error.into()),
    };
    if !environment.is_object() {
        return Err("FLOW_AGENT_WORKFLOW_ENV must be a JSON object".into());
    }
    let journal = JournalBackend::open(&state_dir.join("journal"), Default::default()).await?;
    let (control, current) = watch::channel(None);
    journal.enable_workflow_agent(current)?;
    journal
        .start_execution_ipc(ExecutionMode::Ipc(IpcOptions {
            executor: executor.clone(),
            x_max: slots.min(16) as usize,
            tag: Some("workflow-agent".into()),
        }))
        .await?;
    let (probed, probe_updates) = watch::channel(report);
    let mut settings = Runner {
        base,
        agent_id: &identity.agent_id,
        enrollment_token,
        credential: identity.credential,
        report: probe_updates,
        environment,
    };
    let execution = tokio::select! {
        result = poll(&mut settings, &journal, control) => result,
        result = probe_capabilities(&executor, slots, probed) => result,
        result = stop(&journal, shutdown_grace) => result,
    };
    journal.close().await?;
    execution
}

struct Runner<'a> {
    base: Url,
    agent_id: &'a str,
    enrollment_token: Option<&'a str>,
    credential: String,
    report: watch::Receiver<AgentReport>,
    environment: serde_json::Value,
}

/// 收到停机信号后等在飞的外部操作跑完；再来一次信号就不等了。
///
/// 和 [`poll`] 并行：等的时候租约要照常续，agent 回合的工具批准也要能送达。
async fn stop(journal: &JournalBackend, grace: Duration) -> Result<()> {
    shutdown_signal().await?;
    tokio::select! {
        () = journal.drain_execution(grace) => Ok(()),
        again = shutdown_signal() => Ok(again?),
    }
}

async fn poll(
    runner: &mut Runner<'_>,
    journal: &JournalBackend,
    active: watch::Sender<Option<ControlClient>>,
) -> Result<()> {
    loop {
        match tokio::time::timeout(WIRE_TIMEOUT, connect(runner)).await {
            Ok(Ok(socket)) => {
                runner.enrollment_token = None;
                let (control, requests) = ControlClient::channel();
                active.send_replace(Some(control.clone()));
                let result = tokio::select! {
                    result = drive_socket(socket, requests) => {
                        if let Err(error) = result { tracing::warn!(%error, "workflow agent connection lost"); }
                        None
                    }
                    result = report_and_service(runner, &control, journal) => Some(result),
                };
                active.send_replace(None);
                if let Some(result) = result {
                    return result;
                }
                offline_leases(journal, runner.agent_id).await?;
            }
            Ok(Err(WireError::Http(response)))
                if matches!(
                    response.status(),
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                ) =>
            {
                deny_leases(journal).await?;
                return Err("workflow agent credential or enrollment token rejected".into());
            }
            Ok(Err(WireError::Io(_))) => offline_leases(journal, runner.agent_id).await?,
            // 对端断电时没人拒绝连接，只会等到超时。离线许可正是为这种情况准备的。
            Err(error) => {
                tracing::warn!(%error, "workflow agent connection timed out");
                offline_leases(journal, runner.agent_id).await?;
            }
            Ok(Err(WireError::Http(response)))
                if matches!(
                    response.status(),
                    StatusCode::BAD_GATEWAY
                        | StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT
                ) =>
            {
                offline_leases(journal, runner.agent_id).await?;
            }
            Ok(Err(error)) => {
                tracing::warn!(%error, "workflow agent could not connect");
                expire_leases(journal).await?;
            }
        }
        tokio::time::sleep(Duration::from_secs(REPORT_INTERVAL_SECS)).await;
    }
}

async fn report_and_service(
    runner: &Runner<'_>,
    control: &ControlClient,
    journal: &JournalBackend,
) -> Result<()> {
    let (reported, report_updates) = watch::channel(None);
    tokio::try_join!(
        maintain_leases(control, journal, runner.report.clone(), reported),
        sync_runs(control, journal, runner, report_updates),
    )?;
    Ok(())
}

async fn probe_capabilities(
    executor: &ExecutorInvocation,
    slots: u32,
    updates: watch::Sender<AgentReport>,
) -> Result<()> {
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        match probe(executor, slots).await {
            Ok(report) => {
                updates.send_replace(report);
            }
            Err(error) => tracing::warn!(%error, "workflow agent runtime probe failed"),
        }
    }
}

async fn maintain_leases(
    control: &ControlClient,
    journal: &JournalBackend,
    probe_updates: watch::Receiver<AgentReport>,
    reported: watch::Sender<Option<AgentReport>>,
) -> Result<()> {
    let mut reports = tokio::time::interval(Duration::from_secs(REPORT_INTERVAL_SECS));
    reports.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        reports.tick().await;
        let report = probe_updates.borrow().clone();
        match send(control, "report", &report).await {
            Ok(StatusCode::NO_CONTENT) => {
                reported.send_if_modified(|previous| {
                    if previous.as_ref() == Some(&report) {
                        return false;
                    }
                    *previous = Some(report);
                    true
                });
                if let Err(error) = renew_leases(control, journal).await {
                    tracing::warn!(%error, "workflow agent lease renewal failed");
                }
            }
            Ok(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => {
                deny_leases(journal).await?;
                return Err("workflow agent credential rejected".into());
            }
            Ok(status) => {
                expire_leases(journal).await?;
                tracing::warn!(%status, "master did not accept agent report");
            }
            Err(error) => tracing::warn!(%error, "workflow agent heartbeat failed"),
        }
    }
}

async fn sync_runs(
    control: &ControlClient,
    journal: &JournalBackend,
    runner: &Runner<'_>,
    mut reports: watch::Receiver<Option<AgentReport>>,
) -> Result<()> {
    // Only compare an offer against capabilities already sent to this Master.
    reports.wait_for(Option::is_some).await?;
    let mut ticks = tokio::time::interval(Duration::from_secs(REPORT_INTERVAL_SECS));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let report = reports.borrow().clone();
        let Some(report) = report else { continue };
        // 一轮把空槽领满，后面的 Run 不必各等一个周期。Master 按空槽发放；
        // 上限只防止连续拒收拖住下面的命令与进度同步。停机收尾时不再领取。
        let offers = if journal.draining() { 0 } else { report.slots };
        for _ in 0..offers {
            match receive_offer(control, journal, runner, &report).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    tracing::warn!(%error, "workflow agent could not accept offer");
                    break;
                }
            }
        }
        if let Err(error) = service_commands(control, journal).await {
            tracing::warn!(%error, "workflow agent command synchronization failed");
        }
        match query::<Vec<String>>(control, "outstanding", &(), 128 * 1024).await {
            Ok(runs) => {
                for run_id in runs {
                    if let Err(error) = sync_run(control, journal, &run_id).await {
                        tracing::warn!(%run_id, %error, "workflow agent run synchronization failed");
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "workflow agent could not list outstanding runs"),
        }
    }
}

async fn offline_leases(journal: &JournalBackend, agent_id: &str) -> Result<()> {
    for trigger in journal.agent_runs().await {
        journal.agent_offline_lease(agent_id, &trigger).await?;
    }
    Ok(())
}

async fn deny_leases(journal: &JournalBackend) -> Result<()> {
    for trigger in journal.agent_runs().await {
        journal.agent_deny_offline(&trigger.run_id).await?;
    }
    Ok(())
}

const WIRE_TIMEOUT: Duration = Duration::from_secs(5);
type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(runner: &Runner<'_>) -> std::result::Result<Socket, WireError> {
    let mut url = runner.base.clone();
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .expect("HTTP and WebSocket schemes are compatible");
    url.set_path(url.path().trim_end_matches('/').to_owned().as_str());
    let mut request = url.as_str().into_client_request()?;
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {}", runner.credential).parse().unwrap(),
    );
    request
        .headers_mut()
        .insert("x-flow-agent-id", runner.agent_id.parse().unwrap());
    if let Some(token) = runner.enrollment_token {
        request
            .headers_mut()
            .insert("x-flow-enrollment-token", token.parse().unwrap());
    }
    let config = WebSocketConfig::default()
        .max_frame_size(Some(MAX_CONTROL_BYTES))
        .max_message_size(Some(MAX_CONTROL_BYTES))
        .max_write_buffer_size(2 * MAX_CONTROL_BYTES);
    let (socket, _) =
        tokio_tungstenite::connect_async_with_config(request, Some(config), false).await?;
    Ok(socket)
}

async fn drive_socket(mut socket: Socket, mut requests: mpsc::Receiver<ControlCall>) -> Result<()> {
    loop {
        tokio::select! {
            Some(call) = requests.recv() => {
                if call.reply.is_closed() {
                    continue;
                }
                let body = serde_json::to_string(&call.request)?;
                if body.len() > MAX_CONTROL_BYTES {
                    let _ = call.reply.send(ControlReply {
                        status: StatusCode::PAYLOAD_TOO_LARGE.as_u16(),
                        value: serde_json::value::RawValue::NULL.to_owned(),
                    });
                    continue;
                }
                let reply = tokio::time::timeout(WIRE_TIMEOUT, async {
                    socket.send(Message::Text(body.into())).await?;
                    loop {
                        match socket.next().await.transpose()? {
                            Some(Message::Text(reply)) => return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(serde_json::from_str(&reply)?),
                            Some(Message::Ping(_)) => socket.flush().await?,
                            Some(Message::Pong(_)) => {},
                            _ => return Err("master closed or sent an unexpected response".into()),
                        }
                    }
                }).await??;
                let _ = call.reply.send(reply);
            }
            incoming = socket.next() => {
                match incoming.transpose()? {
                    Some(Message::Ping(_)) => socket.flush().await?,
                    Some(Message::Pong(_)) => {},
                    _ => return Err("master closed or sent an unexpected message".into()),
                }
            }
        }
    }
}

async fn expire_leases(journal: &JournalBackend) -> Result<()> {
    for trigger in journal.agent_runs().await {
        journal.agent_lease(&trigger.run_id, None).await?;
    }
    Ok(())
}

/// 领取一个 Run；返回 false 表示 Master 暂时没有可发的。
async fn receive_offer(
    control: &ControlClient,
    journal: &JournalBackend,
    runner: &Runner<'_>,
    report: &AgentReport,
) -> Result<bool> {
    let Some(bundle) = query::<Option<RunBundle>>(control, "pickup", &(), MAX_BUNDLE_BYTES).await?
    else {
        return Ok(false);
    };
    let id = bundle.assignment_id.clone();
    let existing = journal.run_snapshot(&bundle.run.run_id).await?;
    // A lost ACK can cause a replay after capabilities have changed. Once an
    // import is durable, acknowledge it even when the offer would fail admission today.
    let already_received = existing
        .as_ref()
        .and_then(|run| run.execution.as_ref())
        .and_then(|execution| execution.agent_assignment.as_deref())
        == Some(id.as_str());
    if !already_received {
        let portable = bundle
            .run
            .plugin_bindings
            .iter()
            .flat_map(|bindings| bindings.iter())
            .all(|(kind, binding)| {
                report.custom_nodes.iter().any(|node| {
                    node.node_type == *kind
                        && node.package_id == binding.plugin_id
                        && node.content_hash == binding.content_hash
                })
            });
        if existing.is_some() || !portable || bundle.verify_offline_grant(runner.agent_id).is_err()
        {
            let status = send(
                control,
                "reject",
                &serde_json::json!({"assignment_id": id, "report": report}),
            )
            .await?;
            if status != StatusCode::NO_CONTENT {
                return Err(format!("workflow offer rejection returned {status}").into());
            }
            return Ok(true);
        }
        // A failed import can be ambiguous. Retry it without releasing ownership.
        let timer = flow_telemetry::Timer::start();
        let run = bundle.run.run_id.clone();
        let imported = journal
            .receive_run_bundle(bundle, Some(runner.environment.clone()))
            .await;
        timer.finish(
            &run,
            flow_telemetry::Operation::Import(&id),
            imported.is_err(),
        );
        imported?;
    }
    let status = send(
        control,
        "received",
        &serde_json::json!({"assignment_id": id}),
    )
    .await?;
    if status != StatusCode::NO_CONTENT {
        return Err(format!("workflow bundle acknowledgement returned {status}").into());
    }
    Ok(true)
}

async fn service_commands(control: &ControlClient, journal: &JournalBackend) -> Result<()> {
    for command in
        query::<Vec<QueuedRunCommand>>(control, "commands", &(), MAX_BUNDLE_BYTES).await?
    {
        let command_id = command.command_id.clone();
        let cancel = matches!(
            command.command,
            flow_backend::workflow_run::AgentRunCommand::Cancel
        );
        let error = match journal.apply_agent_command(command).await {
            Ok(()) => None,
            Err(error) if !cancel && error.is_command_rejection() => {
                Some(error.to_string().chars().take(512).collect::<String>())
            }
            // Leave the FIFO head unacknowledged until local storage recovers.
            Err(error) => return Err(error.into()),
        };
        let status = send(
            control,
            "command-ack",
            &serde_json::json!({"command_id":command_id,"error":error}),
        )
        .await?;
        if status != StatusCode::NO_CONTENT {
            return Err(format!("workflow command acknowledgement returned {status}").into());
        }
    }
    Ok(())
}

async fn renew_leases(control: &ControlClient, journal: &JournalBackend) -> Result<()> {
    for trigger in journal.agent_runs().await {
        match send(control, "authorize", &trigger).await {
            Ok(StatusCode::NO_CONTENT) => {
                journal
                    .agent_lease(&trigger.run_id, Some(ONLINE_LEASE))
                    .await?
            }
            Ok(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => {
                journal.agent_deny_offline(&trigger.run_id).await?
            }
            _ => journal.agent_lease(&trigger.run_id, None).await?,
        }
    }
    Ok(())
}

async fn sync_run(control: &ControlClient, journal: &JournalBackend, run_id: &str) -> Result<()> {
    let mut caught_up = true;
    for trigger in journal.agent_run_tree(run_id).await? {
        send_progress(control, journal, &trigger.run_id).await?;
        let cursor = query::<AgentFactCursor>(control, "fact-cursor", &trigger, 4096).await?;
        if let Some(batch) = journal.agent_fact_page(trigger, cursor).await? {
            let status = send(control, "facts", &batch).await?;
            if status != StatusCode::NO_CONTENT {
                return Err(format!("workflow fact acknowledgement returned {status}").into());
            }
            caught_up &= batch.next.lsn > journal.journal().durable_lsn();
        }
    }
    if let Some(result) = journal.agent_result(run_id).await?.filter(|_| caught_up) {
        let status = send(control, "finish", &result).await?;
        if status != StatusCode::NO_CONTENT {
            tracing::warn!(%run_id, %status, "master rejected workflow result");
        }
    }
    Ok(())
}

async fn send_progress(control: &ControlClient, journal: &JournalBackend, run: &str) -> Result<()> {
    if let Some(progress) = journal.agent_progress(run).await? {
        let status = send(control, "progress", &progress).await?;
        if status != StatusCode::NO_CONTENT {
            tracing::warn!(run_id=run, %status, "master rejected workflow progress");
        }
    }
    Ok(())
}

async fn query<T: serde::de::DeserializeOwned>(
    control: &ControlClient,
    method: &str,
    params: &impl serde::Serialize,
    limit: usize,
) -> Result<T> {
    let reply = control
        .call(method, params)
        .await
        .ok_or("workflow agent request interrupted")?;
    if reply.status != StatusCode::OK.as_u16() {
        return Err(format!("master returned status {} for {method}", reply.status).into());
    }
    if reply.value.get().len() > limit {
        return Err("workflow agent response exceeds byte limit".into());
    }
    Ok(serde_json::from_str(reply.value.get())?)
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

fn control_url(value: &str) -> Result<Url> {
    let mut url = Url::parse(value)?;
    match url.scheme() {
        "wss" => url.set_scheme("https").expect("HTTPS scheme"),
        "ws" => url.set_scheme("http").expect("HTTP scheme"),
        _ => {}
    }
    if (url.scheme() != "https" && !(url.scheme() == "http" && loopback(&url)))
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("workflow agent master URL requires HTTPS or loopback HTTP".into());
    }
    let path = url.path().trim_end_matches('/');
    let prefix = path.strip_suffix(CONTROL_PATH).unwrap_or(path);
    url.set_path(&format!("{prefix}{CONTROL_PATH}/"));
    Ok(url)
}

fn loopback(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(addr)) => addr.is_loopback(),
        Some(url::Host::Ipv6(addr)) => addr.is_loopback(),
        Some(url::Host::Domain(domain)) => domain == "localhost",
        None => false,
    }
}

async fn send(
    control: &ControlClient,
    method: &str,
    params: &impl serde::Serialize,
) -> Result<StatusCode> {
    let reply = control
        .call(method, params)
        .await
        .ok_or("workflow agent request interrupted")?;
    Ok(StatusCode::from_u16(reply.status)?)
}

async fn probe(executor: &ExecutorInvocation, slots: u32) -> Result<AgentReport> {
    let (_, inventory) = crate::pool::probe_worker(executor).await?;
    let custom_nodes = inventory
        .iter()
        .flat_map(|inventory| inventory.entries())
        .map(|(node_type, id, hash)| CustomNodeOffer {
            node_type: node_type.into(),
            package_id: id.into(),
            content_hash: hash.into(),
        })
        .collect();
    Ok(AgentReport {
        runtime: RUNTIME_ID.into(),
        slots,
        tags: vec![
            format!("os:{}", std::env::consts::OS),
            format!("arch:{}", std::env::consts::ARCH),
        ],
        custom_nodes,
    })
}

fn private_file(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct LocalIdentity {
    master: String,
    agent_id: String,
    enrollment_digest: String,
    credential: String,
    #[serde(default)]
    slots: Option<u32>,
}

fn local_identity(
    dir: &Path,
    master: Option<Url>,
    agent_id: Option<&str>,
    enrollment: Option<&str>,
    slots: Option<u32>,
) -> Result<LocalIdentity> {
    use sha2::{Digest, Sha256};
    let path = dir.join("credential");
    let digest = enrollment
        .filter(|token| valid_digest(token))
        .map(|token| hex::encode(Sha256::digest(token.as_bytes())));
    if enrollment.is_some() && digest.is_none() {
        return Err("invalid workflow agent enrollment token".into());
    }
    let saved: Option<LocalIdentity> = match std::fs::read_to_string(&path) {
        Ok(saved) => Some(serde_json::from_str(&saved)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let master = master.as_ref().map(Url::as_str);
    if let Some(identity) = &saved {
        if master.is_some_and(|master| master != identity.master)
            || agent_id.is_some_and(|agent_id| agent_id != identity.agent_id)
        {
            return Err("workflow agent state directory belongs to another master or agent".into());
        }
        if !valid_name(&identity.agent_id) || !valid_digest(&identity.credential) {
            return Err("invalid local workflow agent identity".into());
        }
        if digest
            .as_ref()
            .is_none_or(|value| value == &identity.enrollment_digest)
        {
            return Ok(saved.unwrap());
        }
    }
    let master = master
        .or(saved.as_ref().map(|identity| identity.master.as_str()))
        .ok_or("first registration requires --master-url")?;
    let agent_id = agent_id
        .or(saved.as_ref().map(|identity| identity.agent_id.as_str()))
        .filter(|id| valid_name(id))
        .ok_or("first registration requires a valid --agent-id")?;
    let digest = digest.ok_or("workflow agent enrollment token required")?;
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| "cannot generate workflow agent credential")?;
    let credential = hex::encode(bytes);
    let identity = LocalIdentity {
        master: master.into(),
        agent_id: agent_id.into(),
        enrollment_digest: digest,
        credential,
        slots: slots.or_else(|| saved.as_ref().and_then(|identity| identity.slots)),
    };
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(&serde_json::to_vec(&identity)?)?;
    file.as_file().sync_all()?;
    file.persist(&path)?;
    Ok(identity)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runner(slots: u32) -> (watch::Sender<AgentReport>, Runner<'static>) {
        let (updates, report) = watch::channel(AgentReport {
            runtime: RUNTIME_ID.into(),
            slots,
            tags: vec![],
            custom_nodes: vec![],
        });
        let runner = Runner {
            base: Url::parse("http://127.0.0.1").unwrap(),
            agent_id: "runner",
            enrollment_token: None,
            credential: String::new(),
            report,
            environment: serde_json::json!({}),
        };
        (updates, runner)
    }

    /// 空槽在一轮里领满，第二个 Run 不用等下一个周期。
    #[tokio::test]
    async fn one_round_fills_every_free_slot() {
        let dir = tempfile::tempdir().unwrap();
        let master = JournalBackend::open(&dir.path().join("master"), Default::default())
            .await
            .unwrap();
        let created = master.workflow_create("offers", None).await.unwrap();
        let workflow = created.result["workflow_id"].as_str().unwrap();
        master
            .workflow_update(
                workflow,
                serde_json::json!({
                    "semantics": 2,
                    "runs_on": {"tags": ["pool:test"]},
                    "nodes": [{"id":"s","type":"start"}, {"id":"e","type":"end"}],
                    "edges": [{"from":"s","to":"e"}]
                }),
                None,
            )
            .await
            .unwrap();
        master.workflow_publish(workflow, 1, None).await.unwrap();
        let mut offers = Vec::new();
        for n in 0..2 {
            let started = master
                .run_start(workflow, None, serde_json::json!(n), "manual", None, None)
                .await
                .unwrap();
            let id = started.result["run_id"].as_str().unwrap();
            let run = master.run_snapshot(id).await.unwrap().unwrap();
            offers.push(master.export_run_bundle(run, id.into()).await.unwrap());
        }

        let journal = JournalBackend::open(&dir.path().join("runner"), Default::default())
            .await
            .unwrap();
        let (control, mut requests) = ControlClient::channel();
        let (_active, current) = watch::channel(Some(control.clone()));
        journal.enable_workflow_agent(current).unwrap();
        let (_updates, runner) = runner(2);
        let round = async {
            let mut received = 0;
            loop {
                let call = requests.recv().await.unwrap();
                let value = match call.request.method.as_str() {
                    "pickup" => serde_json::value::to_raw_value(&offers.pop()).unwrap(),
                    "received" => {
                        received += 1;
                        serde_json::value::RawValue::NULL.to_owned()
                    }
                    // 领取之后才同步命令：到这里这一轮的领取就结束了。
                    "commands" => return received,
                    _ => serde_json::value::RawValue::NULL.to_owned(),
                };
                let status = if value.get() == "null" && call.request.method != "pickup" {
                    204
                } else {
                    200
                };
                let _ = call.reply.send(ControlReply { status, value });
            }
        };
        tokio::select! {
            result = report_and_service(&runner, &control, &journal) => panic!("{result:?}"),
            received = tokio::time::timeout(Duration::from_secs(20), round) => {
                assert_eq!(received.unwrap(), 2);
            }
        }
        journal.close().await.unwrap();
        master.close().await.unwrap();
    }

    #[tokio::test]
    async fn reports_continue_during_a_pending_pickup() {
        let dir = tempfile::tempdir().unwrap();
        let journal = JournalBackend::open(dir.path(), Default::default())
            .await
            .unwrap();
        let (_updates, runner) = runner(1);
        let (control, mut requests) = ControlClient::channel();
        let verify = async {
            let report = requests.recv().await.unwrap();
            assert_eq!(report.request.method, "report");
            report
                .reply
                .send(ControlReply {
                    status: 204,
                    value: serde_json::value::RawValue::NULL.to_owned(),
                })
                .ok()
                .unwrap();
            let pickup = requests.recv().await.unwrap();
            assert_eq!(pickup.request.method, "pickup");
            let heartbeat = requests.recv().await.unwrap();
            assert_eq!(heartbeat.request.method, "report");
            assert!(!pickup.reply.is_closed());
        };
        tokio::select! {
            result = report_and_service(&runner, &control, &journal) => panic!("{result:?}"),
            result = tokio::time::timeout(Duration::from_secs(4), verify) => result.unwrap(),
        }
        journal.close().await.unwrap();
    }
}
