use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use flow_backend::{
    execution::{ExecutionMode, IpcOptions},
    journal::JournalBackend,
    workflow_run::{AgentFactCursor, QueuedRunCommand, RunBundle, MAX_BUNDLE_BYTES, ONLINE_LEASE},
};
use flow_dispatcher::execution_protocol::contract::{ExecutorInvocation, RUNTIME_ID};
use flow_dispatcher::workflow_agent::{
    valid_digest, valid_name, AgentReport, CustomNodeOffer, Enrollment, CONTROL_PATH,
    REPORT_INTERVAL_SECS,
};
use reqwest::{Client, StatusCode, Url};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub async fn run(
    url: &str,
    agent_id: &str,
    enrollment_token: Option<&str>,
    state_dir: &Path,
    executor: ExecutorInvocation,
    slots: u32,
) -> Result<()> {
    if !valid_name(agent_id) || !(1..=256).contains(&slots) {
        return Err("invalid agent ID or slot count".into());
    }
    let base = control_url(url)?;
    let mut client = Client::builder()
        .timeout(Duration::from_secs(5))
        .connect_timeout(Duration::from_millis(750))
        .redirect(reqwest::redirect::Policy::none());
    if loopback(&base) {
        client = client.no_proxy();
    }
    let client = client.build()?;
    std::fs::create_dir_all(state_dir)?;
    let state_lock = private_file(&state_dir.join("process.lock"))?;
    fs2::FileExt::try_lock_exclusive(&state_lock)?;
    let credential = local_credential(state_dir, &base, agent_id, enrollment_token)?;
    let report = probe(&executor, slots).await?;
    if let Some(token) = enrollment_token {
        // If a retry follows a lost response, the durable local credential is
        // identical and the master acknowledges the earlier enrollment.
        let status = send(
            &client,
            &base,
            "enroll",
            token,
            &Enrollment {
                agent_id: agent_id.to_owned(),
                credential: credential.clone(),
            },
        )
        .await?;
        if status != StatusCode::NO_CONTENT {
            return Err(format!("workflow agent enrollment returned {status}").into());
        }
    }
    let environment: serde_json::Value = match std::env::var("FLOW_AGENT_WORKFLOW_ENV") {
        Ok(config) => serde_json::from_str(&config)?,
        Err(std::env::VarError::NotPresent) => serde_json::json!({}),
        Err(error) => return Err(error.into()),
    };
    if !environment.is_object() {
        return Err("FLOW_AGENT_WORKFLOW_ENV must be a JSON object".into());
    }
    let journal = JournalBackend::open(&state_dir.join("journal"), Default::default()).await?;
    journal.enable_workflow_agent(
        client.clone(),
        base.join("credentials")?,
        credential.clone(),
    )?;
    journal
        .start_execution_ipc(ExecutionMode::Ipc(IpcOptions {
            executor: executor.clone(),
            x_max: slots.min(16) as usize,
            tag: Some("workflow-agent".into()),
        }))
        .await?;
    let execution = poll(
        &client,
        &base,
        &credential,
        &executor,
        agent_id,
        slots,
        report,
        &journal,
        &environment,
    )
    .await;
    journal.close().await?;
    execution
}

async fn poll(
    client: &Client,
    base: &Url,
    credential: &str,
    executor: &ExecutorInvocation,
    agent_id: &str,
    slots: u32,
    mut report: AgentReport,
    journal: &JournalBackend,
    environment: &serde_json::Value,
) -> Result<()> {
    let mut reports = tokio::time::interval(Duration::from_secs(REPORT_INTERVAL_SECS));
    reports.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_probe = tokio::time::Instant::now();
    let stop = shutdown_signal();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            result = &mut stop => return Ok(result?),
            _ = reports.tick() => {}
        }
        if last_probe.elapsed() >= Duration::from_secs(10) {
            match probe(executor, slots).await {
                Ok(updated) => report = updated,
                Err(error) => {
                    tracing::warn!(%error, "workflow agent runtime probe failed");
                    continue;
                }
            }
            last_probe = tokio::time::Instant::now();
        }
        match send(client, base, "report", credential, &report).await {
            Ok(StatusCode::NO_CONTENT) => {
                if let Err(error) = service_runs(
                    client,
                    base,
                    credential,
                    journal,
                    agent_id,
                    environment,
                    &report,
                )
                .await
                {
                    tracing::warn!(%error, "workflow agent control request failed");
                }
            }
            Ok(StatusCode::UNAUTHORIZED) => {
                for trigger in journal.agent_runs().await {
                    journal.agent_deny_offline(&trigger.run_id).await?;
                }
                return Err("workflow agent credential rejected".into());
            }
            Ok(
                StatusCode::BAD_GATEWAY
                | StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT,
            ) => {
                for trigger in journal.agent_runs().await {
                    journal.agent_offline_lease(agent_id, &trigger).await?;
                }
            }
            Ok(status) => {
                expire_leases(journal).await?;
                tracing::warn!(%status, "master did not accept agent report");
            }
            Err(error) => {
                if error
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(reqwest::Error::is_connect)
                {
                    for trigger in journal.agent_runs().await {
                        journal.agent_offline_lease(agent_id, &trigger).await?;
                    }
                } else {
                    expire_leases(journal).await?;
                }
                tracing::warn!(%error, "workflow agent could not reach master");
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

async fn service_runs(
    client: &Client,
    base: &Url,
    credential: &str,
    journal: &JournalBackend,
    agent_id: &str,
    environment: &serde_json::Value,
    report: &AgentReport,
) -> Result<()> {
    let response = client
        .post(base.join("pickup")?)
        .bearer_auth(credential)
        .send()
        .await?;
    let bundle = read_json::<Option<RunBundle>>(response, MAX_BUNDLE_BYTES).await?;
    if let Some(bundle) = bundle {
        bundle.verify_offline_grant(agent_id)?;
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
        if !portable {
            return Err("workflow bundle requires unavailable custom node content".into());
        }
        let id = bundle.assignment_id.clone();
        journal
            .receive_run_bundle(bundle, Some(environment.clone()))
            .await?;
        let status = send(
            client,
            base,
            "received",
            credential,
            &serde_json::json!({"assignment_id":id}),
        )
        .await?;
        if status != StatusCode::NO_CONTENT {
            return Err(format!("workflow bundle acknowledgement returned {status}").into());
        }
    }
    let response = client
        .post(base.join("commands")?)
        .bearer_auth(credential)
        .send()
        .await?;
    for command in read_json::<Vec<QueuedRunCommand>>(response, MAX_BUNDLE_BYTES).await? {
        let command_id = command.command_id.clone();
        let error = journal
            .apply_agent_command(command)
            .await
            .err()
            .map(|error| error.to_string().chars().take(512).collect::<String>());
        let status = send(
            client,
            base,
            "command-ack",
            credential,
            &serde_json::json!({"command_id":command_id,"error":error}),
        )
        .await?;
        if status != StatusCode::NO_CONTENT {
            return Err(format!("workflow command acknowledgement returned {status}").into());
        }
    }
    for trigger in journal.agent_runs().await {
        match send(client, base, "authorize", credential, &trigger).await {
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
    let response = client
        .post(base.join("outstanding")?)
        .bearer_auth(credential)
        .send()
        .await?;
    for run_id in read_json::<Vec<String>>(response, 128 * 1024).await? {
        let mut caught_up = true;
        for trigger in journal.agent_run_tree(&run_id).await? {
            send_progress(client, base, credential, journal, &trigger.run_id).await?;
            let response = client
                .post(base.join("fact-cursor")?)
                .bearer_auth(credential)
                .json(&trigger)
                .send()
                .await?;
            let cursor = read_json::<AgentFactCursor>(response, 4096).await?;
            if let Some(batch) = journal.agent_fact_page(trigger, cursor).await? {
                let status = send(client, base, "facts", credential, &batch).await?;
                if status != StatusCode::NO_CONTENT {
                    return Err(format!("workflow fact acknowledgement returned {status}").into());
                }
                caught_up &= batch.next.lsn > journal.journal().durable_lsn();
            }
        }
        if let Some(result) = journal.agent_result(&run_id).await?.filter(|_| caught_up) {
            let status = send(client, base, "finish", credential, &result).await?;
            if status != StatusCode::NO_CONTENT {
                tracing::warn!(%run_id, %status, "master rejected workflow result");
            }
        }
    }
    Ok(())
}

async fn send_progress(
    client: &Client,
    base: &Url,
    credential: &str,
    journal: &JournalBackend,
    run: &str,
) -> Result<()> {
    if let Some(progress) = journal.agent_progress(run).await? {
        let status = send(client, base, "progress", credential, &progress).await?;
        if status != StatusCode::NO_CONTENT {
            tracing::warn!(run_id=run, %status, "master rejected workflow progress");
        }
    }
    Ok(())
}

async fn read_json<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
    limit: usize,
) -> Result<T> {
    let mut response = response.error_for_status()?;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err("workflow agent response exceeds byte limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(serde_json::from_slice(&bytes)?)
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
    if (url.scheme() != "https" && !(url.scheme() == "http" && loopback(&url)))
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("workflow agent master URL requires HTTPS or loopback HTTP".into());
    }
    url.set_path(&format!(
        "{}{CONTROL_PATH}/",
        url.path().trim_end_matches('/')
    ));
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
    client: &Client,
    base: &Url,
    endpoint: &str,
    token: &str,
    payload: &impl serde::Serialize,
) -> Result<StatusCode> {
    Ok(client
        .post(base.join(endpoint)?)
        .bearer_auth(token)
        .json(payload)
        .send()
        .await?
        .status())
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
}

fn local_credential(
    dir: &Path,
    master: &Url,
    agent_id: &str,
    enrollment: Option<&str>,
) -> Result<String> {
    use sha2::{Digest, Sha256};
    let path = dir.join("credential");
    let digest = enrollment
        .filter(|token| valid_digest(token))
        .map(|token| hex::encode(Sha256::digest(token.as_bytes())));
    if enrollment.is_some() && digest.is_none() {
        return Err("invalid workflow agent enrollment token".into());
    }
    match std::fs::read_to_string(&path) {
        Ok(saved) => {
            let identity: LocalIdentity = serde_json::from_str(&saved)?;
            if identity.master != master.as_str() || identity.agent_id != agent_id {
                return Err(
                    "workflow agent state directory belongs to another master or agent".into(),
                );
            }
            if !valid_digest(&identity.credential) {
                return Err("invalid local workflow agent credential".into());
            }
            if digest
                .as_ref()
                .is_none_or(|value| value == &identity.enrollment_digest)
            {
                return Ok(identity.credential);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let digest = digest.ok_or("workflow agent enrollment token required")?;
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| "cannot generate workflow agent credential")?;
    let credential = hex::encode(bytes);
    let identity = LocalIdentity {
        master: master.as_str().into(),
        agent_id: agent_id.into(),
        enrollment_digest: digest,
        credential: credential.clone(),
    };
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(&serde_json::to_vec(&identity)?)?;
    file.as_file().sync_all()?;
    file.persist(&path)?;
    Ok(credential)
}
