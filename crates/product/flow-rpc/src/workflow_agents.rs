use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{header, HeaderMap, StatusCode},
    response::Response,
    routing::get,
    Router,
};
use flow_backend::workflow_agent_control::{
    valid_digest, valid_name, AgentReport, AgentState, ControlReply, ControlRequest, Enrollment,
    CONTROL_PATH, MAX_CONTROL_BYTES,
};
use flow_backend::{
    dispatcher_manager::{DispatchError, DispatcherManager},
    journal::JournalBackend,
};
use flow_rpc_contract::Method;
use jsonrpsee::types::ErrorObjectOwned;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone)]
struct RunnerService {
    backend: Arc<JournalBackend>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    sessions: Arc<Mutex<BTreeSet<String>>>,
}

/// Serve outbound Runner sessions on the Journal HTTP listener.
pub fn router(
    backend: Arc<JournalBackend>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Router {
    Router::new()
        .route(CONTROL_PATH, get(connect))
        .with_state(RunnerService {
            backend,
            shutdown,
            sessions: Arc::default(),
        })
}

async fn connect(
    State(RunnerService {
        backend,
        shutdown,
        sessions,
    }): State<RunnerService>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Result<Response, StatusCode> {
    // Runner 把 503 当作 Master 暂时不在：不会丢现场，也拿不到新的外部操作授权。
    if backend.frozen() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let credential = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|token| valid_digest(token))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let agent_id = headers
        .get("x-flow-agent-id")
        .and_then(|value| value.to_str().ok())
        .filter(|id| valid_name(id))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    match manager.authenticate(credential).await {
        Ok(id) if id == agent_id => {}
        Ok(_) => return Err(StatusCode::UNAUTHORIZED),
        Err(DispatchError::Unauthorized) => {
            let token = headers
                .get("x-flow-enrollment-token")
                .and_then(|token| token.to_str().ok())
                .ok_or(StatusCode::UNAUTHORIZED)?;
            manager
                .enroll(
                    token,
                    Enrollment {
                        agent_id: agent_id.to_owned(),
                        credential: credential.to_owned(),
                    },
                )
                .await
                .map_err(http_error)?;
        }
        Err(error) => return Err(http_error(error)),
    }
    let agent_id = agent_id.to_owned();
    if !sessions.lock().unwrap().insert(agent_id.clone()) {
        return Err(StatusCode::CONFLICT);
    }
    let session = RunnerSession { agent_id, sessions };
    let credential = credential.to_owned();
    Ok(upgrade
        .max_frame_size(MAX_CONTROL_BYTES)
        .max_message_size(MAX_CONTROL_BYTES)
        .max_write_buffer_size(2 * MAX_CONTROL_BYTES)
        .on_upgrade(move |socket| async move {
            let _session = session;
            serve(socket, backend, credential, shutdown).await;
        }))
}

struct RunnerSession {
    agent_id: String,
    sessions: Arc<Mutex<BTreeSet<String>>>,
}

impl Drop for RunnerSession {
    fn drop(&mut self) {
        self.sessions.lock().unwrap().remove(&self.agent_id);
    }
}

async fn serve(
    mut socket: WebSocket,
    backend: Arc<JournalBackend>,
    credential: String,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let Ok(manager) = backend.workflow_dispatcher().await else {
        return;
    };
    loop {
        let next = tokio::select! {
            _ = shutdown.wait_for(|closing| *closing) => return,
            next = tokio::time::timeout(Duration::from_secs(20), socket.recv()) => next,
        };
        let Ok(Some(Ok(message))) = next else { break };
        let Message::Text(text) = message else {
            if matches!(message, Message::Ping(_) | Message::Pong(_)) {
                continue;
            }
            break;
        };
        let result = match serde_json::from_str(&text) {
            Ok(request) => dispatch(&backend, manager, &credential, request).await,
            Err(_) => Err(StatusCode::BAD_REQUEST),
        };
        let reply = result.unwrap_or_else(|status| ControlReply {
            status: status.as_u16(),
            value: serde_json::value::RawValue::NULL.to_owned(),
        });
        let Ok(body) = serde_json::to_string(&reply) else {
            break;
        };
        if body.len() > MAX_CONTROL_BYTES
            || !matches!(
                tokio::time::timeout(
                    Duration::from_secs(5),
                    socket.send(Message::Text(body.into()))
                )
                .await,
                Ok(Ok(()))
            )
        {
            break;
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandAck {
    command_id: String,
    error: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Received {
    assignment_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rejected {
    assignment_id: String,
    report: AgentReport,
}

async fn dispatch(
    backend: &Arc<JournalBackend>,
    manager: &DispatcherManager,
    credential: &str,
    request: ControlRequest,
) -> Result<ControlReply, StatusCode> {
    fn params<T: DeserializeOwned>(
        request: &ControlRequest,
        limit: usize,
    ) -> Result<T, StatusCode> {
        let body = request.params.get();
        if body.len() > limit {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        serde_json::from_str(body).map_err(|_| StatusCode::BAD_REQUEST)
    }

    fn reply(value: impl Serialize) -> Result<ControlReply, StatusCode> {
        Ok(ControlReply {
            status: StatusCode::OK.as_u16(),
            value: serde_json::value::to_raw_value(&value)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        })
    }

    const METADATA_LIMIT: usize = 2 * 1024 * 1024;
    const DATA_LIMIT: usize = 9 * 1024 * 1024;

    match request.method.as_str() {
        "report" => {
            manager
                .report(credential, params(&request, METADATA_LIMIT)?)
                .await
        }
        "pickup" => {
            return reply(
                manager
                    .pickup(backend, credential)
                    .await
                    .map_err(http_error)?,
            )
        }
        "received" => {
            let message: Received = params(&request, METADATA_LIMIT)?;
            manager
                .acknowledge(credential, &message.assignment_id)
                .await
        }
        "reject" => {
            let message: Rejected = params(&request, METADATA_LIMIT)?;
            manager
                .reject(backend, credential, &message.assignment_id, &message.report)
                .await
        }
        "outstanding" => {
            return reply(
                manager
                    .outstanding_runs(credential)
                    .await
                    .map_err(http_error)?,
            )
        }
        "progress" => {
            manager
                .progress(backend, credential, params(&request, 1024 * 1024)?)
                .await
        }
        "fact-cursor" => {
            return reply(
                manager
                    .fact_cursor(credential, &params(&request, METADATA_LIMIT)?)
                    .await
                    .map_err(http_error)?,
            )
        }
        "facts" => {
            manager
                .record_facts(backend, credential, params(&request, DATA_LIMIT)?)
                .await
        }
        "commands" => return reply(manager.commands(credential).await.map_err(http_error)?),
        "command-ack" => {
            let message: CommandAck = params(&request, METADATA_LIMIT)?;
            manager
                .acknowledge_command(credential, &message.command_id, message.error.as_deref())
                .await
        }
        "authorize" => {
            manager
                .authorize(backend, credential, &params(&request, METADATA_LIMIT)?)
                .await
        }
        "credentials" => {
            return match manager
                .authorize_operation(backend, credential, &params(&request, DATA_LIMIT)?)
                .await
            {
                Ok(credentials) => reply(credentials),
                // 拒绝理由随状态码带回，节点的失败信息才说得清原因。
                Err(DispatchError::Journal(flow_backend::journal::JournalError::Journal(
                    flow_facts::Error::Forbidden(reason),
                ))) => Ok(ControlReply {
                    status: StatusCode::FORBIDDEN.as_u16(),
                    ..reply(reason)?
                }),
                Err(error) => Err(http_error(error)),
            };
        }
        "finish" => {
            manager
                .finish(backend, credential, params(&request, DATA_LIMIT)?)
                .await
        }
        _ => return Err(StatusCode::BAD_REQUEST),
    }
    .map(|()| ControlReply {
        status: StatusCode::NO_CONTENT.as_u16(),
        value: serde_json::value::RawValue::NULL.to_owned(),
    })
    .map_err(http_error)
}

#[derive(Deserialize)]
struct AgentSettings {
    agent_id: Option<String>,
    #[serde(default)]
    labels: Vec<String>,
    slot_limit: u32,
}

pub(crate) async fn admin(
    backend: &JournalBackend,
    method: Method,
    params: Value,
) -> Result<Value, ErrorObjectOwned> {
    let manager = backend.workflow_dispatcher().await.map_err(rpc_error)?;
    let required = |field: &str| {
        params[field]
            .as_str()
            .ok_or_else(|| crate::invalid(format!("{field} required")))
    };
    let agent_id = || required("agent_id");
    let response = match method {
        Method::AgentsList => json!({"agents": manager.list().await.map_err(rpc_error)?,
            "restore_holds": manager.restore_holds().await.map_err(rpc_error)?}),
        Method::AgentsConfirmRestore => {
            manager
                .confirm_restore(backend, required("run_id")?, required("review_id")?)
                .await
                .map_err(rpc_error)?;
            json!({"released":true})
        }
        Method::AgentsOperations => {
            json!({"operations": manager.pending_operations().await.map_err(rpc_error)?})
        }
        Method::AgentsDecideOperation => {
            let allow = params["allow"]
                .as_bool()
                .ok_or_else(|| crate::invalid("allow required"))?;
            manager
                .decide_operation(
                    required("assignment_id")?,
                    required("operation_id")?,
                    required("fingerprint")?,
                    allow,
                )
                .await
                .map_err(rpc_error)?;
            json!({"decided":true})
        }
        Method::AgentsInvite => {
            let settings: AgentSettings = serde_json::from_value(params).map_err(crate::invalid)?;
            let invitation = manager
                .invite(
                    settings.agent_id.as_deref(),
                    settings.labels,
                    settings.slot_limit,
                )
                .await
                .map_err(rpc_error)?;
            json!(invitation)
        }
        Method::AgentsConfigure => {
            let id = agent_id()?.to_owned();
            let settings: AgentSettings = serde_json::from_value(params).map_err(crate::invalid)?;
            manager
                .configure(&id, settings.labels, settings.slot_limit)
                .await
                .map_err(rpc_error)?;
            json!({"agent_id": id})
        }
        Method::AgentsRotate => json!(manager.rotate(agent_id()?).await.map_err(rpc_error)?),
        Method::AgentsOffline => {
            let id = agent_id()?;
            let workflow = params["workflow_id"]
                .as_str()
                .ok_or_else(|| crate::invalid("workflow_id required"))?;
            let seconds = params["seconds"]
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| crate::invalid("seconds required"))?;
            manager
                .set_offline_policy(id, workflow, seconds)
                .await
                .map_err(rpc_error)?;
            json!({"agent_id":id,"workflow_id":workflow,"seconds":seconds})
        }
        Method::AgentsPermission => {
            let id = agent_id()?;
            let workflow = params["workflow_id"]
                .as_str()
                .ok_or_else(|| crate::invalid("workflow_id required"))?;
            let allow = params["allow"]
                .as_bool()
                .ok_or_else(|| crate::invalid("allow required"))?;
            manager
                .set_execution_policy(id, workflow, allow)
                .await
                .map_err(rpc_error)?;
            json!({"agent_id":id,"workflow_id":workflow,"allow":allow})
        }
        Method::AgentsDrain | Method::AgentsResume | Method::AgentsRemove => {
            let state = match method {
                Method::AgentsDrain => AgentState::Draining,
                Method::AgentsResume => AgentState::Active,
                _ => AgentState::Removed,
            };
            let id = agent_id()?;
            let force = params["force"].as_bool().unwrap_or(false);
            let grace_seconds = params["grace_seconds"]
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .unwrap_or(300);
            manager
                .set_state(id, state, force, grace_seconds)
                .await
                .map_err(rpc_error)?;
            json!({"agent_id": id, "state": state})
        }
        _ => return Err(crate::invalid("invalid workflow agent operation")),
    };
    Ok(response)
}

fn http_error(error: DispatchError) -> StatusCode {
    match error {
        DispatchError::Unauthorized | DispatchError::NotFound => StatusCode::UNAUTHORIZED,
        DispatchError::Invalid(_) => StatusCode::BAD_REQUEST,
        DispatchError::Conflict(_) => StatusCode::CONFLICT,
        DispatchError::ApprovalPending => StatusCode::CONFLICT,
        DispatchError::Journal(flow_backend::journal::JournalError::Journal(
            flow_facts::Error::Forbidden(_),
        )) => StatusCode::FORBIDDEN,
        DispatchError::Journal(flow_backend::journal::JournalError::Journal(
            flow_facts::Error::Invalid(_),
        )) => StatusCode::BAD_REQUEST,
        _ => {
            tracing::error!(%error, "workflow agent control request failed");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

fn rpc_error(error: DispatchError) -> ErrorObjectOwned {
    let code = match http_error_status(&error) {
        StatusCode::UNAUTHORIZED => -32001,
        StatusCode::NOT_FOUND => -32011,
        StatusCode::BAD_REQUEST => -32602,
        StatusCode::CONFLICT => -32012,
        _ => {
            tracing::error!(%error, "workflow agent administration failed");
            return ErrorObjectOwned::owned(
                -32603,
                "workflow agent administration failed",
                None::<()>,
            );
        }
    };
    ErrorObjectOwned::owned(code, error.to_string(), None::<()>)
}

fn http_error_status(error: &DispatchError) -> StatusCode {
    match error {
        DispatchError::NotFound => StatusCode::NOT_FOUND,
        DispatchError::Unauthorized => StatusCode::UNAUTHORIZED,
        DispatchError::Invalid(_) => StatusCode::BAD_REQUEST,
        DispatchError::Conflict(_) => StatusCode::CONFLICT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
