use std::sync::Arc;

use axum::{
    extract::{DefaultBodyLimit, State},
    http::{header, HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use flow_backend::{dispatcher_manager::DispatchError, journal::JournalBackend};
use flow_dispatcher::workflow_agent::{AgentReport, AgentState, Enrollment, CONTROL_PATH};
use flow_rpc_contract::Method;
use jsonrpsee::types::ErrorObjectOwned;
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) fn router(backend: Arc<JournalBackend>) -> Router {
    Router::new().nest(
        CONTROL_PATH,
        Router::new()
            .route("/enroll", post(enroll))
            .route("/report", post(report))
            .route("/pickup", post(pickup))
            .route("/received", post(received))
            .route("/outstanding", post(outstanding))
            .route(
                "/progress",
                post(progress).layer(DefaultBodyLimit::max(1024 * 1024)),
            )
            .route("/fact-cursor", post(fact_cursor))
            .route(
                "/facts",
                post(facts).layer(DefaultBodyLimit::max(9 * 1024 * 1024)),
            )
            .route("/commands", post(commands))
            .route("/command-ack", post(command_ack))
            .route("/authorize", post(authorize))
            .route(
                "/credentials",
                post(credentials).layer(DefaultBodyLimit::max(9 * 1024 * 1024)),
            )
            .route(
                "/finish",
                post(finish).layer(DefaultBodyLimit::max(9 * 1024 * 1024)),
            )
            .with_state(backend),
    )
}

async fn fact_cursor(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(trigger): Json<flow_backend::workflow_run::TriggerAuthorization>,
) -> Result<Json<flow_backend::workflow_run::AgentFactCursor>, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    Ok(Json(
        manager
            .fact_cursor(credential, &trigger)
            .await
            .map_err(http_error)?,
    ))
}

async fn facts(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(batch): Json<flow_backend::workflow_run::AgentFactBatch>,
) -> Result<StatusCode, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .record_facts(&backend, credential, batch)
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn progress(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(progress): Json<flow_backend::workflow_run::AgentRunProgress>,
) -> Result<StatusCode, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .progress(&backend, credential, progress)
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn commands(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
) -> Result<Json<Vec<flow_backend::workflow_run::QueuedRunCommand>>, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    Ok(Json(
        manager.commands(credential).await.map_err(http_error)?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandAck {
    command_id: String,
    error: Option<String>,
}

async fn command_ack(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(message): Json<CommandAck>,
) -> Result<StatusCode, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .acknowledge_command(credential, &message.command_id, message.error.as_deref())
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn credentials(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(command): Json<flow_backend::workflow_run::AgentOperation>,
) -> Result<impl axum::response::IntoResponse, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    let values = manager
        .authorize_operation(&backend, credential, &command)
        .await
        .map_err(http_error)?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(values)))
}

async fn outstanding(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
) -> Result<Json<Vec<String>>, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    Ok(Json(
        manager
            .outstanding_runs(credential)
            .await
            .map_err(http_error)?,
    ))
}

async fn pickup(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
) -> Result<Json<Option<flow_backend::workflow_run::RunBundle>>, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    Ok(Json(
        manager
            .pickup(&backend, credential)
            .await
            .map_err(http_error)?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Received {
    assignment_id: String,
}

async fn received(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(message): Json<Received>,
) -> Result<StatusCode, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .acknowledge(credential, &message.assignment_id)
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn authorize(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(message): Json<flow_backend::workflow_run::TriggerAuthorization>,
) -> Result<StatusCode, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .authorize(&backend, credential, &message)
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn finish(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(result): Json<flow_backend::workflow_run::AgentRunResult>,
) -> Result<StatusCode, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .finish(&backend, credential, result)
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn enroll(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(registration): Json<Enrollment>,
) -> Result<StatusCode, StatusCode> {
    let token = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .enroll(token, registration)
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn report(
    State(backend): State<Arc<JournalBackend>>,
    headers: HeaderMap,
    Json(report): Json<AgentReport>,
) -> Result<StatusCode, StatusCode> {
    let credential = bearer(&headers)?;
    let manager = backend.workflow_dispatcher().await.map_err(http_error)?;
    manager
        .report(credential, report)
        .await
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

fn bearer(headers: &HeaderMap) -> Result<&str, StatusCode> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|token| flow_dispatcher::workflow_agent::valid_digest(token))
        .ok_or(StatusCode::UNAUTHORIZED)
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
    let agent_id = || {
        params["agent_id"]
            .as_str()
            .ok_or_else(|| crate::invalid("agent_id required"))
    };
    let response = match method {
        Method::AgentsList => json!({"agents": manager.list().await.map_err(rpc_error)?}),
        Method::AgentsOperations => {
            json!({"operations": manager.pending_operations().await.map_err(rpc_error)?})
        }
        Method::AgentsDecideOperation => {
            let required = |field: &str| {
                params[field]
                    .as_str()
                    .ok_or_else(|| crate::invalid(format!("{field} required")))
            };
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
