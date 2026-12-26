//! Single invocation, JSON-only nodes. The host owns the process lifetime.
use crate::protocol::{
    envelope::{read_frame, write_frame},
    handshake::{initialize_response, parse_initialize_params},
};
use crate::{
    Capability, Channel, Error, ErrorCode, Frame, FrameKind, InitializeResult, Message, Request,
    Response, PROTOCOL_VERSION,
};
use serde_json::{json, Value};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Serve one `node/invoke` call. The callback receives the expanded node parameters.
/// For resident services and reverse tool calls use the duplex API instead.
pub fn serve_node(
    name: &str,
    invoke: impl FnOnce(Value) -> std::result::Result<Value, String>,
) -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            #[cfg(unix)]
            let mut channel = crate::ipc::channel::from_env()?;
            #[cfg(not(unix))]
            let mut channel = crate::ipc::channel::from_env().await?;
            let first = request(&mut channel).await?;
            let host = parse_initialize_params(&first).map_err(|e| e.message)?;
            host.check_host(&[Capability::MasterPermitV1])?;
            let hello = InitializeResult {
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec![Capability::MasterPermitV1],
                server_info: json!({"name":name}),
                session_token: crate::ipc::env::token_from_env(),
            };
            send(&mut channel, initialize_response(first.id, &hello)).await?;
            let call = request(&mut channel).await?;
            let result = if call.method != "node/invoke" {
                Err(Error::new(
                    ErrorCode::MethodNotFound,
                    "expected node/invoke",
                ))
            } else if let Some(params) = call
                .params
                .and_then(|mut p| p.get_mut("params").map(Value::take))
            {
                invoke(params)
                    .map(|output| json!({"output":output}))
                    .map_err(|message| Error::new(ErrorCode::Application(-32020), message))
            } else {
                Err(Error::new(
                    ErrorCode::InvalidParams,
                    "missing node parameters",
                ))
            };
            let (result, error) = match result {
                Ok(value) => (Some(value), None),
                Err(error) => (None, Some(error)),
            };
            send(
                &mut channel,
                Response {
                    jsonrpc: "2.0",
                    id: call.id,
                    result,
                    error,
                },
            )
            .await
        })
}

async fn request(channel: &mut Channel) -> Result<Request> {
    match read_frame(channel).await?.as_rpc()? {
        Message::Request(request) => Ok(request),
        _ => Err("expected a request".into()),
    }
}

async fn send(channel: &mut Channel, response: Response) -> Result<()> {
    let frame = Frame {
        kind: FrameKind::Rpc,
        payload: Message::Response(response).to_vec()?,
    };
    Ok(write_frame(channel, &frame).await?)
}
