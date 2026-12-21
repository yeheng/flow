//! harness agent 自定义节点包适配层：spawn `flow-harness-node` 子进程并驱动一次回合。
//!
//! 这是执行器与 agent 运行时的**唯一**边界：执行器不再链接任何 agent
//! 运行时代码（原进程内 headless 路径已删），改经 proc-ipc 字节通道 +
//! plugin-proto JSON-RPC 与节点包进程对话（方法层见 agent-plugin crate）。
//! 会话底座（握手/往返/通知泵）在 [`crate::custom_node_session`]，本层只做
//! agent 语义的参数组装与事件转发。
//!
//! 守护的不变量：
//! 1. **错误语义与原内联路径逐条对齐**：装配/环境类失败（二进制缺失、
//!    spawn/握手失败、自定义节点包回 `-32010`）= 确定性失败（Business）；回合
//!    类失败（`-32011`、通道中断）= 不确定失败（Uncertain）。
//! 2. 自定义节点包与执行器同进程组 / 环境白名单 / 凭据只走通道：见
//!    [`crate::custom_node_session`] 模块文档（公共底座统一守护）。
//! 3. **事件只带元信息**：`agent/event` 通知的投影在自定义节点包侧完成（隐私
//!    边界见 agent-plugin crate），本层只转发给进度投影器。

use flow_custom_node_sdk::protocol::jsonrpc::ErrorCode;
use flow_harness_protocol::{
    RunTurnParams, TurnOutcome, TurnPermission, TurnSpec, WireEvent, ASSEMBLY_ERROR,
};

use crate::custom_node_registry::RegisteredCustomNode;
use crate::custom_node_session::{self, CustomNodeSessionError};

/// 反向请求处理结果（`permission/request` → master 裁决 → 回自定义节点包）。
pub(super) type ReverseHandler = std::sync::Arc<
    dyn Fn(
            flow_custom_node_sdk::protocol::jsonrpc::Request,
        )
            -> futures::future::BoxFuture<'static, flow_custom_node_sdk::protocol::jsonrpc::Message>
        + Send
        + Sync,
>;

/// 适配层错误：两类失败的上游处置不同（见模块文档第 1 条）。
#[derive(Debug)]
pub(super) enum HarnessAgentError {
    /// 确定性失败：环境问题（二进制缺失/权限/握手失败/装配失败）。
    /// 重试无意义，按 Business 收口。
    Assembly(String),
    /// 不确定失败：回合中断/失败。按 Uncertain 收口，恢复语义由上层决定。
    Turn(String),
}

impl From<CustomNodeSessionError> for HarnessAgentError {
    fn from(error: CustomNodeSessionError) -> Self {
        match error {
            CustomNodeSessionError::Setup(message) => Self::Assembly(message),
            CustomNodeSessionError::Invoke(message) => Self::Turn(message),
        }
    }
}

/// 一次回合的上下文：调用方只组一个结构，不散参数。
pub(super) struct TurnRequest<'a> {
    pub(super) plugin: &'a RegisteredCustomNode,
    pub(super) config: &'a flow_dto::AgentRunConfig,
    pub(super) prompt: &'a str,
    pub(super) api_key: &'a str,
    pub(super) workdir: &'a std::path::Path,
    pub(super) roots: &'a std::path::Path,
    /// 受管回合的权限（None = legacy 回合）。
    pub(super) permission: Option<TurnPermission>,
    /// 反向请求处理器（permission/request → master）。受管回合必填。
    pub(super) on_request: Option<ReverseHandler>,
}

/// 驱动一次 agent 回合：spawn 自定义节点包 → 握手 → `agent/runTurn` → 事件泵 →
/// 摘要。事件经 `on_event` 实时交给进度投影器。
pub(super) async fn run_agent_turn(
    request: TurnRequest<'_>,
    mut on_event: impl FnMut(WireEvent),
) -> Result<TurnOutcome, HarnessAgentError> {
    let TurnRequest {
        plugin,
        config,
        prompt,
        api_key,
        workdir,
        roots,
        permission,
        on_request,
    } = request;
    let request_permission = permission;
    let mut session =
        custom_node_session::open(plugin, &[flow_custom_node_sdk::Capability::ReverseRequests])
            .await?;

    let params = RunTurnParams {
        spec: TurnSpec {
            base_url: config.base_url.clone(),
            model: config.model.clone(),
            api: config.api.clone(),
            proxy: config.proxy.clone(),
            max_turns: config.max_turns.map(|value| value as usize),
            max_tool_calls_per_turn: config.max_tool_calls_per_turn.map(|value| value as usize),
            max_tokens: config.max_tokens.map(|value| value as usize),
            tool_timeout_secs: config.tool_timeout_secs,
        },
        api_key: api_key.to_string(),
        prompt: prompt.to_string(),
        workdir: workdir.display().to_string(),
        roots: roots.display().to_string(),
        permission: request_permission,
    };
    let reverse = on_request.map(|handler| {
        Box::new(
            move |request: flow_custom_node_sdk::protocol::jsonrpc::Request| {
                let handler = handler.clone();
                Box::pin(async move { handler(request).await })
                    as futures::future::BoxFuture<'static, _>
            },
        )
            as Box<
                dyn FnMut(
                        flow_custom_node_sdk::protocol::jsonrpc::Request,
                    ) -> futures::future::BoxFuture<
                        'static,
                        flow_custom_node_sdk::protocol::jsonrpc::Message,
                    > + Send,
            >
    });
    let outcome = custom_node_session::invoke_with_reverse(
        &mut session,
        &plugin.invoke_method,
        serde_json::to_value(&params).expect("RunTurnParams serializable"),
        |notification| {
            if notification.method == "agent/event" {
                if let Some(event) = notification
                    .params
                    .as_ref()
                    .and_then(|params| serde_json::from_value::<WireEvent>(params.clone()).ok())
                {
                    on_event(event);
                }
            }
        },
        reverse,
    )
    .await;
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(error) => {
            let _ = session.shutdown().await;
            return Err(error.into());
        }
    };
    let _ = session.shutdown().await;
    match outcome.error {
        None => {}
        Some(error) => {
            return Err(match error.code {
                ErrorCode::Application(code) if code == ASSEMBLY_ERROR => {
                    HarnessAgentError::Assembly(error.message)
                }
                _ => HarnessAgentError::Turn(error.message),
            });
        }
    }
    outcome
        .result
        .and_then(|result| serde_json::from_value::<TurnOutcome>(result).ok())
        .map_or_else(
            || {
                Err(HarnessAgentError::Turn(
                    "plugin returned a malformed turn outcome".into(),
                ))
            },
            Ok,
        )
}
