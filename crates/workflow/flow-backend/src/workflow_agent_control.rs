//! Control messages for agents that own whole workflow runs.

use serde::{Deserialize, Serialize};

pub const CONTROL_PATH: &str = "/workflow-agents/v1";
pub const REPORT_INTERVAL_SECS: u64 = 2;
pub const AGENT_ONLINE_SECS: i64 = 10;

pub use flow_application::delegation::{
    valid_digest, valid_name, valid_tag, AgentReport, CustomNodeOffer,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrollment {
    pub agent_id: String,
    pub credential: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Pending,
    Active,
    Draining,
    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentView {
    pub agent_id: String,
    pub state: AgentState,
    pub labels: Vec<String>,
    pub slot_limit: u32,
    pub report: Option<AgentReport>,
    pub last_seen_ms: Option<i64>,
    pub online: bool,
    /// 已配置的工作流执行策略（按 workflow_id 升序），供管理面回显
    #[serde(default)]
    pub execution_policies: Vec<ExecutionPolicyView>,
    /// 已配置的离线许可（按 workflow_id 升序），供管理面回显
    #[serde(default)]
    pub offline_policies: Vec<OfflinePolicyView>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPolicyView {
    pub workflow_id: String,
    pub allowed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflinePolicyView {
    pub workflow_id: String,
    pub seconds: u32,
}

#[derive(Serialize)]
pub struct AgentInvitation {
    pub agent_id: String,
    pub enrollment_token: String,
    pub expires_at_ms: i64,
}

pub const MAX_CONTROL_BYTES: usize = 32 * 1024 * 1024 + 4096;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlRequest {
    pub method: String,
    pub params: Box<serde_json::value::RawValue>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlReply {
    pub status: u16,
    pub value: Box<serde_json::value::RawValue>,
}

pub struct ControlCall {
    pub request: ControlRequest,
    pub reply: tokio::sync::oneshot::Sender<ControlReply>,
}

#[derive(Clone)]
pub struct ControlClient(tokio::sync::mpsc::Sender<ControlCall>);

impl ControlClient {
    pub fn channel() -> (Self, tokio::sync::mpsc::Receiver<ControlCall>) {
        let (send, receive) = tokio::sync::mpsc::channel(16);
        (Self(send), receive)
    }

    pub async fn call(&self, method: &str, params: &impl Serialize) -> Option<ControlReply> {
        let request = ControlRequest {
            method: method.to_owned(),
            params: serde_json::value::to_raw_value(params).ok()?,
        };
        let (reply, response) = tokio::sync::oneshot::channel();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            self.0.send(ControlCall { request, reply }).await.ok()?;
            response.await.ok()
        })
        .await
        .ok()?
    }
}
