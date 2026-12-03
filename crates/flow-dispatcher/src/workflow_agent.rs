//! Control messages for agents that own whole workflow runs.

use serde::{Deserialize, Serialize};

pub const CONTROL_PATH: &str = "/workflow-agents/v1";
pub const REPORT_INTERVAL_SECS: u64 = 2;
pub const AGENT_ONLINE_SECS: i64 = 10;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustomNodeOffer {
    pub node_type: String,
    pub package_id: String,
    pub content_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentReport {
    pub runtime: String,
    pub slots: u32,
    pub tags: Vec<String>,
    pub custom_nodes: Vec<CustomNodeOffer>,
}

impl AgentReport {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !valid_name(&self.runtime)
            || !(1..=256).contains(&self.slots)
            || self.tags.len() > 128
            || self.custom_nodes.len() > 256
            || self
                .tags
                .iter()
                .any(|tag| !valid_tag(tag) || !(tag.starts_with("os:") || tag.starts_with("arch:")))
            || self.custom_nodes.iter().any(|node| {
                !valid_name(&node.node_type)
                    || !valid_name(&node.package_id)
                    || !valid_digest(&node.content_hash)
            })
        {
            return Err("invalid workflow agent capability report");
        }
        let mut node_types = std::collections::BTreeSet::new();
        if self
            .custom_nodes
            .iter()
            .any(|node| !node_types.insert(&node.node_type))
        {
            return Err("duplicate custom node in workflow agent capability report");
        }
        Ok(())
    }

    pub fn offered_tags(&self) -> impl Iterator<Item = String> + '_ {
        self.tags.iter().cloned().chain(
            self.custom_nodes
                .iter()
                .map(|node| format!("custom-node:{}", node.package_id)),
        )
    }
}

pub fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn valid_tag(value: &str) -> bool {
    value.len() <= 256
        && value
            .split_once(':')
            .is_some_and(|(key, value)| valid_name(key) && valid_name(value))
}

pub fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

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
