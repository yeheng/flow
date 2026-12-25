//! Master-side credential lookup for a dispatch's frozen environment.

use std::future::Future;

use crate::secrets::{get_secret, ENVIRONMENT_CREDENTIALS};
use flow_config::custom_node_manifest::Widget;
use flow_dispatcher::execution_protocol::message::PermitCredential;
use flow_domain::journal_state::Run;
use serde_json::Value;

use crate::journal::{JournalBackend, JournalError};

pub(super) async fn with_run_scope<T>(
    backend: &JournalBackend,
    run: &Run,
    drive: impl Future<Output = Result<T, JournalError>>,
) -> Result<T, JournalError> {
    if backend.workflow_agent.get().is_some() {
        return drive.await;
    }
    let Some(binding) = run
        .execution
        .as_ref()
        .and_then(|run| run.environment.as_ref())
    else {
        return drive.await;
    };
    let store = backend
        .environments
        .get()
        .ok_or_else(|| flow_journal::Error::Invalid("environment store unavailable".into()))?;
    let credentials = store
        .credentials(binding)
        .map_err(flow_journal::Error::Invalid)?;
    ENVIRONMENT_CREDENTIALS.scope(credentials, drive).await
}

/// 请求引用的密钥，按名取值；只在全部需求获准后调用（I37）。
///
/// 内置节点只经 `credential.secret_ref` 引用，自定义节点经 manifest 声明的 Secret
/// 字段。首次许可、审批后许可与重连后重发都从请求本身推出名字，三条路径因此
/// 不会给出不同的凭据。
///
/// 取不到值的名字不在结果里：由执行器在外呼前判失败，不会不带认证发出去。
pub(super) fn from_request(node_type: &str, request: &Value) -> Vec<PermitCredential> {
    if let Some(name) = request["credential"]["secret_ref"].as_str() {
        return credential(name).into_iter().collect();
    }
    let params = &request["params"];
    let Some(plugin) = crate::custom_node_registry::discover_custom_nodes()
        .into_iter()
        .find(|plugin| {
            plugin
                .manifest
                .ui
                .params_forms
                .iter()
                .any(|form| form.node_type == node_type)
        })
    else {
        return Vec::new();
    };
    plugin
        .manifest
        .ui
        .params_forms
        .iter()
        .filter(|form| form.node_type == node_type)
        .flat_map(|form| form.fields.iter())
        .filter(|field| matches!(field.widget, Widget::Secret))
        .filter_map(|field| params.get(&field.key).and_then(Value::as_str))
        .filter_map(credential)
        .collect()
}

fn credential(name: &str) -> Option<PermitCredential> {
    get_secret(name)
        .filter(|value| !value.is_empty())
        .map(|value| PermitCredential {
            name: name.to_owned(),
            value,
        })
}
