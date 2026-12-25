//! 委托执行的测试夹具：一个真实的 Runner journal，由测试扮演 Master。

use std::{path::Path, sync::Arc};

use tokio::sync::{mpsc, watch};
use tokio_util::task::AbortOnDropHandle;

use super::*;
use crate::workflow_agent_control::{ControlCall, ControlClient, ControlReply};

pub(crate) struct DelegatedRunner {
    pub backend: Arc<JournalBackend>,
    /// Runner 发给 Master 的控制请求；丢弃一条等于答复途中断线。
    pub master: mpsc::Receiver<ControlCall>,
    _control: watch::Sender<Option<ControlClient>>,
}

impl DelegatedRunner {
    pub(crate) async fn open(root: &Path) -> Self {
        let backend = JournalBackend::open(root, Default::default())
            .await
            .unwrap();
        let (client, master) = ControlClient::channel();
        let (control, current) = watch::channel(Some(client));
        backend.enable_workflow_agent(current).unwrap();
        Self {
            backend,
            master,
            _control: control,
        }
    }

    /// 在一个临时 Master 上启动 Run，再把它委托过来。返回 Run ID。
    pub(crate) async fn assign(&self, mut definition: Value) -> String {
        definition["semantics"] = json!(2);
        definition["runs_on"] = json!({"tags": ["pool:test"]});
        let root = tempfile::tempdir().unwrap();
        let master = JournalBackend::open(root.path(), Default::default())
            .await
            .unwrap();
        let created = master.workflow_create("delegated", None).await.unwrap();
        let workflow = created.result["workflow_id"].as_str().unwrap();
        master
            .workflow_update(workflow, definition, None)
            .await
            .unwrap();
        master.workflow_publish(workflow, 1, None).await.unwrap();
        let started = master
            .run_start(workflow, None, json!({}), "manual", None, None)
            .await
            .unwrap();
        let id = started.result["run_id"].as_str().unwrap().to_owned();
        let run = master.run_snapshot(&id).await.unwrap().unwrap();
        let bundle = master
            .export_run_bundle(run, format!("assignment-{id}"))
            .await
            .unwrap();
        self.backend
            .receive_run_bundle(bundle, Some(json!({})))
            .await
            .unwrap();
        master.close().await.unwrap();
        id
    }

    pub(crate) async fn disconnect(&self, run_id: &str) {
        self.backend.agent_lease(run_id, None).await.unwrap();
    }

    /// 像在线的 Runner 一样持续续租，直到返回值被丢弃。
    pub(crate) async fn stay_online(&self, run_id: &str) -> AbortOnDropHandle<()> {
        let backend = self.backend.clone();
        let run_id = run_id.to_owned();
        backend
            .agent_lease(&run_id, Some(ONLINE_LEASE))
            .await
            .unwrap();
        AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                tokio::time::sleep(ONLINE_LEASE / 4).await;
                if backend
                    .agent_lease(&run_id, Some(ONLINE_LEASE))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }))
    }
}

/// 以 Master 的身份答复一次凭据请求。
pub(crate) fn answer(call: ControlCall, status: u16) {
    let _ = call.reply.send(ControlReply {
        status,
        value: serde_json::value::to_raw_value(&Vec::<PermitCredential>::new()).unwrap(),
    });
}
