//! 委托执行断线时的派发行为：租约没了只压住下一步，不把操作判成失败或不明。

use super::permission_tests::SCENARIO;
use super::*;
use crate::workflow_agent_control::ControlCall;
use crate::workflow_run::test_support::{answer, DelegatedRunner};
use tokio_util::task::AbortOnDropHandle;

const URL: &str = "http://127.0.0.1:1/fixture";
/// 足够让派发循环走过两轮重试。
const QUIET: Duration = Duration::from_millis(700);

struct Dispatch {
    _root: tempfile::TempDir,
    delegated: DelegatedRunner,
    run_id: String,
    dispatch_id: String,
    /// 执行器 → 派发方。
    executor: mpsc::Sender<FromSession>,
    /// 派发方 → 执行器。
    commands: mpsc::Receiver<ToSession>,
    drive: AbortOnDropHandle<Result<()>>,
}

impl Dispatch {
    async fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let delegated = DelegatedRunner::open(root.path()).await;
        let node = json!({"id":"n","type":"http_call","params":{"url":URL}});
        let run_id = delegated
            .assign(json!({
                "nodes": [{"id":"s","type":"start"}, node, {"id":"e","type":"end"}],
                "edges": [{"from":"s","to":"n"},{"from":"n","to":"e"}],
                "permissions": {"version": 1, "mode": "execute", "allow": [
                    {"id":"net","action":"net","methods":["GET"],"url_prefix":URL,"approval":"auto"},
                    {"id":"write","action":"file_write","path":"fixture.txt","approval":"auto"}
                ]}
            }))
            .await;
        let backend = delegated.backend.clone();
        let attempt = Attempt::begin(backend.clone(), run_id.clone(), "n".into())
            .await
            .unwrap();
        backend
            .internal_for_run(&run_id, |state| {
                let run = &state.runs[&run_id];
                let prepared = Prepared {
                    input: run.input.clone(),
                    predecessors: BTreeMap::new(),
                    params: StoredValue::Inline(json!({"url":URL})),
                    engine_build: "fixture".into(),
                    node_semantics: 2,
                };
                let mut event = crate::journal_commands::node_event(
                    run,
                    "n",
                    EventKind::InputPrepared,
                    json!({"prepared":prepared}),
                    false,
                );
                event.audit_seq = 1;
                Ok((vec![event], ()))
            })
            .await
            .unwrap();
        let dispatch_id = attempt.dispatch_id.clone();
        let mut runner = DispatchRunner::runner(
            attempt,
            serde_json::from_value(node).unwrap(),
            BTreeMap::new(),
            None,
        );
        let (outbound, commands) = mpsc::channel(64);
        let (executor, events) = mpsc::channel(64);
        let mut link = DispatchLink {
            commands: outbound,
            events,
            parking: None,
        };
        let drive =
            AbortOnDropHandle::new(tokio::spawn(async move { runner.drive(&mut link).await }));
        Self {
            _root: root,
            delegated,
            run_id,
            dispatch_id,
            executor,
            commands,
            drive,
        }
    }

    async fn report(&self, message: Message) {
        self.executor
            .send(FromSession::Incoming(Box::new(message)))
            .await
            .unwrap();
    }

    /// 执行器申请一次外部操作。
    async fn request_operation(&self, operation_id: &str) {
        let bytes = serde_json::to_vec(&json!({"method":"GET","url":URL})).unwrap();
        let fingerprint = hex_sha(&bytes);
        let transfer_id = TransferKey::OperationRequest(operation_id.into()).to_wire();
        let dispatch_id = self.dispatch_id.clone();
        let total_bytes = bytes.len() as u64;
        self.report(Message::TransferChunk {
            dispatch_id: dispatch_id.clone(),
            transfer_id: transfer_id.clone(),
            offset: 0,
            bytes,
            digest: fingerprint.clone(),
        })
        .await;
        self.report(Message::InputReady {
            dispatch_id: dispatch_id.clone(),
            transfer_id: transfer_id.clone(),
            total_bytes,
            digest: fingerprint.clone(),
        })
        .await;
        self.report(Message::RequestOperation {
            dispatch_id,
            operation_id: operation_id.into(),
            request_fingerprint: fingerprint,
            command_id: transfer_id.clone(),
            transfer_id,
        })
        .await;
    }

    /// Master 收到的下一次凭据请求。
    async fn credentials_call(&mut self) -> ControlCall {
        let call = tokio::time::timeout(Duration::from_secs(10), self.delegated.master.recv())
            .await
            .expect("master is asked for credentials")
            .unwrap();
        assert_eq!(call.request.method, "credentials");
        call
    }

    /// 发给执行器的下一条裁决，略过输入传输等无关帧。
    async fn verdict(&mut self) -> ToSession {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let command = self.commands.recv().await.expect("dispatch is alive");
                if is_verdict(&command) {
                    return command;
                }
            }
        })
        .await
        .expect("executor receives a verdict")
    }

    /// 静默一段时间：没有新裁决，派发仍在进行，Run 仍是普通的运行中。
    async fn assert_waiting(&mut self) {
        tokio::time::sleep(QUIET).await;
        while let Ok(command) = self.commands.try_recv() {
            assert!(!is_verdict(&command), "nothing is released without a lease");
        }
        assert!(!self.drive.is_finished(), "the dispatch keeps waiting");
        let run = self.run().await;
        assert_eq!(run.status, RunStatus::Running);
        assert_eq!(run.nodes["n"].dispatch_id, self.dispatch_id);
        assert!(run.nodes["n"].attempts[&self.dispatch_id].result.is_none());
    }

    async fn run(&self) -> Run {
        self.delegated
            .backend
            .run_snapshot(&self.run_id)
            .await
            .unwrap()
            .unwrap()
    }
}

fn is_verdict(command: &ToSession) -> bool {
    match command {
        ToSession::Send(message) => matches!(
            **message,
            Message::OperationPermit { .. }
                | Message::OperationDenied { .. }
                | Message::ToolPermissionDecision { .. }
        ),
        ToSession::CancelDispatch(_) | ToSession::Recycle => true,
    }
}

fn permitted(command: ToSession) -> (String, String) {
    let ToSession::Send(message) = command else {
        panic!("expected a permit");
    };
    let Message::OperationPermit {
        operation_id,
        permit_id,
        ..
    } = *message
    else {
        panic!("expected a permit, got {message:?}");
    };
    (operation_id, permit_id)
}

/// 等凭据时断线：不写授权也不判失败；恢复后用原操作号再问，
/// 否则 Master 上按操作号记录的人工批准会作废。
#[tokio::test]
async fn disconnect_while_asking_for_credentials_resumes_the_same_operation() {
    let mut dispatch = Dispatch::start().await;
    let online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    dispatch.request_operation("op").await;
    let interrupted = dispatch.credentials_call().await;
    drop(online);
    dispatch.delegated.disconnect(&dispatch.run_id).await;
    let asked = interrupted.request.params.get().to_owned();
    drop(interrupted);

    dispatch.assert_waiting().await;
    assert!(dispatch.run().await.nodes["n"].operation.is_none());
    assert!(
        dispatch.delegated.master.try_recv().is_err(),
        "no request leaves without a lease"
    );

    let _online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    // 人工批准还没下来（Master 答 202），继续用同一个操作号等。
    let pending = dispatch.credentials_call().await;
    assert_eq!(pending.request.params.get(), asked);
    answer(pending, 202);
    let approved = dispatch.credentials_call().await;
    assert_eq!(approved.request.params.get(), asked);
    answer(approved, 200);
    assert_eq!(permitted(dispatch.verdict().await).0, "op");
}

/// 停机收尾：还没授权的请求压住，不写授权也不发许可，重启后重新派发。
#[tokio::test]
async fn draining_holds_a_new_operation() {
    let mut dispatch = Dispatch::start().await;
    let _online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    dispatch
        .delegated
        .backend
        .drain_execution(Duration::ZERO)
        .await;
    dispatch.request_operation("op").await;
    answer(dispatch.credentials_call().await, 200);
    dispatch.assert_waiting().await;
    assert!(dispatch.run().await.nodes["n"].operation.is_none());
    assert!(
        dispatch.delegated.master.try_recv().is_err(),
        "a held request is not retried while draining"
    );
}

/// 授权已写、许可未发时断线：许可压住，恢复后发出的仍是原许可。停机收尾也一样：
/// 这次操作已经授权，不跑完就得人工裁决。
#[tokio::test]
async fn disconnect_after_authorization_delays_the_same_permit() {
    let _scenario = SCENARIO.lock().await;
    let mut dispatch = Dispatch::start().await;
    // Concurrent dispatches can reach the global checkpoint before this run commits.
    let point = format!("auth_persist:after:{}", dispatch.run_id);
    let gates = fault::register(&[&point]);
    let online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    dispatch.request_operation("op").await;
    answer(dispatch.credentials_call().await, 200);
    tokio::time::timeout(Duration::from_secs(10), fault::wait_reached(&point))
        .await
        .unwrap();
    drop(online);
    dispatch.delegated.disconnect(&dispatch.run_id).await;
    gates[&point].send_replace(false);

    dispatch.assert_waiting().await;
    let authorized = dispatch.run().await.nodes["n"].operation.clone().unwrap();
    assert_eq!(authorized.operation_id, "op");
    dispatch
        .delegated
        .backend
        .drain_execution(Duration::ZERO)
        .await;

    let _online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    answer(dispatch.credentials_call().await, 200);
    assert_eq!(
        permitted(dispatch.verdict().await),
        ("op".into(), authorized.permit_id)
    );
    fault::clear();
}

/// agent 回合中途断线：工具放行压住，回合不受影响。
#[tokio::test]
async fn disconnect_during_a_turn_delays_the_tool_decision() {
    let mut dispatch = Dispatch::start().await;
    let online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    dispatch.request_operation("op").await;
    answer(dispatch.credentials_call().await, 200);
    permitted(dispatch.verdict().await);
    drop(online);
    dispatch.delegated.disconnect(&dispatch.run_id).await;

    dispatch
        .report(Message::ToolPermissionRequest {
            dispatch_id: dispatch.dispatch_id.clone(),
            tool_call_id: "call".into(),
            tool: "write".into(),
            params: json!({"path":"fixture.txt","content":"fixture"}),
            cwd: None,
        })
        .await;
    dispatch.assert_waiting().await;

    let _online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    let ToSession::Send(message) = dispatch.verdict().await else {
        panic!("expected a tool decision");
    };
    assert!(
        matches!(*message, Message::ToolPermissionDecision { allowed: true, ref tool_call_id, .. } if tool_call_id == "call"),
        "{message:?}"
    );
}

/// 断线等待期间取消：立刻通知执行器停下，Run 是已取消而不是失败。
#[tokio::test]
async fn cancellation_ends_the_wait_for_the_master() {
    let mut dispatch = Dispatch::start().await;
    dispatch.request_operation("op").await;
    dispatch.assert_waiting().await;

    dispatch
        .delegated
        .backend
        .run_cancel(&dispatch.run_id, None)
        .await
        .unwrap();
    assert!(matches!(
        dispatch.verdict().await,
        ToSession::CancelDispatch(id) if id == dispatch.dispatch_id
    ));
    dispatch
        .executor
        .send(FromSession::Dead("stopped".into()))
        .await
        .unwrap();
    assert!((&mut dispatch.drive).await.unwrap().is_err());
    assert_eq!(dispatch.run().await.status, RunStatus::Cancelled);
}

/// Master 明确拒绝这次操作时不再等待。
#[tokio::test]
async fn an_explicit_refusal_ends_the_dispatch() {
    let mut dispatch = Dispatch::start().await;
    let _online = dispatch.delegated.stay_online(&dispatch.run_id).await;
    dispatch.request_operation("op").await;
    answer(dispatch.credentials_call().await, 403);
    let error = (&mut dispatch.drive).await.unwrap().unwrap_err();
    assert!(error.to_string().contains("denied"), "{error}");
    assert!(dispatch.run().await.nodes["n"].operation.is_none());
}
