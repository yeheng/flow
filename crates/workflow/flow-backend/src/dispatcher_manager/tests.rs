use super::*;
use serde_json::json;
use std::sync::Arc;

pub(super) async fn offered_run(root: &Path) -> (Arc<JournalBackend>, AgentReport, RunBundle) {
    let definition = json!({
        "semantics": 2,
        "runs_on": {"tags": ["pool:build"]},
        "nodes": [{"id":"s","type":"start"}, {"id":"e","type":"end"}],
        "edges": [{"from":"s","to":"e"}]
    });
    offered_definition(root, definition).await
}

async fn offered_definition(
    root: &Path,
    definition: serde_json::Value,
) -> (Arc<JournalBackend>, AgentReport, RunBundle) {
    let backend = JournalBackend::open(root, Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    let report = AgentReport {
        runtime: flow_dispatcher::execution_protocol::contract::RUNTIME_ID.into(),
        slots: 1,
        tags: vec![],
        custom_nodes: vec![],
    };
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    for (name, credential) in [("agent-a", &a), ("agent-b", &b)] {
        let invite = manager
            .invite(Some(name), vec!["pool:build".into()], 1)
            .await
            .unwrap();
        manager
            .enroll(
                &invite.enrollment_token,
                Enrollment {
                    agent_id: name.into(),
                    credential: credential.clone(),
                },
            )
            .await
            .unwrap();
        manager.report(credential, report.clone()).await.unwrap();
    }
    let receipt = backend.workflow_create("rejection", None).await.unwrap();
    let workflow = receipt.result["workflow_id"].as_str().unwrap();
    backend
        .workflow_update(workflow, definition, None)
        .await
        .unwrap();
    backend.workflow_publish(workflow, 1, None).await.unwrap();
    manager
        .set_execution_policy("agent-b", workflow, true)
        .await
        .unwrap();
    let receipt = backend
        .run_start(workflow, None, json!(null), "manual", None, None)
        .await
        .unwrap();
    let run = receipt.result["run_id"].as_str().unwrap();
    assert!(manager.pickup(&backend, &a).await.unwrap().is_none());
    manager
        .set_execution_policy("agent-a", workflow, true)
        .await
        .unwrap();
    let offered = manager.pickup(&backend, &a).await.unwrap().unwrap();
    assert_eq!(offered.run.run_id, run);

    (backend, report, offered)
}

#[tokio::test]
async fn failed_reassignment_keeps_owner_and_command_ack_until_retry() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offered) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let run = &offered.run.run_id;
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    manager
        .acknowledge(&a, &offered.assignment_id)
        .await
        .unwrap();
    backend
        .run_cancel(run, Some("cancel-before-transfer"))
        .await
        .unwrap();
    let command = manager.commands(&a).await.unwrap().remove(0);
    manager
        .acknowledge_command(&a, &command.command_id, None)
        .await
        .unwrap();
    manager
        .set_execution_policy("agent-a", &offered.run.workflow_id, false)
        .await
        .unwrap();

    // A runner can sync the local import before receiving its first lease.
    for statement in [
        "INSERT INTO workflow_run_progress (assignment_id,run_id,sequence,body) VALUES (?,?,2,'{}')",
        "INSERT INTO workflow_fact_pages (assignment_id,run_id,from_lsn,from_index,next_lsn,next_index,body)
             VALUES (?,?,1,0,2,0,'{}')",
    ] {
        sqlx::query(statement).bind(&offered.assignment_id).bind(run)
            .execute(&manager.pool).await.unwrap();
    }

    // Exercise both a failed INSERT and a lost eligibility check (zero rows).
    for (abort, statement) in [
        (
            true,
            "CREATE TRIGGER block_transfer BEFORE INSERT ON workflow_assignments
                       BEGIN SELECT RAISE(ABORT, 'forced assignment failure'); END",
        ),
        (
            false,
            "CREATE TRIGGER block_transfer BEFORE INSERT ON workflow_assignments
                       BEGIN SELECT RAISE(IGNORE); END",
        ),
    ] {
        sqlx::query(statement).execute(&manager.pool).await.unwrap();
        let result = manager.pickup(&backend, &b).await;
        if abort {
            assert!(matches!(result, Err(DispatchError::Storage(_))));
        } else {
            assert!(result.unwrap().is_none());
        }
        let state: (String, i64, bool) = sqlx::query_as(
            "SELECT a.assignment_id,c.acknowledged,
                    EXISTS(SELECT 1 FROM workflow_assignment_rejections WHERE run_id = a.run_id)
             FROM workflow_assignments a JOIN workflow_commands c ON c.root_run_id = a.run_id
             JOIN workflow_run_progress p ON p.assignment_id = a.assignment_id
             JOIN workflow_fact_pages f ON f.assignment_id = a.assignment_id
             WHERE c.command_id = ? AND p.sequence = 2 AND f.next_lsn = 2",
        )
        .bind(&command.command_id)
        .fetch_one(&manager.pool)
        .await
        .unwrap();
        assert_eq!(state, (offered.assignment_id.clone(), 1, false));
        sqlx::query("DROP TRIGGER block_transfer")
            .execute(&manager.pool)
            .await
            .unwrap();
    }

    let moved = manager.pickup(&backend, &b).await.unwrap().unwrap();
    manager.acknowledge(&b, &moved.assignment_id).await.unwrap();
    let commands = manager.commands(&b).await.unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].command_id, command.command_id);
    backend.close().await.unwrap();
}

#[tokio::test]
async fn rejected_offer_releases_owner_and_preserves_pending_commands() {
    let root = tempfile::tempdir().unwrap();
    let (backend, report, offered) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let run = offered.run.run_id.as_str();
    let workflow = &offered.run.workflow_id;
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    let queued = backend
        .run_cancel(run, Some("cancel-pending"))
        .await
        .unwrap();
    assert_eq!(queued.result["status"], "queued");
    assert!(matches!(
        manager
            .reject(&backend, &b, &offered.assignment_id, &report)
            .await,
        Err(DispatchError::Unauthorized)
    ));
    let mut stale = report.clone();
    stale.slots = 2;
    assert!(matches!(
        manager
            .reject(&backend, &a, &offered.assignment_id, &stale)
            .await,
        Err(DispatchError::Unauthorized)
    ));
    manager
        .reject(&backend, &a, &offered.assignment_id, &report)
        .await
        .unwrap();
    assert!(manager.pickup(&backend, &a).await.unwrap().is_none());
    assert!(manager
        .acknowledge(&a, &offered.assignment_id)
        .await
        .is_err());

    let assigned = manager.pickup(&backend, &b).await.unwrap().unwrap();
    assert_eq!(assigned.run.run_id, run);
    assert_ne!(assigned.assignment_id, offered.assignment_id);
    manager
        .acknowledge(&b, &assigned.assignment_id)
        .await
        .unwrap();
    assert!(manager
        .reject(&backend, &b, &assigned.assignment_id, &report)
        .await
        .is_err());
    assert!(manager.commands(&a).await.unwrap().is_empty());
    let commands = manager.commands(&b).await.unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].run_id, run);
    assert_eq!(
        commands[0].command,
        crate::workflow_run::AgentRunCommand::Cancel
    );
    let trigger = crate::workflow_run::TriggerAuthorization {
        assignment_id: assigned.assignment_id,
        run_id: run.into(),
        path: vec![],
    };
    assert!(matches!(
        manager.authorize(&backend, &b, &trigger).await,
        Err(DispatchError::Conflict(_))
    ));
    manager
        .acknowledge_command(&b, &commands[0].command_id, None)
        .await
        .unwrap();

    // A revoked owner without a trigger or signed grant is safe to reclaim.
    manager
        .set_execution_policy("agent-b", workflow, false)
        .await
        .unwrap();
    manager.report(&a, stale).await.unwrap();
    let moved = manager.pickup(&backend, &a).await.unwrap().unwrap();
    assert_eq!(moved.run.run_id, run);
    assert!(manager
        .assigned_run(&b, &trigger.assignment_id)
        .await
        .is_err());
    manager.acknowledge(&a, &moved.assignment_id).await.unwrap();
    let replayed = manager.commands(&a).await.unwrap();
    assert_eq!(replayed[0].command_id, commands[0].command_id);
    backend.close().await.unwrap();
}

/// Runner 停在等人裁决时，Master 的时间线要给出状态、节点和操作号——
/// 人工裁决需要这三样，而 Master 自己没有这个 Run 的节点事实。
#[tokio::test]
async fn timeline_shows_what_the_runner_waits_for() {
    use crate::workflow_run::{AgentNodeProgress, AgentRunProgress, TriggerAuthorization};
    use flow_domain::journal_state::NodeStatus;

    let root = tempfile::tempdir().unwrap();
    let (backend, _, offered) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let run = offered.run.run_id.clone();
    let a = "a".repeat(64);
    manager
        .acknowledge(&a, &offered.assignment_id)
        .await
        .unwrap();
    let view = crate::journal_views::timeline(&backend, &run)
        .await
        .unwrap();
    assert_eq!(view["status"], "running");
    assert_eq!(view["nodes"][0]["state"], "pending");

    let node = |id: &str, status, operation: Option<&str>| AgentNodeProgress {
        node_id: id.into(),
        status,
        dispatch_id: "d".into(),
        operation_id: operation.map(str::to_owned),
    };
    let mut report = AgentRunProgress {
        trigger: TriggerAuthorization {
            assignment_id: offered.assignment_id.clone(),
            run_id: run.clone(),
            path: vec![],
        },
        run_seq: 5,
        status: flow_dto::RunStatus::AwaitingResume,
        nodes: vec![
            node("s", NodeStatus::Succeeded, None),
            node("e", NodeStatus::Waiting, Some("op")),
        ],
    };
    manager
        .progress(&backend, &a, report.clone())
        .await
        .unwrap();
    let view = crate::journal_views::timeline(&backend, &run)
        .await
        .unwrap();
    assert_eq!(view["status"], "awaiting_resume");
    assert_eq!(view["nodes"][0]["state"], "completed");
    assert_eq!(view["nodes"][1]["wait"]["kind"], "uncertain");
    assert_eq!(view["nodes"][1]["operation_id"], "op");

    // 裁决后继续执行：不再提示裁决。
    report.run_seq = 6;
    report.status = flow_dto::RunStatus::Running;
    report.nodes[1] = node("e", NodeStatus::Running, Some("op"));
    manager.progress(&backend, &a, report).await.unwrap();
    let view = crate::journal_views::timeline(&backend, &run)
        .await
        .unwrap();
    assert_eq!(view["status"], "running");
    assert!(view["nodes"][1]["wait"].is_null());
    backend.close().await.unwrap();
}

/// 续租和等批准都没有新事实，不写库：否则刷盘次数随在飞 Run 数增长。
/// 心跳仍然每次落盘，Master 丢了卷会先在这里失败。
#[tokio::test]
async fn renewals_and_approval_waits_do_not_write() {
    const URL: &str = "http://127.0.0.1:1/fixture";
    let root = tempfile::tempdir().unwrap();
    let (backend, report, offered) = offered_definition(
        root.path(),
        json!({
            "semantics": 2,
            "runs_on": {"tags": ["pool:build"]},
            "nodes": [{"id":"s","type":"start"},
                {"id":"n","type":"http_call","params":{"url":URL}}, {"id":"e","type":"end"}],
            "edges": [{"from":"s","to":"n"}, {"from":"n","to":"e"}],
            "permissions": {"version": 1, "mode": "execute", "allow": [
                {"id":"net","action":"net","methods":["GET"],"url_prefix":URL,"approval":"ask"}
            ]}
        }),
    )
    .await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    // 另一个连接上的 data_version 只在别人提交了改动后才变。
    let observer = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new().filename(
                root.path()
                    .join(flow_journal::maintenance::WORKFLOW_DISPATCH_DATABASE),
            ),
        )
        .await
        .unwrap();
    let version = || async {
        sqlx::query_scalar::<_, i64>("PRAGMA data_version")
            .fetch_one(&observer)
            .await
            .unwrap()
    };

    let credential = "a".repeat(64);
    manager
        .acknowledge(&credential, &offered.assignment_id)
        .await
        .unwrap();
    let operation = crate::workflow_run::AgentOperation {
        trigger: crate::workflow_run::TriggerAuthorization {
            assignment_id: offered.assignment_id.clone(),
            run_id: offered.run.run_id.clone(),
            path: vec![],
        },
        node_id: "n".into(),
        dispatch_id: "dispatch".into(),
        operation_id: "operation".into(),
        request: json!({"method":"GET","url":URL}),
    };
    let ask = || async {
        manager
            .authorize(&backend, &credential, &operation.trigger)
            .await
            .unwrap();
        manager
            .authorize_operation(&backend, &credential, &operation)
            .await
    };
    assert!(matches!(ask().await, Err(DispatchError::ApprovalPending)));
    let settled = version().await;
    for _ in 0..3 {
        assert!(matches!(ask().await, Err(DispatchError::ApprovalPending)));
    }
    assert_eq!(version().await, settled, "waiting must not write");

    manager.report(&credential, report).await.unwrap();
    assert_ne!(version().await, settled, "a heartbeat must reach the disk");

    let pending = manager.pending_operations().await.unwrap();
    manager
        .decide_operation(
            &offered.assignment_id,
            "operation",
            pending[0]["fingerprint"].as_str().unwrap(),
            true,
        )
        .await
        .unwrap();
    let approved = version().await;
    assert!(ask().await.is_ok());
    assert_eq!(version().await, approved, "a repeated grant must not write");

    let mut expired = operation;
    expired.operation_id = "expired".into();
    assert!(matches!(
        manager
            .authorize_operation(&backend, &credential, &expired)
            .await,
        Err(DispatchError::ApprovalPending)
    ));
    let pending = manager.pending_operations().await.unwrap();
    sqlx::query("UPDATE workflow_operation_grants SET deadline_ms=1 WHERE operation_id='expired'")
        .execute(&manager.pool)
        .await
        .unwrap();
    assert!(manager.pending_operations().await.unwrap().is_empty());
    assert!(manager
        .decide_operation(
            &offered.assignment_id,
            "expired",
            pending[0]["fingerprint"].as_str().unwrap(),
            true
        )
        .await
        .is_err());
    assert!(matches!(
        manager
            .authorize_operation(&backend, &credential, &expired)
            .await,
        Err(DispatchError::Unauthorized)
    ));
    backend.close().await.unwrap();
}

#[tokio::test]
async fn workflow_agent_assignment_needs_explicit_permission_and_offline_grant_is_bound() {
    let root = tempfile::tempdir().unwrap();
    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    let invitation = manager
        .invite(Some("agent-a"), vec!["pool:build".into()], 2)
        .await
        .unwrap();
    let credential = "a".repeat(64);
    for _ in 0..2 {
        manager
            .enroll(
                &invitation.enrollment_token,
                Enrollment {
                    agent_id: invitation.agent_id.clone(),
                    credential: credential.clone(),
                },
            )
            .await
            .unwrap();
    }
    assert!(matches!(
        manager
            .enroll(
                &invitation.enrollment_token,
                Enrollment {
                    agent_id: invitation.agent_id,
                    credential: "b".repeat(64),
                }
            )
            .await,
        Err(DispatchError::Unauthorized)
    ));
    manager
        .report(
            &credential,
            AgentReport {
                runtime: flow_dispatcher::execution_protocol::contract::RUNTIME_ID.into(),
                slots: 1,
                tags: vec!["os:linux".into()],
                custom_nodes: Vec::new(),
            },
        )
        .await
        .unwrap();

    let receipt = backend.workflow_create("managed", None).await.unwrap();
    let workflow = receipt.result["workflow_id"].as_str().unwrap();
    backend
        .workflow_update(
            workflow,
            json!({
                "semantics": 2,
                "runs_on": {"tags": ["pool:build", "os:linux"]},
                "nodes": [{"id":"s","type":"start"}, {"id":"e","type":"end"}],
                "edges": [{"from":"s","to":"e"}]
            }),
            None,
        )
        .await
        .unwrap();
    backend.workflow_publish(workflow, 1, None).await.unwrap();

    let start = || async {
        backend
            .run_start(workflow, None, json!(null), "manual", None, None)
            .await
            .unwrap()
            .result["run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let run = start().await;
    assert!(manager
        .pickup(&backend, &credential)
        .await
        .unwrap()
        .is_none());
    manager
        .set_execution_policy("agent-a", workflow, true)
        .await
        .unwrap();
    let bundle = manager
        .pickup(&backend, &credential)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bundle.run.run_id, run);
    assert!(bundle
        .run
        .execution
        .as_ref()
        .unwrap()
        .offline_grant
        .is_none());
    assert_eq!(
        manager
            .pickup(&backend, &credential)
            .await
            .unwrap()
            .unwrap()
            .assignment_id,
        bundle.assignment_id
    );
    manager
        .acknowledge(&credential, &bundle.assignment_id)
        .await
        .unwrap();
    let trigger = crate::workflow_run::TriggerAuthorization {
        assignment_id: bundle.assignment_id,
        run_id: run,
        path: Vec::new(),
    };
    manager
        .set_execution_policy("agent-a", workflow, false)
        .await
        .unwrap();
    assert!(matches!(
        manager.authorize(&backend, &credential, &trigger).await,
        Err(DispatchError::Unauthorized)
    ));
    manager
        .set_execution_policy("agent-a", workflow, true)
        .await
        .unwrap();
    manager
        .set_offline_policy("agent-a", workflow, 60)
        .await
        .unwrap();
    manager
        .authorize(&backend, &credential, &trigger)
        .await
        .unwrap();
    manager
        .set_state("agent-a", AgentState::Draining, false, 0)
        .await
        .unwrap();
    assert!(matches!(
        manager.authorize(&backend, &credential, &trigger).await,
        Err(DispatchError::Unauthorized)
    ));
    manager
        .set_state("agent-a", AgentState::Active, false, 0)
        .await
        .unwrap();
    manager
        .authorize(&backend, &credential, &trigger)
        .await
        .unwrap();
    assert!(manager
        .pickup(&backend, &credential)
        .await
        .unwrap()
        .is_none());
    manager
        .finish(
            &backend,
            &credential,
            crate::workflow_run::AgentRunResult {
                assignment_id: trigger.assignment_id,
                status: flow_dto::RunStatus::Cancelled,
                output: None,
                error: None,
            },
        )
        .await
        .unwrap();

    let second = start().await;
    let mut signed = manager
        .pickup(&backend, &credential)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(signed.run.run_id, second);
    assert!(signed
        .run
        .execution
        .as_ref()
        .unwrap()
        .offline_grant
        .is_some());
    signed.verify_offline_grant("agent-a").unwrap();
    assert!(signed.verify_offline_grant("agent-b").is_err());
    signed.run.input = flow_journal::StoredValue::Inline(json!("tampered"));
    assert!(signed.verify_offline_grant("agent-a").is_err());

    assert!(matches!(
        manager
            .set_state("agent-a", AgentState::Removed, false, 0)
            .await,
        Err(DispatchError::Conflict(_))
    ));
    manager
        .set_state("agent-a", AgentState::Removed, true, 0)
        .await
        .unwrap();
    assert!(matches!(
        manager
            .acknowledge(&credential, &signed.assignment_id)
            .await,
        Err(DispatchError::Unauthorized)
    ));
    backend.close().await.unwrap();
}

#[tokio::test]
async fn list_exposes_execution_and_offline_policies_per_agent() {
    let root = tempfile::tempdir().unwrap();
    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    for name in ["agent-a", "agent-b"] {
        manager.invite(Some(name), vec![], 1).await.unwrap();
    }
    manager
        .set_execution_policy("agent-a", "wf-zeta", true)
        .await
        .unwrap();
    manager
        .set_execution_policy("agent-a", "wf-alpha", false)
        .await
        .unwrap();
    manager
        .set_offline_policy("agent-a", "wf-zeta", 90)
        .await
        .unwrap();

    let list = manager.list().await.unwrap();
    let a = list.iter().find(|a| a.agent_id == "agent-a").unwrap();
    // 按 workflow_id 升序回显，allow=false 的显式拒绝也要看得到
    assert_eq!(
        a.execution_policies,
        vec![
            ExecutionPolicyView {
                workflow_id: "wf-alpha".into(),
                allowed: false
            },
            ExecutionPolicyView {
                workflow_id: "wf-zeta".into(),
                allowed: true
            },
        ]
    );
    assert_eq!(
        a.offline_policies,
        vec![OfflinePolicyView {
            workflow_id: "wf-zeta".into(),
            seconds: 90
        }]
    );
    let b = list.iter().find(|a| a.agent_id == "agent-b").unwrap();
    assert!(b.execution_policies.is_empty());
    assert!(b.offline_policies.is_empty());
    backend.close().await.unwrap();
}

#[tokio::test]
async fn pickup_skips_rejected_prefix_and_stops_at_first_match() {
    let root = tempfile::tempdir().unwrap();
    let (backend, report, first) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let credential = "a".repeat(64);
    manager
        .reject(&backend, &credential, &first.assignment_id, &report)
        .await
        .unwrap();
    for _ in 0..3 {
        backend
            .run_start(
                &first.run.workflow_id,
                None,
                json!(null),
                "manual",
                None,
                None,
            )
            .await
            .unwrap();
    }
    let ids = backend.delegation_candidates(|_| true).await;
    assert_eq!(ids.len(), 4);
    assert_eq!(ids[0], first.run.run_id);
    let seen = std::sync::atomic::AtomicUsize::new(0);
    let next = backend
        .next_delegation_candidate(&ids[0], |_| {
            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        })
        .await
        .unwrap();
    assert_eq!(next.run_id, ids[1]);
    assert_eq!(seen.load(std::sync::atomic::Ordering::Relaxed), 1);
    let second = manager
        .pickup(&backend, &credential)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.run.run_id, ids[1]);
    manager
        .reject(&backend, &credential, &second.assignment_id, &report)
        .await
        .unwrap();
    let third = manager
        .pickup(&backend, &credential)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(third.run.run_id, ids[2]);
    backend.close().await.unwrap();
}

#[tokio::test]
async fn quota_changes_block_new_work_but_keep_unacknowledged_offers() {
    let root = tempfile::tempdir().unwrap();
    let (backend, mut report, first) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let credential = "a".repeat(64);
    for _ in 0..2 {
        backend
            .run_start(
                &first.run.workflow_id,
                None,
                json!(null),
                "manual",
                None,
                None,
            )
            .await
            .unwrap();
    }
    let pickup = || manager.pickup(&backend, &credential);
    assert_eq!(
        pickup().await.unwrap().unwrap().assignment_id,
        first.assignment_id
    );
    manager
        .acknowledge(&credential, &first.assignment_id)
        .await
        .unwrap();
    let labels = vec!["pool:build".to_string()];
    manager
        .configure("agent-a", labels.clone(), 3)
        .await
        .unwrap();
    assert!(pickup().await.unwrap().is_none()); // Worker reports only one slot.
    report.slots = 3;
    manager.report(&credential, report.clone()).await.unwrap();
    let second = pickup().await.unwrap().unwrap();
    assert_ne!(second.run.run_id, first.run.run_id);
    manager
        .configure("agent-a", labels.clone(), 1)
        .await
        .unwrap();
    assert_eq!(
        pickup().await.unwrap().unwrap().assignment_id,
        second.assignment_id
    );
    manager
        .acknowledge(&credential, &second.assignment_id)
        .await
        .unwrap();
    assert!(pickup().await.unwrap().is_none());
    assert_eq!(
        manager.outstanding_runs(&credential).await.unwrap().len(),
        2
    );
    manager.configure("agent-a", labels, 3).await.unwrap();
    let third = pickup().await.unwrap().unwrap();
    assert_ne!(third.run.run_id, second.run.run_id);
    assert_ne!(third.run.run_id, first.run.run_id);
    backend.close().await.unwrap();
}
