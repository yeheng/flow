//! Crash, recovery, ownership and bounded scheduling regression tests.
use super::tests::offered_run;
use super::*;
use serde_json::json;

#[tokio::test]
async fn delivery_failure_recovers_from_journal_without_client_retry() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offer) = offered_run(root.path()).await;
    let run = &offer.run.run_id;
    let agent = "a".repeat(64);
    let manager = backend.workflow_dispatcher().await.unwrap();
    manager
        .acknowledge(&agent, &offer.assignment_id)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TEMP TRIGGER fail_delivery BEFORE INSERT ON workflow_commands
                     BEGIN SELECT RAISE(ABORT, 'dispatch unavailable'); END",
    )
    .execute(&manager.pool)
    .await
    .unwrap();
    let payload = serde_json::Value::String("x".repeat(100_000));
    let receipt = backend
        .run_signal(run, "s", payload.clone(), Some("retry"))
        .await
        .unwrap();
    assert_eq!(receipt.result["status"], "queued");
    assert!(manager.commands(&agent).await.unwrap().is_empty());
    backend.close().await.unwrap();
    drop(backend);
    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    assert_eq!(
        manager
            .delivery_state(&format!("run.signal:{run}"), "retry")
            .await
            .unwrap(),
        "queued"
    );
    let commands = manager.commands(&agent).await.unwrap();
    assert_eq!(commands.len(), 1);
    assert!(
        matches!(&commands[0].command, crate::workflow_run::AgentRunCommand::Signal {payload: value,..} if value == &payload)
    );
    let duplicate = backend
        .run_signal(run, "s", payload, Some("retry"))
        .await
        .unwrap();
    assert_eq!(duplicate.commit_cursor.lsn, receipt.commit_cursor.lsn);
    assert!(backend
        .run_signal(run, "s", json!(42), Some("retry"))
        .await
        .is_err());
    assert_eq!(manager.commands(&agent).await.unwrap().len(), 1);
    backend.close().await.unwrap();
}

#[tokio::test]
async fn abrupt_exit_recovers_unprojected_command_and_preserves_receipt() {
    const CHILD_ROOT: &str = "FLOW_TEST_DELIVERY_CRASH_ROOT";
    let agent = "a".repeat(64);
    if let Some(path) = std::env::var_os(CHILD_ROOT) {
        let root = Path::new(&path);
        let (backend, _, offer) = offered_run(root).await;
        let manager = backend.workflow_dispatcher().await.unwrap();
        manager
            .acknowledge(&agent, &offer.assignment_id)
            .await
            .unwrap();
        // Fail the cursor update *after* INSERT. Both must roll back.
        sqlx::query(
            "CREATE TEMP TRIGGER stop_cursor BEFORE UPDATE ON workflow_delivery_cursor
                BEGIN SELECT RAISE(ABORT, 'cursor unavailable'); END",
        )
        .execute(&manager.pool)
        .await
        .unwrap();
        let run = offer.run.run_id;
        let receipt = backend.run_cancel(&run, Some("abrupt")).await.unwrap();
        assert!(manager.commands(&agent).await.unwrap().is_empty());
        std::fs::write(
            root.join("expected.json"),
            serde_json::to_vec(&(run, receipt.commit_cursor.lsn)).unwrap(),
        )
        .unwrap();
        // Bypass every Drop and backend.close(), as in a killed Master.
        std::process::exit(73);
    }
    let root = tempfile::tempdir().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","dispatcher_manager::delivery_tests::abrupt_exit_recovers_unprojected_command_and_preserves_receipt"])
            .env(CHILD_ROOT,root.path()).output().unwrap();
    assert_eq!(child.status.code(), Some(73), "{child:?}");
    let (run, lsn): (String, u64) =
        serde_json::from_slice(&std::fs::read(root.path().join("expected.json")).unwrap()).unwrap();
    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let receipt = backend
        .command_status(&format!("run.cancel:{run}"), "abrupt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.commit_cursor.lsn, lsn);
    let manager = backend.workflow_dispatcher().await.unwrap();
    let commands = manager.commands(&agent).await.unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].run_id, run);
    assert_eq!(
        commands[0].command,
        crate::workflow_run::AgentRunCommand::Cancel
    );
    backend.close().await.unwrap();
    drop(backend);
    let report = crate::projection_check::check(root.path()).await.unwrap();
    assert!(report.mismatches.is_empty(), "{report:?}");
}

#[tokio::test]
async fn first_lease_waits_for_signal_but_renewal_only_waits_for_cancel() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offer) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let agent = "a".repeat(64);
    let trigger = crate::workflow_run::TriggerAuthorization {
        assignment_id: offer.assignment_id,
        run_id: offer.run.run_id,
        path: vec![],
    };
    manager
        .acknowledge(&agent, &trigger.assignment_id)
        .await
        .unwrap();
    backend
        .run_signal(&trigger.run_id, "s", json!(1), Some("before"))
        .await
        .unwrap();
    assert!(matches!(
        manager.authorize(&backend, &agent, &trigger).await,
        Err(DispatchError::Conflict(
            "workflow commands pending delivery"
        ))
    ));
    let first = manager.commands(&agent).await.unwrap().remove(0);
    manager
        .acknowledge_command(&agent, &first.command_id, None)
        .await
        .unwrap();
    manager.authorize(&backend, &agent, &trigger).await.unwrap();
    backend
        .run_signal(&trigger.run_id, "s", json!(2), Some("after"))
        .await
        .unwrap();
    assert_eq!(manager.commands(&agent).await.unwrap().len(), 1);
    manager.authorize(&backend, &agent, &trigger).await.unwrap();
    backend
        .run_cancel(&trigger.run_id, Some("cancel"))
        .await
        .unwrap();
    assert!(matches!(
        manager.authorize(&backend, &agent, &trigger).await,
        Err(DispatchError::Conflict(
            "workflow commands pending delivery"
        ))
    ));
    backend.close().await.unwrap();
}

#[tokio::test]
async fn pending_cancel_blocks_lease_and_recovers_in_order_without_restart() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offer) = offered_run(root.path()).await;
    let run = &offer.run.run_id;
    let agent = "a".repeat(64);
    let manager = backend.workflow_dispatcher().await.unwrap();
    manager
        .acknowledge(&agent, &offer.assignment_id)
        .await
        .unwrap();
    let trigger = crate::workflow_run::TriggerAuthorization {
        assignment_id: offer.assignment_id,
        run_id: run.clone(),
        path: vec![],
    };
    manager.authorize(&backend, &agent, &trigger).await.unwrap();
    sqlx::query(
        "CREATE TEMP TRIGGER fail_delivery BEFORE INSERT ON workflow_commands
                     BEGIN SELECT RAISE(ABORT, 'dispatch unavailable'); END",
    )
    .execute(&manager.pool)
    .await
    .unwrap();
    backend
        .run_signal(run, "s", json!(1), Some("one"))
        .await
        .unwrap();
    backend.run_cancel(run, Some("two")).await.unwrap();
    let scope = format!("run.cancel:{run}");
    assert_eq!(
        manager.delivery_state(&scope, "two").await.unwrap(),
        "pending_projection"
    );
    assert!(manager.authorize(&backend, &agent, &trigger).await.is_err());
    sqlx::query("DROP TRIGGER fail_delivery")
        .execute(&manager.pool)
        .await
        .unwrap();
    backend.reconcile_delivery().await.unwrap();
    let commands = manager.commands(&agent).await.unwrap();
    assert_eq!(commands.len(), 2);
    assert!(matches!(
        commands[0].command,
        crate::workflow_run::AgentRunCommand::Signal { .. }
    ));
    assert_eq!(
        commands[1].command,
        crate::workflow_run::AgentRunCommand::Cancel
    );
    assert!(matches!(
        manager.authorize(&backend, &agent, &trigger).await,
        Err(DispatchError::Conflict(_))
    ));
    manager
        .acknowledge_command(&agent, &commands[1].command_id, Some("storage unavailable"))
        .await
        .unwrap();
    assert_eq!(manager.commands(&agent).await.unwrap().len(), 2);
    assert!(manager.authorize(&backend, &agent, &trigger).await.is_err());
    manager
        .acknowledge_command(&agent, &commands[1].command_id, None)
        .await
        .unwrap();
    assert_eq!(
        manager.delivery_state(&scope, "two").await.unwrap(),
        "acknowledged"
    );
    // A rolled back projection cursor must not reset an ACK.
    sqlx::query("UPDATE workflow_delivery_cursor SET lsn='0'")
        .execute(&manager.pool)
        .await
        .unwrap();
    manager
        .delivery_dirty
        .store(true, std::sync::atomic::Ordering::Relaxed);
    backend.reconcile_delivery().await.unwrap();
    assert_eq!(manager.commands(&agent).await.unwrap().len(), 1);
    assert_eq!(
        manager.delivery_state(&scope, "two").await.unwrap(),
        "acknowledged"
    );
    backend.close().await.unwrap();
}

#[tokio::test]
async fn rejection_then_local_terminal_closes_orphan_commands() {
    let root = tempfile::tempdir().unwrap();
    let (backend, report, offer) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let run = &offer.run.run_id;
    backend
        .run_signal(run, "s", json!(1), Some("orphan"))
        .await
        .unwrap();
    manager
        .reject(&backend, &"a".repeat(64), &offer.assignment_id, &report)
        .await
        .unwrap();
    assert_eq!(
        backend.diagnostics().await["workflow_delivery"]["pending_commands"],
        1
    );
    backend.run_cancel(run, Some("local")).await.unwrap();
    backend.reconcile_delivery().await.unwrap();
    assert_eq!(
        manager
            .delivery_state(&format!("run.signal:{run}"), "orphan")
            .await
            .unwrap(),
        "unconfirmed"
    );
    assert!(backend.pending_agent_runs().await.is_empty());
    backend.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_pickups_after_restart_have_one_owner() {
    let root = tempfile::tempdir().unwrap();
    let (backend, mut report, offer) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    manager
        .reject(&backend, &a, &offer.assignment_id, &report)
        .await
        .unwrap();
    backend.close().await.unwrap();
    drop(backend);
    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    report.slots = 2;
    manager.report(&a, report.clone()).await.unwrap();
    manager.report(&b, report).await.unwrap();
    let (first, second) = tokio::join!(manager.pickup(&backend, &a), manager.pickup(&backend, &b));
    let offers: Vec<_> = [first.unwrap(), second.unwrap()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(offers.len(), 1);
    assert_eq!(offers[0].run.run_id, offer.run.run_id);
    backend.close().await.unwrap();
}

#[tokio::test]
#[ignore = "capacity benchmark with 100 simulated Runner identities and the full resident Run budget"]
async fn delegation_capacity_baseline() {
    let root = tempfile::tempdir().unwrap();
    let (backend, report, offer) = offered_run(root.path()).await;
    let workflow = &offer.run.workflow_id;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let mut credentials = Vec::new();
    for i in 0..100 {
        let name = format!("bench-{i}");
        let credential = format!("{:064x}", i + 1);
        let invite = manager
            .invite(Some(&name), vec!["pool:build".into()], 1)
            .await
            .unwrap();
        manager
            .enroll(
                &invite.enrollment_token,
                Enrollment {
                    agent_id: name.clone(),
                    credential: credential.clone(),
                },
            )
            .await
            .unwrap();
        manager
            .set_execution_policy(&name, workflow, true)
            .await
            .unwrap();
        credentials.push(credential);
    }
    let start = std::time::Instant::now();
    for _ in 1..crate::journal::R_MAX {
        backend
            .run_start(workflow, None, json!(null), "manual", None, None)
            .await
            .unwrap();
    }
    let admission = start.elapsed();
    assert_eq!(
        backend.pending_agent_runs().await.len(),
        crate::journal::R_MAX
    );
    for credential in &credentials {
        manager.report(credential, report.clone()).await.unwrap();
    }
    let start = std::time::Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for credential in credentials {
        let master = backend.clone();
        tasks.spawn(async move {
            let manager = master.workflow_dispatcher().await.unwrap();
            let offer = manager.pickup(&master, &credential).await.unwrap().unwrap();
            (
                offer.run.run_id,
                start.elapsed(),
                credential,
                offer.assignment_id,
            )
        });
    }
    let mut assigned = std::collections::BTreeSet::new();
    let mut received = Vec::new();
    let mut elapsed = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (run, duration, credential, assignment) = result.unwrap();
        received.push((credential, assignment));
        assert!(assigned.insert(run));
        elapsed.push(duration);
    }
    assert_eq!(assigned.len(), 100);
    elapsed.sort();
    eprintln!(
        "admission={admission:?} concurrent pickup p50={:?} p95={:?} max={:?}",
        elapsed[49], elapsed[94], elapsed[99]
    );
    // After receipt, every runner is at its single-slot quota. Polls must
    // neither allocate a second Run nor replay the acknowledged offer.
    for (credential, assignment) in &received {
        manager.acknowledge(credential, assignment).await.unwrap();
    }
    let start = std::time::Instant::now();
    let mut polls = tokio::task::JoinSet::new();
    for (credential, _) in received {
        let master = backend.clone();
        polls.spawn(async move {
            let manager = master.workflow_dispatcher().await.unwrap();
            assert!(manager
                .pickup(&master, &credential)
                .await
                .unwrap()
                .is_none());
            start.elapsed()
        });
    }
    let mut elapsed = Vec::new();
    while let Some(result) = polls.join_next().await {
        elapsed.push(result.unwrap());
    }
    elapsed.sort();
    eprintln!(
        "full capacity polls p50={:?} p95={:?} max={:?}",
        elapsed[49], elapsed[94], elapsed[99]
    );
    backend.close().await.unwrap();
}

#[tokio::test]
async fn terminal_run_releases_assignment_without_agent_reconnect() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offer) = offered_run(root.path()).await;
    let agent = "a".repeat(64);
    let manager = backend.workflow_dispatcher().await.unwrap();
    manager
        .acknowledge(&agent, &offer.assignment_id)
        .await
        .unwrap();
    backend
        .accept_agent_result(
            &offer.run.run_id,
            crate::workflow_run::AgentRunResult {
                assignment_id: offer.assignment_id,
                status: flow_dto::RunStatus::Cancelled,
                output: None,
                error: None,
            },
        )
        .await
        .unwrap();
    backend.close().await.unwrap();
    drop(backend);
    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    assert!(manager.outstanding_runs(&agent).await.unwrap().is_empty());
    backend.close().await.unwrap();
}

/// Runner 连盘都丢了，只能强制移除：排着队的取消没人执行，它手上的 Run 要就地了结。
#[tokio::test]
async fn force_removal_settles_the_runs_the_agent_was_holding() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offer) = offered_run(root.path()).await;
    let (run, agent) = (&offer.run.run_id, "a".repeat(64));
    let manager = backend.workflow_dispatcher().await.unwrap();
    manager
        .acknowledge(&agent, &offer.assignment_id)
        .await
        .unwrap();
    let cancel = backend.run_cancel(run, Some("cancel")).await.unwrap();
    assert_eq!(cancel.result["status"], "queued");
    backend.reconcile_delivery().await.unwrap();
    let status = backend.run_status(run).await.unwrap().unwrap();
    assert!(!status.terminal(), "只是失联，还可能回来");

    manager
        .set_state("agent-a", AgentState::Removed, true, 0)
        .await
        .unwrap();
    backend.close().await.unwrap();
    drop(backend);
    // 移除之后进程就退出了：重新启动时补上。
    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let settled = backend.run_snapshot(run).await.unwrap().unwrap();
    assert_eq!(settled.status, flow_dto::RunStatus::Failed);
    assert!(settled.error.unwrap().contains("强制移除"));
    let manager = backend.workflow_dispatcher().await.unwrap();
    let open: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM workflow_assignments WHERE finished=0)
              + (SELECT count(*) FROM workflow_commands WHERE acknowledged=0)",
    )
    .fetch_one(&manager.pool)
    .await
    .unwrap();
    assert_eq!(open, 0);
    // 它要是还活着，迟到的结果也不收。
    let late = crate::workflow_run::AgentRunResult {
        assignment_id: offer.assignment_id.clone(),
        status: flow_dto::RunStatus::Cancelled,
        output: None,
        error: None,
    };
    assert!(manager.finish(&backend, &agent, late).await.is_err());
    backend.close().await.unwrap();
}

#[tokio::test]
async fn adjudication_waits_for_ownership_decision() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offer) = offered_run(root.path()).await;
    let guard = backend.workflow_assignment.lock().await;
    let decision = backend.run_adjudicate(
        &offer.run.run_id,
        "s",
        "op",
        "checked",
        json!(null),
        "failed",
        "resolve",
    );
    tokio::pin!(decision);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut decision)
            .await
            .is_err()
    );
    drop(guard);
    assert_eq!(decision.await.unwrap().result["status"], "queued");
    backend.close().await.unwrap();
}

#[tokio::test]
async fn upgrade_retries_failed_cancels_and_refuses_undated_approvals() {
    let root = tempfile::tempdir().unwrap();
    let (backend, _, offer) = offered_run(root.path()).await;
    let manager = backend.workflow_dispatcher().await.unwrap();
    let agent = "a".repeat(64);
    manager
        .acknowledge(&agent, &offer.assignment_id)
        .await
        .unwrap();
    backend
        .run_cancel(&offer.run.run_id, Some("cancel"))
        .await
        .unwrap();
    let cancel = manager.commands(&agent).await.unwrap().remove(0);
    sqlx::query("UPDATE workflow_commands SET acknowledged=1,error='storage unavailable'")
        .execute(&manager.pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE workflow_operation_grants DROP COLUMN deadline_ms")
        .execute(&manager.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO workflow_operation_grants VALUES(?, 'old', ?, 'n', 'fp', 'pending')")
        .bind(&offer.assignment_id)
        .bind(&offer.run.run_id)
        .execute(&manager.pool)
        .await
        .unwrap();
    backend.close().await.unwrap();
    drop(backend);

    let backend = JournalBackend::open(root.path(), Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    assert_eq!(
        manager.commands(&agent).await.unwrap()[0].command_id,
        cancel.command_id
    );
    assert!(manager.pending_operations().await.unwrap().is_empty());
    assert!(manager
        .decide_operation(&offer.assignment_id, "old", "fp", true)
        .await
        .is_err());
    backend.close().await.unwrap();
}

#[tokio::test]
async fn restored_offers_and_unassigned_runs_stay_held_after_thaw() {
    let root = tempfile::tempdir().unwrap();
    let (backend, report, offer) = offered_run(root.path()).await;
    let run = &offer.run.run_id;
    let queued = backend
        .run_start(
            &offer.run.workflow_id,
            None,
            json!(null),
            "manual",
            None,
            None,
        )
        .await
        .unwrap();
    let queued = queued.result["run_id"].as_str().unwrap();
    backend.close().await.unwrap();
    drop(backend);
    let saved = tempfile::tempdir().unwrap();
    let backup = saved.path().join("pair");
    flow_journal::maintenance::backup_offline(root.path(), &backup).unwrap();

    let frozen = JournalBackend::open(&backup, Default::default())
        .await
        .unwrap();
    frozen.freeze().await.unwrap();
    let manager = frozen.workflow_dispatcher().await.unwrap();
    let holds = manager.restore_holds().await.unwrap();
    assert_eq!(holds.len(), 2);
    let stale = holds[0]["review_id"].as_str().unwrap();
    assert!(manager.confirm_restore(&frozen, run, stale).await.is_err());
    frozen.freeze().await.unwrap();
    frozen.close().await.unwrap();
    drop(frozen);

    let backend = JournalBackend::open(&backup, Default::default())
        .await
        .unwrap();
    let manager = backend.workflow_dispatcher().await.unwrap();
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    for agent in [&a, &b] {
        manager.report(agent, report.clone()).await.unwrap();
        assert!(manager.pickup(&backend, agent).await.unwrap().is_none());
    }
    assert_eq!(
        manager.run_status(run).await.unwrap()["state"],
        "awaiting_review"
    );
    assert!(manager.acknowledge(&a, &offer.assignment_id).await.is_err());
    assert!(manager.confirm_restore(&backend, run, stale).await.is_err());
    backend.run_cancel(queued, Some("stop")).await.unwrap();
    backend.reconcile_delivery().await.unwrap();
    let holds = manager.restore_holds().await.unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0]["run_id"], *run);
    manager
        .confirm_restore(&backend, run, holds[0]["review_id"].as_str().unwrap())
        .await
        .unwrap();
    let picked = manager.pickup(&backend, &a).await.unwrap().unwrap();
    assert_eq!(picked.assignment_id, offer.assignment_id);
    manager
        .acknowledge(&a, &picked.assignment_id)
        .await
        .unwrap();
    let trigger = crate::workflow_run::TriggerAuthorization {
        assignment_id: picked.assignment_id,
        run_id: run.clone(),
        path: vec![],
    };
    manager.authorize(&backend, &a, &trigger).await.unwrap();
    backend.freeze().await.unwrap();
    assert!(manager.authorize(&backend, &a, &trigger).await.is_err());
    backend.run_cancel(run, Some("cancel-held")).await.unwrap();
    assert!(backend.run_status(run).await.unwrap().unwrap().terminal());
    assert!(manager.commands(&a).await.unwrap().is_empty());
    backend.close().await.unwrap();
}
