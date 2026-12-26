//! 崩溃恢复端到端：SIGKILL 后用同一份 journal 重启，验证 §7 恢复分类。
//!
//! - 纯计算重试等待中杀掉：journal 里的 retry 唤醒时刻是权威，重启后到期重派发；
//! - http_call 请求在飞时杀掉：副作用状态不明 → awaiting_resume 人工裁决
//!   （succeeded / failed / retry 三个分支）；
//! - 已终结的 run 重启后不重复执行（事件日志不变，无第二个写者）；
//! - 计划内停机（SIGTERM）给足宽限时，在飞的 http_call 跑完再退出，不进人工；
//! - 从旧快照恢复：冻结启动，核对完放行之前什么都不往外发。

use flow_e2e::e2e_test;
use flow_test_support::fixtures::{
    failing_def, http_def_full, linear_def, timeline_node, StubHttp,
};
use flow_test_support::{
    call, call_json, publish_workflow, start_run, wait_run_status, wait_run_terminal, Conn, Ctx,
    SHORT, TIMEOUT,
};
#[cfg(unix)]
use flow_test_support::{
    call_err, fixtures::governed_http_def, io::server_bin, publish_legacy_workflow,
    run_case_with_env, try_call_json, wait_pending_approval,
};
use serde_json::{json, Value};
use std::time::Duration;

/// 等 run 的某个节点出现 node_started（副作用窗口已开）。
async fn wait_node_started(client: &Conn, run_id: &str, node_id: &str) {
    let deadline = std::time::Instant::now() + SHORT;
    loop {
        let events: Value = call_json(client, "run.events.view", json!({"run_id": run_id})).await;
        let started = events["events"].as_array().unwrap().iter().any(|e| {
            e["event"]["kind"] == json!("dispatch_started")
                && e["event"]["node_id"] == json!(node_id)
        });
        if started {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "节点 {node_id} 未出现 node_started：{events}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// 等节点登记指定类别的等待（wait.kind 匹配）。
async fn wait_node_waiting_kind(client: &Conn, run_id: &str, node_id: &str, kind: &str) -> Value {
    let deadline = std::time::Instant::now() + SHORT;
    loop {
        let timeline: Value = call_json(client, "run.timeline", json!({"run_id": run_id})).await;
        let node = timeline_node(&timeline, node_id);
        if node["wait"]["kind"] == json!(kind) {
            return timeline;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "节点 {node_id} 未登记 {kind} 等待：{timeline}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

e2e_test!(
    restart_resumes_retry_wait_registered_before_crash,
    |ctx: &mut Ctx| Box::pin(async move {
        let client = ctx.client().await;
        // 第一次失败后登记 1.5s 的 retry 等待：到期时刻落在 journal 里，
        // 内存计时器不是权威（§6.5/§7 已知限制）
        let (workflow_id, _) = publish_workflow(
            &client,
            "中断的重试",
            failing_def(
                "throw new Error('nope');",
                Some(json!({"max_attempts": 2, "backoff_ms": 1500})),
            ),
        )
        .await;
        let run_id = start_run(&client, &workflow_id, json!({})).await;
        wait_node_waiting_kind(&client, &run_id, "boom", "retry").await;
        let before: Value = call_json(&client, "run.timeline", json!({"run_id": run_id})).await;
        assert_eq!(timeline_node(&before, "boom")["attempts"], json!(1));

        ctx.restart().await;
        let client = ctx.client().await;

        let run = wait_run_terminal(&client, &run_id, TIMEOUT).await;
        assert_eq!(run["run"]["status"], json!("failed"), "{run}");
        // 重启后按 journal 里的唤醒时刻重派发第二次尝试，耗尽后 fatal；
        // 不多不少正好两次——重启没有凭空再排一次。
        let timeline: Value = call_json(&client, "run.timeline", json!({"run_id": run_id})).await;
        assert_eq!(timeline_node(&timeline, "boom")["attempts"], json!(2));
    })
);

e2e_test!(
    restart_asks_for_adjudication_on_side_effect_node,
    |ctx: &mut Ctx| Box::pin(async move {
        // 只接受连接、永不响应：http_call 确定性地挂在请求里
        let stub = StubHttp::hang().await;
        let client = ctx.client().await;
        let definition = http_def_full(json!({
            "method": "POST",
            "url": stub.url("/pay"),
            "body": {"amount": "${input.amount}"}
        }));
        let (workflow_id, _) = publish_workflow(&client, "支付流程", definition).await;
        let run_id = start_run(&client, &workflow_id, json!({ "amount": 99 })).await;
        wait_node_started(&client, &run_id, "call").await;
        // journal：等授权落账再杀（DispatchStarted 与授权之间的窗口内杀掉，
        // 重启重派的任务会静默挂起——迁移文档 §3 的已知窗口）
        tokio::time::sleep(Duration::from_millis(500)).await;

        // 请求已发出但未收到响应时杀进程：副作用是否发生不可知（§7 分类表）
        ctx.restart().await;
        let client = ctx.client().await;

        let run = wait_run_status(&client, &run_id, "awaiting_resume", TIMEOUT).await;
        assert_eq!(run["live"], json!(true), "run 仍在引擎里等待裁决");
        let timeline: Value = call_json(&client, "run.timeline", json!({"run_id": run_id})).await;
        assert_eq!(timeline["status"], json!("awaiting_resume"));
        assert_eq!(
            timeline_node(&timeline, "call")["state"],
            json!("running"),
            "副作用节点接管后保持 Running，等人工裁决"
        );

        // 人确认这次副作用成功了：引擎不替用户猜
        let adjudication = json!({
            "action": "succeeded",
            "output": {"status": 200, "body": {"paid": true}}
        });
        let ack: Value = call(
            &client,
            "run.signal",
            json!({
                "run_id": run_id,
                "node_id": "call",
                "payload": adjudication
            }),
        )
        .await;
        assert_eq!(ack["delivered"], json!(true), "{ack}");

        let run = wait_run_status(&client, &run_id, "succeeded", TIMEOUT).await;
        assert_eq!(
            run["run"]["output"],
            json!({"status": 200, "body": {"paid": true}}),
            "裁决输出成为节点输出并透传"
        );
    })
);

e2e_test!(adjudication_failed_marks_run_failed, |ctx: &mut Ctx| {
    Box::pin(async move {
        let stub = StubHttp::hang().await;
        let client = ctx.client().await;
        let definition = http_def_full(json!({
            "method": "POST",
            "url": stub.url("/pay")
        }));
        let (workflow_id, _) = publish_workflow(&client, "判负", definition).await;
        let run_id = start_run(&client, &workflow_id, json!({})).await;
        wait_node_started(&client, &run_id, "call").await;
        // journal：等授权落账再杀（同上，已知问题窗口）
        tokio::time::sleep(Duration::from_millis(500)).await;

        ctx.restart().await;
        let client = ctx.client().await;
        wait_run_status(&client, &run_id, "awaiting_resume", TIMEOUT).await;

        let ack: Value = call(
            &client,
            "run.signal",
            json!({
                "run_id": run_id,
                "node_id": "call",
                "payload": {"action": "failed", "error": "下游返回重复支付"}
            }),
        )
        .await;
        assert_eq!(ack["delivered"], json!(true), "{ack}");

        let run = wait_run_status(&client, &run_id, "failed", TIMEOUT).await;
        assert!(
            run["run"]["error"].as_str().unwrap().contains("重复支付"),
            "裁决的错误原因必须落终态：{run}"
        );
        let timeline: Value = call_json(&client, "run.timeline", json!({"run_id": run_id})).await;
        assert_eq!(timeline_node(&timeline, "call")["state"], json!("failed"));
    })
});

e2e_test!(
    adjudication_retry_reexecutes_node,
    |ctx: &mut Ctx| Box::pin(async move {
        let stub = StubHttp::hang().await;
        let client = ctx.client().await;
        // 短超时：retry 裁决后重放的请求会超时失败（不再无限挂住）
        let definition = http_def_full(json!({
            "method": "GET",
            "url": stub.url("/slow"),
            "timeout_ms": 300
        }));
        let (workflow_id, _) = publish_workflow(&client, "重试裁决", definition).await;
        let run_id = start_run(&client, &workflow_id, json!({})).await;
        wait_node_started(&client, &run_id, "call").await;
        // journal：等授权落账再杀（同上，已知问题窗口）
        tokio::time::sleep(Duration::from_millis(500)).await;

        ctx.restart().await;
        let client = ctx.client().await;
        wait_run_status(&client, &run_id, "awaiting_resume", TIMEOUT).await;

        let ack: Value = call(
            &client,
            "run.signal",
            json!({
                "run_id": run_id,
                "node_id": "call",
                "payload": {"action": "retry"}
            }),
        )
        .await;
        assert_eq!(ack["delivered"], json!(true), "{ack}");

        // 重放 attempt+1：v2 语义——外部操作超时 = uncertain（副作用可能已
        // 发生；安全立场不因人工授权重试而放松）→ 再次 awaiting_resume；
        // attempt+1 证明确实重放了。
        let run = wait_run_status(&client, &run_id, "awaiting_resume", TIMEOUT).await;
        assert_eq!(run["run"]["status"], json!("awaiting_resume"));
        let timeline: Value = call_json(&client, "run.timeline", json!({"run_id": run_id})).await;
        assert_eq!(
            timeline_node(&timeline, "call")["attempts"],
            json!(2),
            "retry 裁决必须 attempt+1 重放"
        );
    })
);

e2e_test!(
    restart_preserves_terminal_run_without_duplicate_events,
    |ctx: &mut Ctx| Box::pin(async move {
        let client = ctx.client().await;
        let (workflow_id, _) = publish_workflow(&client, "已终结", linear_def("return 1;")).await;
        let run_id = start_run(&client, &workflow_id, json!({})).await;
        let before = wait_run_terminal(&client, &run_id, TIMEOUT).await;
        assert_eq!(before["run"]["status"], json!("succeeded"));

        let events_before: Value =
            call_json(&client, "run.events.view", json!({"run_id": run_id})).await;
        let events_before = events_before["events"].as_array().unwrap().clone();
        assert!(!events_before.is_empty());

        ctx.restart().await;
        let client = ctx.client().await;

        // 终态 run 重启后保持终态、事件一字不差（恢复不得产生第二个写者，§12.14）
        let after: Value = call_json(&client, "run.get.view", json!({"run_id": run_id})).await;
        assert_eq!(after["run"]["status"], json!("succeeded"));
        assert_eq!(after["run"]["output"], json!(1));
        assert_eq!(after["live"], json!(false));

        let events_after: Value =
            call_json(&client, "run.events.view", json!({"run_id": run_id})).await;
        assert_eq!(
            events_after["events"].as_array().unwrap(),
            &events_before,
            "重启不得改写已终结 run 的事件日志"
        );
        let seqs: Vec<u64> = events_before
            .iter()
            .map(|e| {
                e["event"]["run_seq"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .collect();
        assert_eq!(
            seqs,
            (1..=seqs.len() as u64).collect::<Vec<_>>(),
            "seq 严格连续，无重复"
        );
    })
);

/// start → first → second → end，两步都是外部调用。
#[cfg(unix)]
fn two_calls(stub: &StubHttp) -> Value {
    let call = |id: &str| {
        json!({"id": id, "type": "http_call",
            "params": {"url": stub.url(&format!("/{id}")), "timeout_ms": 60000}})
    };
    json!({
        "semantics": 2,
        "nodes": [{"id": "s", "type": "start"}, call("first"), call("second"),
            {"id": "e", "type": "end"}],
        "edges": [{"from": "s", "to": "first"}, {"from": "first", "to": "second"},
            {"from": "second", "to": "e"}]
    })
}

/// 被测进程在 `limit` 内以 0 退出。
#[cfg(unix)]
async fn exits_cleanly(ctx: &mut Ctx, limit: Duration) {
    let status = tokio::time::timeout(limit, async {
        loop {
            if let Some(status) = ctx.exit_status() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("进程没有按时退出");
    assert!(status.success(), "{status}");
}

/// 停机时等在飞的调用落账，不开始下一个；重启后接着跑，每个调用恰好一次。
#[cfg(unix)]
#[tokio::test]
async fn planned_stop_lets_the_call_in_flight_finish() {
    run_case_with_env(server_bin(), &[("FLOW_SHUTDOWN_GRACE_SECS", "60")], |ctx| {
        Box::pin(async move {
            let (stub, release) = StubHttp::gated().await;
            let client = ctx.client().await;
            let (workflow_id, _) =
                publish_workflow(&client, "停机时有外呼", two_calls(&stub)).await;
            let run_id = start_run(&client, &workflow_id, json!({})).await;
            stub.wait_requests(1).await;

            ctx.terminate();
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(ctx.exit_status().is_none(), "在飞的调用还没有结果");
            let run = call_json(&client, "run.get.view", json!({"run_id": run_id})).await;
            assert_eq!(run["run"]["status"], json!("running"), "等的时候照常服务");

            release.send_replace(true);
            // 远短于宽限期：跑完就退出，不等满。
            exits_cleanly(ctx, Duration::from_secs(15)).await;
            assert_eq!(stub.paths(), ["/first"]);

            ctx.restart().await;
            let client = ctx.client().await;
            let run = wait_run_terminal(&client, &run_id, TIMEOUT).await;
            assert_eq!(run["run"]["status"], json!("succeeded"), "{run}");
            assert_eq!(stub.paths(), ["/first", "/second"]);
        })
    })
    .await;
}

/// 宽限到期照样退出，没结果的调用转人工裁决。等待期间不接受新的外部操作审批，
/// 请求留到重启后还能批。
#[cfg(unix)]
#[tokio::test]
async fn planned_stop_gives_up_when_the_grace_period_ends() {
    run_case_with_env(server_bin(), &[("FLOW_SHUTDOWN_GRACE_SECS", "3")], |ctx| {
        Box::pin(async move {
            let (stub, release) = StubHttp::gated().await;
            let client = ctx.client().await;
            let (asking, _) = publish_legacy_workflow(
                &client,
                "等待审批",
                governed_http_def("GET", &stub.url("/asked"), "ask"),
            )
            .await;
            let asking = start_run(&client, &asking, json!({})).await;
            let request = wait_pending_approval(&client, &asking, "call", TIMEOUT).await;
            let (stuck, _) = publish_workflow(&client, "调用不返回", two_calls(&stub)).await;
            let stuck = start_run(&client, &stuck, json!({})).await;
            stub.wait_requests(1).await;

            ctx.terminate();
            tokio::time::sleep(Duration::from_millis(500)).await;
            let refused = call_err(
                &client,
                "run.approve",
                json!({"run_id": asking, "node_id": "call",
                        "operation_id": request["operation_id"],
                        "request_hash": request["request_hash"], "scope": "once"}),
            )
            .await;
            assert!(refused.message().contains("stopping"), "{refused}");
            exits_cleanly(ctx, Duration::from_secs(15)).await;

            ctx.restart().await;
            let client = ctx.client().await;
            wait_run_status(&client, &stuck, "awaiting_resume", TIMEOUT).await;
            assert_eq!(stub.paths(), ["/first"]);
            release.send_replace(true);
            let deadline = std::time::Instant::now() + TIMEOUT;
            loop {
                // 重启会重新派发并换一个 request_hash，旧卡片批不了。
                let request = wait_pending_approval(&client, &asking, "call", TIMEOUT).await;
                let approved = try_call_json(
                    &client,
                    "run.approve",
                    json!({"run_id": asking, "node_id": "call",
                            "operation_id": request["operation_id"],
                            "request_hash": request["request_hash"], "scope": "once"}),
                )
                .await;
                if approved.is_ok() {
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "{approved:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let run = wait_run_terminal(&client, &asking, TIMEOUT).await;
            assert_eq!(run["run"]["status"], json!("succeeded"), "{run}");
            assert_eq!(stub.paths(), ["/first", "/asked"]);
        })
    })
    .await;
}

/// 快照之后发出的调用，恢复出来的账本并不知道。冻结期间一个都不发，也不收新工作；
/// 核对时取消掉的，放行后不再跑。
#[cfg(unix)]
#[tokio::test]
async fn a_restored_snapshot_does_nothing_until_released() {
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Error};
    const KEY: &str = "restore-hook-key-0123456789abcdef";
    const ONE_SLOT: (&str, &str) = ("FLOW_X_MAX", "1");

    run_case_with_env(server_bin(), &[ONE_SLOT], |ctx| {
        Box::pin(async move {
            let (stub, release) = StubHttp::gated().await;
            let client = ctx.client().await;
            let post = |url: String, bearer: String| async move {
                let request = reqwest::Client::new().post(url).bearer_auth(bearer);
                let request = request.header("idempotency-key", "k").body("{}");
                request.send().await.unwrap()
            };
            let mut workflows = Vec::new();
            for path in ["/busy", "/cancelled", "/resumed"] {
                let mut call = http_def_full(json!({"url": stub.url(path), "timeout_ms": 60000}));
                call["semantics"] = json!(2);
                workflows.push(publish_workflow(&client, path, call).await.0);
            }
            // 第一个 Run 占住唯一的执行位：拍快照时，后两个的调用都还没发。
            let busy = start_run(&client, &workflows[0], json!({})).await;
            stub.wait_requests(1).await;
            let created: Value = call_json(
                &client,
                "webhook.create",
                json!({"workflow_id": workflows[1]}),
            )
            .await;
            let hook = created["token"].as_str().unwrap();
            let hash = flow_test_support::permissions::sha256_hex(KEY.as_bytes());
            let patch = json!({"invoke_version": 1, "invoke_key_hash": hash});
            call_json(
                &client,
                "webhook.change",
                json!({"key": hook, "patch": patch}),
            )
            .await;
            let invoked = post(
                format!("http://{}/invoke/{hook}", ctx.http_addr()),
                KEY.into(),
            );
            let invoked: Value = invoked.await.json().await.unwrap();
            let cancelled = invoked["run_id"].as_str().unwrap();
            let resumed = start_run(&client, &workflows[2], json!({})).await;
            let mut delegated = linear_def("return input;");
            delegated["semantics"] = json!(2);
            delegated["runs_on"] = json!({"tags":["pool:restore"]});
            let (workflow, _) = publish_workflow(&client, "delegated", delegated).await;
            let queued = start_run(&client, &workflow, json!({})).await;
            let snapshot = ctx.snapshot();

            // 快照之后它们都发了出去，然后卷没了。
            release.send_replace(true);
            ctx.restart().await;
            let client = ctx.client().await;
            for run in [cancelled, &resumed] {
                let run = wait_run_terminal(&client, run, TIMEOUT).await;
                assert_eq!(run["run"]["status"], json!("succeeded"), "{run}");
            }
            let sent = |path: &str| stub.paths().iter().filter(|sent| *sent == path).count();
            assert_eq!(
                (sent("/busy"), sent("/cancelled"), sent("/resumed")),
                (1, 1, 1)
            );

            ctx.restore(&snapshot, &[ONE_SLOT, ("FLOW_FROZEN", "1")])
                .await;
            let client = ctx.client().await;
            let registry = call_json(&client, "agents.list", json!({})).await;
            let hold = &registry["restore_holds"][0];
            assert_eq!(hold["run_id"], queued);
            let review = json!({"run_id":queued, "review_id":hold["review_id"]});
            for run in [&busy, cancelled, &resumed] {
                let run = call_json(&client, "run.get.view", json!({"run_id": run})).await;
                assert_eq!(run["run"]["status"], json!("running"), "{run}");
            }
            for (method, params) in [
                (
                    "run.start",
                    json!({"workflow_id": workflows[0], "input": {}}),
                ),
                ("workflow.create", json!({"name": "new"})),
                ("agents.invite", json!({"agent_id": "runner"})),
                ("agents.confirm_restore", review.clone()),
            ] {
                let refused = call_err(&client, method, params).await;
                assert_eq!(refused.code(), -32012, "{method}: {refused}");
            }
            let base = format!("http://{}", ctx.http_addr());
            let invocation = format!("{base}{}", invoked["result_url"].as_str().unwrap());
            let run_token = invoked["run_token"].as_str().unwrap();
            for (url, bearer) in [
                (format!("{base}/hooks/{hook}"), KEY),
                (format!("{base}/invoke/{hook}"), KEY),
                (format!("{invocation}/signals/call"), run_token),
            ] {
                assert_eq!(
                    post(url.clone(), bearer.into()).await.status(),
                    503,
                    "{url}"
                );
            }
            let runner = format!("ws://{}/workflow-agents/v1", ctx.http_addr());
            let runner = runner.into_client_request().unwrap();
            assert!(matches!(
                tokio_tungstenite::connect_async(runner).await,
                Err(Error::Http(response)) if response.status().as_u16() == 503
            ));
            // 查看和取消都可以，管理端和调用方都一样。
            call_json(&client, "run.cancel", json!({"run_id": busy})).await;
            let stopped = post(format!("{invocation}/cancel"), run_token.into()).await;
            assert_eq!(stopped.status(), 200);
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(stub.paths().len(), 3, "冻结期间什么都不发");

            ctx.restart_with(&[ONE_SLOT]).await;
            let client = ctx.client().await;
            let params = json!({"run_id": queued});
            let view = call_json(&client, "run.get.view", params.clone()).await;
            assert_eq!(view["workflow_agent"]["state"], "awaiting_review");
            call_json(&client, "agents.confirm_restore", review).await;
            let view = call_json(&client, "run.get.view", params).await;
            assert_eq!(
                view["workflow_agent"]["state"],
                "waiting_for_matching_agent"
            );
            // 没取消的接着跑，调用又发了一次——所以放行前要先核对。
            let run = wait_run_terminal(&client, &resumed, TIMEOUT).await;
            assert_eq!(run["run"]["status"], json!("succeeded"), "{run}");
            for run in [&busy, cancelled] {
                let run = call_json(&client, "run.get.view", json!({"run_id": run})).await;
                assert_eq!(run["run"]["status"], json!("cancelled"), "{run}");
            }
            assert_eq!(
                (sent("/busy"), sent("/cancelled"), sent("/resumed")),
                (1, 1, 2)
            );
        })
    })
    .await;
}
