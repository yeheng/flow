//! 崩溃恢复端到端：SIGKILL 后用同一份 journal 重启，验证 §7 恢复分类。
//!
//! - 纯计算重试等待中杀掉：journal 里的 retry 唤醒时刻是权威，重启后到期重派发；
//! - http_call 请求在飞时杀掉：副作用状态不明 → awaiting_resume 人工裁决
//!   （succeeded / failed / retry 三个分支）；
//! - 已终结的 run 重启后不重复执行（事件日志不变，无第二个写者）。

use flow_e2e::e2e_test;
use flow_test_support::fixtures::{
    failing_def, http_def_full, linear_def, timeline_node, StubHttp,
};
use flow_test_support::{
    call, call_json, publish_workflow, start_run, wait_run_status, wait_run_terminal, Conn, Ctx,
    SHORT, TIMEOUT,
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
