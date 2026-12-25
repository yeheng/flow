//! webhook HTTP 入口的端到端契约：
//! 200 触发 + 归因、非法 JSON 400。

use std::path::PathBuf;

use flow_backend::journal::JournalBackend;
use flow_backend::ProductCommand;
use std::sync::Arc;
const TOKEN: &str = "flow-hook-test-token-at-least-32-bytes";
use serde_json::{json, Value};

struct Fixture {
    root: PathBuf,
    backend: Arc<JournalBackend>,
    base: String,
    client: reqwest::Client,
}

impl Fixture {
    async fn new() -> Self {
        let root = std::env::temp_dir().join(format!("flow-webhook-{}", uuid::Uuid::now_v7()));
        let backend = JournalBackend::open(&root, Default::default())
            .await
            .unwrap();
        let http_backend = backend.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(
                listener,
                flow_rpc::journal_triggers::router(http_backend, TOKEN.into(), None),
            )
            .await
            .unwrap();
        });
        Self {
            root,
            backend,
            base: format!("http://{addr}"),
            client: reqwest::Client::new(),
        }
    }

    /// 建 workflow；publish=true 时写入并发布最简定义。
    async fn workflow(&self, publish: bool) -> String {
        let wf = self
            .backend
            .workflow_create("t", None)
            .await
            .unwrap()
            .result["workflow_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if publish {
            self.backend.workflow_update(&wf,json!({"nodes":[{"id":"s","type":"start"},{"id":"e","type":"end"}],"edges":[{"from":"s","to":"e"}]}),None).await.unwrap();
            self.backend.workflow_publish(&wf, 1, None).await.unwrap();
        }
        wf
    }
    async fn hook(&self, wf: &str) -> flow_dto::Webhook {
        let created = self
            .backend
            .product_command(
                ProductCommand::parse("webhook.create", &json!({"workflow_id": wf})).unwrap(),
                &json!({"workflow_id": wf}),
                &uuid::Uuid::now_v7().to_string(),
            )
            .await
            .unwrap();
        serde_json::from_value(created.result).unwrap()
    }
    async fn enable(&self, token: &str, enabled: bool) {
        self.backend
            .product_command(
                ProductCommand::WebhookSetEnabled {
                    token: token.into(),
                    enabled,
                },
                &json!({"token": token, "enabled": enabled}),
                &uuid::Uuid::now_v7().to_string(),
            )
            .await
            .unwrap();
    }
    async fn post(&self, token: &str, body: &str) -> (u16, Value) {
        let resp = self
            .client
            .post(format!("{}/hooks/{token}", self.base))
            .header("Content-Type", "application/json")
            .bearer_auth(TOKEN)
            .header("Idempotency-Key", uuid::Uuid::now_v7().to_string())
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        (
            status,
            if body["committed"] == true {
                body["result"].clone()
            } else {
                body
            },
        )
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[tokio::test]
async fn webhook_post_triggers_run_with_source_attribution() {
    let f = Fixture::new().await;
    let wf = f.workflow(true).await;
    let hook = f.hook(&wf).await;

    let (status, body) = f.post(&hook.token, r#"{"src":"hook"}"#).await;
    assert_eq!(status, 200, "{body}");
    let run_id = body["run_id"].as_str().unwrap();

    // run 归因：source=webhook，detail=token；input 透传 body
    let run = flow_backend::journal_views::get_run(&f.backend, run_id)
        .await
        .unwrap();
    assert_eq!(run.source, "webhook");
    assert_eq!(run.source_detail.as_deref(), Some(hook.token.as_str()));
    assert_eq!(run.input, json!({"src": "hook"}));

    // 未知 token 与禁用 token（不区分，避免探测）
    let (status, _) = f.post("deadbeef", "{}").await;
    assert_eq!(status, 400);
    f.enable(&hook.token, false).await;
    let (status, _) = f.post(&hook.token, "{}").await;
    assert_eq!(status, 400);

    // 无 published 版本
    let wf2 = f.workflow(false).await;
    let hook2 = f.hook(&wf2).await;
    let (status, _) = f.post(&hook2.token, "{}").await;
    assert_eq!(status, 400);

    // body 非法 JSON → 400（先恢复 hook 为启用）
    f.enable(&hook.token, true).await;
    let (status, _) = f.post(&hook.token, "not json").await;
    assert_eq!(status, 400);
}

/// 外部系统只拿自己 webhook 的密钥，不拿管理令牌：跑的是与密钥绑定的固定版本；
/// 换凭据时重试不会多跑；管理令牌轮换后，已发出的 run_token 照样能读结果。
#[tokio::test]
async fn external_callers_need_only_the_key_of_their_webhook() {
    use flow_test_support::{call_json, publish_workflow, wait_run_terminal, TIMEOUT};
    const KEY: &str = "partner-webhook-credential-at-least-32-bytes";
    const OTHER: &str = "another-webhook-credential-at-least-32-bytes";
    let body = json!({"n": 1});
    flow_test_support::run_case(flow_test_support::io::server_bin(), |ctx| {
        Box::pin(async move {
            let http = reqwest::Client::new();
            let post = |url: String, key: &str, delivery: &str| {
                let request = http.post(url).bearer_auth(key).json(&body);
                let request = request.header("Idempotency-Key", delivery);
                async move {
                    let response = request.send().await.unwrap();
                    let status = response.status().as_u16();
                    (status, response.json().await.unwrap_or(Value::Null))
                }
            };
            let admin = ctx.client().await;
            let definition = |code: &str| {
                json!({"semantics": 2, "nodes": [
                    {"id": "s", "type": "start"},
                    {"id": "work", "type": "script", "params": {"code": code}},
                    {"id": "e", "type": "end"}
                ], "edges": [{"from": "s", "to": "work"}, {"from": "work", "to": "e"}]})
            };
            let (workflow, pinned) =
                publish_workflow(&admin, "伙伴触发", definition("return 'pinned';")).await;
            let mut hooks = Vec::new();
            for key in [KEY, OTHER] {
                let created: Value =
                    call_json(&admin, "webhook.create", json!({"workflow_id": workflow})).await;
                let hook = created["token"].as_str().unwrap().to_owned();
                let hash = flow_test_support::permissions::sha256_hex(key.as_bytes());
                let patch = json!({"invoke_version": pinned, "invoke_key_hash": hash});
                call_json(
                    &admin,
                    "webhook.change",
                    json!({"key": hook, "patch": patch}),
                )
                .await;
                hooks.push(hook);
            }
            // 固定版本之后又发布了新版本。
            let saved = call_json(
                &admin,
                "workflow.update",
                json!({"workflow_id": workflow, "definition": definition("return 'latest';")}),
            )
            .await;
            let latest = saved["version"].as_u64().unwrap();
            let publish = json!({"workflow_id": workflow, "version": latest});
            call_json(&admin, "workflow.publish", publish).await;

            let hook = format!("http://{}/hooks/{}", ctx.http_addr(), hooks[0]);
            let ran = |receipt: &Value| receipt["result"]["run_id"].as_str().unwrap().to_owned();
            let (status, receipt) = post(hook.clone(), KEY, "delivery-1").await;
            assert_eq!(status, 200, "{receipt}");
            let run = wait_run_terminal(&admin, &ran(&receipt), TIMEOUT).await;
            assert_eq!(run["run"]["workflow_version"], pinned, "{run}");
            let (_, again) = post(hook.clone(), KEY, "delivery-1").await;
            assert_eq!(ran(&again), ran(&receipt), "重试只认领原来的 Run");
            // 别的 webhook 的密钥进不来。
            assert_eq!(post(hook.clone(), OTHER, "delivery-x").await.0, 401);

            // 管理令牌还能用（兼容）；同一次投递换成业务密钥重试，不会再跑一次。
            let token = ctx.token().to_owned();
            let (status, receipt) = post(hook.clone(), &token, "delivery-2").await;
            assert_eq!(status, 200, "{receipt}");
            let run = wait_run_terminal(&admin, &ran(&receipt), TIMEOUT).await;
            assert_eq!(run["run"]["workflow_version"], latest, "{run}");
            assert_eq!(post(hook, KEY, "delivery-2").await.0, 409);
            let runs = call_json(&admin, "run.list.view", json!({"workflow_id": workflow})).await;
            assert_eq!(runs["runs"].as_array().unwrap().len(), 2, "{runs}");

            // 轮换管理令牌：run_token 继续有效，旧管理令牌立刻作废。
            let invoke = format!("http://{}/invoke/{}", ctx.http_addr(), hooks[0]);
            let (status, accepted) = post(invoke, KEY, "order-1").await;
            assert_eq!(status, 202, "{accepted}");
            wait_run_terminal(&admin, accepted["run_id"].as_str().unwrap(), TIMEOUT).await;
            drop(admin);
            ctx.rotate_token().await;
            let base = format!("http://{}", ctx.http_addr());
            let result = http
                .get(format!(
                    "{base}{}",
                    accepted["result_url"].as_str().unwrap()
                ))
                .bearer_auth(accepted["run_token"].as_str().unwrap())
                .send()
                .await
                .unwrap();
            assert_eq!(result.status(), 200);
            assert_eq!(result.json::<Value>().await.unwrap()["output"], "pinned");
            let hook = format!("{base}/hooks/{}", hooks[0]);
            assert_eq!(post(hook, &token, "delivery-3").await.0, 401);
        })
    })
    .await;
}
