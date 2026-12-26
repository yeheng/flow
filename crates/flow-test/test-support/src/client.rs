//! v2 产品面的 RPC/HTTP 客户端助手：token 注入、写命令幂等键与回执解包、
//! 订阅 v2 事件格式、webhook `POST /hooks/<key>`（Bearer + Idempotency-Key）。
//!
//! 全部走真实 wire（进程外 flow-journal-server），断言的是 v2 协议与物化
//! 数据形状，不是内部 API。
//!
//! [`Conn`] 是 WsClient + 部署 token 的薄包装：`call` 自动补 `_token`；写命令
//! （`flow_rpc_contract::is_write_method` 集合）自动带 `request_id` 并把
//! 回执 `{committed, result, ...}` 解包为 `result`（用例零感知）。
//!
//! 服务端在写响应前等到投影可见（applied_lsn >= commit_lsn），健康路径不会
//! 出现 COMMITTED_NOT_VISIBLE(-32020)；若它仍到达，意味着投影病理——这里
//! 不做任何恢复轮询，直接让测试响亮失败（哨兵）。

use std::time::{Duration, Instant};

use jsonrpsee::core::client::{ClientT, SubscriptionClientT};
use jsonrpsee::core::params::ObjectParams;
use jsonrpsee::core::ClientError;
use jsonrpsee::types::error::ErrorObjectOwned;
use jsonrpsee::ws_client::{WsClient, WsClientBuilder};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

/// 连接超时（服务进程刚 bind 时路由可能还没装完，带重试）。
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// v2 连接：WebSocket 客户端 + 部署 token。
pub struct Conn {
    ws: WsClient,
    token: String,
}

/// 连上 WebSocket 服务端，失败重试到超时。
pub async fn connect(addr: std::net::SocketAddr, token: &str) -> Conn {
    let deadline = Instant::now() + CONNECT_TIMEOUT;
    loop {
        match WsClientBuilder::default()
            .connection_timeout(Duration::from_secs(5))
            .request_timeout(Duration::from_secs(30))
            .build(format!("ws://{addr}"))
            .await
        {
            Ok(ws) => {
                return Conn {
                    ws,
                    token: token.to_string(),
                }
            }
            Err(err) => {
                if Instant::now() > deadline {
                    panic!("连接 {addr} 失败：{err}");
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// 具名参数（设计约定：所有方法 params 为对象）。
pub fn named(value: Value) -> ObjectParams {
    let mut params = ObjectParams::new();
    match value {
        Value::Object(map) => {
            for (key, item) in map {
                params.insert(&key, item).expect("插入参数失败");
            }
        }
        Value::Null => {}
        other => panic!("具名参数必须是对象：{other}"),
    }
    params
}

/// v2 语义调用：token 注入 + 写命令 request_id/回执解包。
/// 写命令返回 `receipt.result`（v1 门面形状）。
pub async fn call<T: DeserializeOwned>(conn: &Conn, method: &str, params: Value) -> T {
    let write = flow_rpc_contract::is_write_method(method);
    let request_id = if write {
        Some(
            params
                .get("request_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
        )
    } else {
        None
    };
    let mut enriched = match params {
        Value::Object(map) => Value::Object(map),
        Value::Null => json!({}),
        other => panic!("params 必须是对象：{other}"),
    };
    if let Some(obj) = enriched.as_object_mut() {
        obj.insert("_token".into(), json!(conn.token));
        if let Some(id) = request_id.as_deref() {
            obj.entry("request_id").or_insert(json!(id));
        }
    }
    let reply: Value = conn
        .ws
        .request::<Value, _>(method, named(enriched))
        .await
        .unwrap_or_else(|other| panic!("调用 {method} 失败：{other}"));
    if write {
        serde_json::from_value(reply["result"].clone())
            .unwrap_or_else(|e| panic!("{method} 回执 result 非法（{e}）：{reply}"))
    } else {
        serde_json::from_value(reply).unwrap_or_else(|e| panic!("{method} 响应非法（{e}）"))
    }
}

/// 调用并返回原始 JSON 响应（不做反序列化）。
pub async fn call_json(conn: &Conn, method: &str, params: Value) -> Value {
    call::<Value>(conn, method, params).await
}

/// 不 panic 的探测调用：实体可能尚未落库（initializing 窗口）时把业务错误
/// （如 -32011 not found）交给调用方当「未就绪」处理。
pub async fn try_call_json(
    conn: &Conn,
    method: &str,
    params: Value,
) -> Result<Value, ErrorObjectOwned> {
    let mut enriched = match params {
        Value::Object(map) => Value::Object(map),
        Value::Null => json!({}),
        other => panic!("params 必须是对象：{other}"),
    };
    if let Some(obj) = enriched.as_object_mut() {
        obj.insert("_token".into(), json!(conn.token));
        if flow_rpc_contract::is_write_method(method) {
            obj.entry("request_id")
                .or_insert_with(|| json!(uuid::Uuid::now_v7().to_string()));
        }
    }
    match conn.ws.request::<Value, _>(method, named(enriched)).await {
        Ok(value) => Ok(value),
        Err(ClientError::Call(err)) => Err(err),
        Err(other) => panic!("{method} 探测调用失败（传输层）：{other}"),
    }
}

/// 预期失败的调用：返回服务端业务错误对象（断言 code/message 用）。
/// 注入逻辑与 [`call`] 一致（token / request_id），但不做回执解包。
pub async fn call_err(conn: &Conn, method: &str, params: Value) -> ErrorObjectOwned {
    let mut enriched = match params {
        Value::Object(map) => Value::Object(map),
        Value::Null => json!({}),
        other => panic!("params 必须是对象：{other}"),
    };
    if let Some(obj) = enriched.as_object_mut() {
        obj.insert("_token".into(), json!(conn.token));
        if flow_rpc_contract::is_write_method(method) {
            obj.entry("request_id")
                .or_insert_with(|| json!(uuid::Uuid::now_v7().to_string()));
        }
    }
    match conn.ws.request::<Value, _>(method, named(enriched)).await {
        Ok(value) => panic!("{method} 本应失败，实际返回 {value}"),
        Err(ClientError::Call(err)) => err,
        Err(other) => panic!("{method} 预期业务错误，实际传输层错误：{other}"),
    }
}

/// 建工作流 → 存定义 → 发布，返回 (workflow_id, version)。
///
/// 09 权限模型：含内置副作用节点、且未声明权限块的定义，自动注入「恰好
/// 覆盖自身字面操作」的精确能力（见 [`crate::permissions`]）——存量用例
/// 测的是节点语义而不是权限。验证 legacy 门本身用 [`publish_legacy_workflow`]。
pub async fn publish_workflow(conn: &Conn, name: &str, definition: Value) -> (String, i64) {
    publish_legacy_workflow(
        conn,
        name,
        crate::permissions::with_static_permissions(definition),
    )
    .await
}

/// 原样发布（不注入权限块）：legacy 门、权限缺失等用例专用。
pub async fn publish_legacy_workflow(conn: &Conn, name: &str, definition: Value) -> (String, i64) {
    let created: Value = call(conn, "workflow.create", json!({ "name": name })).await;
    let workflow_id = created["workflow_id"].as_str().unwrap().to_string();
    let updated: Value = call(
        conn,
        "workflow.update",
        json!({ "workflow_id": workflow_id, "definition": definition }),
    )
    .await;
    let version = updated["version"].as_i64().unwrap();
    call::<Value>(
        conn,
        "workflow.publish",
        json!({ "workflow_id": workflow_id, "version": version }),
    )
    .await;
    (workflow_id, version)
}

/// run.start，返回 run_id（自动带上 workflow_version 断言）。
pub async fn start_run(conn: &Conn, workflow_id: &str, input: Value) -> String {
    let started: Value = call(
        conn,
        "run.start",
        json!({ "workflow_id": workflow_id, "input": input }),
    )
    .await;
    assert!(
        started["workflow_version"].is_i64(),
        "run.start 必须回工作流版本：{started}"
    );
    started["run_id"].as_str().unwrap().to_string()
}

/// 读取一次运行记录。
pub async fn get_run(conn: &Conn, run_id: &str) -> Value {
    call_json(conn, "run.get.view", json!({ "run_id": run_id })).await
}

/// 轮询 run.get.view 直到状态符合预期（超时即 panic 带最后观测值）。
pub async fn wait_run_status(
    conn: &Conn,
    run_id: &str,
    expected: &str,
    timeout: Duration,
) -> Value {
    let deadline = Instant::now() + timeout;
    #[allow(unused_assignments)]
    let mut last = Value::Null;
    loop {
        last = get_run(conn, run_id).await;
        if last["run"]["status"] == json!(expected) {
            return last;
        }
        if Instant::now() > deadline {
            panic!("等待 run {run_id} 到 {expected} 超时：{last}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 等待运行进入终态，返回终态记录；超时则 panic（带最后状态）。
pub async fn wait_run_terminal(conn: &Conn, run_id: &str, timeout: Duration) -> Value {
    let deadline = Instant::now() + timeout;
    #[allow(unused_assignments)]
    let mut last = Value::Null;
    loop {
        last = get_run(conn, run_id).await;
        let status = last["run"]["status"].as_str().unwrap_or_default();
        if matches!(status, "succeeded" | "failed" | "cancelled") {
            return last;
        }
        if Instant::now() > deadline {
            panic!("等待 run {run_id} 终态超时：{last}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// run.approve（裁决该节点当前 pending 的请求实例）。
pub async fn approve(
    conn: &Conn,
    run_id: &str,
    node_id: &str,
    operation_id: &str,
    request_hash: &str,
    scope: &str,
) -> Value {
    call_json(
        conn,
        "run.approve",
        json!({"run_id": run_id, "node_id": node_id, "operation_id": operation_id,
               "request_hash": request_hash, "scope": scope}),
    )
    .await
}

/// run.deny（必须带理由）。
pub async fn deny(
    conn: &Conn,
    run_id: &str,
    node_id: &str,
    operation_id: &str,
    request_hash: &str,
    reason: &str,
) -> Value {
    call_json(
        conn,
        "run.deny",
        json!({"run_id": run_id, "node_id": node_id, "operation_id": operation_id,
               "request_hash": request_hash, "reason": reason}),
    )
    .await
}

/// approvals.list（默认只看 pending）。
pub async fn approvals(conn: &Conn, run_id: Option<&str>) -> Value {
    call_json(conn, "approvals.list", json!({"run_id": run_id})).await
}

/// 轮询 approvals.list 直到该 run/node 出现 pending 询问，返回该条目。
pub async fn wait_pending_approval(
    conn: &Conn,
    run_id: &str,
    node_id: &str,
    timeout: Duration,
) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        let list = approvals(conn, Some(run_id)).await;
        if let Some(item) = list["items"].as_array().and_then(|items| {
            items
                .iter()
                .find(|item| item["run_id"] == json!(run_id) && item["node_id"] == json!(node_id))
        }) {
            return item.clone();
        }
        if Instant::now() > deadline {
            let run = get_run(conn, run_id).await;
            panic!(
                "等待 {run_id}/{node_id} 的 pending 审批超时：{list}，运行状态 {}，错误 {}",
                run["run"]["status"], run["run"]["error"]
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 订阅 run.event（journal v2 事件原形 + token）。
pub async fn subscribe(conn: &Conn, run_id: &str) -> jsonrpsee::core::client::Subscription<Value> {
    conn.ws
        .subscribe::<Value, _>(
            "run.subscribe",
            named(json!({
                "_token": conn.token,
                "run_id": run_id,
                "event_format": "v2",
                "from_seq": "0",
            })),
            "run.unsubscribe",
        )
        .await
        .expect("订阅失败")
}

/// 收订阅事件直到 run 的终态事件出现（或超时）。返回该 run 的事件序列。
pub async fn collect_run_events(
    sub: &mut jsonrpsee::core::client::Subscription<Value>,
    run_id: &str,
    timeout: Duration,
) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut events = Vec::new();
    loop {
        let msg = tokio::time::timeout_at(deadline, sub.next())
            .await
            .unwrap_or_else(|_| panic!("订阅在 {timeout:?} 内没收到 run {run_id} 的终态事件"));
        let Some(msg) = msg else {
            panic!("订阅流意外结束（run {run_id} 未终结）");
        };
        let envelope = msg.expect("订阅消息错误");
        if envelope["event"]["run_id"] == json!(run_id) {
            let terminal = matches!(
                envelope["event"]["kind"].as_str(),
                Some("run_completed") | Some("run_failed") | Some("run_cancelled")
            );
            events.push(envelope);
            if terminal {
                return events;
            }
        }
    }
}

/// webhook HTTP：`POST /hooks/<key>`（Bearer 部署 token + Idempotency-Key），
/// 返回 (状态码, 响应体文本)。
pub async fn http_post_hook(
    http_addr: std::net::SocketAddr,
    api_token: &str,
    key: &str,
    body: Option<&str>,
) -> (reqwest::StatusCode, String) {
    let mut request = reqwest::Client::new()
        .post(format!("http://{http_addr}/hooks/{key}"))
        .header("authorization", format!("Bearer {api_token}"))
        .header("idempotency-key", uuid::Uuid::now_v7().to_string());
    if let Some(body) = body {
        request = request
            .header("content-type", "application/json")
            .body(body.to_string());
    }
    let response = request
        .send()
        .await
        .unwrap_or_else(|e| panic!("webhook 请求失败：{e}"));
    let status = response.status();
    let text = response
        .text()
        .await
        .unwrap_or_else(|e| panic!("读取 webhook 响应失败：{e}"));
    (status, text)
}

pub const TIMEOUT: Duration = Duration::from_secs(20);
pub const SHORT: Duration = Duration::from_secs(5);
