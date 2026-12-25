// These fixtures pin the original execution contract; product_contract covers semantics 2.
//! 定义构造器（fixtures）+ 本地 HTTP stub 服务。
//!
//! HTTP stub 全部是确定性的「本地 TcpListener」（DESIGN.md §14 测试约定）：
//! 卡住 = 接受连接后不响应；断流 = 声明 Content-Length 但发一半即关闭；
//! 不依赖任何不可路由地址，也不依赖外部服务。

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

// ---- 定义构造器 ----

/// start → script → end。
pub fn linear_def(code: &str) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "n1", "type": "script", "name": "脚本", "params": {"code": code}},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "n1"},
            {"from": "n1", "to": "end"}
        ]
    })
}

/// start → condition → (true → t → end_t) / (false → f → end_f)。
/// 两个 end 是互斥分支的收尾（AND-join 合同不让它们合流，见 DESIGN.md §9.1）。
pub fn condition_def(expr: &str, true_code: &str, false_code: &str) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "cond", "type": "condition", "name": "条件",
             "params": {"expr": expr}},
            {"id": "t", "type": "script", "name": "真分支", "params": {"code": true_code}},
            {"id": "f", "type": "script", "name": "假分支", "params": {"code": false_code}},
            {"id": "end_t", "type": "end", "name": "真结束"},
            {"id": "end_f", "type": "end", "name": "假结束"}
        ],
        "edges": [
            {"from": "start", "to": "cond"},
            {"from": "cond", "to": "t", "port": "true"},
            {"from": "cond", "to": "f", "port": "false"},
            {"from": "t", "to": "end_t"},
            {"from": "f", "to": "end_f"}
        ]
    })
}

/// start → condition；false 分支是 script → human_task → end_f 的多层下游，
/// true 分支直接 end。用于钉住「跳过必须推进到不动点」。
pub fn skip_chain_def(expr: &str) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "cond", "type": "condition", "name": "条件", "params": {"expr": expr}},
            {"id": "end_t", "type": "end", "name": "真结束"},
            {"id": "d", "type": "script", "name": "中间步", "params": {"code": "return 'd';"}},
            {"id": "h", "type": "human_task", "name": "人工"},
            {"id": "end_f", "type": "end", "name": "假结束"}
        ],
        "edges": [
            {"from": "start", "to": "cond"},
            {"from": "cond", "to": "end_t", "port": "true"},
            {"from": "cond", "to": "d", "port": "false"},
            {"from": "d", "to": "h"},
            {"from": "h", "to": "end_f"}
        ]
    })
}

/// start → cond；true → s1 → join_end；false → s2 → join_end。
/// AND-join：一条入边 Unsatisfied 就整节点跳过。
pub fn join_skip_def(expr: &str) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "cond", "type": "condition", "name": "条件", "params": {"expr": expr}},
            {"id": "s1", "type": "script", "name": "左", "params": {"code": "return 'l';"}},
            {"id": "s2", "type": "script", "name": "右", "params": {"code": "return 'r';"}},
            {"id": "join_end", "type": "end", "name": "汇合结束"}
        ],
        "edges": [
            {"from": "start", "to": "cond"},
            {"from": "cond", "to": "s1", "port": "true"},
            {"from": "cond", "to": "s2", "port": "false"},
            {"from": "s1", "to": "join_end"},
            {"from": "s2", "to": "join_end"}
        ]
    })
}

/// start → 多分支 condition → 三条分支各接一个 script → end。
/// 分支按顺序短路：`input.n > 100` 走 big，`input.n > 10` 走 mid，都不命中走 else。
/// 出口端口名就是分支 id；输出是命中分支表达式的值（else 为 null）。
pub fn multi_branch_def() -> Value {
    json!({
        "semantics": 2,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "pick", "type": "condition", "name": "分流", "params": {"cases": [
                {"id": "big", "label": "大额", "expr": "input.n > 100"},
                {"id": "mid", "label": "中等", "expr": "input.n > 10"}
            ]}},
            {"id": "big_out", "type": "script", "name": "大额", "params": {"code": "return {path: 'big', value: nodes.pick};"}},
            {"id": "mid_out", "type": "script", "name": "中等", "params": {"code": "return {path: 'mid', value: nodes.pick};"}},
            {"id": "else_out", "type": "script", "name": "其余", "params": {"code": "return {path: 'else', value: nodes.pick};"}},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "pick"},
            {"from": "pick", "to": "big_out", "port": "big"},
            {"from": "pick", "to": "mid_out", "port": "mid"},
            {"from": "pick", "to": "else_out", "port": "else"},
            {"from": "big_out", "to": "end"},
            {"from": "mid_out", "to": "end"},
            {"from": "else_out", "to": "end"}
        ]
    })
}

/// start → human_task → end。
pub fn human_def() -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "h", "type": "human_task", "name": "人工", "params": {"prompt": "请审批"}},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "h"},
            {"from": "h", "to": "end"}
        ]
    })
}

/// start → input → end。fields 逐项 {"key","label"?,"default"?}。
pub fn input_def(fields: Value) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "i", "type": "input", "name": "输入", "params": {"fields": fields}},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "i"},
            {"from": "i", "to": "end"}
        ]
    })
}

/// start → http_call → end。
pub fn http_def(method: &str, url: &str) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "call", "type": "http_call", "name": "请求",
             "params": {"method": method, "url": url}},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "call"},
            {"from": "call", "to": "end"}
        ]
    })
}

/// 全参数 http_call（headers / body / 重试策略 / 超时）。
pub fn http_def_full(params: Value) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "call", "type": "http_call", "name": "请求", "params": params},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "call"},
            {"from": "call", "to": "end"}
        ]
    })
}

/// start → s1 → end_a；start → s2 → end_b（两个 end → 输出按节点 id 映射）。
pub fn multi_end_def() -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "s1", "type": "script", "name": "一", "params": {"code": "return 1;"}},
            {"id": "s2", "type": "script", "name": "二", "params": {"code": "return 2;"}},
            {"id": "end_a", "type": "end", "name": "结束一"},
            {"id": "end_b", "type": "end", "name": "结束二"}
        ],
        "edges": [
            {"from": "start", "to": "s1"},
            {"from": "start", "to": "s2"},
            {"from": "s1", "to": "end_a"},
            {"from": "s2", "to": "end_b"}
        ]
    })
}

/// start → s1, s2 → end（AND-join 两汇都满足 → end 输出为前驱映射）。
pub fn multi_pred_def() -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "s1", "type": "script", "name": "一", "params": {"code": "return 'a';"}},
            {"id": "s2", "type": "script", "name": "二", "params": {"code": "return 'b';"}},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "s1"},
            {"from": "start", "to": "s2"},
            {"from": "s1", "to": "end"},
            {"from": "s2", "to": "end"}
        ]
    })
}

/// start → script(抛错) → end。
pub fn failing_def(code: &str, retry: Option<Value>) -> Value {
    let mut params = json!({ "code": code });
    if let Some(retry) = retry {
        params["retry"] = retry;
    }
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "boom", "type": "script", "name": "炸", "params": params},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "boom"},
            {"from": "boom", "to": "end"}
        ]
    })
}

/// start → sub_workflow(→ child_wf) → end。
pub fn sub_def(child_wf: &str) -> Value {
    json!({
        "semantics": 1,
        "nodes": [
            {"id": "start", "type": "start", "name": "开始"},
            {"id": "sub", "type": "sub_workflow", "name": "子流程",
             "params": {"workflow_id": child_wf}},
            {"id": "end", "type": "end", "name": "结束"}
        ],
        "edges": [
            {"from": "start", "to": "sub"},
            {"from": "sub", "to": "end"}
        ]
    })
}

/// 把 sub_workflow 定义里的目标 workflow_id 填上（深度链建流时用）。
pub fn set_sub_wf(def: &mut Value, child_wf: &str) {
    for node in def["nodes"].as_array_mut().unwrap() {
        if node["type"] == json!("sub_workflow") {
            node["params"]["workflow_id"] = json!(child_wf);
        }
    }
}

/// 深度上限用例：n 层链，第 i 层调用第 i+1 层，最内层是普通线性流。
/// 返回时 sub_workflow 的目标 id 是占位符，调用方创建完全部工作流后
/// 用 [`set_sub_wf`] 逐层回填，再 update/publish。
pub fn deep_chain_defs(depth: usize) -> Vec<Value> {
    let mut defs = Vec::with_capacity(depth);
    for level in 0..depth {
        if level + 1 == depth {
            defs.push(linear_def("return { leaf: true };"));
        } else {
            defs.push(sub_def("__CHILD__"));
        }
    }
    defs
}

// ---- HTTP stub ----

/// 把 HTTP 状态码映射成一句人类可读的原因。
fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        409 => "Conflict",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

/// 构造一个完整的 HTTP 响应字节流（状态行 + 头 + 体）。
fn response_bytes(status: u16, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        reason(status),
        body.len()
    )
    .into_bytes()
}

/// 读一个 HTTP 请求（请求头 + 按 Content-Length 读 body），返回 (头文本, body)。
async fn read_request(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > 64 * 1024 {
            return None;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let content_length = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let mut body = buf[head_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    Some((head, body))
}

/// 本地 HTTP stub。Drop 时 abort accept 循环。
pub struct StubHttp {
    pub addr: SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
    handle: tokio::task::JoinHandle<()>,
    /// hang 模式下持有的连接（不响应，进程结束自然释放）。
    _held: Option<Arc<Mutex<Vec<TcpStream>>>>,
}

impl StubHttp {
    /// 已收到的请求路径列表（断言用）。
    pub fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    /// 已收到的请求路径，按到达顺序。
    pub fn paths(&self) -> Vec<String> {
        self.requests()
            .iter()
            .filter_map(|head| head.split(' ').nth(1).map(str::to_owned))
            .collect()
    }

    /// 等到收到第 `count` 个请求。
    pub async fn wait_requests(&self, count: usize) {
        tokio::time::timeout(crate::TIMEOUT, async {
            while self.requests.lock().unwrap().len() < count {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("等不到第 {count} 个请求：{:?}", self.paths()));
    }

    /// 拼出 stub 服务的完整 URL。
    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// 在 127.0.0.1:0 上绑定一个监听器，返回监听器与地址。
    async fn bind() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定 stub 端口失败");
        let addr = listener.local_addr().expect("读取 stub 端口失败");
        (listener, addr)
    }

    /// 按请求序号依次返回 statuses 中的状态码（最后一个重复）；body 为 JSON。
    pub async fn json_sequence(statuses: Vec<u16>) -> StubHttp {
        let (listener, addr) = Self::bind().await;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let counter = Arc::new(AtomicUsize::new(0));
        let rec = requests.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let Some((head, _body)) = read_request(&mut stream).await else {
                    continue;
                };
                rec.lock().unwrap().push(head);
                let index = counter.fetch_add(1, Ordering::SeqCst);
                let status = statuses[index.min(statuses.len() - 1)];
                let body = json!({ "attempt": index + 1 }).to_string();
                let _ = stream.write_all(&response_bytes(status, &body)).await;
                let _ = stream.flush().await;
                let _ = stream.shutdown().await;
            }
        });
        StubHttp {
            addr,
            requests,
            handle,
            _held: None,
        }
    }

    /// 固定状态码 + JSON body。
    pub async fn fixed(status: u16, body: Value) -> StubHttp {
        let (listener, addr) = Self::bind().await;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let rec = requests.clone();
        let payload = body.to_string();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let Some((head, _body)) = read_request(&mut stream).await else {
                    continue;
                };
                rec.lock().unwrap().push(head);
                let _ = stream.write_all(&response_bytes(status, &payload)).await;
                let _ = stream.flush().await;
                let _ = stream.shutdown().await;
            }
        });
        StubHttp {
            addr,
            requests,
            handle,
            _held: None,
        }
    }

    /// 接受连接后永远不响应（http_call 确定性地挂在请求里）。
    pub async fn hang() -> StubHttp {
        let (listener, addr) = Self::bind().await;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let held = Arc::new(Mutex::new(Vec::new()));
        let rec = requests.clone();
        let stash = held.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                // 只读到请求头即止：连接已建立、请求已写入，随后无限期挂住
                if let Some((head, _)) = read_request(&mut stream).await {
                    rec.lock().unwrap().push(head);
                }
                stash.lock().unwrap().push(stream);
            }
        });
        StubHttp {
            addr,
            requests,
            handle,
            _held: Some(held),
        }
    }

    /// 收到请求后先挂着，放行（发送 `true`）以后一律答 200。
    pub async fn gated() -> (StubHttp, watch::Sender<bool>) {
        let (listener, addr) = Self::bind().await;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let (release, gate) = watch::channel(false);
        let rec = requests.clone();
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let (rec, mut gate) = (rec.clone(), gate.clone());
                tokio::spawn(async move {
                    let Some((head, _body)) = read_request(&mut stream).await else {
                        return;
                    };
                    rec.lock().unwrap().push(head);
                    if gate.wait_for(|open| *open).await.is_ok() {
                        let _ = stream.write_all(&response_bytes(200, "{}")).await;
                        let _ = stream.shutdown().await;
                    }
                });
            }
        });
        let stub = StubHttp {
            addr,
            requests,
            handle,
            _held: None,
        };
        (stub, release)
    }

    /// 声明 Content-Length: declared，只发 sent 字节就断开（响应体断流 → retryable）。
    pub async fn truncate(declared: usize, sent: &str) -> StubHttp {
        let (listener, addr) = Self::bind().await;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let rec = requests.clone();
        let payload = sent.to_string();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let Some((head, _body)) = read_request(&mut stream).await else {
                    continue;
                };
                rec.lock().unwrap().push(head);
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {declared}\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(payload.as_bytes()).await;
                let _ = stream.flush().await;
                let _ = stream.shutdown().await;
            }
        });
        StubHttp {
            addr,
            requests,
            handle,
            _held: None,
        }
    }
}

impl Drop for StubHttp {
    /// 关闭 stub 服务（Drop 时自动收尾）。
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// 节点 id → 时间线节点的便捷查找。
pub fn timeline_node<'a>(timeline: &'a Value, node_id: &str) -> &'a Value {
    timeline["nodes"]
        .as_array()
        .unwrap_or_else(|| panic!("timeline 没有 nodes：{timeline}"))
        .iter()
        .find(|n| n["id"] == json!(node_id))
        .unwrap_or_else(|| panic!("timeline 里没有节点 {node_id}：{timeline}"))
}

// ---- 09 权限模型夹具：给副作用节点定义生成精确 permissions 块 ----

/// 顶层 permissions 块（execute 模式）。
pub fn permissions_block(allow: Value) -> Value {
    json!({"version": 1, "mode": "execute", "allow": allow})
}

/// Net 能力条目（methods + url_prefix）。
pub fn net_cap(id: &str, method: &str, prefix: &str, approval: &str) -> Value {
    json!({"id": id, "action": "net", "methods": [method], "url_prefix": prefix,
           "approval": approval})
}

/// Secret 能力条目。
pub fn secret_cap(id: &str, name: &str, approval: &str) -> Value {
    json!({"id": id, "action": "secret", "names": [name], "approval": approval})
}

/// 给 start → http_call → end 定义按当前 URL 生成 auto/ask 的权限块并升级
/// semantics=2。对 http_def / http_def_full 产物直接可用。
pub fn governed_http_def(method: &str, url: &str, approval: &str) -> Value {
    let mut definition = http_def(method, url);
    definition["semantics"] = json!(2);
    // URL → 前缀（同 scheme://host:port/path 全量匹配）。
    definition["permissions"] =
        permissions_block(json!([net_cap("call-net", method, url, approval)]));
    definition
}

/// 任意定义升级为受管定义：注入顶层 permissions 块与 semantics=2。
pub fn governed(definition: &Value, allow: Value) -> Value {
    let mut governed = definition.clone();
    governed["semantics"] = json!(2);
    governed["permissions"] = permissions_block(allow);
    governed
}
