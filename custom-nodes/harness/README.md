# Harness 自定义节点包

`harness` 的 `agent` 模式由独立进程 `flow-harness-node` 执行。包内各 Rust
项目共享 Flow 根 workspace 和锁文件。

```text
custom-nodes/harness/
  node/          flow-harness-node 进程与 custom-node.toml
  protocol/      agent/* 方法的请求、响应、通知及错误码
  agent-core/    agent 循环、provider、消息与工具类型
  agent-host/    会话状态机、headless 装配、权限与清理
```

## 方法层契约（wire 之上的 `agent/*`）

宿主 `flow-executor` 通过自定义节点 SDK 与该进程通信，复用
`initialize` 握手与 `$/cancelRequest`。方法 DTO 定义在 `protocol/`。
[自定义节点线协议](../../docs/protocol/wire.md)

### `agent/runTurn`（request，宿主 → 节点进程）

```json
{
  "spec": {
    "base_url": "https://…", "model": "…", "api": "openai|anthropic",
    "proxy": null, "max_turns": 4, "max_tool_calls_per_turn": null,
    "max_tokens": null, "tool_timeout_secs": null
  },
  "api_key": "…", "prompt": "…", "workdir": "/…", "roots": "/…",
  "permission": {
    "execution_mode": "execute", "policy_digest": "…", "managed": true
  }
}
```

`permission` 可省略（`None` = legacy 未受管回合；生产 master 会下发受管权限）。
受管回合里工具动作经 `permission/request` 反向请求宿主裁决，通道断开或未协商
`master_permit_v1` 时 fail closed。

成功响应（result）：

```json
{ "text": "…", "stop_reason": "end_turn", "error": null, "exit_code": 0 }
```

- `exit_code` 语义与原 runner 契约一致：`0` 完成 / `1` 回合失败或
  max_turns 耗尽 / `130` 中止。判定规则「只看末条 assistant」（保守方向：
  把失败判成成功会掩盖工具副作用）。
- `text` 不在节点进程侧截断；宿主按 8 MiB 上限校验原始 outcome，超限时该次运行判业务失败并保留原始 outcome。

### 错误码（应用段，宿主据此分派恢复语义）

| 码 | 含义 | 宿主处置 |
| --- | --- | --- |
| -32010 | 装配/环境失败（规格非法、代理不可用、临时根不可建） | 确定性失败（Business），重试无意义 |
| -32011 | 回合失败（provider 错误、取消、通道中断） | 不确定失败（Uncertain） |

### `agent/event`（notification，节点进程 → 宿主，回合期间）

只携带**元信息**——隐私边界在投影时执行（正文/thinking/参数/结果体/
prompt 在 wire 上不存在，不是被过滤）：

| kind | 字段 |
| --- | --- |
| `turn_start` | — |
| `provider_request` | `model` |
| `provider_response` | `stop_reason`, `tools`, `input_tokens`, `output_tokens`, `ms` |
| `tool_start` | `id`, `name` |
| `tool_end` | `id`, `name`, `is_error`, `ms` |
| `turn_end` | `tool_results`, `errors`, `ms` |
| `agent_end` | — |
| `error` | —（详情只进最终响应） |

### 取消

`$/cancelRequest { "id": <runTurn 的请求 id> }` → 触发回合的 CancelSignal；
回合以 `-32011`（turn cancelled 类）收口。宿主侧整体回收靠进程组击杀
（节点进程与执行器同进程组）。

## 进程与环境契约

- 定位：通过 `custom-node.toml` 部署，或使用执行器同目录下的 `flow-harness-node`。
  可用 `FLOW_HARNESS_NODE_BIN` 显式指定默认入口。
- 环境：白名单快照（PATH/HOME/FLOW_HOME/…，与执行器同源，见
  flow-dispatcher `execution_protocol::environment`）+ `RUST_LOG`；凭据类
  变量不进入。API key 只经请求参数过通道。
- 回连承载（非 unix）：`PROC_IPC_ADDR` 回连 + `PROC_IPC_TOKEN` 在
  initialize 响应回验（wire.md §3.5）。

## 构建与测试

```sh
cargo build -p flow-harness-node -p flow-node-runtime --bins --locked
cargo test -p flow-harness-node -p flow-harness-protocol --locked
cargo test -p flow-e2e --test agent_isolation --test agent_lifecycle \
                        --test agent_provider --test agent_workdir --locked
```
