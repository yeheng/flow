# 第三方 agent 运行时来源与升级流程

`agent-core` 和 `agent-host` 裁剪自第三方 agent 运行时。它们曾位于
`crates/flow-harness-agent-core` 与 `crates/flow-harness-agent-host`，
现在与 Harness 自定义节点实现一起放在 `custom-nodes/harness/`，共享根 workspace。

循环、provider、工具进程和会话状态机在 `flow-harness-node` 进程内执行。
执行器链接 `flow-harness-protocol` 的 DTO，通过 `flow-custom-node-sdk` 与节点进程通信。
core 与 host 的实现类型留在自定义节点包内。

## 升级

1. 对照上游 tag，合并 agent 循环、provider、类型和 headless 装配的相关修改。
2. 在根目录运行本包和 Flow 的回归测试。端到端用例使用真实节点进程和测试 provider。
3. 方法、事件或错误码变化时，同步更新 [Harness 方法契约](README.md)。

```sh
cargo build -p flow-harness-node -p flow-node-runtime --bins --locked
cargo test -p agent-core -p agent-host -p flow-harness-protocol -p flow-harness-node --locked
cargo test -p flow-e2e --test agent_isolation --test agent_lifecycle \
                        --test agent_provider --test agent_workdir --locked
```
