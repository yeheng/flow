# ADR 0002 · SQLite 提交边界与整次 Run 委托恢复

2026-12-19，已采用。适用于单写者 Master 和整次 Run 委托。

## 决策

`flow.sqlite` 以单次 SQLite 提交持久化事实、当前行、回执和对应值。格式 v5
使用事务摘要链。见 [表结构](../../crates/storage/flow-journal/src/schema.sql)
和 [提交实现](../../crates/storage/flow-journal/src/sqlite.rs)。

对于发往 Runner 的取消、信号和人工裁决，Master 在 `Command.payload.delivery`
中写入命令 ID、根 Run、目标 Run、请求键与命令正文或正文引用。只有提交成功后
才允许投递。客户端仍按原有 scope、请求 ID 和指纹查询及重试。请求 ID 缺失时
内部调用生成独立命令 ID，跨次调用无法去重。

`workflow-dispatch.sqlite` 独立保存注册、权限、分配、同步状态和投递队列。
投递器按 LSN 读取已经提交的意图，在同一个 Dispatch 事务中写入命令和消费水位。
水位绑定 Journal 身份。重放保留命令 ID、队列顺序和确认状态。拒单后可重新分配，
撤销尚未授权执行的归属时按原命令 ID 重投。Runner 以命令 ID 作为本地幂等键。

## 故障与恢复

| 中断位置 | 恢复行为 |
| --- | --- |
| 业务提交之前 | 无新投递，客户端可用原请求 ID 重试 |
| 业务提交之后、投递事务完成之前 | 回执已生效，按水位补投 |
| Agent 应用之后、ACK 之前 | 原命令 ID 重投，由 Agent 本地回执去重 |
| 改派过程中导出失败或新分配未写入 | 保留原分配、回传进度和命令确认，后续领取重新评估改派资格 |
| Run 终态之后、分配关闭之前 | 启动和周期对账关闭分配，未确认命令标记为 unconfirmed |
| 投递库身份不匹配或水位超前 | 停止恢复，核对成对备份，禁止手改水位 |

Master 启动时对已有调度库执行对账，运行中每 10 秒检查一次。领取与在线授权
先处理未投影的意图，投影失败时拒绝继续放行。已签发的离线许可仍受原期限约束，
无法保证即时撤销。投递提供至少一次尝试，外部操作仍遵守独立的授权与裁决规则。

## 代价和边界

两个库仍需一起备份。命令投影可以从新事实重放，注册信息、分配、历史 ACK 和旧版
队列不能仅靠 Journal 重建。首次对账需要扫描尚无水位的历史，后续从已提交水位继续。
旧版 Master 不理解新投递意图，回退必须使用升级前的完整备份。

回归入口为 `cargo test -p flow-backend --lib dispatcher_manager`。
端到端验证见 [WebSocket 测试](../../crates/flow-test/e2e-remote/tests/workflow_agent_websocket.rs)。
