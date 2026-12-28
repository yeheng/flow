# 04 · 多 executor 与远程执行（§7）

> 本文是 [DESIGN.md](../DESIGN.md) 的分篇。章节编号与全文一致；总索引与核心抉择见 [DESIGN.md](../DESIGN.md)。

## 7. 多 executor 与远程执行

一个 master 管理一个 SQLite 数据目录，并通过本地 IPC 或远程 agent 扩展计算容量。
远程 agent 的连接、心跳、容量、drain 与断线对账继续保留；它们不承担 master 接管。
PG 节点注册中心及其配置、RPC、前端和租约准入已删除；后续有明确的多控制平面需求时另行设计。

### 7.1 remote 模式架构

```mermaid
graph TB
    subgraph MASTER["master 机（唯一权威）"]
        BE["JournalBackend"]
        COORD["Coordinator<br/>limit = 16 (A_MAX)"]
        AM["AgentManager<br/>agents / bindings 两张 BTreeMap<br/>（会话上限 MAX_AGENT_SESSIONS = 256）"]
        GS["global_slots<br/>Semaphore(A_MAX = 16)"]
        BE --> COORD
        COORD --> AM
        AM --> GS
    end

    subgraph NET["mTLS（CN 即 agent_id）或 WSS（token 反查身份）<br/>地址由 [execution.remote].control_addr 配置"]
    end

    subgraph A1["agent-1（slots=4）"]
        R1["Relay<br/>binding: dispatch→executor"]
        P1["本地执行器池 ×4"]
        R1 --> P1
    end

    subgraph A2["agent-2（slots=8）"]
        R2["Relay"]
        P2["本地执行器池 ×8"]
        R2 --> P2
    end

    AM -->|"AgentHello/AgentWelcome"| NET
    NET --> R1
    NET --> R2
    R1 -->|"AgentHello{slots:4}"| NET
    R2 -->|"AgentHello{slots:8}"| NET
    R1 -->|"Routed 信封 / CapacityReport / Resume"| AM
    R2 -->|"Routed 信封 / CapacityReport / Resume"| AM

    style MASTER fill:#ffe,stroke:#333,stroke-width:2px
```

**关键结构**：

- **单条上联，双向复用**。v9 postcard 单流：agent 到 master 只有一条物理连接，
  所有帧（控制语义与 data 语义）都在它上面跑，靠 `frame_limit()` 按消息类型分
  预算，不靠物理分通道。`FAIR_TURN_BYTES = 64 KiB` / `FAIR_TURN_FRAMES = 4` 做
  多个 dispatch 之间的公平轮转，防止一个大数据量 dispatch 饿死其他 dispatch。
- **有界积压，不用无界队列**。`PER_EXECUTOR_QUEUE = 8`（每执行器）、
  `UPLINK_OUT_QUEUE = 256` 帧、`UPLINK_OUT_BYTES = 8 MiB`。背压是**混合机制**：
  每执行器队列满是暂停读取该执行器（端到端背压）；上联字节预算满是挂起等待释放；
  master 侧 SendBacklog 溢出与 agent 侧积压超限才**退错误终止会话**——让上层
  感知故障，而不是把内存吃光。
- **准入是两级**：全局 `global_slots` 信号量（`A_MAX` 级）+ 每 agent 的
  `slots_total`（`CapacityReport` 动态上报）。`used < slots_total` 才允许 bind。
  会话数量另有 `MAX_AGENT_SESSIONS = 256` 上限（握手并发与已注册身份数量共用）。
- **drain 中的 agent 直接从候选中剔除**。master 收到 drain 请求先置 `draining`
  标志，选 agent 时直接跳过；agent 侧 drain 中收到 `BindExecutor` 也直接拒绝。
  agent 的 `CapacityReport` 恒报配置的 `slots`，不归零——早期「slots 回收为 0、
  used=0 排在最后」的方案反而会让 drain agent **最优先**被选中，已被代码否决。

### 7.2 agent 注册与会话生命周期

```mermaid
sequenceDiagram
    autonumber
    participant AG as flow-agent
    participant AM as AgentManager

    AG->>AM: TLS 连接（mTLS：agent_id 即客户端证书 CN；<br/>WSS：x-flow-agent-id 头 + token 反查身份）
    AG->>AM: AgentHello{version, agent_boot_id, build, capabilities, slots}
    AM->>AM: 校验 version == PROTOCOL_VERSION（不符即 Reject 断链）
    AM->>AM: 校验 capabilities ⊇ [relay, resource_report, reconnect]
    AM->>AM: 校验 agent_id/boot_id 非空且 ≤ IDENTITY_MAX_BYTES(128)
    AM->>AM: 登记 agents[agent_id]（数量受 MAX_AGENT_SESSIONS 约束，<br/>并发由 global_slots + slots_total 两道闸约束）
    AM->>AG: AgentWelcome{version, agent_id, journal_id, master_epoch,<br/>link_session_id, heartbeat_ms, agent_window_bytes}
    Note over AG,AM: journal_id / master_epoch 取 AgentManager 构造时的固定值，<br/>不走逐会话 inspect；link_session_id 本次上联的唯一标识

    loop 运行期
        AG->>AM: CapacityReport{capacity}
        AM->>AM: slots_total.store(capacity.slots)
        AG->>AM: Heartbeat（每 2s）
        Note over AM: 上联看门狗把任何入站帧计为活跃证据；<br/>静默超过 10s → 结束会话并注销注册（无 Suspect 中间态）
    end

    alt 主动断开
        AG--xAM: 连接关闭
        Note over AM: 本地执行器保留等对账，不立即杀
    end
```

**`agent_boot_id` 与 `link_session_id` 的分工**：前者标识 agent 进程的一次启动
（跨重连不变），后者标识一条物理连接（每次重连都新）。Resume 对账用
`executor_boot_id` 判断「本地执行器是否还是原来那个」——boot 变了就必须对账，
不能假定续跑。「Suspect」一词只出现在 agent 侧（断线后保留执行器、停新绑定的
运行状态），master 侧只有「静默超时即断开会话」一种行为。

### 7.3 远程数据流动图

```mermaid
flowchart TB
    subgraph M["master"]
        C["Coordinator"]
        AM["AgentManager"]
        C -->|"Attempt"| AM
    end

    subgraph RELAY["agent（中继层）"]
        UNW["unwrap_from_master<br/>剥 RouteEnvelope"]
        BIND["binding:<br/>dispatch_id → (executor_id, executor_boot_id)"]
        WRAP["wrap_to_master<br/>重新包信封"]
        UNW --> BIND
        BIND --> WRAP
    end

    subgraph EXE["agent 本机执行器"]
        X["flow-executor"]
    end

    AM -->|"Routed{envelope, Execute}"| UNW
    UNW -->|"Execute"| X
    X -->|"AuditBatch / Result"| WRAP
    WRAP -->|"Routed{envelope, AuditBatch}"| AM

    AM -.->|"值字节从 journal 值存储读出<br/>256KiB/块"| X
    X -.->|"结果字节回写 journal 值存储"| AM

    style BIND fill:#bbf,stroke:#333
```

**agent 是哑中继，不是第二个决策点**。它的全部职责是：

1. 收到 `Routed` 信封，按 `dispatch_id` 找到本地绑定，剥掉信封转发给执行器；
2. 把执行器的上行消息按 `dispatch_id` 重新包上 `Routed` 信封发回 master；
3. 按字节/帧预算做公平轮转与有界退避。

**它不做**：gate 判定、审计屏障、授权决策、结果提交。所有裁决都在 master，
因为只有 master 持有 journal（C5）。

### 7.4 远程派发时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as Coordinator(master)
    participant AM as AgentManager
    participant AG as flow-agent
    participant X as 远端 flow-executor
    participant W as Journal 写者

    C->>AM: execute(attempt, node, predecessors)
    AM->>AM: global_slots.acquire()
    AM->>AM: 选 agent：used < slots_total，非 drain
    AM->>AG: BindExecutor{executor_id, dispatch_id}
    AG->>X: spawn flow-executor + Hello/Welcome
    X->>AG: Hello{capabilities ⊇ [execute,js,http,transfer]}
    AG->>AG: relay.bind（本地 Hello 之后登记路由）
    AG->>AM: BindExecutorAck
    Note over AM,X: journal_id / master_epoch 由 agent 在本地握手时下发执行器；<br/>任务面（input/predecessors/params 声明）随下一条 Execute 下发
    AM->>AG: Routed{Execute}
    AG->>AG: unwrap_from_master → Execute
    AG->>X: Execute

    X->>AG: AuditBatch{[input_prepared]}
    AG->>AM: Routed{AuditBatch}
    AM->>W: append(input_prepared, audit_seq=1) → fsync
    W-->>AM: Commit
    AM->>AG: Routed{AuditAck(1)}

    loop 审计流
        X->>AG: AuditBatch
        AG->>AM: Routed{AuditBatch}
        AM->>W: append(audit_seq=N) → fsync
        AM->>AG: Routed{AuditAck(N)}
    end

    X->>AG: Result
    AG->>AM: Routed{Result}
    AM->>W: append(NodeCompleted, sealed_through=N) → fsync
    W-->>AM: Commit
    AM->>AG: Routed{ResultCommitted}
    AG->>X: ResultCommitted
    AM->>AM: 释放 agent slot（used -= 1）
    AM-->>C: Ok(())
```

**与单机 IPC 的差异只有三处**：多一层 `Routed` 信封拆包、多一次 `BindExecutor`
握手、多一套 `CapacityReport` 准入。**协议消息集合完全相同**——同一套
`Message` enum，同一个握手顺序，同一组屏障条件。这正是「三条链路」设计的意义：
换部署形态不需要换执行语义。

### 7.5 断线重连与 Resume 对账（remote 模式的核心难点）

这是整个系统里最容易做错的地方，所以单独一节。**问题**：上联断了，master 不知道
远端执行器到底执行到哪一步——可能审计还没传完，可能结果已经算出来但没上报，
甚至可能外部操作的副作用已经发生。

```mermaid
sequenceDiagram
    autonumber
    participant AG as flow-agent
    participant AM as AgentManager
    participant ST as State(折叠态)
    participant W as Journal 写者

    Note over AG,AM: 上联断开（网络抖动 / agent 重启）
    Note over AM: 本地执行器不杀，等对账

    AG->>AM: 重新 TLS 连接 + AgentHello（新 link_session_id，同 agent_boot_id）
    AM->>AG: AgentWelcome{journal_id, master_epoch, 新 link_session_id}

    AG->>AG: 快照本地 handles<br/>(dispatch_id, executor_boot_id, state,<br/>durable_audit_seq, result_id,<br/>result_last_audit_seq, lost_data, forced_kill)
    AG->>AG: relay 重新 bind 全部 dispatch（新会话的路由登记）

    loop 分页，每页 ≤ RESUME_PAGE_MAX(128)
        AG->>AM: Resume{items, page, more}
        Note over AM: 裁决期间可能抢先到达 Routed Cancel/ResultCommitted<br/>（这是对账动作本身，显式应用、幂等）
        AM->>ST: adjudicate_against_journal(每项)
        AM->>AG: ResumeReply{decisions, page}
        AG->>AG: 应用裁决：AlreadyCommitted/CancelAndDrain/<br/>ReconcileRequired → 置 committed / cancel / unbind+remove
    end

    alt UploadOnly{durable_audit_seq}
        Note over AG,AM: 续跑：执行器重传缺失审计，权威游标由重挂后的 ack 流传达
    else SubmitExistingResult
        Note over AG,AM: 结果已在执行器手里，补提交流程
    else AlreadyCommitted
        Note over AG,AM: 结果已落权威，置 committed 让执行器退出
    else CancelAndDrain
        Note over AG,AM: run 终态/派发被替代 → 取消并回收
    else ReconcileRequired
        Note over AG,AM: boot 不符或数据缺口且无封口结果 → 不透明重跑，转人工
    end
```

**裁决决策树**（`adjudicate_against_journal`，严格按序）：

```
run 不存在                       → CancelAndDrain
run 已终态                       → CancelAndDrain
node 不存在                      → CancelAndDrain
node.dispatch_id != item 的       → CancelAndDrain   （派发已被替代）
attempt 不存在                   → CancelAndDrain
attempt.result.is_some()         → AlreadyCommitted
bound_boot != item.executor_boot_id → ReconcileRequired
item.lost_data && result_id.is_none() → ReconcileRequired
item.result_id.is_some()         → SubmitExistingResult
否则                             → UploadOnly{durable_audit_seq: attempt.audit_seq}
```

**为什么 `bound_boot` 不匹配就要对账**：执行器进程重启过，它的内存状态全部丢失。
此时既不能假定它记得自己算到哪，也不能假定它没算——只有显式核对（人去看外部系统）
才安全。这与 C4 是同一条规则：**不知道就不动**。

### 7.6 drain：优雅收工

```mermaid
sequenceDiagram
    autonumber
    participant OPS as 运维
    participant AM as AgentManager(master)
    participant AG as flow-agent
    participant X as 远端执行器

    OPS->>AM: AgentManager::drain(agent_id, grace)
    AM->>AM: 置 draining 标志（不再被选作新派发目标）
    AM->>AG: Message::Drain
    Note over AG: CapacityReport 恒报配置 slots；<br/>drain 中收到 BindExecutor 直接拒绝

    loop 宽限期（grace，缺省 5s）
        X->>AG: 在飞派发继续跑完 / 上报结果
        AG->>AM: Routed{Result} ...
        AM->>AM: 正常提交 + 释放 slot
    end

    alt 宽限期内全部完成
        AG->>AM: DrainComplete
        AM->>AM: 移除 agent session
    else 超时
        AG->>AG: agent 本地判断截止到期，自行 cancel_all，<br/>kill 并 wait/reap 全部本地执行器
    end

    Note over AM: drain 后 agent 退出且不重连；<br/>未完成派发由 master 按 attach 超时按 Lost 处理
```

**现状说明**：这里的 `AgentManager::drain` 是传统 remote Worker 中继的 drain，入口目前只有测试与 e2e（`AgentManager::drain` 在 remote-e2e 中调用），产品面尚无运维命令接线；整次 Run Runner 的排空/恢复走的是 §7.8 的 `flow-cli journal agents drain/resume`。超时被杀的派发与断线共用同一套
AttachOutcome 机制（master 派发方按 durable 等待超时放弃、按 Lost 处理并发起
Cancel），但**不会发生 §7.5 的 Resume 对账**——drain 后 agent 不再重连。
「drain 与崩溃走同一条对账路径」仅在机制同源的意义上成立。

### 7.7 控制平面范围

每个数据目录只由一个 master 持有，本地目录锁与 SQLite 单写者约束继续生效。
执行端的 master_epoch、dispatch 身份和结果对账保持原有规则。
当前没有跨 master 的节点注册、租约、接管或日志复制功能；不为未来需求保留注册表脚手架。
journal-cluster 注册中心已随 git 提交 `cdf593a` 裁剪：存量 `[journal.cluster]` 配置
显式报 unknown field 错误，`journal.cluster.*` RPC 方法返回 -32601。

异机恢复演练与自动接管的准入条件见[ADR 0003（暂缓实施）](../adr/0003-distributed-control-plane.md)。


### 7.8 整次 Run 委托

工作流声明 `runs_on` 时，Master 冻结定义和执行策略，将整个 Run 分配给满足
标签、能力、槽位和工作流权限的 Runner。Runner 通过 `/workflow-agents/v1`
注册、接收分配、续租并回传事实和结果。Runner 的本地 Journal 保存该分配和
本地执行事实，Master 的 `flow.sqlite` 保存 Run、终态、命令回执及远程投递意图，
`workflow-dispatch.sqlite` 保存注册、授权、分配、待投递命令和回传进度。

尚未落入 Runner Journal 的分配可以拒收，待投递命令随 Run 保留。已获在线资格
或签发离线许可的分配通过续租、重连和结果回执继续对账。Master 停机后的官方
备份会校验并一起发布两份 SQLite 快照，恢复以整个备份目录为单位。
部署和管理命令见 [整次 Run 部署](../OPS.md#d-整次-workflow-由-agent-执行)。

#### 领取顺序与容量

1. 先按当前 Runner 身份检查未确认分配。若存在，重发原运行包和分配 ID，
   重发不占新槽位。已领取但未确认的分配计入在用槽位。
2. 新领取的有效上限为 `min(slot_limit, report.slots)`。在用数达到上限时直接
   返回空结果。调低配额保留已有分配，直到在用数低于新上限才接受新任务。
3. 查询当前 Runner 有权执行的工作流，以及现有所有者在这些工作流上的执行权限。
   候选索引在启动时按在飞根 Run 重建，提交时增量更新。按 Run ID 升序查找，
   每次只复制首个符合条件的 Run。拒收或状态变化时从该 ID 之后继续。单次轮询
   最多检查 `R_MAX` 个匹配项，避免新任务持续进入时无限扫描。
4. 导出运行包期间释放所有权锁。重新加锁后核对 Run 序号、终态、归属和拒收
   记录，最终写入时复核策略、标签、报告与容量。

改派时，导出前的筛选只读。导出后在同一 Dispatch 事务里重新核对原分配 ID、
原 Runner 和撤回条件。原分配已结束、仍有执行权限、已签发离线许可、已触发执行
或已有操作授权记录，任一条件成立都禁止改派。清理旧进度、撤回旧分配、重置命令
确认、记录旧 Runner 不可再领、写入新分配一次提交。新分配写入失败或受条件限制
写入零行，全部回滚。运行包导出与签名不占用这个事务。

首次执行前，根 Run 的未确认命令会阻止授权。根触发记录落盘后，普通命令可与续租
并行，未确认的根取消命令仍会阻止续租。操作批准仅可在同一分配和操作 ID 下、
指纹完全一致时复用。策略仍按当前操作需求检查。

`DispatcherManager` 对外接口保持不变。分配、授权、命令投递和进度同步分别由
[assignment](../../crates/workflow/flow-backend/src/dispatcher_manager/assignment.rs)、
[authorization](../../crates/workflow/flow-backend/src/dispatcher_manager/authorization.rs)、
[delivery](../../crates/workflow/flow-backend/src/dispatcher_manager/delivery.rs) 和
[progress](../../crates/workflow/flow-backend/src/dispatcher_manager/progress.rs) 实现。

投递按提交顺序进行。每批最多 32 条，同时受运行包字节预算限制。命令重投沿用
原命令 ID。详见 [提交与恢复决策](../adr/0002-sqlite-persistence.md)。

#### 调度容量回归

运行以下测试可以复测候选筛选与分配，不会连接外部 Agent。

```sh
cargo test --locked -p flow-backend --lib delegation_capacity_baseline -- --ignored --nocapture
```

测试在临时目录创建一个已分配的 Run，然后补足 `R_MAX` 个在飞 Run（当前为
1,000）。100 个独立注册、具备权限的 Runner 身份同时发起领取。测试要求每个
身份都获得一个不同的 Run。所有 Runner 确认分配后，各自占满唯一的槽位，第二轮
并发轮询须全部返回空结果。两轮时间均从该轮开始计算，包含排队，排除 WebSocket、
网络和节点执行。领取端串行准备运行包，以限制大值物化的并发内存开销。

2026-12-19 在 macOS arm64、Rust 1.100.1、debug 构建上单独运行该测试，记录如下。
优化前首轮基准尚未加入满槽轮询。跨版本比较应固定机器、构建模式及后台负载。

| 场景 | 优化前 P95 | 优化后 P95（两次） |
| --- | --- | --- |
| 100 个 Runner 首次领取 | 263.6、266.4 ms | 90.1、90.1 ms |
| 100 个 Runner 满槽轮询 | 144.3 ms | 8.4、8.9 ms |

单机测试用于发现性能回退。生产环境还需测量网络、实际运行包大小、拒收分布和
不同工作流权限组合的影响。

`JournalBackend::diagnostics` 中的 `workflow_delivery` 提供活动分配数、
待确认命令数、投影水位和是否需要重新检查投影。无调度库时该字段为 null。
没有新投递意图时，水位可以落后于业务 LSN，不能单凭二者差值判定积压。
