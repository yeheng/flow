# 01 · 定位与总体架构（§1–§2）

> 本文是 [DESIGN.md](../DESIGN.md) 的分篇。章节编号与全文一致；总索引与核心抉择见 [DESIGN.md](../DESIGN.md)。

## 1. 定位、目标与非目标

flow 是一个**工作流执行引擎**：发布不可变的流程定义（DAG），以 run 为单位执行，
进程崩溃后从 SQLite 当前状态恢复。数据库损坏时隔离并报告错误，不猜测副作用。

**已实现的产品面**：`web/`（Vue 3 + @vue-flow 画布，直连本服务 JSON-RPC WebSocket）、
`flow-cli`（纯 RPC 命令行）、Tauri 桌面内嵌服务（进程内调用同一 RPC 模块）。

**明确的非目标**：

- 不做通用 DSL——表达式与脚本统一用 JavaScript（QuickJS 沙箱）。
- 不提供 master 高可用、日志复制、共享目录 fencing（C5）。多机只扩计算容量。
- 不多租户授权（C7）。
- 不把任意 HTTP 请求变成恰好一次执行（§11.4）。

---

## 2. 总体架构

### 2.1 crate 与二进制

```text
crates/
├── core/
│   ├── flow-domain               工作流定义、图校验和状态折叠
│   ├── flow-facts                事实、事务、值描述符及有界编码
│   └── flow-policy               冻结策略与权限裁决
├── contracts/
│   ├── flow-dto                  共享状态词汇、权限与产品数据形状
│   └── flow-rpc-contract         RPC 方法目录与回执查询键
├── workflow/
│   ├── flow-application          提交与状态发布、命令路由、委托筛选、执行恢复
│   ├── flow-workflow             独立内存工作流，默认可装配 IPC Worker
│   └── flow-backend              托管 Run、整工作流 Runner 控制、权限与执行装配
├── storage/
│   └── flow-journal              SQLite 单写者、同库只读查询、离线维护
├── execution/
│   ├── flow-dispatcher           Worker IPC 协议、进程池和任务派发
│   ├── flow-node-runtime         flow-executor、节点执行与自定义节点会话
│   ├── flow-builtin-nodes        编译进 Worker 的内置执行实现
│   └── flow-engine               执行共享错误、日志和超时
├── custom-nodes/
│   ├── flow-custom-node-sdk      protocol/ 为线协议，ipc/ 为进程通道
│   └── flow-custom-node-catalog  清单发现、类型归属、冲突诊断、内容身份
├── product/
│   ├── flow-config               配置、custom-node.toml 解析、安装根及发布锁
│   ├── flow-rpc                  产品 RPC、cron、webhook 与下载
│   ├── flow-cli                  RPC 命令行客户端
│   └── flow-agent                远程 Worker 中继与整工作流 Runner
└── flow-test/
    ├── test-support              共享测试设施
    ├── e2e                       单机端到端
    ├── e2e-remote                远程端到端
    └── performance               性能压测

custom-nodes/
├── harness/                 node/、protocol/、agent-core/、agent-host/
├── llm/                     node/
└── playwright/              node/、runtime/
```

自定义节点的交付单位是**自定义节点包**。每包通过 `custom-node.toml` 声明包身份、
入口和零个或多个节点类型。`llm` 以及 `harness` 的 agent 模式延用内置类型和参数
契约，执行时由对应包提供实现。`playwright` 注册动态节点类型。
只声明 `[service]` 的包由后端启动常驻进程，可以绑定运行或节点，并提供 Web UI，
不占 Worker 的节点槽位。[常驻服务](../features/custom-node-services.md)

实现包放在仓库根的 `custom-nodes/`，Rust 成员共享根 workspace 和锁文件。
节点实现作为独立进程通过 SDK 与宿主通信，Harness 方法数据类型由
`flow-harness-protocol` 共享。SDK 不依赖领域、存储或调度。目录库供后端和 Worker
共用，后端持有发布与权限，Worker 持有进程会话和执行。[线协议](../protocol/wire.md)

产品二进制按职责分属各自 crate，**没有统一多路入口**：

| bin | 所属 crate | 职责 |
| --- | --- | --- |
| `flow-journal-server` | flow-rpc | SQLite 产品服务（WS RPC + cron + webhook + 下载） |
| `flow-cli` | flow-cli | 命令行客户端（纯 RPC） |
| `flow-dispatcher` / `flow-worker` | flow-dispatcher | 独立任务提交与基础 Worker |
| `flow-script-worker` | flow-builtin-nodes | 独立 `script.v1` Worker |
| `flow-workflow` | flow-workflow | 内存 FSM 运行器，经 IPC 派发计算节点 |
| `flow-executor` | flow-node-runtime | 受管理执行子进程（通道 FD 经 argv `--channel-fd` 传递） |
| `flow-agent` | flow-agent | 远程 Worker 中继与整工作流 Runner |
| `flow-journal-tool` | flow-journal | journal 离线维护（upgrade/verify/rebuild-index/backup） |
| `flow-journal-dev` | flow-backend | 开发运行器（run/resume/status/import-legacy/export-run/inspect-bundle），含 `check-projection` 事实重放校验 |
| `flow-journal-bench` | flow-journal | journal 写入基准 |
| `flow-harness-node` | custom-nodes/harness/node | Harness agent 模式的独立节点包进程 |
| `flow-llm-node` | custom-nodes/llm/node | LLM 节点包进程 |
| `flow-playwright-node` | custom-nodes/playwright/node | Playwright 动态节点包进程（桌面版另含 Node.js 运行时） |

测试与压测面另有 `flow-e2e` 的 `flow-journal-server-e2e` 与 `flow-perf` /
`flow-capacity` 压测二进制，不属于产品二进制。

依赖方向（与 Cargo.toml 对齐的现状）：

```
flow-rpc ──> flow-backend / flow-config / flow-domain / flow-dto / flow-facts / flow-dispatcher / flow-rpc-contract
flow-application ──> flow-domain / flow-facts
flow-backend ──> flow-dispatcher / flow-journal / flow-engine / flow-dto / flow-config / flow-policy / flow-telemetry
              └─> flow-application / flow-domain / flow-facts / flow-custom-node-catalog / flow-custom-node-sdk
flow-config ──> flow-dto
flow-engine ──> 无工作区依赖
flow-dispatcher ──> flow-facts
flow-workflow ──> flow-domain / flow-facts（默认 ipc feature 另外启用 flow-dispatcher）
flow-domain ──> flow-facts / flow-dto
flow-policy ──> flow-dto
flow-journal ──> flow-facts
flow-facts ──> 无 flow 依赖（叶子）
flow-dto / flow-rpc-contract / flow-custom-node-sdk ──> 无工作区依赖
flow-builtin-nodes ──> flow-dispatcher / flow-domain / flow-dto / flow-engine / flow-facts
flow-custom-node-catalog ──> flow-config / flow-domain / flow-custom-node-sdk
flow-node-runtime ──> flow-domain / flow-dispatcher / flow-dto / flow-engine / flow-facts / flow-builtin-nodes / flow-telemetry
                    └─> flow-custom-node-catalog / flow-custom-node-sdk / flow-config / flow-harness-protocol（custom-nodes feature）
flow-agent ──> flow-dispatcher / flow-config / flow-telemetry（workflow feature 启用 flow-backend）
flow-cli ──> flow-config / flow-dto / flow-rpc-contract / flow-telemetry（自带 jsonrpsee WS 客户端，
            运行期连 flow-journal-server 或桌面按需开启的本机工作流和运行接口）
flow-cli ──✗> flow-journal  ✗（CLI 不碰存储与事件日志，没有第二条写入路径）
flow-remote-e2e ──> flow-agent 等各集成测试目标
```

本地派发基础设施在 `flow-dispatcher` 中，包含进程池、IPC 帧、会话握手与
进程回收。Dispatcher 与领域状态折叠均通过 `flow-facts` 共享事件和值契约。
SQLite 和磁盘读写由 `flow-journal` 提供。节点由独立执行器执行，
`flow-backend` 负责派发和持久化结果。`execution::workflow_task` 将已提交的
节点尝试和执行快照装配为工作流载荷，再走共用的进程池、发送及完成确认入口。
工作流节点沿此链路使用 v9 帧。整工作流 Runner 使用后端的
`workflow_agent_control` 契约，经 RPC 层提供的 `/workflow-agents/v1` 建立控制会话。

`flow-application` 提供以下决策，独立测试可用 `cargo test -p flow-application --lib` 运行。

| 组件 | 应用层职责 | 后端职责 |
| --- | --- | --- |
| `RunCommandService` | 统一取消、信号和裁决的身份、去重顺序及所有权锁 | 在同一入口查询回执，提交本地变更或远程投递意图 |
| `run_command::LocalCommand` | 校验信号来源、派发和裁决目标，生成事件及回执内容 | 读取冻结定义，暂存正文，持锁复核后原子提交 |
| `DelegationService` | 按权限、容量、运行时、标签和包哈希过滤候选 Run | 读取实时分配和权限，写入前在事务中复核 |
| `OwnerEvidence` | 判断是否能撤回尚未获准执行的分配 | 在释放旧分配的事务中读取授权、触发和许可记录 |
| `LeaseEvidence` | 区分首次执行与续租时待投递命令的阻断条件 | 在签发事务中查询根触发记录和待投递命令，复核凭据与执行权限 |
| `OperationReview` | 按操作指纹和历史决定判断是否可复用批准 | 计算指纹、检查实际操作需求并有条件地更新授权记录 |
| `ExecutionService` | 跟踪在飞任务、槽位及唤醒时间，选择恢复动作，并用提交时的状态复核和生成事件载荷 | 提供时钟和实际归还槽位数，读取子流程，持锁提交事实，管理进程 |
| `CommitRuntime` | 发布已提交状态、维护待推进和委托候选集合 | 执行 Journal 写入并装配值和投影 |

整次 Run 委托仍经 `workflow_agent_control` 暴露原有消息类型。
`flow-application` 无需依赖 SQLite、RPC、执行器或系统时钟即可测试调度决策。

提交端口保证事实、投影和暂存正文原子写入，应用层在落盘后发布状态。
远程派发先预留兼容容量，再提交本次尝试；预留随租约释放。
恢复已提交的工作流时按冻结定义解释节点类型，Worker 路由继续核对冻结的自定义节点包身份。
分页、订阅续读、观测日志读取和下载解析归 `journal_views`，RPC 负责鉴权和传输。
`flow-workflow` 关闭默认 feature 后可以用替身执行器验证应用逻辑。

独立任务只携带 `id`、带版本的 `handler` 和有界字节输入。Worker 握手广告
`job:<handler>` 后才会收到 `ExecuteJob`。`Accepted` 确认接收，`JobFinished`
上报结果，调用方提交至其权威状态后由 Dispatcher 发送 `ResultCommitted`。
调用方负责提交和重试，现阶段独立任务没有内置持久待办队列。工作流的审批、
副作用授权和结果屏障仍由原路径处理。

裸运行可执行 `cargo build -p flow-dispatcher --bins`，再运行
`flow-dispatcher WORKER RECEIPT_DIR TEXT [TEXT ...]`。`WORKER` 指向构建出的
`flow-worker`，`RECEIPT_DIR` 为已存在的目录。此入口最多使用两个进程，
将 `echo.v1` 结果写为单独的 JSON 回执。CI 单独运行 `cargo test -p flow-dispatcher`。

`script.v1` 的独立 Worker 可用 `cargo build -p flow-builtin-nodes --bin flow-script-worker`
构建。用 `flow-dispatcher --handler script.v1 WORKER RECEIPT_DIR INPUT` 提交一条
已准备的 JSON 输入，例如 `'{"code":"return input.x * 2;","input":{"x":21},"nodes":{}}'`。
此入口要求 `job-transfer-v1` 能力，使用 `TransferChunk` 和 `InputReady` 传输输入与
输出，每一侧最多 8 MiB，并完整校验顺序、长度和摘要后才确认结果。

本地工作流 Script 可协商 `prepared-job-v1`。先通过 `PrepareJob` 装配输入，并提交或
复用 `InputPrepared`。Worker 报告 `JobPrepared` 后，Dispatcher 检查输入已经提交且 Run 仍非终态，才发
通用 `ExecuteJob`。这一检查挡住已经提交的取消。该命令用节点执行 ID 引用同一会话里已经装配的冻结值，不重复传输。
Worker 构造同一个 `ScriptTask`。完成后，沿用工作流审计流和 `ResultCommitted` 屏障。
本地 Condition 通过独立的 `prepared-condition-job-v1` 能力走同一握手。工作流节点适配
返回选中的分支端口名，协调器在结果提交后推进对应的后继。未协商此能力的 v9
执行器通过 `Execute` 执行 Condition。

`flow-custom-node-catalog` 向后端的发布校验和 Worker 的启动路由提供同一套发现规则。
目录扫描统一决定节点归属和冲突，默认注册复用同一份兼容表。内容授予与进程启动
使用同一哈希公式，Worker 仍在启动节点包进程前重新核验。领域校验允许外部声明新类型，
内置节点保留原参数和图约束。Dispatcher 不依赖节点包目录。

最小本地工作流可用同目录的 `flow-journal-dev` 与 `flow-executor` 运行。部署回归在
独立工作目录与 `FLOW_HOME` 下启动两份二进制，清除继承配置。没有自定义节点包清单、自定义节点包
二进制、remote agent 或 RPC 服务时，测试验证基础流程、缺失扩展时报错以及事实重放。
崩溃回归在节点结果提交后终止调度进程，再用同一部署的 `flow-journal-dev resume`
恢复。Script 后继与 Condition 选中分支都只推进一次。

本机可按 CI 顺序构建执行器与自定义节点包二进制，再运行工作区回归：

```sh
cargo build --workspace --bins --locked
cargo test --workspace --all-targets --locked --no-fail-fast
```

工作区回归包含本机 IPC、RPC、模拟服务和进程故障用例。CI 另行验证领域与
Dispatcher 的隔离构建，避免工作区合并 features 掩盖反向依赖。核心 crate 分别检查
正常和构建依赖的传递闭包，且关闭 Chrono 的取时特性。

#### 分层目标与独立运行

| 层 | 职责 | 最小验收 |
| --- | --- | --- |
| Dispatcher / Worker | IPC 会话、进程池、任务收发与结果确认 | 独立提交 Echo 或 Script，单个 Worker 退出后其余 Worker 继续处理。 |
| FSM 工作流 | 根据流程定义、当前状态和输入事件决定下一步 | 用内存状态和本地任务端口推进基础流程。分支、汇合与终态决策可脱离进程和 SQLite 验证。 |
| 托管运行 | Journal 权威提交与恢复，冻结环境，解析密钥引用，裁决权限 | 基础工作流从 SQLite 恢复。需要密钥或许可的任务由主进程按本次派发授权。 |
| 自定义节点 | 注册节点类型、参数契约和执行实现 | 同一托管运行器可接入清单节点。移除自定义节点包后仍可执行基础流程。 |
| Remote Worker | 将派发、结果和回执通过远程会话转发 | 远端仅部署基础执行器也能跑内置节点。有自定义节点包任务时，目标 Worker 额外提供相应能力。 |

自定义节点包和远程执行是两条独立的扩展路径。本地 Worker 可以执行自定义节点包，远程 Worker
可以执行基础节点。远程进程处理派发和结果传输，主进程继续负责状态提交及授权。

`flow-workflow` 和 `flow-backend` 共用入边判定、终态判定和类型化节点结论。
内存运行器接纳节点结论后确认 IPC 结果。托管运行器复核审计封口并在 SQLite
提交后确认，同时提供等待、恢复、环境和权限能力。托管开发入口先准备执行端口，
新 run 提交后再启用协调器。远程端口在准备时绑定，启用后开始接收连接。

独立构建的 `flow-executor` 通过 `flow-facts` 使用值描述、编码和预算，
环境版本与密钥存储由主进程持有。本地与远程派发从同一个主进程凭证模块
取得冻结环境的密钥，权限获准并提交事实后按派发交付所需凭证。

`flow-policy` 根据请求、冻结策略、Run 授权和显式时间计算权限结论。
主进程负责读取自定义节点包清单、构造请求与提交审计事实。节点自动放行、人工批准和
重连补发都在同一决策锁下核对已提交的授权和派发身份，再将许可排入执行端口。
工具放行还要核对当前回合未收录结果。节点与工具的自动放行及询问在事实提交锁内
读取 Run 授权，因此先提交的撤销会参与后续请求的裁决。

`flow-executor` 默认启用 `custom-nodes`。动态节点、LLM 和 Harness 的 agent 模式从
`task::custom_nodes` 进入节点包进程，Worker 仍负责输入准备、许可、审计和结果确认。
基础 Worker 用 `cargo build --locked -p flow-node-runtime --bin flow-executor --no-default-features`
构建，可由本地 Dispatcher 或远程 Agent 使用。它在请求许可前拒绝需要自定义节点包的任务，
Harness 的本地命令模式仍走内置执行路径。需要自定义节点的部署使用默认构建。

远程上联可在主进程、Worker 和节点包进程持续运行时重连。每个在飞派发在内存中保留
一条已提交的工具裁决，下一次串行工具请求到达后释放它。新链路完成全部 Resume 分页
后才恢复派发。工具放行补发仍按当前回合和取消事实检查，Worker 只交付一次与正在
等待的工具调用 ID 对应的回复。

启动远程 Agent 时，经本机 Worker 的 IPC 握手获取构建类型和自定义节点包清单，再通过
`AgentHello` 通告。主进程按 Run 冻结的节点类型、包 ID 和内容哈希预留兼容槽位。
兼容槽位忙时，节点留在队列中。内置任务优先使用基础 Worker，空闲自定义节点包 Worker
也可执行内置任务。Agent 每次绑定核对实际构建类型，Worker 在申请许可和启动自定义节点包前
分别复核冻结身份以及文件内容。Agent 与主进程握手时必须使用同一协议版本。
共享节点包目录的受管发布写入代际编号。本地池在下一次派发时换代，旧租约完成后回收。
远程 Agent 探测新代际，通过现有容量报告刷新清单，活动派发保留原有连接和进程。

内存入口支持 Start、Script、Condition、End、v1/v2 分支与输入输出 schema。
文件和单个中间 JSON 值采用 64 KiB 内联上限。合流任务按 Worker 输入预算校验。
输出报告包含运行终态、结果和已接纳的节点结论。需要持久等待、重试或权限的定义
由托管运行器处理。独立构建可直接运行以下命令。

```sh
cargo build --locked -p flow-workflow -p flow-builtin-nodes --bins
target/debug/flow-workflow --worker target/debug/flow-script-worker \
  --definition workflow.json --input input.json
```

### 2.2 架构图：三条链路

协调器的锁序为 `workflow_metadata → decision → state`。`decision` 保持写决策、
持久化和状态发布的顺序；`state` 只保护同步内存访问，不跨 SQLite 查询或持久化等待。
运行中的状态读取可以取得上一个完整提交的快照。已接受的提交由后台任务持有决策锁，
调用方取消后仍会完成持久化、状态发布及调度通知；提交失败则停止后续决策。
派发通过提交通知观察取消，定时器只处理截止时间和排空，不再定时轮询状态锁。

Reducer 使用同一份类型化 `UndoLog` 保存受影响实体的变更前状态，按变更逆序恢复。
preview、后续事件失败和索引生成失败共用恢复路径；审计事件只保存计数与回执差量，
不复制累积历史。新增事件类型必须在穷尽匹配中选择恢复策略，存储与执行协议不变。

**三条链路，不是两条**。master ↔ executor 是同一种 IPC 协议；master 的身份取决于
部署形态（单机 = backend 直连，远程 = agent 中继），协议层与握手完全一致，只是
物理承载不同。

```mermaid
graph TB
    subgraph L1["链路 1：产品面（JSON-RPC over WebSocket）"]
        CLI["flow-cli<br/>纯 RPC 客户端"]
        WEB["浏览器 / 桌面 UI<br/>Vue 3 + vue-flow"]
        RPC["flow-journal-server<br/>flow-rpc::journal_v2"]
    end

    subgraph L2["链路 2：权威面（journal 单写者）"]
        BE["JournalBackend<br/>flow-backend"]
        COORD["协调循环<br/>journal_driver::Coordinator"]
        W["Journal 写者线程<br/>flow-journal::Journal"]
        PROJ["同库只读查询<br/>flow-journal::query"]
        DISK[("data_dir/flow.sqlite<br/>事实 + 当前状态 + 回执 + BLOB")]
    end

    subgraph L3["链路 3：执行面（v9 postcard 单流 IPC）"]
        POOL["ExecutorPool<br/>x_max 个子进程"]
        EX["flow-executor<br/>节点语义唯一居所"]
        AM["AgentManager<br/>mTLS / WSS（地址由配置指定）"]
        AG["flow-agent ×N<br/>受信任中继"]
        REX["flow-executor ×N<br/>远端"]
    end

    CLI -->|"token + request_id"| RPC
    WEB -->|"token + request_id"| RPC
    RPC --> BE
    BE --> COORD
    BE --> W
    BE --> PROJ
    W -->|"WAL + FULL 事务提交"| DISK
    PROJ -->|"一致快照读取"| DISK

    COORD -->|"ipc 模式"| POOL
    COORD -->|"remote 模式"| AM
    POOL --> EX
    AM -->|"Routed 信封 over mTLS"| AG
    AG --> REX

    style DISK fill:#f9f,stroke:#333,stroke-width:2px
    style EX fill:#bbf,stroke:#333,stroke-width:2px
```

**焊死的规则**：

1. master↔executor 是同一种 IPC 协议；master = backend（单机）或 agent（远程中继）。
2. `flow-executor` 执行内置节点并调用自定义节点进程。Master 冻结执行条件、裁决权限并调度。
3. 协议 v9 postcard 单流：控制与数据复用**同一条双向流、同一个 `Message` 枚举**，
   帧格式唯一——`u32 body_len(大端) | postcard(Message)`。没有独立的 data 通道、
   没有帧内 1 字节 `kind`：**postcard 的变体索引即帧类型**，`TransferChunk` 的
   二进制体由 postcard 原生承载（len varint + 原始字节，无 base64、无 JSON meta
   拼接）。control/data 的区分退化为**帧预算分类**：`frame_limit()` 把
   `TransferChunk`/`AuditBatch`/`ObservabilityBatch` 放宽到 `DATA_MAX_FRAME`
   （1 MiB），其余收紧到 `CONTROL_MAX_FRAME`（128 KiB）；`Routed` 递归取内层
   消息的预算（内层是 control 语义时按 128 KiB 受限）。v4 的 JSON 信封、三种帧
   kind、十进制字符串戒律与 `Channel` 概念已随 v4 删除。
4. 写响应在 SQLite COMMIT 后返回，状态与回执已同时可见，没有异步投影追赶。
5. 本地 IPC 承载按平台选择，对上层透明：unix 用 socketpair，通道 FD 原号经 argv
   `--channel-fd <N>` 传给执行器（`pre_exec` 只关闭其余继承 FD，不做 dup2 落位）；
   Windows 及其余平台用 **本地 socket 回连**（named pipe / 文件系统 socket，由
   interprocess 统一实现；不占网络栈、无端口抢连窗口），执行器按
   `FLOW_EXECUTOR_CONNECT_ADDR` 回连出单条连接。本地 socket 没有 FD 能力防串配，
   因此 spawn 时随机生成会话令牌经 `FLOW_EXECUTOR_SESSION_TOKEN` 注入、Hello 里回验。

### 2.3 执行模式矩阵

| 模式 | 平台 | 节点执行位置 | 备注 |
| --- | --- | --- | --- |
| `ipc` | 全平台（缺省） | `flow-executor` 子进程 | 执行器缺失/协议版本不符直接失败，不静默回退 |
| `remote` | 全平台 | 经 `flow-agent` 中继的远端执行器 | 单条 mTLS 或 WSS（v9 postcard 单流）；`mode=remote` 时 `[execution.remote]` 必填 |
| `in_process` | **已删除** | — | 全平台配置即报错；`ExecutionModeKind` 保留该变体仅用于在 validate 处显式拒绝，有效值只有 `ipc`/`remote` |

执行模式在**配置期与装配期双重把关**：`flow-config` 的 validate 在任何平台拒绝
`in_process`，`JournalBackend::start_execution_ipc` 在运行期再拒一次；两处都明确
报错，任何平台都不静默换模式。

**派发槽位语义**（`Coordinator.limit`）：

| 模式 | limit 来源 | 含义 |
| --- | --- | --- |
| `ipc` | `x_max.clamp(1, 16)` | 既是执行器池容量，也是全局在飞派发上限（协议 `A_MAX` = 16） |
| `remote` | 固定 `16` | 全局在飞派发上限 = `A_MAX`；每台 agent 的 `slots` 另行准入 |
