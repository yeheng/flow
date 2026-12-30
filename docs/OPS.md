# flow 运维手册

个人电脑上直接使用 Flow，见[桌面版安装与第一次运行](../README.md)。桌面版随应用启动和退出。

> 状态：**当前代码实际语义**（2026-12-28）。设计与语义见 [DESIGN.md](DESIGN.md)；
> 本文只讲**怎么部署、怎么跑、坏了怎么办**。业务接口、回归和证据资产工具见 [EXECUTION.md](EXECUTION.md)。
> 给多个团队各部署一个工作区，见 [KUBERNETES.md](KUBERNETES.md)。
>
> 本文所有数字都能在代码里对上。凡代码里没有的能力，本文一律标注「未实现」，
> 不按路线图描述。

> 2026-10-16 单机保证以 [ADR 0002](adr/0002-sqlite-persistence.md)
> 为基线；当前不提供日志复制或 master 高可用。

---

## 1. 部署形态

### 1.1 二进制清单

`scripts/build-journal.sh` 产出 `dist/journal/`：

```
dist/journal/
  run-server.sh          # 入口脚本
  custom-nodes/          # Harness 和 LLM 的可安装包
  bin/
    flow-journal-server  # 产品服务（WS RPC + cron + webhook + 下载）
    flow-executor        # 受管理执行子进程（被 server/agent 召唤）
    flow-agent           # 远程执行中继与整次工作流 Agent
    flow-harness-node    # Harness agent 模式实现
    flow-llm-node        # LLM 请求实现
    flow-cli             # 命令行客户端（纯 RPC）
    flow-journal-tool    # journal 离线维护
    flow-journal-bench   # 写入基准
    flow-journal-dev     # 开发运行器
```

**`flow-executor` 必须与主进程同目录**。定位规则
（`ExecutorInvocation::locate`，`crates/execution/flow-dispatcher/src/execution_protocol/contract.rs`）：

```
FLOW_EXECUTOR_BIN 显式路径（最高优先）
  → current_exe() 同目录下的 flow-executor
  → 找不到即启动失败（"cannot locate flow-executor next to ..."）
```

**不静默回退**。缺执行器时 server 明确起不来，不会退化成进程内执行——
进程内执行模式已全平台删除。

### 1.2 部署形态

#### A. 单机（默认，`mode = "ipc"`）

```
一台机器：
  flow-journal-server ──spawn──> flow-executor ×x_max
```

- 权威（journal 写者）与计算（执行器）同机，但**不同进程**。
- 承载：unix 走 socketpair；Windows 及其余平台走本地 socket 回连（named pipe / 文件系统 socket，不占网络栈）。

#### B. 计算扩容（`mode = "remote"`）

```
master 机：
  flow-journal-server ──mTLS :9700 / WSS──> flow-agent ×N
flow-agent 机（N 台）：
  flow-agent ──spawn──> flow-executor ×slots
```

- **只有算力横向扩展**。权威仍在 master 单点，提交点只有一份。
- 每台 agent 需要：证书（CN 必须等于 `agent_id`）、CA、`slots` 配置。

#### C. 桌面内嵌（Tauri）

- `web/src-tauri` 在 app 进程内直接调用同一个 RPC 模块，不起独立 server。
- 无 `flow.toml` 时默认开启 `execution.prewarm = true`（省首次派发的进程启动 + 握手延迟）与 `x_max = 8`；
  有配置文件时以文件为准（默认值 `x_max = 4`、`prewarm = false`）。服务端默认关闭预热。
- `prewarm` 会占一个 `x_max` 槽位；失败自动降级为懒加载。

#### D. 整次 workflow 由 Agent 执行

在 workflow 定义中使用 semantics 2，并增加 `"runs_on": {"tags": ["pool:build", "os:linux"]}`。
Master 在 Journal HTTP 端口提供 WebSocket 路径 `/workflow-agents/v1`。跨机器部署时，
HTTPS 反代需要转发 WebSocket Upgrade 请求和认证请求头。回环地址也支持 `ws://`。

在「Agent 节点」（`/agents`）页头点「邀请节点」生成邀请；行尾「⋯」菜单里的
「执行权限」「离线许可」按节点配置策略，弹窗会列出该节点已配置的条目。
`agents.list` 的每个节点带 `execution_policies` 与 `offline_policies` 回显。
CLI 等价命令：

```sh
flow-cli journal agents invite build-a --label pool:build --slots 4
flow-cli journal agents permission build-a WORKFLOW_ID --allow true
```

首次启动时将邀请令牌设为 `FLOW_AGENT_ENROLLMENT_TOKEN`，在 Runner 主机运行：

```sh
flow-agent --master-url wss://flow.example.com/workflow-agents/v1 --agent-id build-a
```

Runner 的入口是 `crates/product/flow-agent/src/main.rs`。从 CI 下载目标平台对应的
`flow-<target>` artifact，解开其中的 zip 后，将 `flow-agent` 与 `flow-executor`
放在 Runner 主机的同一目录。Windows 上两者均带 `.exe` 后缀。
也可从仓库根目录运行 `cargo build --locked --release -p flow-agent -p flow-node-runtime --bins`。

Runner 在升级连接时注册。上报、领任务、授权、操作凭据和结果回传复用同一条 WebSocket，
断线后自动重连，每个 Runner ID 同时保留一条会话。Master 地址、身份和凭据保存在 Runner 的状态目录中，缺省为
`FLOW_HOME/workflow-agent`。后续可直接运行 `flow-agent`。使用自定义状态目录时，
每次传入同一个 `--state-dir`。同一台机器可为不同 Runner 指定各自的目录。

签发可选的离线许可：

```sh
flow-cli journal agents offline build-a WORKFLOW_ID 3600
```

`flow-cli journal agents drain build-a --grace-seconds 300` 停止接收新 Run，
宽限期结束后停止续发在线许可。正常移除要求 Run 已结清。强制移除会撤销
凭据，并把它手上没跑完的 Run 记为失败：进度取不回来，已授权的外部操作可能已经
发生，要到对方系统核对。已经签发的离线许可受各自的到期时间约束。移除后的 ID
不能再次邀请。

整次 Run 由同一台 Agent 编排。Master 只会把 Run 分配给标签、运行时和节点内容匹配
且已获工作流授权的 Agent。没有符合条件的 Agent 时，Run 保持排队。Agent 可拒收
尚未写入本地 Journal 的分配，原 Run 和待投递命令继续等待合格 Agent。Master 从
SQLite 同时恢复注册、分配、待投递命令和已回传事实。离线许可按分配签发，
秒数设为 0 关闭后续分配的离线授权。Agent 独立
运行的非秘密配置由 `FLOW_AGENT_WORKFLOW_ENV` 提供，值为 JSON 对象。操作密钥
在执行时由 master 按权限即时提供。每次外部操作都要 master 当场授权，断网期间一律等待；
离线许可只覆盖不碰外部系统的步骤。已经发出的操作不受断网影响，Runner 会收完结果，
重连后回传。交接按轮询进行，所以委托的 Run 开始和结束各多几秒，步骤之间没有额外延迟。
远程操作的审批期限从首次申请计算，重试与重启不延长。升级前缺少截止时间的待审批请求按过期处理。
运行详情显示分配状态。已同步的节点和审计事实通过 `run.agent_facts` 按游标读取。

### 1.3 部署自定义节点

在「设置 → 自定义节点与服务」中输入主控可读的包目录，或运行以下命令：

```sh
flow-cli journal custom-nodes install --source /srv/staging/my-node
flow-cli journal custom-nodes list
flow-cli journal custom-nodes recheck
```

服务端和 Agent 只使用 **Playwright** 时，按[浏览器节点安装说明](../custom-nodes/playwright/README.md)在执行机上运行 `node setup.cjs`，再安装生成的 `playwright` 目录。运行服务的系统账号需要能读取同一份浏览器缓存。远程执行时每台目标机都要准备浏览器。

以下旧脚本用于 Unix 开发环境，会直接写入三个包，要求目标目录里尚未安装这些包。完成后还要按终端提示准备 Playwright 依赖和浏览器。

```sh
cargo build --locked -p flow-harness-node -p flow-llm-node -p flow-playwright-node
sh scripts/install-custom-nodes.sh
```

安装目录按 `FLOW_CUSTOM_NODES_DIR`、兼容变量
`FLOW_PLUGINS_DIR`、`<FLOW_HOME>/custom-nodes` 取值。两项变量均未设置时，
若只有旧的 `<FLOW_HOME>/plugins`，继续从旧目录加载。常驻服务、远程发布和部署
兼容细节见[自定义节点包的常驻服务与 Web UI](features/custom-node-services.md)。

### 1.4 随发行包内置的自定义节点

桌面安装包和 `flow-<版本>-<target>.zip` 里，`flow-harness-node` 与
`flow-llm-node` 和 `flow-executor` **同目录**，清单用编译期嵌入的那份
（`BUNDLED_ROUTES`）。启动时无需任何人工审核，能力自动授予，内容哈希
对齐后升级也会自动重授。不需要往 `<FLOW_HOME>/custom-nodes` 拷东西。

- 两个二进制必须与主程序在同一目录：自动授权和执行器路由都只看
  `current_exe()` 的兄弟文件，`FLOW_HARNESS_NODE_BIN` / `FLOW_LLM_NODE_BIN`
  不参与内置自动授予。缺件时启动日志有一条 warn，其余表现只是「没有这个节点」。
- `<FLOW_HOME>/custom-nodes/<包 ID>/` 的显式部署**优先于**内置副本，
  并且需要管理员逐个审核授予。已经拷过旧副本的机器升级后仍跑旧副本；
  升级发行包不会清掉它们。
- 桌面版还携带 `flow-playwright-node`、`flow-playwright-js`（Node.js）和 `playwright/runtime` 资源。Playwright 需要单独审核授权。可在节点参数或设置中按需准备浏览器，使用当前账号的缓存。详见[桌面与独立安装说明](../custom-nodes/playwright/README.md)。

---

## 2. 配置

### 2.1 分层加载（高覆盖低）

```
CLI --config（显式路径）  >  环境变量  >  flow.toml  >  内置默认值
```

配置文件搜索顺序：`./flow.toml` → flow 主目录 `~/.flow/flow.toml`（`FLOW_HOME` 可覆盖主目录位置）。
显式路径用 `FLOW_CONFIG` 指定。运行数据统一住在 flow 主目录：
`flow.toml`（配置）、`journal/`（数据库）、`data/`（storage 数据目录）、
`harness/`（agent 沙箱，用后即删）；`[storage].data_dir` / `[journal].data_dir`
的相对路径均相对 flow 主目录解析。

**加载必须在构造 tokio runtime 之前同步完成**——配置错误要尽早失败。

### 2.2 完整配置面

（`[harness.agent]` 字段见「Harness Agent 部署与安全边界」，其余字段与 `crates/product/flow-config/src/lib.rs` 对齐。）

```toml
[server]
scheduler_enabled = true          # cron 调度器开关
journal_trigger_tick_secs = 20    # 触发器扫描周期（必须 > 0）

[storage]
backend = "journal"               # 唯一值；业务权威是 SQLite（flow.sqlite）
data_dir = "data"                 # 密钥存储 + 桌面历史数据（相对 flow 主目录解析）

[execution]
mode = "ipc"                      # ipc | remote；in_process 全平台已删除
executor_bin = null               # 缺省定位同目录 flow-executor
x_max = 4                         # 1..=16，既是池容量也是 A_MAX 上限（无 flow.toml 时桌面默认 8）
prewarm = false                   # 启动时预热一个空闲执行器（无 flow.toml 时桌面默认 true）

[execution.remote]                # mode=remote 时必填
control_addr = "master:9700"      # 唯一上联地址（当前 v9 postcard 单流，无第二条 data 连接）
ca_cert = "..."                   # 三者都不能为空
cert = "..."
key = "..."
attach_timeout_ms = 120000
wss_addr = null                   # 代理终止 TLS 场景；与 [[execution.remote.agents]] 成对
# [[execution.remote.agents]]      # token → agent_id 映射表（每 agent 一张凭证，不共享）
# id = "agent-01"
# token = "…"                      # id/token 在表内都不得重复（token→身份必须一对一）
# data_addr 已废弃：值被忽略，仅为存量配置兼容保留
#   （上联已单流化，只有一条连接；不存在独立的 data 通道）

[journal]
addr = "127.0.0.1:9802"           # WS RPC
http_addr = "127.0.0.1:9803"      # 下载 + webhook（Bearer 认证）
data_dir = null                   # journal 权威目录；缺省 = ~/.flow/journal

[[api_keys]]                      # 每个人、每个系统各一把
id = "user:alice"                 # 出现在审批记录里
token_hash = "<64 位小写 hex>"    # key=$(openssl rand -hex 32); printf %s "$key" | sha256sum
scopes = ["read", "write"]        # read | write | approve | admin，互不包含；admin = 全部
expires_at = "2027-12-31T00:00:00Z"   # 可省，省略则不过期

[permissions]
approval_ttl_ms = 86400000        # 人工审批 TTL（60s..=7d，缺省 24h）；已登记询问不刷新
```

`[[api_keys]]` 改完约 1 秒生效，不用重启。被移除或到期的 key，已打开的订阅会同时断开。
文件写错时沿用上一份并记一条警告。通过 `config.update` 修改 `[permissions].approval_ttl_ms` 会立即用于新审批（已登记询问不刷新），其余分区改完要重启。

**`deny_unknown_fields`**：TOML 配置里出现已删除的键（如 `[server].rpc_addr`、
`[server].scheduler_tick_secs`、`[pg]`、`[journal.cluster]`）会**显式报错**，不会静默忽略；
已删除的旧环境变量（如 `FLOW_ADDR`、`FLOW_HTTP_ADDR`、`FLOW_CLUSTER_DATABASE_URL`）不再读取、不再生效。存量配置升级时必须先清理。

cluster 注册中心已移除。升级时删除整个 `[journal.cluster]` 段、部署参数
`--features journal-cluster` 及 `FLOW_CLUSTER_DATABASE_URL` 环境变量。旧 RPC
`journal.cluster.status/nodes/remove` 返回 `-32601`（method not found），前端不再提供集群页面。
现有 `flow.sqlite` 继续原样使用，无需格式迁移；旧 PG 注册数据保留作归档，由运维另行清理。
本次升级不会连接或删除旧 PG 表。远程 agent 的配置与连接方式保持不变。

### 2.3 环境变量

| 变量 | 必填 | 说明 |
| --- | --- | --- |
| `FLOW_JOURNAL_TOKEN` | **是** | 同一个 token 值，**两种承载方式**（见下），**≥ 32 字节** |
| `FLOW_RPC` | 否 | `flow-cli` 的 WS RPC 地址（如 `wss://master:9802`；缺省 `ws://127.0.0.1:9802`） |
| `FLOW_JOURNAL_DATA_DIR` | 否 | journal 权威目录（覆盖 `[journal].data_dir`；缺省 `~/.flow/journal`） |
| `FLOW_JOURNAL_ADDR` | 否 | 覆盖 `[journal].addr` |
| `FLOW_JOURNAL_HTTP_ADDR` | 否 | 覆盖 `[journal].http_addr` |
| `FLOW_CONFIG` | 否 | 显式配置文件路径 |
| `FLOW_HOME` | 否 | flow 主目录（缺省 `~/.flow`：配置、journal、data、harness 沙箱统一布局） |
| `FLOW_BACKEND` | 否 | 兼容覆盖 `[storage].backend`；只接受 `journal`/`jsonl`，其余显式报错 |
| `FLOW_DATA_DIR` | 否 | 密钥/桌面数据目录（覆盖 `[storage].data_dir`） |
| `FLOW_SCHEDULER` | 否 | `off` 关闭 cron 调度器 |
| `FLOW_EXECUTOR_BIN` | 否 | 显式执行器路径 |
| `FLOW_EXECUTION_MODE` | 否 | `ipc` / `remote`；`in_process` 显式设置即报错 |
| `FLOW_X_MAX` | 否 | 覆盖 `[execution].x_max`（1..=16） |
| `FLOW_REMOTE_CONTROL_ADDR` / `FLOW_REMOTE_CA` / `FLOW_REMOTE_CERT` / `FLOW_REMOTE_KEY` / `FLOW_REMOTE_ATTACH_TIMEOUT_MS` | 否 | 覆盖 `[execution.remote]` 对应字段 |
| `FLOW_CUSTOM_NODES_DIR` / `FLOW_PLUGINS_DIR` | 否 | 自定义节点包安装根；后者为旧变量兼容回退 |
| `FLOW_HARNESS_NODE_BIN` / `FLOW_AGENT_PLUGIN_BIN` | 否 | 显式 Harness 节点包入口；后者为旧变量兼容回退 |
| `FLOW_LLM_NODE_BIN` / `FLOW_LLM_PLUGIN_BIN` | 否 | 显式 LLM 节点包入口；后者为旧变量兼容回退 |
| `FLOW_OTEL_STDERR` | 否 | `1` 开启本机 OTLP JSON Span 输出到 stderr（§10.2） |
| `FLOW_DESKTOP_DATA_DIR` | 否 | 桌面端独立数据根（开发/测试隔离；覆盖 `FLOW_HOME`） |
| `FLOW_SHUTDOWN_GRACE_SECS` | 否 | 停止时最多等在飞的外部操作多少秒（§4.1）。缺省 0，不等 |
| `FLOW_FROZEN` | 否 | `1` 冻结启动，只用于从备份恢复后的核对（§6.4） |
| `FLOW_AGENT_WORKFLOW_ENV` | 否 | 整次 Run Runner 的非秘密环境配置（JSON 对象） |
| `FLOW_AGENT_ENROLLMENT_TOKEN` / `FLOW_AGENT_MASTER_URL` / `FLOW_AGENT_STATE_DIR` | 否 | 整次 Run Runner 的首次邀请令牌、Master WebSocket 地址与状态目录 |
| `FLOW_AGENT_CONTROL_ADDR` / `FLOW_AGENT_ID` / `FLOW_AGENT_CA` / `FLOW_AGENT_CERT` / `FLOW_AGENT_KEY` / `FLOW_AGENT_SNI` / `FLOW_AGENT_SLOTS` / `FLOW_AGENT_WSS_URL` / `FLOW_AGENT_TOKEN` | 否 | 传统 Worker 中继 `flow-agent` 对应 CLI 参数的环境变量形式（CLI 参数优先） |
| `FLOW_SECRET_<名称>` | 否 | 密钥（如 `FLOW_SECRET_RESEND_KEY`），只走 env 不进配置 |
| `RUST_LOG` | 否 | env-filter；缺省 `info,flow_engine=debug,flow_rpc=debug,flow_backend=debug` |

`FLOW_JOURNAL_TOKEN` 是管理令牌，等于全部权限，不要发给成员或外部系统：成员用
`[[api_keys]]`，外部系统用 webhook 自己的调用密钥（§8.1）。

**一个进程就是一个租户**（DESIGN §C7）。key 只区分同一个团队里谁能做什么，不隔离数据。
多个团队要各起一个工作区，见 [KUBERNETES.md](KUBERNETES.md)。

### 2.4 启动

```sh
# 标准方式
export FLOW_JOURNAL_TOKEN="$(openssl rand -base64 48)"   # ≥32 字节
export FLOW_JOURNAL_DATA_DIR=/var/lib/flow/journal
dist/journal/run-server.sh
```

`run-server.sh` 的默认值：

| 变量 | 默认 |
| --- | --- |
| `FLOW_DATA_DIR` | `$DIR/secrets` |
| `FLOW_JOURNAL_DATA_DIR` | `$DIR/journal` |
| `FLOW_JOURNAL_ADDR` | `127.0.0.1:9802` |
| `FLOW_JOURNAL_HTTP_ADDR` | `127.0.0.1:9803` |

**就绪标记**：启动行带 `local_addr=` / `http_addr=` 字段。测试 harness 用它判断
端口已绑（`flow_test_support::io::spawn_reporting_ports`），**不要改这两个字段名**。

**启动失败是明确失败，不是降级**：

| 现象 | 报错 |
| --- | --- |
| token < 32 字节 | `FLOW_JOURNAL_TOKEN must contain at least 32 bytes` |
| data_dir 未配置且无用户主目录 | `journal 数据目录缺失`（缺省落 `~/.flow/journal`，仅无 home 的退化环境报错） |
| 同目录已有写者 | `data directory is locked` |
| 找不到 flow-executor | `cannot locate flow-executor next to ...` |
| 存量配置包含 `[journal.cluster]` | “unknown field cluster”；删除整个配置段后重启 |
| `mode=remote` 但缺 `[execution.remote]` | `execution.mode=remote 时必须配置 [execution.remote]` |
| `mode=in_process` | `execution.mode=in_process 已删除：本地执行只有 ipc` |
| `x_max` 越界 | `execution.x_max 必须在 1..=16` |
| WSS 只配了一半 | `wss_addr 与 agents 必须同时配置` |
| `FLOW_FROZEN` 写了别的值 | `FLOW_FROZEN must be 0 or 1` |
| `[[api_keys]]` 有一条不合法 | 指明是哪个 id、哪个字段 |
| 凭据表重复 id/token | `execution.remote.agents 重复的 agent id：…` / `…重复的 token…` |

**发布前检查配置**：`flow-journal-server --check [--config 路径]` 只加载并校验配置，
不启动服务。运行中的服务遇到写坏的配置会沿用上一份，要到下次重启才起不来，所以改完
配置先用它查一遍。合法退出 0，否则打印原因、退出 1。

---

## 3. 启动 agent（remote 模式）

```sh
flow-agent \
  --control-addr master.example.com:9700 \
  --agent-id agent-01 \
  --ca-cert /etc/flow/ca.pem \
  --cert /etc/flow/agent-01.pem \
  --key /etc/flow/agent-01.key \
  --slots 8
```

- **证书 CN 必须与 `--agent-id` 一致**，否则握手被拒。
- agent 侧能力目录必须是 `[relay, resource_report, reconnect]` 的超集。
- `flow-executor` 同样要在 agent 同目录（或用 `--executor-bin` / `FLOW_EXECUTOR_BIN`）。
- WSS 场景（代理终止 TLS）：`--wss-url wss://... --token <本 agent 的令牌>`；
  master 侧按 `[[execution.remote.agents]]` 的 token→agent_id 映射表反查身份，
  自报的 `x-flow-agent-id` 头只做一致性断言（不匹配即 401）。

逐节点 Worker 中继的连接参数来自 CLI 参数与对应环境变量，CLI 参数优先。旧 `[agent]` 分区在读取时忽略，保存配置时移除。
`--data-addr` 已废弃——上联已单流化为单条 TLS 连接，该参数被
忽略（不报错，只为存量脚本兼容）。所谓「单流」是指控制语义与 data 语义的帧复用
同一条物理连接，靠接收侧的帧预算分类区分，**不是**有两条连接。

---

## 4. 关机与重启

### 4.1 优雅停止

停止协调循环并等待执行任务退出，接续 owner 已持有的提交，关闭写入线程，释放成员资格，
最后关闭只读查询连接。没有独立 projector，不需要等异步可见性。

发送 SIGTERM/SIGINT 并等待退出。SIGKILL 后 SQLite 恢复已提交事务；正常重启不依赖
应用 checkpoint 或完整历史重放。子进程生命周期及未知外部操作仍按执行协议处理。

缺省收到信号就停，在飞的外部操作结果不明，重启后要人工裁决。设了
`FLOW_SHUTDOWN_GRACE_SECS` 就先停止发出新的外部操作，等在飞的结束并记完账再退出，
到时间还没结束的才转人工裁决。等待期间仍能查看和操作，只有节点级审批会被拒绝。
服务管理器的强制终止时间（systemd 的 `TimeoutStopSec`、Kubernetes 的
`terminationGracePeriodSeconds`）必须更长，建议至少多 30 秒。`flow-agent` 用同一个变量或
`--shutdown-grace-secs`。

### 4.2 重启

取得 flock，打开 flow.sqlite/WAL，加载控制元数据与非终态执行，播种 dirty runs，
提交新 master epoch 后继续安全工作。已授权而结果未知的操作停在 awaiting_resume，
必须明确裁决，不能借重启重新发送。

## 5. 离线维护（flow-journal-tool）

CLI 先取数据目录排他锁，须在服务停止时运行：

```sh
flow-journal-tool verify <data_dir>
flow-journal-tool rebuild-index <data_dir>
flow-journal-tool backup <data_dir> <new_destination>
flow-journal-dev --data-dir <data_dir> check-projection
```

- verify：SQLite integrity/foreign-key 检查、事实与当前实体摘要、已发布正文闭环检查。
- rebuild-index：SQLite 原生 REINDEX；不创建应用位置索引。
- backup：停机后生成当前状态、事实、回执和正文的快照。启用整次 Run 委托的
  Master 同时备份 `workflow-dispatch.sqlite`，两份快照通过校验后一起发布。
  恢复时使用整个备份目录。目标应为新目录或空目录。
- check-projection：停写后用 reducer 从 LSN 1 重放全部事实，把应得的
  `current_entities` 与库中当前行逐行比较；报告 body/`last_lsn`/缺失/多余行。
  它只读事实、不就地修复；不一致时保留原库作为证据。

未发布值不能被业务引用；值连续性、总字节和摘要只在写入时校验一次。
不提供就地 rebuild-projection 或日志前缀 repair。损坏数据保留证据，从经过 verify 的
一致备份恢复；不能把不完整事实前缀当成当前执行状态。

### 5.1 文件职责

| 路径 | 职责 |
| --- | --- |
| flow.sqlite、活跃 WAL | 工作流、Run 状态与事实的权威 |
| workflow-dispatch.sqlite、活跃 WAL | 整次 Run 的 Runner 注册、权限、分配与同步状态 |
| SQLite shm | SQLite 自行管理，不在运行中手工操作 |
| observations/ | 独立观测日志，删除后不可恢复，不影响业务状态 |

不生成 journal/checkpoints/indexes、execution-index.sqlite 或 projection.sqlite。

---

## 6. 故障处置

### 6.1 症状 → 原因 → 处置

| 症状 | 原因 | 处置 |
| --- | --- | --- |
| 起不来：`data directory is locked` | 同目录已有写者（或上次没退干净） | `ps` 找进程；确认无存活进程后重启。**不要**手动删锁文件 |
| 写全部返回 `-32021 limit` | 在飞 run 数达 `R_MAX = 1000` | 等 run 终态；不要调大（这是主进程状态内存约束） |
| 日志刷 `coordinator stalled: journal writer failed` | journal 写入**永久**失败 | 磁盘满/权限/IO 错误。**系统已停摆**，修磁盘后重启 |
| run 卡在 `awaiting_resume` | 外部操作结果不明 | **设计行为**。去外部系统查明，用 `run.adjudicate` 明确告诉引擎 |
| run 卡在 `running` 且某节点 `waiting{signal}` | 人工节点在等人 | 设计行为。`run.signal` 交付 |
| 委托的 run 一直 `running`，详情页显示「等待节点重连」 | 那台 Runner 不在线 | 把它恢复上线。它的状态目录丢了就强制移除（§1.2），run 随后记为失败 |
| 写操作全部返回 `-32012`「工作区已冻结」 | 以 `FLOW_FROZEN=1` 启动 | 核对完去掉它再启动（§6.4） |
| agent 连不上 | 证书 CN 与 `agent_id` 不符 / 网络 | 看握手日志；`STARTUP_TIMEOUT_MS = 10s` 内没 Welcome 即失败 |
| 远端派发全部 `LinkClosed` | 上联断 | agent 会自动重连 + Resume 对账；查对账裁决结果 |

HTTP 节点的 `proxy` 属于工作流版本参数。修改后须发布再启动新运行；编辑器会拦截
未保存或未发布的画布，避免静默运行旧配置。已启动运行保留启动时的版本。

`proxy = "http://127.0.0.1:7890"` 也可代理 HTTPS 目标（通过 CONNECT 隧道）。
`https://` 表示连接**代理服务器本身**时使用 TLS，不是按目标 URL 的协议填写。
地址须从执行器所在机器可达；remote 模式的 `127.0.0.1` 指 agent 所在机器。
代理连接失败时，节点日志会包含 CONNECT、认证、DNS 或 TLS 的底层错误原因。

### 6.2 `awaiting_resume` 处置流程

这是**唯一需要人工介入的状态**（DESIGN §C4）。步骤：

1. 找到 run 与节点：`flow-cli run timeline <run-id> --json`（或 `run get` / Web 运行详情）里节点的 `operation_id`；`run.get` 的状态应为 `awaiting_resume`。
2. **去外部系统查明真相**——那个 HTTP 请求到底发出去没有、结果是什么；
3. 按真相裁决。CLI 没有专用 `run adjudicate` 子命令，使用通用 `journal call`（CLI 会自动补 `request_id`；Web 运行面板也可直接裁决）：

```sh
# 情况 A：外部操作其实成功了，手工补录结果
cat > /tmp/decision.json <<'EOF'
{"run_id":"<id>","node_id":"<n>","operation_id":"<op>",
 "decision":"accept_output","output":{"ok":true},"reason":"..."}
EOF
flow-cli journal call run.adjudicate --params /tmp/decision.json

# 情况 B：确认没产生副作用，重试（把 decision 改为 retry，省略 output）
# 情况 C：确认失败，放弃该分支（把 decision 改为 failed）
```

- `reason` ≤ 4096 字节；`decision` ∈ `accept_output | retry | failed`。
- `retry` 会把节点打回 `Pending`，协调循环以 `attempt + 1` 重新派发。
- **裁决前务必真的查过外部系统**。`retry` 是你在用运维权限覆盖「不自动重发」
  这条铁律——覆盖错了就是重复扣款。

### 6.3 数据库损坏

停服务、保留原库和 WAL，运行 `flow-journal-tool verify <data_dir>` 定位结构、事实或正文错误。
从校验通过的一致备份恢复到独立目录，按 §6.4 启动。不截断原库，不自动重新发送未知副作用。

### 6.4 从备份或快照恢复之后

恢复出来的数据停在过去，不知道之后发生过什么。直接启动会把已经做过的外部操作再做一遍，
所以先核对、再放行：

1. 用 `FLOW_FROZEN=1` 启动。此时只能查看和取消 run：不派发、不触发定时任务、不接 Runner，
   `/invoke` 和 `/hooks` 返回 503。
2. 逐个核对未结束的 Run，包括快照中还没分配 Runner 的任务。先停掉旧 Master，核对所有可能接手的 Runner 和下游系统。快照之后可能已改派、签发离线许可或产生外部操作。无法排除重复执行时取消根 Run。取消不会撤回已发出的外部操作或离线许可。
3. 去掉 `FLOW_FROZEN` 并重启。本地 Run 恢复执行。委托给 Runner 的 Run 继续等待核对，普通重启不会解除等待。
4. 管理员用 `flow-cli journal agents list` 查看 `restore_holds`。确认可以安全继续后，用 `flow-cli journal agents confirm-restore RUN_ID REVIEW_ID` 逐条放行。每次冻结启动都会换发核对编号。待核对期间保留配套的 `workflow-dispatch.sqlite`，不要降级到不识别核对状态的程序。

冻结期间错过的定时触发，放行后最多补最近一次。备份之后、冻结之前的不补，因为分不清是否已经触发过。

---

## 7. 容量预算

### 7.1 内存

| 项 | 约束 | 依据 |
| --- | --- | --- |
| 在飞 run 数 | `R_MAX = 1000` | 主进程状态内存约束（**不是**协议量） |
| 在飞派发数 | `A_MAX = 16` | 协议活跃派发上界 |
| 执行器进程数 | `x_max`（1..=16，默认 4） | 进程数 × RSS |
| 单执行器 JS heap | 32 MiB | QuickJS 上限 |
| 单执行器输入面 | `INPUT_BUDGET = 8 MiB` | 传输聚合硬限 |
| 全局持久窗口 | `A_MAX × W_BYTES = 32 MiB` | 审计在途字节 |
| 单条审计记录 | `MAX_AUDIT_RECORD_BYTES = 512 KiB` | 必须 ≤ `W_BYTES` |
| 定义缓存 | `DEFINITION_CACHE_MAX = 128` | 终态 run 的定义条目随终态逐出 |

**`A_MAX` 不得用来论证主进程状态内存，`X_MAX` 不得用来论证审计吞吐。**
这两组量约束的是完全不同的事物（DESIGN §contract.rs 头部注释）。

### 7.2 磁盘

| 项 | 边界 |
| --- | --- |
| 业务数据库 | flow.sqlite，WAL + synchronous=FULL |
| 接受事务编码预算 | ≤1 MiB |
| inline 阈值 | ≤64 KiB |
| BLOB 分块 | ≤256 KiB/块，单值≤256 MiB |
| 当前实体 | 覆盖更新，不保存永久整态版本 |
| 历史/正文/回执 | 本次保留全部，不引入 TTL 或 GC |
| observations | 独立的容量与条数限额 |

命令大输入先进入匿名临时文件（单值上限 `VALUE_BUDGET = 8 MiB`，定义本体上限 `MAX_LINE_BYTES = 1 MiB`），暂存总预算 16 MiB。writer 逐块读取，值块、发布与最终命令共享一次 COMMIT；拒绝或重复请求不会发布暂存值，取消／崩溃会释放未提交的暂存文件。历史事实与外部调用捕获证据继续完整保留。

容量测量分开统计当前实体、事实、BLOB、索引、WAL 和空闲页。长读和大值会影响 WAL
回收与备份成本。checkpoint 是 SQLite WAL 维护，不再产生应用状态快照。

### 7.3 网络（remote 模式）

| 项 | 值 |
| --- | --- |
| 控制帧 | ≤ 128 KiB（`CONTROL_MAX_FRAME`） |
| data 语义帧 | ≤ 1 MiB（`DATA_MAX_FRAME`） |
| 传输块 | 256 KiB（`TRANSFER_CHUNK_BYTES`） |
| agent 每执行器队列 | 8 帧（`PER_EXECUTOR_QUEUE`） |
| agent 上联出队 | 256 帧 / 8 MiB（`UPLINK_OUT_QUEUE` / `UPLINK_OUT_BYTES`） |
| 公平轮转 | 64 KiB 或 4 帧/轮（`FAIR_TURN_BYTES` / `FAIR_TURN_FRAMES`） |
| agent 连接数上限 | **无常量**；并发由两道闸约束：全局 `Semaphore(A_MAX=16)` + 每 agent `slots_total` |
| 操作请求传输 | 8 MiB / 最多 16 个并发传输（`OPERATION_TRANSFER_LIMIT` / `_COUNT`） |
| 执行器输入聚合 | 8 MiB（`INPUT_BUDGET`） |

「单流」不意味着只有一种预算：控制语义与 data 语义的帧跑在同一条物理连接上，
由接收侧按消息类型分别按 128 KiB / 1 MiB 复核，超限即拒绝。

---

## 8. 安全边界

### 8.1 已做的

- 数据目录 0700、文件 0600；符号链接一律拒绝。
- 单写者靠 `flock` 排他（OS 层，不靠应用层约定）。
- RPC、订阅和下载用同一份判断：管理令牌，或够级别的 `[[api_keys]]`。**两种承载方式，别混用**：
  - **WS RPC**（`journal_v2`）：token 是 params 对象里的 `_token` **字段**，
    不是 HTTP 头。`admit_call` 对**每个**方法（含读面与订阅）都校验，通过后把
    `_token` 从 params 里删掉再分发。
  - **HTTP** 下载 `/runs/{id}/values/{oid}`（`read` 级即可）：走
    `Authorization: Bearer <token>` 头，大小写敏感的 `"Bearer "` 前缀。
- webhook（`/hooks/{id}`、`/invoke/{id}`）用它自己的调用密钥，服务端只存摘要。
  另要 `Idempotency-Key`（≤128 字节），body ≤ 8 MiB。`/hooks` 目前也还接受管理令牌，
  每次记一条警告，下个版本去掉。
- 所有凭据都做常量时间比较；key 和调用密钥先取摘要再比。
- `/invoke` 返回的 `run_token` 由独立密钥签名，换管理令牌不会让它失效。
- 密钥参数只存名称；真值来自 AES-GCM 加密存储（设置页密钥管理）或 `FLOW_SECRET_<名称>` env（stored 优先），**永不落 journal 明文**；
  凭据只在签发 `OperationPermit` 时解析，不进授权事实。
- JS 沙箱无文件系统/网络/`require`。
- 客户端 token 缺失/不符 → `-32001 unauthorized`（订阅是 reject，HTTP 是 401）。

### 8.2 没做的（不要假设有）

| 项 | 状态 |
| --- | --- |
| 同一进程内的多租户 | **未实现**，也不打算做。一个团队一个工作区 |
| 统一登录（SSO/JWT） | **未实现**。成员用 `[[api_keys]]` |
| RPC 传输加密（TLS on WS） | **未实现**。缺省只听 loopback |
| 速率限制 / 防重放 | **未实现**（`request_id` 幂等不是限流） |
| 通用 RPC 调用审计 | **未实现**。`Command` 事件只记产品命令，不含调用方身份；权限裁决/审批/授予另有 `permissions.audit.page` 专用审计 |

**对外暴露必须自备外层**：TLS 终止 + 认证网关。`journal.addr` / `http_addr`
绑到非 loopback 地址时，流量是明文的。

---

## 9. 升级

### 9.1 SQLite 存储格式

本地业务库为 `flow.sqlite`，格式版本 5。v4 库不能直接打开，当前升级工具仅支持 v3。旧 JSONL/派生库目录不自动转换。SQLite v3 使用 `flow-journal-tool upgrade OLD NEW` 离线复制到新目录，源目录不修改；升级后执行 `check-projection` 再切换数据目录。完整结构与恢复契约见 [ADR 0002](adr/0002-sqlite-persistence.md)。

### 9.2 协议版本

`PROTOCOL_VERSION = 9`（postcard 单流帧：`u32 body_len | postcard(Message)`）。
**master 与 executor/agent 必须同版本**——执行器握手 `Hello`/`Welcome` 与
agent 上联握手 `AgentHello`/`AgentWelcome` 的 `version` 字段不符直接失败，
不协商、不降级、不逐帧校验（版本门集中在握手）。postcard 的变体索引是
位置编码，没有版本门的跨版本配对会静默错解成另一个消息类型。

改 `crates/execution/flow-dispatcher/src/execution_protocol/contract.rs` 的任何常量都构成协议变更，
必须 bump `PROTOCOL_VERSION`。升级 = **同批替换全部二进制**
（`flow-journal-server` + `flow-executor` + `flow-agent`）。
v7 的执行上下文和 regression 隔离、v8 的权限模型、v9 的 condition 多分支（`branch` 改为端口名、
等待请求去掉 delay 类别）都要求同批替换全部二进制，旧执行器/agent 在握手处拒绝。

### 9.3 升级步骤

整次 Run 部署升级前，先用新版 `flow-journal-tool` 备份两份库。新版 Master
首次打开调度库时会迁移待投递命令表、创建消费水位并对账。首次扫描耗时与历史数据量
有关。回退 Master 时使用迁移前的完整备份。

出现 `workflow delivery deferred` 时，先用原请求 ID 查
[投递状态](design/06-rpc.md)。Master 每 10 秒自动对账，持续积压时检查磁盘空间、
SQLite 写入错误及 Runner 在线情况。若报告 `foreign dispatch database` 或
`dispatch ahead of journal`，请停机核对两库是否来自同一份备份。不要删除调度库、
修改消费水位或用新请求 ID 盲目重发。

```sh
# 1. 停服务（等优雅退出，见 §4.1）
# 2. 备份
flow-journal-tool backup <dir> <backup>
# 3. 替换全部二进制（同目录！）
# 4. 校验
flow-journal-tool verify <dir>
# 5. 起服务，看启动行的 local_addr=/http_addr=
# 6. 确认没有 run 卡在意外状态
flow-cli run list --status awaiting_resume
```

---

## 10. 常用命令速查

```sh
# 服务
dist/journal/run-server.sh

# 维护（服务停止时）
flow-journal-tool verify <dir>
flow-journal-tool backup <dir> <dst>
flow-journal-tool rebuild-index <dir>
flow-journal-dev --data-dir <dir> check-projection

# 开发（均需指定 --data-dir）
flow-journal-dev --data-dir <dir> run --definition wf.json --input in.json
flow-journal-dev --data-dir <dir> resume   # 只按已提交事实恢复安全的活
flow-journal-dev --data-dir <dir> status   # 打印恢复态，不启动执行

# agent
flow-agent --control-addr master:9700 --agent-id a1 --ca ca.pem --cert a1.pem --key a1.key --slots 8

# 基准
flow-journal-bench
```

---

### 10.1 导出一页 OTLP 日志

使用与其他 CLI 命令相同的 RPC 地址和令牌。下例把一页日志写到本地文件。

```sh
flow-cli run otel-logs "$RUN_ID" --limit 100 > observations.otlp.json
```

`--from-seq` 指定起始观测序号，包含该条记录。单页至多 256 条，达到服务端
字节上限可能提前结束。非空页会在标准错误中提示下一页起点，空页表示暂时无更多
可读记录。出现历史不完整告警时，使用 Journal 核对运行结果。

默认输出关联 ID、日志级别、观测时间和少量属性。仅在允许保存自由文本的环境中
加 `--include-body`。日志正文可能包含业务数据。命令不会向外部 Collector 发送数据。

### 10.2 采集本机执行链路

分别在服务端、远程 Runner 和 CLI 启动前设置 `FLOW_OTEL_STDERR=1`。本地
执行器从启动它的进程继承开关。默认关闭，无需配置外部端点。可以只开启部分
进程，未开启进程的 Span 会缺失。使用部署环境现有的 stderr 采集方式保存日志。

```sh
FLOW_OTEL_STDERR=1 flow-cli run start "$WORKFLOW" --json 2>cli.stderr
sed -n 's/^FLOW_OTLP //p' cli.stderr server.stderr > traces.jsonl
```

示例假设服务端标准错误已保存在 `server.stderr`。每行是独立的 OTLP JSON
请求，批量文件不能直接作为单个请求提交。远程运行还需收集 Runner 的标准错误。
用 `traceId` 关联各段，用 `spanId` 对照 §10.1 的节点日志。节点 ID 会明文输出，
不附带输入、结果、凭据和错误正文。原始标准错误可能含其他日志，按敏感数据管理。

服务端、Runner 和执行器各自使用 256 条的有界队列。队列满、写入失败、单行超过
4096 字节或进程退出时可能丢失。CLI 同步写入启动请求的 Span。采集仅用于诊断，
恢复和审计以 Journal 为准。详见[追踪设计](opentelemetry-design.md)。

## 11. 事故检查单

按顺序过一遍，多数「引擎坏了」其实是这些情况之一（没有独立投影，不存在投影追赶问题）。

```
□ 1. 服务起来了吗？
     - 没有 local_addr= 启动行 → 起失败，错误信息就是原因（§2.4 表）
     - data directory is locked → 有残留进程

□ 2. 写者健康吗？
     - 日志有 "coordinator stalled: journal writer failed" → 磁盘问题，已停摆

□ 3. run 停在哪？
     - awaiting_resume → 需要人工裁决（§6.2），不是故障
     - running + 节点 waiting{signal} → 人工节点在等，不是故障
     - running + 节点 waiting{retry|旧 delay} → 定时未到，查 wake_at
     - running + 节点 waiting{approval} → 等人工审批（approvals.list）
     - running + 节点 waiting{child} → 子 run 未终态
     - running 且无等待 → 协调循环问题，看 coordinator_ticks 是否在涨

□ 4. remote 模式额外看：
     - agent 连上了吗（AgentWelcome 收到了吗）
     - CapacityReport 在更新吗（slots_total 在变吗）
     - 有 Resume 对账的 ReconcileRequired 吗（那需要人工核对）
```

**`coordinator_ticks` 与 `coordinator_last_tick_ms` 是最有用的两个诊断字段**：
前者不涨 = 协调循环死了；后者不动 = 循环卡住。二者都可以从诊断接口读到。

## Harness Agent（内置 agent 模式）部署与安全边界

### 分发

Harness 的 agent 模式由自定义节点包 `harness-agent` 提供。部署时将清单与
`flow-harness-node` 一起安装到目标 Worker 的自定义节点目录。
执行器通过 `flow-harness-protocol` 与节点进程通信，master 和执行器
仍按执行协议版本与 `RUNTIME_ID` 校验兼容性。

### 配置与密钥

- `mode=agent` 的节点 `workdir` 可留空，执行器会创建临时工作目录并在结束后清理。
  仅在需要访问项目文件时填写执行器所在机器上已存在的绝对目录。
  仓库当前 GitHub Trending 示例已不配置 `workdir`；旧导入版本若仍填
  `/absolute/path/to/workdir` 之类的占位值，请清空 `recommend` 节点的该字段，发布后启动新运行。
- 模型配置在 `[harness.agent]`（base_url/model 成对启用；api/proxy/限额可选）。
  **run 启动时冻结进执行快照**：重启后改配置只影响新 run；回归候选继承
  baseline 的冻结配置。Settings 页保存后需重启生效。
- API key 只以密钥名出现在节点参数（`api_key`，`x-secret`）；真值来自密钥
  管理体系（stored 优先、`FLOW_SECRET_*` 兜底），经授权许可（内存）以**参数**
  传入 `flow-harness-node` 进程内的 agent-host 无头装配。**任何环境变量都不携带 key**：
  workdir 的 `.conga/hooks.json` 钩子、bash 工具的子进程都读不到。
- `flow-harness-node` 的 agent-host 无头装配把 `CONGA_CONFIG_DIR`/`CONGA_PROJECT_DIR`
  钉进本次 run 的临时根（任务结束恢复）：`settings.json` 在 flow 路径上**永不被读**
  （stream_fn 注入使加载分支不可达），workdir 的 `.env`/`.conga/config.toml`
  不被自动装配。agent 回合在独立节点包进程内串行处理，不污染主进程环境。

### 生命周期与资源预算

- agent 节点使用一次性 executor，结果提交后也回收整个会话/Job；普通节点继续复用执行器。
- `timeout_ms` 从取得许可开始覆盖初始化、运行、清理和 outcome 落账；取消/超时保留不确定结果，不自动重放。
  独立系统线程在截止/取消后给予 5 秒宽限（检查粒度 250ms），到期退出 executor。父端另有不受心跳延长的截止时间，触发有界取消排空和会话级 kill/wait/reap。
- agent 并发至多 `ceil(派发上限 / 2)`。`x_max=4` 时至多 2 个；`x_max=1` 只能串行。
  远程执行也受全局 16 个派发上限约束，增加 worker 不会自动提高该上限。
- Linux/macOS 每 250ms 采样会话 RSS 与进程数，预算 1 GiB / 64 个进程；越界或采集失败时退出。
  RSS 累加包含共享页，属于保守预算；采样不能阻止瞬时分配。Unix 工具继承单文件 256 MiB 硬限制。
- CPU 总量、总磁盘、总模型费用以及主动脱离会话的 daemon，需由部署级容器、文件系统配额及供应商额度约束。
  Windows 等其他平台本轮只提供生命周期看门狗，不能套用 Linux/macOS 的 RSS/PID 保证。

### 环境与保留

- HOME、XDG、CARGO_HOME 继承执行器环境白名单，**不指向临时根**。工具可能读取 git/ssh/registry 等配置；
  需要隔离时用独立 worker 用户与受限容器。CONGA_CONFIG_DIR/CONGA_PROJECT_DIR 单独钉定到本次操作临时根。
- 受管 harness agent 的工具动作逐次按 workflow/node 权限裁决；`execute` 模式允许经授权的读写、联网和 shell，随机 workdir 只是临时工作目录，不是 OS 安全沙箱。
- 正常路径尽力删除临时根；强制退出可能留有 `flow-harness-*` 目录。只在确认相关 executor 已回收后清理这些目录。
- 工作流每个对象在协调器常驻最新版本与最高已发布版本；旧版本按需从 SQLite 读取。
  软删除保留对象和历史，已启动 run 的冻结定义与回执仍有效。
- 当前事实、正文及幂等回执不自动 TTL/GC。制定磁盘与备份预算，使用 `flow-journal-tool backup` 做一致备份，
  用 `verify`/独立目录恢复演练核对。归档删除前必须证明活动运行、冻结子流程、审计和回执的引用闭包完整，不能直接删旧 BLOB 或事实。

### 可重复的 agent 混合负载验收

```sh
cargo build --locked --offline --release -p flow-node-runtime -p flow-perf -p flow-harness-node \
  --bin flow-executor --bin flow-capacity --bin flow-harness-node
workdir=$(mktemp -d)
FLOW_OTEL_STDERR=1 ./target/release/flow-capacity agent-soak "$workdir/db" "$workdir/report.json" \
  180 "$PWD/target/release/flow-executor" 2>"$workdir/server.stderr"
```

将 `agent-soak` 改成 `soak` 可跳过模型与工具。压测工作流显式声明本地 HTTP
测试端点的权限。Agent 另授予本地 mock 模型、测试密钥和指定 echo 命令的权限。
高频脚本每次写入 2,000 行日志。检查报告的 `result.samples[].observation_loss`
了解观测丢失情况，该计数独立于 stderr 中的 Span。取消输入节点是预期负载。

使用全新目录。负载包含普通脚本、日志、HTTP、输入节点、人工任务、取消及内联 agent 的两轮模型/真实 bash 工具调用。
provider 为本地确定性 mock，不消耗真实模型费用。JSON 写明环境、时长、提交/成功/取消/失败数、provider 调用数、延迟、进程树资源、重启与持久化诊断。
默认最多 4 个并发 run、每 200ms 尝试提交一次；这是可复现的回归场景，不是饱和容量或生产 SLO。
生产发布还需在目标平台按实际模型响应、工作目录体量、并发和持续时间复测。
