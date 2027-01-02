# flow-web 前端拖拽流程编辑器

直接使用请看[桌面版安装与第一次运行](../README.md)。下文面向源码开发。

Vue 3 + Vite + TypeScript + vue-router + Tauri 2，支持浏览器与桌面应用，画布基于 @vue-flow/core。直连 flow-journal-server
（JSON-RPC 2.0 over WebSocket），覆盖 编辑 → 保存 → 发布 → 运行 → 实时监控 全流程。

## 页面结构

| 路由                      | 页面                                                                                  |
| ------------------------- | ------------------------------------------------------------------------------------- |
| `/`                       | 仪表盘：全局统计、小时趋势、失败与审批入口、最近运行和工作流成功率    |
| `/workflows`              | 工作流列表：新建、版本发布状态、打开编辑器、触发器、运行记录和删除                              |
| `/workflows/:id`          | 编辑器：顶部条（保存/发布/运行/权限）+ 左节点面板、中画布、右参数与运行面板                |
| `/workflows/:id/versions` | 版本历史：版本表格（状态/校验和/时间）+ 加载到编辑器 / 以此版本发布 + 两版结构化 diff |
| `/workflows/:id/triggers` | 触发器：定时调度（cron/input 行内编辑 + 下次触发，10s 轮询）与 webhook（hook URL 复制 / curl 示例 / 调用合同） |
| `/workflows/:id/permissions` | 工作流/节点权限查看与编辑（execute / plan / bypass 模式与能力条目） |
| `/workflows/:id/runs`     | 该工作流的运行历史（3s 轮询）                                                         |
| `/runs`                   | 全局运行记录，按状态、来源筛选，在已加载记录中搜索名称或 ID                                                      |
| `/runs/:runId`            | 运行详情：信息头 + 只读 DAG（按 run 钉死的版本渲染、保留运行态着色）+ 实时时间线      |
| `/journal`                | 事件审计：journal v2 审计记录、原始快照与观测记录检查台（运维/调试面，可直连任意 journal 工作区）   |
| `/settings`               | 运行环境、环境变量、密码与密钥、服务与连接（浏览器）、执行器、Harness、自定义节点与常驻服务                           |
| `/agents`                 | Agent 节点（Master–Agent 管理页）：CRUD 列表，页头邀请节点，行菜单排空 / 恢复 / 轮换 / 移除 / 执行权限 / 离线许可，待审批裁决         |

服务部署模型为单 master／SQLite，可通过远程 agent 扩展执行容量，agent 注册表在
「Agent 节点」页管理。前端不包含 cluster 注册页面。

全局通知走右上角 Toast，确认/输入走 Modal（替代原生 prompt/confirm）；
有未保存修改时离开编辑器路由会先确认。

## 运行与设置

仪表盘的总数和成功率按全部记录计算。趋势图读取全局 `run.stats` 的 `hourly`，每项为小时起点和启动次数，包含当前未结束的小时。旧服务未提供该字段时显示“暂无小时统计”。最近运行的筛选只作用于最近十条。点击工作流名称快速查看运行，点击“详情”进入完整画布。

设置支持用 `/settings?tab=environments`、`/settings?tab=variables`、`/settings?tab=secrets` 直接打开相应分区。在环境卡片中选择变量或密钥可保留目标环境，侧栏当前运行环境不受影响。复制环境仅复制变量。密钥弹窗只能查看本次输入，部署注入的密钥只读。

当前浏览器的 API 令牌不回填。地址不变时留空可保留原令牌。切换到其他服务时请重新填写目标服务的令牌，同时清空两个地址和令牌会恢复部署默认连接。

## 画布、Raw JSON 与 AI 助手

在工作流编辑器的工具栏打开 **Raw JSON**。支持直接编辑定义，也可粘贴带有 `definition` 的导出文件。格式化只整理文本。切回画布、保存或发布前会校验未应用的草稿。校验失败时保留原文，应用成功后可用画布撤销恢复。

**本地恢复**　画布或 JSON 停止修改约 450 毫秒后，编辑器把当前定义暂存到浏览器 IndexedDB。JSON 未应用时优先保留草稿原文，包括语法错误。重新进入时点击「恢复到 JSON」检查差异，版本不一致时尤其要核对。恢复不会改动服务端。手动保存、撤销到保存点或明确放弃会清除当前暂存。多个标签页各自写入，按服务、环境和工作流查找。

在画布和同一工作流的权限详情之间切换时，暂存会继续。权限详情显示已保存版本的权限，返回画布可继续编辑。离开工作流时可选择「保存并离开」「放弃修改」或「取消」。保存失败会保留修改，保存成功也不会自动发布。

暂存是本机明文副本，浏览器清理数据后无法恢复。同一浏览器配置下的其他使用者可能读到草稿。工作流只应填写密钥引用。暂存失败时请手动保存。Monaco 在打开源码或代码参数时加载，资源加载失败时可用基础文本框。

**AI 助手**　先配置 `harness.agent` 并安装可用的 Harness 节点包，选择已登记的模型密钥名称。助手独立运行，权限限定为指定提供方、模型和密钥。同一编辑会话中配置未变会复用已发布的助手版本。助手运行会留下记录，收起面板不会停止运行。旧版本创建的助手工作流及历史记录不自动迁移。

- 默认只发节点 ID、类型、参数名、连线、最近三次提问及已选的运行诊断摘要。选中节点时只发它和直接相邻节点的结构。结构超过 24,000 字符时先缩小范围。参数值、脚本、原始错误、日志和运行输入输出不自动发送。需要分析具体代码时，在提问中提供脱敏片段。
- 可以要求修改参数、重命名、增删节点或调整连线。节点按 ID 对齐，连线按起点、端口和终点对齐。逐项勾选预览，权限变更默认不选。删除节点应同步删除相关连线。建议过期时重新提问。
- 在画布中接受会先调用后端校验，在 JSON 模式中接受只更新草稿。修改可撤销。保存和发布仍由用户确认。试运行使用当前草稿，定时任务与 Webhook 继续使用正式版。

**失败诊断**　在失败运行详情点击「AI 诊断与修复」，或在编辑器助手里选择「诊断运行」。面板先在本地列出最多五个失败节点，未失败时显示耗时最长的节点，并与该工作流此前成功运行中的同 ID、同类型节点对比。诊断只提取错误类别、版本、状态、尝试次数与耗时，无法归类时会标明。版本不一致时请核对目标节点。点击发送后才请求模型，修复建议仍需审核。不会自动重试或重放副作用。

运行控制台开启「开发者」并选择「时间线」可比较节点执行区间、查看输入输出。时间线按每批 100 行展开。

## 启动

```bash
# 终端 1：后端（仓库根）
cargo build -p flow-node-runtime --bin flow-executor
FLOW_JOURNAL_TOKEN='replace-with-at-least-32-random-characters' \
FLOW_JOURNAL_DATA_DIR="$PWD/.flow-journal" \
cargo run -p flow-rpc --bin flow-journal-server  # 默认 ws://127.0.0.1:9802

# 终端 2：前端
cd web
npm install
VITE_FLOW_TOKEN='replace-with-at-least-32-random-characters' npm run dev
# 默认 http://127.0.0.1:5173；token 与后端一致，也可在 UI 中填写
```

### 浏览器 / 桌面双入口

两种模式共用 `src/` 和服务端方法实现，调用层自动选择：

- **桌面**：应用启动时自动启动内嵌的 journal 服务，普通请求经 Tauri `invoke`
  直接调用 Rust 方法模块，订阅经 Tauri Channel 推送，无需另开后端进程或 RPC 端口。
- **浏览器**：经原有 JSON-RPC WebSocket API 连接独立的 `flow-journal-server`，支持远程部署。

桌面开发与安装包行为一致，执行 `npm run dev:desktop` 或打开 `Flow.app` 即可使用。

| 命令（在 `web/` 下执行） | 用途 |
| --- | --- |
| `npm run dev:browser` | 启动 Vite 并打开浏览器 |
| `npm run dev:desktop` | 启动 Vite 并打开 Tauri 桌面窗口 |
| `npm run build` | 浏览器静态产物 `dist/` |
| `npm run preview` | 本地预览浏览器构建 |
| `npm run build:desktop` | 构建当前平台的桌面安装包 |
| `npm run build:desktop -- --bundles app` | macOS 仅生成 `.app`，跳过 DMG |
| `npm run build:executor` | 单独构建执行器、内置自定义节点与 Playwright sidecar（`src-tauri/bin/`） |

桌面开发需要 Rust stable 与平台构建依赖：macOS 安装 Xcode Command Line Tools；
Linux 安装 WebKitGTK 4.1 等 [Tauri 系统依赖](https://v2.tauri.app/start/prerequisites/)。
当前内嵌后端沿用仓库的 Unix 运行时依赖，已验证 macOS；Windows 仍需原生端到端验收。
浏览器前端构建只需要 Node.js。

`dev:desktop` 自动启动 Vite，不需要提前运行 `dev`；5173 被占用时会明确报错。
窗口打开后，也可以在浏览器访问同一开发服务（浏览器仍需独立 API 后端）。桌面使用 hash 路由（如
`/#/workflows`），浏览器保留 history 路由；浏览器生产部署需将未知页面路径回退到 `index.html`。

原生工程位于 `src-tauri/`，有独立 Cargo workspace / lockfile，避免后端构建引入桌面系统依赖。
默认桌面产物位于 `src-tauri/target/release/bundle/`（设置 `CARGO_TARGET_DIR` 时随之改变）。
安装包必须在对应平台构建；对外分发的签名、公证需由发布环境配置。

桌面通过 Tauri `externalBin` 携带 `flow-cli`、`flow-executor` 与内置自定义节点 `flow-harness-node`、`flow-llm-node`、`flow-playwright-node`、`flow-playwright-js`，并在资源目录携带 `playwright/runtime`；`dev:desktop` / `build:desktop`
会在启动前自动执行 `npm run build:executor`，因此执行器与内置节点源码改动无需手动重建。
构建脚本还会用 curl、tar 和 npm 准备 Playwright sidecar，按目标平台下载并校验锁定的 Node.js 发行包，缓存到 `target/node-dist/`。浏览器由用户在设置或 Playwright 节点参数中按需准备，使用当前账号的 Playwright 缓存。运行时无需系统安装 Node.js；独立包安装方式见 [custom-nodes/playwright/README.md](../custom-nodes/playwright/README.md)。
执行器与主进程必须使用匹配的执行协议；缺失或不兼容的 sidecar 会明确拒绝启动。

桌面数据默认存放在用户主目录的 flow 主目录 `~/.flow`（可用 `FLOW_HOME` 覆盖），
与 journal-server / harness 沙箱统一布局：工作流、运行与权威事件保存在
`~/.flow/journal/flow.sqlite`，密钥与保留的旧数据使用 `~/.flow/data/` 目录，
可选配置文件为 `~/.flow/flow.toml`。需要隔离开发数据时，在启动前
设置 `FLOW_DESKTOP_DATA_DIR=/绝对路径`（或 `FLOW_HOME`）。桌面不会自动导入
原服务器数据目录，也不会自动迁移旧的 Tauri 应用数据目录
（`~/Library/Application Support/com.flow.workflow.desktop/`）。

应用启动会恢复本地运行并启动定时调度；无 `flow.toml` 时默认开启执行器预热
（`execution.prewarm = true`）：协调器就绪后立刻拉起一个空闲 `flow-executor`，
首次运行的节点派发省去进程启动 + 握手延迟；预热失败只告警，首次派发仍会懒加载。
退出时停止订阅、HTTP 和调度任务，关闭 Journal 并回收后端运行时。未完成的运行按
现有后端恢复规则在下次启动处理，退出不会将它们标为取消。
同一数据目录的第二个实例会拒绝启动，避免多个进程同时写入。

在设置中启用[本机命令行](../README.md#使用-flow-cli)后，桌面在 `127.0.0.1` 随机端口提供工作流和运行相关的 WebSocket RPC。
每次开启生成新的临时令牌，关闭或正常退出时删除数据目录中的 `desktop-cli.json`。

webhook 仍需接收 HTTP 请求，桌面仅在 `127.0.0.1` 随机端口开放此入口，触发器页面展示
实际地址（每次启动可能变化）。事件审计页在桌面直接打开本地数据，无需地址和令牌；
完整值下载走原生保存对话框和 Rust 流式写入。浏览器下载仍使用 `showSaveFilePicker`，
不支持该 API 时提示使用 CLI。

传输适配位于 `src/rpc/`，内嵌服务和 Tauri 命令位于 `src-tauri/src/`。桌面始终使用
本地服务；以下 `config.json` 和 `VITE_FLOW_*` 地址设置仅作用于浏览器。

浏览器 flow-journal-server 地址可用环境变量覆盖（需在 vite 启动前设置）：

```bash
VITE_FLOW_RPC=ws://127.0.0.1:9802 npm run dev      # JSON-RPC WebSocket
VITE_FLOW_HTTP=http://127.0.0.1:9803 npm run dev   # webhook HTTP 入口（触发器页展示 hook URL 用）
```

部署时也可不改构建：在 web 根目录放 `config.json`（见 `public/config.example.json`），
启动时拉取一次，优先级高于 `VITE_FLOW_*`：

```json
{ "rpcUrl": "wss://flow.example.com", "httpUrl": "https://flow-hooks.example.com" }
```

## 设置页与统一配置

「设置」页（`/#/settings`）分区为运行环境、环境变量、密码与密钥、服务与连接（浏览器）、执行器、Harness、自定义节点与服务。下面对统一配置与密钥做补充说明：

- **统一配置**：读写服务端 `flow.toml`（分层：CLI `--config` > 环境变量 > 配置文件
  > 内置默认值；示例见仓库根 `flow.config.example.toml`）。修改**重启后生效**（`[permissions].approval_ttl_ms` 立即用于新审批），
  页面会标注哪些分区仍被环境变量覆盖（如 `FLOW_JOURNAL_ADDR`）。桌面端隐藏独立
  RPC 监听地址类分区，桌面配置文件位于 flow 主目录 `~/.flow/flow.toml`（可用
  `FLOW_HOME` 覆盖）；`[[api_keys]]` 只能手工改文件，不在此页保存；
- **密钥**：工作流 x-secret 参数引用的密钥可在此增删（AES-GCM 加密落盘于数据
  目录 `secrets.json` + 主密钥 `secret.key`，值永不出服务端）。执行时优先用这里
  的密钥，其次回落 `FLOW_SECRET_*` 环境变量；来自环境变量的密钥只能显示、不能删。

## 节点面板与业务节点（drawio 式）

编辑器左侧是 drawio 式节点面板：**搜索框 + 可折叠分组**。节点类型按功能分组
（控制/计算/集成/人工/AI/通知…），组头点击折叠/展开（折叠态按组持久化）；搜索时
自动展开并隐藏空组，同时匹配节点类型与业务节点。

**业务节点**：预配置好的节点或子图（含参数与内部连线），保存后出现在面板最上的
「业务节点」区（按分类分组），可直接拖拽或点击插入任意流程：

- 选中一个节点（或若干节点/整个子图）→ 右键「存为业务节点」或面板「存为业务节点」按钮 →
  填名称与分类（分类可复用已有值）→ 保存；
- 顶部条「存为业务节点」把当前工作流打包成 `sub_workflow` 单节点业务节点（分类「子流程」）；
- 业务节点持久化在服务端模板存储（`TemplateChanged` / 当前实体中的 template 记录），跨流程、跨设备可用；面板项 hover 可重命名/删除
  （已插入的节点不受影响）。插入时 id 重生成、按 max_instances 检查、入 undo 栈；
- 需要 run 溯源的完整子流程仍建议用 `sub_workflow` 节点（可钻取）。

## 工程化

```bash
npm run build    # vue-tsc --noEmit && vite build
npm run lint     # ESLint 9 flat config（typescript-eslint + eslint-plugin-vue）
npm run format   # Prettier
npm test         # vitest（monitor 事件流、toast、RPC 客户端、undo/redo、预校验、复制粘贴、分页合并、仪表盘聚合）
cargo test --manifest-path src-tauri/Cargo.toml # 内嵌运行、订阅、持久化与会话清理
npm run test:e2e # Playwright e2e（首次需 npx playwright install chromium）
```

e2e 基础设施（`playwright.config.ts` + `e2e/`）：global setup 编译并拉起一个**隔离的
flow-journal-server**（临时 `FLOW_HOME` + 独立数据目录，`FLOW_JOURNAL_ADDR=127.0.0.1:19311` /
`FLOW_JOURNAL_HTTP_ADDR=127.0.0.1:19312`，不碰产品数据目录），vite 由 webServer 托管在 19313 并注入 `VITE_FLOW_RPC/VITE_FLOW_HTTP`；
teardown 杀进程删目录。种子数据直接走 JSON-RPC WebSocket（`e2e/helpers.ts`，Node 22
内置 WebSocket），用例间以随机名称隔离、串行执行（仪表盘断言全局 `run.stats`）。
覆盖：工作流列表新建、编辑器画布/保存、运行链路（含来源归因与详情时间线）、
触发器页（webhook 复制/POST 触发、非法 cron 报错）、仪表盘与 `run.stats` 对账、
编辑器右键交互（菜单增删/粘贴、按住右键拖拽连线与平移画布）、condition 多分支、
回归对比、Agent 节点页、设置页、自定义节点生命周期与常驻服务（含权限授予/审核与隔离 iframe）。

## 编辑器交互（P1）

- **Undo/Redo**：Cmd/Ctrl+Z 撤销、Cmd/Ctrl+Shift+Z 或 Ctrl+Y 重做；快照式历史栈（上限 100），
  覆盖增删节点/边、连线、参数编辑（按 node+field 合并连续输入）、节点拖拽（整段合并为一条）、
  粘贴、自动布局。关闭参数面板或发起保存后，再改同一字段可以单独撤销。撤销回到保存点时「未保存」标记自动消失。
- **多选与复制粘贴**：Shift+左键拖框选、Cmd/Ctrl+点击多选；Cmd/Ctrl+C 复制选中节点及其内部边，
  Cmd/Ctrl+V 粘贴（重新生成节点 id、位置逐次偏移 32px、内部边重连、外部边不复制、
  受 max_instances 限制）；Delete/Backspace 删除选中。快捷键在输入框聚焦时不劫持。
- **右键交互**：原地右键弹自定义菜单——节点上（编辑参数/复制/创建副本/存为业务节点/删除，
  sub_workflow 另有钻取）、边上（删除连线）、空白处（添加节点子菜单按类别分组、粘贴到落点、
  自动布局、适应视图）；按住右键拖动：起点在节点上进入连线模式（多出端口按鼠标就近选择，
  悬停的合法目标节点绿色高亮，非法落点静默取消），起点在空白处平移画布。位移小于 4px
  视为点击弹菜单，浏览器原生右键菜单全程抑制。
- **前端预校验**：画布实时校验，规则对齐服务端 Definition::validate
  （单 start/至少一个 end/DAG/可达性/condition 分支与端口/max_instances/required 参数）；
  出错节点在画布标红。点击「保存」旁的错误计数展开列表。点击连线错误可选中对应节点，参数和权限错误可直接打开对应面板。
  画布有修改时，保存、发布和试运行都会先做本地校验。服务端仍会校验提交的定义。
- **自动布局**：顶部条按钮，对全部节点做拓扑分层布局，可撤销。

## 版本管理（P2）

- **版本历史** `/workflows/:id/versions` 支持按版本号（如 `v2`）、状态（草稿、已发布、当前发布）和校验和搜索。
- **版本对比** 默认将最新草稿与当前正式版比较。没有正式版或最新版本已经发布时，默认比较最近两版。
  对比包含工作流设置、节点权限、参数和连线变化，忽略画布坐标。长字段可滚动查看全文，加载失败可在对比区重试。
- **发布与回滚** 点击「以此版本发布」会校验定义。与最新版本内容相同时复用该版本号，回滚到不同内容时生成新版本并发布。
  当前正式版所在行不提供重复发布操作。
- 「加载到编辑器」把该版本定义载入作为编辑基础，保存时正常生成新版本；
  顶部条显示「基于旧版本，最新 vN」提示，避免误以为在改最新版。
- 版本列表数据来自 RPC `workflow.versions`（倒序，只回元数据列，definition 按需走
  `workflow.get.view` 带 version 参数拉取）。

## 触发器与仪表盘（P3）

- **触发器页** `/workflows/:id/triggers`：
  - 定时调度：新建表单（cron 5 字段 + 可选 JSON input）+ 列表（cron 表达式、
    下次触发时间本地化显示、启停、删除）。`next_fire_at` 由服务端算好
    （`schedule.create`/`schedule.list` 返回），前端不解析 cron；非法 cron 由后端
    -32602 经 toast 展示；页面激活期间 10s 轮询；
  - 调度编辑：行内「编辑」改 cron + 触发 input（JSON 文本域），保存走
    `schedule.update`（`api.updateSchedule`），只提交改动项——input 保持原样 = 不改
    （`undefined`），清空 = 删除输入（`null`），改成新 JSON = 替换；非法 JSON 前端拦截，
    保存成功后 toast 并刷新列表；
  - Webhook：新建按钮 + 列表（完整 hook URL 一键复制、调用示例展开、启停、删除）。
    hook URL 基址 = `VITE_FLOW_HTTP`（默认 `http://127.0.0.1:9803`），因为
    flow-journal-server 的 HTTP 端口前端无法自知。POST body（JSON）即 run 的 input；
  - 调用合同（每张 webhook 卡片的折叠区）：
    - **版本固定**：下拉只列 `workflow.versions` 中 `status === "published"` 的版本，
      保存走 `webhook.change` patch（`api.updateWebhookInvoke`）固定 `invoke_version`；
    - **调用密钥**：「生成密钥」（32 字节 hex）或「粘贴已有密钥」（≥32 字节）两种入口；
      明文只显示一次（复制按钮 + 「服务端只存哈希，丢失需重设」警示），保存只提交
      `invoke_key_hash` = 明文的 SHA-256 hex；重设密钥覆盖旧键是不可逆操作，先确认弹窗；
    - **展示策略**：`webhook.list` 不回显 `invoke_version`/`invoke_key_hash`，未回显时
      显示「保存后立即生效，列表接口暂不回显」；服务端将来回显则直接显示
      「已固定 vN / 密钥已设置」+ 哈希前缀；
    - **调用示例**（主次按合同状态）：已配置调用合同时以 `POST /invoke/{token}`
      （Bearer 调用密钥 + 必填 `Idempotency-Key` + 可选 `X-Correlation-Id`，body=run 输入）
      为主示例 → 202 受理回执（`run_id`/`run_token`/`result_url`/`events_url`/`receipt`）。
      202 只表示受理≠业务完成；重试复用同一 `Idempotency-Key` 保证只触发一次；`run_token`
      只绑定该次 run，用于 `GET /invocations/{run_id}` 查结果（413 时返回 `output_ref`+
      `download_url`），不要外发管理令牌。`POST /hooks/{token}` 标注为运维/管理调用
      （管理 token），非业务主入口。
- **仪表盘** `/`：工作流总数、运行总数、成功率、进行中四张卡片 + 最近运行 +
  按工作流成功率。统计走 `run.stats`（服务端 GROUP BY 精确计数），派生值纯函数
  在 `src/state/dashboard.ts`（vitest 覆盖）；最近运行表只是展示窗口，走
  `run.list(limit 10)`。
- **运行归因**：运行记录带 `source`（手动 / 定时调度 / Webhook / 子流程）与
  `source_detail`（schedule id / webhook token）。运行记录页有「来源」列与
  来源筛选下拉；运行详情信息头显示来源，定时调度来源的 run 附「触发器」页链接。
- **运行版本** 全局和单工作流运行记录都显示实际执行的版本号。输入 `v2` 可查找已加载记录中运行过该版本的条目。

## 单节点调试与草稿验证

管理端调用 `node.debug` 时指定 `debug_id`、`workflow_id`、`node_id`、`draft_node`、`mode: "simulate"`。手工上下文为 `{"kind":"manual","input":{},"predecessors":{}}`，历史上下文为 `{"kind":"history","run_id":"…"}`。传入 `incoming` 可按当前入边重新判断历史前驱。手工输入不读取历史环境，重置按钮会更新固定时间和种子。可用 `node.debug_cancel` 携带同一 debug_id 取消。每工作区最多 2 个会话，每次进程请求和响应各限 8 MiB，35 秒后终止。执行器没有操作许可通道。调试不创建 Run，结果只存于当前界面。

外部节点可用顶层 `mock_output` 提供最终业务值。HTTP、邮件、LLM、命令和带冻结身份的动态插件可匹配历史请求指纹。Agent 和子流程不会递归启动。固定值由用户明确复制到手工输入，只用于单节点调试。

`run.regress_draft` 要求管理员、同工作流根基线、明确的保存版本及稳定的 request_id。独立服务可用 `flow-cli journal regress RUN_ID --draft --workflow-id WORKFLOW_ID --version 2`。回归依赖 semantics 2，带 runs_on 的 Agent 委派暂不支持。断线查询 command.status 的作用域为 `run.start:manual:regression:RUN_ID:draft`。回归写入 Journal，保留原有 run.compare 的 passed（严格一致）并增加 verification 与 issues。草稿 CLI 仅在 verification 为 passed 时成功，两个相同的失败也不会视作验证通过。

## 回归运行与结果对比（P1）

- 运行详情（终态）顶部「回归」：以当前 run 为基线，选择**同一工作流**的候选版本启动新 run
  （正式版本用 `run.regress`，草稿用 `run.regress_draft`）。候选复用基线记录的时钟/种子、人工输入与外部操作结果，不会重新发起
  HTTP/harness 副作用；请求摘要与基线不一致的节点会显式失败。候选版本默认取最新已发布版本。
- 回归候选的来源是 `manual` + `source_detail=regression:<baseline>`：详情头显示「回归自基线」，
  运行列表「来源」列带「回归」回链。
- 候选终结后详情头亮出「与基线比较」入口（`run.compare`，需手动点开）：展示运行状态、
  最终输出与逐节点结果的差异；
  `StoredValue` 大值引用以可行动占位展示，不泄漏内部指针。也可在运行详情手动「对比基线」
  输入任意基线 run id。
- Web 回归弹窗固定为基线所属工作流（外部操作 fixture 按节点身份匹配，换工作流基本必然 miss）；RPC/CLI 的 `run.regress` 仍可用 `workflow_id` 指定其他候选工作流。
- 基线 run 详情的「回归候选」折叠区按来源标记扫描本工作流最近 500 条运行，列出候选并可一键
  「与它对比」；对比覆盖递归子 run（`children.*`）、错误与请求指纹（`nodes.*.request`）差异，
  差异超过 64 条时提示截断。
- 回归弹窗「高级：覆盖外部操作结果」可显式替换录制 fixture（键是节点路径的紧凑 JSON 数组、
  fingerprint 是 64 位请求指纹、outcome 写业务值）；覆盖会落为事实，仅用于测试场景。

## 大值与列表降级（P1）

- 产品读面把 journal 值物化成业务值时有 8MB 预算：超预算时运行详情自动降级为原始信封渲染
  （时间线/日志不可用），输入/输出给「下载完整值」入口（桌面原生保存对话框 / 浏览器流式保存，
  不支持时整块下载）。
- 运行列表整页超预算时降级为原始快照扫描（手动刷新；单次最多扫描 8192 条，被截断会明示）。
- 运行列表的状态/来源筛选写入 URL：链接可分享、后退/刷新还原。

## 人工裁决 uncertain 操作（P1）

- 外部操作（http_call/harness/email/llm 与自定义节点）在崩溃/断链后进入「已授权但结果未知」的 uncertain 等待：
  系统绝不自动重发。运行面板显示「外部操作结果待确认」，必须人工核对后裁决：
  接受产出（可填人工认定的产出 JSON）、授权重发（明示可能重复副作用）、判定失败。
- 裁决理由必填（≤4096 字节），经 `run.adjudicate` 落为 journal 事实；它是重发的唯一授权凭据，
  自动重试只覆盖脚本/条件等可安全重算的场景。

## 使用

1. `/workflows` 点「新建」，画布自动放入 start → end 最小定义；
2. 从节点面板拖入节点，或画布空白处右键「添加节点」；手柄拖拽或按住右键从节点拖出连线
   （condition 的每条分支一个出口，外加「否则」兜底出口，分支显示名标在边上）；
   condition 的参数面板按分支逐条编辑（端口 id / 显示名 / 表达式），增删分支时出边跟着端口走；
3. 双击节点打开参数面板。表单由 `nodetypes.list` 返回的 JSON Schema
   （`params_schema`，含 x-widget: code/json/workflow-picker/condition-cases）递归渲染；
4. 点击「保存」或按 Ctrl/Cmd+S 保存草稿。最新版本没有修改时无需重复保存。有修改时，点击「试运行」会提示「保存并试运行」。草稿已保存时，按钮会显示试运行版本号。试运行会真实执行脚本、网络请求和文件写入。点击「发布」后可运行正式版。
5. 运行时画布按节点状态着色（运行中蓝 / 完成绿 / 失败红 / 重试中黄 / 跳过灰），
   运行中节点的下游边流动动画；右侧时间线实时更新，行 hover/click 与画布节点联动；
   human_task 等待时可交付信号，运行中可取消；uncertain 外部操作在运行面板人工裁决。
6. sub_workflow 子流程节点：参数面板用下拉选择目标工作流（未发布/不存在有警告），
   右键菜单「钻取子流程」进入目标工作流（画布上方面包屑可逐级返回）；运行时节点和时间线上的
   「子 run →」链接可切换监控；编辑器内钻取用「← 父 run」返回，
   运行详情页内则跳转 `/runs/:childRunId`。

### 可观察性（节点日志与输入面）

- 节点日志（script 的 console.*、http_call 请求/响应行、condition 求值、重试/接管/等待等
  引擎叙事）写入独立的 observation store：有损、可丢弃、**不是 journal 权威事实**，
  与状态事件不是同一条管道。前端经 `run.observations.page` 按 seq 增量拉取。
- 前端两处呈现：**日志页签**（整个 run 的时间轴，级别/节点/文本过滤、跟随模式，顶部明示
  丢弃计数/历史不完整）与**节点检查器**（点画布节点或日志行打开：输入面 = 模板展开后
  params（已脱敏）、输出、错误、按 attempt 分组的节点日志）。
- `run.timeline` 节点条目带 `input`（输入面快照）；固定敏感键
  （authorization/token/password/cookie…）在展示层脱敏，`run.get` 的数据面不变。

其他画布能力：右下 Minimap、吸附网格（16px）、旧定义缺 position 时按拓扑分层兜底布局。

## 工作流 JSON 的人工输入与导入

在 definition 的 `input_schema` 中声明运行输入，`required` 指定必填字段。
点击运行时，界面读取实际执行的已发布版本，缺少输入或输入不符合约束时弹出表单；
填写后才创建运行。字段支持 `title`、`description`、`default`、`enum` 和类型约束。
例如：

```json
{
  "input_schema": {
    "type": "object",
    "required": ["project", "count"],
    "properties": {
      "project": { "type": "string", "title": "项目名称", "minLength": 1 },
      "count": { "type": "integer", "title": "数量", "minimum": 1, "default": 5 }
    },
    "additionalProperties": false
  },
  "nodes": [
    { "id": "start", "type": "start" },
    { "id": "end", "type": "end" }
  ],
  "edges": [{ "from": "start", "to": "end" }]
}
```

执行中的 `input` 节点缺少人工输入时自动弹出字段表单；取消后可在运行面板点击「填写表单」继续。
导入先补齐缺少的节点必填参数，再由服务端校验；缺少密钥时弹出密码表单，保存到密钥管理后重新校验。
通过校验后，创建或更新版本及发布在同一事务中完成；取消、校验失败均不会留下空工作流。
删除工作流采用逻辑删除：列表隐藏、触发器移除、禁止新运行，已有定义版本和运行历史保留，重启后仍可查看。
