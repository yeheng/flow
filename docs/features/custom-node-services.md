# 自定义节点的开发、安装与管理

## 先跑一个节点

已有节点包时，直接打开 **设置 → 自定义节点与服务 → 安装节点包**。桌面版选择解压后的目录，Web 版填写服务器可读取的目录。核对来源与权限后点击「确认授权」。节点名称会出现在「已启用节点」中，画布同步更新。

安装 [Playwright 浏览器节点](../../custom-nodes/playwright/README.md)时，先运行包内的 `node setup.cjs`，再选择它输出的 `playwright` 子目录。

从零开发时，在 Flow 源码仓库根目录使用 Rust 工具链执行以下命令。

```sh
cargo flow-node new hello-flow
PACKAGE="$(cargo flow-node build hello-flow)"
cargo flow-node check "$PACKAGE"
echo "$PACKAGE"
```

安装最后一行打印的目录。在「工作流」导入 `hello-flow/example.workflow.json` 并运行，节点 `n` 的输出应为 `{"message":"HELLO FLOW"}`。

- **开发**　修改 `hello-flow/src/main.rs` 中的回调即可处理 JSON 参数。SDK 的 `serve_node` 处理握手和一次 `node/invoke` 调用。清单中的 `name` 用作单节点的显示名称，`node_types` 是工作流保存的类型标识。多节点包按类型名区分。可用 `[[ui.params]]` 配置参数表单。
- **构建**　示例工程依赖本机仓库里的 SDK，迁移源码时需更新 Cargo.toml 中的路径。仅构建可信源码。`build` 编译当前平台的 Rust 模板，把清单和可执行文件放在 `target/<包 ID>-<摘要前缀>/`。将整个输出目录交给用户，保留执行权限。用户无需安装 Rust。
- **校验**　`check` 复用受管安装的文件、清单及大小校验，并检查入口执行权限。其他语言、额外资源和常驻服务可用自己的构建工具准备目录，直接交给 `check`。校验不会执行节点，实际握手和依赖仍需通过试运行验证。
- **更新与回退**　重新构建后，选择新目录并勾选「替换已有节点包」。按提示停止常驻服务、等待依赖旧版本的运行结束，重新审核变化的内容，再点「检查已发布工作流」。回退时选择保留的旧构建目录，再次替换。同内容的授权和暂停状态都会恢复。

## 启用与暂停

「已启用节点」列出已加载、当前内容已授权、入口有执行权限且未暂停或排空的节点。数量按节点类型计算，仅提供服务的包不计入。随应用安装的节点和环境变量指定的入口也会标明来源，卸载按钮只用于目录安装的包。远程执行时用「检查调度」另行确认 Agent 就绪情况。

暂停会阻止依赖该内容版本的新运行，包括子工作流依赖。已经开始的运行、只读回归和独立的常驻服务不受影响。恢复沿用已审核的权限。修改权限不会解除暂停。暂停记录随授权存储，旧记录默认为未暂停。降级到不识别此字段的主控时，暂停限制将失效。

管理员可在 `flow-cli journal custom-nodes list` 里核实来源和 `content_hash`，用该值替换下面的 `HASH`。示例节点没有额外能力。其他包可重复传入 `--capability ID`，必须包含所有必需能力。旧包仍需在管理页面明确确认风险。

```sh
flow-cli journal custom-nodes install --source "$PACKAGE"
flow-cli journal custom-nodes list
flow-cli journal custom-nodes grant hello-flow --hash HASH
flow-cli journal custom-nodes pause hello-flow --hash HASH
flow-cli journal custom-nodes resume hello-flow --hash HASH
```

对应写入方法为 `permissions.grant` 和 `custom_nodes.set_enabled {request_id, plugin_id, content_hash, enabled}`。启停只适用于已授权的节点包。内容哈希过期时刷新列表重新核对。

## 常驻服务与 Web UI

在「设置 → 自定义节点与服务 → 常驻服务」按名称选择服务包，点击「启动服务」。如需绑定，先展开「绑定工作流运行」，同时填写运行 ID 和节点 ID。服务绑定运行后，
运行详情页显示服务页签。切回运行视图或切换运行时销毁页面桥。关闭页面后，服务仍可
接收调用。停止服务或关闭后端会回收进程树并撤销页面地址。再次启动生成新的实例 ID，
旧实例的调用被拒绝，退出前未确认的请求不会隐式重放。

## 自定义节点包声明

```toml
[custom_node]
id = "resident-echo"
version = "0.1.0"
entry = "bin/resident_echo"
protocol = 2
node_types = []

[service]
methods = ["echo"]
peers = ["other-service"]
web_ui = "web-ui/index.html"
```

仅提供常驻服务的包可不声明节点类型和 methods.invoke；同时提供节点能力时，按常规声明节点类型和调用方法。服务是单独进程角色，不占节点执行槽。`methods` 为对外调用白名单，`peers` 为可访问其他服务的包 ID 白名单。启动服务当前要求管理员身份，未开放普通用户的细粒度服务授予。

默认安装目录为 `<FLOW_HOME>/custom-nodes/<包 ID>/`。SDK 的 `resident_echo` 示例执行文件由以下命令生成：

```sh
cargo build --offline -p flow-custom-node-sdk --example resident_echo
```

按上面的清单格式创建 custom-node.toml，将构建产物放到节点包的 bin/resident_echo，并将 entry 指向该文件。若声明 web_ui，再提供对应页面。示例通过真实 IPC 处理多个请求并产生 echo.received 事件。

## 安装、加载与卸载

设置页的「自定义节点」区域接受**宿主本机目录路径**；浏览器不会上传目录。目录包含 `custom-node.toml`、相对入口和可选 Web UI。安装与卸载需要管理员，安装本身不会运行自定义节点包或新增授予。手工拷贝仍然合法；RPC 提供有校验、跨进程发布锁和可恢复回执的受管理路径。

```sh
flow-cli journal custom-nodes list
flow-cli journal custom-nodes recheck
flow-cli journal custom-nodes install --source /absolute/path/to/custom-node
flow-cli journal custom-nodes install --source /absolute/path/to/custom-node --replace
flow-cli journal custom-nodes uninstall resident-echo --stop-first
```

对应 RPC：

- `custom_nodes.install {request_id, source, replace?:false}`：从目录封存副本再发布，目标为安装根目录下以 `[custom_node].id` 命名的子目录。相同整包的新请求可返回不变成功；只改 Web UI 也属于包变化，需要 `replace:true`。
- `custom_nodes.uninstall {request_id, plugin_id, stop_first?:false}`：只卸载根下同名直接子目录；缺失是成功。服务存活时默认拒绝；`stop_first:true` 先撤销页面句柄并等待进程回收，再移走目录。目录名与清单 ID 不同的旧目录需要手工处理。

`custom_nodes.list` 会保留 `broken` / `conflict` 行并展示原因；重复 ID 的全部副本都不能路由或 start。列表同时展示运行状态及旧树入口的目录外路径、符号链接、超大文件注解。这些旧树注解不会单独禁止加载。新安装拒绝符号链接和特殊文件，限制清单与 Web UI 各 256 KiB、单文件 256 MiB、包总大小 512 MiB、文件数 4096，已发现包目录条目最多 64 个。

加载表示清单可路由。`recheck` 检查现有定义与当前动态类型和表单是否一致。`services.start` 启动常驻进程。节点执行器在启动时读取注册表。主控发布后，本地执行器池在下次派发时换代，已在执行的租约完成后回收。安装和卸载响应继续提供 `executor_reload_required` 字段，供旧客户端识别节点执行器的换代。

替换或卸载提供节点类型的包时，如果活动 Run 的冻结依赖包含该自定义节点包，管理操作会返回阻塞的 Run ID，并把当前自定义节点包代际标为排空中。`custom_nodes.list` 返回 `draining`。等待这些 Run 结束或通过已有 Run 取消入口终止后，使用新请求 ID 重试变更。排空状态跨主控重启保留。重新提交同一份已安装包可取消排空。新 Run 的接纳检查覆盖尚未创建的子流程。

### 审核工作流节点

管理员在设置页打开节点包的「审核权限」，核对来源、版本、内容哈希和能力范围。必需项不可取消，可选项可以全部关闭。没有必需项时，提交空列表表示允许调用且不授予额外能力。未声明权限的旧包需单独确认。审核期间包内容发生变化时，刷新清单并重新审核。保存后可用「检查调度」核对本地加载或远程 Agent 就绪情况。仅提供常驻服务的包由管理员启动。

本地模式下，清单、授权和运行以实际执行器旁的节点程序为准。若主控和执行器分开部署且两侧程序内容不同，需审核执行器一侧的版本。启动自动授权仅认发行目录内置入口与嵌入清单的组合。请限制发行目录的写权限。目录安装或环境变量指定的替代版本不会因同名获得授权。节点进程仍受宿主账号和系统策略约束。

### 通用 invoke 与回归

通用节点的 `params.timeout_ms` 同时是宿主调用超时，默认 60 秒，整数毫秒限制在 1 至 600000。审批和握手另计，握手响应最多等待 20 秒。请求发出后超时或取消，若副作用无法确认，需人工裁决，系统不会自动重试。响应必须包含 `output`，显式 `null` 有效。

回归按节点类型、包 ID、内容哈希和展开后的参数匹配已持久化的操作结果。缺记录或指纹不匹配时回归失败，不会调用外部节点。旧基线缺少操作结果时，确认业务允许再次执行后再创建新基线。

### 发布到远程 Agent

把主控和目标 Agent 的 `FLOW_CUSTOM_NODES_DIR` 指向同一个共享目录。主控写入，Agent 可只读挂载。共享文件系统需要支持原子重命名和跨主机文件锁。主控首次发布会建立目录和锁文件。包的源目录位于主控可读的路径，且与安装目录分开。

```sh
flow-cli journal custom-nodes deploy --source /srv/staging/ocr-node \
  --replace --agent worker-a --agent worker-b --timeout 60
```

主控沿用现有安装校验、授权和排空规则。发布成功后，Agent 探测新包并通过现有连接更新清单。命令等指定 Agent 都报告当前发布代际及匹配的节点类型、包 ID 和内容哈希后返回 `activation=ready`，启动依赖工作流前还需确认当前内容已授权、未暂停。没有指定 Agent 时，命令返回 `activation=published`。安装权限和执行授予沿用现有入口。

超时会列出尚未就绪的 Agent，已完成的发布会保留。网络错误可用同一 `--request-id` 和参数继续确认。排空冲突需要等阻塞 Run 收尾后用新请求 ID 重试。管理员也可通过 `custom_nodes.deployment` 查询当前包和 Agent 状态。每台机器拥有独立节点包目录的部署可继续由运维分别发布包。

卸载不撤销 journal 授予，同内容重装可继续匹配旧授予。普通包的 I35 身份仍是 `sha256(manifest || entry)`（桌面内置 Playwright 还把锁定的 Node 可执行文件与 `playwright/runtime` 树纳入内容身份）；整包 `bundle_digest` 额外包含 UI、路径和执行权限，用于发布及恢复，不参与授予。

请求失败或响应丢失时保留原 `request_id` 和参数重试。`.ops` 中的永久回执不由 `command.status` 查询，也不自动修剪；封存后恢复不再读取源目录。发布前的明确拒绝会保存失败回执，释放该 ID 供新请求操作；已进入变更意图但证据不足的操作会阻止后续发布，避免其他 ID 抢占它尚未完成的节点类型或容量，避免覆盖后来一代目录。不要删除 `.ops`、`.publish.lock`、`.ops.lock` 或目录的 `.flow-install.json` 来强行重试。手工原位修改不具备受管理发布的租约保证。

## 从旧部署继续运行

- 升级前核对已安装包和授权。旧授权事件没有可靠的来源标记，仅保留为历史记录。升级后请管理员在启动依赖工作流前重新审核第三方包，直接调用 RPC 时使用新请求 ID。新授权可在重启后恢复。
- 主控、执行器及内置节点请配套升级。清单声明 `master-permit-v1` 的节点必须在握手中返回 `master_permit_v1`，详见[握手能力](../protocol/wire.md#33-能力目录闭集)。
- 清单首选 `custom-node.toml` 中的 `[custom_node]`，旧的 `plugin.toml` 和
  `[plugin]` 仍可读取。已安装的包可原地使用。授权哈希为
  `SHA-256(清单原始字节 || 入口文件原始字节)`，改写段名或内容后需按新哈希授予。
- 优先使用 `FLOW_CUSTOM_NODES_DIR`、`FLOW_HARNESS_NODE_BIN` 和 `FLOW_LLM_NODE_BIN`。
  旧变量 `FLOW_PLUGINS_DIR`、`FLOW_AGENT_PLUGIN_BIN` 和 `FLOW_LLM_PLUGIN_BIN`
  仍可回退，旧的同目录二进制名仍可定位。主控和 Worker 必须看到匹配的包身份。
- CLI 的 `journal plugins` 和 RPC 的 `plugins.*` 指向同一套目录操作。
  RPC 的 `plugin_id`、`{plugins: [...]}`、Journal 事件与快照字段以及 Worker v8
  能力标记继续使用既有字面值。发布锁和 `.ops` 回执沿用，重试使用同一个请求 ID。
  执行器的旧 Cargo feature `plugins` 对应 `custom-nodes`。

## 会话与消息

复用 SDK JSON-RPC 信封及帧协议，握手显式协商 `interaction_events_v1` 能力。宿主先发 initialize，自定义节点包响应。SDK 的 `duplex::pump` 提供一个读取者和一个写入者；请求、响应、通知可并发流动，不会因发送消息丢弃读取到一半的帧。常驻服务不替换现有单次节点 invoke。

宿主为自定义节点包/UI绑定身份，不接受页面伪造目标实例；消息 DTO 提供 Endpoint、Command/Event/Query/Response。临时服务通知带源端点、序号及事件 envelope。历史节点事件继续使用 Journal 的事实格式，由受限宿主适配器读取。

每服务最多 64 个在途请求、64 条发送队列、16 个并行反向宿主请求。第 17 个反向请求返回错误，不拆掉会话。发送队列满时只结束那条订阅。方法和消息身份最长 128 字节，调用 payload 最大 64 KiB，单次调用超时 30 秒。超时或断线报告结果可能未知，不自动重试有副作用的动作。

### 宿主管理 RPC

- `services.list` → `{services:[{plugin_id,instance,alive,binding,ui}]}`。`ui` 只发给管理员。
- `services.start {plugin_id,binding?:{run_id,node_id}}` → `{instance}`。绑定必须指向当前已有的活动节点；服务运行中不能重新绑定，应先停止。
- `services.stop {plugin_id,instance}` → 停止并等待进程回收，撤销 UI 资源地址。
- `services.call {plugin_id,instance,method,params}` → `{value: 方法结果}`，避免自定义节点包数据被误认成宿主命令回执；不隐式重试。
- `services.subscribe {plugin_id,instance,after:"0"}`：Flow 原生订阅，推送 services.event；取消使用 services.unsubscribe。先捕获实时订阅再补读历史，去重后交付。
- `services.events {plugin_id,instance,after:"0"}` → `{cursor,events,alive,gap}`，序号使用无损十进制字符串。

start/stop/call/events 当前都要求管理员。list 对非管理员不返回 `ui`。服务通知为临时有界流，保留最近 128 条。`after` 为 `"0"` 时返回窗口里还在的事件；有更早的事件被丢掉时 `gap` 为 true。非零游标掉出窗口才报 resync_required，不把缺口伪装成完整历史。不能依赖这些通知恢复业务。

### 常驻服务 → 宿主或其他服务

自定义节点包应在收到宿主 `flow/ready` 后建立订阅，并在主处理期间持续读取反向 JSON-RPC 请求与通知：

- `flow/subscribe {subscription,stream:"peer"|"node",params:{...}}`：订阅 peer 的临时事件或绑定节点的持久事件；params 使用下述 events 查询参数。subscription 为自定义节点包选定的非空 ID（最长128），因此可以在请求回执到达前关联事件。宿主通过 flow/event 通知推送，结束或失败时发送 flow/stream_closed。最多16个并行订阅。
- `flow/unsubscribe {subscription}`：取消自身订阅并释放任务。
- `flow/services {}`：只列出 peers 中已启动的服务及当前 instance。
- `flow/call {plugin_id,instance,method,params}`：调用声明的 peer；目标自己的 methods 白名单仍生效。
- `flow/events {plugin_id,instance,after:"0"}`：补读声明 peer 的临时事件，调用方可轮询并推进游标。
- `flow/node.get {}`：查询启动时绑定的节点状态及运行序号。
- `flow/node.events {cursor?,since_lsn?:"0"}`：分页读取绑定节点的持久 Journal 事件。翻页沿用 next_cursor；快照完成后使用 snapshot_cursor.lsn 作为下次 since_lsn。空页也须推进游标。
- `flow/node.signal {request_id,payload}`：向绑定的 input/human_task 节点投递持久信号。request_id 稳定重试，宿主按来源自定义节点包和绑定范围生成回执身份。执行尝试身份在预检及最终提交时校验，旧绑定不能回答新尝试。

未绑定节点时禁止访问节点方法；消息中的 run_id/node_id 不能覆盖绑定。未声明 peer、未知宿主方法、陈旧实例均拒绝。节点信号复用既有 Journal 事务和幂等回执，没有增加第二套权威状态或外部消息队列。

## web-ui 数据桥

当前支持单个自包含 HTML，最大 256 KiB。路径必须在节点包目录内，禁止绝对路径和目录越界。启动时读取并固定该实例的内容；不是可任意读取节点包目录的静态文件服务器。外置 JS/CSS/字体资产和历史 UI bundle 管理尚未加入。

宿主通过临时只读资源句柄提供页面；句柄不具备 RPC 权限。页面在 `sandbox="allow-scripts"` iframe 中运行，资源响应附加 CSP（禁用连接、表单和默认资源）、no-store、no-referrer、nosniff。数据桥不传递宿主 token、Tauri 权限或全局状态。浏览器隔离不代表自定义节点包可执行文件受到 OS 沙箱保护，服务仍在宿主账号下运行。

HTML 在加载时监听宿主连接，接收专属 MessagePort：

```js
window.addEventListener("message", event => {
  if (event.source !== parent || event.data?.type !== "flow-ui-connect"
      || event.data.version !== 1 || event.ports.length !== 1) return;
  const port = event.ports[0];
  port.onmessage = event => console.log(event.data);
  port.postMessage({id:"request-1",method:"echo",params:{text:"hello"}});
});
```

宿主使用 Flow 原生订阅向页面推送，不通过页面定时请求模拟。返回 `{id,result}` 或 `{id,error}`；事件消息为 `{type:"event",sequence,source,event}`。服务停止/事件流断开会通知 disconnected。桥只调用选中服务的当前 instance，页面不能选择其他目标。页面销毁或重载时关闭旧 port，迟到结果不投递给新页面。

桥限制每页每秒 32 个请求、最多 8 个在途请求及消息大小。沙箱不开放原生表单提交，交互按钮应使用 type=button 和脚本消息。不要把宿主密钥放进 HTML 或通知 payload。

## 验证

```sh
cargo test --offline -p flow-backend -p flow-config -p flow-custom-node-sdk -p flow-rpc --lib
cargo build --offline -p flow-custom-node-sdk --example resident_echo
cargo run --offline -p flow-backend --example resident_smoke -- target/debug/examples/resident_echo
npm --prefix web run test
npm --prefix web run typecheck
npm --prefix web run lint
npm --prefix web run build
npm --prefix web run test:e2e -- custom-node-lifecycle.spec.ts resident-services.spec.ts
```

浏览器用独立 `FLOW_HOME` 和临时节点包目录，覆盖真实子进程双向通信、跨服务转发、越权与陈旧身份、iframe 父页面隔离、页面关闭后服务存活、资源撤销、绑定节点事件读取及幂等回答。

当前边界：手动监管和重启；临时服务通知不持久化；持久业务交互通过既有节点信号实现；不支持进程内存透明恢复、历史自定义 UI 包留存。桌面 CSP 已接线，但原生 Tauri 窗口尚未做本次端到端验证。


桌面验证前置：测试二进制不位于主工作区执行器旁，应设置 `FLOW_EXECUTOR_BIN` 为已经构建的 flow-executor 绝对路径再运行 `cargo test --offline --manifest-path web/src-tauri/Cargo.toml`。本次已验证桌面编译与三项原生服务集成测试，原生窗口的视觉/交互仍未单独验收。
