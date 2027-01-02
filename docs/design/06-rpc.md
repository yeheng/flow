# 06 · RPC 层（§11）

> 本文是 [DESIGN.md](../DESIGN.md) 的分篇。章节编号与全文一致；总索引与核心抉择见 [DESIGN.md](../DESIGN.md)。

## 11. RPC 层

### 11.1 方法面

`flow-rpc/src/journal_v2.rs` 注册 **85 个普通方法** + 2 组订阅（`run.subscribe`/`run.event`/`run.unsubscribe` 与 `services.subscribe`/`services.event`/`services.unsubscribe`）。
所有方法共用一个入口：`flow_rpc_contract::Method` 目录和 `admit_call` 准入门。

方法按访问性质分两张清单——`READ_METHODS` 39 项 / `WRITE_METHODS` 46 项。
**09 权限模型引入了分档**：`FLOW_JOURNAL_TOKEN` 恒为隐式 admin key；
`[[api_keys]]` 按 scope 裁决（读=read，写=write，`run.approve/deny`=approve，
`config.update` / `permissions.grant` / `custom_nodes.install` / `uninstall` /
`deployment` / `set_enabled` / `agents.*`=admin；`services.start/stop/call/events` 目前也要求 admin（`services.list` 按 read 准入但不向非管理员返回 `ui`）；审批 key 无法写 workflow，见 09 §9/§13.4）。
`agents.list` 和 `agents.operations` 在目录里是读方法，档位仍是 admin：它们是
Runner 管理面板的一部分。冻结恢复后，`agents.list` 返回 `restore_holds`。解冻后管理员可用 `agents.confirm_restore` 提交 `run_id` 和本次冻结的 `review_id` 逐条放行。
**权限块变更另需 admin**：非 admin 主体提交的 `workflow.update` / `workflow.import`
若改变权限摘要，一律 `-32020`（09 §9）。
key 管理 v1 = `flow.toml` 的 `[[api_keys]]`（改文件约 1 秒生效，不用重启，
无管理 RPC；09 §13.4）。
其余两张清单仍服务三件事：

1. **写命令必须带 `request_id`**（`is_write_method` → 空即 `-32602`）；
2. **写命令的返回要解包成 `CommandReceipt`**（读面直接返回值；例外：
   `config.update` / `secrets.set` / `secrets.delete` / `custom_nodes.install` /
   `custom_nodes.uninstall` 直接返回普通 JSON，不落 Command 回执；后两者的回执
   在节点包目录 `.ops`，见下）；
3. `command_scope()` 由调用方（CLI）用来推 scope，**服务端自己从不调用它**。

分类的实际效果是「写面有幂等键与提交游标，读面没有」——因为只有写面会改变权威
状态、才需要重放保护。

`custom_nodes.install` / `custom_nodes.uninstall` 返回普通 JSON，回执持久化在自定义节点包根的 `.ops`，不进入 journal Command，也不由 `command.status` 查询；`custom_nodes.set_enabled` 是写入 Journal 的普通写命令（幂等回执走 `Command` / `command.status`）：

| 方法 | 参数 | 权限 |
| --- | --- | --- |
| `custom_nodes.list` | 无，返回 `{plugins: [...]}` | read |
| `custom_nodes.recheck` | 无，返回 `{violations: [...]}` | read |
| `custom_nodes.install` | `request_id`, `source`, `replace?:false` | admin |
| `custom_nodes.uninstall` | `request_id`, `plugin_id`, `stop_first?:false` | admin |
| `custom_nodes.deployment` | `plugin_id` | admin |
| `custom_nodes.set_enabled` | `request_id`, `plugin_id`, `content_hash`, `enabled` | admin |

旧 `plugins.*` 方法名兼容相同参数与返回结构。`plugin_id` 表示自定义节点包 ID。

`run.list.view` 默认返回完整运行记录。列表可传布尔参数 `summary_only: true`，此时服务端跳过输入输出正文的物化，返回的 `input`、`output` 均为 `null`。筛选、排序和 `before_run_id` 游标与完整查询相同。需要正文时使用 `run.get.view`。

### 11.2 幂等：`request_id`

每个写方法接受调用方提供的 `request_id`（1..=128 字节）：

1. `fingerprint = sha256(请求体, 上限 9 MiB)`；
2. 查永久 command 回执：同一 `(scope, request_id)` 已有记录且 fingerprint **相同**
   → 直接返回上次结果，**不重复执行**；
3. fingerprint **不同** → `-32012 conflict`（`same request identity with
   different arguments`）；
4. 新请求 → 执行 + 落 `Command` 事件（含 `result`，受 `INLINE_BYTES` 限制）。

**缓存窗口**：内存最多保留 `COMMAND_WINDOW = 8192` 条，超窗淘汰旧缓存。
永久回执仍在 current_entities；命令先查缓存再查库，缓存逐出和重启不会放行旧身份。
本次不引入回执 TTL。

#### 本地 Run 命令

`run.cancel`、`run.signal` 和 `run.adjudicate` 共用所有权锁与路由入口。
已有回执的重试不重新执行节点。业务调用仍需通过信号来源与节点类型检查。
本地取消遇到已终结的 Run 时不再追加取消事实。

- 人工输入提前到达时，带请求 ID 的第一条信号占用该节点的收件箱。即使节点已经
  登记等待，在第一条信号被消费之前，使用其他请求 ID 发送的信号也会返回冲突。
  原请求按同一 ID 和参数重试仍返回原回执。
- 预检通过后，若节点在正文准备期间从未到达变成等待信号，提交时可直接唤醒。
  `SignalReceived` 和 `WaitResolved` 在同一事务内占用连续两个公开序号。
- 通过管理面信号裁决未决操作时，仅暂存 `payload.output`。提交时重新核对
  派发 ID 与操作 ID。目标变化会拒绝提交，暂存正文不会发布。业务信号不能裁决。

#### 委托命令

针对整次 Run 委托中已入队的 `run.cancel`、`run.signal` 和 `run.adjudicate`，
`command.status` 额外返回顶层 `delivery_state`。原始回执的 `result.status`
保持 `queued`。例如查询取消命令可以传入
`{"scope":"run.cancel:<run_id>","request_id":"cancel-test"}`。

| delivery_state | 含义 |
| --- | --- |
| unavailable | 调度库暂时不可读，业务回执仍有效 |
| pending_projection | 已持久接受，等待写入投递队列 |
| queued | 等待 Runner 确认，可能已发出 |
| acknowledged | 当前 Runner 已成功处理命令 |
| rejected | Runner 返回处理错误 |
| unconfirmed | Run 已结束，关闭分配时未收到确认，实际处理结果未知 |

撤销尚未获准执行的分配后，新所有者需要重新处理命令，此时投递状态可能回到
`queued`。确认命令只表示 Runner 处理了该请求，Run 终态请查 `run.get`。

### 11.3 订阅：`run.subscribe`

`run` 事件流订阅。`event_format` 必须恰好是 `"v2"`（否则 sink 被 `-32602` 拒绝），
`mode` 可选 `audit` 或 `control`（缺省 control），`from_seq` / `from_lsn` 是规范
十进制字符串、缺省 0。

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant S as SubscriptionTask
    participant T as TailReader(journal)
    participant P as SQLite 查询

    C->>S: run.subscribe{run_id, mode, from_seq, from_lsn}
    loop 有积压连续扫描批次；追平后固定 50ms 轮询（无补帧状态机）
        S->>P: store.get_summary("run", run_id)
        P-->>S: 无此行 → Ok(None) 结束（不发任何通知）
        S->>T: tail.next(upper) 扫描一批（约 ≤1 MiB）事实
        S->>S: control: run_seq > from_seq
        S->>S: audit: lsn > from_lsn 且 (audit_seq>0 或 LateAudit)
        S->>C: run.event ← PositionedEvent{lsn, event_index, event}
    end
    Note over S: run 终态 且 mode≠audit → 自然结束
    Note over S: mode=audit 永不自行结束（只等客户端断开或错误）
```

通知体是**原样的 `PositionedEvent`**（`{lsn, event_index, event}`），没有包装
信封、没有裁剪。`RunEventTail` 在单个扫描批内累积到约 `MAX_LINE_BYTES`（1 MiB）
后交给订阅循环逐条发送；单条编码超出 `MAX_LINE_BYTES - 1024` 时先发一帧
`{"type":"stream_error","code":"RESPONSE_TOO_LARGE"}` 再关闭。每次推送有 2 秒
发送超时；订阅期间凭据失效会先发 `code:"UNAUTHORIZED"` 再断流。

**刻意的简单**：有积压时连续读取扫描批，追平（`caught_up`）后固定 50ms 轮询；**没有** gap-filling 状态机，**没有**首帧快照（直接从 `from_seq`/`from_lsn` 起 tail）。（旧文档描述的
`run_tail` 相位机已随 v1 删除。）代价是轮询开销与「从 0 开始要重放全程」，
收益是订阅路径没有第二个状态机需要维护——而订阅状态机一旦出错，表现为
「前端事件丢一半」这类极难复现的问题。

**control 与 audit 是两种不同的流**：control 按 `run_seq` 推进（业务事件序），
audit 按 `lsn` + `audit_seq` 推进（含执行器审计事实与迟到的 `LateAudit`）。这也
是为什么 audit 订阅对终态 run 不自行结束——迟到的审计记录理论上永远可能出现。

### 11.4 错误码词汇（v2 单一来源）

| 码 | 名称 | 含义 |
| --- | --- | --- |
| `-32001` | unauthorized | token 缺失/不符（恒定时间比较，`admit_call` 对所有方法生效） |
| `-32011` | not found | `flow_journal::Error::NotFound` 按类型映射、消息原样透传（当前包括 `run`/`workflow`/`workflow version`/`schedule`/`webhook`/`template`/`node`/`run approval` 等；视图层的中文 not-found 消息同样落 -32011） |
| `-32012` | conflict | `flow_journal::Error::Conflict` / `ViewError::Conflict` / `Conflict("template name already taken")`（模板撞名）/ `request_id` 撞车 |
| `-32020` | permission denied | 权限策略拒绝、审批拒绝/过期、legacy 迁移门、自定义节点包未授予；playwright 等自定义节点的脚本失败/浏览器崩溃也走该码（超时走 -32023） |
| `-32021` | limit | `flow_journal::Error::Limit`、`RESPONSE_TOO_LARGE` |
| `-32022` / `-32023` / `-32024` | 自定义节点参数畸形 / 超时 / 环境缺失 | 相应自定义节点执行失败 |
| `-32602` | invalid params | `invalid()` 助手 + jsonrpsee 参数解析失败 |
| `-32603` | internal | catch-all：journal 不可用、投影不可用、密钥 IO 失败 |

`-32011` 的映射是**按类型**的：任何 `Error::NotFound` 都会被认成 not-found、
消息串原样透传，没有消息串白名单；上面列出的英文串只是当前会出现的集合。
新增一类「不存在」错误只要走 `Error::NotFound` 即可；串进 `Invalid` 的会被降级
为 `-32602`（如 `trigger not found` / `node not found`）。

**恰好一次对外部系统不成立**。`http_call` 在 `OperationPermit` 之后发生，此时
进程崩溃 → 恢复期只能判定「结果不明」→ 等人工裁决（C4）。**没有任何自动机制**
能把任意 HTTP 调用变成恰好一次；这是分布式系统的固有边界，不是实现缺陷。

### 11.5 触发器

**cron**（`journal_triggers::fire_due`）：默认 20s tick（`[server].journal_trigger_tick_secs`）；取
`previous_before(now + 1ns)`——向前挪 1 纳秒使恰好落在时隙边界的 now 本身被纳入
本次判定（不是时钟抖动容错）；去重键 = **该触发时隙**的 RFC3339 时刻字符串
（不是「下一次」触发时间——那只用于 schedule.list 的展示字段）。

启用定时任务前必须先发布工作流。`schedule.create` 和 `schedule.update` 的可选参数 `catch_up` 控制错过时隙的处理。缺省 `latest` 只补最近一次，`skip` 仅接受未满一分钟的时隙，`last3` 按时间从早到晚提交最近三个时隙中尚未触发的任务。提交顺序不保证完成顺序。修改表达式、调整策略或重新启用都会重置 `active_since`。每个时隙仍受持久化触发水位约束。`schedule.list` 返回上次成功提交的时隙 `last_fire_at` 和最近一次扫描的启动错误 `last_error`，运行完成情况请查看运行记录。

**手动试运行**　管理员调用 `run.start` 时可显式传 `preview: true` 和已保存的根工作流 `version`。子流程仍须发布。试运行具备真实副作用，沿用执行授权和输入校验。查询回执使用 `run.start:manual:preview` 和原始 `request_id`，普通手动运行仍使用 `run.start:manual:`。

**webhook**（`POST /hooks/{id}`）：Bearer 这个 webhook 自己的调用密钥（服务端只存
摘要）+ `Idempotency-Key`（≤128 字节）、body ≤ 8 MiB。管理令牌暂时还能用，每次记
一条警告，下个版本停用。

| 响应 | 含义 |
| --- | --- |
| `401` | Bearer 不符 |
| `400` | 载荷非法（含 Idempotency-Key 缺失/超长、hook 不存在） |
| `409` | `Idempotency-Key` 重复且载荷不同 |
| `429` | 触发限流（`Error::Limit`） |
| `200` | 旧 hook 已受理（run 已创建）；独立业务入口 `/invoke/{id}` 使用 202 |
| `503` | 存储或服务暂不可用 |

### 11.9 权限模型方法（09）

新增方法与错误码（`-32020` permission）：

| 方法 | 读/写 | 说明 |
| --- | --- | --- |
| `approvals.list` | 读 | 待审批收件箱（`run_id?`、`all?`），卡片字段逐字来自 master 持久请求 |
| `permissions.effective` | 读 | 有效权限投影（`workflow_id`+`version` 设计期 / `run_id` 运行期，不混用） |
| `permissions.audit.page` | 读 | 数据集级权限审计分页（`run_id?`、`decision?`、`cursor?`、`limit?`；CLI `journal permissions-audit` 出 JSONL） |
| `run.approve` | 写 | 裁决当前 pending 实例（`scope` once/run；幂等按 `request_hash`） |
| `run.deny` | 写 | 拒绝当前 pending 实例（reason 必填 ≤4096B） |
| `run.approvals.revoke` | 写 | 撤销一条 Run 精确授权 |
| `permissions.grant` | 写 | 自定义节点包能力授予（admin；只写 journal 不回写 custom-node.toml） |

`run.audit.page` 新增 `filter:"permission"` 模式（权限事件闭集分页）。

`permissions.audit.page` 按提交位置 `(lsn, event_index)` 读取已提交的权限事实。
省略 `run_id` 时会读取各 run 的历史及数据集级事实。响应的 `complete` 为
`false` 时，请原样传回 `next_cursor` 并沿用筛选参数。旧式数字 LSN 游标仍可读取。

`run.subscribe` 与事件分页共用读权限准入。成功写入的
`config.update` → `permissions.approval_ttl_ms` 立即用于新审批，清除该值时
恢复 24 小时默认值。已登记审批的截止时间以持久化记录为准。
