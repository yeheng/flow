# 可观察性设计：独立观测日志与前端展示

> 状态：**当前代码实际语义**（2026-12-28）。本文描述的节点日志不再写入权威
> journal 事件流，也不存在 Postgres 后端、`event.jsonl` 日志或 `run_tail`
> 相位机。恢复与审计只读 [flow.sqlite](adr/0002-sqlite-persistence.md) 中的事实；
> 观测日志是独立的、有损的辅助数据。OpenTelemetry 投影见
> [opentelemetry-design.md](opentelemetry-design.md)。

## 1. 目标与边界

用户在运行详情页和编辑器运行面板看到节点日志、节点输入面与活动叙事。它们用于
排障和解释执行过程，但**不是恢复依据、不是审计证据、也不保证不丢失**：

- 观测与权威状态分属两条管道：观测队列满、磁盘预算耗尽或进程退出时丢弃并计数，
  永不阻塞节点执行，也不影响 run 状态机；
- 权威事实仍只包括 Journal 的 `events` / 当前实体与回执；删除 `observations/`
  会丢失日志，但不会改变业务状态；
- 观测日志按 `(run_id, dispatch_id)` 归属，`node_id` 和 `attempt` 由后端按派发
  身份解析后随记录保存，防止中继/迟到批被错记到其他节点。

## 2. 数据模型与存储

记录形状定义在 `crates/workflow/flow-backend/src/observation.rs`：

```text
Observation {
  seq: u64,              // 存储侧全局单调递增，线上以十进制字符串传输
  run_id: String,
  dispatch_id: String,
  ts: DateTime<Utc>,     // 写入观测存储的时刻，不是节点逐事件起止时间
  line: LogLine {
    node_id, attempt,
    level: debug | info | warn | error,
    stream: engine | stdout | stderr,
    message,             // 发射前已脱敏并截断（≤ 8 KiB）
  }
}
```

磁盘布局位于 journal 数据目录下的 `observations/`（目录 0700、分段文件 0600）：

```text
observations/
  manifest.json          # 分段清单、last_seq、按作用域的丢失计数与 history_incomplete
  00000001.jsonl         # 逐行序列化的 Observation；分段号单调递增
  00000002.jsonl
```

- 执行器侧 `NodeLogger::bounded` 为每个派发（attempt）配置默认条数预算：debug/info 合计 10000 条，所有级别合计硬顶 100000 条；超预算在发射侧丢弃并计入 `ObservationLoss` 的队列/字节丢弃计数；
- 单条记录编码上限 16 KiB；超限行在解析侧视为不完整历史，不会用无界缓冲读取；
- 默认单段 16 MiB、总留存 64 MiB（`ObservationOptions`）；超预算从最老分段淘汰，
  记录 `retention_dropped`；淘汰删除失败时停止继续写入并标记 `history_incomplete`；
- 启动时扫描分段文件重建清单与 `last_seq`，不信任可能滞后的 manifest；缺 manifest、
  残行、损坏行都标记 `history_incomplete`；
- 丢失分三类计数：`queue_dropped`（发射队列满或单条超限）、`retention_dropped`
  （超出留存预算被删）、`storage_dropped`（序列化/写盘失败）；
- 按 `(run, dispatch)` 的作用域计数器最多登记 4096 个作用域；作用域缺失或表已满时
  查询结果标记 `history_incomplete`，不把「无法归因」报成零丢失。

`ObservationStore` 只有一个后台写入线程：队列为有界 `sync_channel(64)`，存储线程
负责分配序号、滚动分段、淘汰和写 manifest。发射侧通过 `ObservationLogger.emit`
fire-and-forget 投递，永不阻塞节点执行。

## 3. 发射与传输链路

```text
flow-executor 内节点/引擎/console
  → NodeLogger（脱敏、截断 8 KiB、预算/有界队列）
  → ObservationBridge（队列 256 行；每批最多 64 行或约 512 KiB 转义估计；
     每 100 ms 周期 flush，关闭时尾批 flush）
  → Message::ObservabilityBatch（同一单流协议，data 语义帧预算 ≤ 1 MiB）
  → flow-backend DispatchRunner 接收
  → ObservationStore（有界队列 sync_channel(64)）→ 后台线程写 JSONL + manifest
```

约定：

- 只有主进程配置了观测存储时，派发才在 `ExecuteTask.observability=true` 打开
  执行器侧采集；否则执行器使用 `disabled_logger`，不产生观测流量；
- 观测没有 ACK、不占 `audit_seq`、不占持久审计窗口；队列满/通道关闭丢整批并计入
  执行器侧的 `ObservationLoss`（诊断计数），绝不影响审计与结果提交；
- 尾批顺序是契约：派发结束前必须先关闭 logger/调用 `ObservationClose.close()`，
  让 `ObservabilityBatch` 在 `Result` 控制帧之前入队；否则迟到的日志可能被下一
  租约错认领到另一个节点头上；
- 接收批的 `dispatch_id` 若不是当前派发，会尝试按已提交派发归属解析；解析不到的
  批丢弃并记 warn，不写入错误节点；
- 日志写入先经过脱敏：`LogLine::new` 对正文做 `redact_text`（JSON 键脱敏 + URL
  query/fragment 脱敏 + 固定敏感键子串匹配）再在 UTF-8 字符边界截断到 8 KiB。
  脱敏作用于展示/观测出口，执行使用的原始值不受影响。

### 3.1 发射内容

- `script`：`console.log/info/debug` → stdout，`warn/error` → stderr；脚本异常带
  错误摘要；沙箱与模板展开边界见 [05 定义与语义](design/05-definitions-and-semantics.md)。
- `http_call` / `email` / `llm`：请求方法与脱敏后的 URL、响应状态、耗时、body
  大小等叙事；响应体正文只进入节点结果值，不复制进日志行。
- `condition` / `script` 重试等引擎叙事：失败与自动重试提示。
- `harness` agent：自定义节点包侧投影的元信息进度（轮次、模型请求次数、停止
  原因、token 用量、工具名/调用 ID、耗时与成败）。prompt、模型正文/thinking、
  工具参数与结果正文**不进入 wire，也不进入观测日志**。详见
  [EXECUTION.md](EXECUTION.md) 与 `crates/execution/flow-node-runtime/src/agent_progress.rs`。

## 4. RPC 与前端

### 4.1 `run.observations.page`

读接口（`READ_METHODS`），与其它读方法一样需要令牌和读权限：

```json
{
  "run_id": "…",
  "from_seq": "0",          // 可省略，缺省 0；闭区间（seq >= from_seq）
  "dispatch_id": "…",       // 可选，按派发过滤
  "limit": 100              // 可省略；服务端夹到 ≤256，另有 1 MiB 页字节上限
}
```

返回 `{records, loss, loss_scope, store_loss}`：

- `records` 是按 seq 递增的 `Observation`；当前实现每次扫描分段文件按 run 过滤，
  不是持久索引；
- `loss` 是该 run（或指定 dispatch）的作用域丢失统计，`loss_scope` 为
  `run`/`dispatch`；`store_loss` 是存储全局统计；
- run 不存在返回 `-32011`；观测存储未启用时返回空 records 与
  `loss.history_incomplete=true`，此时 `loss_scope` 为 `store` 且不返回 `store_loss`。
- `from_seq` 是包含式游标，客户端必须跳过已见的最大 seq（或从 `last_seq + 1` 继续）；
  单页达到服务端字节上限可能提前结束，客户端按返回的最后 seq 继续分页。

### 4.2 前端展示

`web/src/state/monitor.ts` 维护：

- `logs` 与按 `node_id` 索引的 `logsByNode`；环形上限 `MAX_LOG_LINES = 10000`，裁剪后
  保留最近 8000 条并同步裁剪各节点桶；
- `lastLogSeq` 独立于控制事件的 `lastSeq`；只由观测记录推进；
- 运行监控以 250ms 间隔轮询：首 tick、收到控制事件 `dirty` 或每 4 tick 时拉取观测，
  每次最多连续翻 4 页；run 终态后停止轮询，并在 800ms 后补拉一次观测收敛存储侧尾批；
- 观测丢失统计合并时对计数取最大值、`history_incomplete` 取逻辑或，一旦不完整
  保持显示。

页面呈现：

- 运行控制台「活动」卡片（`ActivityFeed`）按节点聚合日志并提示丢失/历史不完整；
- 「日志」页签（`LogConsole`）显示整个 run 的节点日志，支持级别/节点/文本过滤、
  跟随模式和 rAF 帧合并节流；
- 节点检查器（`NodeInspector`）按 attempt 分组显示该节点日志，并展示时间线中的
  节点输入面/输出/错误；
- 事件审计页 `/journal`（桌面直接读本地服务）提供观测原始记录检查台。

`run.timeline` 是独立的只读产品视图：节点 `input` 来自已提交的展开后 params，
`output`/`error` 和输入面在展示投影中统一脱敏（`redact_snapshot` / `redact_text`），
`run.get` 返回的数据面保持原始值；`run.timeline` 不包含观测日志。

## 5. 与 OpenTelemetry 的关系

- `flow-cli run otel-logs <run_id>` 只调用 `run.observations.page`，把一页观测投影为
  OTLP JSON `ExportLogsServiceRequest`（`traceId` 由 run id 派生，`spanId` 由
  trace + node_id + attempt 派生）；默认只输出节点、attempt、stream、seq 等元信息
  属性，`--include-body` 才附带观测原文，不接 Collector、不发网络请求；
- `FLOW_OTEL_STDERR=1` 的本机 Span 采集在 `flow-telemetry` 中独立实现，不依赖观测
  存储，也不是观测日志的替代品。详见 [opentelemetry-design.md](opentelemetry-design.md)。

## 6. 预算与已知限制

- 观测日志有损：队列丢弃、留存淘汰、写盘失败和进程退出都可能丢日志；丢失计数
  可能因进程崩溃而低估已经丢弃的尾部。恢复与业务判定永远不得以观测日志为准；
- 每条记录写入时戳是存储接收时刻，不是节点事件时间；不能据此计算精确节点耗时；
- 当前没有观测日志的持久索引，`run.observations.page` 每次扫描分段；留存预算
  限制磁盘占用，但不保证任意历史 run 的日志都还在；
- 日志正文截断上限 8 KiB、单条编码上限 16 KiB；大批量部署仍应把 `observations/`
  视为可清理的辅助数据；
- 历史高并发压测的队列丢弃数据见 [opentelemetry-design.md](opentelemetry-design.md)
  的已知问题记录。
