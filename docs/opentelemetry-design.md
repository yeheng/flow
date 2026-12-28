# OpenTelemetry 接入设计：日志投影与本机 Span 采集

> 状态：**当前实现语义**（2026-12-28）。已实现 `flow-cli run otel-logs` 的只读
> 日志投影，以及 `FLOW_OTEL_STDERR=1` 的本机 OTLP JSON Span 采集。Collector、
> 外部上下文传播和指标（metrics）仍在设计中。实现参考
> [`flow-cli/src/otel.rs`](../crates/product/flow-cli/src/otel.rs) 与
> [`flow-telemetry/src/lib.rs`](../crates/observability/flow-telemetry/src/lib.rs)。

## 1. 日志投影：`flow-cli run otel-logs`

`flow-cli run otel-logs <run_id>` 通过现有 RPC
`run.observations.page` 读取一页独立存储的观测记录，输出一个 OTLP JSON
`ExportLogsServiceRequest`。它只连接 Flow RPC 服务，不读取 SQLite、不启动
Collector，也不修改 Journal 和执行器协议。观测存储本身可丢弃、有损，见
[observability-design.md](observability-design.md)。

```sh
flow-cli run otel-logs "$RUN_ID" --limit 100 > observations.otlp.json
```

- 参数：`--from-seq`（起始观测序号，包含该条，缺省 0）、`--limit`
  （1..=256，缺省 256；服务端还会按 1 MiB 页字节上限提前结束）、
  `--include-body`（是否把观测正文写入日志 `body`）；
- `traceId`：`run_id` 解析为非零 UUID 时取它的 16 字节，否则取
  `SHA-256(run_id)` 前 16 字节并避免全零；
- `spanId`：由 `traceId`、`node_id` 和 `attempt` 稳定派生；同一未成功页内不会
  复用不同尝试的 ID，尚未生成真实 Span，不代表已有执行 Span；
- `observedTimeUnixNano`：观测记录写入存储的时刻（UTC 纳秒字符串）；当前 Journal
  没有逐节点起止墙钟，不能用 LSN、日志首尾时间或日志文案推算执行耗时；
- 写出的 OTLP JSON 遵循 JSON 编码约定：十六进制 ID、数值枚举、字符串形式
  64 位整数；`severityNumber` 按日志级别 debug=5、info=9、warn=13、error=17；
- `resourceLogs[].resource.attributes` 固定 `service.name=flow-journal-server`；
  `scopeLogs[].scope.name=flow.observation`；
- 默认只输出四个属性：`flow.node.id`、`flow.node.attempt`、`flow.log.stream`、
  `flow.observation.seq`。默认不输出正文；`--include-body` 才附带观测原文。
  节点输入、输出、命令参数和审批内容不参与映射；
- 观测记录缺失、损坏、队列/留存/写盘丢弃或 `store_loss.history_incomplete`
  为真时，在标准错误中提示「观测记录可能不完整」；非空页在标准错误提示下一页
  起点（`继续读取可使用 --from-seq <next>`）。空页表示页读取结束，不代表历史
  一定完整；
- 命令不会向外部 Collector 发送数据；管道消费者需自行把 JSON 行送入采集链路。

## 2. 运行时 Span 采集：`FLOW_OTEL_STDERR=1`

开启方式见 [运维手册 §10.2](OPS.md#102-采集本机执行链路)。分别在服务端、
远程 Runner 和 CLI 启动前设置 `FLOW_OTEL_STDERR=1`；本地执行器从启动它的
进程继承开关。默认关闭，无需配置外部端点或 SDK。

每个完成的操作向标准错误输出一行 `FLOW_OTLP <OTLP ExportTraceServiceRequest JSON>`。
各进程使用已有的 Run、assignment 和 dispatch 标识独立计算关联 ID，无需给 IPC
或 Journal 添加字段，也不使用跨任务的全局上下文。

| Span | 测量范围 | 关联与父级 |
| --- | --- | --- |
| `run.start` | CLI 发出启动请求至收到回执 | `flow-cli`，CLIENT；通过 Link 指向根 `run.admit` |
| `run.admit` | Backend 校验、冻结与提交 | `flow-backend`，根 Span；命中已有去重回执时跳过 |
| `run.import` | Runner 将新分配的 Run 导入本机 | `flow-agent`；父级为受理 |
| `node.dispatch` | 执行端连接驱动期间，含传输和等待 | `flow-backend`；父级为本次导入或本地受理 |
| `dispatch.resume` | 重连后驱动已有派发 | `flow-backend`；每次恢复生成新 ID，父级为原派发 |
| `node.execute` | 执行器调用节点实现，含其内部等待 | `flow-executor`；父级为派发，ID 与尝试日志一致 |

- `node.execute` 附带 `flow.node.id`、`flow.node.attempt` 属性；节点 ID 明文输出；
  不附带输入、结果、凭据和错误正文；
- 各 Span 使用本机 UTC 起点和单调时钟耗时，`status.code` 为 0（未失败）或
  2（失败）；不可用不同机器的时钟差估算网络延迟。CLI 收到回执后才知道 Run ID；
- 受理结束后可继续执行，受理耗时不代表 Run 总耗时。派发错误标记传输或驱动
  失败，业务失败标在节点执行上。节点准备阶段失败时不会生成执行 Span。丢失、
  进程退出、未开启采集、子 Run 独立启动等情况可能导致父级缺失，不能根据缺失
  的 Span 判定节点未执行。

### 2.1 输出预算与可靠性

服务端、Runner 和执行器各自使用 256 行的有界队列；队列满、写入失败、单行超过
4096 字节或进程退出时可能丢弃该行。CLI 同步写入启动请求的 Span。Span 计时器不是
Drop Guard：取消或被强杀的进程不会凭空产出「已完成」Span。采集仅用于诊断，恢复和
审计以 Journal 为准。

## 3. 设计边界与未实现项

- **观测日志是唯一日志数据源**：不把日志写回权威 Journal 事件流，不改 `fold`
  或恢复状态机；OTel 只是观测数据的又一个只读出口；
- **不生成自有遥测协议**：输出标准 OTLP JSON 行；Collector 的部署、采样和
  后端选型由部署环境自行决定；
- **不复制敏感数据**：日志投影默认只输出元信息属性，正文需要显式
  `--include-body`；Span 不携带输入、输出、prompt、工具参数或凭据；
- **未实现**：外部 Collector 直连、OTLP/gRPC 导出、W3C `traceparent` 注入、
  父子 Run 的跨 Run Link 传播、metrics 导出、进程级 Resource 属性扩展。
  这些都属于后续设计，不应按已实现规划。

## 4. 已知问题（2026-12-19，暂缓处理）

高频日志场景下，观测队列会丢弃日志。开启追踪的 debug 构建运行
[混合负载](OPS.md#可重复的-agent-混合负载验收) `soak` 120 秒，日志脚本每次输出
2,000 行。最后一次采样显示 `observation_loss.queue_dropped = 165927`，
`storage_dropped` 与 `retention_dropped` 均为 0。591 个 Run 中 493 个成功，
98 个按用例取消，无失败或超时。此计数属于观测日志，不能据此推断 Span 丢失量。

后续排查时区分队列满与单条超限，比较不同并发下的丢弃量与业务延迟。
本轮保留现有队列、写入和丢弃策略。
