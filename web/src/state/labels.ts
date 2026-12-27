/**
 * 运行态领域词汇表：全站唯一出处。
 * run.status / 节点 state / run.source 的中文映射集中在这里，
 * 新增状态或来源时只改这一处。
 */

/** runs.status 词汇表（flow-dto RunStatus，服务端写入口校验的那一份）。 */
export const TERMINAL_RUN_STATUSES: ReadonlySet<string> = new Set([
  "succeeded",
  "failed",
  "cancelled",
]);

/** 仍在执行、接受输入的状态。awaiting_resume 属于这一类（挂起但可续跑）。 */
export const ACTIVE_RUN_STATUSES: ReadonlySet<string> = new Set([
  "running",
  "awaiting_resume",
]);

/** 连续启动的运行可能共享时间前缀，保留末尾便于区分。 */
export function shortRunId(id: string): string {
  return id.length <= 10 ? id : `${id.slice(0, 4)}…${id.slice(-5)}`;
}

/** run 记录状态（run.list / run.get 的 status） */
export function runStatusLabel(status: string): string {
  switch (status) {
    case "running":
      return "运行中";
    case "awaiting_resume":
      return "挂起待恢复";
    case "succeeded":
      return "成功";
    case "failed":
      return "失败";
    case "cancelled":
      return "已取消";
    default:
      return status;
  }
}

/** 状态徽章着色沿用画布运行态体系：蓝 running / 绿 succeeded / 红 failed / 黄 awaiting / 灰 cancelled */
export function runBadgeClass(status: string): string {
  if (status === "awaiting_resume") return "run-awaiting";
  return `run-${status}`;
}

/** 节点「忙」= running 或 retrying（retrying 只在前端存在，服务器不发射） */
export function isBusyNodeState(state: string): boolean {
  return state === "running" || state === "retrying";
}

/** 时间线节点状态（NodeRunState） */
export function nodeStateLabel(state: string): string {
  switch (state) {
    case "pending":
      return "等待";
    case "running":
      return "运行中";
    case "retrying":
      return "重试中";
    case "completed":
      return "完成";
    case "failed":
      return "失败";
    case "skipped":
      return "跳过";
    default:
      return state;
  }
}

/** 节点类型中文名（与服务端 nodetypes descriptor 的 label 对齐；未知类型原样） */
export function nodeTypeLabel(type: string): string {
  switch (type) {
    case "start":
      return "开始";
    case "end":
      return "结束";
    case "script":
      return "脚本";
    case "condition":
      return "条件分支";
    case "http_call":
      return "HTTP 请求";
    case "email":
      return "邮件";
    case "harness":
      return "Harness 代理";
    case "human_task":
      return "人工节点";
    case "llm":
      return "模型调用";
    case "input":
      return "输入";
    case "sub_workflow":
      return "子工作流";
    default:
      return type;
  }
}

/** 证据粒度（NodeTypeDesc.trace_granularity）→ 人话；未知值原样 */
export function traceGranularityLabel(granularity: string): string {
  switch (granularity) {
    case "node":
      return "节点级证据";
    case "external_call":
      return "外部调用证据";
    case "process":
      return "进程级证据";
    case "model_call":
      return "模型调用证据";
    default:
      return granularity;
  }
}

/** 节点被跳过的原因（NodeSkipped 的 reason）→ 人话 */
export function skipReasonLabel(reason: string): string {
  switch (reason) {
    case "upstream_failed":
      return "上游节点失败，本步未执行";
    case "upstream_skipped":
      return "上游节点被跳过，本步未执行";
    case "branch_not_taken":
      return "条件分支未选中，本步未执行";
    default:
      return reason;
  }
}

/** run.source 的中文展示映射（词汇表：flow-dto RunSource）；未知值原样显示 */
export function sourceLabel(source: string): string {
  switch (source) {
    case "manual":
      return "手动";
    case "schedule":
      return "定时调度";
    case "webhook":
      return "Webhook";
    case "sub_workflow":
      return "子流程";
    default:
      return source;
  }
}

/** 审批状态（approvals.* / run.timeline 节点 approval.status）→ 中文 */
export function approvalStatusLabel(status: string): string {
  switch (status) {
    case "pending":
      return "待审批";
    case "allowed":
      return "已批准";
    case "denied":
      return "已拒绝";
    case "expired":
      return "已过期";
    case "superseded":
      return "已被取代";
    case "withdrawn":
      return "已撤回";
    case "cancelled":
      return "已取消";
    default:
      return status;
  }
}

/** 审批状态徽章着色（沿用 run 状态配色体系：蓝 pending/绿 allowed/红 denied/灰其余） */
export function approvalBadgeClass(status: string): string {
  if (status === "pending") return "run-running";
  if (status === "allowed") return "run-succeeded";
  if (status === "denied") return "run-failed";
  return "run-cancelled";
}

/** 能力动作（CapabilityAction）→ 中文（编辑器下拉与审批卡片共用） */
export function capabilityActionLabel(action: string): string {
  switch (action) {
    case "exec":
      return "执行命令";
    case "shell":
      return "Shell 脚本";
    case "net":
      return "联网";
    case "secret":
      return "密钥";
    case "llm_call":
      return "模型调用";
    case "send_email":
      return "发邮件";
    case "file_read":
      return "读文件";
    case "file_write":
      return "写文件";
    case "file_delete":
      return "删文件";
    default:
      return action;
  }
}
