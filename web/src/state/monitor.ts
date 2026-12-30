import { selectedEnvironment } from "./environments";
import { computed, reactive, shallowReactive, watch } from "vue";
import * as api from "../api/flow";
import { RpcError, client, errText, StartUnknown } from "../rpc/client";
import type {
  AdjudicateDecision,
  ApprovalItem,
  LogLine,
  ObservationLoss,
  TimelineNode,
} from "../types";
import { dirty, editor } from "./editor";
import { shortRunId, TERMINAL_RUN_STATUSES } from "./labels";
import { appendObservations, mergeObservationLoss } from "./monitor-logic";
import { staleGuard } from "./stale";
import { toast } from "./toast";
import { requestRunInput } from "./run-input";

export const monitor = reactive({
  runId: null as string | null,
  /** 当前查看的 run 所属工作流：画布着色只在仍选中同一工作流时生效 */
  workflowId: null as string | null,
  inputText: "",
  /** 当前运行的已提交输入，与下一次运行的编辑草稿分开。 */
  runInput: undefined as unknown,
  /**
   * run 状态，唯一出处（run.timeline 的 status）。此前还有一份 `phase`
   * （timeline 的 fold 相位），两者对 awaiting_resume 不一致——phase 仍是
   * running，于是 UI 只能用 SPECIAL_STATUS 特判仲裁，结果挂起的 run 渲染成
   * 「运行中配色 + 挂起待恢复文案」。status 是投影、是权威，删掉 phase。
   */
  status: null as string | null,
  output: undefined as unknown,
  fatalError: null as string | null,
  lastSeq: 0,
  /** 定义顺序的节点状态，来自 run.timeline 初始对齐 + run.event 增量 */
  nodes: [] as TimelineNode[],
  /** 节点日志（observation store，有损；经 run.observations.page 按 seq 增量拉取） */
  logs: [] as LogLine[],
  /** `logs` 按 node_id 的索引（与 logs 同步维护，见 monitor-logic.applyLog） */
  logsByNode: {} as Record<string, LogLine[]>,
  /** 观测日志去重水位：已收到的最大 observation seq */
  lastLogSeq: "0",
  /** 子 run 钻取栈：栈顶是当前 run 的直接父 run */
  breadcrumb: [] as { runId: string; workflowId: string; input?: unknown }[],
  /** 观测日志有损：按来源累计丢弃计数（会竞争预算/保留期，UI 必须明示） */
  observationLoss: {
    queue_dropped: 0,
    retention_dropped: 0,
    storage_dropped: 0,
    history_incomplete: false,
  } as ObservationLoss,
  /**
   * run.timeline 拉取失败（大 run 超物化预算 / 服务端错误）：时间线不可用，
   * 停止对 timeline 的 250ms 重试（否则必失败的请求风暴），观测与原始事件仍可看。
   */
  timelineUnavailable: false,
  /** 当前 run 的审批收件箱（approvals.list，timeline 发现审批等待时拉取） */
  approvals: [] as ApprovalItem[],
  /** run.start 因 -32020（legacy 工作流无权限块）被服务端拒绝 */
  legacyStartBlocked: false,
  starting: false,
  /** 取消/交付信号/裁决进行中（按钮禁用，防重复点击） */
  cancelling: false,
  delivering: false,
  adjudicating: false,
});

/**
 * run 已确定终结了吗？`status === null` 是**不知道**（timeline 还没回来/
 * 拉失败），既不是终结也不是在跑——所以 `canCancelRun` / `needReattach`
 * 都在 true 一侧：不知道的时候宁可多问一次服务端，也不谎报。
 */
const isTerminal = (): boolean =>
  monitor.status !== null && TERMINAL_RUN_STATUSES.has(monitor.status);

/**
 * 取消按钮：不知道终态时照常可点（点了服务端会给 conflict，不算错）。
 * 判据是「没拿到终态」，不是「确定还在跑」——把 null 当成 running 是撒谎，
 * 把 null 当成终态是漏报，两者都不如承认不知道。
 */
export const canCancelRun = computed(() => monitor.runId !== null && !isTerminal());

/** 断线后要不要整体重建投影。判据同 canCancelRun：run 已确定终结才不重建。 */
export const needReattach = computed(() => monitor.runId !== null && !isTerminal());

/** human_task 等待信号中的节点 */
export const waitingHumanTasks = computed(() =>
  monitor.nodes.filter((n) => n.type === "human_task" && n.wait?.kind === "signal"),
);

/** input 节点等待用户填写的节点（run 输入未覆盖声明字段时挂起） */
export const waitingInputNodes = computed(() =>
  monitor.nodes.filter((n) => n.type === "input" && n.wait?.kind === "signal"),
);

/** uncertain 外部操作：已授权发出但结果未知，只能人工裁决，系统绝不自动重发 */
export const uncertainNodes = computed(() =>
  monitor.nodes.filter((n) => n.wait?.kind === "uncertain"),
);

/** 等待人工批准的节点（wait.kind === "approval" 且 approval 仍为 pending） */
export const pendingApprovalNodes = computed(() =>
  monitor.nodes.filter((n) => n.wait?.kind === "approval" && n.approval?.status === "pending"),
);

/**
 * 拉取当前 run 的审批收件箱（approvals.list）。timeline 发现审批等待（wait.kind
 * === "approval" 或节点 approval pending）时触发；终态后 refresh 不再调用。
 * 失败静默：不打断时间线投影，下一轮发现仍在等待会再试。
 */
export async function refreshApprovals(): Promise<void> {
  const runId = monitor.runId;
  if (!runId) return;
  try {
    const page = await api.approvalsList(runId);
    // 迟到响应不写回：期间可能已切到别的 run
    if (monitor.runId === runId) monitor.approvals = page.items;
  } catch {
    // 收件箱拉取失败不影响运行观测
  }
}

/**
 * 手动要求下一次轮询强制重拉时间线（审批裁决后立即同步节点状态）。
 * 正常路径由订阅事件置脏驱动；这里兜底「事件还没到/丢了」的场景。
 */
let timelinePoke = false;
export function pokeTimeline(): void {
  timelinePoke = true;
}

export function nodeRunState(nodeId: string): string | null {
  if (!monitor.runId || monitor.workflowId !== editor.workflowId) return null;
  return monitor.nodes.find((n) => n.id === nodeId)?.state ?? null;
}

/** sub_workflow 节点已启动的子 run（画布节点上的钻取链接用） */
export function nodeChildRunId(nodeId: string): string | null {
  if (!monitor.runId || monitor.workflowId !== editor.workflowId) return null;
  return monitor.nodes.find((n) => n.id === nodeId)?.child_run_id ?? null;
}

let unsubscribe: (() => Promise<void>) | null = null;
/**
 * attach 令牌：每次 attach/detach 抢占一次（staleGuard，全站同一份代际原语）。
 * 投影全程在局部变量里构建（订阅缓冲 → timeline 对齐 → 缓冲回放），换入前比对令牌——
 * 不是最新的就退订走人。monitor 从头到尾要么完全是旧 run、要么完全是新 run，
 * 没有中间态，也就不需要快照回滚。
 */
const attachStale = staleGuard();
let startingController: AbortController | null = null;

export function cancelRunStart(): void {
  startingController?.abort();
  startingController = null;
  monitor.starting = false;
}

watch(
  () => editor.workflowId,
  () => {
    cancelRunStart();
    monitor.inputText = "";
  },
  { flush: "sync" },
);

// Store only identities here. Never copy execution inputs or secrets into storage.
const receipts = shallowReactive(new Map<string, string | StartUnknown>());
export const pendingReceipt = computed(() => receipts.get(editor.workflowId ?? ""));
export const editorRun = computed(() => {
  const owner = monitor.breadcrumb[0]?.workflowId ?? monitor.workflowId;
  return owner && owner === editor.workflowId ? monitor.runId : null;
});

export async function reconnectRun() {
  const workflow = editor.workflowId;
  const receipt = pendingReceipt.value;
  if (!workflow || !receipt || monitor.starting) return;
  const controller = new AbortController();
  startingController = controller;
  monitor.starting = true;
  try {
    const id =
      typeof receipt === "string"
        ? receipt
        : (
            await client.call<{ result: { run_id: string } } | null>("command.status", {
              scope: receipt.scope,
              request_id: receipt.requestId,
            })
          )?.result.run_id;
    if (controller.signal.aborted) return;
    if (!id) {
      toast.info("暂未查到回执，请稍后再查或核对运行记录");
      return;
    }
    receipts.set(workflow, id);
    if (await attach(id, undefined, controller.signal)) {
      monitor.breadcrumb = [];
      receipts.delete(workflow);
    }
  } catch (e) {
    if (!controller.signal.aborted) toast.error(errText(e));
  } finally {
    if (startingController === controller) cancelRunStart();
  }
}

export async function acknowledgeReceipt() {
  const workflow = editor.workflowId;
  const receipt = pendingReceipt.value;
  if (!workflow || !receipt || monitor.starting) return;
  const { confirmDialog } = await import("./modal");
  if (
    (await confirmDialog("确认已核对运行记录？解除提示不会停止原任务，再次运行可能重复执行。", {
      danger: true,
    })) &&
    editor.workflowId === workflow &&
    receipts.get(workflow) === receipt
  )
    receipts.delete(workflow);
}

export async function startRun(preview = false): Promise<void> {
  if (monitor.starting) return;
  if (!editor.workflowId) {
    toast.error("先选择一个工作流");
    return;
  }
  // 运行固定发布版本；不能让画布上的代理等修改被静默忽略。
  if (pendingReceipt.value) return reconnectRun();
  if (!preview && editor.publishedVersion === null) {
    toast.error("当前工作流尚未发布，请先发布再运行");
    return;
  }
  if (dirty.value || (!preview && editor.version !== editor.publishedVersion)) {
    const state = dirty.value ? "有未发布修改" : ` v${editor.version} 尚未发布`;
    toast.error(`当前画布${state}，请先发布再运行（已发布 v${editor.publishedVersion}）`);
    return;
  }
  let input: unknown;
  const raw = monitor.inputText.trim();
  if (raw) {
    try {
      input = JSON.parse(raw);
    } catch {
      toast.error("运行输入不是合法 JSON");
      return;
    }
  }
  monitor.starting = true;
  monitor.legacyStartBlocked = false;
  const controller = new AbortController();
  startingController = controller;
  const workflowId = editor.workflowId;
  const version = preview ? editor.version : editor.publishedVersion!;
  const environment = selectedEnvironment.value;
  try {
    const published = await api.getWorkflow(workflowId, version);
    if (controller.signal.aborted) return;
    if (!preview && published.published_version !== version) {
      editor.publishedVersion = published.published_version;
      toast.error("已发布版本发生变化，请重新打开工作流核对后运行");
      return;
    }
    const prepared = await requestRunInput(
      published.definition,
      editor.nodeTypes,
      input,
      controller.signal,
    );
    if (!prepared || controller.signal.aborted || editor.workflowId !== workflowId) return;
    input = prepared.input;
    monitor.inputText = input === undefined ? "" : JSON.stringify(input);
    if (dirty.value || editor.version !== version) {
      toast.error("画布已更改，请重新运行");
      return;
    }
    const { run_id } = preview
      ? await api.startPreview(workflowId, input, version, environment)
      : await api.startRun(workflowId, input, version, environment);
    receipts.set(workflowId, run_id);
    if (controller.signal.aborted) return;
    // breadcrumb/workflowId 只在 attach 成功后切换：失败时 monitor 保持旧 run，栈要跟着留
    if (await attach(run_id, input, controller.signal)) {
      monitor.breadcrumb = [];
      monitor.workflowId = workflowId;
      receipts.delete(workflowId);
    }
  } catch (e) {
    if (e instanceof StartUnknown) receipts.set(workflowId, e);
    if (typeof receipts.get(workflowId) === "string") {
      if (!controller.signal.aborted) toast.error("运行已提交，连接监控失败，请重新连接");
      return;
    }
    // -32020：legacy 工作流（无权限块）不能启动新 run，横幅引导去权限页迁移
    if (e instanceof RpcError && e.code === -32020) monitor.legacyStartBlocked = true;
    if (!controller.signal.aborted) toast.error(errText(e));
  } finally {
    if (startingController === controller) {
      startingController = null;
      monitor.starting = false;
    }
  }
}

/**
 * 切换到指定 run：退订旧的、订阅新的，投影在局部构建完成后一次性换入 monitor。
 * 返回 true 表示本次 attach 完成换入；被更新的 attach/detach 取代返回 false；
 * 订阅失败抛出（monitor 保持原状，调用方只报错）。
 */
async function attach(runId: string, input?: unknown, signal?: AbortSignal): Promise<boolean> {
  const token = attachStale.begin();
  const previous = unsubscribe;
  unsubscribe = null;
  if (previous) await previous().catch(() => {});
  let closed = false,
    attached = false,
    dirty = false,
    syncing = false;
  // 轮询句柄装在持有者里：dispose 闭包先定义（陈旧 attach 路径可能先于
  // 首个 tick 启动就被调用），句柄在投影原子换入之后才创建。
  const poll: { timer?: ReturnType<typeof setInterval> } = {};
  // 取消启动只阻止尚未换入的运行；已经换入的运行继续观测，直到显式退订。
  const current = () => !closed && (attached || !signal?.aborted) && !attachStale.stale(token);
  const unsub = await api.subscribeRun(runId, (record) => {
    if (!record.event || record.event.run_id === runId) dirty = true;
  });
  /** 终态后的收尾：停轮询 + 完成通知；finalSweep 保证只补拉一次观测 */
  let finalSweep = false;
  const stopPolling = () => {
    if (poll.timer) {
      clearInterval(poll.timer);
      poll.timer = undefined;
    }
  };
  const dispose = async () => {
    closed = true;
    stopPolling();
    await unsub();
  };
  /** 状态跳变通知：只在 refresh 观察到 active→terminal 时发一次（初始加载不发） */
  let previousStatus: string | null = null;
  function notifyTerminal(status: string): void {
    if (!previousStatus || TERMINAL_RUN_STATUSES.has(previousStatus)) return;
    const run = shortRunId(runId);
    if (status === "succeeded") toast.success(`运行完成 · run ${run}`);
    else if (status === "failed") toast.error(`运行失败 · run ${run}`);
    else if (status === "cancelled") toast.info(`运行已取消 · run ${run}`);
  }
  const initial = await api.runTimeline(runId).catch((e: unknown) => {
    if (current()) toast.error(errText(e));
    return null;
  });
  if (!current()) {
    await dispose().catch(() => {});
    return false;
  }
  if (signal && !initial) {
    await dispose().catch(() => {});
    throw new Error("尚未取得运行时间线");
  }
  attached = true;
  unsubscribe = dispose;
  monitor.runId = runId;
  monitor.runInput = input;
  monitor.workflowId = initial?.workflow_id ?? null;
  monitor.status = initial?.status ?? null;
  previousStatus = monitor.status;
  monitor.timelineUnavailable = initial === null;
  monitor.nodes = initial?.nodes ?? [];
  monitor.approvals = [];
  monitor.output = initial?.output;
  monitor.fatalError = initial?.fatal_error ?? null;
  monitor.lastSeq = initial?.last_seq ?? 0;
  monitor.logs = [];
  monitor.logsByNode = {};
  monitor.lastLogSeq = "0";
  monitor.observationLoss = {
    queue_dropped: 0,
    retention_dropped: 0,
    storage_dropped: 0,
    history_incomplete: false,
  };
  // 已在等审批的 run：attach 即拉收件箱（首轮回调可能没有事件置脏）
  if (
    initial &&
    !TERMINAL_RUN_STATUSES.has(initial.status) &&
    initial.nodes.some((n) => n.wait?.kind === "approval" || n.approval?.status === "pending")
  ) {
    void refreshApprovals();
  }
  /** 空闲降频计数：观测存储独立于控制事件 flush，dirty 时紧跟拉取，
   * 否则每 4 拍（约 1Hz）拉一次，挂着的运行页不再每 250ms 白打 RPC */
  let ticks = 0;
  const refresh = async (forceObservations = false) => {
    if (!current() || syncing) return;
    syncing = true;
    try {
      ticks++;
      const pollObservations = forceObservations || dirty || ticks === 1 || ticks % 4 === 0;
      // 时间线不可用（大 run 超预算）时不再重试：只拉观测，避免必失败的请求风暴
      if (!monitor.timelineUnavailable && (dirty || monitor.status === null || timelinePoke)) {
        dirty = false;
        timelinePoke = false;
        try {
          const snapshot = await api.runTimeline(runId);
          if (!current()) return;
          previousStatus = monitor.status;
          monitor.status = snapshot.status;
          monitor.nodes = snapshot.nodes;
          monitor.workflowId = snapshot.workflow_id;
          monitor.lastSeq = snapshot.last_seq;
          monitor.output = snapshot.output;
          monitor.fatalError = snapshot.fatal_error;
          notifyTerminal(snapshot.status);
          // 节点在等审批（或审批仍 pending）：拉一次收件箱供审批卡渲染；终态停止
          if (
            !TERMINAL_RUN_STATUSES.has(snapshot.status) &&
            snapshot.nodes.some(
              (n) => n.wait?.kind === "approval" || n.approval?.status === "pending",
            )
          ) {
            void refreshApprovals();
          }
        } catch {
          if (!current()) return;
          monitor.timelineUnavailable = true;
          toast.error("时间线不可用（数据量大或读取失败）；日志与原始事件仍可查看");
        }
      }
      if (pollObservations) {
        for (let page = 0; page < 4 && current(); page++) {
          const observations = await api.runObservations(runId, monitor.lastLogSeq);
          if (!current()) return;
          appendObservations(monitor, observations.records);
          monitor.observationLoss = mergeObservationLoss(
            monitor.observationLoss,
            observations.loss,
          );
          if (observations.records.length < 256) break;
        }
      }
      // 终态：停掉 250ms 轮询；再补一次观测（存储异步 flush）后彻底停
      if (monitor.status !== null && TERMINAL_RUN_STATUSES.has(monitor.status)) {
        stopPolling();
        if (!finalSweep) {
          finalSweep = true;
          setTimeout(() => {
            // 收尾补拉只拉观测（终态时间线不会再变），force 绕过空闲降频门控
            if (current()) void refresh(true);
          }, 800);
        }
      }
    } catch {
      dirty = true;
    } finally {
      syncing = false;
    }
  };
  poll.timer = setInterval(() => {
    void refresh();
  }, 250);
  await refresh();
  return current();
}

/**
 * 投影重建（原 resyncFor）：断线重连 / 流异常后的唯一恢复路径 = re-attach
 * 同一个 run。attach 从新订阅的回放整体重建投影（状态 + 日志），令牌守卫
 * 保证与进行中的其他 attach 竞争安全；面包屑不动。
 */
async function reattachFor(runId: string): Promise<void> {
  try {
    await attach(runId, monitor.runInput);
  } catch {
    // 连接尚未就绪等瞬时错误：onReconnect 会再次触发，不弹错
  }
}

/** 运行详情页入口：attach 到指定 run 并清空钻取栈 */
export async function attachRun(runId: string): Promise<boolean> {
  const ok = await attach(runId);
  if (ok) monitor.breadcrumb = [];
  return ok;
}

/** 离开运行详情页：退订并清空 monitor，使进行中的 attach 在换入前自动放弃 */
export async function detachRun(): Promise<void> {
  attachStale.invalidate();
  const previous = unsubscribe;
  unsubscribe = null;
  monitor.runId = null;
  monitor.runInput = undefined;
  monitor.workflowId = null;
  monitor.status = null;
  monitor.output = undefined;
  monitor.fatalError = null;
  monitor.lastSeq = 0;
  monitor.nodes = [];
  monitor.approvals = [];
  monitor.legacyStartBlocked = false;
  monitor.logs = [];
  monitor.logsByNode = {};
  monitor.lastLogSeq = "0";
  monitor.breadcrumb = [];
  monitor.observationLoss = {
    queue_dropped: 0,
    retention_dropped: 0,
    storage_dropped: 0,
    history_incomplete: false,
  };
  monitor.timelineUnavailable = false;
  if (previous) await previous().catch(() => {});
}

/** 钻取 sub_workflow 节点的子 run */
export async function openChildRun(childRunId: string): Promise<void> {
  if (!monitor.runId || !monitor.workflowId || childRunId === monitor.runId) return;
  const parent = { runId: monitor.runId, workflowId: monitor.workflowId, input: monitor.runInput };
  try {
    if (await attach(childRunId)) monitor.breadcrumb.push(parent);
  } catch (e) {
    toast.error(errText(e));
  }
}

/** 返回上一级父 run */
export async function backToParentRun(): Promise<void> {
  const parent = monitor.breadcrumb[monitor.breadcrumb.length - 1];
  if (!parent) return;
  try {
    // 只有 attach 成功才弹栈：失败时 monitor 仍是原 run，父级要留在栈里
    if (await attach(parent.runId, parent.input)) monitor.breadcrumb.pop();
  } catch (e) {
    toast.error(errText(e));
  }
}

export async function cancelRun(): Promise<void> {
  if (!monitor.runId || monitor.cancelling) return;
  monitor.cancelling = true;
  try {
    await api.runCancel(monitor.runId);
  } catch (e) {
    toast.error(errText(e));
  } finally {
    monitor.cancelling = false;
  }
}

export async function deliverSignal(nodeId: string, payloadText: string): Promise<void> {
  if (!monitor.runId || monitor.delivering) return;
  const raw = payloadText.trim();
  let payload: unknown = null;
  if (raw) {
    try {
      payload = JSON.parse(raw);
    } catch {
      // payload 是任意 JSON；非 JSON 文本按字符串交付
      payload = payloadText;
    }
  }
  monitor.delivering = true;
  try {
    await api.runSignal(monitor.runId, nodeId, payload);
  } catch (e) {
    toast.error(errText(e));
  } finally {
    monitor.delivering = false;
  }
}

/**
 * 人工裁决当前 uncertain 操作。accept_output 的 outputText 是人工认定的产出
 * （按 JSON 解析）；retry/failed 忽略 output。成功返回 true，由调用方清理草稿。
 */
export async function adjudicate(
  nodeId: string,
  operationId: string,
  decision: AdjudicateDecision,
  reason: string,
  outputText = "",
): Promise<boolean> {
  if (!monitor.runId || monitor.adjudicating) return false;
  if (!reason.trim()) {
    toast.error("请填写裁决理由");
    return false;
  }
  let output: unknown = null;
  if (decision === "accept_output") {
    const raw = outputText.trim();
    if (raw) {
      try {
        output = JSON.parse(raw);
      } catch {
        toast.error("裁决产出不是合法 JSON");
        return false;
      }
    }
  }
  monitor.adjudicating = true;
  try {
    await api.adjudicateRun(monitor.runId, nodeId, operationId, decision, reason.trim(), output);
    return true;
  } catch (e) {
    toast.error(errText(e));
    return false;
  } finally {
    monitor.adjudicating = false;
  }
}

// 断线重连后客户端已自动重建订阅，投影整体重建（状态 + 日志从回放重来）
client.onReconnect(() => {
  if (needReattach.value) void reattachFor(monitor.runId!);
});
