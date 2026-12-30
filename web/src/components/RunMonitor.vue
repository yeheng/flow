<script setup lang="ts">
import { computed, onUnmounted, reactive, ref, watch } from "vue";
import { useRouter } from "vue-router";
import {
  adjudicate,
  backToParentRun,
  cancelRun,
  deliverSignal,
  monitor,
  openChildRun,
  canCancelRun,
  pendingApprovalNodes,
  pokeTimeline,
  refreshApprovals,
  uncertainNodes,
  waitingHumanTasks,
  waitingInputNodes,
} from "../state/monitor";
import { editor } from "../state/editor";
import { devMode } from "../state/dev";
import { nodeStateLabel, runBadgeClass, runStatusLabel, shortRunId } from "../state/labels";
import { friendlyDuration } from "../state/time";
import { confirmDialog, formDialog } from "../state/modal";
import { assembleInput, inputFieldText, parseInputFields } from "../state/run-input";
import { toast } from "../state/toast";
import { copyWithToast } from "../state/clipboard";
import type { AdjudicateDecision, ApprovalItem, TimelineNode } from "../types";
import { SIDE_EFFECT_NODE_TYPES } from "../state/capabilities";
import ActivityFeed from "./ActivityFeed.vue";
import ApprovalCard from "./ApprovalCard.vue";
import LogConsole from "./LogConsole.vue";
import AppButton from "./AppButton.vue";

const props = withDefaults(
  defineProps<{ childRunNavigate?: boolean; layout?: "footer" | "sidebar"; runInput?: unknown }>(),
  { childRunNavigate: false, layout: "sidebar", runInput: undefined },
);

const router = useRouter();
const inspected = computed(() =>
  monitor.workflowId === editor.workflowId
    ? monitor.nodes.find((n) => n.id === editor.selectedNodeId)
    : undefined,
);
const inspectField = ref<"input" | "output">("output");
const timelineLimit = ref(100);
watch(
  () => monitor.runId,
  () => {
    timelineLimit.value = 100;
  },
);
const visibleNodes = computed(() => monitor.nodes.slice(0, timelineLimit.value));
const bars = computed(() => {
  const spans = monitor.nodes.flatMap((n) => {
    const start = Date.parse(n.started_at ?? "");
    if (!Number.isFinite(start) || n.duration_ms === null || n.duration_ms < 0) return [];
    return [{ id: n.id, start, end: start + n.duration_ms }];
  });
  if (!spans.length) return new Map();
  const origin = Math.min(...spans.map((s) => s.start));
  const span = Math.max(1, Math.max(...spans.map((s) => s.end)) - origin);
  return new Map(
    spans.map((s) => [
      s.id,
      {
        marginLeft: (100 * (s.start - origin)) / span + "%",
        width: (100 * (s.end - s.start)) / span + "%",
      },
    ]),
  );
});

/** 「活动」是默认叙事视图；时间线表格与原始日志是开发者界面（开关是共享偏好，state/dev） */
const activeTab = ref<"activity" | "timeline" | "logs">("activity");

watch(devMode, (on) => {
  if (!on && activeTab.value !== "activity") activeTab.value = "activity";
});

/** run 状态文案：单一来源 monitor.status，配色与文案同源 */
const runStateText = computed(() => (monitor.status ? runStatusLabel(monitor.status) : ""));
const runStateClass = computed(() => (monitor.status ? runBadgeClass(monitor.status) : ""));

/** human_task 信号输入框内容，key = node_id */
const signalTexts = reactive<Record<string, string>>({});

/** 草稿键带 run 作用域（`${runId}:${nodeId}`）：跨 run 天然隔离，无需切换清理 */
function draftKey(nodeId: string): string {
  return `${monitor.runId}:${nodeId}`;
}

/** input 节点表单内容：node_id → field key → 文本（初值 = run 输入已有值 → 字段默认值） */
const inputFormTexts = reactive<Record<string, Record<string, string>>>({});

/** 所有字段都有值才能提交（默认值/预填已兜底的字段天然满足） */
function inputFormReady(nodeId: string): boolean {
  const row = inputFormTexts[draftKey(nodeId)];
  return !!row && Object.values(row).every((v) => v.trim() !== "");
}

function deliverInputForm(nodeId: string): void {
  try {
    const node = monitor.nodes.find((n) => n.id === nodeId);
    const assembled = assembleInput(
      inputFormTexts[draftKey(nodeId)] ?? {},
      parseInputFields(node?.input),
    );
    if (assembled === undefined) return;
    void deliverSignal(nodeId, JSON.stringify(assembled));
  } catch (error) {
    toast.error(error instanceof Error ? error.message : String(error));
  }
}

let inputDialogs: Promise<void> = Promise.resolve();
const inputControllers = new Map<string, AbortController>();
onUnmounted(() => {
  for (const controller of inputControllers.values()) controller.abort();
});
function openInputDialog(node: TimelineNode): void {
  const runId = monitor.runId;
  const key = draftKey(node.id);
  if (inputControllers.has(key)) return;
  const controller = new AbortController();
  inputControllers.set(key, controller);
  inputDialogs = inputDialogs
    .then(async () => {
      if (
        controller.signal.aborted ||
        monitor.runId !== runId ||
        !waitingInputNodes.value.some((n) => n.id === node.id)
      )
        return;
      const fields = parseInputFields(node.input);
      if (!fields.length) return;
      const values = await formDialog(
        `填写「${node.name || node.id}」`,
        fields.map((f) => ({
          key: f.key,
          label: f.label ?? f.key,
          type: f.type,
          required: true,
          defaultValue: inputFieldText(f, props.runInput),
        })),
        { confirmText: "提交并继续", signal: controller.signal },
      );
      if (
        !values ||
        monitor.runId !== runId ||
        !waitingInputNodes.value.some((n) => n.id === node.id)
      )
        return;
      await deliverSignal(node.id, JSON.stringify(values));
    })
    .catch(() => {
      toast.error("提交输入失败，请重试");
    })
    .finally(() => inputControllers.delete(key));
}

function fmtJson(v: unknown): string {
  if (v === undefined || v === null) return "";
  const s = JSON.stringify(v);
  return s.length > 200 ? s.slice(0, 200) + "…" : s;
}

/** 未截断的完整 JSON（截断展示的 title 悬浮全文用） */
function fmtJsonFull(v: unknown): string {
  if (v === undefined || v === null) return "";
  return JSON.stringify(v);
}

/** run 输出默认一行预览，超长时可展开查看全文并复制 */
/** 输出全文展开记在 run 维度：切 run 自然收起（比布尔+清理 watcher 更简单） */
const expandedOutputRun = ref<string | null>(null);
const outputExpanded = computed(() => expandedOutputRun.value === monitor.runId);
const outputText = computed(() => fmtJsonFull(monitor.output));
const outputLong = computed(() => outputText.value.length > 200);
const outputPretty = computed(() => {
  if (monitor.output === undefined || monitor.output === null) return "";
  return JSON.stringify(monitor.output, null, 2);
});
/** 不确定外部操作的人工裁决草稿，key = node_id */
interface AdjudicationDraft {
  decision: AdjudicateDecision;
  output: string;
  reason: string;
}
const adjudications = reactive<Record<string, AdjudicationDraft>>({});

/**
 * 等待节点出现时按草稿键初始化表单初值/裁决草稿（每 (run,node) 只初始化一次）。
 * 草稿键带 run 作用域，切 run 不需要清理——A run 的 payload 物理上到不了 B run。
 */
watch(
  [() => monitor.runId, waitingInputNodes, uncertainNodes],
  ([, nodes, uncertain]) => {
    for (const [key, controller] of inputControllers) {
      if (!nodes.some((n) => draftKey(n.id) === key)) controller.abort();
    }
    for (const n of nodes) {
      const key = draftKey(n.id);
      if (inputFormTexts[key]) continue;
      const row: Record<string, string> = {};
      for (const f of parseInputFields(n.input)) row[f.key] = inputFieldText(f, props.runInput);
      inputFormTexts[key] = row;
      openInputDialog(n);
    }
    for (const n of uncertain) {
      adjudications[draftKey(n.id)] ??= { decision: "accept_output", output: "", reason: "" };
    }
  },
  { immediate: true },
);

/** 提交裁决：accept_output 的产出按 JSON 解析；retry/failed 忽略产出 */
async function submitAdjudication(node: TimelineNode): Promise<void> {
  const draft = adjudications[draftKey(node.id)];
  if (!draft || !node.operation_id) return;
  const ok = await adjudicate(
    node.id,
    node.operation_id,
    draft.decision,
    draft.reason,
    draft.output,
  );
  if (ok) {
    toast.success("已提交裁决");
    delete adjudications[draftKey(node.id)];
  }
}

async function copyOutput(): Promise<void> {
  await copyWithToast(outputText.value, "输出");
}

async function onCancelRun(): Promise<void> {
  const id = monitor.runId;
  const owner = monitor.workflowId;
  const canvas = editor.workflowId;
  const name = editor.workflows?.find((w) => w.workflow_id === owner)?.name ?? owner ?? "";
  if (!id || !(await confirmDialog(`确定取消「${name}」的运行 ${shortRunId(id)}？`, { danger: true }))) return;
  if (canvas !== editor.workflowId || id !== monitor.runId || owner !== monitor.workflowId) return;
  await cancelRun();
}

/** 非空且不是合法 JSON：交付时按字符串处理，提前给用户提示 */
function signalIsNonJson(text: string | undefined): boolean {
  const raw = (text ?? "").trim();
  if (!raw) return false;
  try {
    JSON.parse(raw);
    return false;
  } catch {
    return true;
  }
}

async function copyRunId(): Promise<void> {
  if (monitor.runId) await copyWithToast(monitor.runId, "run id");
}

function onRowEnter(nodeId: string): void {
  editor.highlightNodeId = nodeId;
}

function onRowLeave(): void {
  editor.highlightNodeId = null;
}

/** 点击行选中画布节点：仅在画布仍展示该 run 所属工作流时有效 */
function onRowClick(nodeId: string): void {
  if (monitor.workflowId === editor.workflowId) editor.selectedNodeId = nodeId;
}

/** 活动流的子 run 钻取：详情页路由跳转，编辑器面板内嵌切换 */
function onOpenChildRun(childRunId: string): void {
  if (props.childRunNavigate) router.push(`/runs/${childRunId}`);
  else void openChildRun(childRunId);
}

// ---- 审批等待：monitor.approvals 收件箱 → 逐节点挂审批卡 ----

/** 节点 → 收件箱条目（operation_id 对齐优先，退回 node_id 首条） */
const approvalsByNode = computed(() => {
  const map = new Map<string, ApprovalItem>();
  for (const node of pendingApprovalNodes.value) {
    const candidates = monitor.approvals.filter(
      (a) => a.run_id === monitor.runId && a.node_id === node.id,
    );
    if (candidates.length === 0) continue;
    map.set(node.id, candidates.find((a) => a.operation_id === node.operation_id) ?? candidates[0]);
  }
  return map;
});

/** 裁决落定：刷新收件箱对齐最新状态，并强制下一轮重拉时间线（不等订阅事件） */
async function onApprovalResolved(): Promise<void> {
  await refreshApprovals();
  pokeTimeline();
}

// ---- legacy 横幅：无权限块的旧工作流不能启动新 run ----

/** 副作用节点类型闭集 + nodetypes 下发的 side_effect 标注 */
const sideEffectTypes = computed(() => {
  const set = new Set<string>(SIDE_EFFECT_NODE_TYPES);
  for (const t of editor.nodeTypes) if (t.side_effect) set.add(t.type);
  return set;
});

/** -32020 指向被启动的工作流；画布判定用 monitor 与编辑器同工作流 */
const legacyWorkflowId = computed(() => editor.workflowId ?? monitor.workflowId);

/** legacy 判定：启动被 -32020 拒绝，或当前画布无顶层权限块且含副作用节点 */
const legacyBlocked = computed(() => {
  if (monitor.legacyStartBlocked && legacyWorkflowId.value) return true;
  return (
    monitor.workflowId !== null &&
    monitor.workflowId === editor.workflowId &&
    editor.definitionOptions?.permissions === undefined &&
    editor.nodes.some((n) => sideEffectTypes.value.has(n.data.nodeType.type))
  );
});
</script>

<template>
  <div class="run-monitor" :class="layout">
    <div class="monitor-main">
      <div class="run-status">
        <button
          v-if="monitor.breadcrumb.length"
          class="run-back"
          title="返回父 run"
          @click="backToParentRun()"
        >
          ← 父 run
        </button>
        <span v-if="monitor.breadcrumb.length" class="run-depth">
          子 run（第 {{ monitor.breadcrumb.length }} 层）
        </span>
        <span v-if="monitor.runId" class="run-id" :title="monitor.runId">
          run {{ shortRunId(monitor.runId) }}
        </span>
        <button v-if="monitor.runId" class="run-copy" title="复制 run id" @click="copyRunId">
          复制
        </button>
        <span v-if="monitor.status" class="run-phase" :class="runStateClass">
          {{ runStateText }}
        </span>
        <AppButton v-if="canCancelRun" :disabled="monitor.cancelling" @click="onCancelRun"
          >取消</AppButton
        >
      </div>
      <div v-if="monitor.fatalError" class="run-fatal">{{ monitor.fatalError }}</div>

      <!-- legacy：无权限块的旧工作流不能启动新 run（-32020 或画布判定） -->
      <div v-if="legacyBlocked" class="legacy-banner">
        工作流未声明权限（legacy）：含副作用节点的旧工作流不能启动新 run。
        <RouterLink class="link" :to="`/workflows/${legacyWorkflowId}/permissions`">
          前往权限页迁移 →
        </RouterLink>
      </div>
      <section v-if="inspected && activeTab === 'timeline'" class="inspected">
        <div class="run-output-head">
          <strong>{{ inspected.name || inspected.id }}</strong>
          <AppButton
            v-for="field in ['input', 'output'] as const"
            :key="field"
            variant="ghost"
            :aria-pressed="inspectField === field"
            @click="inspectField = field"
            >{{ field === "input" ? "输入" : "输出" }}</AppButton
          >
        </div>
        <pre>{{ JSON.stringify(inspected[inspectField], null, 2) ?? "暂无数据" }}</pre>
      </section>
      <div v-if="monitor.output !== undefined" class="run-output">
        <div class="run-output-head">
          输出
          <button class="run-output-btn" title="复制完整输出 JSON" @click="copyOutput">复制</button>
          <button
            v-if="outputLong"
            class="run-output-btn"
            @click="expandedOutputRun = expandedOutputRun === monitor.runId ? null : monitor.runId"
          >
            {{ outputExpanded ? "收起" : "展开全文" }}
          </button>
        </div>
        <pre v-if="outputExpanded && outputLong" class="run-output-full">{{ outputPretty }}</pre>
        <code v-else>{{ fmtJson(monitor.output) }}</code>
      </div>

      <div v-for="n in waitingInputNodes" :key="n.id" class="signal-box">
        <div>「{{ n.name || n.id }}」等待输入</div>
        <template v-if="parseInputFields(n.input).length > 0">
          <div v-for="f in parseInputFields(n.input)" :key="f.key" class="signal-row">
            <span class="input-field-label mono" :title="f.key">{{ f.label || f.key }}</span>
            <input
              v-model="inputFormTexts[draftKey(n.id)][f.key]"
              type="text"
              spellcheck="false"
              placeholder="值"
              title="5、true、{...} 等按 JSON 解析，其余按字符串"
            />
          </div>
          <div class="signal-row">
            <AppButton :disabled="monitor.delivering" @click="openInputDialog(n)"
              >填写表单</AppButton
            >
            <AppButton
              :disabled="monitor.delivering || !inputFormReady(n.id)"
              @click="deliverInputForm(n.id)"
            >
              提交
            </AppButton>
          </div>
        </template>
        <template v-else>
          <div class="signal-row">
            <input
              v-model="signalTexts[draftKey(n.id)]"
              type="text"
              placeholder='输入 JSON（可选），如 {"key": "value"}'
            />
            <AppButton
              :disabled="monitor.delivering"
              @click="deliverSignal(n.id, signalTexts[draftKey(n.id)] ?? '')"
            >
              交付
            </AppButton>
          </div>
        </template>
      </div>

      <div v-for="n in waitingHumanTasks" :key="n.id" class="signal-box">
        <div>「{{ n.name || n.id }}」等待人工交付</div>
        <div class="signal-row">
          <input
            v-model="signalTexts[draftKey(n.id)]"
            type="text"
            placeholder='信号 payload（JSON），如 {"approved": true}'
          />
          <AppButton
            :disabled="monitor.delivering"
            @click="deliverSignal(n.id, signalTexts[draftKey(n.id)] ?? '')"
          >
            交付
          </AppButton>
        </div>
        <div v-if="signalIsNonJson(signalTexts[draftKey(n.id)])" class="field-help">
          非 JSON，将作为字符串交付
        </div>
      </div>

      <div v-for="n in uncertainNodes" :key="n.id" class="signal-box signal-uncertain">
        <div>「{{ n.name || n.id }}」外部操作结果待确认</div>
        <div class="field-help">
          已授权发出但结果未知（崩溃/断链）。系统不会自动重发，请人工核对后裁决。
        </div>
        <template v-if="adjudications[draftKey(n.id)]">
          <div class="signal-row">
            <select v-model="adjudications[draftKey(n.id)].decision" aria-label="裁决决定">
              <option value="accept_output">接受产出，按输出继续</option>
              <option value="retry">授权重发（可能重复副作用）</option>
              <option value="failed">判定失败</option>
            </select>
          </div>
          <div v-if="adjudications[draftKey(n.id)].decision === 'accept_output'" class="signal-row">
            <input
              v-model="adjudications[draftKey(n.id)].output"
              type="text"
              spellcheck="false"
              placeholder='人工认定的产出 JSON（可选），如 {"ok": true}'
            />
          </div>
          <div class="signal-row">
            <input
              v-model="adjudications[draftKey(n.id)].reason"
              type="text"
              placeholder="裁决理由（必填）"
            />
            <AppButton
              :disabled="monitor.adjudicating || !adjudications[draftKey(n.id)].reason.trim()"
              @click="submitAdjudication(n)"
            >
              提交裁决
            </AppButton>
          </div>
          <div
            v-if="adjudications[draftKey(n.id)].decision === 'retry'"
            class="field-help field-help-danger"
          >
            重发会产生真实外部副作用（可能重复扣款/发信等），仅在确认首次调用未生效时使用。
          </div>
        </template>
      </div>

      <!-- 审批等待：节点门/工具门挂起等人工批准（中性蓝紫，与 uncertain 裁决卡同区） -->
      <div
        v-for="n in pendingApprovalNodes"
        :key="`approval-${n.id}`"
        class="signal-box signal-approval"
      >
        <div>「{{ n.name || n.id }}」等待审批</div>
        <ApprovalCard
          v-if="approvalsByNode.get(n.id)"
          :item="approvalsByNode.get(n.id)!"
          @resolved="onApprovalResolved"
        />
        <div v-else class="field-help">审批详情加载中…（收件箱拉取中）</div>
      </div>
    </div>

    <div class="monitor-detail">
      <div class="run-tabs">
        <button
          class="run-tab"
          :class="{ active: activeTab === 'activity' }"
          @click="activeTab = 'activity'"
        >
          活动
        </button>
        <template v-if="devMode">
          <button
            class="run-tab"
            :class="{ active: activeTab === 'timeline' }"
            @click="activeTab = 'timeline'"
          >
            时间线
          </button>
          <button
            class="run-tab"
            :class="{ active: activeTab === 'logs' }"
            @click="activeTab = 'logs'"
          >
            日志（{{ monitor.logs.length }}）
          </button>
        </template>
        <label class="dev-toggle" title="显示时间线表格与原始日志控制台">
          <input v-model="devMode" type="checkbox" />
          开发者
        </label>
      </div>
      <ActivityFeed
        v-if="activeTab === 'activity'"
        class="monitor-activity"
        @select-node="onRowClick"
        @hover-node="(id) => (id === null ? onRowLeave() : onRowEnter(id))"
        @open-child="onOpenChildRun"
      />
      <div v-else-if="activeTab === 'timeline'" class="timeline-wrap">
        <table class="timeline">
          <thead>
            <tr>
              <th>节点</th>
              <th>状态</th>
              <th>尝试</th>
              <th>耗时</th>
              <th v-if="bars.size" class="waterfall">执行区间</th>
            </tr>
          </thead>
          <tbody>
            <tr
              v-for="n in visibleNodes"
              :key="n.id"
              :class="{ highlighted: editor.highlightNodeId === n.id || inspected?.id === n.id }"
              tabindex="0"
              @mouseenter="onRowEnter(n.id)"
              @mouseleave="onRowLeave"
              @click="onRowClick(n.id)"
              @keydown.enter.prevent="onRowClick(n.id)"
              @keydown.space.prevent="onRowClick(n.id)"
            >
              <td>
                {{ n.name || n.id }}
                <RouterLink
                  v-if="n.child_run_id && props.childRunNavigate"
                  class="child-link"
                  title="查看子 run"
                  :to="`/runs/${n.child_run_id}`"
                  @click.stop
                >
                  子 run →
                </RouterLink>
                <button
                  v-else-if="n.child_run_id"
                  class="child-link"
                  title="查看子 run"
                  @click.stop="openChildRun(n.child_run_id)"
                >
                  子 run →
                </button>
              </td>
              <td>
                <span class="run-state" :class="`run-${n.state}`">
                  {{ nodeStateLabel(n.state) }}
                </span>
                <div v-if="n.error" class="node-error">{{ n.error }}</div>
                <div v-else-if="n.reason" class="node-reason">{{ n.reason }}</div>
                <div
                  v-else-if="n.output !== null && n.output !== undefined"
                  class="node-output"
                  :title="fmtJsonFull(n.output)"
                >
                  {{ fmtJson(n.output) }}
                </div>
              </td>
              <td>{{ n.attempts }}</td>
              <td>{{ friendlyDuration(n.duration_ms) }}</td>
              <td v-if="bars.size">
                <div class="bar-track"><i v-if="bars.has(n.id)" :style="bars.get(n.id)" /></div>
              </td>
            </tr>
          </tbody>
        </table>
        <AppButton v-if="monitor.nodes.length > timelineLimit" @click="timelineLimit += 100"
          >显示更多节点（{{ timelineLimit }} / {{ monitor.nodes.length }}）</AppButton
        >
      </div>
      <LogConsole v-else class="monitor-log-console" @select-node="onRowClick" />
    </div>
  </div>
</template>

<style scoped>
.waterfall {
  min-width: 95px;
  width: 30%;
}
.bar-track {
  overflow: hidden;
  background: repeating-linear-gradient(90deg, var(--border) 0 1px, transparent 1px 25%);
}
.bar-track i {
  display: block;
  min-width: 3px;
  height: 8px;
  border-radius: 3px;
  background: var(--signal);
}
.inspected {
  padding: 10px 0;
  overflow-wrap: anywhere;
}
.inspected button[aria-pressed="true"] {
  color: var(--signal);
  background: var(--surface2);
}
.inspected pre {
  white-space: pre-wrap;
  font-size: 12px;
  max-height: 180px;
  overflow: auto;
}

/* 布局：main = 状态/输出/信号，detail = 时间线/日志 tab。
   footer 模式左右分栏（左输出右明细），sidebar 模式上下堆叠（默认，RunDetailView 同形态） */
.run-monitor {
  flex: 1;
  min-height: 0;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.run-monitor.footer {
  flex-direction: row;
  gap: 12px;
}

.monitor-main {
  min-width: 0;
}

.run-monitor.footer .monitor-main {
  width: 40%;
  flex-shrink: 0;
  overflow-y: auto;
}

/* 侧栏模式：输出区限高，明细区占剩余空间，各自内部滚动 */
.run-monitor.sidebar .monitor-main {
  max-height: 50%;
  overflow-y: auto;
  flex-shrink: 0;
}

.monitor-detail {
  flex: 1;
  min-height: 0;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.run-monitor.footer .monitor-detail {
  border-left: 1px solid var(--border);
  padding-left: 12px;
}

.timeline-wrap {
  flex: 1;
  min-height: 0;
  overflow: auto;
}

.run-tabs {
  display: flex;
  gap: 2px;
  border-bottom: 1px solid var(--border);
  margin-top: 6px;
}

.run-tab {
  border: none;
  background: none;
  padding: 4px 10px;
  font-size: 12px;
  color: var(--text2);
  border-bottom: 2px solid transparent;
  cursor: pointer;
}

.run-tab.active {
  color: var(--text);
  border-bottom-color: var(--run);
}

.dev-toggle {
  margin-left: auto;
  display: flex;
  gap: 4px;
  align-items: center;
  font-size: 11px;
  color: var(--text3);
  cursor: pointer;
  user-select: none;
}

.monitor-activity {
  min-height: 140px;
}

.monitor-log-console {
  /* tab 内容区：时间线/日志都在 detail 区内滚动，给头部/状态行留高度 */
  min-height: 140px;
}

.run-status {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 8px 0;
}

.run-id {
  font-family: var(--mono);
  color: var(--text2);
}

.run-copy {
  padding: 1px 8px;
  font-size: 11px;
}

.run-phase.run-running,
.run-state.run-running {
  color: var(--run);
}

/* 挂起待恢复：不是终态也不是正常推进，用 warn 与 running 区分开 */
.run-phase.run-awaiting {
  color: var(--warn);
}

.run-phase.run-succeeded,
.run-state.run-completed {
  color: var(--ok);
}

.run-phase.run-failed,
.run-phase.run-cancelled,
.run-state.run-failed {
  color: var(--danger);
}

.run-state.run-retrying {
  color: var(--warn);
}

.run-state.run-skipped,
.run-state.run-pending {
  color: var(--text3);
}

.run-fatal {
  color: var(--danger);
  margin-bottom: 8px;
  word-break: break-all;
}

.run-output {
  margin-bottom: 8px;
  word-break: break-all;
}

.run-output-head {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-bottom: 2px;
}

.run-output-btn {
  padding: 1px 8px;
  font-size: 11px;
}

/* 展开的全文输出：限高内滚动，可全选复制 */
.run-output-full {
  margin: 4px 0 0;
  max-height: 240px;
  overflow: auto;
  font-family: var(--mono);
  font-size: 11px;
  white-space: pre-wrap;
  word-break: break-all;
  user-select: text;
}

.signal-box {
  border: 1px solid var(--warn);
  background: rgba(210, 153, 34, 0.1);
  border-radius: 6px;
  padding: 8px;
  margin-bottom: 8px;
}

.signal-uncertain {
  border-color: var(--danger);
  background: rgba(248, 81, 73, 0.08);
}

/* 审批等待卡：中性蓝紫（与 uncertain 的红、signal 的黄区分） */
.signal-approval {
  border-color: var(--signal);
  background: rgba(15, 111, 98, 0.08);
}

/* legacy 迁移横幅：中性提示，不抢 fatal/danger 的语义 */
.legacy-banner {
  border: 1px solid var(--warn);
  border-radius: 6px;
  background: rgba(210, 153, 34, 0.08);
  color: var(--text2);
  font-size: 12px;
  padding: 6px 8px;
  margin-bottom: 8px;
}

.field-help-danger {
  color: var(--danger);
}

.signal-row {
  display: flex;
  gap: 6px;
  margin-top: 6px;
  align-items: center;
}

.input-field-label {
  flex-shrink: 0;
  min-width: 72px;
  font-size: 12px;
  color: var(--text2);
  overflow: hidden;
  text-overflow: ellipsis;
}

.timeline {
  width: 100%;
  border-collapse: collapse;
  font-size: 12px;
}

.timeline th,
.timeline td {
  text-align: left;
  padding: 4px 6px;
  border-bottom: 1px solid var(--border);
  vertical-align: top;
}

.timeline th {
  color: var(--text3);
  font-weight: 400;
}

.timeline tbody tr {
  cursor: pointer;
}

.timeline tr.highlighted td {
  background: rgba(15, 111, 98, 0.14);
}

.node-error {
  color: var(--danger);
  word-break: break-all;
}

.node-reason,
.node-output {
  color: var(--text2);
  word-break: break-all;
  font-family: var(--mono);
  font-size: 11px;
}

.run-back {
  padding: 2px 8px;
}

.run-depth {
  color: var(--text3);
  font-size: 11px;
}

.child-link {
  margin-left: 6px;
  padding: 0 6px;
  font-size: 11px;
}
</style>
