<script setup lang="ts">
import { selectedEnvironment } from "../state/environments";
import { computed, onMounted, onUnmounted, ref } from "vue";
import { useRouter } from "vue-router";
import * as api from "../api/flow";
import { client, errText } from "../rpc/client";
import { activeCount, perWorkflowRates, successRate, type WorkflowRate } from "../state/dashboard";
import { editor } from "../state/editor";
import { RUN_STATUS_OPTIONS } from "../state/run-list";
import { sourceLabel, runBadgeClass, runStatusLabel } from "../state/labels";
import { approvalSummary } from "../state/approvals";
import { fmtTime, runDuration } from "../state/time";
import { usePolling } from "../state/polling";
import { toast } from "../state/toast";
import { copyWithToast } from "../state/clipboard";
import type { ApprovalItem, RunRecord, RunStats } from "../types";
import { CircleX, Clock3, ChevronRight, Activity, CircleCheck, ListTree, Workflow, Play, ShoppingBag, Calculator, ReceiptText } from "@lucide/vue";
import AppButton from "../components/AppButton.vue";
import RunPreview from "../components/RunPreview.vue";
import BasicPage from "../components/layout/BasicPage.vue";
import ApprovalCard from "../components/ApprovalCard.vue";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";

/** 仪表盘：全局概览。统计来自 run.stats（服务端 GROUP BY 精确计数）；
 *  最近运行表只是展示窗口，走 run.list(limit 10) */
const stats = ref<RunStats>({ total: 0, by_status: {}, by_workflow: [] });
const runs = ref<RunRecord[]>([]);
const updated = ref("");
const refreshing = ref(false);
const status = ref("");
const recent = computed(() => runs.value.filter(r => !status.value || r.status === status.value));
const hours = computed(() => stats.value.hourly ?? []);
const peak = computed(() => Math.max(0,...hours.value.map(([,count]) => count)));
const hourLabel = (time: string) => new Date(time).toLocaleTimeString("zh-CN", {hour:"2-digit",minute:"2-digit"});
const inbox = ref<HTMLElement>();
const approvalError = ref("");
const approvalUpdated = ref("");
/** 首次拉取完成前不展示空态，避免「暂无…」闪烁 */
const loaded = ref(false);
/** 刷新失败：展示错误条并保留上一次成功的 stats/最近运行，成功后清空 */
const error = ref("");
/** 是否已有过一次成功拉取：失败时据此说明表格里是旧数据 */
const hasData = ref(false);
/** 失败只在 ok→error 跳变时 toast：首刷/手动/重连可能连续触发，避免重复弹错 */
const pollFailed = ref(false);

const workflowNames = computed(() => new Map(editor.workflows.map((w) => [w.workflow_id, w.name])));
const summary = computed(() => ({
  total: stats.value.total,
  active: activeCount(stats.value.by_status),
  successRate: successRate(stats.value.by_status),
}));
const rates = computed(() => perWorkflowRates(stats.value.by_workflow));

/** 容量口径来自 OPS.md / 服务端常量：R_MAX=1000 在飞 run 上限（平台上限，加执行
 *  节点不提高）；A_MAX=16 在飞派发上限。非终态 = running + awaiting_resume */
const RUN_CAP = 1000;
const DISPATCH_CAP = 16;
const capacity = computed(() => {
  const active = activeCount(stats.value.by_status);
  return { active, warn: active >= RUN_CAP * 0.8 };
});

/** 零数据首屏：给引导，而不是先展示 0/— 与运维口径 */
const firstRun = computed(
  () => loaded.value && !error.value && stats.value.total === 0 && editor.workflows.length === 0,
);

const router = useRouter();
const starting = ref(false);

async function runExample(): Promise<void> {
  if (starting.value || !firstRun.value) return;
  starting.value = true;
  const environment = selectedEnvironment.value;
  try {
    // 按 ID 新建，避免按名称导入时改写另一个窗口刚创建的同名流程。
    const id = await api.createWorkflow("示例 · 计算订单金额");
    const version = await api.updateWorkflow(id, {
      nodes: [
        { id: "start", type: "start", name: "接收订单", params: {} },
        {
          id: "total",
          type: "script",
          name: "单价 × 数量",
          params: { code: "return { 金额: (input?.单价 ?? 12) * (input?.数量 ?? 3) };" },
        },
        { id: "end", type: "end", name: "输出金额", params: {} },
      ],
      edges: [{ from: "start", to: "total" }, { from: "total", to: "end" }],
    });
    await api.publishWorkflow(id, version);
    const { run_id } = await api.startRun(id, { 单价: 12, 数量: 3 }, version, environment);
    await router.push(`/runs/${run_id}`);
  } catch (e) {
    toast.error(`示例启动失败：${errText(e)}`);
    await refresh();
  } finally {
    starting.value = false;
  }
}

const capacityTitle = computed(
  () =>
    `非终态上限 ${RUN_CAP}（平台上限，加执行节点不提高）；在飞派发上限 ${DISPATCH_CAP}。口径见 OPS.md`,
);


function fmtRate(rate: number | null): string {
  return rate === null ? "—" : `${(rate * 100).toFixed(0)}%`;
}

function workflowName(r: WorkflowRate): string {
  return workflowNames.value.get(r.workflowId) ?? r.workflowId;
}

async function refresh(): Promise<void> {
  if (refreshing.value) return;
  refreshing.value = true;
  void refreshApprovals();
  try {
    if (editor.workflows.length === 0) editor.workflows = await api.listWorkflows();
    [stats.value, runs.value] = await Promise.all([api.runStats(), api.listRuns({ limit: 10 })]);
    error.value = "";
    hasData.value = true;
    updated.value = new Date().toLocaleTimeString();
    pollFailed.value = false;
  } catch (e) {
    error.value = errText(e);
    if (!pollFailed.value) toast.error(errText(e));
    pollFailed.value = true;
  } finally {
    refreshing.value = false;
    loaded.value = true;
  }
}

async function copyRunId(id: string): Promise<void> {
  await copyWithToast(id, "run id");
}

// ---- 待审批收件箱：进入页面拉一次 + 60s 轮询 + 手动刷新 ----

const approvals = ref<ApprovalItem[]>([]);
const approvalsLoading = ref(false);

async function refreshApprovals(): Promise<void> {
  if (approvalsLoading.value) return;
  approvalsLoading.value = true;
  try {
    approvals.value = (await api.approvalsList()).items;
    approvalUpdated.value = new Date().toLocaleTimeString();
    approvalError.value = "";
  } catch (e) {
    approvalError.value = errText(e);
  } finally {
    approvalsLoading.value = false;
  }
}

/** 收件箱只展示待处理项（服务端 pending 在前、deadline 升序） */
const pendingApprovals = computed(() => approvals.value.filter((a) => a.status === "pending"));

function approvalWorkflowName(a: ApprovalItem): string {
  return workflowNames.value.get(a.workflow_id) ?? a.workflow_id;
}

// 一次性加载 + 手动刷新；断线期间错过的事件由重连回调补齐，无需常驻轮询
const offReconnect = client.onReconnect(() => {
  void refresh();
});

// 审批是人工等待面：低频轮询（页面不可见暂停，恢复时立即补拉）
usePolling(refreshApprovals, 60_000);

onMounted(() => {
  void refresh();
});

onUnmounted(() => {
  offReconnect();
});
</script>

<template>
  <div v-if="!loaded" class="page text-muted-foreground" role="status">加载中…</div>
  <div v-else-if="firstRun && !approvalError && !pendingApprovals.length" class="page flex">
    <Card class="m-auto w-full max-w-xl py-10 text-center shadow-none">
      <CardHeader class="gap-3">
        <CardTitle class="text-2xl">运行第一个工作流</CardTitle>
        <CardDescription>试算一笔订单，3 件商品，每件 12 元。无需密钥或外部服务。</CardDescription>
      </CardHeader>
      <CardContent class="space-y-7">
        <ol class="flex items-center justify-center gap-3 text-sm sm:gap-6">
          <li><ShoppingBag />接收订单</li>
          <li aria-hidden="true" class="text-muted-foreground"><ChevronRight /></li>
          <li><Calculator />单价 × 数量</li>
          <li aria-hidden="true" class="text-muted-foreground"><ChevronRight /></li>
          <li><ReceiptText />输出金额</li>
        </ol>
        <div class="flex flex-wrap items-center justify-center gap-5">
          <AppButton variant="primary" class="h-10 px-5" :disabled="starting" @click="runExample">
            <Play />{{ starting ? "正在启动…" : "运行示例" }}
          </AppButton>
          <RouterLink class="link first-run-cta" to="/workflows">新建或导入工作流</RouterLink>
        </div>
        <p class="text-muted-foreground text-sm">运行后会打开详情。示例会保存并发布，之后可以编辑或删除。</p>
      </CardContent>
    </Card>
  </div>
  <BasicPage v-else class="space-y-4" title="仪表盘" description="工作流、运行和待审批的当前状态。">
    <template #actions>
      <span v-if="updated" class="muted">上次同步 {{ updated }}</span>
      <AppButton :disabled="refreshing" @click="refresh()">{{refreshing ? "刷新中…" : "刷新"}}</AppButton>
    </template>

    <div v-if="error" role="alert" class="error-banner">
      <span>
        加载失败：{{ error }}
        <template v-if="hasData">· 当前显示上一次成功刷新的数据</template>
      </span>
      <AppButton @click="refresh()">重试</AppButton>
    </div>

    <div v-if="hasData" class="cards grid gap-3 grid-cols-2 lg:grid-cols-4">
      <Card class="gap-2 py-4 shadow-sm">
        <CardHeader class="flex flex-row items-center justify-between space-y-0 px-6 pb-0">
          <CardTitle class="text-sm font-medium">工作流</CardTitle>
          <Workflow class="text-muted-foreground size-4" />
        </CardHeader>
        <CardContent class="px-6">
          <div class="text-2xl font-bold tabular-nums">{{ editor.workflows.length }}</div>
          <p class="text-muted-foreground text-xs">已保存的流程定义</p>
        </CardContent>
      </Card>
      <Card class="gap-2 py-4 shadow-sm">
        <CardHeader class="flex flex-row items-center justify-between space-y-0 px-6 pb-0">
          <CardTitle class="text-sm font-medium">运行总数</CardTitle>
          <ListTree class="text-muted-foreground size-4" />
        </CardHeader>
        <CardContent class="px-6">
          <div class="text-2xl font-bold tabular-nums">{{ summary.total }}</div>
          <p class="text-muted-foreground text-xs">全部运行次数</p>
        </CardContent>
      </Card>
      <Card class="gap-2 py-4 shadow-sm">
        <CardHeader class="flex flex-row items-center justify-between space-y-0 px-6 pb-0">
          <CardTitle class="text-sm font-medium">成功率</CardTitle>
          <CircleCheck class="text-muted-foreground size-4" />
        </CardHeader>
        <CardContent class="px-6">
          <div class="text-2xl font-bold tabular-nums text-[var(--ok)]">{{ fmtRate(summary.successRate) }}</div>
          <p class="text-muted-foreground text-xs">成功 / 已结束</p>
        </CardContent>
      </Card>
      <Card class="gap-2 py-4 shadow-sm">
        <CardHeader class="flex flex-row items-center justify-between space-y-0 px-6 pb-0">
          <CardTitle class="text-sm font-medium">进行中</CardTitle>
          <Activity class="text-muted-foreground size-4" />
        </CardHeader>
        <CardContent class="px-6">
          <div class="text-2xl font-bold tabular-nums text-[var(--run)]">{{ summary.active }}</div>
          <p class="capacity text-muted-foreground text-xs" :class="{ warn: capacity.warn }" :title="capacityTitle">
            同时运行 {{ capacity.active }} / {{ RUN_CAP }}
          </p>
        </CardContent>
      </Card>
    </div>

    <div class="overview">
      <Card class="gap-3 p-5">
        <div class="flex flex-wrap justify-between gap-2">
          <CardTitle>运行趋势</CardTitle>
          <span class="muted">最近 24 个小时段 · 含当前小时</span>
        </div>
        <template v-if="peak">
          <div class="bars" role="group" aria-label="每小时启动次数">
            <div
v-for="([time,count],index) in hours" :key="time" tabindex="0"
              :aria-label="fmtTime(time)+' 起 '+count+' 次'" :style="{ '--height': count/peak*100+'%' }">
              <span>{{ hourLabel(time) }} · {{count}} 次</span>
              <small v-if="index%6===0 || index===hours.length-1">{{ hourLabel(time) }}</small>
            </div>
          </div>
        </template>
        <p v-else class="muted">{{ hours.length ? "最近 24 个小时段没有运行" : "暂无小时统计" }}</p>
      </Card>
      <Card class="gap-2 p-5">
        <CardTitle>待处理</CardTitle>
        <RouterLink to="/runs?status=failed" class="attention">
          <CircleX class="text-destructive"/>运行失败 · 累计<b>{{hasData ? (stats.by_status.failed ?? 0) : "—"}}</b><ChevronRight/>
        </RouterLink>
        <AppButton class="attention" variant="ghost" :disabled="!pendingApprovals.length || !!approvalError" @click="inbox?.focus()">
          <Clock3 class="text-[var(--warn)]"/>等待审批<b>{{approvalUpdated && !approvalError ? pendingApprovals.length : "—"}}</b><ChevronRight/>
        </AppButton>
        <p v-if="approvalError" role="alert" class="text-destructive">审批同步失败 · {{approvalError}}
          <AppButton variant="link" :disabled="approvalsLoading" @click="refreshApprovals">重试</AppButton>
        </p>
      </Card>
    </div>
    <section v-if="pendingApprovals.length > 0" ref="inbox" tabindex="-1" class="section">
      <div class="approval-head-row">
        <h3>待审批（{{ pendingApprovals.length }}）</h3>
        <AppButton :disabled="approvalsLoading" @click="refreshApprovals()">
          {{ approvalsLoading ? "刷新中…" : "刷新" }}
        </AppButton>
      </div>
      <div v-if="approvalError" class="muted">上次同步 {{ approvalUpdated }}，请刷新后操作。</div>
      <div v-else class="approval-cards">
        <div
          v-for="a in pendingApprovals"
          :key="`${a.run_id}:${a.operation_id}`"
          class="approval-inbox-card"
        >
          <div class="approval-inbox-meta">
            <RouterLink class="link mono" :to="`/runs/${a.run_id}`" :title="a.run_id">
              run {{ a.run_id.slice(0, 8) }}…
            </RouterLink>
            <RouterLink class="link" :to="`/workflows/${a.workflow_id}`">
              {{ approvalWorkflowName(a) }}
            </RouterLink>
            <span class="muted">v{{ a.workflow_version }} · {{ a.node_id }}</span>
          </div>
          <p class="approval-inbox-summary mono" :title="approvalSummary(a.specs)">
            {{ approvalSummary(a.specs) }}
          </p>
          <ApprovalCard :item="a" @resolved="refreshApprovals()" />
        </div>
      </div>
    </section>

    <Card class="gap-4 py-4 shadow-sm">
      <CardHeader class="px-6">
        <div class="flex justify-between"><CardTitle>最近运行</CardTitle>
          <RouterLink class="link" :to="status ? '/runs?status='+status : '/runs'">全部记录 →</RouterLink></div>
        <CardDescription>仅筛选最近 10 次运行。</CardDescription>
        <div class="flex flex-wrap gap-1">
          <AppButton
v-for="opt in RUN_STATUS_OPTIONS" :key="opt.value" variant="ghost"
            :aria-pressed="status===opt.value" @click="status=opt.value">{{ opt.label }}</AppButton>
        </div>
      </CardHeader>
      <CardContent class="px-0">
        <div class="table-shell mx-6 recent">
          <table class="data-table">
            <thead>
              <tr>
                <th>工作流</th>
                <th>状态</th>
                <th>来源</th><th>开始时间</th><th>耗时</th><th>Run</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="r in recent" :key="r.id">
                <td class="wf-cell">
                  <RunPreview :run="r" :name="workflowNames.get(r.workflow_id) ?? r.workflow_id" />
                  <span class="muted">v{{ r.workflow_version }}</span>
                </td>
                <td>
                  <span class="badge" :class="runBadgeClass(r.status)">
                    {{ runStatusLabel(r.status) }}
                  </span>
                </td>
                <td>{{ sourceLabel(r.source) }}</td>
                <td :title="r.started_at">{{ fmtTime(r.started_at) }}</td>
                <td>{{ runDuration(r.started_at,r.ended_at) }}</td>
                <td>
                  <button type="button" class="copy-id" :title="r.id" @click="copyRunId(r.id)">
                    {{ r.id.slice(0, 8) }}…
                  </button>
                </td>
                <td class="actions">
                  <RouterLink class="link" :to="`/runs/${r.id}`">详情</RouterLink>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-if="!error && !recent.length" class="wf-empty px-6">{{status ? "最近记录中没有匹配项" : "暂无运行记录"}}</p>
      </CardContent>
    </Card>

    <Card class="gap-4 py-4 shadow-sm">
      <CardHeader class="px-6">
        <CardTitle>按工作流成功率</CardTitle>
        <CardDescription>按工作流汇总，不按最近窗口。</CardDescription>
      </CardHeader>
      <CardContent class="px-0">
        <div class="table-shell mx-6">
          <table class="data-table">
            <thead>
              <tr>
                <th>工作流</th>
                <th>运行数</th>
                <th>成功数</th>
                <th>成功率</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="r in rates" :key="r.workflowId">
                <td>
                  <RouterLink class="link" :to="`/workflows/${r.workflowId}`">
                    {{ workflowName(r) }}
                  </RouterLink>
                </td>
                <td>{{ r.total }}</td>
                <td>{{ r.succeeded }}</td>
                <td>{{ fmtRate(r.successRate) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-if="!error && rates.length === 0" class="wf-empty px-6">暂无数据</p>
      </CardContent>
    </Card>
  </BasicPage>
</template>

<style scoped>
.overview {display:grid; grid-template-columns:1.8fr minmax(270px,1fr);gap:16px;}
.overview > * {min-width:0}
.attention { display:flex; align-items:center; gap:10px; height:auto; padding:12px 4px; color:var(--text); font-size:14px; }
.attention b {margin-left:auto; font-size:18px}
.attention svg {width:18px; height:18px}
.attention:hover, button[aria-pressed=true] { background:var(--sidebar-accent); color:var(--signal); }
.bars { display:flex; gap:1%; height:94px; margin:12px 0 20px; background:repeating-linear-gradient(to top,var(--border) 0 1px, transparent 1px 33.33%) }
.bars > div {flex:1;display:flex; position:relative; align-items:end}
.bars > div::before {content:"";width:100%;height:var(--height);border-radius:4px 4px 0 0;background:color-mix(in srgb,var(--primary) 76%,var(--card))}
.bars > div:is(:focus,:hover)::before {background:var(--signal)}
.bars span {display:none;position:absolute;bottom:100%;white-space:nowrap;background:var(--text);color:var(--card);padding:4px 8px;border-radius:6px;z-index:1}
.bars > div:is(:focus,:hover) span {display:block}
.bars small {position:absolute;top:105%;color:var(--text2);font-size:12px}
.bars > div:nth-last-child(-n+10) span,.bars > div:last-child small {right:0}
@container (max-width: 760px) {
  .cards [data-slot=card] {padding-block:10px;gap:2px;box-shadow:none}
  .cards :is([data-slot=card-header],[data-slot=card-content]) { padding-inline:12px; }
  .cards [data-slot=card-content] > div { font-size:20px; line-height:1.35; }
  .overview {grid-template-columns:minmax(0,1fr)}
  .overview > [data-slot=card] {padding:14px;gap:4px}
  .attention {padding-block:6px}
  .bars > div:nth-child(19) small {display:none}
  .recent {margin-inline:10px}
}

ol li:not([aria-hidden]) svg {
  margin: 0 auto 0.6rem;
  color: var(--signal);
}

.first-run-cta {
  font-weight: 600;
}

/* 待审批收件箱：窄卡纵排（审批卡自带操作区，横排会挤） */
.approval-head-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
}

.approval-head-row h3 {
  margin: 0;
}

.approval-cards {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.approval-inbox-card {
  padding: 10px 12px;
  border: 1px solid var(--signal);
  border-radius: var(--radius);
  background: color-mix(in srgb, var(--signal) 8%, var(--surface));
}

.approval-inbox-meta {
  display: flex;
  align-items: baseline;
  gap: 10px;
  flex-wrap: wrap;
  font-size: 12px;
}

.approval-inbox-summary {
  margin: 4px 0 6px;
  font-size: 11px;
  color: var(--text2);
  overflow-wrap: anywhere;
  overflow: hidden;
  text-overflow: ellipsis;
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
}

/* 容量口径小字：≥80% 用 warn 色提示接近平台上限 */
.capacity {
  margin: 0 0 20px;
  font-size: 12px;
  color: var(--text3);
}

.capacity.warn {
  color: var(--warn);
}

/* 名称缺失时回退渲染 36 字符 workflow_id，允许折行避免撑破表格 */
.wf-cell {
  overflow-wrap: anywhere;
}
</style>

