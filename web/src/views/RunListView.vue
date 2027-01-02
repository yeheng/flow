<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import * as api from "../api/flow";
import { errText } from "../rpc/client";
import { isResponseTooLarge } from "../rpc/errors";
import { editor, refreshWorkflows } from "../state/editor";
import { confirmDialog } from "../state/modal";
import {
  mergeRunPage,
  nextCursor,
  parseRunFilters,
  RUN_SOURCE_OPTIONS,
  RUN_STATUS_OPTIONS,
  serializeRunFilters,
} from "../state/run-list";
import { runBadgeClass, runStatusLabel, shortRunId, sourceLabel, TERMINAL_RUN_STATUSES } from "../state/labels";
import { regressionBaseline } from "../state/regression";
import { fmtTime, runDuration } from "../state/time";
import { staleGuard } from "../state/stale";
import { usePolling } from "../state/polling";
import { toast } from "../state/toast";
import RunIdButton from "../components/RunIdButton.vue";
import type { RunRecord } from "../types";
import AppButton from "../components/AppButton.vue";
import RunPreview from "../components/RunPreview.vue";
import BasicPage from "../components/layout/BasicPage.vue";
import WorkflowSubnav from "../components/layout/WorkflowSubnav.vue";
import DataTable from "../components/data-table/DataTable.vue";

/** 全局运行历史（/runs）与单工作流运行历史（/workflows/:id/runs）共用：后者传 workflowId 过滤 */
const props = defineProps<{ workflowId?: string }>();

const route = useRoute();
const router = useRouter();

const PAGE_SIZE = 50;
const runs = ref<RunRecord[]>([]);
/** 筛选随路由 query 持久化：后退/刷新/分享链接都能还原 */
const initialFilters = parseRunFilters(route.query);
const statusFilter = ref(initialFilters.status);
const sourceFilter = ref(initialFilters.source);
const search = ref(typeof route.query.q === "string" ? route.query.q : "");
const results = computed(() => {
  const q = search.value.trim().toLowerCase();
  if (!q) return runs.value;
  return runs.value.filter((r) =>
    q === `v${r.workflow_version}` ||
    [r.id, r.workflow_id, workflowNames.value.get(r.workflow_id)].some((s) => s?.toLowerCase().includes(q)),
  );
});
const hasMore = ref(false);
const loadingMore = ref(false);
/** 首次拉取完成前不展示空态。 */
const loaded = ref(false);
/** 刷新失败保留上次结果，使用表格的错误提示与重试。 */
const loadError = ref<string | null>(null);
/** 正在取消的 run id：只禁用对应行的取消按钮 */
const cancellingId = ref<string | null>(null);
/** 列表超出读取预算时改为手动刷新原始快照。 */
const degraded = ref(false);
/** 原始快照按键升序扫描，截断时可能缺少最新记录。 */
const degradedScanTruncated = ref(false);
/** 轮询在途守卫：断线重连等慢响应场景下请求不叠加 */
let refreshing = false;

const workflowNames = computed(() => new Map(editor.workflows.map((w) => [w.workflow_id, w.name])));

/** 状态/来源筛选词汇与 URL 往返：单一出处在 state/run-list */
const STATUS_OPTIONS = RUN_STATUS_OPTIONS;
const SOURCE_OPTIONS = RUN_SOURCE_OPTIONS;

/** 请求代际：筛选/工作流变化时作废在飞响应（staleGuard，全站同一份原语） */
const listStale = staleGuard();
/** 请求在途时又收到刷新：等它结束后按最新条件补拉一次，避免丢刷新 */
let pendingRefresh = false;

function resetAndRefresh(): void {
  listStale.invalidate();
  runs.value = [];
  hasMore.value = false;
  loadingMore.value = false;
  loaded.value = false;
  loadError.value = null;
  degraded.value = false;
  degradedScanTruncated.value = false;
  void refresh();
}

// 轮询让位给用户请求，慢请求期间不积压下一轮。
usePolling(() => {
  if (!refreshing && !degraded.value) void refresh();
}, 3000);

function loadMore(): void {
  loadingMore.value = true;
  void refresh();
}

async function refresh(): Promise<void> {
  if (refreshing) {
    pendingRefresh = true;
    return;
  }
  const gen = listStale.mark();
  const append = loadingMore.value && hasMore.value;
  const query = {
    workflowId: props.workflowId,
    status: statusFilter.value || undefined,
    source: sourceFilter.value || undefined,
  };
  const count = Math.max(PAGE_SIZE, runs.value.length);
  let switching = false;
  refreshing = true;
  try {
    if (!degraded.value) {
      // 按已加载范围替换，清除已不符合筛选的运行。每次最多 500 条，留一条探测下一页。
      const size = append ? PAGE_SIZE : count;
      const page: RunRecord[] = [];
      let cursor = append ? nextCursor(runs.value) : null;
      while (page.length < size) {
        const limit = Math.min(size - page.length, 499);
        const probe = await api.listRuns({
          ...query,
          summaryOnly: true,
          beforeRunId: cursor ?? undefined,
          limit: limit + 1,
        });
        if (listStale.stale(gen)) return;
        page.push(...probe.slice(0, limit));
        if (probe.length <= limit || page.length === size) {
          hasMore.value = probe.length > limit;
          break;
        }
        cursor = nextCursor(page);
      }
      runs.value = append ? mergeRunPage(runs.value, page) : page;
    } else {
      // 旧服务端的原始快照与产品列表排序不同，不能混用游标。
      const limit = append ? count + PAGE_SIZE : count;
      const lite = await api.listRunsLite({ ...query, limit });
      if (listStale.stale(gen)) return;
      runs.value = lite.runs;
      hasMore.value = lite.hasMore;
      degradedScanTruncated.value = !lite.scanned;
    }
    loadError.value = null;
  } catch (e) {
    if (listStale.stale(gen)) return;
    if (!degraded.value && isResponseTooLarge(e)) {
      degraded.value = true;
      switching = true;
      pendingRefresh = true;
      return;
    }
    if (append) toast.error(errText(e));
    else loadError.value = errText(e);
  } finally {
    refreshing = false;
    if (!listStale.stale(gen) && !switching) {
      loaded.value = true;
      if (append || !hasMore.value) loadingMore.value = false;
    }
    if (pendingRefresh) {
      pendingRefresh = false;
      void refresh();
    }
  }
}

async function onCancel(r: RunRecord): Promise<void> {
  if (cancellingId.value) return;
  if (!(await confirmDialog(`确定取消 run ${shortRunId(r.id)}？`, { danger: true }))) return;
  cancellingId.value = r.id;
  try {
    await api.runCancel(r.id);
    await refresh();
  } catch (e) {
    toast.error(errText(e));
  } finally {
    cancellingId.value = null;
  }
}

/** 筛选变化 → 同步路由 query（空值不入 URL），再回到第一页 */
function syncQuery(): void {
  const query = serializeRunFilters({ status: statusFilter.value, source: sourceFilter.value });
  if (search.value) query.q = search.value;
  const current = route.query;
  if ((current.q ?? "") !== search.value || (current.status ?? "") !== (query.status ?? "") || (current.source ?? "") !== (query.source ?? "")) {
    void router.replace({ query });
  }
}

watch(search, syncQuery);
watch([statusFilter, sourceFilter], () => {
  syncQuery();
  resetAndRefresh();
});

// 后退/前进改路由 query：同步回筛选（值未变不触发，避免与 onFiltersChanged 打乒乓）
watch(
  () => [route.query.status, route.query.source, route.query.q],
  ([status, source, q]) => {
    search.value = typeof q === "string" ? q : "";
    const next = parseRunFilters({ status, source });
    if (next.status !== statusFilter.value || next.source !== sourceFilter.value) {
      statusFilter.value = next.status;
      sourceFilter.value = next.source;
    }
  },
);

onMounted(() => {
  if (editor.workflows.length === 0) void refreshWorkflows();
  void refresh();
});
onUnmounted(() => {
  listStale.invalidate();
  pendingRefresh = false;
});

watch(() => props.workflowId, resetAndRefresh);
</script>

<template>
  <BasicPage class="run-page" description="按状态和来源查看运行。取消只对未结束的运行生效。">
    <template #title>
      <h2>
        运行记录
        <span v-if="workflowId" class="muted">{{ workflowNames.get(workflowId) ?? workflowId }}</span>
      </h2>
    </template>
    <template #actions>
      <WorkflowSubnav v-if="workflowId" :workflow-id="workflowId" />
    </template>
    <DataTable
      v-model:search="search"
      search-label="搜索已加载的运行"
      search-placeholder="搜索已加载的名称、ID 或版本号"
      :loading="!loaded && runs.length === 0"
      :error="loadError ? (runs.length ? '刷新失败，显示上次同步的记录 · ' : '加载运行记录失败：') + loadError : ''"
      :empty-text="search ? '已加载记录中无匹配项' : '暂无运行记录'"
      :total="results.length"
      @retry="refresh"
    >
      <template #filters>
        <select v-model="sourceFilter" class="status-filter" aria-label="来源筛选">
          <option v-for="o in SOURCE_OPTIONS" :key="o.value" :value="o.value">
            {{ o.label }}
          </option>
        </select>
        <select v-model="statusFilter" class="status-filter" aria-label="状态筛选">
          <option v-for="o in STATUS_OPTIONS" :key="o.value" :value="o.value">
            {{ o.label }}
          </option>
        </select>
      </template>
      <template #head>
        <tr>
          <th>{{ workflowId ? "版本" : "工作流" }}</th>
          <th>状态</th>
          <th>来源</th>
          <th>开始时间</th>
          <th>耗时</th>
          <th>Run</th><th>操作</th>
        </tr>
      </template>
        <tr v-for="r in results" :key="r.id">
          <td :class="{ 'wf-cell': !workflowId }">
            <RunPreview v-if="!workflowId" :run="r" :name="workflowNames.get(r.workflow_id) ?? r.workflow_id" />
            <span class="muted">v{{ r.workflow_version }}</span>
          </td>
          <td>
            <span class="badge" :class="runBadgeClass(r.status)">
              {{ runStatusLabel(r.status) }}
            </span>
          </td>
          <td>
            {{ sourceLabel(r.source) }}
            <RouterLink
              v-if="regressionBaseline(r.source_detail)"
              class="link run-regression-tag"
              :to="`/runs/${regressionBaseline(r.source_detail)}`"
              title="回归自该基线 run"
            >
              回归
            </RouterLink>
          </td>
          <td :title="r.started_at">{{ fmtTime(r.started_at) }}</td>
          <td>{{ runDuration(r.started_at, r.ended_at) }}</td>
          <td>
            <RunIdButton :id="r.id" />
          </td>
          <td class="actions">
            <RouterLink class="link" :to="`/runs/${r.id}`">详情</RouterLink>
            <!-- 非终态即可取消（含挂起等续跑的 awaiting_resume；服务端对终态 no-op） -->
            <AppButton
              v-if="!TERMINAL_RUN_STATUSES.has(r.status)"
              variant="link-danger"
              :disabled="cancellingId === r.id"
              @click="onCancel(r)"
            >
              取消
            </AppButton>
          </td>
        </tr>
      <template #footer>
        <p v-if="degraded" class="degraded-hint">
          列表含超大值，已降级为原始快照扫描（手动刷新；单次最多扫描 8192 条）。
          <AppButton variant="link" @click="refresh">刷新</AppButton>
          <template v-if="degradedScanTruncated"> · 扫描被截断，可能缺少最新记录</template>
        </p>
        <div v-if="hasMore" class="load-more">
          <AppButton :disabled="loadingMore" @click="loadMore">{{ loadingMore ? "加载中…" : "加载更多" }}</AppButton>
        </div>
      </template>
    </DataTable>
  </BasicPage>
</template>

<style scoped>
.header-tools {
  display: flex;
  align-items: center;
  gap: 12px;
}

.status-filter {
  width: auto;
}

.load-more {
  margin-top: 12px;
  display: flex;
  justify-content: center;
}

.run-regression-tag {
  margin-left: 6px;
  font-size: 11px;
}

.degraded-hint {
  margin: 8px 0 0;
  padding: 6px 10px;
  border: 1px solid var(--warn);
  border-radius: 6px;
  color: var(--warn);
  font-size: 12px;
}

/* 名称缺失时回退渲染 36 字符 workflow_id，允许折行避免撑破表格 */
.wf-cell {
  overflow-wrap: anywhere;
}
</style>
