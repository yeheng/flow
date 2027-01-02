<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import * as api from "../api/flow";
import { errText } from "../rpc/client";
import {
  confirmDiscardIfDirty,
  editor,
  ensureNodeTypes,
  refreshWorkflows,
  selectWorkflow,
} from "../state/editor";
import { staleGuard } from "../state/stale";
import { confirmDialog } from "../state/modal";
import { fmtTime } from "../state/time";
import { toast } from "../state/toast";
import { copyWithToast } from "../state/clipboard";
import { diffDefinitions, edgeId, isEmptyDiff, type DefinitionDiff } from "../state/diff";
import type { Definition, VersionMeta } from "../types";
import AppButton from "../components/AppButton.vue";
import DataTable from "../components/data-table/DataTable.vue";
import BasicPage from "../components/layout/BasicPage.vue";
import WorkflowSubnav from "../components/layout/WorkflowSubnav.vue";

const props = defineProps<{ workflowId: string }>();
const router = useRouter();

const versions = ref<VersionMeta[]>([]);
// workflow.versions 按版本号倒序，第一条已发布记录即当前正式版。
const publishedVersion = computed(() => versions.value.find((v) => v.status === "published")?.version ?? null);
const versionSearch = ref("");
const versionPage = ref(1);
const versionPageSize = 10;
const versionQuery = computed(() => versionSearch.value.trim().toLowerCase());
function statusLabel(item: VersionMeta) {
  return item.status === "published" ? "已发布" : "草稿";
}
const filteredVersions = computed(() =>
  versions.value.filter((item) => {
    if (!versionQuery.value) return true;
    if (versionQuery.value === "当前发布") return item.version === publishedVersion.value;
    return (
      `v${item.version}` === versionQuery.value ||
      String(item.version).includes(versionQuery.value) ||
      item.checksum.toLowerCase().includes(versionQuery.value) ||
      statusLabel(item).includes(versionQuery.value) ||
      item.status.toLowerCase().includes(versionQuery.value)
    );
  }),
);
const versionRows = computed(() =>
  filteredVersions.value.slice((versionPage.value - 1) * versionPageSize, versionPage.value * versionPageSize),
);
watch(versionQuery, () => {
  versionPage.value = 1;
});
/** 首次拉取完成前不展示空态，避免「暂无…」闪烁 */
const loaded = ref(false);
/** 拉取失败：错误条 + 重试，而不是把失败当「还没有保存过版本」 */
const error = ref("");
const compareA = ref<number | null>(null);
const compareB = ref<number | null>(null);
const comparePanel = ref<HTMLElement>();
function comparePublished(version: number) {
  compareA.value = publishedVersion.value;
  compareB.value = version;
  comparePanel.value?.focus();
}
const publishing = ref(false);
/** version → definition 缓存：diff 与发布共用，避免重复拉取 */
const defCache = new Map<string, Definition>();
const diff = ref<DefinitionDiff | null>(null);
const diffError = ref("");
const changeGroups = computed(() => {
  if (!diff.value) return [];
  const groups = diff.value.nodesChanged.map(({ id, changes }) => ({ title: `节点「${id}」`, changes }));
  if (diff.value.workflowChanges.length)
    groups.unshift({ title: "工作流设置", changes: diff.value.workflowChanges });
  return groups;
});
let diffGen = 0;
const scope = staleGuard();
const loads = staleGuard();

const workflowName = computed(
  () => editor.workflows.find((w) => w.workflow_id === props.workflowId)?.name ?? "",
);

async function load(): Promise<void> {
  const workflowId = props.workflowId;
  const token = loads.begin();
  try {
    const result = await api.listVersions(workflowId);
    if (loads.stale(token)) return;
    versions.value = result;
    error.value = "";
  } catch (e) {
    if (loads.stale(token)) return;
    error.value = errText(e);
    loaded.value = true;
    return;
  }
  loaded.value = true;
  // 草稿默认对照正式版，便于发布前一次看清多次保存的累积变更。
  compareB.value = versions.value[0]?.version ?? null;
  compareA.value = publishedVersion.value && publishedVersion.value !== compareB.value
    ? publishedVersion.value
    : versions.value[1]?.version ?? null;
}

async function definitionOf(version: number, workflowId = props.workflowId): Promise<Definition> {
  const key = `${workflowId}@${version}`;
  const token = scope.mark();
  const cached = defCache.get(key);
  if (cached) return cached;
  const w = await api.getWorkflow(workflowId, version);
  if (!scope.stale(token)) defCache.set(key, w.definition);
  return w.definition;
}

async function recomputeDiff(): Promise<void> {
  const gen = ++diffGen;
  const workflowId = props.workflowId;
  const a = compareA.value;
  const b = compareB.value;
  // 先清空旧 diff：切换版本期间不展示过期对比结果
  diff.value = null;
  diffError.value = "";
  if (a === null || b === null || a === b) return;
  try {
    const [defA, defB] = await Promise.all([
      definitionOf(a, workflowId),
      definitionOf(b, workflowId),
    ]);
    if (gen !== diffGen) return;
    diff.value = diffDefinitions(defA, defB);
  } catch (e) {
    if (gen === diffGen) diffError.value = errText(e);
  }
}

watch([compareA, compareB], () => void recomputeDiff());

onMounted(async () => {
  if (editor.workflows.length === 0) void refreshWorkflows();
  await load();
});

// RouterView 无 key：跨工作流前进/后退复用实例，参数变化时重置对比态并按新 id 重拉
watch(
  () => props.workflowId,
  (id, prev) => {
    if (!id || id === prev) return;
    scope.invalidate();
    loads.invalidate();
    diffGen++;
    publishing.value = false;
    versionSearch.value = "";
    versionPage.value = 1;
    versions.value = [];
    error.value = "";
    loaded.value = false;
    compareA.value = null;
    compareB.value = null;
    diff.value = null;
    defCache.clear();
    void load();
  },
);

onUnmounted(() => {
  scope.invalidate();
  loads.invalidate();
  diffGen++;
});

/** 把该版本定义载入编辑器作为编辑基础；保存时走正常 workflow.update 生成新版本 */
async function loadToEditor(version: number): Promise<void> {
  const workflowId = props.workflowId;
  const token = scope.mark();
  if (!(await confirmDiscardIfDirty())) return;
  if (scope.stale(token) || !(await ensureNodeTypes()) || scope.stale(token)) return;
  // selectWorkflow 失败时返回 false：不能带着旧画布跳进编辑器
  if (!(await selectWorkflow(workflowId, version)) || scope.stale(token)) return;
  void router.push(`/workflows/${workflowId}`);
}

/**
 * 回滚语义（已核实后端）：publish 只给目标版本行置 published，
 * latest_published 恒取 MAX(version)，指针无法回拨。
 * 因此「发布旧版」= 复制旧版定义为新草稿 → 发布新版本。
 */
async function publishFromVersion(version: number): Promise<void> {
  if (publishing.value || version === publishedVersion.value) return;
  const workflowId = props.workflowId;
  const token = scope.mark();
  publishing.value = true;
  try {
    const message = version === versions.value[0]?.version
      ? `确认将草稿 v${version} 发布为正式版？`
      : `确认以 v${version} 的内容发布新版本？历史版本会保留。`;
    if (!(await confirmDialog(message)) || scope.stale(token)) return;
    const def = await definitionOf(version, workflowId);
    if (scope.stale(token)) return;
    const newVersion = await api.updateWorkflow(workflowId, def);
    await api.publishWorkflow(workflowId, newVersion);
    void refreshWorkflows();
    if (scope.stale(token)) return;
    toast.success(newVersion === version ? `已发布 v${version}` : `已发布 v${newVersion}（内容同 v${version}）`);
    versionSearch.value = "";
    versionPage.value = 1;
    await load();
  } catch (e) {
    if (!scope.stale(token)) toast.error(errText(e));
  } finally {
    if (!scope.stale(token)) publishing.value = false;
  }
}

const fieldLabels = new Map([
  ["permissions", "权限"],
  ["runs_on", "执行代理"],
  ["semantics", "执行语义"],
  ["input_schema", "输入约束"],
  ["output_schema", "输出约束"],
  ["type", "节点类型"],
  ["name", "节点名称"],
]);

function fmtVal(v: unknown): string {
  if (v === undefined) return "（未设置）";
  return JSON.stringify(v, null, 2);
}

function fmtEdge(e: { from: string; to: string; port?: string }): string {
  return `${e.from} → ${e.to}${e.port ? `（${e.port}）` : ""}`;
}

async function copyChecksum(checksum: string): Promise<void> {
  await copyWithToast(checksum, "校验和");
}
</script>

<template>
  <BasicPage>
    <template #title>
      <h2>
        版本历史
        <span class="muted">{{ workflowName || workflowId }}</span>
      </h2>
    </template>
    <template #actions>
      <WorkflowSubnav :workflow-id="workflowId" />
    </template>

    <DataTable
      v-model:search="versionSearch"
      v-model:page="versionPage"
      search-label="搜索版本"
      search-placeholder="搜索版本号、状态或校验和"
      :error="error && '加载版本失败：' + error"
      :loading="!loaded"
      :empty-text="versionQuery ? '没有匹配的版本' : '该工作流还没有保存过版本'"
      :page-size="versionPageSize"
      :total="filteredVersions.length"
      @retry="load()"
    >
      <template #head>
        <tr>
          <th>版本</th>
          <th>状态</th>
          <th>校验和</th>
          <th>创建时间</th>
          <th>操作</th>
        </tr>
      </template>
        <tr
          v-for="v in versionRows"
          :key="v.version"
          :class="{ 'row-published': v.version === publishedVersion }"
        >
          <td class="mono">
            v{{ v.version }}
            <span v-if="v.version === publishedVersion" class="published">（当前发布）</span>
          </td>
          <td>
            <span class="badge" :class="v.status === 'published' ? 'run-succeeded' : ''">
              {{ statusLabel(v) }}
            </span>
          </td>
          <td class="mono muted">
            <button
              type="button"
              class="copy-id"
              :title="v.checksum"
              @click="copyChecksum(v.checksum)"
            >
              {{ v.checksum.slice(0, 12) }}
            </button>
          </td>
          <td :title="v.created_at">{{ fmtTime(v.created_at) }}</td>
          <td class="actions">
            <AppButton v-if="publishedVersion && publishedVersion !== v.version" variant="link" @click="comparePublished(v.version)">与发布版比较</AppButton>
            <AppButton variant="link" @click="loadToEditor(v.version)">加载到编辑器</AppButton>
            <AppButton v-if="v.version !== publishedVersion" variant="link" :disabled="publishing" @click="publishFromVersion(v.version)">
              以此版本发布
            </AppButton>
          </td>
        </tr>
    </DataTable>

    <div v-if="versions.length > 1" ref="comparePanel" tabindex="-1" class="diff-section">
      <h3>版本对比</h3>
      <div class="diff-selectors">
        <label>
          基线版本
          <select v-model.number="compareA">
            <option v-for="v in versions" :key="v.version" :value="v.version">
              v{{ v.version }}
            </option>
          </select>
        </label>
        <span class="muted">→</span>
        <label>
          对比版本
          <select v-model.number="compareB">
            <option v-for="v in versions" :key="v.version" :value="v.version">
              v{{ v.version }}
            </option>
          </select>
        </label>
      </div>

      <div v-if="diffError" role="alert" class="error-banner">
        <span>加载版本对比失败：{{ diffError }}</span>
        <AppButton @click="recomputeDiff()">重试</AppButton>
      </div>
      <p v-else-if="compareA === compareB" class="wf-empty">请选择两个不同的版本</p>
      <template v-else-if="diff">
        <p v-if="isEmptyDiff(diff)" class="wf-empty">两个版本内容一致（位置变化不算变更）</p>
        <template v-else>
          <div v-if="diff.nodesAdded.length" class="diff-group">
            <h4 class="diff-added">新增节点（{{ diff.nodesAdded.length }}）</h4>
            <div v-for="id in diff.nodesAdded" :key="id" class="diff-item mono">+ {{ id }}</div>
          </div>
          <div v-if="diff.nodesRemoved.length" class="diff-group">
            <h4 class="diff-removed">删除节点（{{ diff.nodesRemoved.length }}）</h4>
            <div v-for="id in diff.nodesRemoved" :key="id" class="diff-item mono">− {{ id }}</div>
          </div>
          <div v-for="group in changeGroups" :key="group.title" class="diff-node">
            <h4>{{ group.title }}</h4>
            <div v-for="c in group.changes" :key="c.field" class="diff-item">
              <strong>{{ fieldLabels.get(c.field) ?? c.field }}</strong>
              <div class="diff-value diff-removed mono">v{{ compareA }} − {{ fmtVal(c.from) }}</div>
              <div class="diff-value diff-added mono">v{{ compareB }} + {{ fmtVal(c.to) }}</div>
            </div>
          </div>
          <div v-if="diff.edgesAdded.length" class="diff-group">
            <h4 class="diff-added">新增边（{{ diff.edgesAdded.length }}）</h4>
            <div
              v-for="e in diff.edgesAdded"
              :key="edgeId(e)"
              class="diff-item mono"
            >
              + {{ fmtEdge(e) }}
            </div>
          </div>
          <div v-if="diff.edgesRemoved.length" class="diff-group">
            <h4 class="diff-removed">删除边（{{ diff.edgesRemoved.length }}）</h4>
            <div
              v-for="e in diff.edgesRemoved"
              :key="edgeId(e)"
              class="diff-item mono"
            >
              − {{ fmtEdge(e) }}
            </div>
          </div>
        </template>
      </template>
      <p v-else-if="compareA !== null && compareB !== null" class="wf-empty">对比加载中…</p>
    </div>
  </BasicPage>
</template>

<style scoped>
.row-published td {
  background: rgba(63, 185, 80, 0.06);
}

.diff-section {
  margin-top: 20px;
}

.diff-selectors {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 12px;
}

.diff-selectors label {
  display: flex;
  align-items: center;
  gap: 6px;
  color: var(--text2);
  font-size: 12px;
}

.diff-selectors select {
  width: auto;
}

.diff-group {
  margin-bottom: 14px;
}

.diff-section h4 {
  margin: 0 0 6px;
  font-size: 12px;
  font-weight: 600;
}

.diff-added {
  color: var(--ok);
}

.diff-removed {
  color: var(--danger);
}

.diff-node {
  margin-bottom: 8px;
  padding: 6px 8px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 6px;
}

.diff-item {
  padding: 2px 0;
  font-size: 12px;
  word-break: break-all;
}

.diff-value {
  white-space: pre-wrap;
  max-height: 16rem;
  overflow: auto;
}
</style>
