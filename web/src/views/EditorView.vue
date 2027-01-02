<script setup lang="ts">
import { nextTick, computed, onMounted, onUnmounted, ref, watch } from "vue";
import { onBeforeRouteLeave, onBeforeRouteUpdate, useRoute, useRouter } from "vue-router";
import {
  autoLayout,
  clearCanvas,
  copySelection,
  deleteSelection,
  dirty,
  editor,
  ensureNodeTypes,
  ensureSavedRevision,
  ensureSecrets,
  latestVersion,
  pasteClipboard,
  publish,
  publishing,
  refreshWorkflows,
  save,
  saving,
  selectWorkflow,
  validateForSave,
  validationErrors,
  validationUi,
} from "../state/editor";
import { history, redo, undo } from "../state/history";
import { confirmDialog, promptDialog } from "../state/modal";
import { cancelRunStart, monitor, startRun, reconnectRun, pendingReceipt, acknowledgeReceipt } from "../state/monitor";
import { openOverlay, topOverlay } from "../state/overlays";
import { saveWorkflowAsNodeTemplate } from "../state/templates";
import { useDrafts } from "../state/drafts";
import { selectedEnvironment } from "../state/environments";
import { toast } from "../state/toast";
import { SIDE_EFFECT_NODE_TYPES } from "../state/capabilities";
import { clearPins } from "../state/pinned-data";
import RegressionPanel from "../components/RegressionPanel.vue";
import AppButton from "../components/AppButton.vue";
import NavUser from "../components/layout/NavUser.vue";
import WorkflowSubnav from "../components/layout/WorkflowSubnav.vue";
import { SidebarTrigger } from "@/components/ui/sidebar";
import { Braces, Sparkles, Play, Undo2, Redo2, Blocks } from "@lucide/vue";
import WorkflowAssistant from "../components/WorkflowAssistant.vue";
import { applyDefinition, canvasSource } from "../state/apply-definition";
import RawWorkflowEditor from "../components/RawWorkflowEditor.vue";
import CanvasPermissionsModal from "../components/CanvasPermissionsModal.vue";
import type { ValidationError } from "../state/validation";
import NodePalette from "../components/NodePalette.vue";
import FlowCanvas from "../components/FlowCanvas.vue";
import ParamsModal from "../components/ParamsModal.vue";
import BusinessNodeDialog from "../components/BusinessNodeDialog.vue";
import ResizeHandle from "../components/ResizeHandle.vue";
import RunPanel from "../components/RunPanel.vue";
import { usePanelResize } from "../state/panel-resize";

const chatOpen = ref(false);
const rawMode = ref(false);
const { rawDraft, status: draftStatus, recovery, forget, take, leaveWorkflow } = useDrafts();
const rawPending = computed(() => rawDraft.value !== null);
const rawEditor = ref<InstanceType<typeof RawWorkflowEditor> | null>(null);
const canvas = ref<InstanceType<typeof FlowCanvas> | null>(null);
const applyingDraft = ref(false);
let disposed = false;
onUnmounted(() => {
  disposed = true;
});
watch(
  () => editor.workflowId,
  () => {
    rawDraft.value = null;
    chatOpen.value = false;
  },
);
function assistantSource() {
  return rawDraft.value ?? canvasSource();
}
async function recover() {
  const draft = recovery.value[0];
  if (!draft || dirty.value || rawPending.value) return;
  rawMode.value = true;
  await nextTick();
  if (!rawEditor.value || recovery.value[0] !== draft || dirty.value || rawPending.value) return;
  rawEditor.value.replaceDraft(draft.source);
  await take(draft);
}
async function discardRecovery() {
  const draft = recovery.value[0];
  if (draft && (await confirmDialog("永久删除这份本地草稿？", { danger: true })))
    await forget(draft);
}
async function acceptSuggestion(base: string, next: string) {
  if (applyingDraft.value || saving.value || publishing.value)
    throw new Error("请等待当前操作完成");
  if (base !== assistantSource()) throw new Error("工作流已更改，请让助手基于最新内容重新生成。");
  if (rawMode.value) {
    if (!rawEditor.value) throw new Error("编辑器尚未就绪");
    rawEditor.value.replaceDraft(next);
    toast.success("已更新 JSON 草稿，请校验并应用");
    return;
  }
  applyingDraft.value = true;
  try {
    await applyDefinition(next, () => !disposed && !rawMode.value && base === canvasSource());
    toast.success("已更新画布，可撤销。保存后才会写入工作流。");
  } finally {
    applyingDraft.value = false;
  }
}
async function applyRawDraft(): Promise<boolean> {
  if (applyingDraft.value) return false;
  if (!rawPending.value) return true;
  applyingDraft.value = true;
  try {
    return (await rawEditor.value?.apply()) === true;
  } finally {
    applyingDraft.value = false;
  }
}

const needsSave = computed(() => rawPending.value || dirty.value || !editor.version);
const oldVersion = computed(() => editor.version > 0 && editor.version < latestVersion.value);
const previewNeeded = computed(() => needsSave.value || editor.version !== editor.publishedVersion);
const runLabel = computed(() => {
  if (needsSave.value) return "试运行";
  return `${previewNeeded.value ? "试运行" : "运行"} v${editor.version}`;
});
const runHint = computed(() => {
  if (needsSave.value) return "保存并试运行，不改变正式版本";
  return previewNeeded.value ? "仅试运行，不改变正式版本" : `运行当前发布版本 v${editor.version}`;
});

async function saveEditor(action: () => Promise<unknown> = save): Promise<void> {
  if (saving.value || publishing.value) return;
  if (!(await applyRawDraft())) return;
  if (action === save && !needsSave.value && !oldVersion.value) {
    toast.info(`v${editor.version} 已保存`);
    return;
  }
  await action();
}

onUnmounted(clearPins);
watch([()=>editor.workflowId,selectedEnvironment],clearPins,{flush:"sync"});
const regressionRevision=ref<{workflowId:string;version:number}|null>(null);
async function simulateCanvas(){
 const id=editor.workflowId;
 if(!ready.value || !await applyRawDraft() || id!==editor.workflowId)return;
 const revision=await ensureSavedRevision();
 if(revision && ready.value && id===editor.workflowId && revision.workflowId===id) regressionRevision.value=revision;
}
watch(()=>editor.workflowId,()=>{regressionRevision.value=null});
async function runCanvas() {
  if (!ready.value || monitor.starting || pendingReceipt.value) return;
  if (!previewNeeded.value) return startRun();
  if (!rawPending.value && needsSave.value && !validateForSave()) return;
  const id = editor.workflowId;
  const action = needsSave.value ? "保存并试运行" : runLabel.value;
  if (!(await confirmDialog(
    `${action}？不会更改正式发布版本。脚本、文件写入和网络请求会真实执行。`,
    { confirmText: action },
  ))) return;
  if (!ready.value || editor.workflowId !== id || !(await applyRawDraft())) return;
  if (needsSave.value && !(await save())) return;
  if (ready.value && editor.workflowId === id && !needsSave.value) await startRun(true);
}

async function setRawMode(next: boolean): Promise<void> {
  if (next === rawMode.value || !(await applyRawDraft())) return;
  rawMode.value = next;
}
const route = useRoute();
const router = useRouter();
const diagnoseRun = computed(() =>
  route.params.id === editor.workflowId && typeof route.query.diagnose === "string"
    ? route.query.diagnose
    : null,
);
watch(
  diagnoseRun,
  (id) => {
    if (id) chatOpen.value = true;
  },
  { immediate: true },
);

const PALETTE_KEY = "flow.palette-collapsed";
const toolsExpanded = ref(false);
const editorEl = ref<HTMLElement>();
const compact = ref(window.innerWidth <= 760);
const paletteCollapsed = ref(compact.value || localStorage.getItem(PALETTE_KEY) === "1");
let layoutObserver: ResizeObserver | undefined;
onMounted(() => {
  if (!editorEl.value || typeof ResizeObserver === "undefined") return;
  layoutObserver = new ResizeObserver(([entry]) => {
    if (!entry) return;
    const narrow = entry.contentRect.width <= 760;
    if (narrow === compact.value) return;
    compact.value = narrow;
    paletteCollapsed.value = narrow || localStorage.getItem(PALETTE_KEY) === "1";
  });
  layoutObserver.observe(editorEl.value);
});
onUnmounted(() => layoutObserver?.disconnect());
function togglePalette(): void {
  paletteCollapsed.value = !paletteCollapsed.value;
  if (!compact.value) localStorage.setItem(PALETTE_KEY, paletteCollapsed.value ? "1" : "0");
}

// 抽屉开合不持久化（与节点面板不同）：手动收起后保持收起，直到下一次 run 启动自动展开
const runDrawerOpen = ref(!!monitor.runId);
watch(
  () => monitor.runId,
  (id) => {
    if (id) runDrawerOpen.value = true;
  },
);

// ---- 控制台布局：footer（底部）/ sidebar（右侧栏）两模式，尺寸分模式持久化 ----
type ConsoleMode = "footer" | "sidebar";
const CONSOLE_MODE_KEY = "flow.console-mode";

const consoleMode = ref<ConsoleMode>(
  localStorage.getItem(CONSOLE_MODE_KEY) === "sidebar" ? "sidebar" : "footer",
);

function toggleConsoleMode(): void {
  consoleMode.value = consoleMode.value === "footer" ? "sidebar" : "footer";
  localStorage.setItem(CONSOLE_MODE_KEY, consoleMode.value);
}

// ---- 窄屏降级：窗口 <1080px 时控制台强制底部，只影响显示、不写用户保存的偏好 ----
const viewportW = ref(window.innerWidth);
function onViewportResize(): void {
  viewportW.value = window.innerWidth;
}
onMounted(() => window.addEventListener("resize", onViewportResize));
onUnmounted(() => window.removeEventListener("resize", onViewportResize));

const effectiveConsoleMode = computed<ConsoleMode>(() =>
  chatOpen.value || viewportW.value < 1080 ? "footer" : consoleMode.value,
);

// footer 拖上边缘改高度，sidebar 拖左边缘改宽度，两套尺寸各自持久化
const drawerEl = ref<HTMLElement | null>(null);
const footerResize = usePanelResize({
  target: drawerEl,
  storageKey: "flow.console-h",
  fallback: 340,
  min: 160,
  max: () => (drawerEl.value?.parentElement?.clientHeight ?? 800) - 120,
  measure: (rect, e) => rect.bottom - e.clientY,
});
const sidebarResize = usePanelResize({
  target: drawerEl,
  storageKey: "flow.console-w",
  fallback: 400,
  min: 280,
  max: () => (drawerEl.value?.parentElement?.clientWidth ?? 1200) * 0.7,
  measure: (rect, e) => rect.right - e.clientX,
});
const consoleResize = computed(() =>
  effectiveConsoleMode.value === "footer" ? footerResize : sidebarResize,
);

function onConsoleDragStart(e: PointerEvent): void {
  consoleResize.value.onDragStart(e);
}

// 左侧节点面板：拖右边缘改宽度
const paletteEl = ref<HTMLElement | null>(null);
/** 面板宽度上限：宽屏沿用原上限（父容器 50%），窄屏收紧到 32vw 防挤占画布 */
const paletteMax = computed(() => {
  const parent = paletteEl.value?.parentElement?.clientWidth ?? 1200;
  if (viewportW.value <= 760) return Math.min(280, parent * 0.78);
  return chatOpen.value || viewportW.value < 1080
    ? Math.min(parent * 0.5, viewportW.value * 0.32)
    : parent * 0.5;
});
const paletteResize = usePanelResize({
  target: paletteEl,
  storageKey: "flow.palette-w",
  fallback: 240,
  min: 180,
  max: () => paletteMax.value,
  measure: (rect, e) => e.clientX - rect.left,
});
/** 显示宽度同样过 clamp：旧偏好值可能大于当前上限 */
const paletteWidth = computed(() => Math.min(paletteResize.size.value, paletteMax.value));

const loading = ref(false);
const failed = ref(false);
const ready = computed(() => !loading.value && !failed.value && editor.workflowId === route.params.id);
let loadGeneration = 0;
async function load(id: string): Promise<void> {
  const generation = ++loadGeneration;
  cancelRunStart();
  failed.value = false;
  if (editor.workflowId !== id) clearCanvas();
  loading.value = editor.workflowId !== id;
  try {
    if (!(await ensureNodeTypes())) return;
    void ensureSecrets();
    await refreshWorkflows();
    if (disposed || generation !== loadGeneration || route.params.id !== id) return;
    if (editor.workflowId !== id) await selectWorkflow(id);
  } finally {
    if (!disposed && generation === loadGeneration) {
      loading.value = false;
      failed.value = editor.workflowId !== id;
    }
  }
}

async function openRequestedPermissions(): Promise<void> {
  const id = route.params.id as string;
  if (!id || route.query.edit !== "permissions") return;
  if (editor.workflowId !== id) await load(id);
  if (editor.workflowId !== id || route.params.id !== id || route.query.edit !== "permissions")
    return;
  await openPermissions();
  if (route.params.id !== id || route.query.edit !== "permissions") return;
  const { edit: _edit, ...query } = route.query;
  await router.replace({ query });
}

onMounted(() =>
  route.query.edit === "permissions" ? openRequestedPermissions() : load(route.params.id as string),
);
onUnmounted(() => { cancelRunStart(); editor.breadcrumb = []; });

// 同组件参数切换（如浏览器前进/后退）：先过脏检查，再加载新工作流
watch([() => route.params.id, () => route.query.edit], ([id, edit], [previousId]) => {
  if (edit === "permissions") void openRequestedPermissions();
  else if (id && id !== previousId && id !== editor.workflowId) void load(id as string);
});

onBeforeRouteUpdate(async (to) => {
  if (to.params.id === route.params.id) return true;
  return leaveWorkflow(applyRawDraft);
});

onBeforeRouteLeave((to) =>
  to.path === `/workflows/${editor.workflowId}/permissions`
    ? applyRawDraft()
    : leaveWorkflow(applyRawDraft),
);

function isEditableTarget(t: EventTarget | null): boolean {
  return (
    t instanceof HTMLElement && t.closest("input, textarea, select, [contenteditable]") !== null
  );
}

// 快捷键只在编辑器页注册（运行详情等只读页不受影响）；输入框聚焦时不劫持
function onKeydown(e: KeyboardEvent): void {
  if (!ready.value) return;
  // 有弹层（参数面板/业务节点/右键菜单/confirm…）开着时吞掉全部快捷键：
  // 防删除/撤销/保存穿透到弹层后面的画布；Esc 由全局弹层栈关栈顶
  if (topOverlay.value) return;
  // Esc 关校验浮层只在无弹层时生效
  if (e.key === "Escape" && validationUi.open) {
    validationUi.open = false;
    return;
  }
  if (rawMode.value && !(e.key.toLowerCase() === "s" && (e.metaKey || e.ctrlKey))) return;
  if ((e.key === "Delete" || e.key === "Backspace") && !isEditableTarget(e.target)) {
    if (deleteSelection()) e.preventDefault();
    return;
  }
  if (!(e.metaKey || e.ctrlKey)) return;
  const key = e.key.toLowerCase();
  if (key === "s") {
    e.preventDefault();
    void saveEditor();
    return;
  }
  if (key === "b") {
    e.preventDefault();
    togglePalette();
    return;
  }
  if (isEditableTarget(e.target)) return;
  if (key === "z" && e.shiftKey) {
    e.preventDefault();
    redo();
  } else if (key === "z") {
    e.preventDefault();
    undo();
  } else if (key === "y") {
    e.preventDefault();
    redo();
  } else if (key === "c") {
    // 无选中时不拦截浏览器默认复制
    if (copySelection()) e.preventDefault();
  } else if (key === "v") {
    if (pasteClipboard()) e.preventDefault();
  }
}

onMounted(() => window.addEventListener("keydown", onKeydown));
onUnmounted(() => window.removeEventListener("keydown", onKeydown));

// 校验错误 popover：点外部或 Esc 关闭（与 CanvasContextMenu 同一模式）
const validationAnchor = ref<HTMLElement>();

function onPointerDownOutside(e: PointerEvent): void {
  if (!validationUi.open) return;
  if (validationAnchor.value?.contains(e.target as Node)) return;
  validationUi.open = false;
}

onMounted(() => window.addEventListener("pointerdown", onPointerDownOutside, true));
onUnmounted(() => window.removeEventListener("pointerdown", onPointerDownOutside, true));

async function openPermissions(nodeId?: string): Promise<void> {
  const id = editor.workflowId;
  if ((await applyRawDraft()) && id === editor.workflowId) {
    openOverlay("canvas-permissions", { nodeId });
  }
}

async function locateError(error: ValidationError): Promise<void> {
  validationUi.open = false;
  if (error.target === "permissions") return openPermissions(error.nodeId);
  if (!error.nodeId) return;
  if (rawMode.value) await setRawMode(false);
  canvas.value?.locateNode(error.nodeId);
  if (error.target === "params") openOverlay("params", { nodeId: error.nodeId });
}

/** 一键存为业务节点：把当前工作流打包成 sub_workflow 单节点业务节点（分类「子流程」） */
async function saveAsNode(): Promise<void> {
  if (!editor.workflowId) return;
  const name = await promptDialog(
    "将当前工作流打包为可复用的子流程节点，存入左侧「业务节点」区，之后可在其他工作流中直接插入。注意：该工作流需要有已发布版本，才能作为子流程运行。",
    editor.workflowName,
  );
  if (!name?.trim()) return;
  const created = await saveWorkflowAsNodeTemplate(editor.workflowId, name);
  if (created) toast.success("已存为业务节点（子流程），可在「业务节点」区插入");
}

// ---- legacy 权限横幅：定义无顶层 permissions 且含副作用节点（不能启动新 run） ----

/** 副作用节点类型：闭集 + nodetypes 下发的 side_effect 标注 */
const sideEffectTypes = computed(() => {
  const set = new Set<string>(SIDE_EFFECT_NODE_TYPES);
  for (const t of editor.nodeTypes) if (t.side_effect) set.add(t.type);
  return set;
});

const legacyPermissions = computed(
  () =>
    !!editor.workflowId &&
    editor.definitionOptions.permissions === undefined &&
    editor.nodes.some((n) => sideEffectTypes.value.has(n.data.nodeType.type)),
);
</script>

<template>
  <div ref="editorEl" class="editor-page">
    <div v-if="!ready" class="p-6" role="status">
      <RouterLink to="/workflows">← 工作流列表</RouterLink>
      <p v-if="failed">工作流加载失败，未打开画布。</p>
      <p v-else>正在加载工作流…</p>
      <AppButton v-if="failed" @click="load(String(route.params.id))">重试</AppButton>
    </div>
    <template v-else>
    <div class="editor-topbar">
      <SidebarTrigger class="-ms-1" />
      <button
        class="palette-toggle"
        :title="paletteCollapsed ? '展开节点面板 (⌘B)' : '收起节点面板 (⌘B)'"
        @click="togglePalette()"
      >
        <Blocks :size="16" />
      </button>
      <RouterLink class="link" to="/workflows">← 工作流列表</RouterLink>
      <span class="editor-title" :title="editor.workflowName || editor.workflowId || undefined">
        <span class="editor-title-name">{{ editor.workflowName || editor.workflowId }}</span>
        <span v-if="editor.version" class="muted">v{{ editor.version }}</span>
        <span v-if="oldVersion" class="muted">
          （基于旧版本，最新 v{{ latestVersion }}）
        </span>
        <span v-if="dirty || rawPending" class="wf-dirty">（未保存）</span>
      </span>
      <small v-if="draftStatus" title="工作流草稿仅保存在当前浏览器">{{ draftStatus }}</small>
      <WorkflowSubnav v-if="editor.workflowId" :workflow-id="editor.workflowId" />
      <NavUser class="ms-auto" />
    </div>
    <div class="editor-actions">
      <div class="editor-tools" :class="{expanded: toolsExpanded}">
      <div class="editor-group editor-mode" role="group" aria-label="工作流编辑方式">
        <AppButton :aria-pressed="!rawMode" :disabled="applyingDraft" @click="setRawMode(false)"
          >画布</AppButton
        >
        <AppButton :aria-pressed="rawMode" :disabled="applyingDraft" @click="setRawMode(true)"
          ><Braces />Raw JSON</AppButton
        >
        <AppButton
          :aria-pressed="chatOpen"
          :disabled="!editor.workflowId"
          @click="chatOpen = !chatOpen"
          ><Sparkles />AI 助手</AppButton
        >
      </div>
      <AppButton class="tool-toggle" :aria-expanded="toolsExpanded" @click="toolsExpanded=!toolsExpanded">
        {{toolsExpanded ? "收起" : "更多"}}
      </AppButton>
      <div class="editor-group" role="group" aria-label="编辑">
        <AppButton title="撤销 (⌘Z)" :disabled="rawPending || !history.canUndo" @click="undo()"
          ><Undo2 />撤销</AppButton
        >
        <AppButton title="重做 (⌘⇧Z)" :disabled="rawPending || !history.canRedo" @click="redo()"
          ><Redo2 />重做</AppButton
        >
        <AppButton :disabled="rawMode || editor.nodes.length === 0" @click="autoLayout()"
          >自动布局</AppButton
        >
      </div>
      <div class="editor-group" role="group" aria-label="工作流">
        <AppButton :disabled="!editor.workflowId || applyingDraft" @click="openPermissions()"
          >编辑工作流权限</AppButton
        >
        <AppButton
          v-if="!rawMode && editor.selectedNodeId"
          @click="openPermissions(editor.selectedNodeId)"
          >编辑节点权限</AppButton
        >
        <AppButton
          title="把当前工作流打包成可复用的子流程节点（存入「业务节点」区）"
          :disabled="rawPending || !editor.workflowId"
          @click="saveAsNode()"
        >
          存为业务节点
        </AppButton>
      </div>
      </div>
      <div class="editor-group" role="group" aria-label="运行">
        <div v-if="!rawPending && validationErrors.length" ref="validationAnchor">
          <button
            class="validation-badge"
            :aria-expanded="validationUi.open"
            @click="validationUi.open = !validationUi.open"
          >
            {{ validationErrors.length }} 处错误
          </button>
          <div v-if="validationUi.open" class="validation-popover">
            <button
              v-for="(err, i) in validationErrors"
              :key="i"
              type="button"
              class="validation-item"
              :disabled="!err.nodeId && !err.target"
              @click="locateError(err)"
            >
              {{ err.message }}
            </button>
          </div>
        </div>
        <span v-if="previewNeeded" class="text-[var(--warn)] text-xs">
          {{ editor.publishedVersion ? "正式版 v" + editor.publishedVersion : "未发布草稿" }}
        </span>
        <AppButton
          title="保存 (⌘S)"
          :disabled="applyingDraft || saving || publishing || (!needsSave && !oldVersion)"
          @click="saveEditor()"
        >
          {{ saving ? "保存中…" : "保存" }}
        </AppButton>
        <AppButton title="保存当前版本并使用历史数据验证，不调用外部服务" :disabled="applyingDraft || saving || publishing || !ready" @click="simulateCanvas">模拟运行</AppButton>
        <AppButton :disabled="applyingDraft || saving || publishing || (!previewNeeded && !oldVersion)" @click="saveEditor(publish)">
          {{ publishing ? "发布中…" : "发布" }}
        </AppButton>
        <AppButton
          variant="primary"
          :aria-label="previewNeeded ? runLabel : '运行'"
          :aria-description="runHint"
          :title="runHint"
          :disabled="!!pendingReceipt || monitor.starting || saving || publishing || applyingDraft || rawEditor?.shape.invalid"
          @click="runCanvas"
        >
          <Play />{{ runLabel }}
        </AppButton>
        <AppButton
          :title="runDrawerOpen ? '收起运行控制台' : '展开运行控制台'"
          @click="runDrawerOpen = !runDrawerOpen"
        >
          {{ runDrawerOpen ? "控制台 ▾" : "控制台 ▴" }}
        </AppButton>
      </div>
    </div>
    <RegressionPanel v-if="regressionRevision" v-bind="regressionRevision" :stale="needsSave || editor.version!==regressionRevision.version" @close="regressionRevision=null" @locate="id=>{regressionRevision=null;locateError({nodeId:id,message:''})}" />
    <!-- legacy：无权限块的旧工作流（含副作用节点）不能启动新 run，引导去权限页 -->
    <div v-if="legacyPermissions" class="legacy-banner">
      工作流未声明权限（legacy）：含副作用节点的旧工作流不能启动新 run。
      <AppButton :disabled="applyingDraft" @click="openPermissions()">创建工作流权限</AppButton>
    </div>
    <div v-if="recovery.length" class="legacy-banner">
      发现基于 v{{ recovery[0].version }} 的本地草稿 ·
      {{ new Date(recovery[0].time).toLocaleString() }}
      <strong v-if="editor.version !== recovery[0].version">当前版本不同，请先核对</strong>
      <AppButton :disabled="dirty || rawPending || applyingDraft" @click="recover"
        >恢复到 JSON</AppButton
      >
      <AppButton variant="ghost" @click="discardRecovery">删除草稿</AppButton>
    </div>
    <div v-if="pendingReceipt" role="alert" class="flex flex-wrap items-center gap-2 p-2">
      <template v-if="typeof pendingReceipt === 'string'">
        运行已提交，监控尚未连接。
        <RouterLink class="link" :to="'/runs/' + pendingReceipt">查看本次运行</RouterLink>
      </template>
      <template v-else>提交结果未知，请先核对运行记录，避免重复执行。</template>
      <AppButton :disabled="monitor.starting" @click="reconnectRun">{{ typeof pendingReceipt === 'string' ? "重新连接" : "查询回执" }}</AppButton>
      <AppButton :disabled="monitor.starting" @click="acknowledgeReceipt">已核对</AppButton>
    </div>
    <div class="studio">
      <main class="editor-main" :class="`console-${effectiveConsoleMode}`">
        <RawWorkflowEditor
          v-if="rawMode"
          ref="rawEditor"
          :key="editor.workflowId ?? 'empty'"
          class="raw-body"
          @draft="rawDraft = $event"
        />
        <div v-else class="editor-body">
          <aside
            ref="paletteEl"
            class="left"
            :class="{ collapsed: paletteCollapsed, resizing: paletteResize.active.value }"
            :style="paletteCollapsed ? undefined : { width: paletteWidth + 'px' }"
          >
            <NodePalette />
            <ResizeHandle
              v-if="!paletteCollapsed"
              orientation="vertical"
              class="edge-right"
              label="节点面板" @adjust="paletteResize.adjust" @dragstart="paletteResize.onDragStart"
            />
          </aside>
          <section class="center">
            <FlowCanvas ref="canvas" :assistant-open="chatOpen" />
          </section>
        </div>
        <section
          v-if="runDrawerOpen"
          ref="drawerEl"
          class="run-drawer"
          :style="
            effectiveConsoleMode === 'footer'
              ? { height: consoleResize.size.value + 'px' }
              : { width: consoleResize.size.value + 'px' }
          "
        >
          <ResizeHandle
            :orientation="effectiveConsoleMode === 'footer' ? 'horizontal' : 'vertical'"
            :class="effectiveConsoleMode === 'footer' ? 'edge-top' : 'edge-left'"
            label="运行控制台" reverse @adjust="consoleResize.adjust" @dragstart="onConsoleDragStart"
          />
          <RunPanel
            :layout="effectiveConsoleMode"
            @collapse="runDrawerOpen = false"
            @toggle-layout="toggleConsoleMode"
          />
        </section>
      </main>
      <WorkflowAssistant
        v-show="chatOpen"
        :key="JSON.stringify([editor.workflowId, selectedEnvironment])"
        :diagnostic-run="
          diagnoseRun || (monitor.workflowId === editor.workflowId ? monitor.runId : null)
        "
        :auto-diagnose="!!diagnoseRun"
        :source="assistantSource"
        :accept="acceptSuggestion"
        :raw-mode="rawMode"
        @close="chatOpen = false"
      />
    </div>
    <ParamsModal />
    <CanvasPermissionsModal />
    <BusinessNodeDialog />
    </template>
  </div>
</template>

<style scoped>
.studio {
  flex: 1;
  display: flex;
  position: relative;
  min-height: 0;
  min-width: 0;
}
.editor-page {
  --signal: var(--primary);
  --tint: color-mix(in srgb, var(--signal) 9%, var(--surface));
  min-width: 0;
  container-type: inline-size;
  flex: 1;
  display: flex;
  flex-direction: column;
  min-height: 0;
}

.editor-main {
  min-width: 0;
  flex: 1;
  display: flex;
  min-height: 0;
}

.editor-main.console-footer {
  flex-direction: column;
}

.editor-main.console-sidebar {
  flex-direction: row;
}

.raw-body {
  flex: 1;
  min-width: 0;
  min-height: 0;
}

.editor-body {
  flex: 1;
  display: flex;
  min-height: 0;
  min-width: 0;
}

/* 左侧节点面板：可收起（宽度动画；收起后不占位、不留滚动条）、可拖右边缘调宽 */
aside.left {
  position: relative;
  width: 240px;
  flex-shrink: 0;
  transition:
    width 0.18s ease,
    padding 0.18s ease,
    border-color 0.18s ease;
}

/* 拖拽时关掉宽度动画，否则跟手延迟 */
aside.left.resizing {
  transition: none;
}

aside.left.collapsed {
  width: 0;
  padding-left: 0;
  padding-right: 0;
  border-right-color: transparent;
  overflow: hidden;
}

.palette-toggle {
  width: 28px;
  padding: 0;
  font-size: 14px;
  line-height: 1.1;
}

.center {
  flex: 1;
}

/* 运行抽屉：footer 模式占底部（可变高），sidebar 模式占右侧（可变宽），内容内部滚动 */
.run-drawer {
  flex-shrink: 0;
  min-height: 0;
  min-width: 0;
  display: flex;
  flex-direction: column;
  position: relative;
  background: var(--surface);
}

.console-footer .run-drawer {
  max-height: 55%;
  border-top: 1px solid var(--border);
}

.console-sidebar .run-drawer {
  border-left: 1px solid var(--border);
}

/* ResizeHandle 贴边定位（条带尺寸/光标在组件内） */
.edge-top {
  top: -2px;
}

.edge-left {
  left: -2px;
}

/* 面板有 overflow-y: auto，手柄放内侧避免挤出横向滚动条 */
.edge-right {
  right: 0;
}

.editor-topbar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.75rem;
  row-gap: 0.5rem;
  min-height: 3.5rem;
  padding: 0.5rem 1rem;
  background: var(--background);
  border-bottom: 1px solid var(--border);
  flex-shrink: 0;
}

/* legacy 权限迁移横幅：提示级（warn），不抢 fatal 的红 */
.legacy-banner {
  padding: 6px 12px;
  background: rgba(210, 153, 34, 0.08);
  border-bottom: 1px solid var(--warn);
  color: var(--text2);
  font-size: 12px;
  flex-shrink: 0;
}

.editor-title {
  font-weight: 600;
  display: flex;
  gap: 8px;
  align-items: baseline;
  min-width: 0;
}

.editor-title-name {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.wf-dirty {
  color: var(--warn);
  font-weight: 400;
}

.editor-group {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}

.editor-group + .editor-group {
  margin-left: 4px;
  padding-left: 12px;
  border-left: 1px solid var(--border);
}

.editor-actions {
  position: relative;
  padding: 8px 16px;
  background: var(--surface);
  border-bottom: 1px solid var(--border);
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  row-gap: 6px;
  align-items: center;
}

.editor-actions .editor-group:last-child {
  margin-left: auto;
}
.editor-actions button {
  font-size: 12px;
  padding-inline: 9px;
}
.editor-topbar :deep(.conn) {
  margin-left: auto;
}
.editor-topbar .palette-toggle {
  display: grid;
  place-items: center;
  height: 30px;
}
.editor-title {
  max-width: 42%;
}
.dark .editor-page {
  --signal: #b49aff;
}
.editor-tools { display: contents; }
.tool-toggle { display:none; }
@container (max-width:1100px) {
  .editor-tools {
    display:flex;
    min-width:0;
    flex:1;
    flex-wrap: nowrap;
    overflow-x: auto;
    gap: 5px;
    padding-inline: 8px;
  }
  .editor-actions .editor-group {
    flex-wrap: nowrap;
    gap: 4px;
    padding-left: 0;
    border: 0;
    flex: none;
  }
  .editor-actions .editor-group:last-child {flex-wrap:wrap}
}
@container (max-width: 760px) {
  .editor-tools { flex-basis:100%; padding:0; flex-wrap:wrap; }
  .tool-toggle {display:inline-flex}
  .editor-tools:not(.expanded) .editor-group:not(.editor-mode) {display:none}
  .editor-tools .editor-group { flex-wrap:wrap; max-width:100%; }
  .editor-body { position:relative; }
  aside.left {position:absolute; inset:0 auto 0 0; z-index:6; }
  .editor-actions button {min-height:36px}
  .editor-actions { padding:6px; }
  .editor-actions .editor-group:last-child {flex: 1 1 100%; margin:0; }
  .editor-title {max-width:100%}
  .editor-topbar {padding:6px;gap:6px}
}
.editor-mode {
  display: flex;
  gap: 2px;
}

.editor-mode button[aria-pressed="true"] {
  color: var(--signal);
  background: var(--tint);
  border-color: color-mix(in srgb, var(--signal) 25%, transparent);
}

/* 校验错误徽章与列表 popover */
.validation-badge {
  color: var(--danger);
  border-color: var(--danger);
}

.validation-popover {
  position: absolute;
  top: calc(100% + 6px);
  right: 8px;
  z-index: 50;
  width: min(320px, 100% - 16px);
  max-height: min(260px, 40vh);
  overflow-y: auto;
  background: var(--surface);
  border: 1px solid var(--border2);
  border-radius: 8px;
  box-shadow: 0 8px 32px var(--shadow-hover);
  padding: 6px;
}

.validation-item {
  display: block;
  white-space: normal;
  overflow-wrap: anywhere;
  width: 100%;
  text-align: left;
  padding: 6px 8px;
  border: none;
  background: none;
  border-radius: 6px;
  font-size: 12px;
  font-weight: 400;
  color: var(--text2);
}

.validation-item:disabled {
  cursor: default;
  opacity: 1;
}

.validation-item:enabled:hover {
  background: var(--surface2);
  color: var(--text);
}
</style>
