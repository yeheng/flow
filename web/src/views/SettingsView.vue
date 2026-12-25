<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from "vue";
import { useRouter, useRoute, onBeforeRouteLeave } from "vue-router";
import * as api from "../api/flow";
import { errText } from "../rpc/client";
import { isDesktop } from "../platform";
import { apiToken, setApiToken, rpcUrl, httpUrl, setServerUrls } from "../config";
import { deepCloneJson } from "../state/clone";
import { confirmDialog } from "../state/modal";
import { toast } from "../state/toast";
import type {
  AgentCredential,
  ConfigView,
  FlowConfig,
  CustomNodePackageInfo,
  CustomNodeViolation,
  RemoteExecutionConfig,
} from "../types";
import { Bot, Cpu, KeyRound, Layers, Puzzle, Server, Variable } from "@lucide/vue";
import CustomNodeGrant from "../components/CustomNodeGrant.vue";
import ResidentServicesPanel from "../components/ResidentServicesPanel.vue";
import EnvironmentSettings from "../components/EnvironmentSettings.vue";
import AppButton from "../components/AppButton.vue";
import { Separator } from "@/components/ui/separator";
import BasicPage from "../components/layout/BasicPage.vue";
import TwoCol from "../components/layout/TwoCol.vue";

/**
 * 设置页按功能分区，服务、执行和 Harness 共用一份配置草稿。
 * 表单由字段描述符驱动——配置结构在 flow-config/src/lib.rs，这里只声明
 * 「哪个分区哪个键怎么渲染」，不复制默认值。
 */

const connectionRpc = ref(rpcUrl());
const connectionHttp = ref(httpUrl());
const connectionError = ref("");
const connectionToken = ref("");
const clearToken = ref(false);
const hasBrowserToken = localStorage.getItem("flow.token") !== null;
function saveConnection(): void {
  const rpc = connectionRpc.value.trim();
  const http = connectionHttp.value.trim();
  const token = clearToken.value ? "" : connectionToken.value.trim();
  const reset = !rpc && !http;
  if (!reset && (rpc !== rpcUrl() || http !== httpUrl()) && apiToken() && !token) {
    connectionError.value = "更换服务地址时，请重新填写目标服务的令牌。";
    return;
  }
  try {
    setServerUrls(rpc, http);
    if (clearToken.value || token || reset) setApiToken(token);
  } catch (error) {
    connectionError.value = errText(error);
    return;
  }
  window.location.reload();
}

const loading = ref(true);
const saving = ref(false);
/** 初始 getConfig 失败时展示内联错误块（含重试），而不是一张空表单 */
const loadError = ref<string | null>(null);
const configPath = ref<string | null>(null);
const envOverrides = ref<string[]>([]);
/** 可编辑副本（深拷贝） */
const copy = ref<FlowConfig | null>(null);
const original = ref<FlowConfig | null>(null);

/** 模板里的非空中间层：copy 为 null（未加载）时给空对象，v-model 写进的是
 * copy.value 的同一份引用，加载完成后正常读写 */
const model = computed(
  () => (copy.value ?? {}) as Record<keyof FlowConfig, Record<string, unknown>>,
);

const tabs = [
  { id: "environments", label: "运行环境", icon: Layers },
  { id: "variables", label: "环境变量", icon: Variable },
  { id: "secrets", label: "密码与密钥", icon: KeyRound },
  { id: "service", label: "服务与连接", icon: Server },
  { id: "execution", label: "执行器", icon: Cpu },
  { id: "harness", label: "Harness", icon: Bot },
  { id: "custom-nodes", label: "自定义节点与服务", icon: Puzzle },
] as const;
type SettingsTab = (typeof tabs)[number]["id"];
const visibleTabs = tabs.filter((tab) => tab.id !== "service" || !isDesktop());
const tabKey = "flow.settings-tab";
const route = useRoute();
const router = useRouter();
const savedTab = route?.query.tab ?? sessionStorage.getItem(tabKey);
watch(() => route?.query.tab, (id) => {
  const tab = visibleTabs.find((item) => item.id === id);
  if (tab) selectTab(tab.id);
});
const activeTab = ref<SettingsTab>(
  visibleTabs.find((tab) => tab.id === (savedTab === "plugins" ? "custom-nodes" : savedTab))?.id ?? (isDesktop() ? "execution" : "service"),
);
const configTab = computed(
  () =>
    activeTab.value === "service" ||
    activeTab.value === "execution" ||
    activeTab.value === "harness",
);
const catalogTab = computed(() => {
  const id = activeTab.value;
  return id === "environments" || id === "variables" || id === "secrets" ? id : null;
});

function selectTab(id: SettingsTab): void {
  activeTab.value = id;
  if (route && route.query.tab !== id) void router.replace({query:{...route.query,tab:id}});
  sessionStorage.setItem(tabKey, id);
}

function navigateTabs(event: KeyboardEvent): void {
  const index = visibleTabs.findIndex((tab) => tab.id === activeTab.value);
  const last = visibleTabs.length - 1;
  const offsets = {
    ArrowLeft: index === 0 ? last : index - 1,
    ArrowUp: index === 0 ? last : index - 1,
    ArrowRight: index === last ? 0 : index + 1,
    ArrowDown: index === last ? 0 : index + 1,
    Home: 0,
    End: last,
  };
  const target = offsets[event.key as keyof typeof offsets];
  if (target === undefined) return;
  event.preventDefault();
  const id = visibleTabs[target].id;
  selectTab(id);
  (event.currentTarget as HTMLElement).querySelector<HTMLElement>(`#settings-tab-${id}`)?.focus();
}

const dirty = computed(() => {
  if (!copy.value || !original.value) return false;
  return JSON.stringify(copy.value) !== JSON.stringify(original.value);
});

const envSet = computed(() => new Set(envOverrides.value));

interface FieldDesc {
  key: string;
  label: string;
  type?: "string" | "number" | "bool" | "enum" | "password";
  options?: string[];
  help?: string;
  /** 已废弃字段：只读展示（存量值随整包 round-trip 原样保留） */
  deprecated?: boolean;
}

interface SectionDesc {
  /** 分区键（FlowConfig 的顶层键） */
  sect: keyof FlowConfig;
  label: string;
  /** 桌面端隐藏（内嵌服务无网络监听/存储布局固定） */
  hideOnDesktop?: boolean;
  fields: FieldDesc[];
}

const customNodes = ref<CustomNodePackageInfo[]>([]);
const customNodeViolations = ref<CustomNodeViolation[] | null>(null);
const customNodeError = ref("");

const customNodeSource = ref("");
const customNodeReplace = ref(false);
const customNodeBusy = ref(false);
const customNodeMutationError = ref("");
const residentPanel = ref<InstanceType<typeof ResidentServicesPanel> | null>(null);
type CustomNodeMutation = { requestId: string } & (
  | { kind: "install"; source: string; replace: boolean }
  | { kind: "uninstall"; customNodeId: string; stopFirst: boolean }
);
const customNodePending = ref<CustomNodeMutation | null>(null);
async function runCustomNodeMutation(): Promise<void> {
  const pending = customNodePending.value;
  if (!pending || customNodeBusy.value) return;
  customNodeBusy.value = true;
  customNodeMutationError.value = "";
  try {
    const result =
      pending.kind === "install"
        ? await api.installCustomNode(pending.source, pending.replace, pending.requestId)
        : await api.uninstallCustomNode(pending.customNodeId, pending.stopFirst, pending.requestId);
    customNodePending.value = null;
    await Promise.all([loadCustomNodes(), residentPanel.value?.refresh()]);
    toast.info(pending.kind === "install" ? "自定义节点包安装完成" : "自定义节点包已卸载，授予记录已保留");
    if (result.executor_reload_required) toast.info("自定义节点包已发布，执行器将在后续派发时轮换");
  } catch (error) {
    customNodeMutationError.value = errText(error);
    await loadCustomNodes();
  } finally {
    customNodeBusy.value = false;
  }
}
async function installCustomNode(): Promise<void> {
  if (customNodePending.value || !customNodeSource.value.trim()) return;
  if (
    customNodeReplace.value &&
    !(await confirmDialog("替换已有自定义节点？运行中的服务需要先停止。", {
      danger: true,
      confirmText: "替换",
    }))
  )
    return;
  customNodePending.value = {
    kind: "install",
    source: customNodeSource.value.trim(),
    replace: customNodeReplace.value,
    requestId: crypto.randomUUID(),
  };
  await runCustomNodeMutation();
}
async function uninstallCustomNode(nodePackage: CustomNodePackageInfo): Promise<void> {
  if (customNodePending.value || nodePackage.id_matches_directory === false) return;
  if (
    !(await confirmDialog(
      nodePackage.running
        ? `停止服务并卸载 ${nodePackage.id}？授予记录和在飞运行会保留。`
        : `卸载 ${nodePackage.id}？授予记录和在飞运行会保留。`,
      { danger: true, confirmText: nodePackage.running ? "停止并卸载" : "卸载" },
    ))
  )
    return;
  customNodePending.value = {
    kind: "uninstall",
    customNodeId: nodePackage.directory_name ?? nodePackage.id,
    stopFirst: !!nodePackage.running,
    requestId: crypto.randomUUID(),
  };
  await runCustomNodeMutation();
}

async function loadCustomNodes(): Promise<void> {
  try {
    customNodes.value = await api.listCustomNodes();
    customNodeError.value = "";
  } catch (e) {
    customNodeError.value = errText(e);
  }
}

async function recheckCustomNodes(): Promise<void> {
  try {
    customNodeViolations.value = await api.recheckCustomNodes();
    toast.info("重校验完成");
  } catch (e) {
    toast.error(`重校验失败：${errText(e)}`);
  }
}

const sections: SectionDesc[] = [
  {
    sect: "server",
    label: "服务器",
    hideOnDesktop: true,
    fields: [
      { key: "scheduler_enabled", label: "cron 调度器", type: "bool" },
      { key: "journal_trigger_tick_secs", label: "journal 触发扫描间隔（秒）", type: "number" },
    ],
  },
  {
    sect: "storage",
    label: "存储",
    hideOnDesktop: true,
    fields: [
      { key: "backend", label: "后端", type: "enum", options: ["journal"] },
      { key: "data_dir", label: "数据目录", help: "持久化密钥存放处" },
    ],
  },
  {
    sect: "execution",
    label: "执行",
    fields: [
      {
        key: "mode",
        label: "执行模式",
        type: "enum",
        options: ["ipc", "remote"],
        help: "ipc=本机执行器子进程（全平台缺省）；remote=远程 agent；in_process 已删除",
      },
      { key: "executor_bin", label: "执行器二进制", help: "留空 = 自召唤 flow executor" },
      { key: "x_max", label: "执行槽位（1..=16）", type: "number" },
      {
        key: "prewarm",
        label: "预热执行器",
        type: "bool",
        help: "启动时预热一个空闲执行器（占一个 x_max 槽位；失败降级懒加载）",
      },
    ],
  },
  {
    sect: "journal",
    label: "Journal 服务",
    hideOnDesktop: true,
    fields: [
      { key: "addr", label: "RPC 监听地址" },
      { key: "http_addr", label: "下载与 Webhook HTTP 地址", help: "强制 loopback" },
      { key: "data_dir", label: "数据目录" },
    ],
  },
  {
    // harness.agent 是嵌套分区，平铺字段留空；表单在下方专用模板块渲染
    sect: "harness",
    label: "Harness Agent",
    fields: [],
  },
];

const visibleSections = computed(() =>
  sections.filter(({ sect, hideOnDesktop }) => {
    if (hideOnDesktop && isDesktop()) return false;
    if (activeTab.value === "execution") return sect === "execution";
    if (activeTab.value === "harness") return sect === "harness";
    return sect === "server" || sect === "storage" || sect === "journal";
  }),
);

/** execution.remote 嵌套块的强类型入口；remote 为空（mode=ipc 常态）时 WSS 接入不可配 */
const remoteCfg = computed(() => copy.value?.execution.remote ?? null);

/** harness.agent 嵌套块入口；旧后端未回传时兜底空对象（保存前会补全结构） */
const harnessAgent = computed(
  () =>
    copy.value?.harness?.agent ?? {
      base_url: null,
      model: null,
      api: null,
      proxy: null,
      max_turns: null,
      max_tool_calls_per_turn: null,
      max_tokens: null,
      tool_timeout_secs: null,
    },
);

function addAgent(): void {
  const r: RemoteExecutionConfig | null = remoteCfg.value;
  if (!r) return;
  r.agents = [...(r.agents ?? []), { id: "", token: "" } satisfies AgentCredential];
}

function removeAgent(index: number): void {
  const r: RemoteExecutionConfig | null = remoteCfg.value;
  if (!r?.agents) return;
  r.agents = r.agents.filter((_, i) => i !== index);
}

/** 已废弃字段的只读回显：null/undefined 显示为空，不回写 */
function str(v: unknown): string {
  return v == null ? "" : String(v);
}

async function refresh(): Promise<void> {
  try {
    const view: ConfigView = await api.getConfig();
    original.value = view.config;
    copy.value = deepCloneJson(view.config) as FlowConfig;
    configPath.value = view.config_path;
    envOverrides.value = view.env_overrides;
    loadError.value = null;
  } catch (e) {
    loadError.value = errText(e);
    toast.error(errText(e));
  } finally {
    loading.value = false;
  }
}

function onRetryLoad(): void {
  loading.value = true;
  loadError.value = null;
  void refresh();
}

// 未保存的配置改动：路由离开先确认，刷新/关页走浏览器原生确认（与编辑器同一套守卫）
onBeforeRouteLeave(async () => {
  if (!dirty.value) return true;
  return confirmDialog("当前设置有未保存的修改，离开后会丢失，确定继续？");
});

function onBeforeUnload(e: BeforeUnloadEvent): void {
  if (!dirty.value) return;
  e.preventDefault();
  e.returnValue = "";
}

watch(
  activeTab,
  (tab) => {
    connectionToken.value = "";
    clearToken.value = false;
    connectionError.value = "";
    if (tab === "custom-nodes") void loadCustomNodes();
  },
  { immediate: true },
);

onMounted(() => {
  void refresh();
  window.addEventListener("beforeunload", onBeforeUnload);
});

onUnmounted(() => {
  window.removeEventListener("beforeunload", onBeforeUnload);
});

function isOverridden(sect: string): boolean {
  // 环境变量名单是 FLOW_XXX 形式，逐字段精确对应太脆弱；这里只在分区级别提示
  // （分区里有任一覆盖就给整区加角标），精确值以 env 为准的语义不变。
  const sectEnv: Record<string, string[]> = {
    server: ["FLOW_SCHEDULER", "FLOW_JOURNAL_TRIGGER_TICK_SECS"],
    storage: ["FLOW_BACKEND", "FLOW_DATA_DIR"],
    execution: [
      "FLOW_EXECUTION_MODE",
      "FLOW_EXECUTOR_BIN",
      "FLOW_REMOTE_CONTROL_ADDR",
      "FLOW_REMOTE_DATA_ADDR",
      "FLOW_REMOTE_CA",
      "FLOW_REMOTE_CERT",
      "FLOW_REMOTE_KEY",
      "FLOW_REMOTE_ATTACH_TIMEOUT_MS",
    ],
    journal: ["FLOW_JOURNAL_ADDR", "FLOW_JOURNAL_HTTP_ADDR", "FLOW_JOURNAL_DATA_DIR"],
  };
  return (sectEnv[sect] ?? []).some((name) => envSet.value.has(name));
}

async function onSave(): Promise<void> {
  if (!copy.value) return;
  saving.value = true;
  try {
    const view = await api.updateConfig(copy.value);
    original.value = view.config;
    copy.value = deepCloneJson(view.config) as FlowConfig;
    configPath.value = view.config_path;
    envOverrides.value = view.env_overrides;
    toast.success("配置已保存，重启 flow 后生效");
  } catch (e) {
    toast.error(errText(e));
  } finally {
    saving.value = false;
  }
}

async function onReset(): Promise<void> {
  if (!original.value) return;
  if (!(await confirmDialog("确定放弃所有未保存的修改？"))) return;
  copy.value = deepCloneJson(original.value) as FlowConfig;
}
</script>

<template>
  <BasicPage title="设置" description="管理环境与凭据，配置服务和执行器。">
    <template #actions>
      <span v-if="configTab && configPath" class="config-path" :title="configPath">{{
        configPath
      }}</span>
      <AppButton v-if="configTab && dirty" variant="ghost" :disabled="saving" @click="onReset"
        >放弃修改</AppButton
      >
      <AppButton
        v-if="configTab"
        variant="primary"
        :disabled="saving || !dirty || loading"
        @click="onSave"
      >
        {{ saving ? "保存中…" : "保存（重启后生效）" }}
      </AppButton>
    </template>
    <Separator class="mb-4" />
    <TwoCol>
      <template #aside>
        <select class="settings-picker" aria-label="设置分区" :value="activeTab" @change="selectTab(($event.target as HTMLSelectElement).value as SettingsTab)">
          <option v-for="tab in visibleTabs" :key="tab.id" :value="tab.id">{{ tab.label }}</option>
        </select>
        <div class="settings-tabs" aria-orientation="vertical" role="tablist" aria-label="设置分区" @keydown="navigateTabs">
          <template v-for="(tab,index) in visibleTabs" :key="tab.id">
          <span v-if="index===0 || index===3" class="group-title">{{ index ? "系统配置" : "环境与凭据" }}</span>
          <AppButton
            :id="`settings-tab-${tab.id}`"
            class="settings-tab"
            variant="ghost"
            role="tab"
            :aria-selected="activeTab === tab.id"
            aria-controls="settings-panel"
            :tabindex="activeTab === tab.id ? 0 : -1"
            @click="selectTab(tab.id)"
          >
            <component :is="tab.icon" class="size-4" />
            {{ tab.label }}
          </AppButton>
          </template>
        </div>
      </template>
    <div
      id="settings-panel"
      :aria-labelledby="`settings-tab-${activeTab}`"
      role="tabpanel"
      class="settings-panel"
    >
      <EnvironmentSettings
        v-if="catalogTab"
        :mode="catalogTab"
        :overrides="envOverrides"
        @open="selectTab"
        @manage-environments="selectTab('environments')"
      />
      <template v-if="configTab">
        <section v-if="activeTab === 'service'" class="card">
          <div class="card-head">
            <h3>服务连接</h3><span class="env-tag">仅当前浏览器</span>
            <code>{{ rpcUrl() }}</code>
          </div>
          <div class="field">
            <label for="connection-rpc">RPC 地址</label>
            <input
              id="connection-rpc"
              v-model="connectionRpc"
              placeholder="ws://127.0.0.1:9802"
              spellcheck="false"
            />
          </div>
          <div class="field">
            <label for="connection-http">HTTP 地址</label>
            <input
              id="connection-http"
              v-model="connectionHttp"
              placeholder="http://127.0.0.1:9803"
              spellcheck="false"
            />
            <div class="help">
              服务可独立运行；地址保存在当前浏览器，保存后刷新连接。同时清空两个地址且不填令牌，会恢复部署默认连接与令牌。
            </div>
          </div>
          <div v-if="connectionError" role="alert">{{ connectionError }}</div>
          <div class="field">
            <label for="connection-token">API token</label>
            <input
              id="connection-token"
              v-model="connectionToken"
              :disabled="clearToken"
              :placeholder="apiToken() ? '已设置，留空保留' : '输入 API 令牌'"
              type="password"
              autocomplete="off"
              spellcheck="false"
            />
            <div class="help">填管理令牌，或管理员发给你的 key。只保存在当前浏览器。
              <label v-if="hasBrowserToken" class="switch"><input v-model="clearToken" type="checkbox" />清除本机令牌，恢复部署默认值</label>
            </div>
          </div>
          <AppButton @click="saveConnection">保存并连接</AppButton>
        </section>

        <div v-if="envOverrides.length" class="env-banner">
          部署环境变量会覆盖配置文件。
          <AppButton variant="link" @click="selectTab('variables')">查看部署覆盖</AppButton>
        </div>

        <div v-if="loading" class="empty">加载中…</div>
        <div v-else-if="loadError" class="empty">
          加载配置失败：{{ loadError }}
          <AppButton @click="onRetryLoad">重试</AppButton>
        </div>
        <template v-else>
          <section v-for="s in visibleSections" :key="s.sect" class="card">
            <div class="card-head">
              <h3>{{ s.label }}</h3><span class="env-tag">重启后生效</span>
              <span v-if="isOverridden(s.sect)" class="env-tag">有环境变量覆盖</span>
            </div>
            <div v-for="f in s.fields" :key="f.key" class="field">
              <label :for="`cfg-${s.sect}-${f.key}`">{{ f.label }}</label>
              <select v-if="f.type === 'enum'" :id="`cfg-${s.sect}-${f.key}`" v-model="model[s.sect][f.key]">
                <option v-for="o in f.options" :key="o" :value="o">{{ o }}</option>
              </select>
              <label v-else-if="f.type === 'bool'" class="switch">
                <input :id="`cfg-${s.sect}-${f.key}`" v-model="model[s.sect][f.key]" type="checkbox" />
                <span>{{ model[s.sect][f.key] ? "开启" : "关闭" }}</span>
              </label>
              <input
                v-else-if="f.deprecated"
                :id="`cfg-${s.sect}-${f.key}`" class="deprecated"
                :value="str(model[s.sect][f.key])"
                disabled
                spellcheck="false"
              />
              <input
                v-else
                :id="`cfg-${s.sect}-${f.key}`" v-model="model[s.sect][f.key]"
                :type="f.type === 'number' ? 'number' : f.type === 'password' ? 'password' : 'text'"
                :placeholder="f.type === 'password' ? '已设置（不回显）' : ''"
                spellcheck="false"
              />
              <div v-if="f.help" class="help">{{ f.help }}</div>
            </div>

            <!-- execution.remote 嵌套块：wss_addr 与 agents 凭据成对；整包 config.update 时分区替换 -->
            <template v-if="s.sect === 'execution'">
              <template v-if="remoteCfg">
                <div class="field">
                  <label for="remote-wss">WSS 接入地址</label>
                  <input id="remote-wss" v-model="remoteCfg.wss_addr" placeholder="缺省关闭" spellcheck="false" />
                  <div class="help">
                    代理终止 TLS 场景的附加承载（execution.remote.wss_addr），与下方 agent
                    凭据成对配置
                  </div>
                </div>
                <div class="field">
                  <label>WSS agent 凭据</label>
                  <div class="agents">
                    <div v-for="(a, i) in remoteCfg.agents ?? []" :key="i" class="agent-row">
                      <input v-model="a.id" aria-label="Agent ID" placeholder="Agent ID" spellcheck="false" />
                      <input v-model="a.token" type="password" autocomplete="new-password" aria-label="Agent 令牌" placeholder="Agent 令牌" spellcheck="false" />
                      <AppButton variant="link-danger" @click="removeAgent(i)">删除</AppButton>
                    </div>
                    <AppButton @click="addAgent">添加凭据</AppButton>
                  </div>
                  <div class="help">
                    execution.remote.agents：token→agent_id 显式映射；id 与 token 表内不得重复
                  </div>
                </div>
                <div class="field">
                  <label for="remote-data">data 地址</label>
                  <input
                    id="remote-data" class="deprecated"
                    :value="str(remoteCfg.data_addr)"
                    disabled
                    spellcheck="false"
                  />
                  <div class="help">已废弃，仅存量兼容（v3 收敛为单条 TLS 连接，值被忽略）</div>
                </div>
              </template>
              <div v-else class="help remote-empty">
                execution.remote 未配置（mode=remote 需要 control 地址与证书三件套），WSS
                接入暂不可编辑
              </div>
            </template>
            <!-- harness.agent 嵌套块：base_url/model 成对启用；api_key 不在这里（节点参数引用密钥名） -->
            <template v-if="s.sect === 'harness'">
              <p class="muted">模型密钥由节点按名称引用。<AppButton variant="link" @click="selectTab('secrets')">管理密码与密钥</AppButton></p>
              <div class="field">
                <label for="harness-base_url">base_url</label>
                <input
                  id="harness-base_url" v-model="harnessAgent.base_url"
                  placeholder="https://api.deepseek.com/v1"
                  spellcheck="false"
                />
                <div class="help">
                  与 model 成对配置才启用；都留空 = 关闭内置 agent（http(s)、禁 userinfo/query）
                </div>
              </div>
              <div class="field">
                <label for="harness-model">model</label>
                <input
                  id="harness-model" v-model="harnessAgent.model"
                  placeholder="deepseek-chat"
                  spellcheck="false"
                />
              </div>
              <div class="field">
                <label for="harness-api">api</label>
                <select id="harness-api" v-model="harnessAgent.api">
                  <option :value="null">openai（默认）</option>
                  <option value="openai">openai</option>
                  <option value="anthropic">anthropic</option>
                </select>
                <div class="help">openai = OpenAI 兼容端点；anthropic = Anthropic 端点</div>
              </div>
              <div class="field">
                <label for="harness-proxy">proxy</label>
                <input
                  id="harness-proxy" v-model="harnessAgent.proxy"
                  placeholder="http://127.0.0.1:7890"
                  spellcheck="false"
                />
                <div class="help">
                  LLM 出口代理（http(s)、禁 userinfo/query——代理凭据不进请求/journal）
                </div>
              </div>
              <div class="field">
                <label for="harness-max_turns">max_turns</label>
                <input
                  id="harness-max_turns" v-model.number="harnessAgent.max_turns"
                  type="number"
                  placeholder="50（1..=200）"
                />
              </div>
              <div class="field">
                <label for="harness-max_tool_calls_per_turn">max_tool_calls_per_turn</label>
                <input
                  id="harness-max_tool_calls_per_turn" v-model.number="harnessAgent.max_tool_calls_per_turn"
                  type="number"
                  placeholder="conga 默认（1..=100）"
                />
              </div>
              <p class="help">输出长度由模型 API 决定，不发送 max_tokens 限制。</p>
              <div class="field">
                <label for="harness-tool_timeout_secs">tool_timeout_secs</label>
                <input
                  id="harness-tool_timeout_secs" v-model.number="harnessAgent.tool_timeout_secs"
                  type="number"
                  placeholder="无引擎级工具超时（取消/超时由 executor 杀进程组）"
                />
              </div>
            </template>
          </section>
        </template>
      </template>
      <template v-if="activeTab === 'custom-nodes'">
        <section class="card">
          <div class="card-head">
            <h3>自定义节点</h3>
            <AppButton variant="ghost" :disabled="customNodeBusy" @click="loadCustomNodes">刷新清单</AppButton>
            <AppButton variant="ghost" @click="recheckCustomNodes">重校验发布定义</AppButton>
          </div>
          <form class="field" @submit.prevent="installCustomNode">
            <label for="custom-node-source">宿主上的自定义节点包目录</label>
            <input
              id="custom-node-source"
              v-model="customNodeSource"
              placeholder="/absolute/path/to/custom-node"
              :disabled="!!customNodePending"
              required
            />
            <label
              ><input v-model="customNodeReplace" type="checkbox" :disabled="!!customNodePending" />
              替换已有自定义节点</label
            >
            <AppButton type="submit" :disabled="!!customNodePending || !customNodeSource.trim()"
              >安装自定义节点</AppButton
            >
          </form>
          <div v-if="customNodeMutationError" role="alert" class="empty">{{ customNodeMutationError }}</div>
          <div v-if="customNodePending" class="field">
            <code>请求 ID：{{ customNodePending.requestId }}</code>
            <p>响应未确认时，可使用原请求重试。</p>
            <AppButton :disabled="customNodeBusy" @click="runCustomNodeMutation">按原参数重试</AppButton>
            <AppButton
              variant="ghost"
              :disabled="customNodeBusy"
              @click="
                customNodePending = null;
                customNodeMutationError = '';
              "
              >结束本次操作</AppButton
            >
          </div>
          <div v-if="customNodeError" class="empty">自定义节点清单加载失败：{{ customNodeError }}</div>
          <div v-else-if="customNodes.length === 0" class="empty">
            暂无已部署的自定义节点包。
          </div>
          <div v-else class="table-shell">
          <table class="data-table">
            <thead>
              <tr>
                <th>自定义节点包</th>
                <th>版本</th>
                <th>节点类型</th>
                <th>状态</th>
                <th>配置项</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="p in customNodes" :key="p.source">
                <td>
                  <code>{{ p.id }}</code>
                </td>
                <td>{{ p.version }}</td>
                <td>{{ (p.node_types ?? []).join(", ") }}</td>
                <td>
                  {{
                    p.load_state === "broken"
                      ? "损坏"
                      : p.load_state === "conflict"
                        ? "冲突"
                        : "已加载"
                  }}{{ p.running ? " · 运行中" : "" }}{{ p.draining ? " · 排空中" : "" }}
                  <div v-if="p.load_error">{{ p.load_error }}</div>
                  <div v-if="p.service && !p.node_types?.length">仅常驻服务 · 管理员启动</div>
                  <div v-else-if="p.load_state === 'loaded'">
                    {{ p.grant_state === "granted" ? "已授权" : p.grant_state === "hash_changed" ? "内容已变化 · 待重新授权" : "待授权" }}
                  </div>
                  <div v-if="p.entry_contained === false">入口位于包目录外</div>
                  <div v-if="p.entry_symlink">入口是符号链接</div>
                  <div v-if="p.entry_oversize">入口超过 256 MiB</div>
                </td>
                <td>{{ (p.config_fields ?? []).map((f) => f.key).join(", ") || "—" }}</td>
                <td>
                  <CustomNodeGrant
                    v-if="p.can_grant && p.load_state === 'loaded' && p.node_types?.length && p.permissions && p.content_hash"
                    :key="p.content_hash"
                    :pkg="p"
                    :disabled="!!customNodePending"
                    @refresh="loadCustomNodes"
                  />
                  <AppButton
                    variant="ghost"
                    :disabled="!!customNodePending || p.id_matches_directory === false"
                    @click="uninstallCustomNode(p)"
                    >{{ p.running ? "停止并卸载" : "卸载" }}</AppButton
                  >
                  <div v-if="p.id_matches_directory === false">
                    目录名与包 ID 不一致，请手工处理：{{ p.source }}
                  </div>
                </td>
              </tr>
            </tbody>
          </table>
          </div>
          <div v-if="customNodeViolations && customNodeViolations.length > 0" class="empty">
            {{ customNodeViolations.length }} 处已发布定义与当前节点包不符（详见运行日志）：
            <ul>
              <li v-for="v in customNodeViolations.slice(0, 5)" :key="`${v.workflow_id}:${v.node_id}`">
                {{ v.workflow_id }} v{{ v.version }} · {{ v.node_id }}（{{ v.node_type }}）：{{
                  v.reason
                }}
              </li>
            </ul>
          </div>
          <div v-else-if="customNodeViolations" class="env-tag">全部已发布定义与当前节点包一致</div>
        </section>

        <ResidentServicesPanel ref="residentPanel" />
      </template>
    </div>
    </TwoCol>
  </BasicPage>
</template>

<style scoped>
.settings-body {
  display: flex;
  flex: 1;
  min-height: 0;
  flex-direction: column;
  gap: 1rem;
}

.settings-nav-wrap {
  min-width: 0;
}

.settings-tabs {
  display: flex;
  gap: 0.25rem;
  overflow-x: auto;
}

.settings-tab {
  justify-content: flex-start;
  gap: 0.5rem;
}

.settings-tabs button[aria-selected="true"] {
  background: color-mix(in oklch, var(--primary) 8%, transparent);
  color: var(--primary);
  font-weight: 600;
}

.settings-panel {
  display: flex;
  flex: 1;
  flex-direction: column;
  gap: 14px;
  min-width: 0;
  padding: 0.25rem;
}

@media (min-width: 1024px) {
  .settings-body {
    flex-direction: row;
    gap: 3rem;
  }

  .settings-nav-wrap {
    position: sticky;
    top: 0;
    width: 16rem;
    flex: none;
    align-self: flex-start;
  }

  .settings-tabs {
    flex-direction: column;
    overflow: visible;
  }

  .settings-tab {
    width: 100%;
  }
}

.config-path {
  font-family: var(--mono);
  font-size: 13px;
  color: var(--text3);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  max-width: 380px;
}

.env-banner {
  padding: 8px 12px;
  border: 1px solid var(--warn);
  border-radius: 8px;
  background: color-mix(in srgb, var(--warn) 12%, transparent);
  font-size: 13px;
}

.env-banner code {
  font-family: var(--mono);
}

.card {
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: calc(var(--radius) + 4px);
  padding: 1.25rem 1.5rem;
  box-shadow: 0 1px 2px var(--shadow);
}

.card-head {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 10px;
}

.card-head h3 {
  margin: 0;
  font-size: 16px;
}

.env-tag {
  font-size: 13px;
  color: var(--text3);
  border: 1px solid var(--border);
  border-radius: 999px;
  padding: 1px 8px;
}

.field {
  display: grid;
  grid-template-columns: minmax(135px, 24%) minmax(0,1fr);
  align-items: center;
  gap: 10px;
  padding: 9px 0;
}

.field label {
  color: var(--text2);
  font-size: 13px;
}

.field input[type="text"],
.field input[type="number"],
.field input[type="password"],
.field select {
  background: var(--surface2);
  border: 1px solid var(--border);
  border-radius: 7px;
  color: var(--text);
  padding: 9px 12px;
  font-size: 13px;
  font-family: var(--mono);
  width: 100%;
}

.field input:focus,
.field select:focus {
  outline: 2px solid var(--signal);
  border-color: var(--signal);
}

.field .help {
  grid-column: 2;
  color: var(--text3);
  font-size: 13px;
  margin-top: -4px;
}

.switch input[type="checkbox"] {width:18px; height:18px; min-height:0; accent-color:var(--primary);}
.switch {
  display: flex;
  align-items: center;
  gap: 8px;
  color: var(--text);
}

.agents {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.agent-row {
  display: grid;
  grid-template-columns: 1fr 1fr auto;
  gap: 6px;
  align-items: center;
}

/* 已废弃字段只读回显 */
.field input.deprecated {
  color: var(--text3);
}

.remote-empty {
  margin: 4px 0 0;
}

.table {
  width: 100%;
  border-collapse: collapse;
  font-size: 13px;
}

.table th {
  text-align: left;
  color: var(--text3);
  font-weight: 500;
  padding: 4px 8px;
  border-bottom: 1px solid var(--border);
}

.table td {
  padding: 6px 8px;
  border-bottom: 1px solid var(--border);
}

.help {
  color: var(--text3);
  font-size: 13px;
  margin: 8px 0 0;
}

.empty {
  color: var(--text3);
  font-size: 13px;
  padding: 8px 0;
}

.group-title { color: var(--text2); font-size: 13px; margin: 8px 10px; }
.group-title:not(:first-child) { margin-top: 24px; }
.settings-tab { height: 42px; font-size: 14px; }
.settings-picker { display: none; }
.card-head { flex-wrap: wrap; overflow-wrap: anywhere; }
.card { min-width: 0; overflow-x: auto; }
.field > * { min-width: 0; overflow-wrap: anywhere; }
@media(max-width: 1023px) {
  .settings-tabs { display: none; }
  .settings-picker { display: block; width: 100%; min-height: 44px; }
}
@media(max-width: 767px) {
  .card { padding: 16px; }
  .field, .agent-row { grid-template-columns: minmax(0,1fr); gap: 6px; }
  .field .help { grid-column: 1; margin-top: 0; }
  .field input:not([type=checkbox]), .field select { font-size: 16px; min-height: 44px; }
}
</style>
