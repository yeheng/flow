<script setup lang="ts">
import { computed, ref, watch } from "vue";
import { invoke } from "@tauri-apps/api/core";
import { CheckCircle2, FolderOpen, Plus, RefreshCw } from "@lucide/vue";
import * as api from "../api/flow";
import { errText, RpcError } from "../rpc/client";
import { isDesktop } from "../platform";
import { loadNodeTypes } from "../state/editor";
import { confirmDialog } from "../state/modal";
import { toast } from "../state/toast";
import type { CustomNodePackageInfo as Package, CustomNodeViolation } from "../types";
import AppButton from "./AppButton.vue";
import PlaywrightSetup from "./PlaywrightSetup.vue";
import CustomNodeGrant from "./CustomNodeGrant.vue";
import ResidentServicesPanel from "./ResidentServicesPanel.vue";
import { Input } from "./ui/input";
import { Badge } from "./ui/badge";

const props = defineProps<{ active: boolean }>();
const packages = ref<Package[]>([]);
const admin = ref(false);
const services = ref<InstanceType<typeof ResidentServicesPanel>>();
const loading = ref(false);
const loadError = ref("");
const query = ref("");
const violations = ref<CustomNodeViolation[]>();
const installing = ref(false);
const source = ref("");
const replace = ref(false);
const busy = ref(false);
const error = ref("");
type Mutation = { requestId: string } & (
  | { kind: "install"; source: string; replace: boolean }
  | { kind: "uninstall"; id: string; stopFirst: boolean }
);
const pending = ref<Mutation>();
const locked = computed(() => busy.value || !!pending.value || loading.value);
const enabled = computed(() =>
  packages.value
    .filter(
      (p) =>
        p.load_state === "loaded" &&
        p.grant_state === "granted" &&
        !p.paused &&
        !p.draining &&
        p.entry_executable !== false,
    )
    .flatMap((p) => p.node_types.map((type, i) => ({ type, name: p.node_labels?.[i] || type }))),
);
const visible = computed(() => {
  const q = query.value.trim().toLowerCase();
  return packages.value.filter((p) =>
    [p.id, p.name, ...p.node_types, ...(p.node_labels ?? [])].some((s) =>
      s.toLowerCase().includes(q),
    ),
  );
});
let generation = 0;
async function load() {
  const current = ++generation;
  loading.value = true;
  violations.value = undefined;
  try {
    const result = await api.listCustomNodes();
    if (current !== generation) return;
    packages.value = result.plugins;
    admin.value = result.can_grant;
    loadError.value = "";
  } catch (e) {
    if (current !== generation) return;
    admin.value = false;
    packages.value = [];
    loadError.value = errText(e);
  } finally {
    if (current === generation) loading.value = false;
  }
}
watch(
  () => props.active,
  (active) => {
    if (active) void load();
  },
  { immediate: true },
);

async function refresh() {
  await Promise.all([load(), services.value?.refresh(), loadNodeTypes()]);
}
async function pick() {
  try {
    const path = await invoke<string | null>("flow_pick_node_directory");
    if (path) source.value = path;
  } catch (e) {
    toast.error(errText(e));
  }
}
async function mutate() {
  const op = pending.value;
  if (!op || busy.value) return;
  busy.value = true;
  error.value = "";
  try {
    if (op.kind === "install") {
      const result = await api.installCustomNode(op.source, op.replace, op.requestId);
      query.value = source.value = "";
      installing.value = replace.value = false;
      toast.success(
        result.node_types?.length && result.grant_state !== "granted"
          ? "已安装，请审核权限后启用节点"
          : "已安装 " + result.plugin_id,
      );
      if (result.executor_reload_required) toast.info("执行器将在下次派发时轮换");
    } else {
      await api.uninstallCustomNode(op.id, op.stopFirst, op.requestId);
      toast.info("节点包已卸载，授权记录已保留");
    }
    pending.value = undefined;
  } catch (e) {
    error.value = errText(e);
    if (e instanceof RpcError && [-32012, -32602, -32021].includes(e.code))
      pending.value = undefined;
  } finally {
    await refresh();
    busy.value = false;
  }
}
async function install() {
  if (locked.value || !source.value.trim()) return;
  if (
    replace.value &&
    !(await confirmDialog("替换同名节点包？请先停止常驻服务。内容变化后需要重新审核权限。", {
      danger: true,
      confirmText: "替换",
    }))
  )
    return;
  pending.value = {
    kind: "install",
    source: source.value.trim(),
    replace: replace.value,
    requestId: crypto.randomUUID(),
  };
  await mutate();
}
async function uninstall(p: Package) {
  const action = p.running ? "停止并卸载" : "卸载";
  if (
    !(await confirmDialog(
      action + " " + p.id + "？授权记录会保留。仍有运行依赖此包时，需等待运行结束再卸载。",
      { danger: true, confirmText: action },
    ))
  )
    return;
  pending.value = {
    kind: "uninstall",
    id: p.directory_name ?? p.id,
    stopFirst: !!p.running,
    requestId: crypto.randomUUID(),
  };
  await mutate();
}
async function toggle(p: Package) {
  if (
    !p.paused &&
    !(await confirmDialog(
      "暂停 " + p.id + "？依赖此包的工作流将无法启动。已启动的运行和常驻服务会继续。",
      { confirmText: "暂停" },
    ))
  )
    return;
  busy.value = true;
  error.value = "";
  try {
    await api.setCustomNodeEnabled(p, !!p.paused);
  } catch (e) {
    error.value = errText(e);
  } finally {
    await load();
    busy.value = false;
  }
}
async function recheck() {
  busy.value = true;
  violations.value = undefined;
  try {
    violations.value = await api.recheckCustomNodes();
  } catch (e) {
    toast.error(errText(e));
  } finally {
    busy.value = false;
  }
}
</script>

<template>
  <section v-if="active" class="space-y-4 text-sm" aria-label="自定义节点与服务">
    <div class="flex flex-wrap items-center gap-2">
      <h2 class="mr-auto text-base font-semibold">自定义节点</h2>
      <AppButton variant="ghost" :disabled="loading || busy" @click="refresh">
        <RefreshCw :class="{ 'animate-spin': loading }" />刷新
      </AppButton>
      <AppButton v-if="admin" :disabled="locked" @click="recheck">检查已发布工作流</AppButton>
      <AppButton
        v-if="admin && !installing"
        variant="primary"
        :disabled="locked"
        @click="installing = true"
        ><Plus />安装节点包</AppButton
      >
    </div>
    <p v-if="loadError" role="alert" class="text-destructive">清单加载失败 · {{ loadError }}</p>
    <p v-else-if="loading && !packages.length" role="status">正在读取节点包…</p>
    <section v-else aria-label="已启用节点" class="rounded-xl border bg-card p-4">
      <h3 class="flex items-center gap-2 font-medium">
        <CheckCircle2 class="size-4 text-primary" />已启用节点 · {{ enabled.length }}
      </h3>
      <div v-if="enabled.length" class="mt-3 flex flex-wrap gap-2">
        <Badge
          v-for="node in enabled"
          :key="node.type"
          variant="secondary"
          class="max-w-full whitespace-normal break-all"
          :title="node.type"
          >{{ node.name }}</Badge
        >
      </div>
      <p v-else class="mt-2 text-muted-foreground">
        暂无已启用的节点。可在下方审核权限或恢复已暂停的节点包。
      </p>
    </section>
    <form
      v-if="installing && admin"
      class="space-y-3 rounded-xl border bg-card p-4"
      @submit.prevent="install"
    >
      <label for="package-source" class="font-medium">宿主上的自定义节点包目录</label>
      <p class="text-xs text-muted-foreground">
        选择包含 custom-node.toml 或 plugin.toml 的目录。{{
          isDesktop()
            ? "只安装来源可信的程序。"
            : "使用服务器可读取的路径，浏览器不会上传本地文件。"
        }}
      </p>
      <div class="flex flex-wrap gap-2">
        <Input
          id="package-source"
          v-model="source"
          placeholder="节点包目录路径"
          class="flex-1"
          :disabled="locked"
          required
        />
        <AppButton v-if="isDesktop()" type="button" :disabled="locked" @click="pick"
          ><FolderOpen />选择目录</AppButton
        >
      </div>
      <div class="flex flex-wrap items-center gap-2">
        <label class="mr-auto"
          ><input v-model="replace" type="checkbox" :disabled="locked" /> 替换已有节点包</label
        >
        <AppButton
          type="button"
          variant="ghost"
          :disabled="locked"
          @click="
            installing = replace = false;
            source = error = '';
          "
          >取消</AppButton
        >
        <AppButton type="submit" variant="primary" :disabled="locked || !source.trim()"
          >安装自定义节点</AppButton
        >
      </div>
    </form>
    <div v-if="error" role="alert" class="space-y-2 break-all rounded-lg border p-3">
      <p class="text-destructive">{{ error }}</p>
      <template v-if="pending">
        <p>操作结果未确认 · {{ pending.requestId }}</p>
        <AppButton :disabled="busy" @click="mutate">按原参数重试</AppButton>
        <AppButton
          variant="ghost"
          :disabled="busy"
          @click="
            pending = undefined;
            error = '';
          "
          >结束本次操作</AppButton
        >
      </template>
      <AppButton v-else variant="ghost" @click="error = ''">关闭</AppButton>
    </div>
    <div v-if="violations" role="status" class="rounded-lg border p-3">
      {{
        violations.length
          ? violations.length + " 处已发布定义与当前节点包不符"
          : "全部已发布定义与当前节点包一致"
      }}
      <ul class="max-h-48 overflow-auto break-all">
        <li v-for="v in violations" :key="[v.workflow_id, v.version, v.node_id].join('/')">
          {{ v.workflow_id }} v{{ v.version }} · {{ v.node_id }}（{{ v.node_type }}） ·
          {{ v.reason }}
        </li>
      </ul>
    </div>
    <div v-if="packages.length" class="flex flex-wrap items-center justify-between gap-2">
      <h3 class="font-medium">节点包 · {{ packages.length }}</h3>
      <Input
        v-model="query"
        class="max-w-64"
        aria-label="搜索节点包"
        placeholder="搜索包名、ID 或节点名称"
        type="search"
      />
    </div>
    <p v-if="packages.length && !visible.length" class="text-muted-foreground">没有匹配的节点包</p>
    <div
      v-if="visible.length"
      role="table"
      aria-label="节点包"
      class="divide-y rounded-xl border bg-card"
    >
      <div
        v-for="p in visible"
        :key="p.source"
        role="row"
        class="flex flex-wrap items-center gap-3 p-4"
      >
        <div role="cell" class="min-w-0 flex-[1_1_15rem] space-y-1.5 break-all">
          <div class="flex flex-wrap items-center gap-2">
            <strong class="font-medium">{{ p.name || p.id }}</strong>
            <span v-if="p.version" class="text-xs text-muted-foreground">v{{ p.version }}</span>
            <Badge v-if="p.origin === 'bundled' || p.origin === 'override'" variant="outline">{{
              p.origin === "bundled" ? "随应用安装" : "外部指定"
            }}</Badge>
            <Badge v-if="p.paused || p.draining" variant="secondary">{{
              p.draining ? "排空中" : "已暂停"
            }}</Badge>
          </div>
          <p class="text-xs text-muted-foreground">
            {{
              p.load_state === "broken" ? "损坏" : p.load_state === "conflict" ? "冲突" : "已加载"
            }}
            <span v-if="p.service && !p.node_types.length"> · 仅常驻服务</span>
            <span v-else-if="p.load_state === 'loaded'">
              ·
              {{
                p.grant_state === "granted"
                  ? "已授权"
                  : p.grant_state === "hash_changed"
                    ? "内容已变化，待重新授权"
                    : "待授权"
              }}</span
            >
            <span v-if="p.running"> · 运行中</span>
          </p>
          <div class="text-xs text-destructive">
            <p v-if="p.load_error">{{ p.load_error }}</p>
            <p v-if="p.entry_contained === false">入口位于包目录外</p>
            <p v-if="p.entry_symlink">入口是符号链接</p>
            <p v-if="p.entry_oversize">入口超过 256 MiB</p>
            <p v-if="p.entry_executable === false">入口缺少执行权限</p>
            <p v-if="p.id_matches_directory === false">目录名与包 ID 不一致，请在宿主上处理</p>
          </div>
          <details class="space-y-1 text-xs text-muted-foreground">
            <summary class="cursor-pointer">详情 · {{ p.id }}</summary>
            <p v-if="p.node_types.length">节点类型 · {{ p.node_types.join("、") }}</p>
            <p v-if="p.config_fields?.length">
              配置项 · {{ p.config_fields.map((f) => f.key).join("、") }}
            </p>
            <p>来源 · {{ p.source }}</p>
            <p v-if="p.content_hash">
              内容哈希 · <code>{{ p.content_hash }}</code>
            </p>
          </details>
          <PlaywrightSetup
            v-if="isDesktop() && p.origin === 'bundled' && p.id === 'playwright' && p.grant_state === 'granted' && !p.paused"
            :key="p.content_hash"
            :pkg="p"
          />
        </div>
        <div v-if="admin" role="cell" class="flex max-w-full flex-wrap items-center gap-2">
          <template
            v-if="
              p.load_state === 'loaded' && p.node_types.length && p.content_hash && p.permissions
            "
          >
            <CustomNodeGrant
              :key="p.content_hash + p.paused + p.draining"
              :pkg="p"
              :disabled="locked"
              @refresh="load"
            />
            <AppButton
              v-if="p.grant && p.paused !== undefined"
              :disabled="locked || p.draining"
              @click="toggle(p)"
              >{{ p.paused ? "恢复" : "暂停" }}</AppButton
            >
          </template>
          <AppButton
            v-if="(!p.origin || p.origin === 'directory') && p.id_matches_directory !== false"
            variant="link-danger"
            :disabled="locked"
            @click="uninstall(p)"
            >{{ p.running ? "停止并卸载" : "卸载" }}</AppButton
          >
        </div>
      </div>
    </div>
    <ResidentServicesPanel
      ref="services"
      :packages="packages"
      :can-manage="admin"
      @changed="load"
    />
  </section>
</template>
