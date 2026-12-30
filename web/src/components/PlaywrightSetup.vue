<script setup lang="ts">
import { Channel, invoke } from "@tauri-apps/api/core";
import { computed, onMounted, ref } from "vue";
import { grantCustomNode, listCustomNodes } from "../api/flow";
import { errText } from "../rpc/client";
import { newCapabilityId } from "../state/capabilities";
import { editor, validateNow } from "../state/editor";
import { commit } from "../state/history";
import type { CustomNodePackageInfo } from "../types";
import AppButton from "./AppButton.vue";

const props = defineProps<{ pkg?: CustomNodePackageInfo; browser?: string; empty?: boolean }>();
const emit = defineEmits<{ example: [script: string] }>();
const found = ref<CustomNodePackageInfo>();
const pkg = computed(() => props.pkg ?? found.value);
const admin = ref(false);
const selected = ref("chromium");
const browser = computed(() => props.browser ?? selected.value);
const busy = ref(false);
const status = ref("");
const error = ref("");
const url = ref("");
const selector = ref("");
function insertBrowserAction() {
  const target = url.value.trim();
  if (!URL.canParse(target) || !["https:", "http:"].includes(new URL(target).protocol)) {
    error.value = "请输入完整的 http 或 https 网址";
    return;
  }
  error.value = "";
  const read = selector.value.trim()
    ? "return { text: await page.locator(" + JSON.stringify(selector.value.trim()) + ").first().innerText() };"
    : "return { title: await page.title(), url: page.url() };";
  emit("example", "await page.goto(" + JSON.stringify(target) + ");\n" + read);
}
const example =
  "await page.setContent('<title>Flow OK</title>');\nreturn { title: await page.title() };";

async function load() {
  const result = await listCustomNodes();
  admin.value = result.can_grant;
  found.value = result.plugins.find((p) => p.id === "playwright" && p.origin === "bundled");
}
onMounted(() => {
  if (!props.pkg)
    void load().catch((e) => {
      error.value = errText(e);
    });
});

async function grant() {
  if (!pkg.value || busy.value) return;
  busy.value = true;
  error.value = "";
  try {
    await grantCustomNode(pkg.value, ["pw-exec"]);
    await load();
  } catch (e) {
    error.value = errText(e);
  } finally {
    busy.value = false;
  }
}

async function prepare() {
  if (busy.value) return;
  const target = browser.value;
  busy.value = true;
  error.value = "";
  status.value = "正在检查 " + target + "…";
  try {
    const progress = new Channel<string>();
    progress.onmessage = (text) => {
      status.value = text;
    };
    await invoke("flow_prepare_playwright", {
      browser: target,
      hash: pkg.value?.content_hash,
      progress,
    });
    status.value = target + " 离线页面自检通过";
  } catch (e) {
    status.value = "";
    error.value = errText(e);
  } finally {
    busy.value = false;
  }
}

const permissions = computed(() => editor.definitionOptions.permissions);
const executable = computed(
  () => pkg.value?.permissions?.capabilities?.find((c) => c.id === "pw-exec")?.executable,
);
const allowed = computed(() =>
  permissions.value?.allow.some(
    (c) =>
      c.action === "exec" &&
      c.executable === executable.value &&
      Array.isArray(c.argv_exact) &&
      c.argv_exact.length === 1 &&
      c.argv_exact[0] === "runtime/wrapper.js",
  ),
);
function allow() {
  if (allowed.value || typeof executable.value !== "string") return;
  commit();
  const options = editor.definitionOptions;
  options.permissions ??= { version: 1, mode: "execute", allow: [] };
  const rules = options.permissions.allow;
  rules.push({
    id: newCapabilityId(
      "exec",
      rules.map((c) => c.id),
    ),
    action: "exec",
    executable: executable.value,
    argv_exact: ["runtime/wrapper.js"],
    approval: "auto",
  });
  validateNow();
}
</script>

<template>
  <section
    v-if="pkg || error"
    class="grid gap-2 rounded-md border p-3 text-sm"
    aria-label="内置 Playwright"
  >
    <template v-if="pkg">
      <template v-if="!props.pkg">
        <strong>内置 Playwright</strong>
        <p>脚本能以当前账号读写文件、访问网络和启动程序。仅运行可信脚本。</p>
        <code class="break-all text-xs">{{ executable }} runtime/wrapper.js</code>
      </template>
      <p v-if="pkg.paused">节点已暂停，请到设置中的「自定义节点与服务」恢复。</p>
      <template v-else-if="pkg.grant_state !== 'granted'">
        <p v-if="!admin">请联系管理员审核节点包权限。</p>
        <template v-else>
          <code class="break-all text-xs">当前版本 {{ pkg.content_hash }}</code>
          <AppButton :disabled="busy" @click="grant"
            >确认授权当前节点包执行脚本（pw-exec）</AppButton
          >
        </template>
      </template>
      <template v-else>
        <div class="flex flex-wrap items-center gap-2">
          <select v-if="!props.browser" v-model="selected" :disabled="busy" aria-label="浏览器">
            <option value="chromium">Chromium</option>
            <option value="firefox">Firefox</option>
            <option value="webkit">WebKit</option>
          </select>
          <AppButton :disabled="busy" @click="prepare">检查 {{ browser }}</AppButton>
          <span class="text-xs text-muted-foreground"
            >Chromium 可直接离线运行，Firefox 和 WebKit 需 Full 版</span
          >
        </div>
        <template v-if="props.browser">
          <p v-if="permissions && permissions.mode !== 'execute'">
            当前工作流处于 {{ permissions.mode }} 模式，请单独核对工作流权限。
          </p>
          <AppButton v-else-if="!allowed && executable" @click="allow"
            >允许此工作流自动调用上述脚本入口</AppButton
          >
          <p v-else-if="allowed">已配置工作流执行权限</p>
          <template v-if="empty">
            <AppButton @click="emit('example', example)">填入离线示例</AppButton>
            <details>
              <summary>用网址生成读取步骤</summary>
              <div class="grid gap-2 pt-2">
                <label>网址 <input v-model="url" type="url" placeholder="https://example.com" /></label>
                <label>元素选择器 <input v-model="selector" placeholder="可选，如 h1，留空读取标题" /></label>
                <AppButton type="button" @click="insertBrowserAction">填入脚本</AppButton>
              </div>
            </details>
          </template>
        </template>
      </template>
    </template>
    <p v-if="status" role="status">{{ status }}</p>
    <p v-if="error" role="alert" class="whitespace-pre-wrap break-words text-destructive">
      {{ error }}
    </p>
  </section>
</template>
