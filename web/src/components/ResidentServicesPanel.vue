<script setup lang="ts">
import { computed, watch, ref, onMounted, onUnmounted } from "vue";
import { client, errText } from "../rpc/client";
import ResidentServiceFrame from "./ResidentServiceFrame.vue";
import type { CustomNodePackageInfo, ResidentService as Service } from "../types";
import AppButton from "./AppButton.vue";
import { Input } from "./ui/input";
const props = withDefaults(
  defineProps<{ packages?: CustomNodePackageInfo[]; canManage?: boolean }>(),
  { packages: () => [], canManage: true },
);
const emit = defineEmits<{ changed: [] }>();
const available = computed(() =>
  props.packages.filter(
    (p) => p.service && p.load_state === "loaded" && !p.draining && p.entry_executable !== false,
  ),
);
const services = ref<Service[]>([]),
  packageId = ref(""),
  error = ref(""),
  busy = ref(false);
const boundRun = ref(""),
  boundNode = ref("");
const selected = ref<Service | null>(null);
watch(
  [available, services],
  () => {
    const stopped = available.value.filter(
      (p) => !services.value.some((s) => s.plugin_id === p.id && s.alive),
    );
    if (!stopped.some((p) => p.id === packageId.value)) packageId.value = stopped[0]?.id ?? "";
  },
  { immediate: true },
);
let disposed = false;
function close() {
  selected.value = null;
}
async function refresh() {
  try {
    const r = await client.call<{ services: Service[] }>("services.list", {});
    if (disposed) return;
    error.value = "";
    services.value = r.services;
    if (
      selected.value &&
      !r.services.some((s) => s.instance === selected.value?.instance && s.alive)
    )
      close();
  } catch (e) {
    if (!disposed) error.value = errText(e);
  }
}
async function action(method: "services.start" | "services.stop", service?: Service) {
  busy.value = true;
  error.value = "";
  try {
    await client.call(
      method,
      service
        ? { plugin_id: service.plugin_id, instance: service.instance }
        : {
            plugin_id: packageId.value,
            ...(boundRun.value && boundNode.value
              ? { binding: { run_id: boundRun.value, node_id: boundNode.value } }
              : {}),
          },
    );
    if (!service) boundRun.value = boundNode.value = "";
    await refresh();
    emit("changed");
  } catch (e) {
    error.value = errText(e);
  } finally {
    busy.value = false;
  }
}
function open(service: Service) {
  close();
  selected.value = service;
}
defineExpose({ refresh });
onMounted(() => {
  void refresh();
});
onUnmounted(() => {
  disposed = true;
  close();
});
</script>
<template>
  <section
    v-if="available.length || services.length || error"
    class="resident-services space-y-2 rounded-xl border bg-card p-4"
  >
    <h3 class="font-medium">常驻服务</h3>
    <p class="text-xs text-muted-foreground">关闭页面后，已启动的服务仍会继续运行。</p>
    <form
      v-if="canManage && available.length"
      class="space-y-2"
      @submit.prevent="action('services.start')"
    >
      <div class="flex flex-wrap gap-2">
        <select
          v-model="packageId"
          class="min-w-0 max-w-full flex-1 rounded-md border bg-background px-2"
          required
          aria-label="常驻服务包"
          :disabled="busy"
        >
          <option disabled value="">没有可启动的服务</option>
          <option
            v-for="p in available"
            :key="p.id"
            :value="p.id"
            :disabled="services.some((s) => s.plugin_id === p.id && s.alive)"
          >
            {{ p.name === p.id ? p.id : p.name + " · " + p.id }}
          </option>
        </select>
        <AppButton type="submit" :disabled="busy || !packageId || !!boundRun !== !!boundNode"
          >启动服务</AppButton
        >
      </div>
      <details v-if="packageId" class="text-xs text-muted-foreground">
        <summary class="cursor-pointer">绑定工作流运行（可选）</summary>
        <div class="mt-2 flex flex-wrap gap-2">
          <Input
            v-model.trim="boundRun"
            aria-label="绑定运行"
            placeholder="运行 ID"
            :disabled="busy"
          />
          <Input
            v-model.trim="boundNode"
            aria-label="绑定节点"
            placeholder="节点 ID"
            :disabled="busy"
          />
        </div>
      </details>
    </form>
    <ul>
      <li
        v-for="s in services"
        :key="s.instance"
        class="flex flex-wrap items-center gap-2 break-all"
      >
        {{ s.plugin_id }} · {{ s.alive ? "运行中" : "已退出" }}
        <AppButton v-if="canManage && s.alive && s.ui" :disabled="busy" @click="open(s)"
          >打开界面</AppButton
        ><AppButton v-if="canManage" :disabled="busy" @click="action('services.stop', s)">{{
          s.alive ? "停止" : "移除"
        }}</AppButton>
      </li>
    </ul>
    <p v-if="error" role="alert" class="text-destructive">{{ error }}</p>
    <template v-if="selected?.ui"
      ><AppButton @click="close">关闭界面</AppButton
      ><ResidentServiceFrame
        :key="selected.instance"
        :service="selected"
        @ended="
          close();
          refresh();
          emit('changed');
        "
        @error="error = $event"
    /></template>
  </section>
</template>
