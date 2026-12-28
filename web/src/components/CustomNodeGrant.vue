<script setup lang="ts">
import { ref } from "vue";
import { customNodeDeployment, grantCustomNode } from "../api/flow";
import type { CustomNodePackageInfo } from "../types";
import { errText } from "../rpc/client";
import { capabilityActionLabel } from "../state/labels";
import { toast } from "../state/toast";
import AppButton from "./AppButton.vue";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "./ui/dialog";

const props = defineProps<{ pkg: CustomNodePackageInfo; disabled: boolean }>();
const emit = defineEmits<{ refresh: [] }>();
const open = ref(false);
const selected = ref<string[]>([]);
const confirmed = ref(false);
const busy = ref(false);
const error = ref("");
const readiness = ref("");

function review() {
  const current = new Set(props.pkg.grant?.capabilities.map((c) => c.id));
  selected.value = (props.pkg.permissions?.capabilities ?? [])
    .filter((c) => c.required || current.has(c.id))
    .map((c) => c.id);
  confirmed.value = false;
  error.value = "";
  open.value = true;
}

async function grant() {
  if (busy.value || props.disabled || (props.pkg.permissions?.legacy && !confirmed.value)) return;
  busy.value = true;
  error.value = "";
  try {
    await grantCustomNode(props.pkg, selected.value);
    open.value = false;
    toast.success("已保存当前版本的节点包授权");
    emit("refresh");
  } catch (e) {
    error.value = errText(e);
  } finally {
    busy.value = false;
  }
}

async function checkDeployment() {
  busy.value = true;
  try {
    const d = await customNodeDeployment(props.pkg.id);
    if (d.content_hash !== props.pkg.content_hash) readiness.value = "内容已变化，请刷新清单";
    else if (d.draining) readiness.value = "正在排空，暂停新调度";
    else if (d.paused) readiness.value = "节点包已暂停，请刷新清单";
    else if (d.mode === "local") readiness.value = "本地已加载 · 派发时复核权限和内容";
    else {
      const ready = Object.keys(d.agents).filter((id) => d.agents[id] === "ready");
      readiness.value = ready.length ? "可调度 Agent · " + ready.join("、") : "暂无已就绪的 Agent";
    }
  } catch (e) {
    readiness.value = errText(e);
  } finally {
    busy.value = false;
  }
}
</script>

<template>
  <AppButton :disabled="disabled || busy" @click="review">审核权限</AppButton>
  <template
    v-if="
      pkg.grant &&
      !pkg.draining &&
      !pkg.paused &&
      pkg.origin !== 'override' &&
      pkg.origin !== 'bundled'
    "
  >
    <AppButton variant="ghost" :disabled="busy || disabled" @click="checkDeployment"
      >检查调度</AppButton
    >
    <div v-if="readiness" role="status" class="w-full text-xs text-muted-foreground">
      {{ readiness }}
    </div>
  </template>
  <Dialog
    :open="open"
    @update:open="
      (v) => {
        if (!busy) open = v;
      }
    "
  >
    <DialogContent :show-close-button="!busy" class="max-h-[85vh] overflow-y-auto">
      <DialogHeader>
        <DialogTitle>审核权限 · {{ pkg.id }}</DialogTitle>
        <DialogDescription
          >v{{ pkg.version }} · 管理员授权仅影响新运行。请核对包来源和内容哈希。</DialogDescription
        >
      </DialogHeader>
      <div class="break-all text-xs text-muted-foreground">
        <p>{{ pkg.source }}</p>
        <code>{{ pkg.content_hash }}</code>
      </div>
      <p v-if="pkg.grant_state === 'hash_changed'" class="text-sm text-destructive">
        节点包内容已变化，旧授权不适用于此版本。
      </p>
      <p v-if="pkg.id === 'playwright'" class="text-sm">
        脚本能以当前账号读写文件、访问网络和启动程序。取消可选能力不会隔离脚本，仅运行可信脚本。
      </p>
      <label v-if="pkg.permissions?.legacy" class="text-sm">
        <input v-model="confirmed" type="checkbox" :disabled="busy" />
        我已核对旧包来源，确认接受未声明能力范围的执行风险。
      </label>
      <template v-else>
        <p class="text-sm">
          必需能力已勾选。可取消全部可选项。进程实际访问范围仍受宿主系统策略约束。
        </p>
        <label
          v-for="cap in pkg.permissions?.capabilities"
          :key="cap.id"
          class="rounded-md border p-3 text-sm"
        >
          <input
            v-model="selected"
            type="checkbox"
            :value="cap.id"
            :disabled="busy || cap.required"
          />
          {{ capabilityActionLabel(cap.action) }} · {{ cap.id }} ·
          {{ cap.required ? "必需" : "可选" }}
          <code class="mt-1 block break-all text-xs text-muted-foreground">{{
            JSON.stringify(cap)
          }}</code>
        </label>
        <p v-if="!selected.length" class="text-sm">允许调用此节点包，不授予额外能力。</p>
      </template>
      <p v-if="error" role="alert" class="text-sm text-destructive">{{ error }}</p>
      <DialogFooter>
        <AppButton :disabled="busy" @click="open = false">取消</AppButton>
        <AppButton
          variant="primary"
          :disabled="busy || disabled || (pkg.permissions?.legacy && !confirmed)"
          @click="grant"
        >
          {{ busy ? "保存中…" : "确认授权" }}
        </AppButton>
      </DialogFooter>
    </DialogContent>
  </Dialog>
</template>
