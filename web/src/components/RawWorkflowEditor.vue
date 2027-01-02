<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from "vue";
import { Braces, Check, AlignLeft } from "@lucide/vue";
import { applyDefinition, canvasSource } from "../state/apply-definition";
import { confirmDialog } from "../state/modal";
import { errText } from "../rpc/client";
import { parseRawDefinition } from "../state/raw-definition";
import CodeEditor from "./CodeEditor.vue";
import AppButton from "./AppButton.vue";

const emit = defineEmits<{ draft: [source: string | null] }>();
const baseline = ref(canvasSource());
const raw = ref(baseline.value);
const pending = computed(() => raw.value !== baseline.value);
const error = ref("");
const applying = ref(false);
let disposed = false;
onUnmounted(() => {
  disposed = true;
});
watch(
  () => (pending.value ? raw.value : null),
  (source) => emit("draft", source),
  { immediate: true, flush: "sync" },
);
watch(canvasSource, (value) => {
  if (!pending.value) reset(value);
});
watch(raw, () => {
  error.value = "";
});
const shape = computed(() => {
  try {
    const { nodes, edges } = parseRawDefinition(raw.value);
    return { label: nodes.length + " 个节点 · " + edges.length + " 条连线", invalid: false };
  } catch (e) {
    return { label: errText(e), invalid: true };
  }
});
function reset(value: string) {
  baseline.value = value;
  raw.value = value;
  error.value = "";
}
function format() {
  try {
    raw.value = JSON.stringify(JSON.parse(raw.value), null, 2);
  } catch (e) {
    error.value = errText(e);
  }
}
async function apply(): Promise<boolean> {
  if (applying.value) return false;
  if (!pending.value) return true;
  applying.value = true;
  const source = raw.value;
  try {
    await applyDefinition(
      source,
      () => !disposed && source === raw.value && baseline.value === canvasSource(),
    );
    reset(canvasSource());
    return true;
  } catch (e) {
    error.value = errText(e);
    return false;
  } finally {
    applying.value = false;
  }
}
async function discard() {
  if (await confirmDialog("放弃尚未应用的 JSON 草稿？")) reset(canvasSource());
}
defineExpose({
  apply,
  shape,
  replaceDraft: (value: string) => {
    raw.value = value;
  },
});
</script>

<template>
  <section class="json-pane" aria-label="工作流 JSON">
    <div class="raw-toolbar">
      <Braces :size="17" /><strong>workflow.json</strong>
      <span>{{ pending ? "草稿未应用" : "已同步画布" }}</span>
      <AppButton variant="ghost" :disabled="applying" @click="format"
        ><AlignLeft />格式化</AppButton
      >
      <AppButton v-if="pending" :disabled="applying" @click="discard">放弃 JSON 草稿</AppButton>
    </div>
    <CodeEditor v-model="raw" height="100%" />
    <div class="raw-toolbar">
      <span v-if="error || shape.invalid" role="alert">{{ error || shape.label }}</span>
      <span v-else>{{ shape.label }}</span>
      <AppButton variant="primary" :disabled="!pending || applying || shape.invalid" @click="apply"
        ><Check />{{ applying ? "校验中…" : "校验并应用" }}</AppButton
      >
    </div>
  </section>
</template>
<style scoped>
.json-pane {
  display: flex;
  flex-direction: column;
  min-width: 0;
  background: var(--surface);
}
.json-pane :deep(.code-editor) {
  flex: 1;
  min-height: 0;
  border-radius: 0;
  border-inline: none;
}
.raw-toolbar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  padding: 9px 16px;
  font-size: 13px;
}
.raw-toolbar span {
  flex: 1;
  font-size: 12px;
  color: var(--text2);
  min-width: 100px;
}
.raw-toolbar [role="alert"] {
  color: var(--danger);
  overflow-wrap: anywhere;
  max-height: 70px;
  overflow: auto;
}
</style>
