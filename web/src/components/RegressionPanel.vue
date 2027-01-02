<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from "vue";
import * as api from "../api/flow";
import { client, errText, StartUnknown } from "../rpc/client";
import { editor } from "../state/editor";
import { TERMINAL_RUN_STATUSES, runStatusLabel } from "../state/labels";
import { comparisonRows, normalizeFixtures, regressionBaseline } from "../state/regression";
import type { RunComparison, RunRecord } from "../types";
import AppButton from "./AppButton.vue";

const props = defineProps<{ workflowId: string; version: number; stale: boolean }>();
const emit = defineEmits<{ close: []; locate: [id: string] }>();
const dialog = ref<HTMLDialogElement>();
const runs = ref<RunRecord[]>([]);
const baseline = ref("");
const candidate = ref("");
const fixtures = ref("");
const busy = ref(false),
  error = ref("");
const report = ref<RunComparison>();
const unknown = ref<StartUnknown>();
const rows = computed(() => comparisonRows(report.value?.differences ?? []));
const labels = {
  passed: "验证通过",
  changed: "结果有变化",
  failed: "执行失败",
  inconclusive: "证据不足，无法验证",
  running: "正在验证",
};
const reasons: Record<string, string> = {
  missing_signal: "缺少人工输入",
  missing_fixture: "缺少历史响应",
  fingerprint_mismatch: "请求内容已变更",
  missing_plugin: "缺少节点包",
};
let closed = false;
onUnmounted(() => {
  closed = true;
});
onMounted(async () => {
  dialog.value?.showModal();
  busy.value = true;
  try {
    const list = await api
      .listRuns({ workflowId: props.workflowId, limit: 100 })
      .catch(
        async () => (await api.listRunsLite({ workflowId: props.workflowId, limit: 100 })).runs,
      );
    runs.value = list.filter(
      (r) => TERMINAL_RUN_STATUSES.has(r.status) && r.source !== "sub_workflow",
    );
    const successful = runs.value.filter(
      (r) => r.status === "succeeded" && !regressionBaseline(r.source_detail),
    );
    baseline.value =
      (successful.find((r) => r.workflow_version === editor.publishedVersion) ?? successful[0])
        ?.id ?? "";
  } catch (e) {
    error.value = errText(e);
  } finally {
    busy.value = false;
  }
});
function nodeAt(path: string) {
  return (
    editor.nodes.find((n) => path === "nodes." + n.id)?.id ??
    editor.nodes.find((n) => path === "nodes." + n.id + ".request")?.id
  );
}
async function verify() {
  if (busy.value || !baseline.value) return;
  busy.value = true;
  error.value = "";
  try {
    if (unknown.value) {
      const { scope, requestId } = unknown.value;
      const receipt = await client.call<{ result: { run_id: string } } | null>("command.status", {
        scope,
        request_id: requestId,
      });
      if (!receipt?.result) throw Error("尚未查到提交回执，请稍后再查。");
      candidate.value = receipt.result.run_id;
      unknown.value = undefined;
    } else if (!candidate.value) {
      const normalized = normalizeFixtures(fixtures.value);
      if (normalized.error) throw Error(normalized.error);
      candidate.value = (
        await api.startRegression(baseline.value, {
          workflowId: props.workflowId,
          version: props.version,
          draft: true,
          fixtures: normalized.fixtures ?? undefined,
        })
      ).run_id;
    }
    while (!closed) {
      const result = await api.compareRuns(baseline.value, candidate.value);
      if (result.complete) {
        report.value = result;
        break;
      }
      await new Promise((resolve) => setTimeout(resolve, 750));
    }
  } catch (e) {
    if (e instanceof StartUnknown) unknown.value = e;
    error.value = errText(e);
  } finally {
    busy.value = false;
  }
}
</script>
<template>
  <dialog ref="dialog" aria-label="草稿回归" @close="emit('close')">
    <h2>模拟运行 · v{{ version }}</h2>
    <p>复用历史输入和外部响应，不发送真实请求。子流程使用已发布版本。</p>
    <p v-if="stale" role="alert">当前画布已变化，本报告仅对应 v{{ version }}。</p>
    <label
      >历史基线
      <select v-model="baseline" :disabled="busy || !!candidate || !!unknown">
        <option value="">选择一次已结束的运行</option>
        <option v-for="r in runs" :key="r.id" :value="r.id">
          v{{ r.workflow_version }} · {{ runStatusLabel(r.status) }} · {{ r.started_at }} ·
          {{ r.id.slice(-6) }}
        </option>
      </select></label
    >
    <p v-if="!busy && !runs.length && !error">
      没有可用历史。请先使用单节点模拟输入，或确认外部操作后真实试运行。
    </p>
    <details>
      <summary>高级 · 覆盖外部响应</summary>
      <textarea
        v-model="fixtures"
        :disabled="busy || !!candidate || !!unknown"
        placeholder="按节点路径提供指纹与模拟结果（JSON）"
      />
    </details>
    <p v-if="error" role="alert">{{ error }}</p>
    <p v-if="busy" role="status">{{ candidate ? "正在验证…" : "正在加载…" }}</p>
    <section v-if="report" aria-live="polite">
      <h3>
        {{ labels[report.verification ?? "inconclusive"] }} · {{ rows.length
        }}{{ report.truncated ? "+" : "" }} 处差异
      </h3>
      <p v-if="fixtures.trim()">本次使用了人工覆盖数据。</p>
      <p v-for="item in report.issues" :key="item.path">
        {{ item.path }} · {{ reasons[item.reason] ?? item.reason }}
      </p>
      <details v-for="row in rows" :key="row.path">
        <summary>{{ row.label }}</summary>
        <button v-if="nodeAt(row.path)" @click="emit('locate', nodeAt(row.path)!)">
          在画布定位
        </button>
        <pre>
基线 {{ row.expected }}
候选 {{ row.actual }}</pre>
      </details>
    </section>
    <footer>
      <RouterLink v-if="candidate" :to="'/runs/' + candidate">查看运行记录</RouterLink>
      <AppButton @click="dialog?.close()">关闭</AppButton>
      <AppButton v-if="!report" variant="primary" :disabled="busy || !baseline" @click="verify">{{
        unknown ? "查询回执" : candidate ? "刷新报告" : "开始验证"
      }}</AppButton>
    </footer>
  </dialog>
</template>
<style scoped>
dialog {
  margin: auto;
  width: min(620px, 92vw);
  max-height: 85vh;
  background: var(--background, Canvas);
  color: inherit;
  border: 1px solid var(--border);
  border-radius: 14px;
  padding: 24px;
  overflow: auto;
}
dialog::backdrop {
  background: #10162466;
}
h2,
h3 {
  font-size: 16px;
  font-weight: 600;
}
p,
details,
label {
  display: block;
  margin: 12px 0;
  font-size: 13px;
}
select,
textarea,
pre {
  width: 100%;
  border: 1px solid var(--border);
  padding: 9px;
  border-radius: 6px;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
select {
  white-space: nowrap;
}
footer {
  display: flex;
  gap: 10px;
  align-items: center;
  justify-content: flex-end;
  margin-top: 20px;
}
summary,
button,
a {
  cursor: pointer;
}
a,
button {
  color: var(--primary);
}
[role="alert"] {
  color: var(--warn);
}
</style>
