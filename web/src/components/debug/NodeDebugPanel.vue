<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from "vue";
import { pinOutput, pinned, unpin } from "../../state/pinned-data";
import { client, errText } from "../../rpc/client";
import { listRuns } from "../../api/flow";
import { editor, edgeDefinition, nodeDefinition, type EditorNode } from "../../state/editor";
import { runStatusLabel, TERMINAL_RUN_STATUSES } from "../../state/labels";
import type { RunRecord } from "../../types";
import AppButton from "../AppButton.vue";
interface Result {
  request?: unknown;
  output_source?: "mock" | "recorded";
  status: "succeeded" | "failed" | "incomplete";
  duration_ms: number;
  context_source: string;
  input: unknown;
  predecessors: Record<string, unknown>;
  output?: unknown;
  prepared_params: unknown;
  previous?: unknown;
  previous_branch?: string;
  branch?: string;
  logs: { message: string; level: string }[];
  error?: string;
  reason?: string;
}
const props = defineProps<{ node: EditorNode }>();
const runs = ref<RunRecord[]>([]);
const active = ref("");
const history = ref("");
const input = ref("{}");
const parents = ref("{}");
const mock = ref("");
const clock = ref(Date.now());
const error = ref("");
const result = ref<Result>();
const last = ref("");
const manualSeed = ref(crypto.randomUUID());
const draft = computed(() => nodeDefinition(props.node));
const incoming = computed(() =>
  editor.edges.filter((e) => e.target === props.node.id).map(edgeDefinition),
);
const external = computed(
  () => !["script", "start", "end", "condition", "input"].includes(draft.value.type),
);
const ownPin = computed(() => pinned(props.node.id, draft.value.type));
const upstream = computed(() =>
  incoming.value.flatMap((edge) => {
    const src = editor.nodes.find((n) => n.id === edge.from);
    const pin = src && pinned(src.id, src.data.nodeType.type, edge.port ?? undefined);
    return pin ? [[edge.from, pin.data] as const] : [];
  }),
);
function loadPins() {
  try {
    const current = JSON.parse(parents.value);
    if (!current || Array.isArray(current) || typeof current !== "object") throw Error();
    parents.value = pretty({ ...current, ...Object.fromEntries(upstream.value) });
    error.value = "";
  } catch {
    error.value = "前驱输出应为 JSON 对象";
  }
}
function pin() {
  if (!result.value || stale.value || result.value.status !== "succeeded") return;
  try {
    pinOutput(props.node.id, {
      type: draft.value.type,
      data: result.value.output,
      branch: result.value.branch,
      origin: history.value || "手工输入",
    });
  } catch (e) {
    error.value = errText(e);
  }
}
const key = computed(() =>
  JSON.stringify([
    draft.value,
    incoming.value,
    history.value,
    input.value,
    parents.value,
    clock.value,
    manualSeed.value,
    mock.value,
  ]),
);
const stale = computed(() => last.value !== key.value);
const pretty = (v: unknown) => JSON.stringify(v, null, 2);
function refreshClock() {
  clock.value = Date.now();
  manualSeed.value = crypto.randomUUID();
}
onMounted(async () => {
  if (!editor.workflowId) return;
  try {
    const list = await listRuns({ workflowId: editor.workflowId, limit: 100 });
    runs.value = list.filter(
      (r) => TERMINAL_RUN_STATUSES.has(r.status) && r.source !== "sub_workflow",
    );
  } catch (e) {
    error.value = "历史记录不可用，可填写手工输入。" + errText(e);
  }
});
function editInputs() {
  if (!result.value) return;
  input.value = pretty(result.value.input);
  parents.value = pretty(result.value.predecessors);
  history.value = "";
}
function cancel() {
  const id = active.value;
  active.value = "";
  if (id) void client.call("node.debug_cancel", { debug_id: id }).catch(() => {});
}
onUnmounted(cancel);
async function run() {
  if (active.value) return;
  const id = crypto.randomUUID();
  active.value = id;
  error.value = "";
  const revision = key.value;
  try {
    const context = history.value
      ? { kind: "history", run_id: history.value }
      : {
          kind: "manual",
          input: JSON.parse(input.value),
          predecessors: JSON.parse(parents.value),
          seed: manualSeed.value,
          clock_ms: clock.value,
        };
    const reply = await client.call<Result>("node.debug", {
      debug_id: id,
      workflow_id: editor.workflowId,
      node_id: props.node.id,
      draft_node: draft.value,
      context,
      mode: "simulate",
      ...(external.value && mock.value.trim() ? { mock_output: JSON.parse(mock.value) } : {}),
      incoming: incoming.value,
    });
    if (active.value !== id) return;
    last.value = revision;
    result.value = reply;
  } catch (e) {
    if (active.value === id)
      error.value = e instanceof SyntaxError ? "请检查输入 JSON 格式" : errText(e);
  } finally {
    if (active.value === id) active.value = "";
  }
}
</script>
<template>
  <aside aria-label="节点调试" class="debug-pane">
    <h3>单节点调试</h3>
    <p>只计算当前节点，不保存草稿，不调用外部服务。展示值已按日志规则脱敏。</p>
    <label
      >输入来源<select v-model="history">
        <option value="">手工输入</option>
        <option v-for="r in runs" :key="r.id" :value="r.id">
          v{{ r.workflow_version }} · {{ runStatusLabel(r.status) }} · {{ r.started_at }} ·
          {{ r.id.slice(-6) }}
        </option>
      </select></label
    >
    <template v-if="!history">
      <label>工作流输入 · input<textarea v-model="input" rows="3" spellcheck="false" /></label>
      <label>前驱输出 · nodes<textarea v-model="parents" rows="3" spellcheck="false" /></label>
      <button v-if="upstream.length" @click="loadPins">
        填入固定的前驱输出（{{ upstream.length }}）
      </button>
      <button @click="refreshClock">重置固定时钟与随机种子</button>
    </template>
    <label v-if="external"
      >模拟输出（可选 JSON）<textarea
        v-model="mock"
        rows="3"
        placeholder="留空时仅使用匹配的历史结果"
      />
    </label>
    <p v-if="ownPin">
      已固定脱敏输出 · {{ ownPin.origin }} <button @click="unpin(node.id)">取消固定</button>
    </p>
    <div>
      <AppButton v-if="active" @click="cancel">取消调试</AppButton>
      <AppButton v-else variant="primary" @click="run">执行当前节点</AppButton>
    </div>
    <p v-if="error" role="alert">{{ error }}</p>
    <section v-if="result" aria-live="polite">
      <p v-if="stale" role="alert">参数或输入已变化，请重新执行。</p>
      <h3>
        {{
          result.status === "succeeded"
            ? "执行成功"
            : result.status === "failed"
              ? "执行失败"
              : "需要模拟数据"
        }}
        · {{ result.duration_ms }} ms
      </h3>
      <p v-if="result.reason || result.error">{{ result.error || result.reason }}</p>
      <p v-if="result.output_source">
        {{
          result.output_source === "mock"
            ? "使用手工模拟值，未验证真实服务"
            : "请求指纹匹配，已复用历史输出"
        }}
      </p>
      <details v-if="result.request">
        <summary>请求预览（未发送）</summary>
        <pre>{{ pretty(result.request) }}</pre>
      </details>
      <AppButton v-if="result.status === 'succeeded' && !stale" @click="pin">{{
        ownPin ? "更新固定输出" : "固定输出"
      }}</AppButton>
      <p v-if="result.branch">命中分支 · {{ result.branch }}</p>
      <pre v-if="'output' in result" data-testid="debug-output">{{ pretty(result.output) }}</pre>
      <details v-if="'previous' in result">
        <summary>
          历史输出 ·
          {{
            pretty(result.output) === pretty(result.previous) &&
            result.branch === result.previous_branch
              ? "一致"
              : "有变化"
          }}
        </summary>
        <pre>{{ pretty(result.previous) }}</pre>
      </details>
      <details v-if="result.context_source !== 'manual'">
        <summary>
          {{ result.context_source === "prepared" ? "历史实际输入" : "按当前入边重建的输入" }}
        </summary>
        <pre>{{ pretty({ input: result.input, nodes: result.predecessors }) }}</pre>
        <button @click="editInputs">复制脱敏值到手工输入</button>
      </details>
      <details>
        <summary>展开后的参数</summary>
        <pre>{{ pretty(result.prepared_params) }}</pre>
      </details>
      <details :open="!!result.logs.length">
        <summary>控制台 · {{ result.logs.length }}</summary>
        <pre v-for="(line, index) in result.logs" :key="index"
          >{{ line.level }} {{ line.message }}</pre>
      </details>
    </section>
  </aside>
</template>
<style scoped>
.debug-pane {
  min-width: 0;
  overflow: auto;
  padding: 16px;
  border-left: 1px solid var(--border);
  font-size: 13px;
}
p,
label,
details,
pre,
div {
  display: block;
  margin: 10px 0;
}
p {
  color: var(--muted);
  overflow-wrap: anywhere;
}
textarea,
select,
pre {
  display: block;
  padding: 8px;
  width: 100%;
  background: var(--surface2);
  border: 1px solid var(--border);
  border-radius: 6px;
  resize: vertical;
}
textarea,
pre {
  font: 12px/1.5 monospace;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  max-height: 250px;
  overflow: auto;
}
h3 {
  font-weight: 600;
}
button,
summary {
  cursor: pointer;
}
[role="alert"] {
  color: var(--warn);
}
</style>
