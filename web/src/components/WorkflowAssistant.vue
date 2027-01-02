<script setup lang="ts">
import { nextTick, onUnmounted, ref, watch } from "vue";
import { Sparkles, Plus, Send, X, GitBranch, ArrowUpRight } from "@lucide/vue";
import { shortRunId } from "../state/labels";
import * as api from "../api/flow";
import { assistantWorkflow, contextFor, assistantPrompt, diagnose } from "../state/assistant";
import { selectedEnvironment } from "../state/environments";
import { editor } from "../state/editor";
import {
  definitionChanges,
  assistantDefinition,
  selectedDefinition,
  responseText,
  type DefinitionChange,
} from "../state/raw-definition";
import { errText } from "../rpc/client";
import AppButton from "./AppButton.vue";

const props = defineProps<{
  rawMode: boolean;
  diagnosticRun?: string | null;
  autoDiagnose?: boolean;
  source: () => string;
  accept: (base: string, next: string) => Promise<void>;
}>();
defineEmits<{ close: [] }>();
const secret = ref("");
const question = ref("");
const messages = ref<{ role: "user" | "assistant"; text: string }[]>([]);
const proposal = ref<{ base: string; changes: DefinitionChange[] } | null>(null);
const review = ref<HTMLElement>();
const busy = ref(false);
const applying = ref(false);
const runId = ref<string | null>(null);
let helperId: string | undefined;
let published: { key: string; version: number } | undefined;
const diagnosis = ref<ReturnType<typeof diagnose>>();
const comparing = ref(false);
const comparisonError = ref("");
let lookup = 0;
async function inspectRun() {
  const id = props.diagnosticRun;
  if (!id) return;
  const token = ++lookup;
  comparing.value = true;
  comparisonError.value = "";
  diagnosis.value = undefined;
  try {
    const run = await api.runTimeline(id);
    if (token !== lookup || disposed) return;
    if (run.workflow_id !== editor.workflowId || run.run_id !== id)
      throw Error("运行与当前工作流不匹配");
    diagnosis.value = diagnose(run);
    if (!question.value)
      question.value = "根据运行摘要分析原因，说明与历史运行的差异，并给出可审核的最小修改。";
    const [prior] = await api.listRuns({
      summaryOnly: true,
      workflowId: run.workflow_id,
      status: "succeeded",
      beforeRunId: id,
      limit: 1,
    });
    if (!prior || token !== lookup || disposed) return;
    const previous = await api.runTimeline(prior.id);
    if (
      token === lookup &&
      !disposed &&
      previous.workflow_id === run.workflow_id &&
      previous.run_id === prior.id
    )
      diagnosis.value = diagnose(run, previous);
  } catch (e) {
    if (token === lookup) comparisonError.value = errText(e);
  } finally {
    if (token === lookup) comparing.value = false;
  }
}
watch(
  () => props.diagnosticRun,
  () => {
    lookup++;
    diagnosis.value = undefined;
    comparisonError.value = "";
    comparing.value = false;
    if (props.autoDiagnose) void inspectRun();
  },
  { immediate: true },
);
const error = ref("");
const ideas = ["解释当前工作流", "检查可能失败的步骤", "给当前节点增加超时保护"];
let disposed = false;
let generation = 0;
onUnmounted(() => {
  disposed = true;
});
watch([() => messages.value.length, proposal, busy], async () => {
  await nextTick();
  if (review.value) review.value.scrollTop = review.value.scrollHeight;
});
function reply(text: string, base: string) {
  messages.value.push({ role: "assistant", text });
  try {
    const next = assistantDefinition(base, text);
    const changes = definitionChanges(base, next);
    if (changes.length) proposal.value = { base, changes };
    else error.value = "回复中的定义与当前工作流一致。";
  } catch (e) {
    if (/```(?:json)?\s*\{|^\s*\{/i.test(text)) error.value = errText(e);
  }
}
async function applyProposal() {
  const change = proposal.value;
  if (!change || applying.value) return;
  applying.value = true;
  error.value = "";
  try {
    await props.accept(change.base, selectedDefinition(change.base, change.changes));
    proposal.value = null;
  } catch (e) {
    error.value = errText(e);
  } finally {
    applying.value = false;
  }
}
function clear() {
  messages.value = [];
  diagnosis.value = undefined;
  comparisonError.value = "";
  lookup++;
  comparing.value = false;
  proposal.value = null;
  question.value = "";
  error.value = "";
}
function enter(e: KeyboardEvent) {
  if (e.isComposing || e.shiftKey) return;
  e.preventDefault();
  void send();
}
async function send(): Promise<void> {
  if (
    comparing.value ||
    applying.value ||
    runId.value ||
    busy.value ||
    !question.value.trim() ||
    !secret.value.trim()
  )
    return;
  const keyName = secret.value.trim();
  if (!editor.secrets.includes(keyName)) {
    error.value = "请选择已配置的密钥名称";
    return;
  }
  const base = props.source();
  let context: string;
  try {
    context = contextFor(base, editor.selectedNodeId);
  } catch (e) {
    error.value = errText(e);
    return;
  }
  const summary = diagnosis.value
    ? JSON.stringify({ run: diagnosis.value, editingVersion: editor.version })
    : undefined;
  proposal.value = null;
  const token = ++generation;
  const environment = selectedEnvironment.value;
  const current = () =>
    !disposed && token === generation && environment === selectedEnvironment.value;
  messages.value.push({ role: "user", text: question.value.trim() });
  question.value = "";
  busy.value = true;
  error.value = "";
  try {
    const prompt = assistantPrompt(
      context,
      messages.value.filter((m) => m.role === "user").map((m) => m.text),
      summary,
    );
    const config = await api.getConfig();
    if (!current()) return;
    const definition = assistantWorkflow(config.config.harness.agent, keyName);
    const key = JSON.stringify([selectedEnvironment.value, definition]);
    if (!helperId)
      helperId = await api.createWorkflow(
        `JSON 编辑助手 ${editor.workflowName} ${crypto.randomUUID().slice(0, 8)}`,
      );
    if (!current()) return;
    if (published?.key !== key) {
      const version = await api.updateWorkflow(helperId, definition);
      if (!current()) return;
      await api.publishWorkflow(helperId, version);
      if (!current()) return;
      published = { key, version };
    }
    const started = await api.startRun(helperId, { prompt }, published.version);
    if (!current()) {
      await api.runCancel(started.run_id);
      return;
    }
    runId.value = started.run_id;
    const deadline = Date.now() + 330000;
    while (current()) {
      const { run } = await api.getRun(started.run_id);
      if (!current()) return;
      if (run.status === "succeeded") {
        reply(responseText(run.output), base);
        runId.value = null;
        return;
      }
      if (["failed", "cancelled", "canceled"].includes(run.status)) {
        runId.value = null;
        throw new Error(run.error || `助手运行${run.status}`);
      }
      if (Date.now() > deadline) throw new Error("助手响应超时，可停止运行后重试");
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  } catch (e) {
    if (current()) error.value = errText(e);
  } finally {
    if (current()) busy.value = false;
  }
}
async function cancel(): Promise<void> {
  try {
    if (runId.value) await api.runCancel(runId.value);
    generation++;
    busy.value = false;
    runId.value = null;
  } catch (e) {
    error.value = errText(e);
  }
}
</script>
<template>
  <section class="chat-pane" aria-label="Flow 助手">
    <div class="chat-head">
      <Sparkles :size="18" /><strong>Flow 助手</strong>
      <AppButton
        variant="ghost"
        title="新对话"
        :disabled="busy || applying || !!runId"
        @click="clear"
        ><Plus
      /></AppButton>
      <AppButton variant="ghost" title="关闭助手" @click="$emit('close')"><X /></AppButton>
    </div>
    <div ref="review" class="messages" aria-live="polite">
      <AppButton
        v-if="diagnosticRun"
        class="idea"
        :disabled="comparing || busy"
        @click="inspectRun"
        >{{ comparing ? "读取运行中…" : "诊断运行 " + shortRunId(diagnosticRun) }}</AppButton
      >
      <p v-if="comparisonError" role="alert">{{ comparisonError }}</p>
      <div v-if="diagnosis" class="diagnosis">
        <strong>v{{ diagnosis.version }} · {{ diagnosis.status }}</strong>
        <p v-if="diagnosis.version !== editor.version">
          当前编辑 v{{ editor.version }}，请核对节点差异。
        </p>
        <p>
          {{
            diagnosis.previousVersion != null
              ? "对比上次成功版本 v" + diagnosis.previousVersion
              : "没有可用的历史对照"
          }}
        </p>
        <div v-for="n in diagnosis.nodes" :key="n.id">
          <b>{{ n.id }}</b> · {{ n.reason || n.state }} · {{ n.attempts }} 次尝试
          <span v-if="n.durationMs != null"> · {{ n.durationMs }} ms</span>
          <span v-if="n.previousMs != null">（上次 {{ n.previousMs }} ms）</span>
        </div>
        <AppButton variant="ghost" @click="diagnosis = undefined">移除诊断摘要</AppButton>
      </div>
      <template v-if="!messages.length">
        <h3>想调整哪一步？</h3>
        <p>描述你的目标，查看修改前后的差异，再决定是否应用。</p>
        <AppButton v-for="idea in ideas" :key="idea" class="idea" @click="question = idea"
          >{{ idea }}<ArrowUpRight
        /></AppButton>
      </template>
      <article v-for="(message, i) in messages" :key="i" :class="message.role">
        <pre>{{ message.text }}</pre>
      </article>
      <div v-if="proposal" class="proposal">
        <strong><GitBranch :size="15" />修改预览 · {{ proposal.changes.length }} 处</strong>
        <div class="changes">
          <div v-for="change in proposal.changes" :key="change.path">
            <label
              ><input v-model="change.selected" type="checkbox" :disabled="applying" />
              <code>{{ change.path }}</code><b v-if="change.permission" class="removed"
                >权限变更 · 需单独确认</b
              ></label
            >
            <pre v-if="change.before !== undefined" class="removed">− {{ change.before }}</pre>
            <pre v-if="change.after !== undefined" class="added">+ {{ change.after }}</pre>
          </div>
        </div>
        <div class="actions">
          <AppButton variant="ghost" :disabled="applying" @click="proposal = null">放弃</AppButton>
          <AppButton
            variant="primary"
            :disabled="applying || !proposal.changes.some((c) => c.selected)"
            @click="applyProposal"
            >{{
              applying ? "处理中…" : rawMode ? "将 JSON 放入编辑区" : "校验并应用到画布"
            }}</AppButton
          >
        </div>
      </div>
      <p v-if="busy">正在等待模型回复…</p>
    </div>
    <div class="compose">
      <p v-if="error" role="alert">{{ error }}</p>
      <label
        >模型密钥名称
        <input
          v-model="secret"
          list="harness-secrets"
          :disabled="busy"
          placeholder="选择密钥名称，请勿填写密钥值"
        />
      </label>
      <datalist id="harness-secrets">
        <option v-for="name in editor.secrets" :key="name" :value="name" />
      </datalist>
      <p>
        仅发送节点
        ID、类型、参数名、连线、最近三次提问和已选诊断摘要。请勿输入敏感信息。助手独立运行并保留记录，收起面板不会停止运行。
      </p>
      <div class="composer">
        <span
          >{{ rawMode ? "JSON 草稿" : "画布" }} · {{ editor.selectedNodeId || "整个工作流" }}</span
        >
        <textarea
          v-model="question"
          maxlength="3000"
          rows="3"
          placeholder="描述修改需求，Shift + Enter 换行"
          :disabled="busy"
          @keydown.enter="enter"
        />
        <div class="actions">
          <RouterLink v-if="runId" :to="'/runs/' + runId">查看助手运行</RouterLink>
          <AppButton v-if="busy || runId" @click="cancel">停止</AppButton>
          <AppButton
            v-else
            variant="primary"
            :disabled="comparing || applying || !secret.trim() || !question.trim()"
            @click="send"
            ><Send />发送</AppButton
          >
        </div>
      </div>
    </div>
  </section>
</template>
<style scoped>
.chat-pane {
  display: flex;
  flex-direction: column;
  width: clamp(330px, 28vw, 450px);
  min-height: 0;
  flex: none;
  background: var(--surface);
  border-left: 1px solid var(--border);
  font-size: 13px;
  overflow: auto;
}
.chat-head,
.actions,
.proposal strong {
  display: flex;
  align-items: center;
  gap: 8px;
}
.chat-head {
  padding: 10px 16px;
  border-bottom: 1px solid var(--border);
  color: var(--signal);
}
.chat-head strong {
  flex: 1;
  font-size: 15px;
  color: var(--text);
}
.actions {
  justify-content: flex-end;
}
.messages {
  flex: 1;
  min-height: 140px;
  overflow: auto;
  padding: 20px 16px;
  overflow-wrap: anywhere;
}
.messages h3 {
  font-size: 18px;
}
p {
  color: var(--text2);
  line-height: 1.65;
  margin: 6px 0 12px;
}
.diagnosis {
  background: var(--tint);
  padding: 12px;
  border-radius: 10px;
  margin: 8px 0;
  font-size: 12px;
}
.changes label {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}
.idea {
  width: 100%;
  justify-content: space-between;
  margin: 4px 0;
  height: 38px;
}
article {
  margin-bottom: 16px;
}
.user {
  margin-left: auto;
  background: var(--tint);
  padding: 10px 13px;
  border-radius: 12px 12px 2px 12px;
  width: fit-content;
  max-width: 95%;
}
pre {
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  font: inherit;
  line-height: 1.65;
  margin: 0;
}
.assistant pre {
  max-height: 240px;
  overflow: auto;
}
.proposal,
.composer {
  border-radius: 12px;
  border: 1px solid color-mix(in srgb, var(--signal) 24%, var(--border));
  overflow: hidden;
}
.proposal strong {
  background: var(--tint);
  color: var(--signal);
  padding: 10px;
}
.changes {
  padding: 10px;
  max-height: 280px;
  overflow: auto;
  font: 12px/1.8 var(--mono);
}
.removed {
  color: var(--danger);
  background: color-mix(in srgb, currentColor 7%, transparent);
}
.added {
  color: var(--ok);
  background: color-mix(in srgb, currentColor 7%, transparent);
}
.proposal .actions {
  padding: 8px;
  border-top: 1px solid var(--border);
}
.compose {
  padding: 12px 16px 16px;
  font-size: 12px;
}
.compose label {
  display: flex;
  gap: 8px;
  align-items: center;
}
.compose input {
  min-width: 0;
  flex: 1;
}
.compose [role="alert"] {
  color: var(--danger);
  max-height: 90px;
  overflow: auto;
  overflow-wrap: anywhere;
}
.composer {
  padding: 10px;
}
.composer span {
  display: inline-block;
  max-width: 100%;
  overflow-wrap: anywhere;
  background: var(--tint);
  color: var(--signal);
  border-radius: 6px;
  padding: 4px 7px;
}
.composer textarea {
  border: 0;
  background: transparent;
  resize: vertical;
  width: 100%;
  padding: 10px 0;
  box-shadow: none;
}
.composer:focus-within {
  border-color: var(--signal);
}
@media (max-width: 980px) {
  .chat-pane {
    position: absolute;
    right: 0;
    top: 0;
    bottom: 0;
    width: min(390px, 100%);
    z-index: 12;
    box-shadow: -6px 0 24px #19133612;
  }
}
</style>
