<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref } from "vue";
import { client, errText } from "../rpc/client";
import { confirmDialog } from "../state/modal";
import AppButton from "./AppButton.vue";

type AgentState = "pending" | "active" | "draining" | "removed";
const stateLabels: Record<AgentState, string> = {
  pending: "待注册",
  active: "启用",
  draining: "排空",
  removed: "已移除",
};
interface Agent {
  agent_id: string;
  state: AgentState;
  online: boolean;
  last_seen_ms: number | null;
  labels: string[];
  slot_limit: number;
  report: {
    runtime: string;
    slots: number;
    tags: string[];
    custom_nodes: { node_type: string; package_id: string; content_hash: string }[];
  } | null;
}
interface Invitation {
  agent_id: string;
  enrollment_token: string;
  expires_at_ms: number;
}
interface Operation {
  assignment_id: string;
  operation_id: string;
  run_id: string;
  node_id: string;
  fingerprint: string;
  agent_id: string;
}

const agents = ref<Agent[]>([]);
const operations = ref<Operation[]>([]);
const invitation = ref<Invitation | null>(null);
const busy = ref(false);
const loaded = ref(false);
const registryUnavailable = ref(false);
const error = ref("");
const id = ref("");
const labels = ref("");
const labelsInput = ref<HTMLInputElement | null>(null);
const slotLimit = ref(4);
const editing = ref<string | null>(null);
const offline = ref({ agent_id: "", workflow_id: "", seconds: 300 });
const permission = ref({ agent_id: "", workflow_id: "", allow: true });

const managedAgents = computed(() => agents.value.filter((agent) => agent.state !== "removed"));
const overview = computed(() => ({
  online: managedAgents.value.filter((agent) => agent.online).length,
  total: managedAgents.value.length,
  slots: managedAgents.value
    .filter((agent) => agent.online && agent.state === "active")
    .reduce((sum, agent) => sum + effectiveSlots(agent), 0),
  pending: operations.value.length,
}));

function effectiveSlots(agent: Agent): number {
  return Math.min(agent.report?.slots ?? 0, agent.slot_limit);
}

function tags(agent: Agent): string[] {
  return [...new Set([...agent.labels, ...(agent.report?.tags ?? [])])];
}

let registryRequest = 0;
let polling = false;
let refreshTimer: number | undefined;

async function loadAgents(): Promise<void> {
  const request = ++registryRequest;
  try {
    const registry = await client.call<{ agents: Agent[] }>("agents.list", {});
    if (request === registryRequest) {
      agents.value = registry.agents;
      loaded.value = true;
      registryUnavailable.value = false;
    }
  } catch (reason) {
    if (request === registryRequest) registryUnavailable.value = true;
    throw reason;
  }
}

async function load(): Promise<void> {
  const [, pending] = await Promise.all([
    loadAgents(),
    client.call<{ operations: Operation[] }>("agents.operations", {}),
  ]);
  operations.value = pending.operations;
}

async function pollAgents(): Promise<void> {
  if (busy.value || polling) return;
  polling = true;
  try {
    await loadAgents();
  } catch {
    // Keep the last registry view during a connection interruption.
  } finally {
    polling = false;
  }
}

async function perform(action: () => Promise<unknown>): Promise<void> {
  if (busy.value) return;
  busy.value = true;
  error.value = "";
  try {
    await action();
    await load();
  } catch (reason) {
    error.value = errText(reason);
  } finally {
    busy.value = false;
  }
}

function edit(agent: Agent): void {
  editing.value = agent.agent_id;
  id.value = agent.agent_id;
  labels.value = agent.labels.join(", ");
  slotLimit.value = agent.slot_limit;
  void nextTick(() => labelsInput.value?.focus());
}

function resetEditor(): void {
  editing.value = null;
  id.value = "";
  labels.value = "";
  slotLimit.value = 4;
}

async function save(): Promise<void> {
  const payload = {
    agent_id: id.value.trim() || null,
    labels: labels.value.split(",").map((label) => label.trim()).filter(Boolean),
    slot_limit: slotLimit.value,
  };
  await perform(async () => {
    if (editing.value) {
      await client.call("agents.configure", payload);
    } else {
      invitation.value = await client.call<Invitation>("agents.invite", payload);
    }
    resetEditor();
  });
}

async function change(action: "drain" | "resume" | "remove" | "rotate", agent_id: string): Promise<void> {
  if ((action === "remove" || action === "rotate") &&
      !(await confirmDialog(action === "remove" ? `移除 Agent 节点 ${agent_id}？` : `轮换 ${agent_id} 的凭据？`))) return;
  await perform(async () => {
    if (action === "rotate") {
      invitation.value = await client.call<Invitation>("agents.rotate", { agent_id });
    } else {
      await client.call(`agents.${action}`, { agent_id });
    }
  });
}

async function decide(operation: Operation, allow: boolean): Promise<void> {
  await perform(() => client.call("agents.decide_operation", {
    assignment_id: operation.assignment_id,
    operation_id: operation.operation_id,
    fingerprint: operation.fingerprint,
    allow,
  }));
}

async function refresh(): Promise<void> {
  await perform(async () => {});
}

defineExpose({ refresh, busy });

onMounted(() => {
  void refresh();
  refreshTimer = window.setInterval(() => void pollAgents(), 3000);
});

onUnmounted(() => {
  window.clearInterval(refreshTimer);
  registryRequest += 1;
});
</script>

<template>
  <section class="agent-panel">
    <p class="overview">
      在线 <strong>{{ overview.online }}/{{ overview.total }}</strong>
      · 有效槽位 <strong>{{ overview.slots }}</strong>
      · 待审批 <strong>{{ overview.pending }}</strong>
    </p>
    <p v-if="error" role="alert">{{ error }}</p>
    <p v-else-if="registryUnavailable" role="status">无法刷新 Agent 列表{{ loaded ? "，正在显示上次读取的状态" : "" }}。</p>
    <form class="row" @submit.prevent="save">
      <label>节点 ID <input v-model="id" :disabled="editing !== null" placeholder="自动生成" /></label>
      <label>管理标签 <input ref="labelsInput" v-model="labels" placeholder="pool:trusted" /></label>
      <label>槽位上限 <input v-model.number="slotLimit" type="number" min="1" max="256" required /></label>
      <AppButton type="submit" :disabled="busy">{{ editing ? "保存节点" : "生成注册邀请" }}</AppButton>
      <AppButton v-if="editing" type="button" variant="ghost" :disabled="busy" @click="resetEditor">取消编辑</AppButton>
    </form>
    <div v-if="invitation" class="entry">
      <strong>{{ invitation.agent_id }} 的注册邀请</strong>
      <output>{{ invitation.enrollment_token }}</output>
      <p>在 Runner 主机首次启动时将令牌填入 <code>FLOW_AGENT_ENROLLMENT_TOKEN</code>。</p>
      <code>flow-agent --master-url wss://MASTER/workflow-agents/v1 --agent-id {{ invitation.agent_id }}</code>
      <span>{{ new Date(invitation.expires_at_ms).toLocaleString() }} 到期</span>
      <AppButton variant="ghost" @click="invitation = null">关闭</AppButton>
    </div>
    <div class="agent-list">
      <div class="table-shell">
      <table class="data-table" aria-label="Agent 节点列表">
        <thead>
          <tr>
            <th scope="col">节点 ID</th>
            <th scope="col">状态</th>
            <th scope="col">标签与能力</th>
            <th scope="col">槽位（有效 / 上限）</th>
            <th scope="col">最近上报</th>
            <th scope="col">操作</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="agent in agents" :key="agent.agent_id">
            <th scope="row">{{ agent.agent_id }}</th>
            <td>
              <div class="agent-status">
                <span>{{ stateLabels[agent.state] }}</span>
                <span
                  v-if="agent.state === 'active' || agent.state === 'draining'"
                  class="connection-status"
                  :class="{ online: agent.online }"
                >{{ agent.online ? "在线" : "离线" }}</span>
              </div>
            </td>
            <td>
              <div v-if="tags(agent).length || agent.report?.custom_nodes.length" class="agent-tags">
                <code v-for="tag in tags(agent)" :key="tag">{{ tag }}</code>
                <code
                  v-for="node in agent.report?.custom_nodes ?? []"
                  :key="node.node_type"
                  :title="`${node.node_type} · ${node.content_hash}`"
                >custom-node:{{ node.package_id }}</code>
              </div>
              <span v-else class="muted">—</span>
            </td>
            <td class="agent-slots">{{ effectiveSlots(agent) }} / {{ agent.slot_limit }}</td>
            <td>
              <time v-if="agent.last_seen_ms !== null" :datetime="new Date(agent.last_seen_ms).toISOString()">
                {{ new Date(agent.last_seen_ms).toLocaleString() }}
              </time>
              <span v-else class="muted">—</span>
            </td>
            <td>
              <div v-if="agent.state !== 'removed'" class="agent-actions">
                <AppButton variant="ghost" :disabled="busy" @click="edit(agent)">编辑</AppButton>
                <AppButton v-if="agent.state === 'active'" variant="ghost" :disabled="busy" @click="change('drain', agent.agent_id)">排空</AppButton>
                <AppButton v-if="agent.state === 'draining'" variant="ghost" :disabled="busy" @click="change('resume', agent.agent_id)">恢复</AppButton>
                <AppButton variant="ghost" :disabled="busy" @click="change('rotate', agent.agent_id)">轮换凭据</AppButton>
                <AppButton variant="ghost" :disabled="busy" @click="change('remove', agent.agent_id)">移除</AppButton>
              </div>
              <span v-else class="muted">—</span>
            </td>
          </tr>
          <tr v-if="!agents.length && !error && !registryUnavailable">
            <td colspan="6" class="muted">{{ loaded ? "暂无 Agent 节点" : "正在加载 Agent 节点…" }}</td>
          </tr>
        </tbody>
      </table>
      </div>
    </div>
    <form class="entry" @submit.prevent="perform(() => client.call('agents.permission', permission))">
      <h4>Workflow 执行权限</h4>
      <div class="row">
        <label>Agent ID
          <select v-model="permission.agent_id" required>
            <option value="" disabled>选择 Agent</option>
            <option v-for="agent in managedAgents" :key="agent.agent_id" :value="agent.agent_id">{{ agent.agent_id }}</option>
          </select>
        </label>
        <label>Workflow ID <input v-model="permission.workflow_id" required /></label>
        <label><input v-model="permission.allow" type="checkbox" /> 允许执行</label>
        <AppButton type="submit" :disabled="busy">保存执行权限</AppButton>
      </div>
    </form>
    <form class="entry" @submit.prevent="perform(() => client.call('agents.offline', offline))">
      <h4>离线许可</h4>
      <div class="row">
        <label>Agent ID
          <select v-model="offline.agent_id" required>
            <option value="" disabled>选择 Agent</option>
            <option v-for="agent in managedAgents" :key="agent.agent_id" :value="agent.agent_id">{{ agent.agent_id }}</option>
          </select>
        </label>
        <label>Workflow ID <input v-model="offline.workflow_id" required /></label>
        <label>有效秒数 <input v-model.number="offline.seconds" type="number" min="0" max="86400" required /></label>
        <AppButton type="submit" :disabled="busy">保存离线许可</AppButton>
      </div>
    </form>
    <div v-if="operations.length" class="entry">
      <h4>待审批操作</h4>
      <div v-for="operation in operations" :key="operation.operation_id" class="row">
        <code>{{ operation.agent_id }} / {{ operation.run_id }} / {{ operation.node_id }}</code>
        <AppButton variant="ghost" :disabled="busy" @click="decide(operation, true)">批准</AppButton>
        <AppButton variant="ghost" :disabled="busy" @click="decide(operation, false)">拒绝</AppButton>
      </div>
    </div>
  </section>
</template>

<style scoped>
.agent-panel { display: grid; gap: 1rem; min-width: 0; }
.overview { margin: 0; color: var(--text2); }
.overview strong { color: var(--text); font-variant-numeric: tabular-nums; }
.row { display: flex; flex-wrap: wrap; gap: .65rem; align-items: center; }
.entry { display: grid; gap: .5rem; padding: .75rem; border: 1px solid var(--border); border-radius: .5rem; }
label { display: grid; gap: .2rem; }
input, select { background: var(--background); border: 1px solid var(--border); border-radius: .3rem; padding: .25rem .4rem; }
output { overflow-wrap: anywhere; font-family: monospace; }
.agent-list { min-width: 0; overflow-x: auto; }
.agent-list table { min-width: 48rem; }
.agent-list tbody th { color: var(--text); font-weight: 600; overflow-wrap: anywhere; }
.agent-status { display: flex; align-items: center; gap: .55rem; white-space: nowrap; }
.connection-status { color: var(--text2); }
.connection-status.online { color: var(--ok); }
.agent-tags, .agent-actions { display: flex; flex-wrap: wrap; gap: .25rem; }
.agent-tags code { background: var(--surface2); border-radius: .3rem; padding: .1rem .35rem; overflow-wrap: anywhere; }
.agent-slots { white-space: nowrap; font-variant-numeric: tabular-nums; }
.agent-list time { white-space: nowrap; }
</style>
