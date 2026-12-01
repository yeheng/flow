<script setup lang="ts">
import { onMounted, ref } from "vue";
import { client, errText } from "../rpc/client";
import { confirmDialog } from "../state/modal";
import AppButton from "./AppButton.vue";

type AgentState = "pending" | "active" | "draining" | "removed";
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
const error = ref("");
const id = ref("");
const labels = ref("");
const slotLimit = ref(4);
const editing = ref<string | null>(null);
const offline = ref({ agent_id: "", workflow_id: "", seconds: 300 });
const permission = ref({ agent_id: "", workflow_id: "", allow: true });

async function load(): Promise<void> {
  const [registry, pending] = await Promise.all([
    client.call<{ agents: Agent[] }>("agents.list", {}),
    client.call<{ operations: Operation[] }>("agents.operations", {}),
  ]);
  agents.value = registry.agents;
  operations.value = pending.operations;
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
      editing.value = null;
    } else {
      invitation.value = await client.call<Invitation>("agents.invite", payload);
    }
    id.value = "";
    labels.value = "";
    slotLimit.value = 4;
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

onMounted(() => { void perform(async () => {}); });
</script>

<template>
  <section class="agent-panel">
    <div class="row">
      <h3>Agent 节点</h3>
      <AppButton variant="ghost" :disabled="busy" @click="perform(async () => {})">刷新</AppButton>
    </div>
    <p v-if="error" role="alert">{{ error }}</p>
    <form class="row" @submit.prevent="save">
      <label>节点 ID <input v-model="id" :disabled="editing !== null" placeholder="自动生成" /></label>
      <label>管理标签 <input v-model="labels" placeholder="pool:trusted" /></label>
      <label>槽位上限 <input v-model.number="slotLimit" type="number" min="1" max="256" required /></label>
      <AppButton type="submit" :disabled="busy">{{ editing ? "保存节点" : "生成注册邀请" }}</AppButton>
    </form>
    <div v-if="invitation" class="entry">
      <strong>{{ invitation.agent_id }} 的注册邀请</strong>
      <output>{{ invitation.enrollment_token }}</output>
      <span>{{ new Date(invitation.expires_at_ms).toLocaleString() }} 到期</span>
      <AppButton variant="ghost" @click="invitation = null">关闭</AppButton>
    </div>
    <p v-if="!agents.length && !busy">暂无 Agent 节点</p>
    <div v-for="agent in agents" :key="agent.agent_id" class="entry">
      <div class="row">
        <strong>{{ agent.agent_id }}</strong>
        <span>{{ agent.online ? "在线" : "离线" }} · {{ { pending: "待注册", active: "启用", draining: "排空", removed: "已删除" }[agent.state] }}</span>
        <span>{{ Math.min(agent.report?.slots ?? 0, agent.slot_limit) }} 个有效槽位</span>
      </div>
      <span v-if="agent.last_seen_ms">最后上报 {{ new Date(agent.last_seen_ms).toLocaleString() }}</span>
      <div class="row">
        <code v-for="tag in [...agent.labels, ...(agent.report?.tags ?? [])]" :key="tag">{{ tag }}</code>
        <code v-for="node in agent.report?.custom_nodes ?? []" :key="node.node_type" :title="node.content_hash">custom-node:{{ node.package_id }}</code>
      </div>
      <div v-if="agent.state !== 'removed'" class="row">
        <AppButton variant="ghost" :disabled="busy" @click="edit(agent)">编辑</AppButton>
        <AppButton v-if="agent.state === 'active'" variant="ghost" :disabled="busy" @click="change('drain', agent.agent_id)">排空</AppButton>
        <AppButton v-if="agent.state === 'draining'" variant="ghost" :disabled="busy" @click="change('resume', agent.agent_id)">恢复</AppButton>
        <AppButton variant="ghost" :disabled="busy" @click="change('rotate', agent.agent_id)">轮换凭据</AppButton>
        <AppButton variant="ghost" :disabled="busy" @click="change('remove', agent.agent_id)">移除</AppButton>
      </div>
    </div>
    <form class="entry" @submit.prevent="perform(() => client.call('agents.permission', permission))">
      <h4>Workflow 执行权限</h4>
      <div class="row">
        <label>Agent ID <input v-model="permission.agent_id" required /></label>
        <label>Workflow ID <input v-model="permission.workflow_id" required /></label>
        <label><input v-model="permission.allow" type="checkbox" /> 允许执行</label>
        <AppButton type="submit" :disabled="busy">保存执行权限</AppButton>
      </div>
    </form>
    <form class="entry" @submit.prevent="perform(() => client.call('agents.offline', offline))">
      <h4>离线许可</h4>
      <div class="row">
        <label>Agent ID <input v-model="offline.agent_id" required /></label>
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
.agent-panel { display: grid; gap: 1rem; }
.row { display: flex; flex-wrap: wrap; gap: .65rem; align-items: center; }
.entry { display: grid; gap: .5rem; padding: .75rem; border: 1px solid var(--border); border-radius: .5rem; }
label { display: grid; gap: .2rem; }
input { background: var(--background); border: 1px solid var(--border); border-radius: .3rem; padding: .25rem .4rem; }
output { overflow-wrap: anywhere; font-family: monospace; }
</style>
