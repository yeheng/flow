<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from "vue";
import { client, errText } from "../rpc/client";
import { confirmDialog, formDialog } from "../state/modal";
import { usePolling } from "../state/polling";
import { toast } from "../state/toast";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { DropdownMenuItem, DropdownMenuSeparator } from "@/components/ui/dropdown-menu";
import DataTable from "./data-table/DataTable.vue";
import RowActions from "./data-table/RowActions.vue";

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
  execution_policies?: { workflow_id: string; allowed: boolean }[];
  offline_policies?: { workflow_id: string; seconds: number }[];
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
/** 注册表不可用：保留上次读到的列表，只提示状态 */
const registryUnavailable = ref(false);
/** 拉取失败：表格区展示错误条 + 重试 */
const loadError = ref("");
const operationsError = ref("");

// ---- 列表：搜索 + 分页（与工作流列表同一套 DataTable 行为） ----
const search = ref("");
const page = ref(1);
const pageSize = 10;
const query = computed(() => search.value.trim().toLowerCase());
const filtered = computed(() =>
  agents.value.filter((agent) => {
    if (!query.value) return true;
    return (
      agent.agent_id.toLowerCase().includes(query.value) ||
      tags(agent).some((tag) => tag.toLowerCase().includes(query.value))
    );
  }),
);
const rows = computed(() => filtered.value.slice((page.value - 1) * pageSize, page.value * pageSize));
watch(query, () => {
  page.value = 1;
});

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

/** 只刷注册表：轮询用，失败时保留旧列表 */
async function loadAgents(): Promise<void> {
  const request = ++registryRequest;
  const registry = await client.call<{ agents: Agent[] }>("agents.list", {});
  if (request !== registryRequest) return;
  agents.value = registry.agents;
  loaded.value = true;
  registryUnavailable.value = false;
  loadError.value = "";
}

/** 全量刷新：注册表 + 待审批；失败进表格区错误条 */
async function refresh(): Promise<void> {
  try {
    await loadAgents();
  } catch (reason) {
    registryUnavailable.value = true;
    loadError.value = errText(reason);
  }
  try {
    const pending = await client.call<{ operations: Operation[] }>("agents.operations", {});
    operations.value = pending.operations;
    operationsError.value = "";
  } catch (reason) {
    operationsError.value = errText(reason);
  }
  loaded.value = true;
}

/** 轮询：只更新注册表，断线期间不打断用户操作 */
async function poll(): Promise<void> {
  if (busy.value) return;
  try {
    await loadAgents();
  } catch {
    // Keep the last registry view during a connection interruption.
    registryUnavailable.value = true;
  }
}

/** 变更类操作：执行 → 重载列表；失败 toast */
async function perform(action: () => Promise<unknown>): Promise<void> {
  if (busy.value) return;
  busy.value = true;
  try {
    await action();
    await refresh();
  } catch (reason) {
    toast.error(errText(reason));
  } finally {
    busy.value = false;
  }
}

// ---- 邀请 / 编辑：弹窗表单（与工作流列表「新建」同一入口形态） ----

function parseLabels(value: unknown): string[] {
  return String(value ?? "")
    .split(",")
    .map((label) => label.trim())
    .filter(Boolean);
}

async function invite(): Promise<void> {
  const values = await formDialog(
    "邀请 Agent 节点",
    [
      { key: "agent_id", label: "节点 ID", type: "string", help: "留空则自动生成" },
      { key: "labels", label: "管理标签", type: "string", help: "逗号分隔，如 pool:trusted" },
      { key: "slot_limit", label: "槽位上限", type: "integer", defaultValue: 4 },
    ],
    { confirmText: "生成注册邀请" },
  );
  if (!values) return;
  const agentId = String(values.agent_id ?? "").trim();
  await perform(async () => {
    invitation.value = await client.call<Invitation>("agents.invite", {
      agent_id: agentId || null,
      labels: parseLabels(values.labels),
      slot_limit: Number(values.slot_limit ?? 4),
    });
  });
}

async function edit(agent: Agent): Promise<void> {
  const values = await formDialog(
    `编辑 ${agent.agent_id}`,
    [
      { key: "labels", label: "管理标签", type: "string", help: "逗号分隔，如 pool:trusted" },
      { key: "slot_limit", label: "槽位上限", type: "integer" },
    ],
    {
      values: { labels: agent.labels.join(", "), slot_limit: agent.slot_limit },
      confirmText: "保存节点",
    },
  );
  if (!values) return;
  await perform(() =>
    client.call("agents.configure", {
      agent_id: agent.agent_id,
      labels: parseLabels(values.labels),
      slot_limit: Number(values.slot_limit ?? agent.slot_limit),
    }),
  );
}

async function change(
  action: "drain" | "resume" | "remove" | "rotate",
  agent_id: string,
): Promise<void> {
  if (
    (action === "remove" || action === "rotate") &&
    !(await confirmDialog(
      action === "remove" ? `移除 Agent 节点 ${agent_id}？` : `轮换 ${agent_id} 的凭据？`,
    ))
  )
    return;
  await perform(async () => {
    if (action === "rotate") {
      invitation.value = await client.call<Invitation>("agents.rotate", { agent_id });
    } else {
      await client.call(`agents.${action}`, { agent_id });
    }
  });
}

/** 行操作：执行权限。弹窗里列出该节点已配置的策略，并可新增/覆盖一条。 */
async function editPermissions(agent: Agent): Promise<void> {
  const policies = agent.execution_policies ?? [];
  const values = await formDialog(
    `${agent.agent_id} 的执行权限`,
    [
      {
        key: "workflow_id",
        label: "Workflow ID",
        type: "string",
        help: policies.length
          ? `已配置：${policies.map((p) => `${p.workflow_id}（${p.allowed ? "允许" : "拒绝"}）`).join("、")}`
          : "尚未配置任何工作流；留空并确定可关闭。",
      },
      { key: "allow", label: "允许执行", type: "boolean", defaultValue: true },
    ],
    { confirmText: "保存执行权限" },
  );
  if (!values) return;
  const workflowId = String(values.workflow_id ?? "").trim();
  if (!workflowId) return;
  await perform(() =>
    client.call("agents.permission", {
      agent_id: agent.agent_id,
      workflow_id: workflowId,
      allow: Boolean(values.allow),
    }),
  );
}

/** 行操作：离线许可。弹窗里列出该节点已签发的许可，并可新增/覆盖一条。 */
async function editOffline(agent: Agent): Promise<void> {
  const policies = agent.offline_policies ?? [];
  const values = await formDialog(
    `${agent.agent_id} 的离线许可`,
    [
      {
        key: "workflow_id",
        label: "Workflow ID",
        type: "string",
        help: policies.length
          ? `已签发：${policies.map((p) => `${p.workflow_id}（${p.seconds}s）`).join("、")}`
          : "尚未签发任何离线许可。",
      },
      { key: "seconds", label: "有效秒数", type: "integer", defaultValue: 300 },
    ],
    { confirmText: "保存离线许可" },
  );
  if (!values) return;
  const workflowId = String(values.workflow_id ?? "").trim();
  if (!workflowId) return;
  await perform(() =>
    client.call("agents.offline", {
      agent_id: agent.agent_id,
      workflow_id: workflowId,
      seconds: Number(values.seconds ?? 300),
    }),
  );
}

async function decide(operation: Operation, allow: boolean): Promise<void> {
  await perform(() =>
    client.call("agents.decide_operation", {
      assignment_id: operation.assignment_id,
      operation_id: operation.operation_id,
      fingerprint: operation.fingerprint,
      allow,
    }),
  );
}

defineExpose({ refresh, invite, busy });

onMounted(() => {
  void refresh();
});

onUnmounted(() => {
  // 在途响应作废：组件卸载后不再写状态
  registryRequest += 1;
});

// 注册表 3s 轮询：页面不可见时暂停
usePolling(poll, 3000);
</script>

<template>
  <section class="agent-panel">
    <p class="overview">在线 <strong>{{ overview.online }}/{{ overview.total }}</strong> · 有效槽位 <strong>{{ overview.slots }}</strong> · 待审批 <strong>{{ operationsError || !loaded ? "—" : overview.pending }}</strong></p>
    <p v-if="operationsError" role="alert" class="error-banner">审批同步失败 · {{operationsError}}<Button variant="outline" @click="refresh">重试</Button></p>
    <p v-if="registryUnavailable && !loadError" role="status" class="muted">
      无法刷新 Agent 列表{{ loaded ? "，正在显示上次读取的状态" : "" }}。
    </p>

    <DataTable
      v-model:search="search"
      v-model:page="page"
      search-label="搜索 Agent 节点"
      search-placeholder="搜索节点 ID 或标签"
      table-label="Agent 节点列表"
      :loading="!loaded"
      :error="loadError ? `加载 Agent 节点失败：${loadError}` : ''"
      :empty-text="query ? '没有匹配的 Agent 节点' : '暂无 Agent 节点'"
      :page-size="pageSize"
      :total="filtered.length"
      @retry="refresh()"
    >
      <template #head>
        <tr>
          <th>节点 ID</th>
          <th>状态</th>
          <th>标签与能力</th>
          <th>槽位（有效 / 上限）</th>
          <th>最近上报</th>
          <th class="w-12"></th>
        </tr>
      </template>
      <tr v-for="agent in rows" :key="agent.agent_id">
        <th scope="row" class="agent-id">{{ agent.agent_id }}</th>
        <td>
          <div class="agent-status">
            <span>{{ stateLabels[agent.state] }}</span>
            <span
              v-if="agent.state === 'active' || agent.state === 'draining'"
              class="connection-status"
              :class="{ online: agent.online }"
              >{{ agent.online ? "在线" : "离线" }}</span
            >
          </div>
        </td>
        <td>
          <div v-if="tags(agent).length || agent.report?.custom_nodes.length" class="agent-tags">
            <code v-for="tag in tags(agent)" :key="tag">{{ tag }}</code>
            <code
              v-for="node in agent.report?.custom_nodes ?? []"
              :key="node.node_type"
              :title="`${node.node_type} · ${node.content_hash}`"
              >custom-node:{{ node.package_id }}</code
            >
          </div>
          <span v-else class="muted">—</span>
        </td>
        <td class="agent-slots">{{ effectiveSlots(agent) }} / {{ agent.slot_limit }}</td>
        <td>
          <time
            v-if="agent.last_seen_ms !== null"
            :datetime="new Date(agent.last_seen_ms).toISOString()"
          >
            {{ new Date(agent.last_seen_ms).toLocaleString() }}
          </time>
          <span v-else class="muted">—</span>
        </td>
        <td class="text-right">
          <RowActions v-if="agent.state !== 'removed'" :label="`${agent.agent_id} 的操作`">
            <DropdownMenuItem :disabled="busy" @click="edit(agent)">编辑</DropdownMenuItem>
            <DropdownMenuItem v-if="agent.state === 'active'" :disabled="busy" @click="change('drain', agent.agent_id)">
              排空
            </DropdownMenuItem>
            <DropdownMenuItem
              v-if="agent.state === 'draining'"
              :disabled="busy"
              @click="change('resume', agent.agent_id)"
            >
              恢复
            </DropdownMenuItem>
            <DropdownMenuItem :disabled="busy" @click="change('rotate', agent.agent_id)">轮换凭据</DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuItem :disabled="busy" @click="editPermissions(agent)">执行权限</DropdownMenuItem>
            <DropdownMenuItem :disabled="busy" @click="editOffline(agent)">离线许可</DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" :disabled="busy" @click="change('remove', agent.agent_id)">
              移除
            </DropdownMenuItem>
          </RowActions>
          <span v-else class="muted">—</span>
        </td>
      </tr>
    </DataTable>

    <Card v-if="invitation" class="invitation">
      <CardHeader>
        <CardTitle>{{ invitation.agent_id }} 的注册邀请</CardTitle>
        <CardDescription>把令牌填入 Runner 主机的 FLOW_AGENT_ENROLLMENT_TOKEN。</CardDescription>
      </CardHeader>
      <CardContent>
        <output class="token">{{ invitation.enrollment_token }}</output>
        <p class="muted">
          在 Runner 主机首次启动时将令牌填入 <code>FLOW_AGENT_ENROLLMENT_TOKEN</code>。
        </p>
        <code class="cmd"
          >flow-agent --master-url wss://MASTER/workflow-agents/v1 --agent-id
          {{ invitation.agent_id }}</code
        >
        <span class="muted">{{ new Date(invitation.expires_at_ms).toLocaleString() }} 到期</span>
        <Button variant="ghost" type="button" @click="invitation = null">关闭</Button>
      </CardContent>
    </Card>

    <Card v-if="operations.length && !operationsError">
      <CardHeader>
        <CardTitle>待审批操作</CardTitle>
        <CardDescription>外部操作结果不明时需要人工裁决。</CardDescription>
      </CardHeader>
      <CardContent>
        <div v-for="operation in operations" :key="operation.operation_id" class="entry">
          <code>{{ operation.agent_id }} / {{ operation.run_id }} / {{ operation.node_id }}</code>
          <Button variant="outline" type="button" :disabled="busy" @click="decide(operation, true)">
            批准
          </Button>
          <Button variant="outline" type="button" :disabled="busy" @click="decide(operation, false)">
            拒绝
          </Button>
        </div>
      </CardContent>
    </Card>
  </section>
</template>

<style scoped>
.agent-panel {
  display: grid;
  gap: 1rem;
  min-width: 0;
}
.overview {
  margin: 0;
  color: var(--text2);
}
.overview strong {
  color: var(--text);
  font-variant-numeric: tabular-nums;
}
.entry {
  display: flex;
  flex-wrap: wrap;
  gap: 0.65rem;
  align-items: center;
}
.agent-id {
  color: var(--text);
  font-weight: 600;
  overflow-wrap: anywhere;
}
.agent-status {
  display: flex;
  align-items: center;
  gap: 0.55rem;
  white-space: nowrap;
}
.connection-status {
  color: var(--text2);
}
.connection-status.online {
  color: var(--ok);
}
.agent-tags {
  display: flex;
  flex-wrap: wrap;
  gap: 0.25rem;
}
.agent-tags code {
  background: var(--surface2);
  border-radius: 0.3rem;
  padding: 0.1rem 0.35rem;
  overflow-wrap: anywhere;
}
.agent-slots {
  white-space: nowrap;
  font-variant-numeric: tabular-nums;
}
.agent-panel time {
  white-space: nowrap;
}
.invitation .token {
  display: block;
  overflow-wrap: anywhere;
  font-family: var(--mono);
  margin-bottom: 0.5rem;
}
.invitation .cmd {
  display: block;
  overflow-wrap: anywhere;
  margin: 0.35rem 0;
}
</style>
