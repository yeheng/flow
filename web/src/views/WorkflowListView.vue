<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import * as api from "../api/flow";
import { createWorkflow, editor, refreshWorkflows, removeWorkflow } from "../state/editor";
import { importWorkflow, parseImportDocument } from "../state/workflow-io";
import { errText } from "../rpc/client";
import { confirmDialog, promptDialog } from "../state/modal";
import { toast } from "../state/toast";
import { Button } from "@/components/ui/button";
import { DropdownMenuItem } from "@/components/ui/dropdown-menu";
import BasicPage from "../components/layout/BasicPage.vue";
import DataTable from "../components/data-table/DataTable.vue";
import RowActions from "../components/data-table/RowActions.vue";

const router = useRouter();

/** 首次拉取完成前不展示空态，避免「暂无…」闪烁 */
const loaded = ref(false);
/** 拉取失败：展示错误条与重试，而不是把空列表当成「暂无工作流」 */
const error = ref("");
const creating = ref(false);
/** 正在删除的工作流 id：只禁用对应行的删除按钮 */
const deletingId = ref<string | null>(null);
const search = ref("");
const page = ref(1);
const pageSize = 10;
const query = computed(() => search.value.trim().toLowerCase());
const filtered = computed(() =>
  editor.workflows.filter((item) => {
    if (!query.value) return true;
    return item.name.toLowerCase().includes(query.value) || item.workflow_id.toLowerCase().includes(query.value);
  }),
);
const rows = computed(() => filtered.value.slice((page.value - 1) * pageSize, page.value * pageSize));
watch(query, () => {
  page.value = 1;
});

async function refresh(): Promise<void> {
  try {
    // 直接走 api：refreshWorkflows 内部吞掉错误并 toast，本页需要失败态来区分「空」和「拉取失败」
    editor.workflows = await api.listWorkflows();
    error.value = "";
  } catch (e) {
    error.value = errText(e);
  } finally {
    loaded.value = true;
  }
}

onMounted(() => {
  void refresh();
});

async function onCreate(): Promise<void> {
  if (creating.value) return;
  const name = await promptDialog("工作流名称");
  if (!name?.trim()) return;
  creating.value = true;
  try {
    const id = await createWorkflow(name.trim());
    if (id) void router.push(`/workflows/${id}`);
  } finally {
    creating.value = false;
  }
}

async function onDelete(id: string): Promise<void> {
  if (deletingId.value) return;
  if (
    await confirmDialog("确定删除该工作流？删除后将从列表隐藏并移除触发器，已有运行记录会保留。", {
      danger: true,
    })
  ) {
    deletingId.value = id;
    try {
      await removeWorkflow(id);
    } finally {
      deletingId.value = null;
    }
  }
}

// ---- 导入（flow-cli workflow import 的 web 形态：{name, definition} 信封或裸
// definition，按 name upsert，默认发布） ----
const fileInput = ref<HTMLInputElement | null>(null);
const importing = ref(false);

function onPickFile(): void {
  fileInput.value?.click();
}

async function onFileChange(event: Event): Promise<void> {
  const input = event.target as HTMLInputElement;
  const file = input.files?.[0];
  // 允许重复选择同一个文件：清空 value，否则 change 不再触发
  input.value = "";
  if (!file || importing.value) return;
  let parsed;
  try {
    parsed = parseImportDocument(await file.text(), file.name);
  } catch (e) {
    toast.error(e instanceof Error ? e.message : String(e));
    return;
  }
  // 名字可改（预填信封 name 或文件名），确认后导入并发布
  const name = await promptDialog(
    `导入「${file.name}」→ 工作流名称（同名将追加新版本，导入后自动发布）`,
    parsed.name,
  );
  if (name === null || !name.trim()) return;
  importing.value = true;
  try {
    const result = await importWorkflow(name.trim(), parsed.definition);
    if (!result) return;
    toast.success(
      `已导入 ${result.name} v${result.version}（${result.created ? "新建" : "追加版本"}，已发布）`,
    );
    await refreshWorkflows();
    void router.push(`/workflows/${result.workflow_id}`);
  } catch (e) {
    toast.error(errText(e));
  } finally {
    importing.value = false;
  }
}
</script>

<template>
  <BasicPage class="workflow-page" title="工作流" description="新建、导入，或打开已有流程。">
    <template #actions>
      <Button variant="outline" type="button" :disabled="importing" @click="onPickFile">
        {{ importing ? "导入中…" : "导入" }}
      </Button>
      <Button type="button" :disabled="creating" @click="onCreate">新建</Button>
    </template>
    <input
      ref="fileInput"
      type="file"
      accept=".json,application/json"
      class="import-input"
      @change="onFileChange"
    />
    <DataTable
      v-model:search="search"
      v-model:page="page"
      search-label="搜索工作流"
      search-placeholder="搜索名称或 ID"
      :loading="!loaded"
      :error="error ? `加载工作流失败：${error}` : ''"
      :empty-text="query ? '没有匹配的工作流' : '暂无工作流，点击「新建」开始'"
      :page-size="pageSize"
      :total="filtered.length"
      @retry="refresh()"
    >
      <template #head>
        <tr>
          <th>名称</th>
          <th>最新版本</th>
          <th>已发布版本</th><th>发布状态</th>
          <th class="w-12"></th>
        </tr>
      </template>
      <tr v-for="w in rows" :key="w.workflow_id">
        <td class="wf-cell">
          <RouterLink class="link" :to="`/workflows/${w.workflow_id}`">{{ w.name }}</RouterLink>
        </td>
        <td>v{{ w.latest_version }}</td>
        <td>
          <span v-if="w.published_version" class="published">v{{ w.published_version }}</span>
          <span v-else class="muted">—</span>
        </td>
        <td>
          <span v-if="!w.published_version" class="badge">从未发布</span>
          <RouterLink v-else-if="w.latest_version !== w.published_version" class="badge run-awaiting" :to="`/workflows/${w.workflow_id}/versions`">有未发布修改</RouterLink>
          <span v-else class="badge run-succeeded">已同步</span>
        </td>
        <td class="text-right">
          <RowActions>
            <DropdownMenuItem as-child>
              <RouterLink :to="`/workflows/${w.workflow_id}`">打开</RouterLink>
            </DropdownMenuItem>
            <DropdownMenuItem as-child>
              <RouterLink :to="`/workflows/${w.workflow_id}/versions`">版本</RouterLink>
            </DropdownMenuItem>
            <DropdownMenuItem as-child>
              <RouterLink :to="`/workflows/${w.workflow_id}/triggers`">触发器</RouterLink>
            </DropdownMenuItem>
            <DropdownMenuItem as-child>
              <RouterLink :to="`/workflows/${w.workflow_id}/runs`">运行记录</RouterLink>
            </DropdownMenuItem>
            <DropdownMenuItem
              variant="destructive"
              :disabled="deletingId === w.workflow_id"
              @click="onDelete(w.workflow_id)"
            >
              删除
            </DropdownMenuItem>
          </RowActions>
        </td>
      </tr>
    </DataTable>
  </BasicPage>
</template>

<style scoped>
.import-input {
  display: none;
}

/* 长名称可能没有空白/为中文，允许折行避免横向撑破表格 */
.wf-cell {
  overflow-wrap: anywhere;
}
</style>
