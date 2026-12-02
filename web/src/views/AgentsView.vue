<script setup lang="ts">
import { ref } from "vue";
import AppButton from "../components/AppButton.vue";
import WorkflowAgentsPanel from "../components/WorkflowAgentsPanel.vue";

/**
 * Master–Agent 管理页：注册表、执行权限、离线许可与待审批操作都在面板里，
 * 页头只放标题与刷新（面板自带的标题行已让位给这里）。
 */
const panel = ref<InstanceType<typeof WorkflowAgentsPanel> | null>(null);
</script>

<template>
  <div class="page">
    <div class="page-header">
      <h2>
        Agent 节点
        <span class="muted">远程执行节点，整次 Run 由同一节点编排</span>
      </h2>
      <div class="header-actions">
        <AppButton :disabled="!panel || panel.busy" @click="panel?.refresh()">刷新</AppButton>
      </div>
    </div>
    <WorkflowAgentsPanel ref="panel" />
  </div>
</template>

<style scoped>
.header-actions {
  display: flex;
  align-items: center;
  gap: 10px;
}
</style>
