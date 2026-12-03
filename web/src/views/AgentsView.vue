<script setup lang="ts">
import { ref } from "vue";
import { Button } from "@/components/ui/button";
import BasicPage from "../components/layout/BasicPage.vue";
import WorkflowAgentsPanel from "../components/WorkflowAgentsPanel.vue";

/**
 * Master–Agent 管理页：注册表、执行权限、离线许可与待审批操作都在面板里，
 * 页头只放标题与刷新/邀请入口（列表与新建表单由面板按工作流列表的形态渲染）。
 */
const panel = ref<InstanceType<typeof WorkflowAgentsPanel> | null>(null);
</script>

<template>
  <BasicPage title="Agent 节点" description="远程执行节点，整次 Run 由同一节点编排">
    <template #actions>
      <Button variant="outline" type="button" :disabled="!panel" @click="panel?.refresh()">
        刷新
      </Button>
      <Button type="button" :disabled="!panel || panel.busy" @click="panel?.invite()">
        邀请节点
      </Button>
    </template>
    <WorkflowAgentsPanel ref="panel" />
  </BasicPage>
</template>
