<script setup lang="ts">
import { Sidebar, SidebarContent, SidebarHeader } from "@/components/ui/sidebar";
import { sidebarVariant } from "./layout-state";
import { navGroups } from "./nav";
import NavGroup from "./NavGroup.vue";
import TeamSwitcher from "./TeamSwitcher.vue";
</script>

<template>
  <!-- 模板固定 icon 折叠。收起由页头 SidebarTrigger 触发，不在菜单项上再挂一个点了没反应的按钮。 -->
  <Sidebar collapsible="icon" :variant="sidebarVariant">
    <SidebarHeader>
      <TeamSwitcher />
    </SidebarHeader>
    <SidebarContent>
      <nav class="nav">
        <NavGroup v-for="group in navGroups" :key="group.title" :group="group" />
      </nav>
    </SidebarContent>
  </Sidebar>
</template>
