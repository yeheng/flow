<script setup lang="ts">
import { PanelLeftClose, PanelLeftOpen } from "@lucide/vue";
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarRail,
  useSidebar,
} from "@/components/ui/sidebar";
import { sidebarCollapsible, sidebarVariant } from "./layout-state";
import { navGroups } from "./nav";
import NavGroup from "./NavGroup.vue";
import TeamSwitcher from "./TeamSwitcher.vue";

const { toggleSidebar, state } = useSidebar();
</script>

<template>
  <Sidebar :collapsible="sidebarCollapsible" :variant="sidebarVariant">
    <SidebarHeader>
      <TeamSwitcher />
    </SidebarHeader>
    <SidebarContent>
      <nav class="nav">
        <NavGroup v-for="group in navGroups" :key="group.title" :group="group" />
      </nav>
    </SidebarContent>
    <SidebarFooter>
      <SidebarMenu>
        <SidebarMenuItem>
          <SidebarMenuButton
            :tooltip="state === 'collapsed' ? '展开侧栏' : '收起侧栏'"
            @click="toggleSidebar"
          >
            <PanelLeftClose v-if="state === 'expanded'" />
            <PanelLeftOpen v-else />
            <span>{{ state === "collapsed" ? "展开侧栏" : "收起侧栏" }}</span>
          </SidebarMenuButton>
        </SidebarMenuItem>
      </SidebarMenu>
    </SidebarFooter>
    <SidebarRail />
  </Sidebar>
</template>
