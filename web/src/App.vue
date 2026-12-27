<script setup lang="ts">
import { Search } from "@lucide/vue";
import { computed, watch } from "vue";
import { useRoute } from "vue-router";
import { client } from "./rpc/client";
import AppToasts from "./components/AppToasts.vue";
import AppModal from "./components/AppModal.vue";
import AppSidebar from "./components/layout/AppSidebar.vue";
import CommandMenu from "./components/layout/CommandMenu.vue";
import ConfigDrawer from "./components/layout/ConfigDrawer.vue";
import HeaderBar from "./components/layout/HeaderBar.vue";
import NavUser from "./components/layout/NavUser.vue";
import ProfileMenu from "./components/layout/ProfileMenu.vue";
import { openCommandMenu } from "./components/layout/command-menu";
import { Button } from "@/components/ui/button";
import { SidebarInset, SidebarProvider } from "@/components/ui/sidebar";
import { environments, refreshEnvironments, selectedEnvironment } from "./state/environments";
import { refreshSecrets } from "./state/editor";

const route = useRoute();

/** 画布页自己有顶栏，不再套一层管理页 header。 */
const instrument = computed(
  () => /^\/workflows\/[^/]+$/.test(route.path) || /^\/runs\/[^/]+$/.test(route.path),
);

watch(
  [selectedEnvironment, () => environments.value.find((e) => e.id === selectedEnvironment.value)?.revision],
  () => {
    void refreshSecrets();
  },
);
watch(
  () => client.connected.value,
  (value) => {
    if (value)
      void refreshEnvironments().catch(() => {
        environments.value = [];
        selectedEnvironment.value = "default";
      });
  },
  { immediate: true },
);
</script>

<template>
  <SidebarProvider class="h-svh overflow-hidden">
    <a class="skip" href="#content">跳到主内容</a>
    <AppSidebar />
    <SidebarInset class="@container/content h-svh min-h-0 overflow-hidden md:h-[calc(100svh-1rem)]">
      <HeaderBar v-if="!instrument">
        <div class="ms-auto flex items-center gap-2 sm:gap-3">
          <Button variant="outline" size="sm" type="button" aria-label="打开搜索" @click="openCommandMenu()">
            <Search class="size-4" />
            <span class="hidden sm:inline">搜索</span>
          </Button>
          <NavUser />
          <ConfigDrawer />
          <ProfileMenu />
        </div>
      </HeaderBar>
      <div id="content" class="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
        <RouterView />
      </div>
    </SidebarInset>
  </SidebarProvider>
  <CommandMenu />
  <AppToasts />
  <AppModal />
</template>

<style scoped>
.skip {
  position: fixed;
  inset-inline-start: 11rem;
  z-index: 100;
  translate: 0 -13rem;
  background: var(--primary);
  color: var(--primary-foreground);
  padding: 0.5rem 1rem;
  font-size: 0.875rem;
  font-weight: 500;
  border-radius: var(--radius);
}

.skip:focus {
  translate: 0 0.75rem;
}
</style>

