<script setup lang="ts">
import { computed } from "vue";
import type { HTMLAttributes } from "vue";
import { PanelLeft } from "@lucide/vue";
import { cn } from "cn";
import { Button } from "@/components/ui/button";
import { useSidebar } from "@/components/ui/sidebar";
import { sidebarCollapsible } from "./layout-state";

const props = defineProps<{ class?: HTMLAttributes["class"] }>();
const { toggleSidebar, state, isMobile, openMobile } = useSidebar();

/** 侧栏还在屏上时，折叠入口在侧栏里。页头按钮只负责把已经藏起来的侧栏叫回来。 */
const showOpener = computed(
  () =>
    isMobile.value
      ? !openMobile.value
      : sidebarCollapsible.value === "offcanvas" && state.value === "collapsed",
);
</script>

<template>
  <header :class="cn('z-50 h-16 shrink-0', props.class)">
    <div class="relative flex h-full items-center gap-2 px-4">
      <Button
        v-if="showOpener"
        variant="ghost"
        size="icon"
        type="button"
        class="size-8"
        aria-label="打开导航"
        @click="toggleSidebar"
      >
        <PanelLeft />
      </Button>
      <slot />
    </div>
  </header>
</template>
