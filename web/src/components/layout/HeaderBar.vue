<script setup lang="ts">
import type { HTMLAttributes } from "vue";
import { cn } from "cn";
import { Separator } from "@/components/ui/separator";
import { SidebarTrigger } from "@/components/ui/sidebar";
import HeaderCrumbs from "./HeaderCrumbs.vue";

const props = defineProps<{ class?: HTMLAttributes["class"] }>();
</script>

<template>
  <!-- 对齐 shadcn-vue-admin default layout：左侧 SidebarTrigger 负责收起，右侧放状态和工具。 -->
  <header
    :class="
      cn(
        'bg-background z-40 flex h-14 shrink-0 items-center gap-2 border-b px-3 sm:gap-3 sm:px-4',
        props.class,
      )
    "
  >
    <SidebarTrigger class="-ms-1 max-sm:size-9" />
    <Separator orientation="vertical" class="hidden h-4 sm:block" />
    <HeaderCrumbs class="min-w-0 flex-1" />
    <slot />
  </header>
</template>
