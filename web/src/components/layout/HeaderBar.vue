<script setup lang="ts">
import type { HTMLAttributes } from "vue";
import { cn } from "cn";
import { Separator } from "@/components/ui/separator";
import { SidebarTrigger } from "@/components/ui/sidebar";

const props = defineProps<{ class?: HTMLAttributes["class"] }>();
</script>

<template>
  <!-- 对齐 shadcn-vue-admin default layout：左侧 SidebarTrigger 负责收起，右侧放状态和工具。 -->
  <header
    :class="
      cn(
        'bg-background z-40 flex h-14 shrink-0 items-center gap-3 border-b px-4',
        props.class,
      )
    "
  >
    <SidebarTrigger class="-ms-1" />
    <Separator orientation="vertical" class="h-4" />
    <slot />
  </header>
</template>
