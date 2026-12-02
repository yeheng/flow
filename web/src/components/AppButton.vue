<script setup lang="ts">
import { computed, ref } from "vue";
import { cn } from "cn";
import { buttonVariants } from "@/components/ui/button";

// 管理页按钮走 shadcn buttonVariants。variant 名称保持原调用约定，
// 避免把 primary/link-danger 散回各页面。data-slot 让它逃出画布用的原生按钮样式。
const props = withDefaults(
  defineProps<{
    variant?: "default" | "primary" | "danger" | "ghost" | "link" | "link-danger";
  }>(),
  { variant: "default" },
);

const root = ref<HTMLButtonElement | null>(null);
defineExpose({ focus: () => root.value?.focus() });

const visual = computed(() => {
  const link = props.variant === "link" || props.variant === "link-danger";
  const variant = props.variant === "primary"
    ? "default"
    : props.variant === "danger"
      ? "destructive"
      : props.variant === "ghost"
        ? "ghost"
        : link
          ? "link"
          : "outline";
  return cn(
    buttonVariants({ variant, size: "sm" }),
    link && "h-auto px-0",
    props.variant === "link-danger" && "text-destructive hover:text-destructive",
  );
});
</script>

<template>
  <button ref="root" data-slot="button" :class="visual">
    <slot />
  </button>
</template>
