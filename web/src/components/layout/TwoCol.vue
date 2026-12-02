<script setup lang="ts">
import { cn } from "cn";
import type { HTMLAttributes } from "vue";

const props = defineProps<{ class?: HTMLAttributes["class"] }>();
</script>

<template>
  <!-- 对齐 shadcn-vue-admin two-col.vue：窄侧栏 + 内容。 -->
  <div :class="cn('grid w-full grid-cols-1 gap-4 lg:grid-cols-[200px_1fr]', props.class)">
    <aside class="min-w-0">
      <slot name="aside" />
    </aside>
    <section class="min-w-0">
      <slot />
    </section>
  </div>
</template>
