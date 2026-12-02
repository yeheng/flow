<script setup lang="ts">
defineProps<{
  title?: string;
  description?: string;
}>();
</script>

<template>
  <!-- 结构对齐 shadcn-vue-admin BasicPage / BasicHeader。h2 和 page-header 保留给现有测试。 -->
  <div class="page">
    <header class="page-header">
      <div>
        <slot name="title">
          <h2>{{ title }}</h2>
        </slot>
        <p v-if="description || $slots.description" class="page-desc">
          <slot name="description">{{ description }}</slot>
        </p>
      </div>
      <aside v-if="$slots.actions" class="flex flex-wrap items-center gap-2">
        <slot name="actions" />
      </aside>
    </header>
    <slot />
  </div>
</template>
