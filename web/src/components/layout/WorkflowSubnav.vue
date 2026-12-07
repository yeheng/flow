<script setup lang="ts">
import { computed } from "vue";
import { useRoute } from "vue-router";

const props = defineProps<{ workflowId: string }>();
const route = useRoute();

const items = computed(() => {
  const id = props.workflowId;
  return [
    { title: "画布", to: `/workflows/${id}` },
    { title: "版本", to: `/workflows/${id}/versions` },
    { title: "触发器", to: `/workflows/${id}/triggers` },
    { title: "权限", to: `/workflows/${id}/permissions` },
    { title: "运行", to: `/workflows/${id}/runs` },
  ];
});

function current(to: string): boolean {
  return route.path === to;
}
</script>

<template>
  <nav class="workflow-subnav" aria-label="工作流">
    <RouterLink
      v-for="item in items"
      :key="item.to"
      :to="item.to"
      :class="{ 'is-active': current(item.to) }"
      :aria-current="current(item.to) ? 'page' : undefined"
    >
      {{ item.title }}
    </RouterLink>
  </nav>
</template>

<style scoped>
.workflow-subnav {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 2px;
  padding: 2px;
  border: 1px solid var(--border);
  border-radius: var(--radius);
  background: var(--muted);
}

.workflow-subnav a {
  padding: 0.2rem 0.55rem;
  border-radius: calc(var(--radius) - 2px);
  font-size: 0.8125rem;
  line-height: 1.4;
  color: var(--muted-foreground);
  text-decoration: none;
}

.workflow-subnav a.is-active {
  background: var(--background);
  color: var(--foreground);
  font-weight: 600;
}
</style>
