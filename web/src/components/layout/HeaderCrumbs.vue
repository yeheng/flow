<script setup lang="ts">
import { computed } from "vue";
import { useRoute } from "vue-router";
import { editor } from "../../state/editor";
import { headerCrumbs } from "./header-crumbs";

const route = useRoute();
const crumbs = computed(() => headerCrumbs(route.path, editor.workflows));
</script>

<template>
  <nav v-show="crumbs.length" aria-label="面包屑" class="min-w-0">
    <ol class="flex min-w-0 items-center gap-1.5 text-sm text-muted-foreground">
      <li v-for="(crumb, index) in crumbs" :key="`${index}:${crumb.label}`" class="flex min-w-0 items-center gap-1.5 max-sm:not-last:hidden">
        <span v-if="index > 0" class="max-sm:hidden" aria-hidden="true">/</span>
        <RouterLink
          v-if="crumb.to && index < crumbs.length - 1"
          :to="crumb.to"
          class="truncate hover:text-foreground"
        >
          {{ crumb.label }}
        </RouterLink>
        <span v-else class="truncate font-medium text-foreground">{{ crumb.label }}</span>
      </li>
    </ol>
  </nav>
</template>
