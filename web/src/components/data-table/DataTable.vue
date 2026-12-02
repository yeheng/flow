<script setup lang="ts">
import { computed, useSlots } from "vue";
import { ChevronLeft, ChevronRight, ChevronsLeft, ChevronsRight } from "@lucide/vue";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

const props = withDefaults(
  defineProps<{
    loading?: boolean;
    error?: string;
    emptyText?: string;
    search?: string;
    searchLabel?: string;
    searchPlaceholder?: string;
    page?: number;
    pageSize?: number;
    total?: number;
    tableLabel?: string;
  }>(),
  {
    search: "",
    page: 1,
    pageSize: 10,
    total: 0,
    emptyText: "没有结果",
  },
);

const emit = defineEmits<{
  "update:search": [value: string];
  "update:page": [value: number];
  retry: [];
}>();

const slots = useSlots();
const pageCount = computed(() => Math.max(1, Math.ceil(props.total / props.pageSize)));
const showPager = computed(() => !props.loading && props.total > 0 && !slots.footer);
</script>

<template>
  <div class="space-y-4">
    <div class="flex flex-1 flex-col items-start gap-2 md:flex-row md:items-center">
      <Input
        v-if="searchLabel"
        :model-value="search"
        type="search"
        class="h-8 w-full md:w-[250px]"
        :placeholder="searchPlaceholder || searchLabel"
        :aria-label="searchLabel"
        @update:model-value="emit('update:search', String($event ?? ''))"
      />
      <slot name="filters" />
    </div>

    <div v-if="error" role="alert" class="error-banner">
      <span>{{ error }}</span>
      <Button variant="outline" size="sm" type="button" @click="emit('retry')">重试</Button>
    </div>

    <div class="overflow-hidden rounded-md border">
      <table class="data-table" :aria-label="tableLabel">
        <thead>
          <slot name="head" />
        </thead>
        <tbody v-if="!loading">
          <slot />
          <tr v-if="!error && total === 0 && emptyText">
            <td colspan="99" class="h-24 text-center text-sm text-muted-foreground">{{ emptyText }}</td>
          </tr>
        </tbody>
      </table>
      <p v-if="loading" class="text-muted-foreground px-4 py-6 text-sm">加载中…</p>
    </div>

    <slot name="footer">
      <div v-if="showPager" class="flex items-center justify-end gap-6 px-2">
        <p class="text-sm font-medium">第 {{ page }} / {{ pageCount }} 页</p>
        <div class="flex items-center gap-2">
          <Button variant="outline" size="icon" type="button" class="size-8" aria-label="第一页" :disabled="page <= 1" @click="emit('update:page', 1)">
            <ChevronsLeft class="size-4" />
          </Button>
          <Button variant="outline" size="icon" type="button" class="size-8" aria-label="上一页" :disabled="page <= 1" @click="emit('update:page', page - 1)">
            <ChevronLeft class="size-4" />
          </Button>
          <Button variant="outline" size="icon" type="button" class="size-8" aria-label="下一页" :disabled="page >= pageCount" @click="emit('update:page', page + 1)">
            <ChevronRight class="size-4" />
          </Button>
          <Button variant="outline" size="icon" type="button" class="size-8" aria-label="最后一页" :disabled="page >= pageCount" @click="emit('update:page', pageCount)">
            <ChevronsRight class="size-4" />
          </Button>
        </div>
      </div>
    </slot>
  </div>
</template>
