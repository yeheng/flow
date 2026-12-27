<script setup lang="ts">
import { Copy } from "@lucide/vue";
import { copyWithToast } from "../state/clipboard";
import { shortRunId } from "../state/labels";

defineProps<{ id: string }>();
</script>

<template>
  <button
    type="button"
    class="copy-id inline-flex items-center gap-1.5"
    :title="id"
    :aria-label="`复制运行 ID ${id}`"
    @click="copyWithToast(id, 'run id')"
  >
    {{ shortRunId(id) }}
    <Copy class="size-3.5" aria-hidden="true" />
  </button>
</template>
