<script setup lang="ts">
import { Dialog, DialogContent, DialogTitle, DialogDescription, DialogTrigger } from "./ui/dialog";
import { runBadgeClass, runStatusLabel, sourceLabel } from "../state/labels";
import { fmtTime, runDuration } from "../state/time";
import type { RunRecord } from "../types";

defineProps<{ run: RunRecord; name: string }>();
</script>

<template>
  <Dialog>
    <DialogTrigger class="preview" :title="'快速查看 ' + name">{{ name }}</DialogTrigger>
    <DialogContent class="max-h-[85dvh] overflow-auto">
      <DialogTitle class="pr-6 wrap-anywhere">{{ name }} · v{{ run.workflow_version }}</DialogTitle>
      <DialogDescription class="font-mono wrap-anywhere">{{ run.id }}</DialogDescription>
      <div class="flex items-center flex-wrap gap-3">
        <span class="badge" :class="runBadgeClass(run.status)">{{
          runStatusLabel(run.status)
        }}</span>
        {{ sourceLabel(run.source) }} · {{ fmtTime(run.started_at) }} ·
        {{ runDuration(run.started_at, run.ended_at) }}
      </div>
      <pre
        v-if="run.error"
        class="text-destructive bg-destructive/5 rounded-lg p-3 whitespace-pre-wrap wrap-anywhere"
        >{{ run.error }}</pre>
      <div class="flex gap-4 flex-wrap">
        <RouterLink class="text-primary" :to="`/workflows/${run.workflow_id}/versions`"
          >查看工作流版本</RouterLink
        >
        <RouterLink class="text-primary" :to="`/runs/${run.id}`">完整运行详情 →</RouterLink>
      </div>
    </DialogContent>
  </Dialog>
</template>

<style scoped>
button.preview {
  color: var(--text);
  text-align: left;
  padding: 0;
  border: none;
  background: transparent;
  font-size: 14px;
  font-weight: 600;
  overflow-wrap: anywhere;
}
button.preview:hover {
  color: var(--signal);
}
</style>
