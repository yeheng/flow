<script setup lang="ts">
import { computed } from "vue";
import { client } from "@/rpc/client";

const connected = computed(() => client.connected.value);
const status = computed(() => (connected.value ? "已连接" : "未连接"));
</script>

<template>
  <p class="conn" :class="{ ok: connected }" :title="client.url">
    <span class="conn-dot" aria-hidden="true" />
    <span class="conn-label">{{ status }}</span>
  </p>
</template>

<style scoped>
.conn {
  display: flex;
  align-items: center;
  gap: 6px;
  margin: 0;
  font-size: 0.75rem;
  line-height: 1;
  color: var(--destructive);
  white-space: nowrap;
}

.conn.ok {
  color: var(--ok);
}

.conn-dot {
  width: 7px;
  height: 7px;
  flex: none;
  border-radius: 999px;
  background: currentColor;
}
</style>
