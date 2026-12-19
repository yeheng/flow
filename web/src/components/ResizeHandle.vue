<script setup lang="ts">
const props = defineProps<{
  orientation: "vertical" | "horizontal";
  label: string;
  reverse?: boolean;
}>();
const emit = defineEmits<{ dragstart: [PointerEvent]; adjust: [delta: number] }>();
function resize(e: KeyboardEvent) {
  const keys =
    props.orientation === "vertical" ? ["ArrowLeft", "ArrowRight"] : ["ArrowUp", "ArrowDown"];
  if (!keys.includes(e.key) && e.key !== "Enter") return;
  e.preventDefault();
  e.stopPropagation();
  const step = props.reverse ? -24 : 24;
  emit("adjust", e.key === "Enter" ? 0 : e.key === keys[0] ? -step : step);
}
</script>

<template>
  <div
    role="separator"
    tabindex="0"
    :aria-orientation="orientation"
    :aria-label="label + '，方向键调整，回车恢复默认'"
    class="resize-handle"
    :class="orientation"
    @keydown="resize"
    @pointerdown="emit('dragstart', $event)"
  />
</template>

<style scoped>
.resize-handle {
  position: absolute;
  z-index: 5;
}

/* 贴哪条边由使用方用 fallthrough class 定位（edge-top/left/right） */
.resize-handle.vertical {
  top: 0;
  bottom: 0;
  width: 8px;
  cursor: col-resize;
}

.resize-handle.horizontal {
  left: 0;
  right: 0;
  height: 8px;
  cursor: row-resize;
}

.resize-handle:focus-visible,
.resize-handle:hover {
  background: var(--signal);
}
</style>
