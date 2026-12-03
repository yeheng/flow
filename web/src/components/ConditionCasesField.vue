<script setup lang="ts">
/**
 * condition 的分支编辑器（x-widget: condition-cases）：按顺序逐条判定，首个为真
 * 的分支被选中；末尾固定展示不可编辑的「否则」兜底出口。
 *
 * 本地持有行状态，组件按节点 :key 重挂载时从 modelValue 初始化；行输入聚焦期间
 * 不做外部同步（undo/redo 等从外部改了 cases 时，非聚焦才同步回来），避免打断输入。
 */
import { computed, ref, watch } from "vue";
import type { ConditionCase } from "../state/condition";

const props = defineProps<{
  modelValue: unknown;
}>();
const emit = defineEmits<{ "update:modelValue": [value: ConditionCase[]] }>();

interface Row {
  seq: number;
  id: string;
  label: string;
  expr: string;
}

let seq = 0;
function rowsFromModel(value: unknown): Row[] {
  if (!Array.isArray(value)) return [];
  return value.map((item) => {
    const record =
      typeof item === "object" && item !== null ? (item as Record<string, unknown>) : {};
    return {
      seq: ++seq,
      id: typeof record.id === "string" ? record.id : "",
      label: typeof record.label === "string" ? record.label : "",
      expr: typeof record.expr === "string" ? record.expr : "",
    };
  });
}

const rows = ref<Row[]>(rowsFromModel(props.modelValue));
let focusCount = 0;
const focused = ref(false);
function onFocus(): void {
  focusCount += 1;
  focused.value = true;
}
function onBlur(): void {
  focusCount = Math.max(0, focusCount - 1);
  focused.value = focusCount > 0;
}

// 自己 emit 的值按引用跳过——否则删行后焦点离开输入框，resync 会把未写完的
// 空 id 行（未写入 params）从本地行状态里抹掉
let selfEmitted: unknown;
watch(
  () => props.modelValue,
  (v) => {
    if (v === selfEmitted) return;
    selfEmitted = undefined;
    if (focused.value) return;
    rows.value = rowsFromModel(v);
  },
);

function emitRows(): void {
  const cases: ConditionCase[] = rows.value.map((row) => ({
    id: row.id.trim(),
    expr: row.expr,
    // label 只是展示名：空的不落库，序列化保持干净
    ...(row.label.trim() ? { label: row.label.trim() } : {}),
  }));
  selfEmitted = cases;
  emit("update:modelValue", cases);
}

function nextCaseId(): string {
  let n = rows.value.length + 1;
  const used = new Set(rows.value.map((r) => r.id.trim()));
  while (used.has(`case_${n}`)) n++;
  return `case_${n}`;
}

function addRow(): void {
  rows.value.push({ seq: ++seq, id: nextCaseId(), label: "", expr: "false" });
  emitRows();
}

function removeRow(seqToRemove: number): void {
  rows.value = rows.value.filter((r) => r.seq !== seqToRemove);
  emitRows();
}

/** 重复或非法（空 / 含空白 / 过长 / 保留名）的 id：标红提示，具体文案由预校验给出 */
const badIds = computed(() => {
  const seen = new Set<string>();
  const bad = new Set<string>();
  for (const row of rows.value) {
    const id = row.id.trim();
    const invalid =
      id === "" ||
      /\s/.test(row.id) ||
      new TextEncoder().encode(row.id).length > 64 ||
      id === "in" ||
      id === "else";
    if (invalid || seen.has(id)) bad.add(id || `#${row.seq}`);
    seen.add(id);
  }
  return bad;
});

function isBad(row: Row): boolean {
  return badIds.value.has(row.id.trim() || `#${row.seq}`);
}
</script>

<template>
  <div>
    <div v-for="(row, index) in rows" :key="row.seq" class="case-card">
      <div class="case-head">
        <span class="case-order">{{ index + 1 }}</span>
        <input
          v-model="row.id"
          type="text"
          class="case-id"
          :class="{ 'case-bad': isBad(row) }"
          placeholder="端口 id"
          spellcheck="false"
          title="分支 id 即出端口名：非空、无空白、不超过 64 字节、节点内唯一，不能是 in / else"
          @input="emitRows"
          @focus="onFocus"
          @blur="onBlur"
        />
        <input
          v-model="row.label"
          type="text"
          class="case-label"
          placeholder="显示名（可选）"
          @input="emitRows"
          @focus="onFocus"
          @blur="onBlur"
        />
        <button
          type="button"
          class="case-remove"
          title="删除此分支（指向它的出边一并删除）"
          @click="removeRow(row.seq)"
        >
          ×
        </button>
      </div>
      <textarea
        v-model="row.expr"
        class="code case-expr"
        rows="2"
        spellcheck="false"
        placeholder="JS 表达式（可用 input 与 nodes），为真即命中本分支"
        @input="emitRows"
        @focus="onFocus"
        @blur="onBlur"
      ></textarea>
      <div v-if="row.expr.trim() === ''" class="field-error">分支缺少表达式</div>
    </div>
    <button type="button" class="case-add" @click="addRow">＋ 添加分支</button>
    <div class="case-else">
      <span class="case-order">兜底</span>
      <span>否则</span>
      <span class="case-else-help">以上分支都不命中时走这个出口</span>
    </div>
  </div>
</template>

<style scoped>
.case-card {
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 8px;
  margin-bottom: 8px;
}

.case-head {
  display: flex;
  gap: 6px;
  align-items: center;
  margin-bottom: 6px;
}

.case-order {
  flex: none;
  min-width: 20px;
  color: var(--text3);
  font-size: 11px;
  font-family: var(--mono);
  text-align: center;
}

.case-id {
  flex: 2;
  min-width: 0;
  font-family: var(--mono);
}

.case-label {
  flex: 3;
  min-width: 0;
}

.case-remove {
  flex: none;
  padding: 2px 8px;
  font-size: 13px;
  line-height: 1.4;
}

.case-expr {
  width: 100%;
  resize: vertical;
}

.case-add {
  padding: 2px 10px;
  font-size: 12px;
}

.case-else {
  display: flex;
  gap: 6px;
  align-items: center;
  margin-top: 8px;
  padding: 6px 8px;
  border: 1px dashed var(--border);
  border-radius: 6px;
  color: var(--text2);
  font-size: 12px;
}

.case-else-help {
  margin-left: auto;
  color: var(--text3);
  font-size: 11px;
}

.case-bad {
  border-color: var(--danger);
}
</style>
