<script setup lang="ts">
import { computed, nextTick, ref, useId, watch } from "vue";
import { nodeValidationError, selectedNode, setConditionCases } from "../state/editor";
import { editableCases, type ConditionCase } from "../state/condition";
import { useModalFocusTrap } from "../state/modal-a11y";
import { commitParams, endParamEdit } from "../state/history";
import { openOverlay, overlaysOf, type OverlayEntry } from "../state/overlays";
import { isDesktop } from "../platform";
import PlaywrightSetup from "./PlaywrightSetup.vue";
import SchemaField from "./SchemaField.vue";
import AppButton from "./AppButton.vue";

/** 栈上 params 条目的载荷：nodeId 标识编辑目标（入口：双击节点/右键「编辑参数」/校验定位） */
export interface ParamsPayload {
  nodeId: string;
}

import NodeDebugPanel from "./debug/NodeDebugPanel.vue";
const debugging=ref(false)
const node = selectedNode;
const data = computed(() => node.value?.data ?? null);
const desc = computed(() => data.value?.nodeType ?? null);
const schema = computed(() => desc.value?.params_schema ?? null);
// 校验错误内联展示：弹层盖住画布，节点上的红框在编辑期间不可见
const invalidMsg = computed(() => (node.value ? nodeValidationError(node.value.id) : null));
const nameInput = ref<HTMLInputElement>();

/** 开 = 栈上有 params 条目且选中节点还在；Esc 由全局弹层栈关栈顶，此处不再监听 */
const entry = computed<OverlayEntry<ParamsPayload> | null>(
  () => overlaysOf<ParamsPayload>("params")[0] ?? null,
);
const open = computed(() => !!entry.value && !!node.value);

const dialogEl = ref<HTMLElement | null>(null);
const titleId = useId();
/** 打开弹窗前的焦点目标（触发按钮/画布节点）：关闭时还原 */
const prevFocus = ref<HTMLElement | null>(null);

// 右键「编辑参数」要直达改名：打开弹窗即聚焦名称输入框；关闭时把焦点还给打开前的元素
watch(
  [open, () => node.value?.id],
  async ([isOpen], [, prevId], onCleanup) => {
    debugging.value=false;
    if (!isOpen) {
      endParamEdit();
      const el = prevFocus.value;
      prevFocus.value = null;
      el?.focus();
      return;
    }
    if (prevFocus.value === null) {
      prevFocus.value = (document.activeElement as HTMLElement | null) ?? null;
    }
    let cancelled = false;
    onCleanup(() => (cancelled = true));
    await nextTick();
    if (cancelled) return;
    nameInput.value?.focus();
    // 换节点重开时全选，便于直接覆盖
    if (prevId !== node.value?.id) nameInput.value?.select();
  },
  { immediate: true },
);

function close(): void {
  entry.value?.close();
}

// Tab 焦点圈定在弹层内（Esc 走全局弹层栈）
useModalFocusTrap(dialogEl, open);

function onName(ev: Event): void {
  if (!data.value || !node.value) return;
  // 同字段连续输入合并为一条 undo 历史
  commitParams(`${node.value.id}:__name__`);
  data.value.name = (ev.target as HTMLInputElement).value;
}

/** 旧版兼容字段（x-hidden）不进表单：服务端仍接受，但新定义只该用新写法 */
const visibleProperties = computed(() =>
  Object.entries(schema.value?.properties ?? {}).filter(([, prop]) => !prop["x-hidden"]),
);

/** 表单读值：旧版单条件节点（仅 expr）的分支编辑器把它显示为一条 id 为 true 的分支 */
function paramValue(key: string): unknown {
  if (key === "cases" && desc.value?.type === "condition") return editableCases(data.value?.params);
  return data.value?.params[key];
}

function setParam(name: string, value: unknown): void {
  if (!data.value || !node.value) return;
  // condition 的分支表随端口走（旧版 false 出边改接 else、改名跟随、删分支删边）
  if (name === "cases" && Array.isArray(value)) {
    setConditionCases(node.value, value as ConditionCase[]);
    return;
  }
  commitParams(`${node.value.id}:${name}`);
  if (value === undefined) {
    delete data.value.params[name];
  } else {
    data.value.params[name] = value;
  }
}

const retry = computed(
  () => (data.value?.params.retry ?? {}) as { max_attempts?: number; backoff_ms?: number },
);

function setRetry(key: "max_attempts" | "backoff_ms", ev: Event): void {
  const v = (ev.target as HTMLInputElement).valueAsNumber;
  const next: Record<string, unknown> = { ...retry.value, [key]: Number.isNaN(v) ? undefined : v };
  // 两个字段都为空时整体删除 retry（空值语义在写入侧收敛，序列化器不认识具体参数名）
  const clean = Object.fromEntries(Object.entries(next).filter(([, x]) => x !== undefined));
  setParam("retry", Object.keys(clean).length > 0 ? clean : undefined);
}

function editPermissions(): void {
  if (!node.value) return;
  const nodeId = node.value.id;
  close();
  openOverlay("canvas-permissions", { nodeId });
}
</script>

<template>
  <div v-if="open" class="params-overlay" @click.self="close">
    <div
      ref="dialogEl"
      class="params-modal" :class="{debugging}"
      role="dialog"
      aria-modal="true"
      :aria-labelledby="titleId"
    >
      <header class="params-header">
        <h3 :id="titleId">编辑参数</h3>
        <span v-if="node && data" class="params-subtitle">
          {{ data.nodeType.label }} · {{ node.id }}
        </span>
        <button class="params-close" title="关闭 (Esc)" @click="close">×</button>
      </header>
      <div class="params-columns">
      <div class="params-body">
        <template v-if="node && data && desc">
          <p v-if="invalidMsg" role="alert" class="params-invalid">{{ invalidMsg }}</p>
          <div class="field">
            <label>节点 id</label>
            <div class="field-static">{{ node.id }}</div>
          </div>
          <div class="field">
            <label for="node-name">名称</label>
            <input id="node-name" ref="nameInput" type="text" :value="data.name" @input="onName" />
          </div>
          <PlaywrightSetup
            v-if="desc.type === 'playwright' && isDesktop()"
            :key="node.id"
            :browser="String(data.params.browser || 'chromium')"
            :empty="!data.params.script"
            @example="setParam('script', $event)"
          />
          <!-- key 带节点 id：切换节点时强制重建，清掉 json 等字段的本地编辑状态 -->
          <SchemaField
            v-for="([key, prop]) in visibleProperties"
            :key="`${node.id}:${key}`"
            :name="key"
            :schema="prop"
            :required="schema?.required?.includes(key)"
            :model-value="paramValue(key)"
            @update:model-value="setParam(key, $event)"
          />
          <fieldset v-if="desc.supports_retry" class="retry">
            <legend>重试</legend>
            <p v-if="desc.retry_scope === 'declared_repeatable_only'" class="retry-warning">
              自动重试只对显式声明可重复（effect_policy=repeatable）的失败生效
            </p>
            <p v-if="desc.side_effect" class="retry-warning">
              该节点会产生外部副作用：自动重试只用于脚本/条件等可安全重算的失败；崩溃恢复后结果未知的操作会挂起等人工裁决，不会自动重发。
            </p>
            <div class="field">
              <label for="retry-max-attempts">最大尝试次数</label>
              <input
                id="retry-max-attempts"
                type="number"
                min="1"
                :value="retry.max_attempts ?? ''"
                placeholder="1"
                @input="setRetry('max_attempts', $event)"
              />
            </div>
            <div class="field">
              <label for="retry-backoff-ms">退避（毫秒）</label>
              <input
                id="retry-backoff-ms"
                type="number"
                min="0"
                :value="retry.backoff_ms ?? ''"
                placeholder="0"
                @input="setRetry('backoff_ms', $event)"
              />
            </div>
          </fieldset>
        </template>
      </div>
      <NodeDebugPanel v-if="debugging && node" :key="node.id" :node="node" />
      </div>
      <footer class="params-footer">
        <AppButton :aria-expanded="debugging" @click="debugging=!debugging">{{debugging?"收起调试":"调试当前节点"}}</AppButton>
        <span class="muted params-hint">修改应用到画布，发布后用于新运行；⌘Z 可撤销</span>
        <AppButton @click="editPermissions">编辑节点权限</AppButton>
        <AppButton variant="primary" @click="close">完成</AppButton>
      </footer>
    </div>
  </div>
</template>

<style scoped>
.params-overlay {
  position: fixed;
  inset: 0;
  z-index: 80;
  background: rgba(0, 0, 0, 0.5);
  display: flex;
  align-items: center;
  justify-content: center;
}

.params-modal {
  width: 65vw;
  max-height: 82vh;
  display: flex;
  flex-direction: column;
  background: var(--surface);
  border: 1px solid var(--border2);
  border-radius: var(--radius);
  box-shadow: 0 8px 32px var(--shadow-hover);
}

.params-header {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 12px 16px;
  border-bottom: 1px solid var(--border);
}

.params-header h3 {
  margin: 0;
  font-size: 14px;
}

.params-subtitle {
  color: var(--text2);
  font-size: 12px;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.params-close {
  margin-left: auto;
  padding: 0 8px;
  border: none;
  background: none;
  font-size: 18px;
  line-height: 1.2;
  color: var(--text2);
}

.params-close:hover {
  color: var(--text);
  background: var(--surface2);
}

.params-columns{display:grid;min-height:0;grid-template-columns:minmax(0,1fr)}
.params-modal.debugging{width:min(1320px,96vw);height:86vh}
.debugging .params-columns{flex:1;grid-template-columns:minmax(0,1.2fr) minmax(320px,1fr)}
@media(max-width:760px){
.debugging .params-columns{grid-template-columns:minmax(0,1fr);grid-template-rows:1fr 1fr}
.params-footer{flex-wrap:wrap}
.params-footer .params-hint{display:none}
}
.params-body {
  padding: 14px 16px;
  overflow-y: auto;
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.params-invalid {
  margin: 0;
  padding: 8px 12px;
  border: 1px solid var(--danger);
  border-radius: 8px;
  background: color-mix(in srgb, var(--danger) 12%, transparent);
  color: var(--danger);
  font-size: 12px;
  line-height: 1.5;
}

.params-footer {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 10px 16px;
  border-top: 1px solid var(--border);
}

.params-footer .params-hint {
  margin-right: auto;
  font-size: 12px;
}

fieldset.retry {
  border: 1px solid var(--border);
  border-radius: 6px;
  margin: 0;
  padding: 8px;
}

fieldset.retry legend {
  color: var(--text2);
  font-size: 12px;
}

.retry-warning {
  margin: 6px 0 8px;
  color: var(--warn);
  font-size: 11px;
  line-height: 1.5;
}
</style>
