<script setup lang="ts">
import { ref, useId, watch } from "vue";
import { Eye, EyeOff } from "@lucide/vue";
import AppButton from "./AppButton.vue";
import type { FormField } from "../state/form-fields";
const props = defineProps<{ fields: FormField[]; values: Record<string, string> }>();
const id = useId();
const revealed = ref("");
watch(
  () => props.fields,
  () => {
    revealed.value = "";
  },
);
defineEmits<{ change: [key: string, value: string] }>();
</script>

<template>
  <div class="modal-fields">
    <div v-for="field in fields" :key="field.key" class="entry">
      <label :for="id + field.key"
        >{{ field.label }}<span v-if="field.required" class="required"> *</span></label
      >
      <select
        v-if="field.enum"
        :id="id + field.key"
        :value="values[field.key]"
        @change="$emit('change', field.key, ($event.target as HTMLSelectElement).value)"
      >
        <option value="">请选择</option>
        <option v-for="(value, i) in field.enum" :key="i" :value="JSON.stringify(value)">
          {{ String(value) }}
        </option>
      </select>
      <select
        v-else-if="field.type === 'boolean'"
        :id="id + field.key"
        :value="values[field.key]"
        @change="$emit('change', field.key, ($event.target as HTMLSelectElement).value)"
      >
        <option value="">请选择</option>
        <option value="true">是</option>
        <option value="false">否</option>
      </select>
      <textarea
        v-else-if="['json', 'object', 'array'].includes(field.type ?? '')"
        :id="id + field.key"
        :value="values[field.key]"
        rows="4"
        spellcheck="false"
        @input="$emit('change', field.key, ($event.target as HTMLTextAreaElement).value)"
      ></textarea>
      <div v-else class="flex items-center gap-2">
        <input
          :id="id + field.key"
          :type="
            field.secret
              ? revealed === field.key
                ? 'text'
                : 'password'
              : ['number', 'integer'].includes(field.type ?? '')
                ? 'number'
                : 'text'
          "
          :step="field.type === 'integer' ? '1' : 'any'"
          :value="values[field.key]"
          :autocomplete="field.secret ? 'new-password' : 'off'"
          @input="$emit('change', field.key, ($event.target as HTMLInputElement).value)"
        />
        <AppButton
          v-if="field.secret"
          type="button"
          variant="ghost"
          :aria-label="revealed === field.key ? '隐藏输入' : '显示输入'"
          @click="revealed = revealed === field.key ? '' : field.key"
        >
          <EyeOff v-if="revealed === field.key" /><Eye v-else />
        </AppButton>
      </div>
      <small v-if="field.help">{{ field.help }}</small>
    </div>
  </div>
</template>

<style scoped>
.modal-fields {
  display: grid;
  gap: 12px;
}
.entry {
  display: grid;
  gap: 5px;
}
input,
select,
textarea {
  width: 100%;
  box-sizing: border-box;
  min-width: 0;
  min-height: 38px;
}
small {
  color: var(--text2);
  white-space: pre-wrap;
}
.required {
  color: var(--danger);
}
</style>
