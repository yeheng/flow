<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { editor } from "../../state/editor";
import { overlaysOf, topOverlay } from "../../state/overlays";
import {
  commandItems,
  commandShortcutIgnored,
  isCommandShortcut,
  openCommandMenu,
  type CommandItem,
} from "./command-menu";

const router = useRouter();
const query = ref("");
const active = ref(0);
const inputEl = ref<HTMLInputElement | null>(null);

const open = computed(() => overlaysOf("command").length > 0);
const items = computed(() => commandItems(editor.workflows, query.value));
const groups = computed(() => {
  const order: CommandItem["group"][] = ["页面", "工作流"];
  return order
    .map((group) => ({ group, items: items.value.filter((item) => item.group === group) }))
    .filter((section) => section.items.length > 0);
});

watch(open, async (value) => {
  if (!value) return;
  query.value = "";
  active.value = 0;
  await nextTick();
  inputEl.value?.focus();
});

watch(items, (list) => {
  if (active.value >= list.length) active.value = 0;
});

function close(): void {
  overlaysOf("command")[0]?.close();
}

function onOpen(value: boolean): void {
  if (!value) close();
}

function indexOf(item: CommandItem): number {
  return items.value.findIndex((candidate) => candidate.id === item.id);
}

function go(item: CommandItem): void {
  close();
  void router.push(item.to);
}

function move(delta: number): void {
  const count = items.value.length;
  if (!count) return;
  active.value = (active.value + delta + count) % count;
}

function onWindowKeydown(event: KeyboardEvent): void {
  if (event.isComposing) return;
  if (isCommandShortcut(event)) {
    if (commandShortcutIgnored(event.target, topOverlay.value?.kind ?? null)) return;
    event.preventDefault();
    openCommandMenu();
    return;
  }
  if (!open.value) return;
  if (event.key === "ArrowDown") {
    event.preventDefault();
    move(1);
  } else if (event.key === "ArrowUp") {
    event.preventDefault();
    move(-1);
  } else if (event.key === "Enter") {
    const item = items.value[active.value];
    if (!item) return;
    event.preventDefault();
    go(item);
  }
}

onMounted(() => window.addEventListener("keydown", onWindowKeydown, true));
onUnmounted(() => window.removeEventListener("keydown", onWindowKeydown, true));
</script>

<template>
  <Dialog :open="open" @update:open="onOpen">
    <DialogContent class="gap-0 overflow-hidden p-0 sm:max-w-lg" :show-close-button="false">
      <DialogHeader class="sr-only">
        <DialogTitle>搜索</DialogTitle>
        <DialogDescription>跳转到页面或工作流</DialogDescription>
      </DialogHeader>
      <input
        ref="inputEl"
        v-model="query"
        class="h-12 w-full border-b bg-transparent px-4 text-sm outline-none"
        placeholder="搜索页面或工作流"
        aria-label="搜索页面或工作流"
        role="combobox"
        aria-expanded="true"
        aria-controls="command-list"
        :aria-activedescendant="items[active] ? `command-item-${active}` : undefined"
      />
      <div id="command-list" role="listbox" class="max-h-80 overflow-y-auto p-2">
        <p v-if="items.length === 0" class="px-2 py-6 text-center text-sm text-muted-foreground">没有匹配项</p>
        <section v-for="section in groups" :key="section.group" class="mb-2 last:mb-0">
          <p class="px-2 py-1.5 text-xs font-medium text-muted-foreground">{{ section.group }}</p>
          <button
            v-for="item in section.items"
            :id="`command-item-${indexOf(item)}`"
            :key="item.id"
            type="button"
            role="option"
            class="flex w-full items-center rounded-md px-2 py-2 text-left text-sm"
            :class="indexOf(item) === active ? 'bg-accent text-accent-foreground' : ''"
            :aria-selected="indexOf(item) === active"
            @mouseenter="active = indexOf(item)"
            @click="go(item)"
          >
            {{ item.title }}
          </button>
        </section>
      </div>
    </DialogContent>
  </Dialog>
</template>
