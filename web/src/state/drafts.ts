import { createGlobalState, useEventListener } from "@vueuse/core";
import { computed, ref, watch } from "vue";
import { client } from "../rpc/client";
import { selectedEnvironment } from "./environments";
import { canvasSource } from "./apply-definition";
import { clearCanvas, dirty, editor, save, watchDefinition } from "./editor";
import { leaveEditorDialog } from "./modal";
import { toast } from "./toast";
import { useUnsavedChanges } from "./unsaved";

interface Draft {
  id: string;
  scope: string;
  version: number;
  time: number;
  source: string;
}
function open(): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open("flow-editor", 1);
    req.onupgradeneeded = () =>
      req.result.createObjectStore("drafts", { keyPath: "id" }).createIndex("scope", "scope");
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

// Keep the same draft while navigating between the canvas and its permissions page.
export const useDrafts = createGlobalState(() => {
  const rawDraft = ref<string | null>(null);
  const pending = () => dirty.value || rawDraft.value !== null;
  useUnsavedChanges(pending);
  const recovery = ref<Draft[]>([]);
  const status = ref("");
  const scope = computed(() =>
    editor.workflowId
      ? JSON.stringify([client.url?.split(/[?#]/)[0], selectedEnvironment.value, editor.workflowId])
      : "",
  );
  let timer: ReturnType<typeof setTimeout> | undefined;
  let db: IDBDatabase | undefined;
  let opening = false;
  const newOwner = () => crypto.getRandomValues(new Uint32Array(4)).join("-");
  let owner = newOwner();
  function failed() {
    status.value = "本地草稿不可用";
    toast.error("无法访问本地草稿，请手动保存工作流");
  }
  async function write(draft?: Draft, remove?: Draft) {
    if (!db) return;
    const id = owner;
    try {
      const tx = db.transaction("drafts", "readwrite");
      const store = tx.objectStore("drafts");
      if (draft) store.put(draft);
      else if (!remove) store.delete(id);
      if (remove) {
        const req = store.get(remove.id);
        req.onsuccess = () => {
          if (req.result?.time === remove.time) store.delete(remove.id);
        };
      }
      await new Promise<void>((resolve, reject) => {
        tx.oncomplete = () => resolve();
        tx.onabort = () => reject(tx.error);
      });
      if (remove) recovery.value = recovery.value.filter((r) => r.id !== remove.id);
      if (owner === id && !remove) status.value = draft ? "本地已暂存" : "";
    } catch {
      failed();
    }
  }
  function snapshot(): Draft {
    return {
      id: owner,
      scope: scope.value,
      version: editor.version,
      time: Date.now(),
      source: rawDraft.value ?? canvasSource(),
    };
  }
  function discard() {
    clearTimeout(timer);
    if (db && status.value) void write();
  }
  async function leaveWorkflow(applyRaw?: () => Promise<boolean>): Promise<boolean> {
    if (pending()) {
      const choice = await leaveEditorDialog();
      if (choice === "cancel") return false;
      if (choice === "save") {
        if (rawDraft.value !== null && !(await applyRaw?.())) return false;
        if (!(await save()) || pending()) return false;
      }
    }
    discard();
    rawDraft.value = null;
    clearCanvas();
    return true;
  }
  function flush() {
    clearTimeout(timer);
    if (!db || !scope.value) return;
    void write(pending() ? snapshot() : undefined);
  }
  function schedule() {
    clearTimeout(timer);
    if (!db || !scope.value) return;
    if (!pending()) {
      discard();
      return;
    }
    status.value = "暂存中…";
    timer = setTimeout(flush, 450);
  }
  function read() {
    if (!db || !scope.value) return;
    const key = scope.value;
    const request = db.transaction("drafts").objectStore("drafts").index("scope").getAll(key);
    request.onsuccess = () => {
      if (key !== scope.value) return;
      recovery.value = (request.result as Draft[])
        .filter((d) => d.id !== owner)
        .sort((a, b) => b.time - a.time);
      if (pending()) schedule();
    };
    request.onerror = failed;
  }
  watch(
    scope,
    async (key) => {
      clearTimeout(timer);
      status.value = "";
      recovery.value = [];
      owner = newOwner();
      if (!key || opening) return;
      if (!db) {
        opening = true;
        try {
          db = await open();
        } catch {
          failed();
          return;
        } finally {
          opening = false;
        }
      }
      read();
    },
    { immediate: true },
  );
  watchDefinition(schedule);
  watch([dirty, () => editor.version, rawDraft], schedule);
  useEventListener(document, "visibilitychange", () => {
    if (document.hidden && pending()) flush();
  });
  return {
    rawDraft,
    status,
    recovery,
    leaveWorkflow,
    forget: (draft: Draft) => write(undefined, draft),
    take: (draft: Draft) => write(pending() ? snapshot() : undefined, draft),
  };
});
