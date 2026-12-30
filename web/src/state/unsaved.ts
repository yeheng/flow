import { invoke } from "@tauri-apps/api/core";
import { watch } from "vue";
import { isDesktop } from "../platform";
import { toast } from "./toast";

export function useUnsavedChanges(pending: () => boolean) {
  function beforeUnload(event: BeforeUnloadEvent) {
    event.preventDefault();
    event.returnValue = "";
  }

  // Native quit can bypass beforeunload. Only send transitions, never the draft.
  function report(unsaved: boolean) {
    if (!isDesktop()) return;
    void invoke("flow_set_unsaved", { unsaved }).catch(() =>
      toast.error("无法更新退出提醒，请在退出前手动保存修改"),
    );
  }
  watch(
    pending,
    (unsaved, _, onCleanup) => {
      if (!unsaved) return;
      window.addEventListener("beforeunload", beforeUnload);
      report(true);
      onCleanup(() => {
        window.removeEventListener("beforeunload", beforeUnload);
        report(false);
      });
    },
    { immediate: true },
  );
}
