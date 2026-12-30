import { invoke } from "@tauri-apps/api/core";
import { effectScope, nextTick, ref } from "vue";
import { expect, it, vi } from "vitest";
import { useUnsavedChanges } from "./unsaved";

vi.mock("../platform", () => ({ isDesktop: () => true }));
vi.mock("@tauri-apps/api/core", () => ({ invoke: vi.fn(async () => {}) }));

it("guards reload and native quit only while changes are pending", async () => {
  const draft = ref("");
  const scope = effectScope();
  scope.run(() => useUnsavedChanges(() => !!draft.value));
  const canReload = () => window.dispatchEvent(new Event("beforeunload", { cancelable: true }));
  await nextTick();
  expect(canReload()).toBe(true);
  draft.value = "a";
  await nextTick();
  expect(canReload()).toBe(false);
  draft.value = "ab";
  await nextTick();
  draft.value = "";
  await nextTick();
  expect(canReload()).toBe(true);
  draft.value = "c";
  await nextTick();
  scope.stop();
  expect(canReload()).toBe(true);
  expect(vi.mocked(invoke).mock.calls).toEqual(
    [true, false, true, false].map((unsaved) => ["flow_set_unsaved", { unsaved }]),
  );
});
