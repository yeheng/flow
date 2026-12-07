import { afterEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import { editor } from "../../state/editor";
import { closeAllOverlays } from "../../state/overlays";
import CommandMenu from "./CommandMenu.vue";
import { commandItems, commandShortcutIgnored, isCommandShortcut, openCommandMenu } from "./command-menu";

vi.mock("vue-router", () => ({ useRouter: () => ({ push: vi.fn() }) }));

afterEach(() => {
  closeAllOverlays();
  editor.workflows.splice(0);
});

describe("command menu", () => {
  it("空查询给出六个页面，并带上已加载工作流", () => {
    const items = commandItems([{ workflow_id: "wf_1", name: "订单流程" }], "");
    expect(items.map((item) => item.title)).toEqual([
      "仪表盘",
      "工作流",
      "Agent 节点",
      "运行记录",
      "事件审计",
      "设置",
      "订单流程",
    ]);
    expect(items[items.length - 1]?.to).toBe("/workflows/wf_1");
  });

  it("查询同时匹配页面名和工作流名或 id", () => {
    const items = commandItems([{ workflow_id: "wf_orders", name: "订单流程" }], "订单");
    expect(items.map((item) => item.title)).toEqual(["订单流程"]);
    expect(commandItems([{ workflow_id: "wf_orders", name: "订单流程" }], "wf_orders").map((item) => item.to)).toEqual([
      "/workflows/wf_orders",
    ]);
  });

  it("只认 ⌘K / Ctrl+K，不抢走保存和侧栏快捷键", () => {
    expect(isCommandShortcut(new KeyboardEvent("keydown", { key: "k", metaKey: true }))).toBe(true);
    expect(isCommandShortcut(new KeyboardEvent("keydown", { key: "k", ctrlKey: true }))).toBe(true);
    expect(isCommandShortcut(new KeyboardEvent("keydown", { key: "k", metaKey: true, shiftKey: true }))).toBe(false);
    expect(isCommandShortcut(new KeyboardEvent("keydown", { key: "s", metaKey: true }))).toBe(false);
    expect(isCommandShortcut(new KeyboardEvent("keydown", { key: "b", metaKey: true }))).toBe(false);
    expect(isCommandShortcut(new KeyboardEvent("keydown", { key: "]", metaKey: true }))).toBe(false);
  });

  it("输入框、Monaco 和其他弹层里忽略 ⌘K，面板自己开着时不忽略", () => {
    const input = document.createElement("input");
    const monaco = document.createElement("div");
    monaco.className = "monaco-editor";
    const line = document.createElement("textarea");
    monaco.append(line);
    expect(commandShortcutIgnored(input, null)).toBe(true);
    expect(commandShortcutIgnored(line, null)).toBe(true);
    expect(commandShortcutIgnored(document.body, "modal")).toBe(true);
    expect(commandShortcutIgnored(input, "command")).toBe(false);
    expect(commandShortcutIgnored(document.body, null)).toBe(false);
  });

  it("打开后面板列出六个页面和已加载工作流", async () => {
    editor.workflows.push({
      workflow_id: "wf_1",
      name: "订单流程",
      latest_version: 1,
      published_version: 1,
      created_at: "2026-10-18T00:00:00Z",
    });
    const wrapper = mount(CommandMenu, { attachTo: document.body });
    try {
      openCommandMenu();
      await flushPromises();
      const text = document.body.textContent ?? "";
      for (const title of ["仪表盘", "工作流", "Agent 节点", "运行记录", "事件审计", "设置", "订单流程"]) {
        expect(text).toContain(title);
      }
    } finally {
      wrapper.unmount();
    }
  });
});
