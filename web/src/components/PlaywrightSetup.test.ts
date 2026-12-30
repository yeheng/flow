import { flushPromises, mount } from "@vue/test-utils";
import { beforeEach, expect, it, vi } from "vitest";
import { invoke } from "@tauri-apps/api/core";
import { grantCustomNode, listCustomNodes } from "../api/flow";
import { editor } from "../state/editor";
import PlaywrightSetup from "./PlaywrightSetup.vue";

vi.mock("@tauri-apps/api/core", () => ({
  isTauri: () => false,
  invoke: vi.fn(),
  Channel: class {},
}));
vi.mock("../api/flow", () => ({ grantCustomNode: vi.fn(), listCustomNodes: vi.fn() }));
vi.mock("../state/history", () => ({ commit: vi.fn() }));
vi.mock("../state/editor", async () => {
  const { reactive } = await import("vue");
  return { editor: reactive({ definitionOptions: {} }), validateNow: vi.fn() };
});

const executable = "/Applications/Flow.app/Contents/MacOS/flow-playwright-js";
const pkg = {
  id: "playwright",
  name: "Playwright",
  version: "1",
  source: "Flow",
  invoke: "playwright/invoke",
  protocol: 2,
  node_types: ["playwright"],
  origin: "bundled" as const,
  grant_state: "granted",
  content_hash: "reviewed",
  permissions: {
    capabilities: [
      {
        id: "pw-exec",
        action: "exec" as const,
        required: true,
        approval: "ask" as const,
        executable,
      },
    ],
  },
};

beforeEach(() => {
  vi.clearAllMocks();
  delete editor.definitionOptions.permissions;
});

it("requires separate clicks for package review, optional browser check and workflow permission", async () => {
  const pending = { ...pkg, grant_state: "pending" };
  vi.mocked(listCustomNodes)
    .mockResolvedValueOnce({ can_grant: true, plugins: [pending] })
    .mockResolvedValue({ can_grant: true, plugins: [pkg] });
  const panel = mount(PlaywrightSetup, { props: { browser: "firefox", empty: true } });
  await flushPromises();
  expect(grantCustomNode).not.toHaveBeenCalled();
  await panel.get("button").trigger("click");
  await flushPromises();
  expect(grantCustomNode).toHaveBeenCalledWith(pending, ["pw-exec"]);
  expect(invoke).not.toHaveBeenCalled();
  const [prepare, allow, example] = panel.findAll("button");
  expect(prepare!.text()).toContain("检查 firefox");
  expect(panel.text()).not.toContain("联网下载");
  await prepare!.trigger("click");
  await flushPromises();
  expect(invoke).toHaveBeenCalledWith("flow_prepare_playwright", {
    browser: "firefox",
    hash: "reviewed",
    progress: expect.anything(),
  });
  expect(panel.text()).toContain("firefox 离线页面自检通过");
  expect(editor.definitionOptions.permissions).toBeUndefined();
  await allow!.trigger("click");
  expect(editor.definitionOptions.permissions?.allow).toEqual([
    {
      id: "cap-exec-1",
      action: "exec",
      executable,
      argv_exact: ["runtime/wrapper.js"],
      approval: "auto",
    },
  ]);
  expect(panel.text()).not.toContain("允许此工作流自动");
  await example!.trigger("click");
  expect(panel.emitted("example")?.[0]?.[0]).toContain("Flow OK");
});

it("leaves a directory installation alone", async () => {
  vi.mocked(listCustomNodes).mockResolvedValueOnce({
    can_grant: true,
    plugins: [{ ...pkg, origin: "directory" }],
  });
  const panel = mount(PlaywrightSetup, { props: { browser: "chromium" } });
  await flushPromises();
  expect(panel.find("section").exists()).toBe(false);
  expect(invoke).not.toHaveBeenCalled();
});

it("生成读取步骤保留选择器引号，不能借此自动授权或执行", async () => {
  const panel = mount(PlaywrightSetup, { props: { pkg, browser: "chromium", empty: true } });
  const [url, selector] = panel.findAll("input");
  const insert = panel.findAll("button").find((b) => b.text() === "填入脚本")!;
  await url!.setValue("file:///example");
  await insert.trigger("click");
  expect(panel.emitted("example")).toBeUndefined();
  await url!.setValue("https://example.org/");
  await selector!.setValue('a[title="新闻"]');
  await insert.trigger("click");
  const script = panel.emitted("example")?.[0]?.[0];
  expect(script).toContain('page.goto("https://example.org/")');
  expect(script).toContain(JSON.stringify('a[title="新闻"]'));
  expect(editor.definitionOptions.permissions).toBeUndefined();
  expect(invoke).not.toHaveBeenCalled();
  expect(grantCustomNode).not.toHaveBeenCalled();
});
