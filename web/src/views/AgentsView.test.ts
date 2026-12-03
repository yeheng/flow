import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import AgentsView from "./AgentsView.vue";
import { client } from "../rpc/client";
import { formDialog } from "../state/modal";

vi.mock("../rpc/client", () => ({
  client: { call: vi.fn(), subscribe: vi.fn(async () => async () => {}) },
  errText: (e: unknown) => (e instanceof Error ? e.message : String(e)),
}));
vi.mock("../state/modal", () => ({
  confirmDialog: vi.fn(async () => true),
  formDialog: vi.fn(),
}));
vi.mock("../state/toast", () => ({ toast: { success: vi.fn(), error: vi.fn() } }));

const agents = [
  {
    agent_id: "build-a",
    state: "active",
    online: true,
    last_seen_ms: 1_700_000_000_000,
    labels: ["pool:trusted"],
    slot_limit: 4,
    // 上报 6 个槽位，但受槽位上限 4 约束 → 有效 4
    report: { runtime: "0.1.0", slots: 6, tags: ["linux"], custom_nodes: [] },
    execution_policies: [{ workflow_id: "wf_1", allowed: true }],
    offline_policies: [{ workflow_id: "wf_1", seconds: 120 }],
  },
  {
    agent_id: "build-b",
    state: "draining",
    online: false,
    last_seen_ms: null,
    labels: [],
    slot_limit: 2,
    report: null,
  },
  {
    // 已移除的节点仍留在注册表里，但不计入概览
    agent_id: "gone",
    state: "removed",
    online: false,
    last_seen_ms: null,
    labels: [],
    slot_limit: 8,
    report: { runtime: "0.1.0", slots: 8, tags: [], custom_nodes: [] },
  },
];
const operations = [
  {
    assignment_id: "asg_1",
    operation_id: "op_1",
    run_id: "run_1",
    node_id: "n1",
    fingerprint: "fp",
    agent_id: "build-a",
  },
];

const wrappers: ReturnType<typeof mount>[] = [];
function create() {
  const w = mount(AgentsView, { attachTo: document.body });
  wrappers.push(w);
  return w;
}
function button(w: ReturnType<typeof mount>, text: string) {
  const btn = w.findAll("button").find((b) => b.text().trim() === text);
  if (!btn) throw new Error(`找不到按钮：${text}`);
  return btn;
}
function callsTo(method: string) {
  return vi.mocked(client.call).mock.calls.filter(([m]) => m === method);
}

/** 行操作菜单：点开某行的「⋯」后从 portal 里取菜单项 */
async function openRowMenu(w: ReturnType<typeof mount>, agentId: string) {
  const trigger = w.findAll("button").find((b) => b.attributes("aria-label") === `${agentId} 的操作`);
  if (!trigger) throw new Error(`找不到行操作按钮：${agentId}`);
  await trigger.trigger("click");
  await flushPromises();
  const items = [...document.body.querySelectorAll<HTMLElement>("[data-slot='dropdown-menu-item']")];
  return items;
}

beforeEach(() => {
  vi.mocked(client.call).mockReset();
  vi.mocked(formDialog).mockReset();
  vi.mocked(client.call).mockImplementation(async (method) => {
    if (method === "agents.list") return { agents } as never;
    if (method === "agents.operations") return { operations } as never;
    if (method === "agents.invite")
      return {
        agent_id: "build-c",
        enrollment_token: "enroll-token",
        expires_at_ms: 1_700_000_000_000,
      } as never;
    return null as never;
  });
});
afterEach(() => {
  wrappers.splice(0).forEach((w) => w.unmount());
  document.body.innerHTML = "";
});

describe("Agent 节点管理页", () => {
  it("概览条：在线/有效槽位/待审批，已移除节点不计入", async () => {
    const w = create();
    await flushPromises();
    expect(callsTo("agents.list")).toHaveLength(1);
    expect(callsTo("agents.operations")).toHaveLength(1);
    expect(w.find(".overview").text().replace(/\s+/g, " ")).toBe(
      "在线 1/2 · 有效槽位 4 · 待审批 1",
    );
    const rows = w.get('table[aria-label="Agent 节点列表"]').findAll("tbody tr");
    expect(rows.map((row) => row.get("th").text())).toEqual(["build-a", "build-b", "gone"]);
    expect(rows[0].text()).toContain("在线");
    expect(rows[0].text()).toContain("4 / 4");
    expect(rows[1].text()).toContain("离线");
    expect(rows[2].findAll("button")).toHaveLength(0);
    expect(w.find("h2").text()).toContain("Agent 节点");
  });

  it("列表带搜索框与分页，搜索按节点 ID / 标签过滤", async () => {
    const w = create();
    await flushPromises();
    const search = w.get("input[type='search']");
    expect(search.attributes("aria-label")).toBe("搜索 Agent 节点");
    await search.setValue("pool:trusted");
    await flushPromises();
    const rows = w.get('table[aria-label="Agent 节点列表"]').findAll("tbody tr");
    expect(rows.map((row) => row.get("th").text())).toEqual(["build-a"]);
    await search.setValue("nothing-here");
    await flushPromises();
    expect(w.text()).toContain("没有匹配的 Agent 节点");
  });

  it("页头刷新重新拉取注册表与待审批", async () => {
    const w = create();
    await flushPromises();
    vi.mocked(client.call).mockClear();
    await button(w, "刷新").trigger("click");
    await flushPromises();
    expect(callsTo("agents.list")).toHaveLength(1);
    expect(callsTo("agents.operations")).toHaveLength(1);
  });

  it("排空走 agents.drain，随后重新加载", async () => {
    const w = create();
    await flushPromises();
    vi.mocked(client.call).mockClear();
    const items = await openRowMenu(w, "build-a");
    const drain = items.find((i) => i.textContent?.trim() === "排空");
    expect(drain).toBeTruthy();
    drain!.click();
    await flushPromises();
    expect(client.call).toHaveBeenCalledWith("agents.drain", { agent_id: "build-a" });
    expect(callsTo("agents.list")).toHaveLength(1);
  });

  it("邀请节点走弹窗表单并回显注册令牌", async () => {
    vi.mocked(formDialog).mockResolvedValue({
      agent_id: "build-c",
      labels: "pool:edge, gpu",
      slot_limit: 4,
    } as never);
    const w = create();
    await flushPromises();
    await button(w, "邀请节点").trigger("click");
    await flushPromises();
    expect(vi.mocked(formDialog).mock.calls[0][0]).toBe("邀请 Agent 节点");
    expect(client.call).toHaveBeenCalledWith("agents.invite", {
      agent_id: "build-c",
      labels: ["pool:edge", "gpu"],
      slot_limit: 4,
    });
    expect(w.find("output").text()).toBe("enroll-token");
    expect(w.text()).toContain("build-c 的注册邀请");
  });

  it("页头只有刷新与邀请，权限与离线许可不再常驻页面", async () => {
    const w = create();
    await flushPromises();
    expect(w.get(".page-header").text().replace(/\s+/g, " ")).toContain("刷新");
    expect(w.get(".page-header").text().replace(/\s+/g, " ")).toContain("邀请节点");
    // 旧的常驻表单与「保存执行权限」「保存离线许可」按钮已收进行菜单
    expect(w.text()).not.toContain("Workflow 执行权限");
    expect(w.text()).not.toContain("保存离线许可");
    expect(w.findAll("select")).toHaveLength(0);
  });

  it("行菜单里的执行权限 / 离线许可按该节点发 RPC，并在表单帮助里回显已配置策略", async () => {
    const w = create();
    await flushPromises();
    vi.mocked(client.call).mockClear();

    let items = await openRowMenu(w, "build-a");
    (items.find((i) => i.textContent?.trim() === "执行权限"))!.click();
    await flushPromises();
    const permissionDialog = vi.mocked(formDialog).mock.calls[0];
    expect(permissionDialog[0]).toBe("build-a 的执行权限");
    expect(permissionDialog[1][0].help).toContain("wf_1（允许）");
    vi.mocked(formDialog).mockResolvedValue({ workflow_id: "wf_2", allow: true } as never);
    // 真正提交：上一次点击拿到的 values 是 undefined（mock 默认），这里直接重走一遍
    items = await openRowMenu(w, "build-a");
    (items.find((i) => i.textContent?.trim() === "执行权限"))!.click();
    await flushPromises();
    expect(client.call).toHaveBeenCalledWith("agents.permission", {
      agent_id: "build-a",
      workflow_id: "wf_2",
      allow: true,
    });

    items = await openRowMenu(w, "build-a");
    (items.find((i) => i.textContent?.trim() === "离线许可"))!.click();
    await flushPromises();
    const calls = vi.mocked(formDialog).mock.calls;
    const offlineDialog = calls[calls.length - 1];
    expect(offlineDialog[0]).toBe("build-a 的离线许可");
    expect(offlineDialog[1][0].help).toContain("wf_1（120s）");
    vi.mocked(formDialog).mockResolvedValue({ workflow_id: "wf_3", seconds: "600" } as never);
    items = await openRowMenu(w, "build-a");
    (items.find((i) => i.textContent?.trim() === "离线许可"))!.click();
    await flushPromises();
    expect(client.call).toHaveBeenCalledWith("agents.offline", {
      agent_id: "build-a",
      workflow_id: "wf_3",
      seconds: 600,
    });
  });

  it("RPC 失败时在页面里报错而不是抛出", async () => {
    vi.mocked(client.call).mockImplementation(async (method) => {
      if (method === "agents.list") throw new Error("method not found");
      return { operations } as never;
    });
    const w = create();
    await flushPromises();
    expect(w.find('[role="alert"]').text()).toContain("method not found");
  });
});
