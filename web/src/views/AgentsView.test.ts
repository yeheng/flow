import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import AgentsView from "./AgentsView.vue";
import { client } from "../rpc/client";

vi.mock("../rpc/client", () => ({
  client: { call: vi.fn(), subscribe: vi.fn(async () => async () => {}) },
  errText: (e: unknown) => (e instanceof Error ? e.message : String(e)),
}));
vi.mock("../state/modal", () => ({ confirmDialog: vi.fn(async () => true) }));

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
function input(w: ReturnType<typeof mount>, label: string) {
  const field = w.findAll("label").find((l) => l.text().includes(label));
  const el = field?.find("input");
  if (!el?.exists()) throw new Error(`找不到输入框：${label}`);
  return el;
}
function callsTo(method: string) {
  return vi.mocked(client.call).mock.calls.filter(([m]) => m === method);
}

beforeEach(() => {
  vi.mocked(client.call).mockReset();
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
    await button(w, "排空").trigger("click");
    await flushPromises();
    expect(client.call).toHaveBeenCalledWith("agents.drain", { agent_id: "build-a" });
    expect(callsTo("agents.list")).toHaveLength(1);
  });

  it("生成注册邀请走 agents.invite 并回显令牌", async () => {
    const w = create();
    await flushPromises();
    await input(w, "节点 ID").setValue("build-c");
    await input(w, "管理标签").setValue("pool:edge, gpu");
    await w.find("form.row").trigger("submit");
    await flushPromises();
    expect(client.call).toHaveBeenCalledWith("agents.invite", {
      agent_id: "build-c",
      labels: ["pool:edge", "gpu"],
      slot_limit: 4,
    });
    expect(w.find("output").text()).toBe("enroll-token");
    expect(w.text()).toContain("build-c 的注册邀请");
  });

  it("RPC 失败时在页面里报错而不是抛出", async () => {
    vi.mocked(client.call).mockImplementation(async (method) => {
      if (method === "agents.list") throw new Error("method not found");
      return { operations } as never;
    });
    const w = create();
    await flushPromises();
    expect(w.find('[role="alert"]').text()).toBe("method not found");
  });
});
