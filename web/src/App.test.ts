import { describe, expect, it, vi } from "vitest";
import { mount, RouterLinkStub } from "@vue/test-utils";
import { editor } from "./state/editor";

const state = vi.hoisted(() => ({ path: "/" }));
vi.mock("vue-router", () => ({
  useRoute: () => ({ path: state.path }),
  useRouter: () => ({ push: vi.fn() }),
}));

import App from "./App.vue";

function mountApp() {
  return mount(App, {
    global: {
      components: {
        RouterLink: RouterLinkStub,
        RouterView: { template: "<div />" },
      },
      stubs: { AppToasts: true, AppModal: true },
    },
  });
}

/** 高亮的导航项文案：active 由 useRoute 路径前缀判定（nav-active class） */
function activeLabels(path: string): string[] {
  state.path = path;
  const w = mountApp();
  const labels = w
    .findAll("nav.nav a")
    .filter((a) => a.classes("nav-active"))
    .map((a) => a.text().trim());
  w.unmount();
  return labels;
}

describe("App 导航：active 按路径前缀判定", () => {
  it("/ 精确命中，只高亮「仪表盘」", () => {
    expect(activeLabels("/")).toEqual(["仪表盘"]);
  });

  it("/workflows/:id 高亮「工作流」", () => {
    expect(activeLabels("/workflows")).toEqual(["工作流"]);
    expect(activeLabels("/workflows/wf_1")).toEqual(["工作流"]);
  });

  it("/runs/:id 高亮「运行记录」", () => {
    expect(activeLabels("/runs")).toEqual(["运行记录"]);
    expect(activeLabels("/runs/run_1")).toEqual(["运行记录"]);
  });

  it("其余子页按前缀高亮，不误伤相邻路径", () => {
    expect(activeLabels("/journal")).toEqual(["事件审计"]);
    expect(activeLabels("/agents")).toEqual(["Agent 节点"]);
    expect(activeLabels("/cluster")).toEqual([]);
    expect(activeLabels("/settings")).toEqual(["设置"]);
    expect(activeLabels("/settings/foo")).toEqual(["设置"]);
    expect(activeLabels("/workflowsx")).toEqual([]);
  });
});

describe("App 顶栏文案与连接状态", () => {
  it("导航保留工作流与事件审计入口；连接状态只留圆点+文案，RPC 地址进 title", () => {
    state.path = "/";
    const w = mountApp();
    expect(w.findAll("nav.nav a").map((a) => a.text().trim())).toEqual([
      "仪表盘",
      "工作流",
      "Agent 节点",
      "运行记录",
      "事件审计",
      "设置",
    ]);

    const conn = w.find(".conn");
    expect(conn.text()).toMatch(/已连接|未连接/);
    expect(conn.find(".conn-dot").exists()).toBe(true);
    expect(conn.attributes("title")).toBeTruthy();
    expect(conn.text()).not.toContain("://"); // 地址不再常显在正文
    w.unmount();
  });

  it("侧栏边缘不再有调整侧栏的 rail 和原生提示", () => {
    state.path = "/";
    const w = mountApp();
    expect(w.find("[data-slot='sidebar-rail']").exists()).toBe(false);
    expect(w.find("[data-sidebar='rail']").exists()).toBe(false);
    expect(w.findAll("[title]").filter((el) => el.attributes("title") === "调整侧栏")).toHaveLength(0);
    w.unmount();
  });

  it("页头折叠按钮真的把侧栏收成图标", async () => {
    state.path = "/";
    const w = mountApp();
    const sidebar = () => w.find("[data-slot='sidebar']");
    expect(sidebar().attributes("data-state")).toBe("expanded");
    await w.get("[data-slot='sidebar-trigger']").trigger("click");
    expect(sidebar().attributes("data-state")).toBe("collapsed");
    expect(sidebar().attributes("data-collapsible")).toBe("icon");
    w.unmount();
  });

  it("顶栏面包屑标出当前位置，画布页不套这层顶栏", () => {
    state.path = "/";
    let w = mountApp();
    expect(w.get('[aria-label="面包屑"]').text()).toBe("仪表盘");
    w.get('button[aria-label="打开搜索"]');
    w.unmount();

    state.path = "/workflows";
    w = mountApp();
    expect(w.get('[aria-label="面包屑"]').text()).toBe("工作流");
    w.unmount();

    editor.workflows.push({
      workflow_id: "wf_1",
      name: "订单流程",
      latest_version: 1,
      published_version: 1,
      created_at: "2026-10-18T00:00:00Z",
    });
    try {
      state.path = "/workflows/wf_1/versions";
      w = mountApp();
      expect(w.get('[aria-label="面包屑"]').text().replace(/\s+/g, "")).toBe("工作流/订单流程/版本");
      w.unmount();

      state.path = "/workflows/wf_1";
      w = mountApp();
      expect(w.find('[aria-label="面包屑"]').exists()).toBe(false);
      w.unmount();
    } finally {
      editor.workflows.splice(0);
    }
  });

  it("主题只有一个入口：合并后的主题按钮打开右侧抽屉", () => {
    state.path = "/";
    const w = mountApp();
    // 旧的独立下拉主题切换按钮已删除，只保留打开抽屉的合并按钮。
    expect(w.findAll("button[aria-label='切换主题']")).toHaveLength(0);
    const trigger = w.find("button[aria-label='打开主题设置']");
    expect(trigger.exists()).toBe(true);
    expect(trigger.find("svg").exists()).toBe(true);
    w.unmount();
  });
});
