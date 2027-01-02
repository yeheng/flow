import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { mount, flushPromises } from "@vue/test-utils";
import * as api from "../api/flow";
import { RpcError } from "../rpc/errors";
import { editor } from "../state/editor";
import RunListView from "./RunListView.vue";
import type { RunRecord, WorkflowSummary } from "../types";

vi.mock("../api/flow", async (original) => ({
  ...(await original<typeof import("../api/flow")>()),
  listRuns: vi.fn(),
  listRunsLite: vi.fn(),
  runCancel: vi.fn(),
}));
const routeState = vi.hoisted(() => ({ path: "", query: {} as Record<string, string> }));
vi.mock("vue-router", () => ({
  useRoute: () => routeState,
  useRouter: () => ({ replace: vi.fn() }),
}));
vi.mock("../state/editor", () => ({
  editor: { workflows: [] },
  refreshWorkflows: vi.fn(async () => {}),
}));
vi.mock("../state/modal", () => ({ confirmDialog: vi.fn(async () => true) }));
vi.mock("../state/toast", () => ({ toast: { success: vi.fn(), error: vi.fn() } }));

/** RouterLink 桩渲染 href，互跳路由可断言 */
const RouterLinkStub = { props: ["to"], template: '<a :href="to"><slot /></a>' };

function workflow(workflowId: string, name: string): WorkflowSummary {
  return {
    workflow_id: workflowId,
    name,
    latest_version: 1,
    published_version: 1,
    created_at: "2026-10-18T00:00:00Z",
  };
}

function run(id: string, workflowId: string): RunRecord {
  return {
    id,
    workflow_id: workflowId,
    workflow_version: 1,
    status: "succeeded",
    input: null,
    output: null,
    error: null,
    source: "manual",
    source_detail: null,
    started_at: "2026-10-18T00:00:00Z",
    ended_at: null,
  };
}

function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void } {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => (resolve = r));
  return { promise, resolve };
}

const wrappers: ReturnType<typeof mount>[] = [];
function create(props: { workflowId?: string } = {}) {
  const wrapper = mount(RunListView, {
    props,
    global: {
      stubs: {
        RouterLink: RouterLinkStub,
      },
    },
  });
  wrappers.push(wrapper);
  return wrapper;
}

beforeEach(() => {
  vi.resetAllMocks();
  editor.workflows.splice(0);
  routeState.path = "";
  routeState.query = {};
});

afterEach(() => {
  wrappers.splice(0).forEach((w) => w.unmount());
});

describe("run list refresh", () => {
  it("运行结束后从运行中筛选移除，空结果不再显示旧的取消按钮", async () => {
    routeState.query = { status: "running" };
    vi.mocked(api.listRuns)
      .mockResolvedValueOnce([{ ...run("live", "wf"), status: "running" }])
      .mockResolvedValueOnce([]);
    const w = create();
    await flushPromises();
    expect(w.get("tbody").text()).toContain("取消");
    document.dispatchEvent(new Event("visibilitychange"));
    await flushPromises();
    expect(w.get("tbody").text()).toContain("暂无运行记录");
    expect(w.get("tbody").text()).not.toContain("取消");
  });

  it("翻页慢于轮询时仍能翻到底，下一次刷新不会重新显示加载更多", async () => {
    const page = Array.from({ length: 51 }, (_, i) => run("run-" + i, "wf"));
    const pending = deferred<RunRecord[]>();
    vi.mocked(api.listRuns)
      .mockResolvedValueOnce(page)
      .mockReturnValueOnce(pending.promise)
      .mockResolvedValue(page);
    const w = create({ workflowId: "wf" });
    await flushPromises();
    await w.get(".load-more button").trigger("click");
    expect(api.listRuns).toHaveBeenLastCalledWith(expect.objectContaining({ beforeRunId: "run-49" }));
    document.dispatchEvent(new Event("visibilitychange"));
    await flushPromises();
    expect(api.listRuns).toHaveBeenCalledTimes(2);
    pending.resolve(page.slice(50));
    await flushPromises();
    expect(w.findAll("tbody tr")).toHaveLength(51);
    document.dispatchEvent(new Event("visibilitychange"));
    await flushPromises();
    expect(w.findAll("tbody tr")).toHaveLength(51);
    expect(w.find(".load-more").exists()).toBe(false);
  });

  it("连续刷新只替换用户已请求的范围，新运行不会让首页一直增长", async () => {
    const page = Array.from({ length: 51 }, (_, i) => run("run-" + i, "wf"));
    vi.mocked(api.listRuns).mockResolvedValueOnce(page)
      .mockResolvedValueOnce([run("new", "wf"), ...page.slice(0, 50)]);
    const w = create({ workflowId: "wf" });
    await flushPromises();
    document.dispatchEvent(new Event("visibilitychange"));
    await flushPromises();
    expect(w.findAll("tbody tr")).toHaveLength(50);
    expect(w.get("tbody tr .copy-id").attributes("title")).toBe("new");
    expect(w.find(".load-more").exists()).toBe(true);
  });

  it("轮询期间点击加载更多使用刷新后的游标", async () => {
    const page = Array.from({ length: 51 }, (_, i) => run("run-" + i, "wf"));
    const poll = deferred<RunRecord[]>();
    vi.mocked(api.listRuns).mockResolvedValueOnce(page)
      .mockReturnValueOnce(poll.promise).mockResolvedValueOnce(page.slice(49));
    const w = create({ workflowId: "wf" });
    await flushPromises();
    document.dispatchEvent(new Event("visibilitychange"));
    await w.get(".load-more button").trigger("click");
    poll.resolve([run("new", "wf"), ...page.slice(0, 50)]);
    await flushPromises();
    expect(api.listRuns).toHaveBeenLastCalledWith(expect.objectContaining({ beforeRunId: "run-48" }));
    expect(w.findAll("tbody tr")).toHaveLength(52);
    expect(w.find(".load-more").exists()).toBe(false);
  });

  it("超过服务端单页上限后，刷新跨页衔接并更新末尾的运行", async () => {
    routeState.query = { q: "last-run" };
    const rows = Array.from({ length: 500 }, (_, i) => run("run-" + i, "wf"));
    rows.push({ ...run("last-run", "wf"), status: "running" });
    vi.mocked(api.listRuns).mockImplementation(async ({ beforeRunId, limit } = {}) => {
      const start = beforeRunId ? rows.findIndex((r) => r.id === beforeRunId) + 1 : 0;
      return rows.slice(start, start + Math.min(limit ?? 50, 500));
    });
    const w = create({ workflowId: "wf" });
    await flushPromises();
    for (let i = 0; i < 10; i++) {
      await w.get(".load-more button").trigger("click");
      await flushPromises();
    }
    expect(w.get("tbody").text()).toContain("运行中");
    rows[500] = run("last-run", "wf");
    document.dispatchEvent(new Event("visibilitychange"));
    await flushPromises();
    expect(api.listRuns).toHaveBeenLastCalledWith(expect.objectContaining({ beforeRunId: "run-498", limit: 3 }));
    expect(w.get("tbody").text()).toContain("成功");
    expect(w.find(".load-more").exists()).toBe(false);
  });

  it("筛选切换丢弃在途旧响应，旧筛选数据不残留", async () => {
    const first = deferred<RunRecord[]>();
    const second = deferred<RunRecord[]>();
    vi.mocked(api.listRuns)
      .mockImplementationOnce(() => first.promise)
      .mockImplementationOnce(() => second.promise);

    const w = create();
    await flushPromises();
    expect(api.listRuns).toHaveBeenCalledTimes(1);

    // 首拉在途时切换筛选：新请求被挂起，等旧请求收尾后用新条件补拉
    await w.find('select[aria-label="状态筛选"]').setValue("failed");
    first.resolve([run("old-run-1", "old-workflow")]);
    await flushPromises();

    expect(w.text()).not.toContain("old-workflow");
    expect(api.listRuns).toHaveBeenCalledTimes(2);
    expect(vi.mocked(api.listRuns).mock.calls[1][0]).toMatchObject({ status: "failed" });

    second.resolve([run("new-run-1", "new-workflow")]);
    await flushPromises();
    expect(w.text()).toContain("new-workflow");
    expect(w.text()).not.toContain("old-workflow");
  });

  it("工作流切换同样重置列表并丢弃旧响应", async () => {
    const first = deferred<RunRecord[]>();
    const second = deferred<RunRecord[]>();
    vi.mocked(api.listRuns)
      .mockImplementationOnce(() => first.promise)
      .mockImplementationOnce(() => second.promise);

    const w = create({ workflowId: "wf-a" });
    await flushPromises();
    expect(api.listRuns).toHaveBeenCalledTimes(1);

    await w.setProps({ workflowId: "wf-b" });
    first.resolve([run("old-run-1", "wf-a")]);
    await flushPromises();
    expect(api.listRuns).toHaveBeenCalledTimes(2);
    expect(vi.mocked(api.listRuns).mock.calls[1][0]).toMatchObject({ workflowId: "wf-b" });
    expect(w.text()).not.toContain("old-run-1".slice(0, 8));

    second.resolve([run("new-run-2", "wf-b")]);
    await flushPromises();
    expect(w.text()).toContain("new-run".slice(0, 8));
  });
});

describe("run list 大值降级", () => {
  it("翻页超限时一次加载完整可见范围，不混用两种排序的游标", async () => {
    const page = Array.from({ length: 51 }, (_, i) => run("run-" + i, "wf"));
    vi.mocked(api.listRuns).mockResolvedValueOnce(page)
      .mockRejectedValueOnce(new RpcError(-32021, "RESPONSE_TOO_LARGE"));
    vi.mocked(api.listRunsLite).mockResolvedValueOnce({ runs: page, hasMore: false, scanned: true });
    const w = create({ workflowId: "wf" });
    await flushPromises();
    await w.get(".load-more button").trigger("click");
    await flushPromises();
    expect(api.listRunsLite).toHaveBeenCalledWith(expect.objectContaining({ limit: 100 }));
    expect(vi.mocked(api.listRunsLite).mock.calls[0][0]?.beforeRunId).toBeUndefined();
    expect(w.findAll("tbody tr")).toHaveLength(51);
    expect(w.find(".load-more").exists()).toBe(false);
  });

  it("快照扫描本身超限时停止重试，切换工作流恢复正常查询", async () => {
    const large = new RpcError(-32021, "RESPONSE_TOO_LARGE");
    vi.mocked(api.listRuns).mockRejectedValueOnce(large).mockResolvedValueOnce([run("ok", "wf-b")]);
    vi.mocked(api.listRunsLite).mockRejectedValueOnce(large).mockResolvedValueOnce({
      runs: [], hasMore: false, scanned: true,
    });
    const w = create({ workflowId: "wf-a" });
    await flushPromises();
    expect(api.listRunsLite).toHaveBeenCalledTimes(1);
    expect(w.get('[role="alert"]').text()).toContain("重试");
    await w.setProps({ workflowId: "wf-b" });
    await flushPromises();
    expect(api.listRuns).toHaveBeenCalledTimes(2);
    expect(w.find(".degraded-hint").exists()).toBe(false);
    expect(w.find('[role="alert"]').exists()).toBe(false);
  });

  it("物化列表超预算 → 切原始快照扫描，展示降级提示", async () => {
    vi.mocked(api.listRuns).mockRejectedValueOnce(new RpcError(-32021, "RESPONSE_TOO_LARGE"));
    vi.mocked(api.listRunsLite).mockResolvedValueOnce({
      runs: [run("lite-run-1", "lite-workflow")],
      hasMore: false,
      scanned: true,
    });
    const w = create();
    await flushPromises();
    expect(api.listRunsLite).toHaveBeenCalledTimes(1);
    expect(w.text()).toContain("lite-workflow");
    expect(w.text()).toContain("已降级为原始快照扫描");
  });
});

describe("run list workflow 模式页头与互跳", () => {
  it("单个工作流也能查看和搜索已加载的运行版本", async () => {
    vi.mocked(api.listRuns).mockResolvedValue([
      run("one", "wf-a"), { ...run("ten", "wf-a"), workflow_version: 10 },
    ]);
    const w = create({ workflowId: "wf-a" });
    await flushPromises();
    expect(w.get("thead").text()).toContain("版本");
    expect(w.get("tbody").text()).toContain("v10");
    await w.get('input[type="search"]').setValue("v1");
    expect(w.findAll("tbody tr")).toHaveLength(1);
    expect(w.get("tbody td").text()).toBe("v1");
  });

  it("页头显示工作流名（缺失回退 id），五个子页出口一致且当前是运行", async () => {
    editor.workflows.push(workflow("wf-a", "订单流程"));
    routeState.path = "/workflows/wf-a/runs";
    vi.mocked(api.listRuns).mockResolvedValue([]);
    const w = create({ workflowId: "wf-a" });
    await flushPromises();

    expect(w.find(".page-header h2").text()).toContain("订单流程");
    const links = w.findAll(".workflow-subnav a");
    expect(links.map((a) => a.attributes("href"))).toEqual([
      "/workflows/wf-a",
      "/workflows/wf-a/versions",
      "/workflows/wf-a/triggers",
      "/workflows/wf-a/permissions",
      "/workflows/wf-a/runs",
    ]);
    expect(links.map((a) => a.text())).toEqual(["画布", "版本", "触发器", "权限", "运行"]);
    expect(w.find('.workflow-subnav a[aria-current="page"]').text()).toBe("运行");
  });

  it("工作流不在清单里时回退显示 id", async () => {
    vi.mocked(api.listRuns).mockResolvedValue([]);
    const w = create({ workflowId: "wf-unknown" });
    await flushPromises();

    expect(w.find(".page-header h2").text()).toContain("wf-unknown");
    expect(w.find(".workflow-subnav").exists()).toBe(true);
  });

  it("run id 复制单元格是 button.copy-id，点击复制并保留 title", async () => {
    const writeText = vi.fn(async () => {});
    Object.defineProperty(navigator, "clipboard", {
      value: { writeText },
      configurable: true,
    });
    vi.mocked(api.listRuns).mockResolvedValue([run("run-00000001", "wf-1")]);
    const w = create();
    await flushPromises();

    const cell = w.find("button.copy-id");
    expect(cell.exists()).toBe(true);
    expect(cell.attributes("title")).toBe("run-00000001");
    await cell.trigger("click");
    expect(writeText).toHaveBeenCalledWith("run-00000001");
    // 全局模式没有工作流互跳区
    expect(w.find(".workflow-subnav").exists()).toBe(false);
  });
});
