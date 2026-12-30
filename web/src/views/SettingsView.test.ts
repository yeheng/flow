import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import { invoke } from "@tauri-apps/api/core";
import { isDesktop } from "../platform";
import * as api from "../api/flow";
import type { ConfigView, FlowConfig } from "../types";
import SettingsView from "./SettingsView.vue";

vi.mock("../api/flow", () => ({
  getConfig: vi.fn(),
  updateConfig: vi.fn(),
  listSecrets: vi.fn(async () => []),
  setSecret: vi.fn(),
  deleteSecret: vi.fn(),
}));
vi.mock("../rpc/client", () => ({
  errText: (e: unknown) => (e instanceof Error ? e.message : String(e)),
}));
vi.mock("../platform", () => ({ isDesktop: vi.fn(() => false) }));
vi.mock("@tauri-apps/api/core", () => ({ invoke: vi.fn() }));
vi.mock("../config", () => ({
  apiToken: () => "",
  setApiToken: vi.fn(),
  httpUrl: () => "http://127.0.0.1:9803",
  setServerUrls: vi.fn(),
  rpcUrl: () => "http://127.0.0.1:9802",
}));
vi.mock("../state/editor", () => ({ refreshSecrets: vi.fn(async () => {}) }));
vi.mock("../state/modal", () => ({ confirmDialog: vi.fn(async () => true) }));
vi.mock("../state/toast", () => ({
  toast: { success: vi.fn(), error: vi.fn(), info: vi.fn() },
}));

function config(): FlowConfig {
  return {
    server: { scheduler_enabled: true, journal_trigger_tick_secs: 30 },
    storage: { backend: "journal", data_dir: "/data" },
    execution: {
      mode: "ipc",
      executor_bin: null,
      x_max: 4,
      prewarm: false,
      remote: {
        control_addr: "127.0.0.1:9811",
        ca_cert: "/ca.pem",
        cert: "/cert.pem",
        key: "/key.pem",
        attach_timeout_ms: 5000,
        data_addr: "legacy-addr",
        wss_addr: null,
        agents: [{ id: "a1", token: "t1" }],
      },
    },
    journal: {
      addr: "127.0.0.1:9802",
      http_addr: "127.0.0.1:9803",
      data_dir: null,
      cluster: null,
    },
    harness: {
      agent: {
        base_url: null,
        model: null,
        api: null,
        proxy: null,
        max_turns: null,
        max_tool_calls_per_turn: null,
        max_tokens: null,
        tool_timeout_secs: null,
      },
    },
  };
}

const wrappers: ReturnType<typeof mount>[] = [];
function create() {
  const wrapper = mount(SettingsView);
  wrappers.push(wrapper);
  return wrapper;
}

function field(w: ReturnType<typeof mount>, label: string) {
  const f = w
    .findAll(".field")
    .find((el) => el.find("label").exists() && el.text().includes(label));
  if (!f) throw new Error(`找不到字段：${label}`);
  return f;
}

function buttonByText(w: ReturnType<typeof mount>, text: string) {
  const btn = w.findAll("button").find((b) => b.text().includes(text));
  if (!btn) throw new Error(`找不到按钮：${text}`);
  return btn;
}

function mockConfigView(cfg: FlowConfig): ConfigView {
  return { config: cfg, config_path: "/flow.toml", env_overrides: [] };
}

beforeEach(() => {
  vi.clearAllMocks();
  sessionStorage.clear();
  vi.mocked(api.getConfig).mockResolvedValue(mockConfigView(config()));
  // 保存回显服务端写回的同一视图（这里直接以 patch 当写回结果）
  vi.mocked(api.updateConfig).mockImplementation(async (patch) =>
    mockConfigView(patch as FlowConfig),
  );
});

afterEach(() => {
  wrappers.splice(0).forEach((w) => w.unmount());
});

describe("settings execution fields", () => {
  it("仅桌面版显式启用命令行，切换开关不改配置文件", async () => {
    vi.mocked(isDesktop).mockReturnValue(true);
    vi.mocked(invoke).mockResolvedValueOnce(false).mockResolvedValueOnce(true).mockResolvedValueOnce(false);
    try {
      const w = create();
      await flushPromises();
      expect(invoke).toHaveBeenCalledWith("flow_cli_access", { enabled: null });
      await buttonByText(w, "启用命令行").trigger("click");
      await flushPromises();
      expect(invoke).toHaveBeenCalledWith("flow_cli_access", { enabled: true });
      expect(w.text()).toContain("flow-cli --desktop list");
      await buttonByText(w, "关闭命令行").trigger("click");
      await flushPromises();
      expect(invoke).toHaveBeenCalledWith("flow_cli_access", { enabled: false });
      expect(w.text()).not.toContain("flow-cli --desktop list");
      expect(api.updateConfig).not.toHaveBeenCalled();
    } finally {
      vi.mocked(isDesktop).mockReturnValue(false);
    }
  });

  it("保存期间锁定配置，失败后保留原输入并恢复编辑", async () => {
    const w = create();
    await w.get("#settings-tab-execution").trigger("click");
    await flushPromises();
    const input = w.get<HTMLInputElement>("#cfg-execution-x_max");
    await input.setValue("6");
    let fail!: () => void;
    vi.mocked(api.updateConfig).mockReturnValueOnce(
      new Promise((_, reject) => { fail = () => reject(new Error("写入失败")); }),
    );
    await buttonByText(w, "保存（重启后生效）").trigger("click");
    expect(input.element.matches(":disabled")).toBe(true);
    fail();
    await flushPromises();
    expect(input.element.matches(":disabled")).toBe(false);
    expect(input.element.value).toBe("6");
    expect(buttonByText(w, "保存（重启后生效）").attributes("disabled")).toBeUndefined();
  });

  it("prewarm 开关 round-trip：整包 config.update 带回开关值且不丢未编辑字段", async () => {
    const w = create();
    await w.get('#settings-tab-execution').trigger("click");
    await flushPromises();

    const checkbox = field(w, "预热执行器").find("input[type=checkbox]");
    expect((checkbox.element as HTMLInputElement).checked).toBe(false);
    await checkbox.setValue(true);
    expect(field(w, "预热执行器").text()).toContain("开启");

    await w.get("#settings-tab-harness").trigger("click");
    expect(w.findAll(".field").some((el) => el.text().includes("预热执行器"))).toBe(false);
    await w.get("#settings-tab-execution").trigger("click");
    expect((field(w, "预热执行器").find("input").element as HTMLInputElement).checked).toBe(true);

    await buttonByText(w, "保存（重启后生效）").trigger("click");
    await flushPromises();

    expect(api.updateConfig).toHaveBeenCalledTimes(1);
    const patch = vi.mocked(api.updateConfig).mock.calls[0][0];
    expect(patch.execution?.prewarm).toBe(true);
    // patch 分区整节替换，必须整包带回：未编辑字段保持原值
    expect(patch.execution?.x_max).toBe(4);
    expect(patch.execution?.executor_bin).toBeNull();
    expect(patch.execution?.remote?.attach_timeout_ms).toBe(5000);
    expect(patch.execution?.remote?.agents).toEqual([{ id: "a1", token: "t1" }]);
    expect(patch).not.toHaveProperty("agent");
    expect(patch.journal?.addr).toBe("127.0.0.1:9802");
  });

  it("execution.remote.wss_addr 与 agents（id/token 行编辑 + 增删）随整包保存", async () => {
    const w = create();
    await w.get('#settings-tab-execution').trigger("click");
    await flushPromises();

    await field(w, "WSS 接入地址").find("input").setValue("wss://127.0.0.1:9443");
    expect(w.findAll(".agent-row").length).toBe(1);
    await w.findAll(".agent-row")[0].findAll("input")[1].setValue("t1-new");

    await buttonByText(w, "添加凭据").trigger("click");
    expect(w.findAll(".agent-row").length).toBe(2);
    const added = w.findAll(".agent-row")[1].findAll("input");
    await added[0].setValue("a2");
    await added[1].setValue("t2");

    await w.findAll(".agent-row")[0].find("button").trigger("click");
    expect(w.findAll(".agent-row").length).toBe(1);

    await buttonByText(w, "保存（重启后生效）").trigger("click");
    await flushPromises();

    const patch = vi.mocked(api.updateConfig).mock.calls[0][0];
    expect(patch.execution?.remote?.wss_addr).toBe("wss://127.0.0.1:9443");
    expect(patch.execution?.remote?.agents).toEqual([{ id: "a2", token: "t2" }]);
  });

  it("执行器页保留远程 Worker 设置，移除 Runner 本机配置表单", async () => {
    const w = create();
    await w.get("#settings-tab-execution").trigger("click");
    await flushPromises();

    expect(w.text()).not.toContain("WSS 上联地址");
    const deprecated = w.findAll("input.deprecated");
    expect(deprecated).toHaveLength(1);
    expect(deprecated[0].attributes("disabled")).toBeDefined();
    await field(w, "预热执行器").find("input").setValue(true);

    await buttonByText(w, "保存（重启后生效）").trigger("click");
    await flushPromises();

    const patch = vi.mocked(api.updateConfig).mock.calls[0][0];
    expect(patch).not.toHaveProperty("agent");
    expect(patch.execution?.remote?.data_addr).toBe("legacy-addr");
  });
});

describe("settings harness.agent fields", () => {
  // harness 分区标签有包含关系（base_url 的帮助文案提到 model），按 label 精确匹配
  function exactField(w: ReturnType<typeof mount>, label: string) {
    const f = w
      .findAll(".field")
      .find((el) => el.find("label").exists() && el.find("label").text().trim() === label);
    if (!f) throw new Error(`找不到字段：${label}`);
    return f;
  }

  it("base_url/model/api 可编辑并随整包保存；api_key 提示指向密钥管理", async () => {
    const w = create();
    await w.get('#settings-tab-harness').trigger("click");
    await flushPromises();

    await exactField(w, "base_url").find("input").setValue("https://api.deepseek.com/v1");
    await exactField(w, "model").find("input").setValue("deepseek-chat");
    const apiSelect = exactField(w, "api").find("select");
    await apiSelect.setValue("anthropic");

    await buttonByText(w, "保存（重启后生效）").trigger("click");
    await flushPromises();

    const patch = vi.mocked(api.updateConfig).mock.calls[0][0];
    expect(patch.harness?.agent?.base_url).toBe("https://api.deepseek.com/v1");
    expect(patch.harness?.agent?.model).toBe("deepseek-chat");
    expect(patch.harness?.agent?.api).toBe("anthropic");
    // 未编辑字段保持原值（整节替换语义下不丢）
    expect(patch.harness?.agent?.proxy).toBeNull();
    expect(patch.server?.journal_trigger_tick_secs).toBe(30);
  });

  it("成对校验提示：base_url 有帮助文案说明与 model 成对启用", async () => {
    const w = create();
    await w.get('#settings-tab-harness').trigger("click");
    await flushPromises();
    expect(w.text()).toContain("与 model 成对配置才启用");
  });
});

describe("settings 页签", () => {
  it("Agent 节点已迁到独立页面 /agents：设置页不再有该页签与面板", async () => {
    const w = create();
    await flushPromises();
    const ids = w.findAll('[role="tab"]').map((tab) => tab.attributes("id"));
    expect(ids).toContain("settings-tab-service");
    expect(ids).not.toContain("settings-tab-agents");
    expect(w.find("#settings-tab-agents").exists()).toBe(false);
    expect(w.text()).not.toContain("生成注册邀请");
  });
});
