import { expect, it, vi } from "vitest";
import { client } from "../rpc/client";
import { selectedEnvironment } from "../state/environments";
import { listRuns, startRun } from "./flow";

vi.mock("../rpc/client", () => ({ client: { call: vi.fn() } }));

it("只在显式请求摘要时省略运行输入输出", async () => {
  vi.mocked(client.call).mockResolvedValue({ runs: [] });
  await listRuns({ summaryOnly: true, limit: 51 });
  expect(client.call).toHaveBeenLastCalledWith("run.list.view", { summary_only: true, limit: 51 });
  await listRuns();
  expect(client.call).toHaveBeenLastCalledWith("run.list.view", {});
});

it("手动运行使用选中的环境", async () => {
  selectedEnvironment.value = "staging";
  await startRun("example", {}, 3);
  selectedEnvironment.value = "default";
  expect(client.call).toHaveBeenCalledWith("run.start", {
    workflow_id: "example",
    input: {},
    version: 3,
    environment_id: "staging",
  });
});
