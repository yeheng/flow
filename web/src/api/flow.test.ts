import { expect, it, vi } from "vitest";
import { client } from "../rpc/client";
import { selectedEnvironment } from "../state/environments";
import { startRun } from "./flow";

vi.mock("../rpc/client", () => ({ client: { call: vi.fn() } }));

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
