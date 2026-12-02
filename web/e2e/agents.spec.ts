import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { rpc } from "./helpers";

test("Master 列表显示 Runner 注册与在线状态，支持逐行管理", async ({ page }) => {
  await page.goto("/agents");
  await expect(page.getByRole("heading", { name: /Agent 节点/ })).toBeVisible();
  const list = page.getByRole("table", { name: "Agent 节点列表" });

  const agentId = `e2e-agent-${Date.now().toString(36)}`;
  await page.getByLabel("节点 ID").fill(agentId);
  await page.getByLabel("管理标签").fill("pool:e2e");
  await page.getByLabel("槽位上限").fill("2");
  await page.getByRole("button", { name: "生成注册邀请" }).click();
  const tokenDisplay = page.locator("output");
  await expect(tokenDisplay).not.toBeEmpty();
  const enrollmentToken = await tokenDisplay.textContent();
  await expect(page.getByText(`${agentId} 的注册邀请`)).toBeVisible();

  const row = list.getByRole("row").filter({ hasText: agentId });
  await expect(row.getByText("待注册", { exact: true })).toBeVisible();
  await expect(row.getByRole("button", { name: "排空", exact: true })).toHaveCount(0);

  const stateDir = mkdtempSync(path.join(tmpdir(), "flow-browser-runner-"));
  const binDir = path.resolve(process.cwd(), "../target/debug");
  const suffix = process.platform === "win32" ? ".exe" : "";
  const runner = spawn(
    path.join(binDir, `flow-agent${suffix}`),
    [
      "--master-url", "ws://127.0.0.1:19312/workflow-agents/v1",
      "--agent-id", agentId, "--state-dir", stateDir, "--slots", "3",
      "--executor-bin", path.join(binDir, `flow-executor${suffix}`),
    ],
    {
      env: {
        ...Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("FLOW_"))),
        FLOW_HOME: stateDir,
        FLOW_AGENT_ENROLLMENT_TOKEN: enrollmentToken ?? "",
      },
      stdio: "ignore",
    },
  );
  const exited = once(runner, "close");
  try {
    // The list refreshes itself as the Runner starts reporting.
    await expect(row.getByText("在线", { exact: true })).toBeVisible({ timeout: 15_000 });
    await expect(row.getByText("启用", { exact: true })).toBeVisible();
    await expect(row.getByText("2 / 2", { exact: true })).toBeVisible();

    await row.getByRole("button", { name: "编辑", exact: true }).click();
    await page.getByLabel("管理标签").fill("pool:verified");
    await page.getByRole("button", { name: "保存节点", exact: true }).click();
    await expect(row.getByText("pool:verified", { exact: true })).toBeVisible();

    await row.getByRole("button", { name: "排空", exact: true }).click();
    await expect(row.getByRole("button", { name: "恢复", exact: true })).toBeVisible();
    await row.getByRole("button", { name: "恢复", exact: true }).click();
    await expect(row.getByRole("button", { name: "排空", exact: true })).toBeVisible();

    const registry = await rpc<{
      agents: { agent_id: string; state: string; online: boolean; labels: string[]; slot_limit: number }[];
    }>("agents.list");
    expect(registry.agents.find((agent) => agent.agent_id === agentId)).toMatchObject({
      state: "active", online: true, labels: ["pool:verified"], slot_limit: 2,
    });
  } finally {
    runner.kill();
    try {
      await exited;
    } finally {
      rmSync(stateDir, { recursive: true, force: true });
    }
  }
});
