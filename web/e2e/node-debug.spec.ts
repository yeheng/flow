import { expect, test } from "@playwright/test";
import { rpc, seedWorkflow, uniq, waitTerminal } from "./helpers";
test("未保存脚本复用历史输入并显示结果过期，不创建版本", async ({ page }) => {
  const wf = await seedWorkflow(uniq("调试"), "return input.amount;");
  const { run_id } = await rpc<{ run_id: string }>("run.start", {
    workflow_id: wf.id,
    input: { amount: 12 },
  });
  expect(await waitTerminal(run_id)).toBe("succeeded");
  await page.goto("/workflows/" + wf.id);
  await page.locator('.vue-flow__node[data-id="n"]').dblclick();
  const code = page.locator(".params-modal .monaco-editor").first();
  await code.click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.type("return input.amount * 3;");
  await page.getByRole("button", { name: "调试当前节点" }).click();
  await page.getByLabel("输入来源").selectOption(run_id);
  await page.getByRole("button", { name: "执行当前节点" }).click();
  await expect(page.getByTestId("debug-output")).toHaveText("36");
  await code.click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.type("return 1;");
  await expect(page.getByText("参数或输入已变化，请重新执行。")).toBeVisible();
  const current = await rpc<{ version: number }>("workflow.get.view", { workflow_id: wf.id });
  expect(current.version).toBe(wf.version);
});
