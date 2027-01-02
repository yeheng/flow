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

test("固定调试数据只填入直接下游，不影响正式执行", async ({ page }) => {
  const wf = await seedWorkflow(uniq("固定"), "return 14;");
  await page.goto("/workflows/" + wf.id);
  const open = async (id: string) => {
    await page.locator('.vue-flow__node[data-id="' + id + '"]').dblclick();
    await page.getByRole("button", { name: "调试当前节点" }).click();
  };
  await open("n");
  await page.getByRole("button", { name: "执行当前节点" }).click();
  await page.getByRole("button", { name: "固定输出", exact: true }).click();
  await page.getByRole("button", { name: "完成", exact: true }).click();
  await open("e");
  await page.getByRole("button", { name: /填入固定的前驱输出/ }).click();
  await page.getByRole("button", { name: "执行当前节点" }).click();
  await expect(page.getByTestId("debug-output")).toHaveText("14");
  await page.getByRole("button", { name: "完成", exact: true }).click();
  await expect(page.locator(".wf-dirty")).toHaveCount(0);
  const live = await rpc<{ run_id: string; workflow_version: number }>("run.start", {
    workflow_id: wf.id,
  });
  expect(live.workflow_version).toBe(wf.version);
  expect(await waitTerminal(live.run_id)).toBe("succeeded");
});

test("外部请求预览只显示脱敏信息，不会将未知请求转为真实调用", async () => {
  const wf = await seedWorkflow(uniq("调试模拟"), "return true;");
  const params = {
    workflow_id: wf.id,
    mode: "simulate",
    node_id: "http",
    draft_node: {
      id: "http",
      type: "http_call",
      params: { url: "https://example.invalid/test", headers: { Authorization: "do-not-return" } },
    },
    context: { kind: "manual", input: {}, predecessors: {} },
  };
  const preview = await rpc<{ status: string; external_operations: number }>("node.debug", {
    ...params,
    debug_id: crypto.randomUUID(),
  });
  expect(preview.status).toBe("incomplete");
  expect(preview.external_operations).toBe(0);
  expect(JSON.stringify(preview)).not.toContain("do-not-return");
  const mock = await rpc<{ output: unknown; output_source: string }>("node.debug", {
    ...params,
    debug_id: crypto.randomUUID(),
    mock_output: { ok: true },
  });
  expect(mock.output_source).toBe("mock");
  expect(mock.output).toEqual({ ok: true });
});
