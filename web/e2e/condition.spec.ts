import { expect, test } from "@playwright/test";
import { rpc, uniq, waitTerminal } from "./helpers";

interface StoredDefinition {
  nodes: Array<{ id: string; params?: { cases?: Array<{ id: string }>; expr?: string } }>;
  edges: Array<{ from: string; to: string; port?: string }>;
}

async function createWorkflow(name: string, definition: unknown): Promise<string> {
  const { workflow_id } = await rpc<{ workflow_id: string }>("workflow.create", { name });
  const { version } = await rpc<{ version: number }>("workflow.update", {
    workflow_id,
    definition,
  });
  await rpc("workflow.publish", { workflow_id, version });
  return workflow_id;
}

test("多分支条件：每条分支一个出口，增删分支时出边跟着走，运行按命中分支路由", async ({
  page,
}) => {
  const workflowId = await createWorkflow(uniq("e2e-多分支"), {
    semantics: 2,
    nodes: [
      { id: "s", type: "start" },
      {
        id: "pick",
        type: "condition",
        name: "分流",
        params: {
          cases: [
            { id: "big", label: "大额", expr: "input.n > 100" },
            { id: "mid", label: "中等", expr: "input.n > 10" },
          ],
        },
      },
      { id: "big_out", type: "script", params: { code: "return 'big';" } },
      { id: "mid_out", type: "script", params: { code: "return 'mid';" } },
      { id: "else_out", type: "script", params: { code: "return 'else';" } },
      { id: "e", type: "end" },
    ],
    edges: [
      { from: "s", to: "pick" },
      { from: "pick", to: "big_out", port: "big" },
      { from: "pick", to: "mid_out", port: "mid" },
      { from: "pick", to: "else_out", port: "else" },
      { from: "big_out", to: "e" },
      { from: "mid_out", to: "e" },
      { from: "else_out", to: "e" },
    ],
  });

  // 运行：按顺序短路，input.n=50 命中第二条
  const { run_id: runId } = await rpc<{ run_id: string }>("run.start", {
    workflow_id: workflowId,
    input: { n: 50 },
  });
  expect(await waitTerminal(runId)).toBe("succeeded");
  const run = await rpc<{ run: { output: unknown } }>("run.get.view", { run_id: runId });
  expect(run.run.output).toBe("mid");

  await page.goto(`/workflows/${workflowId}`);
  const pick = page.locator('.vue-flow__node[data-id="pick"]');
  const sources = pick.locator(".vue-flow__handle.source");
  await expect(sources).toHaveCount(3);
  for (const port of ["big", "mid", "else"]) {
    await expect(pick.locator(`.vue-flow__handle.source[data-handleid="${port}"]`)).toBeVisible();
  }
  // 边上标的是分支显示名 / 兜底名
  await expect(page.locator(".vue-flow__edge").filter({ hasText: "大额" })).toHaveCount(1);
  await expect(page.locator(".vue-flow__edge").filter({ hasText: "否则" })).toHaveCount(1);

  // 参数面板：按分支逐条编辑；旧版 expr 兼容字段不展示
  await pick.dblclick();
  const modal = page.locator(".params-modal");
  await expect(modal).toBeVisible();
  await expect(modal.locator(".case-card")).toHaveCount(2);
  await expect(modal.locator(".case-card").nth(0).locator(".case-id")).toHaveValue("big");
  await expect(modal.locator(".case-else")).toContainText("否则");
  await expect(modal.getByText("条件表达式", { exact: true })).toHaveCount(0);

  // 添加一条分支；把第二条的端口 id 改成 medium → 出边跟着改接到新端口
  await modal.getByRole("button", { name: "＋ 添加分支" }).click();
  await expect(modal.locator(".case-card")).toHaveCount(3);
  await modal.locator(".case-card").nth(1).locator(".case-id").fill("medium");
  await page.keyboard.press("Escape");
  await expect(modal).toHaveCount(0);
  await expect(pick.locator('.vue-flow__handle.source[data-handleid="medium"]')).toBeVisible();
  await expect(pick.locator('.vue-flow__handle.source[data-handleid="mid"]')).toHaveCount(0);
  await expect(pick.locator('.vue-flow__handle.source[data-handleid="case_3"]')).toBeVisible();

  await page.getByRole("button", { name: "保存", exact: true }).click();
  await expect(page.locator(".toast-success")).toContainText("已保存 v2");
  const saved = await rpc<{ definition: StoredDefinition }>("workflow.get.view", {
    workflow_id: workflowId,
  });
  expect(saved.definition.nodes.find((n) => n.id === "pick")?.params?.cases?.map((c) => c.id)).toEqual(
    ["big", "medium", "case_3"],
  );
  expect(saved.definition.edges.filter((e) => e.from === "pick")).toEqual([
    { from: "pick", to: "big_out", port: "big" },
    { from: "pick", to: "mid_out", port: "medium" },
    { from: "pick", to: "else_out", port: "else" },
  ]);

  // 删除 big 分支 → 指向它的出边一并删除（下游 big_out 随之成孤岛，预校验会拦下保存）
  await pick.dblclick();
  await expect(modal).toBeVisible();
  await modal.locator(".case-card").nth(0).getByTitle("删除此分支（指向它的出边一并删除）").click();
  await expect(modal.locator(".case-card")).toHaveCount(2);
  await page.keyboard.press("Escape");
  await expect(modal).toHaveCount(0);
  await expect(pick.locator('.vue-flow__handle.source[data-handleid="big"]')).toHaveCount(0);
  await expect(page.locator(".vue-flow__edge").filter({ hasText: "大额" })).toHaveCount(0);
  await page.getByRole("button", { name: "保存", exact: true }).click();
  await expect(page.locator(".toast-error")).toContainText("big_out 没有入边");
  // 删掉孤岛下游后才能保存
  await page.locator('.vue-flow__node[data-id="big_out"]').click();
  await page.keyboard.press("Delete");
  await expect(page.locator('.vue-flow__node[data-id="big_out"]')).toHaveCount(0);
  await page.getByRole("button", { name: "保存", exact: true }).click();
  await expect(page.locator(".toast-success").last()).toContainText("已保存 v3");
  const trimmed = await rpc<{ definition: StoredDefinition }>("workflow.get.view", {
    workflow_id: workflowId,
  });
  expect(trimmed.definition.nodes.map((n) => n.id)).not.toContain("big_out");
  expect(trimmed.definition.edges.filter((e) => e.from === "pick")).toEqual([
    { from: "pick", to: "mid_out", port: "medium" },
    { from: "pick", to: "else_out", port: "else" },
  ]);
});

test("旧版单条件：真/假两个出口原样渲染，首次编辑升级为多分支", async ({ page }) => {
  const workflowId = await createWorkflow(uniq("e2e-旧版条件"), {
    nodes: [
      { id: "s", type: "start" },
      { id: "c", type: "condition", params: { expr: "input.ok" } },
      { id: "t", type: "script", params: { code: "return 'T';" } },
      { id: "f", type: "script", params: { code: "return 'F';" } },
      { id: "e", type: "end" },
    ],
    edges: [
      { from: "s", to: "c" },
      { from: "c", to: "t", port: "true" },
      { from: "c", to: "f", port: "false" },
      { from: "t", to: "e" },
      { from: "f", to: "e" },
    ],
  });
  await page.goto(`/workflows/${workflowId}`);
  const node = page.locator('.vue-flow__node[data-id="c"]');
  await expect(node.locator(".vue-flow__handle.source")).toHaveCount(2);
  await expect(node.locator('.vue-flow__handle.source[data-handleid="true"]')).toBeVisible();
  await expect(node.locator('.vue-flow__handle.source[data-handleid="false"]')).toBeVisible();
  await expect(page.locator(".vue-flow__edge").filter({ hasText: "假" })).toHaveCount(1);

  // 未动分支表：定义保持旧写法（expr 不被改写）
  await node.dblclick();
  const modal = page.locator(".params-modal");
  await expect(modal).toBeVisible();
  await expect(modal.locator(".case-card")).toHaveCount(1);
  await expect(modal.locator(".case-card .case-id")).toHaveValue("true");
  await page.keyboard.press("Escape");
  await expect(page.locator(".wf-dirty")).toHaveCount(0);

  // 加一条分支即升级：false 出边改接 else，true 出边保留
  await node.dblclick();
  await modal.getByRole("button", { name: "＋ 添加分支" }).click();
  await expect(modal.locator(".case-card")).toHaveCount(2);
  await page.keyboard.press("Escape");
  await expect(node.locator('.vue-flow__handle.source[data-handleid="else"]')).toBeVisible();
  await expect(node.locator('.vue-flow__handle.source[data-handleid="false"]')).toHaveCount(0);
  await expect(page.locator(".vue-flow__edge").filter({ hasText: "否则" })).toHaveCount(1);
  await page.getByRole("button", { name: "保存", exact: true }).click();
  await expect(page.locator(".toast-success")).toContainText("已保存 v2");
  const saved = await rpc<{ definition: StoredDefinition }>("workflow.get.view", {
    workflow_id: workflowId,
  });
  const condition = saved.definition.nodes.find((n) => n.id === "c")?.params;
  expect(condition?.cases?.map((c) => c.id)).toEqual(["true", "case_2"]);
  expect(condition?.expr).toBeUndefined();
  expect(saved.definition.edges.filter((e) => e.from === "c")).toEqual([
    { from: "c", to: "t", port: "true" },
    { from: "c", to: "f", port: "else" },
  ]);
});
