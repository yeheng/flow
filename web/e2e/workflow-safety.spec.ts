import { expect, test, type Page } from "@playwright/test";
import { rpc, seedWorkflow, uniq } from "./helpers";

async function editScript(page: Page) {
  await page.locator('.vue-flow__node[data-id="n"]').dblclick();
  await page.locator(".params-modal .code-editor .monaco-editor").first().click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.type("return 42;");
  await page.keyboard.press("Escape");
  await expect(page.locator(".wf-dirty")).toBeVisible();
}

test("往返权限详情保留同一份画布草稿，保存并离开后不再提示恢复", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("permissions-draft"), "return 1;");
  await page.goto("/workflows/" + id);
  await editScript(page);
  await expect(page.getByText("本地已暂存")).toBeVisible();
  const permissions = page.getByRole("link", { name: "权限", exact: true });
  await permissions.click();
  await expect(page.getByText(/此页显示已保存版本的权限/)).toBeVisible();
  await page.getByRole("link", { name: "返回画布" }).click();
  await expect(page.locator(".wf-dirty")).toBeVisible();
  await expect(page.getByText("本地已暂存")).toBeVisible();
  await expect(page.getByText("恢复到 JSON")).toHaveCount(0);
  await permissions.click();
  await page.getByRole("link", { name: "版本", exact: true }).click();
  await page.getByRole("button", { name: "保存并离开" }).click();
  await expect(page).toHaveURL("/workflows/" + id + "/versions");
  await page.goto("/workflows/" + id);
  await expect(page.locator(".editor-title")).toContainText("v2");
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await expect(page.getByText("恢复到 JSON")).toHaveCount(0);
  const wf = await rpc<{ version: number; published_version: number }>("workflow.get.view", {
    workflow_id: id,
  });
  expect([wf.version, wf.published_version]).toEqual([2, 1]);
});

test("权限页保存失败时保留未完成的画布和关页提醒，明确放弃后清除", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("permissions-discard"), "return 1;");
  const path = "/workflows/" + id;
  const canClose = () => page.evaluate(() =>
    window.dispatchEvent(new Event("beforeunload", { cancelable: true })),
  );
  await page.goto(path);
  await page.locator(".vue-flow__node").nth(1).click();
  await page.keyboard.press("Delete");
  await expect(page.getByText("本地已暂存")).toBeVisible();
  await page.getByRole("link", { name: "权限", exact: true }).click();
  const versions = page.getByRole("link", { name: "版本", exact: true });
  await versions.click();
  await page.getByRole("button", { name: "保存并离开" }).click();
  await expect(page.locator(".toast-error")).toBeVisible();
  await expect(page).toHaveURL(path + "/permissions");
  expect(await canClose()).toBe(false);
  await versions.click();
  await page.getByRole("button", { name: "放弃修改" }).click();
  await expect(page).toHaveURL(path + "/versions");
  expect(await canClose()).toBe(true);
  await page.getByRole("link", { name: "画布", exact: true }).click();
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await expect(page.getByText("恢复到 JSON")).toHaveCount(0);
});

test("窄屏试运行先提示连线错误，点击直接选中待连接节点", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("locate"), "return 1;");
  await page.setViewportSize({ width: 375, height: 812 });
  await page.goto("/workflows/" + id);
  await page.locator('.vue-flow__node[data-id="n"]').click();
  await page.keyboard.press("Delete");
  await page.getByRole("button", { name: "试运行", exact: true }).click();
  const issue = page.locator(".validation-item").filter({ hasText: "不可达" });
  await expect(issue).toBeInViewport({ ratio: 1 });
  await expect(page.locator(".modal")).toHaveCount(0);
  await expect(page.getByRole("button", { name: "更多", exact: true })).toHaveAttribute("aria-expanded", "false");
  await issue.click();
  await expect(page.locator(".params-modal")).toHaveCount(0);
  await expect(page.locator('.vue-flow__node.selected[data-id="e"]')).toBeInViewport();
  await page.keyboard.press("ControlOrMeta+z");
  await expect(page.locator(".validation-badge")).toHaveCount(0);
  await expect(page.locator(".wf-dirty")).toHaveCount(0);
});

test("保存时缺少必填参数，点击错误可直接回到对应节点的参数面板", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("required"), "return 1;");
  await page.goto("/workflows/" + id);
  await page.locator('.vue-flow__node[data-id="n"]').dblclick();
  await page.locator(".params-modal .monaco-editor").first().click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.press("Backspace");
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "保存", exact: true }).click();
  await page.locator(".validation-item").filter({ hasText: "缺少必填参数" }).click();
  await expect(page.locator(".params-modal .params-invalid")).toContainText("JS 函数体");
  await expect(page.locator('.vue-flow__node.selected[data-id="n"]')).toHaveCount(1);
});

test("再次编辑同一字段可逐次撤销到保存点，重做恢复输入", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("undo"), "return 1;");
  await page.goto("/workflows/" + id);
  const save = page.getByRole("button", { name: "保存", exact: true });
  const publish = page.getByRole("button", { name: "发布", exact: true });
  await expect(save).toBeDisabled();
  await expect(publish).toBeDisabled();
  await page.keyboard.press("ControlOrMeta+s");
  await expect(page.getByText("v1 已保存", { exact: true })).toBeVisible();
  const node = page.locator('.vue-flow__node[data-id="n"]');
  async function rename(name: string) {
    await node.dblclick();
    await page.locator("#node-name").fill(name);
    await page.keyboard.press("Escape");
    await expect(node).toContainText(name);
  }
  await rename("第一次");
  await save.click();
  await expect(page.locator(".editor-title")).toContainText("v2");
  await expect(save).toBeDisabled();
  await expect(publish).toBeEnabled();
  await rename("第二次");
  await rename("第三次");
  await page.keyboard.press("ControlOrMeta+z");
  await expect(node).toContainText("第二次");
  await page.keyboard.press("ControlOrMeta+z");
  await expect(node).toContainText("第一次");
  await expect(page.locator(".wf-dirty")).toHaveCount(0);
  await page.keyboard.press("ControlOrMeta+Shift+z");
  await expect(node).toContainText("第二次");
  await expect(save).toBeEnabled();
});

test("试运行保存不可变草稿，不改变自动化发布版本", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("preview"), "return 1;");
  await page.goto("/workflows/" + id);
  await editScript(page);
  await page.getByRole("button", { name: "试运行", exact: true }).click();
  await page.getByText("保存并试运行", { exact: true }).click();
  await expect(page.locator(".run-monitor .run-phase")).toHaveText("成功");
  const run = page.getByRole("button", { name: "试运行 v2", exact: true });
  await expect(page.locator(".editor-actions")).toContainText("正式版 v1");
  await run.click();
  await expect(page.getByRole("dialog")).toContainText("试运行 v2？");
  await page.getByRole("button", { name: "取消", exact: true }).click();
  const wf = await rpc<{ version: number; published_version: number }>("workflow.get.view", {
    workflow_id: id,
  });
  expect([wf.version, wf.published_version]).toEqual([2, 1]);
  const { runs } = await rpc<{ runs: { workflow_version: number }[] }>("run.list.view", {
    workflow_id: id,
  });
  expect(runs.map((run) => run.workflow_version)).toEqual([2]);
  await page.locator(".workflow-subnav").getByText("运行").click();
  await expect(page.locator("tbody tr td").first()).toHaveText("v2");
  await page.locator(".workflow-subnav").getByText("版本").click();
  await expect(page.locator(".diff-section")).toContainText("return 42;");
  await page.getByLabel("搜索版本").fill("草稿");
  await page.getByRole("button", { name: "以此版本发布" }).click();
  await expect(page.getByRole("dialog")).toContainText("将草稿 v2 发布为正式版");
  await page.getByRole("button", { name: "确定", exact: true }).click();
  await expect(page.locator(".row-published")).toContainText("v2");
  await expect(page.locator("tbody tr")).toHaveCount(2);
});

test("放弃修改后重开画布，回滚发布后运行新版本", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("discard"), "return 1;");
  await page.goto("/workflows/" + id);
  await editScript(page);
  await page.getByRole("link", { name: "版本", exact: true }).click();
  await page.getByRole("button", { name: "放弃修改" }).click();
  await page.locator(".workflow-subnav").getByText("画布").click();
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await expect(page.locator(".wf-dirty")).toHaveCount(0);
  await editScript(page);
  await page.getByRole("button", { name: "发布", exact: true }).click();
  await expect(page.locator('button[aria-label="运行"]')).toContainText("v2");
  await page.locator(".workflow-subnav").getByText("版本").click();
  await page.locator("tbody tr").filter({ hasText: "v1" }).getByText("以此版本发布").click();
  await page.locator(".modal").getByText("确定").click();
  await expect(page.locator("tbody")).toContainText("v3");
  await page.locator(".workflow-subnav").getByText("画布").click();
  const run = page.locator('button[aria-label="运行"]');
  await expect(run).toContainText("v3");
  await run.click();
  await expect(page.locator(".run-monitor .run-phase")).toHaveText("成功");
  const { runs } = await rpc<{ runs: { workflow_version: number }[] }>("run.list.view", {
    workflow_id: id,
  });
  expect(runs[0].workflow_version).toBe(3);
});

test("桌面最小尺寸进入画布，展开控制台仍可见首尾节点", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("narrow"), "return 1;");
  await page.setViewportSize({ width: 960, height: 640 });
  await page.goto("/workflows/" + id);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await expect(page.locator("aside.left")).toHaveClass(/collapsed/);
  await page.getByTitle("展开运行控制台").click();
  for (const node of await page.locator(".vue-flow__node").all())
    await expect(node).toBeInViewport({ ratio: 0.95 });
});

test("打开不存在的工作流不显示上一份画布和可执行按钮", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("route"), "return 1;");
  await page.goto("/workflows/" + id);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await page.evaluate(() => {
    history.pushState({}, "", "/workflows/" + crypto.randomUUID());
    window.dispatchEvent(new PopStateEvent("popstate"));
  });
  await expect(page.getByRole("button", { name: "重试" })).toBeVisible();
  await expect(page.locator(".vue-flow__node")).toHaveCount(0);
  await expect(page.locator('button[aria-label="运行"]')).toHaveCount(0);
});

test("定时预设持久化补跑策略，编辑后重新读取", async ({ page }) => {
  const { id } = await seedWorkflow(uniq("schedule"), "return 1;");
  await page.goto("/workflows/" + id + "/triggers");
  await page.getByRole("button", { name: "每天 9 点" }).click();
  await page.getByLabel("错过时", { exact: true }).selectOption("last3");
  await page.locator(".create-form button[type=submit]").click();
  const row = page.locator("tbody tr").filter({ hasText: "0 9 * * *" });
  await expect(row).toContainText("按顺序提交最近三次");
  await row.getByText("编辑").click();
  await page.getByLabel("编辑错过时的处理方式").selectOption("skip");
  await page.locator(".edit-row").getByRole("button", { name: "保存", exact: true }).click();
  await expect(row).toContainText("跳过已错过的分钟");
  await page.reload();
  await expect(row).toContainText("跳过已错过的分钟");
});
