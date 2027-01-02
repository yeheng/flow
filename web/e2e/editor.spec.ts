import { expect, test, type Page } from "@playwright/test";
import { rpc, seedWorkflow, uniq } from "./helpers";

test("编辑器：画布渲染、顶部条、改参数保存无错误", async ({ page }) => {
  const name = uniq("e2e-编辑器");
  const wf = await seedWorkflow(name, "return 1;");
  await page.goto(`/workflows/${wf.id}`);

  // vue-flow 画布渲染出 3 个节点（start/script/end）
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);

  // 顶部条：工作流名 + 版本入口
  await expect(page.locator(".editor-title")).toContainText(name);
  await expect(page.locator(".editor-title")).toContainText("v1");
  // 子页互跳：画布、版本、触发器、权限、运行
  const subnav = page.locator(".workflow-subnav");
  await expect(subnav.getByRole("link", { name: "画布" })).toBeVisible();
  await expect(subnav.getByRole("link", { name: "版本" })).toBeVisible();
  await expect(subnav.getByRole("link", { name: "触发器" })).toBeVisible();
  await expect(subnav.getByRole("link", { name: "权限" })).toBeVisible();
  await expect(subnav.getByRole("link", { name: "运行" })).toBeVisible();

  // 左侧节点面板可收起/展开（顶栏按钮；⌘B 同效）
  const palette = page.locator(".palette");
  await page.locator(".palette-toggle").click();
  await expect(palette).toBeHidden();
  await page.locator(".palette-toggle").click();
  await expect(palette).toBeVisible();

  // 单击 script 节点（定义顺序第二）只选中，不弹参数弹窗；双击才弹
  await page.locator(".vue-flow__node").nth(1).click();
  await expect(page.locator(".params-modal")).toHaveCount(0);
  await page.locator(".vue-flow__node").nth(1).dblclick();
  const modal = page.locator(".params-modal");
  await expect(modal).toBeVisible();
  // 弹窗宽度 = 页面宽度的 65%
  const viewportWidth = page.viewportSize()!.width;
  const modalWidth = (await modal.boundingBox())!.width;
  expect(Math.abs(modalWidth - viewportWidth * 0.65)).toBeLessThan(2);
  const codeEditor = page.locator(".params-modal .code-editor .monaco-editor").first();
  await expect(codeEditor).toBeVisible();
  await codeEditor.click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.type("return 42;");
  // Esc 关闭弹窗后再保存（弹窗打开时工具栏被遮挡、快捷键不穿透）
  await page.keyboard.press("Escape");
  await expect(modal).toHaveCount(0);

  // 保存：成功 toast，无错误 toast，「未保存」标记消失
  await page.getByRole("button", { name: "保存" }).click();
  await expect(page.locator(".toast-success")).toContainText("已保存");
  await expect(page.locator(".toast-error")).toHaveCount(0);
  await expect(page.locator(".wf-dirty")).toHaveCount(0);
});

test("编辑器：在画布修改工作流和节点权限并保存", async ({ page }) => {
  const wf = await seedWorkflow(uniq("e2e-画布权限"), "return 1;");
  await page.goto(`/workflows/${wf.id}`);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);

  await page.getByRole("button", { name: "编辑工作流权限" }).click();
  const workflow = page.getByRole("dialog", { name: "编辑工作流权限" });
  await workflow.getByRole("button", { name: "添加能力" }).click();
  const apply = workflow.getByRole("button", { name: "应用到画布" });
  await expect(apply).toBeDisabled();
  await expect(workflow.getByRole("alert").last()).toContainText("URL 前缀");
  await workflow.getByLabel("URL 前缀").fill("https://example.test/data");
  await apply.click();

  await page.locator(".vue-flow__node").nth(1).click();
  await page.getByRole("button", { name: "编辑节点权限" }).click();
  const node = page.getByRole("dialog", { name: "编辑节点权限" });
  await node.getByLabel("权限模式").selectOption("restrict");
  await node.getByRole("button", { name: "应用到画布" }).click();
  await page.getByRole("button", { name: "保存", exact: true }).click();
  await expect(page.locator(".toast-success")).toContainText("已保存 v2");
  const saved = await rpc<{ definition: {
    permissions: unknown;
    nodes: Array<{ id: string; permissions?: unknown }>;
  } }>("workflow.get.view", { workflow_id: wf.id });
  expect(saved.definition.permissions).toMatchObject({
    mode: "execute",
    allow: [{ action: "net", url_prefix: "https://example.test/data" }],
  });
  expect(saved.definition.nodes.find((n) => n.id === "n")?.permissions).toEqual({
    mode: "restrict", allow: [],
  });
});

test("编辑器：权限与 Raw JSON 共用画布草稿", async ({ page }) => {
  const wf = await seedWorkflow(uniq("e2e-共享草稿"), "return 1;");
  const path = `/workflows/${wf.id}`;
  await page.goto(`${path}/permissions`);
  await page.getByRole("link", { name: "编辑工作流权限" }).click();
  const permissions = page.getByRole("dialog", { name: "编辑工作流权限" });
  await permissions.getByLabel("权限模式").selectOption("plan");
  await permissions.getByRole("button", { name: "应用到画布" }).click();
  await page.getByRole("link", { name: "权限", exact: true }).click();
  await expect(page.getByRole("heading", { name: /权限详情/ })).toContainText("已发布");
  await page.getByRole("link", { name: "版本", exact: true }).click();
  await page.getByRole("dialog").getByRole("button", { name: "取消", exact: true }).click();
  await expect(page).toHaveURL(`${path}/permissions`);
  await page.getByRole("link", { name: "编辑工作流权限" }).click();
  await expect(permissions.getByLabel("权限模式")).toHaveValue("plan");
  await permissions.getByRole("button", { name: "取消", exact: true }).click();

  await page.getByRole("button", { name: "Raw JSON" }).click();
  const code = page.locator(".json-pane .monaco-editor");
  await code.click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.insertText("{");
  await page.getByRole("button", { name: "画布", exact: true }).click();
  await expect(page.locator(".json-pane [role=alert]")).toBeVisible();
  await expect(code).toBeVisible();

  const stored = await rpc<{ published_version: number; definition: {
    nodes: { id: string; name?: string }[];
    permissions?: { version: number; mode: string; allow: unknown[] };
  } }>("workflow.get.view", { workflow_id: wf.id });
  stored.definition.nodes.find((n) => n.id === "n")!.name = "从 JSON 修改";
  stored.definition.permissions = { version: 1, mode: "plan", allow: [] };
  await code.click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.insertText(JSON.stringify(stored.definition));
  await page.getByRole("button", { name: "编辑工作流权限" }).click();
  await expect(permissions.getByLabel("权限模式")).toHaveValue("plan");
  await permissions.getByLabel("权限模式").selectOption("execute");
  await permissions.getByRole("button", { name: "取消", exact: true }).click();
  await page.getByRole("button", { name: "画布", exact: true }).click();
  await expect(page.locator(".vue-flow__node").filter({ hasText: "从 JSON 修改" })).toBeVisible();
  await page.getByRole("button", { name: "保存", exact: true }).click();
  await expect(page.locator(".toast-success")).toContainText("已保存 v2");
  const updated = await rpc<typeof stored>("workflow.get.view", { workflow_id: wf.id });
  expect(updated.definition.permissions?.mode).toBe("plan");
  expect(updated.definition.nodes.find((n) => n.id === "n")?.name).toBe("从 JSON 修改");
  expect(updated.published_version).toBe(wf.version);
});

test("业务节点：存为业务节点 → 另一流程插入 → 刷新仍在", async ({ page }) => {
  const name = uniq("e2e-模板");
  const wf = await seedWorkflow(name, "return 1;");

  // 一个供对照的空工作流（只有 start），验证模板插入的是片段而非整图
  const target = await seedWorkflow(uniq("e2e-模板目标"), "return 0;");
  await rpc("workflow.update", {
    workflow_id: target.id,
    definition: {
      nodes: [
        { id: "s", type: "start" },
        { id: "e", type: "end" },
      ],
      edges: [{ from: "s", to: "e" }],
    },
  });

  // 打开源流程：点 script 节点选中（模板保存的是选中集 + 内部连线）；
  // 单击只选中不弹窗，无需关闭
  await page.goto(`/workflows/${wf.id}`);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await page.locator(".vue-flow__node").nth(1).click();

  // 存为业务节点：面板按钮 → 业务节点对话框（名称 + 分类）
  await page.locator(".palette-save").click();
  const nameInput = page.locator("#biz-name");
  await expect(nameInput).toBeVisible();
  const tplName = uniq("业务-取数");
  await nameInput.fill(tplName);
  await page.locator("#biz-category").fill("e2e分类");
  await page.locator(".biz-modal button[type=submit]").click();
  await expect(page.locator(".biz-modal")).toHaveCount(0);

  // 面板「业务节点」区出现新模板（按分类分组）
  const tplItem = page.locator(".palette-template", { hasText: tplName });
  await expect(tplItem).toBeVisible();

  // 另一流程：点击模板插入
  await page.goto(`/workflows/${target.id}`);
  await expect(page.locator(".vue-flow__node")).toHaveCount(2);
  await page.locator(".palette-template", { hasText: tplName }).click();
  await expect(page.locator(".vue-flow__node")).toHaveCount(3, { timeout: 10_000 });
  // 插入的是模板片段（孤立未连线是预期，用户自行接线）；params 随模板带入
  // 由 state/templates 单测覆盖，这里断言节点渲染即可
  await expect(page.locator(".vue-flow__node").nth(2)).toContainText("脚本");

  // 重载后模板仍在（服务端持久化）
  await page.reload();
  await expect(page.locator(".palette-template", { hasText: tplName })).toBeVisible();

  // 清理：删除模板
  await page.locator(".palette-template", { hasText: tplName }).hover();
  await page.locator(".palette-template .tpl-btn.danger").click();
  await page.locator(".modal-actions button", { hasText: "确定" }).click();
  await expect(page.locator(".palette-template", { hasText: tplName })).toHaveCount(0);
});

// ---- 右键交互：原地松开弹菜单，按住拖动节点上连线 / 空白处平移 ----

/** 在画布里找一块空白点（避开节点/边/控件面板/面包屑），右键平移与空白菜单用 */
async function blankSpot(page: Page): Promise<{ x: number; y: number }> {
  return page.evaluate(() => {
    const wrap = document.querySelector(".canvas-wrap");
    if (!wrap) throw new Error("canvas-wrap 不存在");
    const r = wrap.getBoundingClientRect();
    for (let fy = 0.15; fy <= 0.85; fy += 0.1) {
      for (let fx = 0.35; fx <= 0.92; fx += 0.05) {
        const x = r.left + r.width * fx;
        const y = r.top + r.height * fy;
        const el = document.elementFromPoint(x, y);
        if (
          el &&
          !el.closest(".vue-flow__node") &&
          !el.closest(".vue-flow__edge") &&
          !el.closest(".vue-flow__panel") &&
          !el.closest(".breadcrumb")
        ) {
          return { x, y };
        }
      }
    }
    throw new Error("画布上找不到空白点");
  });
}

test("右键节点：菜单编辑参数与删除", async ({ page }) => {
  const name = uniq("e2e-右键菜单");
  const wf = await seedWorkflow(name, "return 1;");
  await page.goto(`/workflows/${wf.id}`);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);

  const box = (await page.locator('.vue-flow__node[data-id="n"]').boundingBox())!;
  // 原地按下即松开右键 → 弹自定义菜单（浏览器原生菜单被抑制）
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.down({ button: "right" });
  await page.mouse.up({ button: "right" });
  const menu = page.locator(".ctx-menu");
  await expect(menu).toBeVisible();

  // 编辑参数：弹窗打开并聚焦名称输入框
  await menu.locator(".ctx-item", { hasText: "编辑参数" }).click();
  const modal = page.locator(".params-modal");
  await expect(modal).toBeVisible();
  await expect(page.locator("#node-name")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(modal).toHaveCount(0);

  // 再次右键同一节点 → 删除 → 3 节点变 2，菜单关闭
  await page.mouse.down({ button: "right" });
  await page.mouse.up({ button: "right" });
  await page.locator(".ctx-item", { hasText: "删除" }).click();
  await expect(page.locator(".vue-flow__node")).toHaveCount(2);
  await expect(page.locator(".ctx-menu")).toHaveCount(0);
});

test("右键空白：添加节点子菜单与粘贴", async ({ page }) => {
  const name = uniq("e2e-空白菜单");
  const wf = await seedWorkflow(name, "return 1;");
  await page.goto(`/workflows/${wf.id}`);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);

  const spot = await blankSpot(page);
  await page.mouse.move(spot.x, spot.y);
  await page.mouse.down({ button: "right" });
  await page.mouse.up({ button: "right" });
  const menu = page.locator(".ctx-menu");
  await expect(menu).toBeVisible();

  // hover「添加节点」展开分组子菜单 → 点「脚本」
  await menu.locator(".ctx-item", { hasText: "添加节点" }).hover();
  const sub = menu.locator(".ctx-sub");
  await expect(sub).toBeVisible();
  await sub.locator(".ctx-item", { hasText: "脚本" }).click();
  await expect(page.locator(".vue-flow__node")).toHaveCount(4);
  await expect(page.locator(".ctx-menu")).toHaveCount(0);

  // 复制新节点（单击选中即可）→ 空白处右键粘贴
  await page.locator(".vue-flow__node").nth(3).click();
  await page.keyboard.press("ControlOrMeta+c");
  const spot2 = await blankSpot(page);
  await page.mouse.move(spot2.x, spot2.y);
  await page.mouse.down({ button: "right" });
  await page.mouse.up({ button: "right" });
  await page.locator(".ctx-item", { hasText: "粘贴" }).click();
  await expect(page.locator(".vue-flow__node")).toHaveCount(5);
});

test("右键拖拽：节点上拖出连线，空白处拖动平移画布", async ({ page }) => {
  const name = uniq("e2e-右键拖拽");
  const wf = await seedWorkflow(name, "return 1;");
  await page.goto(`/workflows/${wf.id}`);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await expect(page.locator(".vue-flow__edge")).toHaveCount(2);

  // 用空白菜单加一个孤立节点作连线目标（服务端校验禁止无入边节点，不能走 RPC 种子）
  const spot0 = await blankSpot(page);
  await page.mouse.move(spot0.x, spot0.y);
  await page.mouse.down({ button: "right" });
  await page.mouse.up({ button: "right" });
  const menu = page.locator(".ctx-menu");
  await expect(menu).toBeVisible();
  await menu.locator(".ctx-item", { hasText: "添加节点" }).hover();
  await menu.locator(".ctx-sub .ctx-item", { hasText: "脚本" }).click();
  await expect(page.locator(".vue-flow__node")).toHaveCount(4);
  const iso = page.locator('.vue-flow__node[data-id="script_1"]');

  // 从 start 按住右键拖到孤立节点 → 拖拽连线模式，落点成边
  const src = (await page.locator('.vue-flow__node[data-id="s"]').boundingBox())!;
  const dst = (await iso.boundingBox())!;
  await page.mouse.move(src.x + src.width / 2, src.y + src.height / 2);
  await page.mouse.down({ button: "right" });
  await page.mouse.move(dst.x + dst.width / 2, dst.y + dst.height / 2, { steps: 15 });
  await page.mouse.up({ button: "right" });
  await expect(page.locator(".vue-flow__edge")).toHaveCount(3);

  // 空白处按住右键拖动 → 平移视口（transform 变化），原地语义不弹菜单
  const vp = page.locator(".vue-flow__transformationpane");
  const before = await vp.evaluate((el) => getComputedStyle(el).transform);
  const spot = await blankSpot(page);
  await page.mouse.move(spot.x, spot.y);
  await page.mouse.down({ button: "right" });
  await page.mouse.move(spot.x + 90, spot.y + 60, { steps: 10 });
  await page.mouse.up({ button: "right" });
  const after = await vp.evaluate((el) => getComputedStyle(el).transform);
  expect(after).not.toBe(before);
  await expect(page.locator(".ctx-menu")).toHaveCount(0);
});

test("编辑器：助手在画布与 Raw JSON 间保留未发送的提问",async({page})=>{
  const wf=await seedWorkflow(uniq("e2e-助手"),"return 1;");
  await page.goto('/workflows/'+wf.id);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await page.locator(".vue-flow__node").nth(1).click();
  const toggle=page.getByRole("button",{name:"AI 助手"});
  await toggle.click();
  const panel=page.locator(".chat-pane");
  await expect(panel).toContainText("画布 · n");
  await panel.getByRole("button",{name:"检查可能失败的步骤"}).click();
  await expect(panel.getByRole("button",{name:"发送"})).toBeDisabled();
  await page.getByRole("button",{name:"Raw JSON"}).click();
  await expect(page.locator(".json-pane .monaco-editor")).toBeVisible();
  await expect(panel).toContainText("JSON 草稿");
  await panel.getByTitle("关闭助手").click();
  await expect(panel).toBeHidden();
  await toggle.click();
  await expect(panel.locator("textarea")).toHaveValue("检查可能失败的步骤");
});

test("编辑器可用键盘调整节点面板并显示运行目标版本",async({page})=>{
  const wf = await seedWorkflow(uniq("版本提示"),"return 1;");
  await page.goto(`/workflows/${wf.id}`);
  await expect(page.locator('.editor-actions button[aria-label="运行"]')).toContainText("v1");
  const handle=page.getByRole("separator",{name:/节点面板/});
  await handle.press("ArrowRight");
  expect(await page.evaluate(()=>localStorage.getItem("flow.palette-w"))).toBe("264");
  await handle.press("Enter");
  expect(await page.evaluate(()=>localStorage.getItem("flow.palette-w"))).toBe("240");
});

test("窄屏编辑器保留发布与运行，次要工具可展开", async ({page}) => {
  const wf = await seedWorkflow(uniq("窄屏工具"), "return 1;");
  await page.setViewportSize({width:375,height:812});
  await page.goto(`/workflows/${wf.id}`);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await expect(page.locator(".editor-actions button[aria-label='运行']")).toBeInViewport();
  await expect(page.getByRole("button", { name: "自动布局" })).toBeHidden();
  await page.getByRole("button", { name: "更多", exact: true }).click();
  await expect(page.getByRole("button", { name: "自动布局" })).toBeInViewport();
});

test("本地暂存允许恢复未完成的 JSON，明确保存后清除", async ({ page }) => {
  const wf = await seedWorkflow(uniq("e2e-恢复"), "return 1;");
  await page.goto("/workflows/" + wf.id);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  expect(
    await page.evaluate(() =>
      performance.getEntriesByType("resource").some((r) => r.name.includes("/src/monaco.ts")),
    ),
  ).toBe(false);
  await page.getByRole("button", { name: "Raw JSON" }).click();
  const code = page.locator(".json-pane .monaco-editor");
  await code.click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.insertText('{"nodes":');
  await expect(page.getByText("本地已暂存")).toBeVisible();
  page.once("dialog", (dialog) => dialog.accept());
  await page.reload();
  await page.getByRole("button", { name: "恢复到 JSON" }).click();
  await expect(page.locator(".json-pane [role=alert]")).toBeVisible();
  await expect(page.getByRole("button", { name: "试运行", exact: true })).toBeDisabled();
  await code.click();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.press("Backspace");
  await page.keyboard.insertText(
    JSON.stringify({
      nodes: [
        { id: "s", type: "start", name: "recovered" },
        { id: "e", type: "end" },
      ],
      edges: [{ from: "s", to: "e" }],
    }),
  );
  await page.getByRole("button", { name: "保存", exact: true }).click();
  await expect(page.locator(".toast-success")).toContainText("已保存");
  await page.reload();
  await expect(page.locator(".vue-flow__node")).toHaveCount(2);
  await expect(page.getByRole("button", { name: "恢复到 JSON" })).toHaveCount(0);
});

test("画布草稿仅恢复到编辑区，不覆盖服务端版本", async ({ page }) => {
  const wf = await seedWorkflow(uniq("e2e-画布恢复"), "return 1;");
  await page.goto("/workflows/" + wf.id);
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await page.locator(".vue-flow__node").nth(1).click();
  await page.keyboard.press("Delete");
  await expect(page.locator(".vue-flow__node")).toHaveCount(2);
  await expect(page.getByText("本地已暂存")).toBeVisible();
  page.once("dialog", (dialog) => dialog.accept());
  await page.reload();
  await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  await page.getByRole("button", { name: "恢复到 JSON" }).click();
  await expect(page.locator(".raw-toolbar").last()).toContainText("2 个节点");
  const stored = await rpc<{ version: number; definition: { nodes: unknown[] } }>(
    "workflow.get.view",
    { workflow_id: wf.id },
  );
  expect(stored.version).toBe(1);
  expect(stored.definition.nodes).toHaveLength(3);
});
