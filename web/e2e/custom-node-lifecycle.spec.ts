import { expect, test } from "@playwright/test";
import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { rpc } from "./helpers";
import { execFileSync } from "node:child_process";

test("设置页：安装常驻服务包，停止并卸载后撤下服务与页面", async ({ page }) => {
  const state = JSON.parse(readFileSync(path.join(tmpdir(), "flow-e2e-server.json"), "utf8")) as { dir: string };
  const id = "resident-install-test";
  const source = path.join(state.dir, "install-source");
  const repo = path.resolve(process.cwd(), "..");
  cpSync(path.join(repo, "web/e2e/fixtures/resident-echo"), source, { recursive: true });
  mkdirSync(path.join(source, "bin"), { recursive: true });
  cpSync(path.join(repo, "target/debug/examples/resident_echo"), path.join(source, "bin/resident_echo"));
  const manifest = readFileSync(path.join(source, "custom-node.toml"), "utf8").replace('id = "resident-echo"', `id = "${id}"`);
  writeFileSync(path.join(source, "custom-node.toml"), manifest);
  try {
    await page.goto("/settings");
    await page.getByRole("tab", { name: "自定义节点与服务", exact: true }).click();
    await page.getByRole("button", { name: "安装节点包" }).click();
    await page.getByLabel("宿主上的自定义节点包目录").fill(source);
    await page.getByRole("button", { name: "安装自定义节点", exact: true }).click();
    const row = page.getByRole("row").filter({ hasText: id });
    await expect(row).toContainText("已加载");
    await expect(row).toContainText("仅常驻服务");
    await expect(page.getByRole("region", { name: "已启用节点" })).not.toContainText(id);
    await expect(row.getByRole("button", { name: "审核权限" })).toHaveCount(0);
    expect(existsSync(path.join(state.dir, "custom-nodes", id, ".flow-install.json"))).toBe(true);
    await page.getByLabel("常驻服务包").selectOption(id);
    await page.getByRole("button", { name: "启动服务" }).click();
    await expect(row).toContainText("运行中");
    const running = await rpc<{ services: {plugin_id: string, instance: string}[] }>("services.list");
    const service = running.services.find(s => s.plugin_id === id)!;
    await expect(rpc("custom_nodes.install", { source, replace: true })).rejects.toThrow("-32012");
    await expect(rpc("custom_nodes.uninstall", { plugin_id: id })).rejects.toThrow("service running");
    await page.reload();
    await expect(row).toContainText("运行中");
    await row.getByRole("button", { name: "停止并卸载", exact: true }).click();
    await page.getByRole("dialog").getByRole("button", { name: "停止并卸载", exact: true }).click();
    await expect(row).toHaveCount(0);
    expect(existsSync(path.join(state.dir, "custom-nodes", id))).toBe(false);
    const services = await rpc<{ services: { plugin_id: string }[] }>("services.list");
    expect(services.services.some((s) => s.plugin_id === id)).toBe(false);
    await expect(rpc("services.call", { plugin_id: id, instance: service.instance, method: "echo", params: {} })).rejects.toThrow();
  } finally {
    await rpc("custom_nodes.uninstall", { plugin_id: id, stop_first: true }).catch(() => {});
    rmSync(source, { recursive: true, force: true });
  }
});

test("自定义节点从安装到零附加能力授权、导入和首次运行", async ({ page }) => {
  const { dir } = JSON.parse(readFileSync(path.join(tmpdir(), "flow-e2e-server.json"), "utf8"));
  const source = path.join(dir, "echo-source");
  const id = "echo-ui-test";
  const python = execFileSync("python3", ["-c", "import sys; print(sys.executable)"], {
    encoding: "utf8",
  }).trim();
  const fixture = path.resolve("../crates/custom-nodes/flow-custom-node-sdk/tests/fixtures/python");
  mkdirSync(source);
  cpSync(path.join(fixture, "node_rpc.py"), path.join(source, "node_rpc.py"));
  const script = readFileSync(path.join(fixture, "echo_node.py"), "utf8");
  writeFileSync(path.join(source, "echo"), script.replace("/usr/bin/env python3", python), {
    mode: 0o755,
  });
  writeFileSync(
    path.join(source, "custom-node.toml"),
    [
      "[custom_node]",
      'id = "echo-ui-test"',
      'name = "文字回显"',
      'entry = "echo"',
      'version = "1"',
      "protocol = 2",
      'node_types = ["echo-ui"]',
      "[methods]",
      'invoke = "node/invoke"',
      "[permissions]",
      "schema = 1",
      'required_features = ["master-permit-v1"]',
      "[[permissions.capabilities]]",
      'id = "optional-key"',
      'action = "secret"',
      'names = ["demo-key"]',
      "required = false",
    ].join("\n"),
  );
  try {
    await page.goto("/settings");
    await page.getByRole("tab", { name: "自定义节点与服务" }).click();
    await page.getByRole("button", { name: "安装节点包" }).click();
    await page.getByLabel("宿主上的自定义节点包目录").fill(source);
    await page.getByRole("button", { name: "安装自定义节点", exact: true }).click();
    const row = page.getByRole("row").filter({ hasText: id });
    await expect(row).toContainText("待授权");
    const enabled = page.getByRole("region", { name: "已启用节点" });
    await expect(enabled).not.toContainText("文字回显");
    const palette = await rpc<{ node_types: { type: string; label: string }[] }>("nodetypes.list");
    expect(palette.node_types.find(n => n.type === "echo-ui")?.label).toBe("文字回显");
    await row.getByRole("button", { name: "审核权限" }).click();
    const dialog = page.getByRole("dialog");
    await expect(dialog.getByRole("checkbox", { name: /optional-key/ })).not.toBeChecked();
    await dialog.getByRole("button", { name: "确认授权" }).click();
    await expect(row).toContainText("已授权");
    await expect(enabled).toContainText("文字回显");
    await row.getByRole("button", { name: "暂停" }).click();
    await page.getByRole("dialog").getByRole("button", { name: "暂停" }).click();
    await expect(row).toContainText("已暂停");
    await expect(enabled).not.toContainText("文字回显");
    await row.getByRole("button", { name: "恢复" }).click();
    await expect(enabled).toContainText("文字回显");
    await row.getByRole("button", { name: "检查调度" }).click();
    await expect(row).toContainText("本地已加载");
    await page.goto("/workflows");
    await page.locator(".page-header button", { hasText: "导入" }).click();
    await page.locator("input[type=file]").setInputFiles({
      name: "echo.json",
      mimeType: "application/json",
      buffer: Buffer.from(
        JSON.stringify({
          name: id,
          definition: {
            semantics: 2,
            permissions: { version: 1, mode: "execute", allow: [] },
            nodes: [
              { id: "s", type: "start" },
              { id: "n", type: "echo-ui", params: { text: "ok" } },
              { id: "e", type: "end" },
            ],
            edges: [
              { from: "s", to: "n" },
              { from: "n", to: "e" },
            ],
          },
        }),
      ),
    });
    await page.locator(".modal").getByRole("button", { name: "确定" }).click();
    await page.getByRole("button", { name: "运行", exact: true }).click();
    await expect(page.locator(".run-monitor .run-phase")).toHaveText("成功", { timeout: 15000 });
  } finally {
    await rpc("custom_nodes.uninstall", { plugin_id: id });
    rmSync(source, { recursive: true, force: true });
  }
});
