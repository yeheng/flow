'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync, spawnSync } = require('node:child_process');

function setup() {
  const browser = process.argv[2] || 'chromium';
  if (process.argv.length > 3 || !['chromium', 'firefox', 'webkit'].includes(browser)) {
    throw new Error('用法：node setup.cjs [chromium|firefox|webkit]');
  }
  if (Number(process.versions.node.split('.')[0]) < 20) throw new Error('请安装 Node.js 20 或更高版本');
  const cache = process.env.PLAYWRIGHT_BROWSERS_PATH;
  if (cache && !path.isAbsolute(cache)) throw new Error('PLAYWRIGHT_BROWSERS_PATH 请使用绝对路径或取消设置');

  const pkg = path.join(__dirname, 'playwright');
  const windows = process.platform === 'win32';
  const executable = windows ? process.execPath.replaceAll('\\', '/') : process.execPath;
  const entry = 'bin/flow-playwright-node' + (windows ? '.exe' : '');
  const binary = path.join(pkg, entry);
  if (!fs.existsSync(binary)) throw new Error('缺少 ' + entry + '，请完整解压当前平台的节点包');
  if (!windows && !(fs.statSync(binary).mode & 0o100)) fs.chmodSync(binary, 0o755);
  const template = fs.readFileSync(path.join(__dirname, 'custom-node.template.toml'), 'utf8');
  const manifest = template.replace('entry = "bin/flow-playwright-node"', 'entry = "' + entry + '"')
    .replace('program = "node"', () => 'executable = ' + JSON.stringify(executable));
  const file = path.join(pkg, 'custom-node.toml');
  if (fs.existsSync(file)) {
    if (fs.readFileSync(file, 'utf8') !== manifest) throw new Error('已有清单与当前 Node 路径或模板不同，请在新目录解压后重新准备');
  } else fs.writeFileSync(file, manifest, { flag: 'wx' });

  console.log('正在准备 ' + browser + '，Node 路径为 ' + executable);
  const check = ['--check', browser];
  // A pre-provisioned cache may be read-only on a service account.
  const probe = spawnSync(binary, check, { cwd: pkg });
  if (probe.error) throw probe.error;
  if (probe.status !== 0) {
    execFileSync(process.execPath, ['runtime/node_modules/playwright/cli.js', 'install', browser], {
      cwd: pkg, stdio: 'inherit', env: { ...process.env, PLAYWRIGHT_SKIP_BROWSER_GC: '1' },
    });
    execFileSync(binary, check, { cwd: pkg, stdio: 'inherit' });
  }

  const example = path.join(__dirname, browser + '.workflow.json');
  const workflow = {
    name: 'Playwright 示例 · ' + browser,
    definition: {
      semantics: 2,
      permissions: { version: 1, mode: 'execute', allow: [
        { id: 'run-node', action: 'exec', executable, argv_exact: ['runtime/wrapper.js'], approval: 'auto' },
      ] },
      nodes: [
        { id: 'start', type: 'start' },
        { id: 'pw', type: 'playwright', name: '读取页面标题', params: {
          browser, script: "await page.setContent('<title>Flow OK</title>');\nreturn { title: await page.title() };",
        } },
        { id: 'end', type: 'end' },
      ],
      edges: [{ from: 'start', to: 'pw' }, { from: 'pw', to: 'end' }],
    },
  };
  const json = JSON.stringify(workflow, null, 2) + '\n';
  if (!fs.existsSync(example)) fs.writeFileSync(example, json, { flag: 'wx' });
  else if (fs.readFileSync(example, 'utf8') !== json) throw new Error('保留已有文件，请移走后重试：' + example);
  console.log('自检通过。在 Flow 设置 → 自定义节点与服务 → 安装节点包，选择以下目录并审核权限：\n' + pkg);
  console.log('启用后在工作流页导入并运行，pw 的 result.title 应为 Flow OK：\n' + example);
}

try {
  setup();
} catch (error) {
  console.error('Playwright 准备失败：' + error.message);
  process.exitCode = 1;
}
