// Build in a fresh directory. Never run npm inside the installed package.
'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const root = path.resolve(__dirname, '../..');
const target = process.argv[2]; // Release matrix cross-compiles macOS arm64.
const cargo = ['build', '--locked', '--release', '-p', 'flow-playwright-node'];
if (target) cargo.push('--target', target);
execFileSync('cargo', cargo, { cwd: root, stdio: 'inherit' });
const windows = target ? target.includes('-windows-') : process.platform === 'win32';
const bin = windows ? 'flow-playwright-node.exe' : 'flow-playwright-node';
const binary = path.resolve(root, process.env.CARGO_TARGET_DIR || 'target', target || '', 'release', bin);
const dist = path.join(root, 'dist');
fs.mkdirSync(dist, { recursive: true });
const out = fs.mkdtempSync(path.join(dist, 'Flow-Playwright-'));
const pkg = path.join(out, 'playwright');
const runtime = path.join(pkg, 'runtime');
fs.mkdirSync(path.join(pkg, 'bin'), { recursive: true });
fs.copyFileSync(binary, path.join(pkg, 'bin', bin));
require('./stage-runtime.cjs')(runtime);
fs.copyFileSync(path.join(__dirname, 'node/custom-node.toml'), path.join(out, 'custom-node.template.toml'));
for (const file of ['setup.cjs', 'README.md']) fs.copyFileSync(path.join(__dirname, file), path.join(out, file));
if (target) console.log(out);
else {
  const setup = path.join(out, 'setup.cjs');
  console.log('准备目录已创建。如需重试，请运行 node "' + setup + '"');
  require(setup);
}
