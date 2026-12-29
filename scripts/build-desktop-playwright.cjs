'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const { execFileSync } = require('node:child_process');
const stageRuntime = require('../custom-nodes/playwright/stage-runtime.cjs');

// Use the target's standalone Node distribution, not a host binary linked to Homebrew.
const version = 'v22.23.4';
const targets = {
  'aarch64-apple-darwin': ['darwin-arm64', 'c9e1dbc748b33ed2d14f42445191ecaf14c56259c7a9a26d0042c49ec2b66428'],
  'x86_64-apple-darwin': ['darwin-x64', 'efcc2b0db6f94bf53eddb038fe2b370277a042bd29e4f19b8f8e23598795b819'],
  'x86_64-unknown-linux-gnu': ['linux-x64', 'b8492284c76a54baf58d61668dd0e41ee0fc98adabf9503d30f05d08f55b4406'],
  'aarch64-unknown-linux-gnu': ['linux-arm64', 'f7a1e486dbc8b286847815b477d4fb5e9fb963ed4489c3e1588853d685f589f9'],
  'x86_64-pc-windows-msvc': ['win-x64', 'cbc74b5e0982c9dbb41525fd8fb5dcd32fbee237863f7829072f4639a1ce5f20'],
  'aarch64-pc-windows-msvc': ['win-arm64', 'a8b8cd79cbbb3062435f449591d98dd63730bbbf30ce2d7cc3a6376c236cb111'],
};
const target = process.argv[2];
if (!Object.hasOwn(targets, target)) throw new Error('没有对应的 Node.js 桌面发行包：' + target);
const [platform, digest] = targets[target];
const windows = platform.startsWith('win-');
const folder = 'node-' + version + '-' + platform;
const name = folder + (windows ? '.zip' : '.tar.gz');
const cache = path.resolve(process.env.CARGO_TARGET_DIR || 'target', 'node-dist');
const archive = path.join(cache, name);
fs.mkdirSync(cache, { recursive: true });
const valid = file => fs.existsSync(file) && createHash('sha256').update(fs.readFileSync(file)).digest('hex') === digest;
if (!valid(archive)) {
  const tmp = archive + '.' + process.pid;
  execFileSync('curl', ['-fSL', '--retry', '3', '-o', tmp, 'https://nodejs.org/dist/' + version + '/' + name], { stdio: 'inherit' });
  if (!valid(tmp)) throw new Error('Node.js SHA-256 校验失败：' + name);
  fs.renameSync(tmp, archive);
}
const tar = process.platform === 'win32' ? path.join(process.env.SystemRoot, 'System32', 'tar.exe') : 'tar';
const binary = windows ? 'node.exe' : 'bin/node';
execFileSync(tar, ['-xf', archive, '-C', cache, folder + '/' + binary, folder + '/LICENSE']);
const bin = path.resolve(__dirname, '../web/src-tauri/bin');
const resources = path.join(bin, 'playwright');
stageRuntime(path.join(resources, 'runtime'));
fs.copyFileSync(path.join(cache, folder, 'LICENSE'), path.join(resources, 'NODE-LICENSE.txt'));
fs.copyFileSync(path.join(cache, folder, binary), path.join(bin, 'flow-playwright-js-' + target + (windows ? '.exe' : '')));
require('./build-desktop-browsers.cjs').build(resources, platform, version, target);
