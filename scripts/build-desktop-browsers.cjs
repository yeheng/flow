'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const helper = '../custom-nodes/playwright/runtime/desktop.cjs';
const { digest, treeDigest, tar } = require(helper);

function plan(platform, profile) {
  // Node distribution names use win-x64, process.platform reports win32.
  if (platform.replace(/^win-/, 'win32-') !== process.platform + '-' + process.arch)
    throw new Error('Playwright requires a native runner for ' + platform);
  if (profile === 'standard') return ['chromium'];
  if (profile === 'full') return ['chromium', 'firefox', 'webkit'];
  throw new Error('Unknown FLOW_BROWSER_PROFILE: ' + profile);
}

function pack(resources, dir, info) {
  const runtime = path.join(resources, 'runtime');
  const archive = path.join(resources, 'browsers.tar.gz');
  const tree = treeDigest(dir);
  tar('create', archive, dir);
  const manifest = {
    schema: 1, platform: process.platform, arch: process.arch, ...info,
    playwright: require(path.join(runtime, 'node_modules/playwright/package.json')).version,
    entries: fs.readdirSync(dir).sort(), tree, archive: digest(archive),
  };
  fs.copyFileSync(require.resolve(helper), path.join(runtime, 'desktop.cjs'));
  fs.writeFileSync(path.join(runtime, 'runtime-manifest.json'), JSON.stringify(manifest, null, 2));
}

function build(resources, platform, node, target) {
  const profile = process.env.FLOW_BROWSER_PROFILE || 'standard';
  const browsers = plan(platform, profile);
  const runtime = path.join(resources, 'runtime');
  const key = digest(path.join(runtime, 'package-lock.json'));
  const dir = path.resolve(process.env.CARGO_TARGET_DIR || 'target', 'playwright-cache', target, profile, key);
  const cli = path.join(runtime, 'node_modules/playwright/cli.js');
  execFileSync(process.execPath, [cli, 'install', ...browsers], {
    stdio: 'inherit',
    env: { ...process.env, PLAYWRIGHT_BROWSERS_PATH: dir },
  });
  // Playwright stores absolute build-machine paths in .links.
  fs.rmSync(path.join(dir, '.links'), { recursive: true, force: true });
  // A successful check on the runner says nothing about the user's OS.
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.isDirectory())
      fs.rmSync(path.join(dir, entry.name, 'DEPENDENCIES_VALIDATED'), { force: true });
  }
  pack(resources, dir, { profile, browsers, target, node });
}

module.exports = { plan, pack, build };
