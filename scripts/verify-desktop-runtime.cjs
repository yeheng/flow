'use strict';
// Exercise the packaged interpreter and plugin, with no usable system Node
// or external Playwright cache. Linux CI also removes network access.
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { plan } = require('./build-desktop-browsers.cjs');
const bin = path.resolve(process.argv[2]);
const root = path.resolve(process.argv[3], 'playwright');
const suffix = process.platform === 'win32' ? '.exe' : '';
const exe = name => path.join(bin, name + suffix);
for (const name of ['flow-cli', 'flow-executor', 'flow-harness-node', 'flow-llm-node', 'flow-playwright-node', 'flow-playwright-js'])
  fs.accessSync(exe(name), fs.constants.X_OK);
assert.match(execFileSync(exe('flow-cli'), ['--help'], { encoding: 'utf8' }), /--desktop/);
const meta = require(path.join(root, 'runtime/runtime-manifest.json'));
const profile = process.env.FLOW_BROWSER_PROFILE || 'standard';
assert.deepEqual(meta.browsers, plan(process.platform + '-' + process.arch, profile));
assert.equal(meta.target, process.argv[4]);
assert.equal(execFileSync(exe('flow-playwright-js'), ['-v'], { encoding: 'utf8' }).trim(), meta.node);
const home = fs.mkdtempSync(path.join(os.tmpdir(), 'Flow 离线 '));
try {
  const env = {
    ...process.env, HOME: home, USERPROFILE: home, FLOW_HOME: path.join(home, '.flow'),
    PLAYWRIGHT_BROWSERS_PATH: path.join(home, 'external'),
    PLAYWRIGHT_DOWNLOAD_HOST: 'http://127.0.0.1:1',
  };
  delete env.PATH;
  delete env.Path;
  env.PATH = process.platform === 'win32' ? path.join(process.env.SystemRoot, 'System32') : '/usr/bin:/bin';
  // Re-check the cache after all engines have written their host markers.
  for (const browser of [...meta.browsers, 'chromium']) {
    execFileSync(exe('flow-playwright-node'), ['--check', browser], {
      cwd: home, env, stdio: 'inherit', timeout: 120000,
    });
  }
  assert.ok(fs.existsSync(path.join(home, '.flow/browsers', meta.tree)));
  assert.ok(!fs.existsSync(env.PLAYWRIGHT_BROWSERS_PATH));
  if (process.env.DISPLAY || process.platform !== 'linux') {
    const output = execFileSync(exe('flow-playwright-js'), ['runtime/wrapper.js'], {
      cwd: root, env, encoding: 'utf8', timeout: 120000,
      input: JSON.stringify({ headless: false, script: "await page.setContent('<title>Flow OK</title>'); return await page.title();" }),
    });
    assert.equal(JSON.parse(output.split('__FLOW_PW__').at(-1)).result, 'Flow OK');
  }
} finally {
  fs.rmSync(home, { recursive: true, force: true, maxRetries: 3 });
}
