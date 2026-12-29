'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { pack, plan } = require('./build-desktop-browsers.cjs');
const { resolveBrowsers, treeDigest } = require('../custom-nodes/playwright/runtime/desktop.cjs');

test('only build native profiles', () => {
  const native = process.platform + '-' + process.arch;
  assert.deepEqual(plan(native, 'standard'), ['chromium']);
  assert.deepEqual(plan(native, 'full'), ['chromium', 'firefox', 'webkit']);
  assert.throws(() => plan('wrong-arch', 'standard'), /native/);
  assert.throws(() => plan(native, 'typo'), /PROFILE/);
});

test('offline archive round trip, version isolation and tamper checks', t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'Flow 测试 '));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const runtime = path.join(dir, 'runtime');
  const pkg = path.join(runtime, 'node_modules/playwright');
  const cache = path.join(dir, 'cache');
  const source = path.join(dir, 'source');
  fs.mkdirSync(pkg, { recursive: true });
  fs.writeFileSync(path.join(pkg, 'package.json'), '{"version":"test"}');
  fs.mkdirSync(source);
  const file = path.join(source, 'browser');
  fs.writeFileSync(file, 'v1', { mode: 0o755 });
  if (process.platform !== 'win32') fs.symlinkSync('browser', path.join(source, 'link'));
  const build = () => pack(dir, source, { browsers: ['chromium'] });
  build();
  const resolve = () => resolveBrowsers(runtime, 'chromium', cache);
  assert.throws(() => resolveBrowsers(runtime, 'webkit', cache), /Full/);
  const first = resolve();
  fs.writeFileSync(path.join(first, 'DEPENDENCIES_VALIDATED'), '');
  fs.mkdirSync(path.join(first, 'locales'));
  assert.equal(resolve(), first);
  const extra = path.join(first, 'locales', 'extra');
  fs.writeFileSync(extra, 'unexpected');
  assert.throws(resolve, /校验失败/);
  fs.unlinkSync(extra);
  assert.equal(treeDigest(first), treeDigest(source));
  fs.writeFileSync(path.join(first, 'browser'), 'xx');
  assert.throws(resolve, /校验失败/);
  fs.writeFileSync(file, 'v2');
  build();
  const second = resolve();
  assert.notEqual(first, second);
  fs.rmSync(second, { recursive: true });
  fs.appendFileSync(path.join(dir, 'browsers.tar.gz'), 'broken');
  assert.throws(resolve, /归档损坏/);
  if (process.platform !== 'win32') {
    fs.symlinkSync('../runtime', path.join(source, 'escape'));
    assert.throws(build, /External browser link/);
  }
});
