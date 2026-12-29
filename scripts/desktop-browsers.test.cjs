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
  const dist = native.replace(/^win32-/, 'win-');
  assert.deepEqual(plan(dist, 'standard'), ['chromium']);
  assert.throws(() => plan('win-' + (process.arch === 'x64' ? 'arm64' : 'x64'), 'standard'), /native/);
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

test('Linux browser writes stay in a disposable session, including concurrent launches',
  { skip: process.platform !== 'linux' }, t => {
    const cache = fs.mkdtempSync(path.join(os.tmpdir(), 'flow-cache-'));
    t.after(() => fs.rmSync(cache, { recursive: true, force: true }));
    const dir = path.join(cache, 'verified');
    for (const name of ['firefox-1', 'webkit-2', 'ffmpeg-3']) {
      fs.mkdirSync(path.join(dir, name), { recursive: true });
      fs.writeFileSync(path.join(dir, name, 'bin'), 'data', { mode: 0o755 });
    }
    fs.symlinkSync('bin', path.join(dir, 'firefox-1', 'link'));
    const before = treeDigest(dir);
    const helper = require.resolve('../custom-nodes/playwright/runtime/desktop.cjs');
    require('node:child_process').execFileSync(process.execPath, ['-e', `
      const { privateBrowser } = require(process.argv[1]);
      const a = privateBrowser(process.argv[2], 'firefox');
      const b = privateBrowser(process.argv[2], 'firefox');
      const fs = require('node:fs');
      require('node:assert/strict').equal(fs.readlinkSync(a + '/firefox-1/link'), 'bin');
      fs.writeFileSync(a + '/firefox-1/bin', 'changed');
      fs.accessSync(b + '/ffmpeg-3/bin', fs.constants.X_OK);
      require('node:assert/strict').equal(fs.readFileSync(b + '/firefox-1/bin', 'utf8'), 'data');
    `, helper, dir]);
    assert.deepEqual(fs.readdirSync(cache), ['verified']);
    assert.equal(treeDigest(dir), before);
  });

test('Linux WebKit launcher receives a whitespace-free path even with a spaced TMPDIR',
  { skip: process.platform !== 'linux' }, t => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'Flow 离线 '));
    t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
    fs.mkdirSync(path.join(dir, 'webkit-2405'));
    const helper = require.resolve('../custom-nodes/playwright/runtime/desktop.cjs');
    const session = require('node:child_process').execFileSync(process.execPath, ['-e', `
      const tmp = require(process.argv[1]).privateBrowser(process.argv[2], 'webkit');
      require('node:fs').accessSync(tmp + '/webkit-2405');
      process.stdout.write(tmp);
    `, helper, dir], { env: { ...process.env, TMPDIR: dir }, encoding: 'utf8' });
    assert.doesNotMatch(session, /\s/);
    assert.equal(fs.existsSync(session), false);
  });

test('Chromium repeats headless and headed launches without mutating the verified Windows layout', t => {
  const cache = fs.mkdtempSync(path.join(os.tmpdir(), 'Flow 离线 '));
  t.after(() => fs.rmSync(cache, { recursive: true, force: true }));
  const dir = path.join(cache, 'verified');
  const shell = 'chromium_headless_shell-1259';
  const full = 'chromium-1259';
  for (const name of [shell, full, 'ffmpeg-1013', 'winldd-1007']) {
    fs.mkdirSync(path.join(dir, name), { recursive: true });
    fs.writeFileSync(path.join(dir, name, 'bin.exe'), 'original');
    fs.mkdirSync(path.join(dir, name, '资源 files'));
    fs.writeFileSync(path.join(dir, name, '资源 files', 'data.bin'), 'payload');
  }
  const before = treeDigest(dir);
  const helper = require.resolve('../custom-nodes/playwright/runtime/desktop.cjs');
  const fixture = path.join(cache, 'launch.cjs');
  fs.writeFileSync(fixture, `
    const [helper, dir, mode, expected] = process.argv.slice(2);
    const fs = require('node:fs');
    const path = require('node:path');
    const assert = require('node:assert/strict');
    fs.writeSync(2, 'creating private browser');
    const tmp = require(helper).privateBrowser(dir, 'chromium', mode === 'headless');
    fs.writeSync(2, ' checking private browser');
    assert.deepEqual(fs.readdirSync(tmp).sort(), [expected, 'ffmpeg-1013', 'winldd-1007']);
    for (const name of fs.readdirSync(tmp)) {
      const file = path.join(tmp, name, 'bin.exe');
      const data = path.join(tmp, name, '资源 files', 'data.bin');
      assert.equal(fs.readFileSync(data, 'utf8'), 'payload');
      fs.unlinkSync(data);
      assert.equal(fs.readFileSync(file, 'utf8'), 'original');
      fs.writeFileSync(file, 'modified');
      fs.writeFileSync(path.join(tmp, name, 'debug.log'), 'runtime output');
    }
    process.stdout.write(tmp);
  `);
  for (const mode of ['headless', 'headless', 'headed']) {
    const expected = mode === 'headless' ? shell : full;
    const child = require('node:child_process').spawnSync(process.execPath,
      [fixture, helper, dir, mode, expected], { encoding: 'utf8' });
    if (child.error) throw child.error;
    assert.equal(child.status, 0, JSON.stringify({ mode, status: child.status,
      signal: child.signal, stderr: child.stderr, stdout: child.stdout }));
    assert.equal(path.dirname(child.stdout), cache);
    assert.equal(fs.existsSync(child.stdout), false);
    assert.deepEqual(fs.readdirSync(cache).sort(), ['launch.cjs', 'verified']);
    assert.equal(treeDigest(dir), before);
  }
});
