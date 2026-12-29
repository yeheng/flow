'use strict';

// Copied only into the desktop runtime. Its manifest is part of the reviewed
// node identity. Keep the large archive outside the catalog's recursive scan.
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { createHash } = require('node:crypto');
const { execFileSync } = require('node:child_process');

function digest(file, buf = Buffer.allocUnsafe(512 * 1024)) {
  const hash = createHash('sha256');
  const fd = fs.openSync(file, 'r');
  try {
    let n;
    while ((n = fs.readSync(fd, buf, 0, buf.length, null))) hash.update(buf.subarray(0, n));
    return hash.digest('hex');
  } finally {
    fs.closeSync(fd);
  }
}

// Include every file (including extra libraries), relative link and executable
// bit. Never descend through symlinks. Ignore mtimes and platform umasks.
function treeDigest(root) {
  const hash = createHash('sha256');
  const buf = Buffer.allocUnsafe(512 * 1024);
  function visit(rel) {
    const file = path.join(root, rel);
    const stat = fs.lstatSync(file);
    if (stat.isDirectory()) {
      // Chromium may create empty locales directories. File paths already bind parents.
      for (const name of fs.readdirSync(file).sort()) visit(path.join(rel, name));
    } else if (stat.isFile()) {
      // Playwright refreshes this empty host-specific marker on launch.
      if (path.basename(rel) === 'DEPENDENCIES_VALIDATED' && !stat.size) return;
      hash.update(JSON.stringify([rel, 'file', !!(stat.mode & 0o100), digest(file, buf)]));
    } else if (stat.isSymbolicLink()) {
      const link = fs.readlinkSync(file);
      const dest = path.relative(root, path.resolve(path.dirname(file), link));
      if (path.isAbsolute(link) || path.isAbsolute(dest) || dest.split(path.sep)[0] === '..')
        throw new Error('External browser link: ' + rel);
      hash.update(JSON.stringify([rel, 'link', link]));
    } else throw new Error('Invalid browser entry: ' + rel);
  }
  if (!fs.lstatSync(root).isDirectory()) throw new Error('Invalid browser directory');
  visit('');
  return hash.digest('hex');
}

function tar(mode, archive, cwd) {
  const tool = process.platform === 'win32'
    ? path.join(process.env.SystemRoot, 'System32', 'tar.exe') : '/usr/bin/tar';
  // Windows tar can lose Unicode paths in argv. Let Node open both paths
  // and pass only ASCII options plus an inherited binary file handle.
  const create = mode === 'create';
  const fd = fs.openSync(archive, create ? 'w' : 'r');
  try {
    execFileSync(tool, create ? ['-czf', '-', '.'] : ['-xzf', '-'], {
      cwd, windowsHide: true, env: { ...process.env, COPYFILE_DISABLE: '1' },
      stdio: create ? ['ignore', fd, 'pipe'] : [fd, 'ignore', 'pipe'],
    });
  } finally {
    fs.closeSync(fd);
  }
}

function resolveBrowsers(runtime, browser, cache) {
  const home = process.env.FLOW_HOME;
  cache ??= path.join(home && path.isAbsolute(home) ? home : path.join(os.homedir(), '.flow'), 'browsers');
  const meta = JSON.parse(fs.readFileSync(path.join(runtime, 'runtime-manifest.json'), 'utf8'));
  if (meta.schema !== 1 || meta.platform !== process.platform || meta.arch !== process.arch ||
      meta.playwright !== require(path.join(runtime, 'node_modules/playwright/package.json')).version ||
      !/^[a-f0-9]{64}$/.test(meta.tree)) throw new Error('Flow 浏览器版本或平台不匹配');
  if (!meta.browsers.includes(browser)) throw new Error(browser + ' 需要 Flow Full 完整版');
  const dir = path.join(cache, meta.tree);
  const verify = file => {
    if (treeDigest(file) !== meta.tree) throw new Error('浏览器文件校验失败，请移除缓存后重试：' + file);
  };
  if (fs.existsSync(dir)) {
    verify(dir);
    return dir;
  }

  const archive = path.join(runtime, '..', 'browsers.tar.gz');
  if (digest(archive) !== meta.archive) throw new Error('浏览器归档损坏，请重新安装 Flow');
  fs.mkdirSync(cache, { recursive: true, mode: 0o700 });
  const tmp = fs.mkdtempSync(path.join(cache, '.extract-'));
  try {
    tar('extract', archive, tmp);
    verify(tmp);
    try {
      fs.renameSync(tmp, dir);
    } catch (error) {
      // A concurrent first launch may have published the same immutable tree.
      if (!fs.existsSync(dir)) throw error;
      verify(dir);
    }
    return dir;
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// Avoid the native recursive cpSync path on Windows. Walk the verified tree
// without following links and never share writable files with the cache.
function copySessionEntry(src, dst) {
  const stat = fs.lstatSync(src);
  if (stat.isDirectory()) {
    fs.mkdirSync(dst);
    for (const name of fs.readdirSync(src)) {
      copySessionEntry(path.join(src, name), path.join(dst, name));
    }
  } else if (stat.isFile()) {
    const flags = process.platform === 'linux' ? fs.constants.COPYFILE_FICLONE : 0;
    fs.copyFileSync(src, dst, flags);
  } else if (stat.isSymbolicLink()) {
    fs.symlinkSync(fs.readlinkSync(src), dst);
  } else throw new Error('Invalid browser entry: ' + src);
}

// Windows Chromium and Linux Firefox can write next to their executables.
// Copy only the selected engine, keeping the verified tree immutable.
function privateBrowser(dir, browser, headless = true) {
  const entries = fs.readdirSync(dir);
  const engine = browser === 'chromium' && headless ? 'chromium_headless_shell' : browser;
  const engines = entries.filter(name => name.startsWith(engine + '-') ||
    (name.startsWith(engine + '_') && name.includes('_special-')));
  if (engines.length !== 1) throw new Error('缺少唯一的浏览器目录：' + engine);
  // Linux MiniBrowser's launcher splits its own pathname on whitespace.
  // Only relocate its disposable copy, leaving FLOW_HOME and the verified tree intact.
  let parent = path.dirname(dir);
  if (process.platform === 'linux' && browser === 'webkit' && /\s/.test(parent)) {
    parent = /\s/.test(os.tmpdir()) ? '/tmp' : os.tmpdir();
  }
  const tmp = fs.mkdtempSync(path.join(parent, '.session-'));
  const cleanup = () => fs.rmSync(tmp, { recursive: true, force: true, maxRetries: 3 });
  try {
    const helpers = entries.filter(name => name.startsWith('ffmpeg-') || name.startsWith('winldd-'));
    for (const name of [...engines, ...helpers]) {
      copySessionEntry(path.join(dir, name), path.join(tmp, name));
    }
    process.once('exit', cleanup);
    return tmp;
  } catch (error) {
    cleanup();
    throw error;
  }
}

module.exports = { digest, treeDigest, tar, resolveBrowsers, privateBrowser };
