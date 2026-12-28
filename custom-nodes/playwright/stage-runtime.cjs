'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { execSync } = require('node:child_process');

module.exports = function stageRuntime(runtime) {
  fs.mkdirSync(runtime, { recursive: true });
  for (const file of ['package.json', 'package-lock.json', 'wrapper.js']) {
    fs.copyFileSync(path.join(__dirname, 'runtime', file), path.join(runtime, file));
  }
  // Flow rejects symlinks, including npm's usual node_modules/.bin links.
  execSync('npm ci --ignore-scripts --no-bin-links --no-audit --no-fund', { cwd: runtime, stdio: ['ignore', 2, 2] });
};
