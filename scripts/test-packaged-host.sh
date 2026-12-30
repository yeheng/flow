#!/usr/bin/env bash
# Run the desktop host integration suite next to the extracted Linux binaries.
# Keep the release payload unchanged. The test process needs a fresh Flow home.
set -euo pipefail
target=$1
bin=$(cd "$2" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cargo test --manifest-path web/src-tauri/Cargo.toml --locked --release --target "$target" \
  --bin flow-desktop --no-run --message-format=json-render-diagnostics > "$tmp/build.jsonl"
runner=$(node - "$tmp/build.jsonl" <<'JS'
const lines = require('node:fs').readFileSync(process.argv[2], 'utf8').trim().split('\n');
const tests = lines.map(line => JSON.parse(line)).filter(x =>
  x.reason === 'compiler-artifact' && x.target.name === 'flow-desktop' && x.profile.test && x.executable);
require('node:assert/strict').equal(tests.length, 1);
console.log(tests[0].executable);
JS
)
install -m 755 "$runner" "$bin/desktop-host-tests"
"$bin/desktop-host-tests" --list > "$tmp/tests"
grep -F 'tests::bundled_playwright_requires_review_and_runs_offline: test' "$tmp/tests"
mkdir -p "$tmp/home/.flow"
# The CLI roundtrip needs loopback, which is down inside an empty network namespace.
cli_test=tests::bundled_cli_shares_the_desktop_workspace_only_while_enabled
grep -F "$cli_test: test" "$tmp/tests"
HOME="$tmp/home" FLOW_HOME="$tmp/home/.flow" FLOW_EXECUTOR_BIN="$bin/flow-executor" \
  "$bin/desktop-host-tests" --ignored --exact "$cli_test"
sudo unshare --net --setgid "$(id -g)" --setuid "$(id -u)" \
  env HOME="$tmp/home" FLOW_HOME="$tmp/home/.flow" FLOW_EXECUTOR_BIN="$bin/flow-executor" \
    PLAYWRIGHT_BROWSERS_PATH="$tmp/no-external-browser" PLAYWRIGHT_DOWNLOAD_HOST=http://127.0.0.1:1 \
    xvfb-run -a "$bin/desktop-host-tests" --include-ignored --skip "$cli_test" --test-threads=1
