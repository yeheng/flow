#!/bin/sh
# Install complete bundled custom-node packages; existing installations are left untouched.
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PROFILE="${1:-debug}"
FLOW_INSTALL_HOME="${FLOW_HOME:-$HOME/.flow}"
DEFAULT_NODE_ROOT="$FLOW_INSTALL_HOME/custom-nodes"
if [ ! -e "$DEFAULT_NODE_ROOT" ] && [ -d "$FLOW_INSTALL_HOME/plugins" ]; then
  DEFAULT_NODE_ROOT="$FLOW_INSTALL_HOME/plugins"
fi
NODE_ROOT="${FLOW_CUSTOM_NODES_DIR:-${FLOW_PLUGINS_DIR:-$DEFAULT_NODE_ROOT}}"
for spec in "harness-agent:harness:flow-harness-node" "llm:llm:flow-llm-node" "playwright:playwright:flow-playwright-node"; do
  id=${spec%%:*}
  rest=${spec#*:}
  source=${rest%%:*}
  binary=${rest#*:}
  test -f "$ROOT/target/$PROFILE/$binary" || { echo "Missing $binary; build the custom-node binaries from the Flow root: cargo build -p flow-harness-node -p flow-llm-node -p flow-playwright-node (add --release for release)" >&2; exit 1; }
  test ! -e "$NODE_ROOT/$id" || { echo "Already installed: $NODE_ROOT/$id; use flow-cli journal custom-nodes install --replace to replace it" >&2; exit 1; }
done
mkdir -p "$NODE_ROOT"
for spec in "harness-agent:harness:flow-harness-node" "llm:llm:flow-llm-node" "playwright:playwright:flow-playwright-node"; do
  id=${spec%%:*}
  rest=${spec#*:}
  source=${rest%%:*}
  binary=${rest#*:}
  stage=$(mktemp -d "$NODE_ROOT/.install-$id.XXXXXX")
  mkdir -p "$stage/bin"
  cp "$ROOT/custom-nodes/$source/node/custom-node.toml" "$stage/custom-node.toml"
  cp "$ROOT/target/$PROFILE/$binary" "$stage/bin/$binary"
  if [ "$id" = playwright ]; then
    # 旧版直接安装仍保留 PATH 解析，使用与独立安装包相同的依赖锁。
    mkdir -p "$stage/runtime"
    runtime="$ROOT/custom-nodes/playwright/runtime"
    cp "$runtime/wrapper.js" "$runtime/package.json" "$runtime/package-lock.json" "$stage/runtime/"
  fi
  mv "$stage" "$NODE_ROOT/$id"
  echo "Installed: $NODE_ROOT/$id"
done
if [ -d "$NODE_ROOT/playwright/runtime" ] && [ ! -d "$NODE_ROOT/playwright/runtime/node_modules/playwright" ]; then
  echo "Playwright runtime dependencies missing. To finish setup:"
  echo "  cd \"$NODE_ROOT/playwright/runtime\" && npm ci --ignore-scripts --no-bin-links && node node_modules/playwright/cli.js install chromium"
  echo "  ../bin/flow-playwright-node --check"
fi
