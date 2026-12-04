#!/bin/sh
# Build and package the V2 Journal product and its execution tools.
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DIST="$ROOT/dist/journal"
cd "$ROOT"
BINS="flow-journal-server flow-executor flow-harness-node flow-llm-node flow-agent flow-cli flow-journal-tool flow-journal-bench flow-journal-dev"
mkdir -p "$DIST/bin"
for bin in $BINS; do
  set -- "$@" --bin "$bin"
done
"$ROOT/scripts/release.sh" cargo build --release --locked \
  -p flow-rpc -p flow-node-runtime -p flow-harness-node -p flow-llm-node \
  -p flow-agent -p flow-cli -p flow-journal -p flow-backend "$@"
for bin in $BINS; do
  cp "$ROOT/target/release/$bin" "$DIST/bin/$bin"
done
# Ship manifests and their relative entry points as complete installable custom-node packages.
for spec in "harness-agent:harness:flow-harness-node" "llm:llm:flow-llm-node"; do
  id=${spec%%:*}
  rest=${spec#*:}
  source=${rest%%:*}
  binary=${rest#*:}
  mkdir -p "$DIST/custom-nodes/$id/bin"
  cp "$ROOT/custom-nodes/$source/node/custom-node.toml" "$DIST/custom-nodes/$id/custom-node.toml"
  cp "$ROOT/target/release/$binary" "$DIST/custom-nodes/$id/bin/$binary"
done
cat > "$DIST/run-server.sh" <<'EOF'
#!/bin/sh
set -eu
DIR="$(cd "$(dirname "$0")" && pwd)"
: "${FLOW_JOURNAL_TOKEN:?FLOW_JOURNAL_TOKEN is required (at least 32 bytes)}"
export FLOW_DATA_DIR="${FLOW_DATA_DIR:-$DIR/secrets}"
export FLOW_JOURNAL_DATA_DIR="${FLOW_JOURNAL_DATA_DIR:-$DIR/journal}"
export FLOW_JOURNAL_ADDR="${FLOW_JOURNAL_ADDR:-127.0.0.1:9802}"
export FLOW_JOURNAL_HTTP_ADDR="${FLOW_JOURNAL_HTTP_ADDR:-127.0.0.1:9803}"
exec "$DIR/bin/flow-journal-server" "$@"
EOF
chmod +x "$DIST/run-server.sh"
echo "built: $DIST/bin/ ($BINS)"
echo "entry: $DIST/run-server.sh"
