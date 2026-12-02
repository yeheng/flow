#!/bin/sh
# Build the standalone server and the sibling binaries loaded by its executor.
set -eu
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
cargo build --locked -p flow-rpc --bin flow-journal-server \
  -p flow-node-runtime --bin flow-executor \
  -p flow-harness-node --bin flow-harness-node \
  -p flow-llm-node --bin flow-llm-node "$@"
echo "Server and custom-node binaries ready in target/debug (or the selected Cargo profile)."
