#!/bin/sh
# 桌面开发前置：构建 flow-executor 并放到 Tauri externalBin 约定位置
# （web/src-tauri/bin/flow-executor-<target-triple>）。tauri dev/build 都需要。
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${1:-$(rustc -vV | sed -n 's/^host: //p')}"
case "$TARGET" in
  *-windows-*) EXT=.exe ;;
  *) EXT= ;;
esac
cd "$ROOT"
cargo build --locked --release -p flow-node-runtime --bin flow-executor --target "$TARGET"
BIN="${CARGO_TARGET_DIR:-target}/$TARGET/release/flow-executor$EXT"
if [ "$EXT" = .exe ] && [ "$(head -c 2 "$BIN")" != MZ ]; then
    echo "Windows executor is not a PE executable: $BIN" >&2
    exit 1
fi
OUT="$ROOT/web/src-tauri/bin/flow-executor-$TARGET$EXT"
mkdir -p "$ROOT/web/src-tauri/bin"
cp "$BIN" "$OUT"
echo "externalBin ready: $OUT"
