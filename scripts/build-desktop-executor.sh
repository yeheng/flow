#!/bin/sh
# 桌面开发前置：构建 flow-cli、flow-executor 与随包内置的自定义节点（harness、llm、playwright），
# 放到 Tauri externalBin 约定位置（web/src-tauri/bin/<name>-<target-triple>）。
# 安装后必须同目录：内置节点的自动授权只看执行文件的兄弟目录
# （flow-custom-node-catalog 的 BUNDLED_ROUTES / bundled_identity）。
# tauri dev/build 都需要。
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# tauri build 的 beforeBuildCommand 带目标三元组（交叉编译时与宿主不同）：
# 显式参数 > TAURI_ENV_TARGET_TRIPLE > 宿主三元组。
TARGET="${1:-${TAURI_ENV_TARGET_TRIPLE:-$(rustc -vV | sed -n 's/^host: //p')}}"
case "$TARGET" in
  *-windows-*) EXT=.exe ;;
  *) EXT= ;;
esac
cd "$ROOT"
cargo build --locked --release --target "$TARGET" \
  -p flow-cli -p flow-node-runtime -p flow-harness-node -p flow-llm-node -p flow-playwright-node \
  --bin flow-cli --bin flow-executor --bin flow-harness-node --bin flow-llm-node --bin flow-playwright-node
mkdir -p "$ROOT/web/src-tauri/bin"
for bin in flow-cli flow-executor flow-harness-node flow-llm-node flow-playwright-node; do
  BIN="${CARGO_TARGET_DIR:-target}/$TARGET/release/$bin$EXT"
  if [ "$EXT" = .exe ] && [ "$(head -c 2 "$BIN")" != MZ ]; then
    echo "$bin is not a PE executable: $BIN" >&2
    exit 1
  fi
  OUT="$ROOT/web/src-tauri/bin/$bin-$TARGET$EXT"
  cp "$BIN" "$OUT"
  echo "externalBin ready: $OUT"
done
node scripts/build-desktop-playwright.cjs "$TARGET"
