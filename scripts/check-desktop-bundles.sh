#!/usr/bin/env bash
set -euo pipefail
target="$1"
bundle="web/src-tauri/target/$target/release/bundle"
check_bundle() {
  node scripts/verify-desktop-runtime.cjs "$1" "$2" "$target"
}
case "$target" in
  *-apple-darwin)
    contents="$bundle/macos/Flow.app/Contents"
    codesign --verify --deep --strict "$bundle/macos/Flow.app"
    check_bundle "$contents/MacOS" "$contents/Resources" ;;
  *-windows-msvc)
    # This runs after the portable zip is produced.
    pwsh -NoProfile -Command 'Expand-Archive -Path "staging/*-portable.zip" -DestinationPath unpacked-portable'
    check_bundle unpacked-portable unpacked-portable ;;
  *-linux-gnu)
    img=$(find "$bundle/appimage" -name '*.AppImage' -print -quit)
    deb=$(find "$bundle/deb" -name '*.deb' -print -quit)
    test -n "$img"
    test -n "$deb"
    "$(pwd)/$img" --appimage-extract >/dev/null
    dpkg-deb -x "$deb" unpacked-deb
    for dir in squashfs-root unpacked-deb; do
      sudo unshare --net --setgid "$(id -g)" --setuid "$(id -u)" \
        env FLOW_BROWSER_PROFILE="$FLOW_BROWSER_PROFILE" xvfb-run -a "$(command -v node)" \
        scripts/verify-desktop-runtime.cjs "$dir/usr/bin" "$dir/usr/lib/Flow" "$target"
      rm -rf "$dir"
    done ;;
  *) exit 1 ;;
esac
