#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== MrGram Step 9: Air-Gap QR Handoff, Sync Cursor, Server Packaging & R8 Release Gate ==="
echo ""
echo "[1/3] Running Cloud Relay Server readiness, directory, & protocol suite..."
npm --prefix "$ROOT_DIR/server" test
npm --prefix "$ROOT_DIR/server" run typecheck
npm --prefix "$ROOT_DIR/server" run build

echo ""
echo "[2/3] Running full Android test suite + debug APK + R8-minified release APK build..."
(
  cd "$ROOT_DIR/android"
  ./gradlew --offline testDebugUnitTest assembleDebug assembleRelease --no-daemon
)

echo ""
echo "[3/3] Verifying release & debug APK build outputs..."
ls -lh "$ROOT_DIR/android/app/build/outputs/apk/debug/app-debug.apk"
ls -lh "$ROOT_DIR/android/app/build/outputs/apk/release/"*.apk

echo ""
echo "Step 9 Master Release Gate PASSED."
