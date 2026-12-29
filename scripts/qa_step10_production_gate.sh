#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== MrGram Step 10: Production Hardening, Persistent Push, Offline Pin UX & Signed Release/CI Gate ==="
echo ""
echo "[1/4] Validating CI workflow YAML structure & PostgreSQL fcm_tokens schema parity..."
ruby -ryaml -e '
  doc = YAML.load_file(ARGV[0])
  raise "Missing jobs" unless doc.is_a?(Hash) && doc["jobs"].is_a?(Hash)
  raise "Missing least-privilege permissions" unless doc["permissions"]&.dig("contents") == "read"
  raise "Missing concurrency group" unless doc["concurrency"].is_a?(Hash)
  android_steps = doc.dig("jobs", "android-app", "steps").map { |s| s["run"].to_s }.join("\n")
  raise "CI missing testDebugUnitTest" unless android_steps.include?("testDebugUnitTest")
  raise "CI missing assembleRelease" unless android_steps.include?("assembleRelease")
  raise "CI missing bundleRelease" unless android_steps.include?("bundleRelease")
  puts "CI YAML validated cleanly."
' "$ROOT_DIR/.github/workflows/ci.yml"
grep -q "CREATE TABLE IF NOT EXISTS fcm_tokens" "$ROOT_DIR/server/src/db/schema.sql"

echo ""
echo "[2/4] Running Cloud Relay Server tests, typecheck & production build..."
npm --prefix "$ROOT_DIR/server" test
npm --prefix "$ROOT_DIR/server" run typecheck
npm --prefix "$ROOT_DIR/server" run build

echo ""
echo "[3/4] Running full Android test suite + debug APK + R8 release APK & AAB bundle..."
(
  cd "$ROOT_DIR/android"
  ./gradlew --offline testDebugUnitTest assembleDebug assembleRelease bundleRelease --no-daemon
)

echo ""
echo "[4/4] Verifying release & debug build artifacts..."
ls -lh "$ROOT_DIR/android/app/build/outputs/apk/debug/app-debug.apk"
ls -lh "$ROOT_DIR/android/app/build/outputs/apk/release/"*.apk
ls -lh "$ROOT_DIR/android/app/build/outputs/bundle/release/"*.aab

echo ""
echo "Step 10 Production Gate PASSED."
