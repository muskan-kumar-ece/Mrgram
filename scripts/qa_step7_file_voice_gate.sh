#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== MrGram Step 7: High-Speed Files, WebP Thumbnails & 5s Opus Voice QA Gate ==="
echo ""
echo "[1/3] Running Cloud Relay Server Step 7 vector & WS guard tests..."
npm --prefix "$ROOT_DIR/server" test
npm --prefix "$ROOT_DIR/server" run typecheck
npm --prefix "$ROOT_DIR/server" run build

echo ""
echo "[2/3] Running Android Step 7 unit & simulated 2-phone interrupted transfer QA suite..."
(
  cd "$ROOT_DIR/android"
  ./gradlew :app:testDebugUnitTest \
    --tests "com.mrgram.core.protocol.CborCodecVectorsTest" \
    --tests "com.mrgram.daemon.Step7FileTransferTest" \
    --tests "com.mrgram.qa.TwoPhoneFileResumeQaTest" \
    --tests "com.mrgram.ui.Step7ViewModelsTest" \
    --no-daemon
)

echo ""
echo "[3/3] Checking connected ADB devices for optional physical 2-phone Wi-Fi Direct check..."
if command -v adb >/dev/null 2>&1; then
  DEVICES=$(adb devices | awk 'NR>1 && $2=="device" {print $1}')
  COUNT=$(echo "$DEVICES" | sed '/^$/d' | wc -l)
  echo "Connected ADB phones: $COUNT"
  if [ "$COUNT" -ge 2 ]; then
    echo "Physical 2-Phone Offline Scenario Checklist:"
    echo "  1. Enable Airplane Mode + Bluetooth ON + Wi-Fi ON (no internet) on Phone A & Phone B."
    echo "  2. In S8, attach a 5 MB photo -> verify Phone B shows < 15 KB WebP thumbnail before full download."
    echo "  3. Walk apart / toggle Wi-Fi off on Phone B at ~50% chunk progress -> inspect S11 PAUSED bitmap."
    echo "  4. Re-enable / return in range and tap 'Resume Transfer' in S11 -> confirm ONLY remaining chunks transfer and S11 shows 'SHA-256 Verified'."
    echo "  5. Record a 5s Opus voice note and GPS Pin in S8 -> confirm delivery and playback."
  else
    echo "Fewer than 2 physical ADB devices attached; automated Robolectric QA gate passed cleanly."
  fi
else
  echo "adb not installed; automated Robolectric QA gate passed cleanly."
fi
