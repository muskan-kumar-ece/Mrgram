#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== MrGram Step 8: Coded PHY, PoW/Flood Hardening, Pre-Trip Sync & LoRa QA Gate ==="
echo ""
echo "[1/3] Running Cloud Relay Server Step 8 directory sync & full protocol suite..."
npm --prefix "$ROOT_DIR/server" test
npm --prefix "$ROOT_DIR/server" run typecheck
npm --prefix "$ROOT_DIR/server" run build

echo ""
echo "[2/3] Running Android Step 8 resilience, soak/crowd stress, & ViewModel QA tests..."
(
  cd "$ROOT_DIR/android"
  ./gradlew --offline :app:testDebugUnitTest \
    --tests "com.mrgram.daemon.Step8ResilienceTest" \
    --tests "com.mrgram.ui.Step8ViewModelsTest" \
    --no-daemon
)

echo ""
echo "[3/3] Checking connected ADB devices for optional physical 8h soak & LoRa/Coded PHY check..."
if command -v adb >/dev/null 2>&1; then
  DEVICES=$(adb devices | awk 'NR>1 && $2=="device" {print $1}')
  COUNT=$(echo "$DEVICES" | sed '/^$/d' | wc -l)
  echo "Connected ADB phones: $COUNT"
  if [ "$COUNT" -ge 2 ]; then
    echo "Physical Step 8 Hardware Checklist:"
    echo "  1. In S7 on both phones while online, tap 'Pre-Trip Offline Sync'; go offline (Airplane + BT ON) and confirm E2EE chat works with zero QR scan."
    echo "  2. In S7, toggle 'BLE 5.0 Coded PHY (Long Range)' and verify active PHY readout matches hardware support without crash."
    echo "  3. In S12, attach a USB-OTG Heltec V3 / SX1262 LoRa board, select regional band, send Range Test Ping, then unplug USB-OTG mid-session and verify zero crash + BLE/DTN fallback."
    echo "  4. Run overnight 8-hour Foreground Service soak (dumpsys battery / meminfo) and inspect zero leaks."
  else
    echo "Fewer than 2 physical ADB devices attached; automated Step 8 QA gate passed cleanly."
  fi
else
  echo "adb not installed; automated Step 8 QA gate passed cleanly."
fi
