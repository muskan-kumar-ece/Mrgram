#!/usr/bin/env bash
set -euo pipefail

APK_PATH="$(cd "$(dirname "$0")/.." && pwd)/android/app/build/outputs/apk/debug/app-debug.apk"

if [[ ! -f "$APK_PATH" ]]; then
  echo "APK not found at $APK_PATH"
  echo "Run: (cd android && ./gradlew :app:assembleDebug)"
  exit 1
fi

mapfile -t DEVICES < <(adb devices | awk 'NR>1 && $2=="device" {print $1}')
echo "Connected Android devices (${#DEVICES[@]}): ${DEVICES[*]:-none}"

if [[ "${#DEVICES[@]}" -lt 3 ]]; then
  echo "WARNING: Step 3 physical exit gate requires 3 phones (A — B — C)."
  echo "Connect 3 phones via USB with USB Debugging enabled and re-run."
  exit 2
fi

for SERIAL in "${DEVICES[@]}"; do
  echo "==> Installing app-debug.apk on $SERIAL..."
  adb -s "$SERIAL" install -r "$APK_PATH"
  echo "    Enabling Bluetooth (manual Airplane Mode check recommended)..."
  adb -s "$SERIAL" shell cmd bluetooth_manager enable || true
  adb -s "$SERIAL" shell am start -n com.mrgram/.MainActivity
done

cat <<'EOF'

======================================================================
MrGram Step 3 Physical 3-Phone Offline QA Checklist (A — B — C)
======================================================================
Setup:
  1. Put all 3 phones (A, B, C) in Airplane Mode, then turn Bluetooth ON.
  2. Complete S1 -> S2 -> S3 onboarding on all 3 phones.
  3. On S9, scan QR between Phone A and Phone C ONLY (leave B with 0 contacts).
  4. Separate Phone A and Phone C so they are OUT of direct BLE range,
     with Phone B positioned in the middle as the offline relay.

Tests to verify:
  [ ] 1. 1-on-1 Multi-Hop: Phone A sends "Hello C" to C -> C receives ->
         A updates to DELIVERED (double tick) and S4 shows "2 BT hops".
  [ ] 2. Crowd Channel (S5): A and C join #main-stage (Hop Radius = 3) ->
         A posts -> C receives via B with PoW badge.
  [ ] 3. SOS Flare (S10): Hold 1.5s SOS on A -> B & C show pinned SOS banner
         on S4 and single flare row on S10 (B: 1 hop, C: 2 hops).
  [ ] 4. Loop & Flood Safety: Check logcat below for zero loops/crashes.
======================================================================

Streaming MeshDaemonService / GattTransport logs from Phone B (${DEVICES[1]})...
Press Ctrl+C to stop.
EOF

adb -s "${DEVICES[1]}" logcat -v time -s MeshDaemonService:V GattTransport:V BleAdvertiserLoop:V BleScannerLoop:V AndroidRuntime:E
