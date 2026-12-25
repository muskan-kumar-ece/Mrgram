#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
APK_PATH="$ROOT_DIR/android/app/build/outputs/apk/debug/app-debug.apk"

if [[ ! -f "$APK_PATH" ]]; then
  echo "APK not found at $APK_PATH"
  echo "Run: (cd android && ./gradlew :app:assembleDebug)"
  exit 1
fi

mapfile -t DEVICES < <(adb devices | awk 'NR>1 && $2=="device" {print $1}')
echo "Connected Android devices (${#DEVICES[@]}): ${DEVICES[*]:-none}"

if [[ "${#DEVICES[@]}" -lt 4 ]]; then
  echo "WARNING: Step 4 physical Scenario 2 gate requires 4 phones (A, B, Bridge C, Online D)."
  echo "Connect 4 phones via USB with USB Debugging enabled and re-run."
  exit 2
fi

for SERIAL in "${DEVICES[@]}"; do
  echo "==> Installing app-debug.apk on $SERIAL..."
  adb -s "$SERIAL" install -r "$APK_PATH"
  adb -s "$SERIAL" shell am start -n com.mrgram/.MainActivity
done

cat <<'EOF'

======================================================================
MrGram Step 4 Physical 4-Phone Scenario 2 QA Checklist (A - B - C - D)
======================================================================
Prerequisites:
  1. Start Cloud Relay Server on your laptop (same Wi-Fi as Bridge C & Online D):
       cd server && HOST=0.0.0.0 PORT=3000 npm run dev
  2. On Bridge C & Online D, go to S7 -> Cloud Relay Server and set URL:
       http://<LAPTOP_LAN_IP>:3000  (Save Relay URL)

Setup:
  1. Phones A & B: Airplane Mode ON, Bluetooth ON (out of direct range from C/D; A only hears B).
  2. Phone C (Bridge): Wi-Fi or 4G ON + Bluetooth ON (near B, out of A range); S6 Mode = SOS+Text.
  3. Phone D (Online): Wi-Fi/4G ON, Bluetooth OFF (or far away); S7 shows "WSS Connected".
  4. Pair Phone A <-> Phone D via QR (S9). Leave B & C with zero contacts.

Tests to verify:
  [ ] 1. GW_BEACON Gradient: Within 30s, Phone A's top pill turns Amber ("Offline Mesh · Bridge 2 hops")
         and S6 shows Nearest Bridge 2 hops away.
  [ ] 2. Scenario 2 E2EE Delivery + Return ACK: Phone A sends "Hello D" -> hops A -> B -> Bridge C ->
         Server -> Online D receives -> D returns DELIVERY_ACK -> A updates to DELIVERED (double tick).
  [ ] 3. Bridge Mode Cutoff (<30s): Set Bridge Mode = Off on C -> C stops GW_BEACON & rejects
         transit uploads; A's new message waits instead of relaying through C.
  [ ] 4. Battery Floor Cutoff (<30s): Set S6 Battery Floor above C's battery % -> C pauses bridging.
======================================================================

Streaming CloudRelayClient / BeaconLeaseLoop logs from Bridge C (${DEVICES[2]})...
EOF

adb -s "${DEVICES[2]}" logcat -v time -s MeshDaemonService:V CloudRelayClient:V GattTransport:V AndroidRuntime:E
