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

if [[ "${#DEVICES[@]}" -lt 5 ]]; then
  echo "WARNING: Step 5 physical Scenario 3 gate requires 5 phones (Sender A, Bridge G1, Bridge G2, Relay R, Target D)."
  echo "Connect 5 phones via USB with USB Debugging enabled and re-run."
  exit 2
fi

for SERIAL in "${DEVICES[@]}"; do
  echo "==> Installing app-debug.apk on $SERIAL..."
  adb -s "$SERIAL" install -r "$APK_PATH"
  adb -s "$SERIAL" shell am start -n com.mrgram/.MainActivity
done

cat <<'EOF'

======================================================================
MrGram Step 5 Physical 5-Phone Scenario 3 QA Checklist
(Zone A: A — G1) <== Cloud Server ==> (Zone B: G2 — R — Target D)
======================================================================
Prerequisites:
  1. Start Cloud Relay Server (optionally with docker compose up -d postgres redis):
       cd server && HOST=0.0.0.0 PORT=3000 npm run dev
  2. Configure S7 -> Cloud Relay Server URL on all phones before going offline:
       http://<LAPTOP_LAN_IP>:3000
  3. Pair Sender A <-> Target D via S9 QR (or Online Directory) and keep D online
     for ~5 seconds on initial setup so Server caches D's pubkey & 48h rotating tags.

Zone Setup (Zero direct BLE between Zone A and Zone B):
  1. Phone A (Offline Zone A): Airplane Mode ON, Bluetooth ON (hears Bridge G1 only).
  2. Phone G1 (Bridge A): Wi-Fi/4G ON + Bluetooth ON; S6 Bridge Mode = SOS+Text.
  3. Phone G2 (Bridge B): Wi-Fi/4G ON + Bluetooth ON; S6 Bridge Mode = SOS+Text (far from A & G1).
  4. Phone R (Offline Relay B): Airplane Mode ON, Bluetooth ON (between G2 and D).
  5. Phone D (Offline Target B): Airplane Mode ON, Bluetooth ON (hears Relay R only).

Tests to Verify:
  [ ] 1. Reachability Lease Registration: Within 30s of seeing G2's GW_BEACON via R,
         D emits REACH_LEASE -> R -> G2 -> Server (G2 logs LEASE_REGISTERED).
  [ ] 2. Scenario 3 Dual-Bridge E2EE Delivery + Return ACK:
         A sends "Basecamp ping" -> G1 -> Server -> BRIDGE_DELIVER -> G2 -> R -> D.
         D receives & sends E2EE ACK -> R -> G2 -> Server -> G1 -> A (A shows DELIVERED).
  [ ] 3. S11 Route Trace Inspector: Tap message bubble on A -> S11 shows all 5 stages:
         QUEUED -> RELAYED -> AT_BRIDGE -> AT_SERVER -> DELIVERED with timestamps.
  [ ] 4. REACH_FAILED Mailbox Fallback: Turn D's Bluetooth OFF (out of R/G2 range) ->
         A sends "While D is unreachable" -> G2/R detect unreachable & emit REACH_FAILED ->
         Server stores in mailbox_queue. Re-enable Wi-Fi on D -> D drains message automatically!
======================================================================

Streaming MeshDaemonService / CloudRelayClient logs from Bridge G2 (${DEVICES[2]})...
EOF

adb -s "${DEVICES[2]}" logcat -v time -s MeshDaemonService:V CloudRelayClient:V GattTransport:V AndroidRuntime:E
