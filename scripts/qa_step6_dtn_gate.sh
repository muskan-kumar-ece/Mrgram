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

if [[ "${#DEVICES[@]}" -lt 3 ]]; then
  echo "WARNING: Step 6 physical Scenario 4 DTN gate requires at least 3 phones (Sender A, DTN Mule M, Target D)."
  echo "Connect 3 phones via USB with USB Debugging enabled and re-run."
  exit 2
fi

for SERIAL in "${DEVICES[@]}"; do
  echo "==> Installing app-debug.apk on $SERIAL..."
  adb -s "$SERIAL" install -r "$APK_PATH"
  adb -s "$SERIAL" shell am start -n com.mrgram/.MainActivity
done

cat <<'EOF'

======================================================================
MrGram Step 6 Physical Scenario 4 Blackout DTN QA Checklist
(Total Blackout A <-> Passing Mule M ==(Wi-Fi)==> Server ==> Target D)
======================================================================
Prerequisites:
  1. Start Cloud Relay Server:
       cd server && HOST=0.0.0.0 PORT=3000 npm run dev
  2. Configure S7 -> Cloud Relay Server URL on all phones before going offline:
       http://<LAPTOP_LAN_IP>:3000
  3. Pair Sender A <-> Target D via S9 QR (or Online Directory) while offline.

Scenario 4 Execution:
  1. Turn Wi-Fi/Cellular OFF (Airplane Mode ON) on ALL 3 phones (A, M, D).
     Keep Bluetooth ON on A & M; move Target D out of BLE range (or BT OFF initially).
  2. On Phone A: verify GlobalStatusStrip reads "Offline Mesh" & S4 contact badge shows "DTN Queued".
     Send "Blackout Canyon SOS Ping" -> S6 on A shows "Carrying 1 DTN bundle",
     S11 Route Trace shows "Stored in DTN Outbox (copies=3)" and "DTN copies_left: 3".
  3. Bring Mule M within BLE range of Phone A (~10s):
     - S6 on A decrements to "DTN copies_left: 2" on S11.
     - S6 on M shows "Carrying 1 DTN bundle" (non-zero KB / 8.0 MB progress).
  4. Walk Mule M away from Phone A and enable Wi-Fi on Mule M ONLY:
     - ConnectivityWatcher automatically flushes M's dtn_outbox to Server without user taps!
     - S6 on M resets to "Carrying 0 DTN bundles" and "Helped deliver 1 messages".
  5. Later, enable Wi-Fi (or bring into Bridge range) on Target D:
     - D receives the DTN message cleanly via 48h recovery tag window!
======================================================================

Streaming MeshDaemonService / DtnSyncLoop / ConnectivityWatcher logs from Mule M (${DEVICES[1]})...
EOF

adb -s "${DEVICES[1]}" logcat -v time -s MeshDaemonService:V DtnSyncLoop:V ConnectivityWatcher:V GattTransport:V AndroidRuntime:E
