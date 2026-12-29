# MrGram — Master Implementation Plan & Multi-Agent Context-Locking Playbook

> **Role of this document:** This is the execution contract for the **Coordinator Agent** and all **Subagents** building **MrGram**. Its primary goal is to prevent context drift, duplicated work, schema mismatches, and skipped verification across long sessions or restarts.
>
> **Mandatory Companion References (Read Before Modifying Any Code):**
> 1. `MRGRAM_ARCHITECTURE.md` — Core concepts, 5-layer design, Scenarios 1–5, CBOR/JSON schemas, SQLite/Server tables, security threat matrix.
> 2. `MRGRAM_BUILD_BLUEPRINT.md` — Locked tech stack, `MeshDaemonService` 5-loop process, 12-screen specs (`S1`–`S12`), navigation graph, 8-step build order.
> 3. `mrgram_routing_visualizer.html` — Visual reference for the 4 routing flows (`local`, `cloud`, `dual`, `dtn`).
> 4. `mrgram_screens_prototype.html` — Interactive visual & functional reference for all 12 UI screens (`S1`–`S12`), global status strip, and bottom navigation.

---

## 1. Anti-Drift & Context-Locking Rules (For Coordinator & All Subagents)

Every agent spawned on this project **must** follow these 6 non-negotiable invariants:

1. **Zero Direct Radio Calls from UI:** Jetpack Compose screens (`S1`–`S12`) and ViewModels **never** call Android Bluetooth (`BluetoothLeScanner`/`Gatt`), Wi-Fi Direct (`WifiP2pManager`/Nearby), or WebSockets directly. UI reads `StateFlow` from Repositories backed by Room SQLite and issues commands to `MeshDaemonService`.
2. **Encrypt Before Routing:** Every user message, filename, voice clip, and map pin **must** be encrypted (`X25519` ECDH + HKDF + `XChaCha20-Poly1305`) inside `CryptoManager` *before* entering `neighbor_routes`, `dtn_outbox`, Bridge forwarding, or Cloud `mailbox_queue`.
3. **No Plaintext Identities in Mesh Headers:** Never place phone numbers, display names, or static user IDs in `MRGRAM_PKT` cleartext headers. Always use rotating `dest_tag` (`HMAC-SHA256(shared_rendezvous_secret, floor(unix_time / 3600))` truncated to 12 bytes) or topic hashes (`BLAKE3("chan:" + topic.lowercase())`).
4. **No Blind Crowd Flooding for Regular Traffic:** Normal messages follow the strict priority order: **Online WSS → Local `neighbor_routes` Unicast → `gateway_table` Gradient Unicast → `dtn_outbox` Store-Carry-Forward**. Only `SOS_FLARE` (priority `0`) and explicit route discovery use controlled jittered flooding (`20–120ms` random backoff).
5. **Strict Sequential Milestone Gates:** Do **not** start Step `N+1` until Step `N`'s automated tests and real-device verification gate pass and are recorded in **Section 6 (Session Progress Ledger)**.
6. **Single Source of Wire Truth (`test-vectors/`):** Any change to CBOR packet tags, rotating tag derivation, or Lease signatures **must** pass shared JSON test vectors across both Android Kotlin (`android/`) and Node.js TypeScript (`server/`).

### 1.1 Subagent Role Split & File Ownership Boundaries

To avoid merge conflicts and overlapping edits when running subagents in parallel:

| Subagent Role | Exclusive Ownership Paths | Must Read Before Starting |
| :--- | :--- | :--- |
| **Protocol & Crypto Agent** | `test-vectors/`, `android/.../core/crypto/`, `android/.../core/protocol/` | `MRGRAM_ARCHITECTURE.md` §8–§9 |
| **Local Data & Repo Agent** | `android/.../data/local/`, `android/.../data/repo/` | `MRGRAM_ARCHITECTURE.md` §9.4, `MRGRAM_BUILD_BLUEPRINT.md` §2 |
| **Mesh Daemon & Radio Agent** | `android/.../daemon/` (`MeshDaemonService`, BLE, Wi-Fi Direct, LoRa) | `MRGRAM_ARCHITECTURE.md` §4–§7, §10; `MRGRAM_BUILD_BLUEPRINT.md` §2 |
| **Compose UI Agent** | `android/.../ui/` (`S1`–`S12`, `GlobalStatusStrip`, `MrGramNavGraph`) | `MRGRAM_BUILD_BLUEPRINT.md` §3–§4, `mrgram_screens_prototype.html` |
| **Cloud Server Agent** | `server/` (`Fastify`, `ws`, Redis Leases, Postgres Mailbox, FCM) | `MRGRAM_ARCHITECTURE.md` §4, §9.5; `MRGRAM_BUILD_BLUEPRINT.md` §2.3 |
| **QA & Cross-Verify Agent** | `android/app/src/test/`, `android/app/src/androidTest/`, `server/tests/`, ADB scripts | This file (`IMPLEMENTATION_PLAN.md` §3 & §5) |

> **Coordinator Restart Rule:** If a session restarts or context compacts, the Coordinator must immediately read **Section 6 (Live Progress Ledger)** of this file before spawning or reviving any subagent, and include the exact Step number, Target Screen IDs, and Exit Criteria in every subagent brief.

---

## 2. Canonical Repository & Package Blueprint

Create and adhere to this exact directory layout from Step 1 onward:

```text
mrgram/
├── MRGRAM_ARCHITECTURE.md
├── MRGRAM_BUILD_BLUEPRINT.md
├── IMPLEMENTATION_PLAN.md
├── mrgram_routing_visualizer.html
├── mrgram_screens_prototype.html
├── test-vectors/
│   ├── cbor_packets.json                 # Shared byte-for-byte CBOR wire vectors
│   ├── e2ee_vectors.json                 # Shared X25519 + XChaCha20-Poly1305 vectors
│   └── tag_rotation_vectors.json         # Shared HMAC-SHA256 hourly dest_tag vectors
├── server/                               # Node.js + TypeScript + Fastify + ws + Redis + Postgres
│   ├── package.json
│   ├── tsconfig.json
│   ├── src/
│   │   ├── index.ts                      # Bootstraps Fastify HTTP + WSS + DB/Redis
│   │   ├── config.ts
│   │   ├── ws/SocketManager.ts           # Tracks active online & Bridge WSS sessions
│   │   ├── leases/RedisLeaseStore.ts     # SETEX lease:<token> (600s TTL, top-2 bridges)
│   │   ├── dispatch/MessageDispatcher.ts # Online push -> Lease Bridge push -> Postgres mailbox
│   │   ├── mailbox/PostgresMailbox.ts    # Pending opaque E2EE blobs (72h TTL)
│   │   ├── push/FcmNotifier.ts           # Silent wakeup push notifications
│   │   └── routes/DirectoryRoutes.ts     # Pre-Trip Offline Sync & handle lookup
│   └── tests/
└── android/                              # Kotlin + Jetpack Compose + Room + Hilt
    └── app/src/main/java/com/mrgram/
        ├── MrGramApp.kt
        ├── core/
        │   ├── crypto/
        │   │   ├── KeystoreVault.kt      # Hardware-backed Ed25519/X25519 private keys + mnemonic backup
        │   │   ├── CryptoManager.kt      # E2EE seal/open + signature verify
        │   │   ├── RotatingTagGenerator.kt
        │   │   └── PowStamp.kt           # Lightweight Hashcash PoW for public floods
        │   └── protocol/
        │       ├── PacketTypes.kt        # MSG, GW_BEACON, REACH_LEASE, BLOOM_*, FILE_*, ACK, SOS_FLARE
        │       ├── PacketModels.kt
        │       └── CborCodec.kt
        ├── data/
        │   ├── local/
        │   │   ├── MrGramDatabase.kt
        │   │   ├── entities/             # Contacts, Messages, NeighborRoutes, GatewayTable, SeenPackets, DtnOutbox, FileTransfers, LocalChannels, BridgeConfig
        │   │   └── dao/
        │   └── repo/
        │       ├── IdentityRepository.kt
        │       ├── ChatRepository.kt
        │       ├── MeshRepository.kt
        │       └── BridgeRepository.kt
        ├── daemon/
        │   ├── MeshDaemonService.kt      # Android Foreground Service orchestrating all 5 loops
        │   ├── BleAdvertiserLoop.kt
        │   ├── BleScannerLoop.kt
        │   ├── GattTransport.kt
        │   ├── BeaconLeaseLoop.kt        # Loop 2: 30s GW_BEACON / 3m REACH_LEASE
        │   ├── OutboundRouterLoop.kt     # Loop 3: Priority queue + 5-way decision tree
        │   ├── DtnSyncLoop.kt            # Loop 4: Bloom sync + Spray-and-Wait (copies_left=3)
        │   ├── ConnectivityWatcher.kt    # Loop 5: Auto-flush DTN + pull mailbox on net return
        │   ├── RateLimiter.kt            # Per-neighbor token bucket
        │   ├── FileTransferManager.kt    # BLE offer -> Nearby/Wi-Fi Direct chunk pipe + resume
        │   └── LoraBridgeAdapter.kt      # Step 8: Optional USB/BLE Sub-GHz LoRa transport
        └── ui/
            ├── theme/
            ├── components/
            │   ├── GlobalStatusStrip.kt  # Live net pill + 1.5s Hold-to-SOS button
            │   ├── DeliveryStatusBadge.kt# 5-stage delivery icons
            │   └── BottomNavBar.kt       # 4 tabs: S4, S5, S6, S7
            ├── navigation/
            │   ├── Routes.kt
            │   └── MrGramNavGraph.kt
            └── screens/
                ├── S1WelcomeScreen.kt
                ├── S2PermissionsScreen.kt
                ├── S3PresetScreen.kt
                ├── S4ChatsScreen.kt
                ├── S5ChannelsScreen.kt
                ├── S6RadarBridgeScreen.kt
                ├── S7SettingsScreen.kt
                ├── S8ConversationScreen.kt
                ├── S9QrContactScreen.kt
                ├── S10SosFlareScreen.kt
                ├── S11RouteTraceSheet.kt
                └── S12LoraSetupSheet.kt
```

---

## 3. Complete Screen-by-Screen Engineering & Cross-Verification Matrix

> **How to use this section:** Every UI screen (`S1`–`S12` + Global Components) has a locked visual prototype in `mrgram_screens_prototype.html`, a Compose file path, exact data bindings, and explicit **Cross-Verification Assertions**. A screen is **not complete** until every assertion in its cross-verification column passes.

### 3.0 Global Persistent Chrome (`GlobalStatusStrip.kt` & `BottomNavBar.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`#global-strip`, `#phone-nav`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 Phase B, §4
* **Screens Visible On:** `GlobalStatusStrip` on `S4`–`S12` (hidden on `S1`–`S3`); `BottomNavBar` on `S4`, `S5`, `S6`, `S7` only.
* **Data Bindings:** `MeshRepository.networkBannerState` (`Online + Mesh (N peers)` green / `Offline Mesh · Bridge K hops` amber / `Blackout DTN · Carrying M` red).
* **Cross-Verification Checks:**
  1. Switching phone between Wi-Fi/Cellular, Offline-near-Bridge, and Airplane-Mode-Alone immediately updates the status pill color and text within 2s.
  2. Holding the top-right `SOS` pill for `1.5s` opens `S10` from **any** of `S4`–`S7`; a quick accidental tap `< 1.5s` shows a `"Hold 1.5s for SOS"` hint and does **not** trigger `S10`.
  3. `BottomNavBar` highlights active tab and preserves tab state without restarting `MeshDaemonService`.

---

### 3.1 Onboarding Screens (`S1`–`S3`)

#### `S1`: Welcome & Offline Identity (`S1WelcomeScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S1"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S1` | **Build Step:** Step 1
* **Inputs / Controls:** Nickname input (required, 2–32 chars), optional `@handle` or phone input, live Ed25519 fingerprint preview card, `"Create Offline Identity"` CTA, `"Restore 12-Word Backup"` CTA.
* **Backend / Data:** Calls `IdentityRepository.createIdentity(name, handle)` → `KeystoreVault` generates `Ed25519` + `X25519` locally; persists to Room `identity` table.
* **Cross-Verification Checks:**
  * Works completely in **Airplane Mode** (zero network requests attempted).
  * Empty nickname disables CTA; valid nickname generates deterministic fingerprint and navigates `S1 → S2`.
  * Restore flow accepts 12-word mnemonic, regenerates identical `Ed25519`/`X25519` keypairs, and skips to `S2`.

#### `S2`: Permissions & Battery Wizard (`S2PermissionsScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S2"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S2`, §4 | **Build Step:** Step 1
* **Inputs / Controls:** 4 checklist cards with live status pills (`Granted` / `Required` / `Recommended`):
  1. Nearby Bluetooth Devices (`BLUETOOTH_SCAN`, `BLUETOOTH_ADVERTISE`, `BLUETOOTH_CONNECT`)
  2. Nearby Wi-Fi / Location for P2P Discovery (`NEARBY_WIFI_DEVICES` / `ACCESS_FINE_LOCATION` with explicit *"Never used for online tracking"* disclosure)
  3. Notifications (`POST_NOTIFICATIONS` for Foreground Service)
  4. Battery Optimization Exemption (`ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS`)
* **Backend / Data:** OS permission launchers + `PowerManager.isIgnoringBatteryOptimizations()`; `Continue` unlocks once critical BLE permissions are granted (Battery exemption shows warning if skipped, never soft-locks).
* **Cross-Verification Checks:**
  * Returning user who later revokes Bluetooth permission in Android Settings is routed back to `S2` on launch (`MRGRAM_BUILD_BLUEPRINT.md` §4 Launch Gate).
  * Granting Bluetooth + Notifications enables `Continue → S3` (or back to Main Shell if returning).

#### `S3`: Mode Preset Picker (`S3PresetScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S3"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S3` | **Build Step:** Step 1
* **Inputs / Controls:** Card 1: **Standard Mesh + Bridge** (`bridgeMode = SOS_TEXT`, `dailyCapMb = 25`, `batteryFloor = 25%`); Card 2: **Strict Offline / Privacy** (`bridgeMode = OFF`); `"Enter MrGram"` button.
* **Backend / Data:** Writes `BridgeConfig` to Room; triggers `MeshDaemonService.startForeground()` and pops onboarding backstack so Back from `S4` exits app instead of returning to `S3`.
* **Cross-Verification Checks:**
  * Selecting either card persists exact config matching `S6` sliders.
  * `MeshDaemonService` foreground notification (`"MrGram Mesh Active"`) appears immediately upon entering `S4`.

---

### 3.2 Main 4-Tab Shell (`S4`–`S7`)

#### `S4`: Chats — Home Tab (`S4ChatsScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S4"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S4` | **Build Step:** Step 2 (enhanced Step 3–6)
* **Inputs / Controls:** Pinned SOS Alert banner (appears only when unread Priority-0 flares exist within TTL), Search bar, Chat rows (Avatar, Display Name, QR-Verified checkmark, Last Message, Timestamp, Unread badge, Live Reachability Badge), Floating `+` FAB.
* **Reachability Badge Truth Table (Cross-Verify Every State):**
  * `Online` (green) when own WSS active AND contact online on Server (or last seen online < 2m).
  * `Direct BT` / `K BT hops` (green/amber) when `neighbor_routes` has active entry for contact's rotating `dest_tag`.
  * `Via Bridge` (amber) when `gateway_table` has active Bridge (`<= max_hops`) and contact has no local route.
  * `DTN Queued` (red/amber) when neither local route nor Bridge exists (`total blackout`).
* **Cross-Verification Checks:**
  * Tapping a chat opens `S8` with matching `chat_id`; tapping `+` opens `S9`; tapping SOS banner opens `S10`.
  * Receiving a duplicate `msg_id` via both BLE and Cloud updates status to `Delivered` without creating a second chat row or duplicate preview.

#### `S5`: Crowd Channels (`S5ChannelsScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S5"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S5` | **Build Step:** Step 3
* **Inputs / Controls:** `"Join / Create #channel"` text bar + Hop Radius picker (`1–4 hops`), Discovered Active Channels list showing `#topic`, hop distance, and recent message count.
* **Backend / Data:** Computes deterministic `dest_tag = BLAKE3("chan:" + topic.trim().lowercase())`; stores subscription in `local_channels`; Loop 1 listens for matching channel tags even without contact keys.
* **Cross-Verification Checks:**
  * Two strangers who never scanned QR codes both join `#main-stage` offline and exchange messages within the chosen hop radius.
  * Sending to a channel automatically attaches a valid `pow_nonce` (`PowStamp`) and respects `hop_limit = selectedRadius`.

#### `S6`: Mesh Radar & Bridge Dashboard (`S6RadarBridgeScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S6"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S6` | **Build Step:** Step 2 (peer radar), Step 4 (Bridge controls), Step 6 (DTN stats)
* **Inputs / Controls:**
  1. Live Radar SVG/Canvas showing `Direct (1-hop)` peers, `Multi-hop` peers, and `Nearest Bridge` hop distance.
  2. Volunteer Bridge Card: Mode segmented control (`Off` / `SOS + Text` / `Full`), Daily Cellular MB slider (`10–200 MB`, Unlimited on Wi-Fi toggle), Battery Floor slider (`10–50%`).
  3. DTN Carrier Card: Count of `dtn_outbox` bundles carried for others + cumulative `"Helped deliver N messages"` stat.
* **Backend / Data:** Observes `nearby_peers`, `gateway_table`, `dtn_outbox`, and `BridgeConfig` in real time.
* **Cross-Verification Checks:**
  * Turning Bridge Mode to `Off` stops `GW_BEACON` advertising within 1 cycle (`<= 30s`) and rejects transit internet uploads.
  * Dropping simulated/real battery below `batteryFloor` pauses Bridge uploads (`GW_BEACON` stops) and updates dashboard indicator.
  * Exceeding `dailyCapMb` on cellular pauses non-SOS cellular bridging while continuing Wi-Fi bridging if allowed.

#### `S7`: Settings & Keys (`S7SettingsScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S7"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S7` | **Build Step:** Step 1 & Step 8
* **Inputs / Controls:** Profile + `"Show My QR"` (`→ S9`), **Pre-Trip Offline Sync** button, **12-Word Key Backup** modal, Radio toggles (`BLE 5.0 Coded PHY Long-Range`, `Auto Wi-Fi Direct for Files`, `Rotating Tag Window: 1h`), `"Clear DTN Cache"`, `"External LoRa Transceiver"` (`→ S12`).
* **Backend / Data:** `Pre-Trip Offline Sync` calls `GET /api/v1/directory/sync` when online to cache contacts' `ed25519_pub`, `x25519_pub`, and `shared_rendezvous_secret` into Room `contacts`.
* **Cross-Verification Checks:**
  * Coded PHY toggle checks `BluetoothAdapter.isLeCodedPhySupported()` and shows clear `"Hardware unsupported — using standard 1M PHY"` note on older devices instead of crashing.
  * Running Pre-Trip Sync while online lets you start an E2EE offline chat later with zero QR scan.

---

### 3.3 Chat, Emergency & Utility Screens (`S8`–`S12`)

#### `S8`: Chat / Channel Conversation (`S8ConversationScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S8"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S8`, §6 | **Build Step:** Step 2, Step 5, Step 7
* **Inputs / Controls:**
  * Header: Back button, Contact/`#Channel` title, live route subtitle (`Online WSS` / `1 BT hop` / `Via Bridge G2` / `Blackout Queue`), `E2EE` shield badge.
  * Message list: Text bubbles, Thumbnail-first Image/File card (progress bar + `"Tap to fetch full file via Wi-Fi Direct"`), 5-second Opus voice note player (`12–16 kbps`), GPS Location Pin card.
  * **5-Stage Delivery Status Icon on every outbound message:** `QUEUED` → `RELAYED` → `AT_BRIDGE` → `AT_SERVER` → `DELIVERED`. Tapping any message opens `S11`.
  * Composer: Attach button (Photo / File / Location Pin), Text input, Hold-to-Record 5s Opus voice, Send button.
* **Cross-Verification Checks:**
  * Sending while offline inserts `QUEUED` immediately in Room and wakes `OutboundRouterLoop` without UI lag.
  * Image attachment automatically creates a `< 15 KB` WebP preview + `32 KB` SHA-256 chunks in `file_transfers`.
  * Tapping any message bubble navigates cleanly to `S11` displaying that exact `msg_id`'s `route_trace` and `file_transfers` bitmap.

#### `S9`: Add Contact / Offline QR Handshake (`S9QrContactScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S9"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S9` | **Build Step:** Step 1
* **Inputs / Controls:** 3 tabs: **(1) Scan QR** (CameraX + MLKit/ZXing), **(2) My QR** (CBOR-encoded base64 payload + 6-block safety fingerprint), **(3) Online Directory** (search `@handle` when online).
* **QR Payload Format:** `{ v: 1, uid, name, ed25519_pub, x25519_pub, sig }` signed by `ed25519_priv` so tampered QRs fail verification.
* **Cross-Verification Checks:**
  * Two Airplane-Mode phones scan each other's QR, verify `sig`, derive identical `shared_rendezvous_secret` via `X25519` ECDH, mark `verified_via_qr = true`, and navigate directly into `S8`.
  * Corrupted or spoofed QR signature shows explicit error and refuses to save contact.

#### `S10`: SOS "Flare" Emergency Modal (`S10SosFlareScreen.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S10"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S10` | **Build Step:** Step 3
* **Inputs / Controls:** Condition chips (`Medical`, `Trapped`, `Lost`, `Safe`), live preview of auto-attached GPS coordinates + battery %, **Hold 1.5s / Slide to Broadcast SOS Flare** button, and **Received Nearby Flares** feed sorted by timestamp/hops.
* **Backend / Data:** Creates `MRGRAM_PKT(type = SOS_FLARE, priority = 0, hop_limit = 10, copies_left = 5)`; bypasses normal neighbor rate limits (bounded by `seen_packets` + per-sender 60s SOS cooldown); simultaneously attempts Mesh flood, Bridge upload, and `dtn_outbox`.
* **Cross-Verification Checks:**
  * Priority `0` `SOS_FLARE` overtakes queued `FILE_CHUNK` (Priority `3`) and `DTN_BACKGROUND` (Priority `4`) traffic in `OutboundRouterLoop`.
  * Works even if GPS fix fails (sends last-known GPS or `"GPS Unavailable"` + battery % instead of crashing).
  * Duplicate SOS reception across multiple neighbors displays once in `Received Nearby Flares` with lowest observed hop count.

#### `S11`: Route Trace & Transfer Inspector Sheet (`S11RouteTraceSheet.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S11"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S11` | **Build Step:** Step 5 & Step 7
* **Inputs / Controls:** Chronological delivery timeline (`Created` → `BT Relay` → `Bridge Upload` → `Server Dispatch` → `Delivered`), DTN `copies_left` pill, File chunk progress (`received_chunks / total_chunks`, SHA-256 status), Manual `"Retry / Resume Transfer"` button.
* **Backend / Data:** Observes `messages` (`route_trace` JSON array) and `file_transfers` (`received_bitmap`) for selected `msg_id`.
* **Cross-Verification Checks:**
  * Dual-Bridge delivery (Scenario 3) accurately logs all hops (`Local Queued`, `Bridge G1 Upload`, `Server Lease Match`, `Bridge G2 Delivery`, `Target ACK`).
  * Interrupted Wi-Fi Direct transfer updates chunk progress live on resume and finishes at `100% SHA-256 Verified`.

#### `S12`: LoRa Hardware Setup Sheet (`S12LoraSetupSheet.kt`)
* **Prototype Ref:** `mrgram_screens_prototype.html` (`data-screen="S12"`) | **Blueprint Ref:** `MRGRAM_BUILD_BLUEPRINT.md` §3 `S12` | **Build Step:** Step 8
* **Inputs / Controls:** USB-OTG & BLE scan for supported SX1262/ESP32 LoRa boards, Regional Band picker (`IN865`, `EU868`, `US915`), `"Send Range Test Ping"` button.
* **Backend / Data:** `LoraBridgeAdapter` implements `PhysicalTransport` interface so `OutboundRouterLoop` can route `< 200 byte` SOS/texts over sub-GHz if BLE/Wi-Fi Direct yield zero peers.
* **Cross-Verification Checks:**
  * Unplugging USB-OTG LoRa dongle mid-session degrades gracefully back to BLE/DTN without crashing `MeshDaemonService`.

---

## 4. Detailed Step-by-Step Implementation & Verification Tasks

Execute these steps strictly in order. Each task lists its **Subagent Role**, **Target Files**, **Contract**, and **Exit Verification**.

### Step 1: Project Skeleton, Shared Test Vectors, Crypto Core, SQLite & Onboarding (`S1`–`S3`, `S9`)
* **Task 1.1 (`Protocol & Crypto Agent`):** Create `test-vectors/` (`e2ee_vectors.json`, `cbor_packets.json`, `tag_rotation_vectors.json`) and implement `KeystoreVault.kt`, `CryptoManager.kt`, `RotatingTagGenerator.kt`, `PowStamp.kt`, `PacketModels.kt`, `CborCodec.kt`.
  * *Verify:* Unit tests match `test-vectors/` byte-for-byte; `dest_tag` rotates deterministically every `3600s` (with `±1` window tolerance on receiver decryption to handle clock skew).
* **Task 1.2 (`Local Data & Repo Agent`):** Create `MrGramDatabase.kt` with all Room entities (`contacts`, `messages`, `neighbor_routes`, `gateway_table`, `seen_packets`, `dtn_outbox`, `file_transfers`, `local_channels`, `bridge_config`, `identity`) + DAOs + Repositories.
  * *Verify:* Room migration & CRUD unit tests pass in-memory.
* **Task 1.3 (`Compose UI Agent`):** Build `MrGramNavGraph.kt`, `S1WelcomeScreen.kt`, `S2PermissionsScreen.kt`, `S3PresetScreen.kt`, `S9QrContactScreen.kt`, and `S7SettingsScreen.kt` (Key Backup section).
  * *Verify:* Launch Gate routes missing identity → `S1 → S2 → S3`; returning user with missing BLE permission → `S2`.
* **Step 1 Mandatory Exit Gate (`QA Agent`):** On 2 physical Android phones in **Airplane Mode**, complete `S1–S3`, scan each other's QR on `S9`, verify `verified_via_qr = true` in DB, and pass automated E2EE round-trip test.

### Step 2: Foreground Service & 1-Hop BLE Chat (`S4`, `S6` Peers, `S8`)
* **Task 2.1 (`Mesh Daemon Agent`):** Implement `MeshDaemonService.kt`, `BleAdvertiserLoop.kt` (MrGram 128-bit Service UUID + 6B ephemeral node ID + flags), `BleScannerLoop.kt` (hardware scan filter + 45s stale pruning), and `GattTransport.kt` (chunked GATT write/notify for packets up to 32 KB + `seen_packets` LRU check).
* **Task 2.2 (`Compose UI Agent`):** Build `GlobalStatusStrip.kt`, `BottomNavBar.kt`, `S4ChatsScreen.kt`, `S8ConversationScreen.kt` (text send/receive + status badges), and `S6RadarBridgeScreen.kt` (live nearby peer list).
* **Step 2 Mandatory Exit Gate (`QA Agent`):** Two phones in Airplane Mode + Bluetooth ON discover each other in `< 5s` and exchange 20 bidirectional encrypted messages with zero crashes when screen is locked for 10 minutes.

### Step 3: Multi-Hop Routing, Anti-Flood Safety, Crowd Channels (`S5`) & SOS Flare (`S10`)
* **Task 3.1 (`Mesh Daemon Agent`):** Implement `OutboundRouterLoop.kt` (Priority Queue `0..4`), `neighbor_routes` distance-vector updates, `hop_limit` decrementing, `RateLimiter.kt` (per-neighbor token bucket), and jittered controlled flooding (`20–120ms`).
* **Task 3.2 (`Compose UI Agent`):** Build `S5ChannelsScreen.kt` (`#topic` hash subscription + hop slider) and `S10SosFlareScreen.kt` (1.5s hold trigger + nearby flare feed + `S4` pinned SOS banner).
* **Step 3 Mandatory Exit Gate (`QA Agent`):** Arrange 3 offline phones (`A` — `B` — `C`, with `A` & `C` out of direct BLE range). `A` sends 1-on-1 text, `#channel` post, and `SOS_FLARE` to `C` via `B`. Verify `C` receives all 3, `seen_packets` drops loops, and flooding 50 dummy packets from a test sender triggers `RateLimiter` without crashing `B`.

### Step 4: Cloud Relay Server & Single-Bridge Flow (Scenario 2)
* **Task 4.1 (`Cloud Server Agent`):** Implement `server/` (`Fastify`, `ws` `SocketManager.ts`, `PostgresMailbox.ts`, `FcmNotifier.ts`, `DirectoryRoutes.ts`), validating all CBOR/JSON envelopes against `test-vectors/`.
* **Task 4.2 (`Mesh Daemon Agent` + `Compose UI Agent`):** Implement `BeaconLeaseLoop.kt` (`GW_BEACON` every `30s` when online & Bridge ON; `gateway_table` lowest-hop gradient selection when offline), Bridge MB/battery quota enforcement, `DELIVERY_ACK` reverse routing, and `S6` Bridge sliders.
* **Step 4 Mandatory Exit Gate (`QA Agent`):** Offline Phone `A` → Relay `B` → Bridge `C` (4G/Wi-Fi) → Cloud Server → Online Phone `D` receives message and returns `DELIVERY_ACK` to `A`. Confirm setting Bridge Mode = `Off` or Battery `< batteryFloor` on `C` stops `GW_BEACON` within `30s`.

### Step 5: Dual-Bridge Reachability Leases & Route Trace (`S11`, Scenario 3)
* **Task 5.1 (`Cloud Server Agent`):** Implement `RedisLeaseStore.ts` (`SETEX` 10-minute TTL, keeping top 2 `{gw_id, hop_distance}` per `server_routing_token`) and `MessageDispatcher.ts` (`BRIDGE_DELIVER` push + `REACH_FAILED` fallback to `mailbox_queue`).
* **Task 5.2 (`Mesh Daemon Agent` + `Compose UI Agent`):** Implement `REACH_LEASE` signed upstream emission every `3m` (or on Bridge switch) and reverse `BRIDGE_DELIVER` mesh routing down `gateway_table`/`neighbor_routes`. Build `S11RouteTraceSheet.kt` and full 5-stage `DeliveryStatusBadge.kt` in `S8`.
* **Step 5 Mandatory Exit Gate (`QA Agent`):** Offline Zone A (`A` → Bridge `G1`) → Server → Bridge `G2` → Offline Zone B (`R` → Target `D`) delivers end-to-end with zero direct BLE between Zone A and Zone B; `S11` shows full 5-stage trace. Move `D` out of `G2` range and verify `REACH_FAILED` cleanly falls back to `mailbox_queue`.

### Step 6: Total Blackout DTN Store-Carry-Forward (Scenario 4)
* **Task 6.1 (`Mesh Daemon Agent`):** Implement `DtnSyncLoop.kt` (`dtn_outbox` 48h TTL, priority eviction, `BLOOM_REQ / BLOOM_RES` exchange, Spray-and-Wait `copies_left = 3`, 60s per-peer sync cooldown) and `ConnectivityWatcher.kt` (auto-flush `dtn_outbox` + pull `mailbox_queue` on `NET_CAPABILITY_VALIDATED`).
* **Task 6.2 (`Compose UI Agent`):** Hook `S6` DTN Carrier Queue card + *"Helped deliver N messages"* stats and `S4`/`S8` `DTN Queued` indicators.
* **Step 6 Mandatory Exit Gate (`QA Agent`):** Turn internet OFF on all phones. `A` queues message → passing phone `M` syncs via `BLOOM_REQ/RES` (`copies_left` decrements `3 → 2`) → `M` leaves area and enables Wi-Fi → `M` silently uploads to Server and `Target` receives message.

### Step 7: High-Speed Files, Thumbnails & Opus Voice (`S8`, `S11`)
* **Task 7.1 (`Mesh Daemon Agent`):** Implement `FileTransferManager.kt`: `FILE_OFFER / FILE_ACCEPT` over BLE upgrading automatically to Android Nearby Connections / `WifiP2pManager` for payloads `> 32 KB`, `32 KB` SHA-256 chunking, `received_bitmap` resume (`FILE_RESUME`), `< 15 KB` WebP thumbnail preview generation, and `12–16 kbps` 5s Opus voice recording/playback.
* **Task 7.2 (`Compose UI Agent`):** Wire `S8` attachment picker (photo, file, GPS pin, hold-to-record 5s Opus) + thumbnail card and `S11` live chunk progress bar + Resume button.
* **Step 7 Mandatory Exit Gate (`QA Agent`):** Send 5 MB image between two offline phones; separate phones at ~50% transfer; bring back together and verify `FILE_RESUME` sends only remaining chunks and passes SHA-256 verification.

### Step 8: Jammer Hardening, Pre-Trip Sync (`S7`) & Optional LoRa (`S12`)
* **Task 8.1 (`Mesh Daemon & Crypto Agents`):** Enable BLE 5.0 Coded PHY (`PHY_LE_CODED`) feature-detected fallback, enforce `PowStamp` verification on all public `#channel` broadcasts, and verify rotating MAC + rotating `dest_tag` via BLE packet sniffer.
* **Task 8.2 (`Cloud Server & UI Agents`):** Implement `GET /api/v1/directory/sync` for `S7` Pre-Trip Offline Sync and `LoraBridgeAdapter.kt` + `S12LoraSetupSheet.kt`.
* **Step 8 Mandatory Exit Gate (`QA Agent`):** 8-hour Foreground Service battery & stability soak test passes; spam flood test (`100 pkts/s`) throttled by `RateLimiter`; Pre-Trip Sync enables offline E2EE chat without QR scan; LoRa board unplug/replug handles gracefully.

---

## 5. Cross-Verification Matrix (End-to-End Scenarios ↔ Screens ↔ Pass Criteria)

Use this matrix during QA and before declaring any milestone complete:

| Scenario / Capability | Prototype Visual Ref | Active Daemon Loops & Server Components | Screens Cross-Verified | Mandatory Verification Assertions |
| :--- | :--- | :--- | :--- | :--- |
| **Scenario 1: Local BT Mesh** | `mrgram_routing_visualizer.html` (`1. Local Mesh`) | Loop 1 (BLE) + Loop 3 (`neighbor_routes`) + `seen_packets` | `S4`, `S5`, `S8`, `S10`, `S11` | `A → B → C` offline works; `S4` shows `K BT hops`; `S8` updates `Queued → Relayed → Delivered`; zero loops. |
| **Scenario 2: Bridge → Online** | `mrgram_routing_visualizer.html` (`2. Bridge → Online`) | Loop 1 + Loop 2 (`GW_BEACON`) + Loop 3 + `SocketManager` + `FcmNotifier` | `S4`, `S6`, `S8`, `S11` | Offline sender follows lowest-hop `GW_BEACON`; Bridge enforces `S6` MB/battery caps; `S8` reaches `Delivered`; `S11` logs Bridge hop. |
| **Scenario 3: Dual-Bridge** | `mrgram_routing_visualizer.html` (`3. Dual-Bridge Offline`) | Loop 2 (`REACH_LEASE`) + `RedisLeaseStore` + `MessageDispatcher` | `S4`, `S6`, `S8`, `S11` | Target's offline cluster registers lease via `G2`; Server routes `G1 → Server → G2 → Target`; `REACH_FAILED` falls back to Postgres mailbox. |
| **Scenario 4: Blackout DTN** | `mrgram_routing_visualizer.html` (`4. Total Blackout`) | Loop 3 (`dtn_outbox`) + Loop 4 (`BLOOM_REQ/RES`) + Loop 5 (`ConnectivityWatcher`) | `S4`, `S6`, `S8`, `S11` | `copies_left` stops at 0; `S6` shows `Carrying N`; carrier auto-uploads on internet return; Server delivers & clears mailbox. |
| **Scenario 5: Direct Online** | N/A (Direct Cloud) | Loop 3 (WSS Direct) + `SocketManager` | `GlobalStatusStrip`, `S4`, `S8` | Top strip green; skips BLE multi-hop for chat delivery; deduplicates by `msg_id` if BLE also ran. |
| **Large Files & Voice** | `MRGRAM_ARCHITECTURE.md` §6 | `FileTransferManager` (BLE → Wi-Fi Direct) | `S8`, `S11` | Thumbnail `< 15 KB` arrives first; full file resumes on reconnect; `S11` shows exact chunk % & SHA-256 pass; 5s Opus clip `< 12 KB`. |
| **SOS Emergency Flare** | `mrgram_screens_prototype.html` (`S10`) | Loop 3 (Priority `0`) + Loop 4 + Server | `GlobalStatusStrip`, `S4`, `S10` | 1.5s hold prevents false triggers; overtakes file chunks; carries GPS + battery %; pins banner on `S4` & lists in `S10`. |
| **Offline QR & Pre-Trip Sync** | `mrgram_screens_prototype.html` (`S7`, `S9`) | `CryptoManager` + `DirectoryRoutes` | `S1`, `S7`, `S9`, `S8` | Offline QR verifies `Ed25519` sig & opens E2EE chat; Pre-Trip Sync caches keys while online for later offline use. |

---

## 6. Live Progress & Context-Handoff Ledger (Keep Updated!)

> **Instructions for Agents:** Update this table immediately when any task or step passes its exit gate. On resume or restart, read this table first to know the exact ground truth.

```yaml
current_phase: "Step 10.1 Audited & Hardened Production Gate PASSED (TS 25/25, Android 99/99 across 28 suites, 5.8M R8 APK + 8.8M AAB)"
active_step: "Step 10 — Persistent Push Tokens, WS/Directory Rate Guards, Offline Pin UX, Signing & CI ([~] Release Candidate 1.0.0-rc2 Audited & Hardened)"
next_exact_task: "Commit Step 10/10.1, deploy server container (`server/docker-compose.yml`), supply release keystore env/properties for signed APK/AAB, and run optional physical ADB QA"
blocking_issues: "Physical ADB device checks (BLE Coded PHY range, 8h soak, USB-OTG SX1262 LoRa) and production release keystore credentials remain environment-dependent"
last_verified_gate: "Step 10.1 Hardened Gate PASSED (2026-12-29): Server Vitest 25/25 (incl. S10.1-H1 live /ws 4008/4002 & S10.1-H2 PostgresFcmTokenStore SQL) + typecheck + tsc build, Android Gradle 99/99 across 28 suites (0 failures/errors/skipped, incl. Step10ProductionHardeningTest), ruby-yaml CI validation, app-debug.apk (24M), R8 app-release-unsigned.apk (5.8M), app-release.aab (8.8M)"
```

| Step | Title | Target Screens | Status | Verified Date | Notes / Commit Ref |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Step 1** | Crypto Core, Test Vectors, SQLite & Onboarding | `S1`, `S2`, `S3`, `S7` (Backup), `S9` | `[~] Automated Pass (Hardened)` | 2026-12-22 | Commit `5901a02` — TS 7/7, Android 29/29 |
| **Step 2** | Foreground Service & 1-Hop BLE Chat | `GlobalStrip`, `BottomNav`, `S4`, `S6`, `S8` | `[~] Automated Pass (Hardened)` | 2026-12-22 | Commit `82331b7` — TS 7/7, Android 41/41 |
| **Step 3** | Multi-Hop Mesh, Crowd Channels & SOS | `S5`, `S10` | `[~] Simulated 3-Phone QA Pass` | 2026-12-25 | Commit `c1a86a7` — TS 7/7, Android 51/51 (`ThreePhoneEndToEndQaTest`) |
| **Step 4** | Cloud Relay Server & Single-Bridge Flow | `S6` (Bridge Quotas), `S8`, `S7`, `S9` | `[~] Automated Scenario 2 Pass (Hardened)` | 2026-12-25 | Commit `8d92495` — TS 11/11, Android 62/62 (`FourPhoneScenario2QaTest`, `Step4BridgeTest`, `S4-H1..S4-H6`) |
| **Step 5** | Dual-Bridge Reachability Leases & Route Trace | `S8` (5-Stage Ticks), `S11` | `[~] Automated Scenario 3 Pass` | 2026-12-26 | Commit `abdcb98` — TS 15/15 (`relay.test.ts` Scenario 3 + failover), Android 68/68 (`Step5DualBridgeTest`, `FivePhoneScenario3QaTest`, `Step5ViewModelsTest`) |
| **Step 6** | Total Blackout DTN Store-Carry-Forward | `S4`, `S6` (DTN Stats), `S8` | `[~] Automated Scenario 4 Pass (Hardened)` | 2026-12-27 | Commits `f668f32` + `4dda1dc` — TS 17/17 (`vectors.test.ts` + `relay.test.ts`), Android 75/75 (`Step6DtnSyncTest`, `FourPhoneBlackoutScenario4QaTest`, `Step6ViewModelsTest`) |
| **Step 7** | Wi-Fi Direct Files, Thumbnails & Opus Voice | `S8`, `S11` (Chunk Resume) | `[~] Automated 2-Phone Resume Pass (Hardened)` | 2026-12-27 | Commits `20fa99e` + `bc9db1a` — TS 19/19, Android 82/82 (`TwoPhoneFileResumeQaTest`, `Step7TransferHardeningTest`), `S7-H1..S7-H6`, `S7.1-H1..S7.1-H5` |
| **Step 8** | Coded PHY, PoW Hardening, Pre-Trip Sync & LoRa | `S7`, `S12` | `[~] Automated Pass (Hardened)` | 2026-12-28 | Commits `e9d05c5` + `a2f849f` — TS 20/20, Android 91/91, `S8-H1..S8-H6`, `S8.1-H1..S8.1-H5` |
| **Step 9** | Air-Gap QR, Sync Cursor, Docker Server & R8 Release | `S7`, `S9`, `S11` | `[~] Release Gate Passed (Hardened 1.0.0-rc1)` | 2026-12-29 | Commit `672d54b` + `396cdf5` (`S9.1-H1..S9.1-H5`) — TS 20/20, Android 95/95, R8 APK `5.8M` |
| **Step 10** | Persistent Push, WS/API Rate Guards, Pin UX & Signing/CI | `S8`, Server, CI | `[~] Production Gate Passed (Hardened 1.0.0-rc2)` | 2026-12-29 | `S10.1-H1..S10.1-H4` (`createdAtMs` auth timeout, FCM fault isolation, fail-fast keystore check, `LocationPinUtils` validation + CI `bundleRelease`) — TS 25/25, Android 99/99, R8 APK `5.8M`, AAB `8.8M` |
