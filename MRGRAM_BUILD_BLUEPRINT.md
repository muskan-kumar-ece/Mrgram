# MrGram — Exact Architecture Process, Screen Plan, Navigation Map & Build Order

> **Companion to:** `MRGRAM_ARCHITECTURE.md`
> **Purpose:** This document locks down concrete engineering decisions so developers and AI coding agents can move straight from design to implementation without ambiguity: exact tech stack, runtime background processes, all 12 app screens, full navigation graph, and the exact 8-step build sequence.

---

## 1. Locked-In Technology Stack (Concrete Decision)

Because Bluetooth Low Energy (BLE Advertising, GATT Server/Client, Coded PHY), Wi-Fi Direct, and Always-On Foreground Services rely heavily on native OS radio APIs, **build Android-first natively**, paired with a lightweight, high-concurrency Cloud Relay Server.

| Component | Exact Choice | Why This Choice |
| :--- | :--- | :--- |
| **Mobile App UI** | **Kotlin + Jetpack Compose (Material 3)** | Zero bridge overhead to Android Bluetooth/Wi-Fi APIs; clean reactive state via `StateFlow`. |
| **Background Engine** | **Android Foreground Service (`MeshDaemonService`) + Coroutines** | Required on Android so mesh discovery/relaying keeps running when the screen is off. |
| **Local Database** | **Room (SQLite) + EncryptedSharedPreferences / Android Keystore** | ACID persistence for chats, DTN bundles, file chunk bitmaps, and hardware-backed private keys. |
| **Local Radios** | **Android `BluetoothLeAdvertiser` / `BluetoothLeScanner` + GATT + Nearby Connections / `WifiP2pManager`** | BLE handles discovery, beacons, text, and SOS; Nearby/Wi-Fi Direct handles fast offline files. |
| **Wire Serialization** | **CBOR (`kotlinx.serialization.cbor`) or Protobuf** | Binary framing keeps small control/text packets well inside compact BLE payloads. |
| **Cryptography** | **Lazysodium / Tink (`Ed25519`, `X25519`, `XChaCha20-Poly1305`, `BLAKE3/SHA-256`)** | Industry-standard, constant-time, fast on mobile CPUs, works 100% offline. |
| **Cloud Relay Server** | **Node.js (TypeScript) + Fastify + `ws` (WebSockets)** | Fast to build and maintain for AI agents; cleanly handles persistent Bridge & online sockets. |
| **Server State & Queue** | **Redis (TTL Leases & Online Sessions) + PostgreSQL (Encrypted Mailbox)** | Redis auto-expires Reachability Leases (`SETEX`); Postgres safely stores pending E2EE blobs. |
| **Push Wakeup** | **Firebase Cloud Messaging (FCM)** | Wakes up online/Bridge apps silently when a message arrives while socket is idle. |

*(Future iOS Note: Keep the routing, packet framing, and crypto logic inside a pure platform-independent module—or port to Rust via UniFFI later—so iOS can reuse the exact protocol while respecting iOS background `CoreBluetooth` limits.)*

---

## 2. Exact Architecture Process (How the System Runs Live)

### 2.1 Client Runtime Process Architecture (`MeshDaemonService`)

Inside the mobile app, UI screens **never talk directly to Bluetooth or WebSockets**. All radio and routing work runs inside a single persistent **Mesh Daemon** split into 5 cooperative worker loops backed by local Room SQLite:

```mermaid
flowchart TB
    UI["Jetpack Compose UI (Screens S1 - S12)"]
    Repo["Chat & Mesh Repository (StateFlow / Commands)"]

    subgraph Daemon["MeshDaemonService (Android Foreground Service)"]
        L1["Loop 1: BLE Discovery & Advertiser (Continuous Low-Duty Scan + Ad Frame)"]
        L2["Loop 2: Beacon & Lease Ticker (30s GW_BEACON / 3m REACH_LEASE)"]
        L3["Loop 3: Priority Outbound Router (SOS > Control > Text > Voice > Files)"]
        L4["Loop 4: DTN Bloom Sync Worker (Triggered on New Peer Discovery)"]
        L5["Loop 5: Connectivity Watcher (Auto-Flush DTN & Leases on Net Return)"]
        FT["File Transfer Manager (BLE Offer -> Wi-Fi Direct Chunk Pipe)"]
    end

    DB[("Room SQLite + Keystore")]
    Cloud["Cloud Relay Server (Fastify WS + Redis + Postgres)"]

    UI <--> Repo
    Repo <--> DB
    Repo <--> L3
    Repo <--> FT

    L1 <--> DB
    L2 <--> DB
    L3 <--> DB
    L4 <--> DB
    L5 <--> DB
    FT <--> DB

    L2 <-->|"WSS when Online"| Cloud
    L3 <-->|"WSS when Online"| Cloud
    L5 <-->|"WSS Flush on Reconnect"| Cloud
```

### 2.2 Step-by-Step Runtime Lifecycles

1. **Cold Start & Identity Bootstrap Process:**
   * Check Keystore/SQLite for existing `Ed25519` + `X25519` identity keys.
   * If missing -> route user to Onboarding (`S1 → S2 → S3`) and generate keys locally (**zero internet required**).
   * Once permissions are granted, start `MeshDaemonService` as a persistent Android Foreground Service (`connectedDevice` + `dataSync`).
2. **Peer Discovery & Neighbor Routing Process (Loop 1):**
   * Advertise compact BLE packet: `MrGram UUID + 6-byte Ephemeral Node ID + Flags (isBridge, bridgeHopCount)`.
   * Hardware-filter BLE scans by `MrGram UUID`; when a peer appears, update `nearby_peers` (`peer_id`, `rssi`, `isBridge`, `bridgeHopCount`, `last_seen`).
   * Prune peers unseen for > 45 seconds.
3. **Gateway Gradient & Reachability Lease Process (Loop 2):**
   * **If Phone Has Internet AND Bridge Mode = ON:**
     * Keep persistent WSS connection open to Cloud Relay Server.
     * Broadcast `GW_BEACON (hop=0)` every 30s (containing bridge congestion score and `accepts_files` flag).
   * **If Phone Is Offline AND Sees a `GW_BEACON`:**
     * Pick neighbor with lowest `hop_count` to a Bridge and store in `gateway_table`.
     * Every 3 minutes (or immediately if switching to a closer Bridge), sign a `REACH_LEASE` (`server_routing_token -> gw_id, hops, expires_in=10m`) and unicast it up the gradient to the Bridge, which forwards it to the Server.
4. **Outbound Message Send Process (Loop 3):**
   * UI inserts message into `messages` (`status = QUEUED`) and wakes Loop 3.
   * Encrypt payload with recipient's `X25519` public key (`XChaCha20-Poly1305`), compute current rotating `dest_tag`, wrap in `MRGRAM_PKT`.
   * Execute exact priority decision:
     1. **Target Online / I Have Internet:** Send via WSS to Server -> mark `AT_SERVER`.
     2. **Target Known in `neighbor_routes`:** Unicast to `next_hop` via BLE GATT (or trigger `FT` Wi-Fi Direct if payload > 32 KB) -> mark `RELAYED`.
     3. **Active `gateway_table` Route Exists:** Unicast up Bridge gradient -> mark `RELAYED`.
     4. **Packet Is `SOS_FLARE`:** Controlled jittered broadcast (`20–120ms` random delay) to all nearby peers.
     5. **No Path & No Bridge:** Save to `dtn_outbox` (`copies_left = 3`, TTL 48h) -> mark `QUEUED (DTN)`.
5. **Incoming Packet Processing Process:**
   * Check `seen_packets` cache by `packet_id` -> if present, drop immediately.
   * Insert `packet_id` into `seen_packets`.
   * Does `dest_tag` match any of my active rotating tags (or subscribed `#channel` hashes)?
     * **Yes:** Decrypt payload, check `msg_id` deduplication, save to `messages`, fire local notification, send tiny signed `DELIVERY_ACK` back along reverse source/server path.
     * **No:** Check `hop_limit > 0` and per-neighbor token bucket rate limit -> decrement `hop_limit` -> route onward (to Server if I'm an active Bridge within quota, else to next local/gradient hop).
6. **DTN Proximity Sync Process (Loop 4):**
   * Whenever Loop 1 detects a new peer not synced within the last 60s, open a brief BLE GATT session, exchange compact `BLOOM_REQ / BLOOM_RES` bit-arrays of `dtn_outbox` IDs, and copy missing bundles whose `copies_left > 0` (decrementing `copies_left` on transfer).
7. **Internet Reconnection Auto-Flush Process (Loop 5):**
   * OS `ConnectivityManager` triggers `onAvailable` -> open WSS to Cloud Relay -> flush queued `dtn_outbox` bundles + pull waiting envelopes from Server `mailbox_queue` + refresh own online presence.

### 2.3 Cloud Relay Server Process

```mermaid
flowchart LR
    G1["Bridge G1 / Online User"] <-->|"WSS"| WS["WS Connection Manager"]
    G2["Bridge G2 (Zone B)"] <-->|"WSS"| WS
    WS --> Disp["Message Dispatcher"]
    Disp --> CheckOnline{"Target Socket Active?"}
    CheckOnline -- "Yes" --> DirectPush["Push Directly via WSS"]
    CheckOnline -- "No" --> CheckLease{"Redis: Active REACH_LEASE?"}
    CheckLease -- "Yes (e.g. G2)" --> BridgePush["Push BRIDGE_DELIVER to G2"]
    CheckLease -- "No" --> SavePG["Store in Postgres mailbox_queue + Send FCM Wakeup"]

    Redis[("Redis: Online Map + TTL Leases")]
    PG[("Postgres: Users + Mailbox Queue")]
    Disp <--> Redis
    SavePG --> PG
```

---

## 3. Complete Screen Planning (All 12 Screens)

Keep the UI clean, readable in sunlight/emergencies, and obvious to non-technical users. Every screen below has a clear purpose and exact components:

### Phase A: Onboarding & Setup (First Run Only)

| ID | Screen Name | Purpose | Key UI Elements & States |
| :--- | :--- | :--- | :--- |
| **S1** | **Welcome & Offline Identity** | Create cryptographic identity in 5s with **zero internet** | Display Name input, optional Phone/Username (for online discovery), auto-generated key fingerprint badge, **"Create Offline Identity"** button, **"Restore Recovery Phrase"** link. |
| **S2** | **Permissions & Battery Wizard** | Prevent Android from killing Bluetooth mesh in background | 4 step cards with green/amber pills: (1) Nearby Bluetooth Devices, (2) Wi-Fi/Location for P2P Discovery (with clear *"Never tracked"* note), (3) Notifications, (4) Disable Battery Optimization. |
| **S3** | **Mode Preset Picker** | Choose default sharing behavior (skippable) | Two clear cards: **Standard Mesh + Bridge** *(Recommended: share up to 25 MB/day when online)* vs **Strict Offline / Privacy Only** *(Only my chats & SOS)*. |

### Phase B: Main App Shell (Persistent Status Header + 4 Bottom Tabs)

**Global Persistent Top Bar (Visible on S4, S5, S6, S7):**
* **Live Network Status Pill:**
  * Green: `Online + Mesh (5 peers)`
  * Amber: `Offline Mesh (6 peers · Bridge 2 hops)`
  * Red: `Blackout DTN Mode (0 bridges · Carrying 2)`
* **Hold-to-Trigger SOS Button:** Top-right red pill (1.5s hold prevents pocket triggers) -> opens `S10`.

| ID | Screen Name | Purpose | Key UI Elements & States |
| :--- | :--- | :--- | :--- |
| **S4** | **Chats (Home Tab)** | 1-on-1 encrypted chats across online & offline modes | Search bar, pinned active nearby SOS banner (if any), chat rows with **QR-Verified Shield Icon**, last message preview, timestamp, and **Reachability Tag** (`Online`, `Direct BT`, `3 BT hops`, `DTN Queued`). Floating `+` FAB -> `S9`. |
| **S5** | **Crowd Channels Tab** | Serverless local topic rooms for concerts, treks, disasters | List of nearby discovered channels (`#main-stage · 14 msgs`, `#medical-tent · 2 hops`), **"Join / Create `#channel`"** bar, Hop Radius selector (`1–4 hops`). Tapping any channel opens `S8` in Channel Mode. |
| **S6** | **Mesh Radar & Bridge Tab** | Shows mesh live health and gives full control of internet sharing | Top Radar Card: visual node rings (`Direct Peers`, `Multi-hop Peers`, `Nearest Bridge Hops`). Middle **Volunteer Bridge Card**: Mode toggle (`Off` / `SOS + Text` / `Full`), Daily Cellular MB slider (`10–200 MB`), Battery Floor slider (`Pause < 25%`). Bottom **DTN Carrier Card**: queued bundles count + *"Helped deliver X messages"* counter. |
| **S7** | **Settings & Keys Tab** | Identity, backups, offline prep, and radio tuning | Profile + **"Show My QR"** shortcut (`S9`), **Pre-Trip Offline Sync** button (caches contacts' keys & tags before going off-grid), **12-Word Key Backup**, Radio Settings (BLE Coded PHY Long-Range toggle, Wi-Fi Direct auto-upgrade toggle), **LoRa Dongle Setup** (`S12`). |

### Phase C: Chat, Utility & Emergency Screens

| ID | Screen Name | Purpose | Key UI Elements & States |
| :--- | :--- | :--- | :--- |
| **S8** | **Chat / Channel Conversation** | Send & view texts, compressed photos, files, 5s voice, pins | Header: Contact name + live route pill (`1 BT hop` / `Via Bridge G2` / `Online` / `Blackout Queue`). Message bubbles show **5-Stage Delivery Icon** (`Queued` → `Relayed` → `At Bridge` → `At Server` → `Delivered`). Tapping any message opens `S11`. Bottom bar: Text input, Hold-to-Record 5s Opus voice, Attach File/Photo (auto-compress preview), Send Location Pin. |
| **S9** | **Add Contact / QR Handshake** | Add and verify contacts online OR completely offline | 3 clean tabs: **(1) Scan QR** (instant offline E2EE pairing), **(2) My QR Code** (large scannable identity + safety fingerprint), **(3) Find Online** (lookup handle when connected). |
| **S10** | **SOS "Flare" Modal** | Emergency broadcast & nearby distress feed | Top half: Preset emergency chips (`Medical`, `Trapped`, `Lost`, `Safe`), auto-attached GPS + Battery %, **Slide / Hold 1.5s to Broadcast Flare** (Priority `0`, max hops + all bridges + DTN). Bottom half: Live feed of SOS Flares received from nearby phones with distance/hop info. |
| **S11** | **Route Trace & Transfer Sheet** | Inspect exact delivery path & file chunk resume status | Bottom Sheet showing step-by-step hop timeline (`10:02 Queued` -> `10:02 Relayed Peer #3F` -> `10:03 Uploaded by Bridge` -> `10:03 Delivered`), DTN `copies_left`, and chunk bitmap progress (`18/30 chunks via Wi-Fi Direct`). |
| **S12** | **LoRa Transceiver Setup Sheet** | Pair external Sub-GHz LoRa hardware (Phase 4) | USB-OTG / BLE scan for supported LoRa boards, Region Band selector (`IN865`, `EU868`, `US915`), test ping button. |

---

## 4. Screen Navigation Planning

```mermaid
flowchart LR
    Launch(["App Launch"]) --> HasID{"Identity Keys Exist?"}
    HasID -- "No" --> S1["S1: Welcome & Identity"]
    S1 --> S2["S2: Permissions & Battery"]
    S2 --> S3["S3: Mode Preset Picker"]
    S3 --> Shell

    HasID -- "Yes" --> HasPerms{"Critical Permissions OK?"}
    HasPerms -- "No" --> S2
    HasPerms -- "Yes" --> Shell

    subgraph Shell["Main 4-Tab Shell + Global Top Bar"]
        direction TB
        TopBar["Global Status Strip + Hold SOS Button"]
        S4["Tab 1: S4 Chats"]
        S5["Tab 2: S5 Crowd Channels"]
        S6["Tab 3: S6 Mesh Radar & Bridge"]
        S7["Tab 4: S7 Settings & Keys"]
    end

    TopBar -. "Hold 1.5s" .-> S10["S10: SOS Flare Modal"]
    S4 -- "Tap SOS Banner" --> S10
    S4 -- "FAB +" --> S9["S9: Add Contact / QR"]
    S9 -- "Paired" --> S8["S8: Chat Conversation"]
    S4 -- "Tap Chat" --> S8
    S5 -- "Tap / Join Channel" --> S8
    S8 -- "Tap Delivery Status / File" --> S11["S11: Route Trace & Chunks Sheet"]
    S7 -- "My QR" --> S9
    S7 -- "LoRa Hardware" --> S12["S12: LoRa Setup Sheet"]
```

### Navigation Rules
* **Zero Dead Ends:** Every modal (`S9`, `S10`, `S11`, `S12`) uses standard back navigation / swipe-down dismissal back to the calling tab.
* **Emergency Override:** Holding the SOS button from **any** tab or notification opens `S10` immediately—even if permissions for Wi-Fi Direct aren't complete (falls back to whatever radio is available).
* **Deep Links:** Tapping a push/local notification for a new message jumps straight into `S8` with the correct `chat_id` or `channel_id`; tapping an incoming SOS alert notification jumps straight into `S10`.

---

## 5. Exact Build Order (8 Sequential Milestones)

> **Golden Rule for Developers & AI Agents:** Do **not** build Bluetooth, Wi-Fi Direct, Cloud Bridges, DTN, and Encryption simultaneously. Follow this exact 8-step order so every layer is verified on real phones before adding the next layer of complexity.

```mermaid
flowchart LR
    B1["Step 1: Crypto, DB & Onboarding"] --> B2["Step 2: 1-Hop BLE Chat"]
    B2 --> B3["Step 3: Multi-Hop Mesh & SOS"]
    B3 --> B4["Step 4: Cloud Relay & Single Bridge"]
    B4 --> B5["Step 5: Dual-Bridge Leases"]
    B5 --> B6["Step 6: Blackout DTN Mule"]
    B6 --> B7["Step 7: Wi-Fi Direct Files & Opus Voice"]
    B7 --> B8["Step 8: Coded PHY, Security & LoRa"]
```

### Step-by-Step Build Checklist & Exit Criteria

#### Step 1 — Project Skeleton, Crypto Core, SQLite & Onboarding
* **Build:**
  * Android project setup (Kotlin, Jetpack Compose, Hilt, Room SQLite, Keystore) + Server project skeleton (TypeScript, Fastify, `ws`, Postgres, Redis).
  * `CryptoManager`: `Ed25519` signing, `X25519` key exchange, `XChaCha20-Poly1305` AEAD, rotating `dest_tag` derivation, CBOR `MRGRAM_PKT` serializer.
  * Screens `S1` (Identity), `S2` (Permissions), `S3` (Preset), `S9` (Offline QR Show/Scan), `S7` (Key Backup).
* **Exit Check (Must Pass):** Two phones with Airplane Mode ON scan each other's QR codes, save contact keys in Room, and pass unit tests encrypting/decrypting a `MRGRAM_PKT`.

#### Step 2 — Foreground Service & 1-Hop Direct BLE Messaging
* **Build:**
  * `MeshDaemonService` (Android Foreground Service) with hardware-filtered BLE scanning & advertising (`MrGram Service UUID`).
  * BLE GATT Server + GATT Client for reliable 1-hop packet transfer + `seen_packets` cache.
  * Basic `S4` (Chats), `S8` (Text Chat UI), and `S6` (Live Nearby Peer List).
* **Exit Check (Must Pass):** Two phones in Airplane Mode + Bluetooth ON discover each other within 5 seconds and exchange encrypted texts reliably in both directions.

#### Step 3 — Multi-Hop Mesh, Loop Prevention, Crowd Channels & SOS
* **Build:**
  * `neighbor_routes` table (`dest_tag -> next_hop, hop_count, rssi`), `hop_limit` decrementing, jittered flood fallback, and per-neighbor token-bucket rate limiter.
  * `S5` (Crowd Channels `#topic`) and `S10` (SOS Flare Priority `0` broadcast).
* **Exit Check (Must Pass):** Place 3 offline phones in a line (`A` — `B` — `C`) where `A` and `C` are out of direct Bluetooth range. `A` sends a chat and an SOS Flare to `C` via `B`, with zero packet loops or duplicate UI messages.

#### Step 4 — Cloud Relay Server & Single-Bridge Relay (Scenario 2)
* **Build:**
  * Fastify + `ws` Cloud Server + PostgreSQL `mailbox_queue` + FCM wakeups.
  * `GW_BEACON` emission on online phones (with `S6` Bridge Mode daily MB + battery quota sliders).
  * `gateway_table` gradient selection on offline phones + `GW_UP` forwarding + `DELIVERY_ACK` return path.
* **Exit Check (Must Pass):** Offline Phone `A` sends a message -> hops via Phone `B` -> Bridge Phone `C` (with 4G/Wi-Fi) uploads to Cloud Server -> Online Phone `D` receives message and returns `DELIVERY_ACK` back to `A`.

#### Step 5 — Dual-Bridge Reachability Leases & Route Trace (Scenario 3)
* **Build:**
  * Redis `REACH_LEASE` TTL store (`top 2` active bridges per `server_routing_token`).
  * Periodic `REACH_LEASE` background emission from offline phones up their nearest Bridge gradient.
  * Server `BRIDGE_DELIVER` dispatcher down to Target's Bridge -> local mesh hops -> Target.
  * `S11` (Route Trace sheet) and full 5-stage delivery icons in `S8`.
* **Exit Check (Must Pass):** Offline Phone `A` (near Bridge 1) messages Offline Phone `D` (far away, near Bridge 2) with zero direct Bluetooth between the two clusters, and `S11` displays the full multi-stage trace.

#### Step 6 — Total Blackout DTN Store-Carry-Forward (Scenario 4)
* **Build:**
  * `dtn_outbox` SQLite persistence (48h TTL, priority eviction when storage cap reached).
  * Proximity `BLOOM_REQ / BLOOM_RES` exchange + Spray-and-Wait (`copies_left = 3`).
  * `ConnectivityManager` callback to auto-upload queued DTN bundles when signal returns.
* **Exit Check (Must Pass):** Disable internet on all phones. Phone `A` sends message; passing Phone `M` picks up the bundle via BLE; `M` walks away and turns Wi-Fi ON -> bundle auto-uploads to Server and delivers without user action.

#### Step 7 — High-Speed Offline Files, Thumbnails & Opus Voice
* **Build:**
  * `FileTransferManager`: BLE `FILE_OFFER / FILE_ACCEPT` handshake upgrading to Android Nearby Connections / Wi-Fi Direct (`WifiP2pManager`).
  * 32 KB chunking with SHA-256 verification + `received_bitmap` resume support.
  * Auto WebP thumbnail previews + 5-second Opus (`12–16 kbps`) push-to-talk voice clips + compact GPS map pins.
* **Exit Check (Must Pass):** Transfer a 5 MB photo between two offline phones; kill/walk out of range halfway through; reconnect and verify it resumes from ~50% and passes SHA-256 integrity.

#### Step 8 — Jammer Resilience, Privacy Hardening & LoRa Bridge
* **Build:**
  * Enable BLE 5.0 Coded PHY (`PHY_LE_CODED`) long-range mode fallback when available on device hardware.
  * Add lightweight Hashcash Proof-of-Work stamps to public Crowd Channel broadcasts.
  * Build `S7` Pre-Trip Offline Sync + `S12` Optional USB/BLE LoRa transceiver adapter.
  * Run 10–20+ device crowd stress tests and battery-drain profiling.
* **Exit Check (Must Pass):** No battery runaway in 8-hour background Foreground Service test, spam flood dropped cleanly by neighbor rate limiters, and Sealed Sender headers contain zero plaintext identities.
