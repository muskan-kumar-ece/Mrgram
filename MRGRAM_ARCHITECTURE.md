# MrGram — Complete System Architecture & Engineering Specification

> **Purpose of this document:** This is the single source of truth for **MrGram**, an offline-first, hybrid mesh + cloud messenger designed to work without internet in jammed areas, crowded venues, disaster zones, and remote regions. It is written in plain language alongside exact technical specifications so both human developers and AI coding agents can understand and implement every piece without guesswork.

---

## 1. What Is MrGram & Why Does It Exist?

Normal messaging apps (WhatsApp, Telegram, Signal) have one fatal weakness: **every single message must go through the internet**. If cell towers are down, jammed, overloaded in a 50,000-person stadium, or non-existent in remote mountains, those apps become useless.

**MrGram solves this using a "Water Finds a Crack" strategy.** Instead of depending on one connection method, MrGram combines **four layers of communication**:

1. **Direct / Multi-Hop Bluetooth Mesh (Crowd Relay):** Phones pass encrypted messages from phone to phone like passing a note across a classroom until it reaches your friend.
2. **Opportunistic Internet Bridges (Gateways):** If your friend is too far away for Bluetooth, your message hops to *anyone* nearby whose phone happens to have internet. That volunteer phone ("Bridge") uploads the locked message to the MrGram Server.
3. **Dual-Bridge Indirect Delivery (Server → Remote Bridge → Offline Friend):** Even if your friend *also* has no internet, if they are near *another* person with internet, the MrGram Server already knows which Bridge can reach your friend and sends the message back down through that Bridge's Bluetooth mesh.
4. **Total Blackout Mode — Store-Carry-Forward (DTN "Data Mule"):** If *nobody* anywhere nearby has internet right now, phones safely hold the encrypted message in an outbox. As people walk around, phones quietly exchange queued messages when passing each other. The moment *any* carrier walks into cell/Wi-Fi range, the message automatically uploads to the server.

---

## 2. Plain-English Analogy (How Any Beginner Can Picture It)

Imagine a big music festival where cell towers are jammed:

* **Locked Padlocked Envelopes (End-to-End Encryption):** Every message you send is placed inside an unbreakable locked box that **only your friend has the key to open**. Strangers who carry or forward your box can help deliver it, **but they can never open it, read it, or see your real name.**
* **Scenario 1 — Passing Notes in the Crowd (Local Mesh):** You want to message Priya, who is 150 meters away. Bluetooth only reaches ~30 meters. So your phone hands the locked box to Rahul (30m away), Rahul hands it to Sam, Sam hands it to Neha, and Neha hands it to Priya. Zero internet used.
* **Scenario 2 — Finding Someone Near a Window (Single Bridge):** You want to message Mom, who is at home 50 km away with Wi-Fi. Your phone sees no Bluetooth path to Mom, so it follows tiny directional signs ("Gateway Beacons") toward someone standing at the edge of the venue who *does* have 4G signal. That person's phone acts as a mail dropbox and uploads your locked box to the MrGram Server, which delivers it to Mom's phone.
* **Scenario 3 — Two Disconnected Islands (Dual Bridge):** You are at the jammed festival, and your friend Arjun is in a remote mountain village without signal. However, a hiker near Arjun has satellite/4G signal. Earlier, Arjun's phone quietly sent a tiny "calling card" through that hiker to the MrGram Server saying: *"If mail comes for Arjun, drop it with Hiker #42."* So your message goes: **You → Festival Bridge → MrGram Server → Hiker #42 → Arjun (via Bluetooth)**.
* **Scenario 4 — Total Blackout Mail Carrier (DTN Mule):** You are deep inside an underground tunnel or remote trek with *zero* signal anywhere. You hit send. Your phone keeps the locked box, and shares a copy with a stranger walking toward the exit. Twenty minutes later, that stranger steps outside, gets 4G signal, and their phone automatically uploads your message in the background. You didn't even need to wait!

---

## 3. High-Level 5-Layer System Architecture

MrGram is cleanly split into 5 client layers plus 1 lightweight cloud relay server so that changing a radio transport (for example, adding LoRa hardware later) never breaks the chat UI or encryption.

```mermaid
flowchart TB
    subgraph Client["MrGram Mobile App (Android / iOS)"]
        L5["Layer 5: App & UX Layer (Chats, SOS Flare, Crowd Channels, Bridge Mode Settings, Route Trace)"]
        L4["Layer 4: Payload & QoS Engine (Priority Queues, Chunking & Resume, WebP/Opus Compression)"]
        L3["Layer 3: Security & Privacy (E2EE X25519+XChaCha20, Sealed Sender, Rotating Tags, Anti-Spam PoW)"]
        L2["Layer 2: Hybrid Routing Engine (Neighbor Table, Gateway Gradient, DTN Outbox, Bloom Sync, Dedup Cache)"]
        L1["Layer 1: Physical Transport Abstraction"]

        L5 --> L4 --> L3 --> L2 --> L1

        subgraph Radios["Available Transports"]
            T1["BLE 5.0 (Adv / GATT / Coded PHY Long-Range)"]
            T2["Wi-Fi Direct / Wi-Fi Aware (High-Speed Files)"]
            T3["HTTPS / QUIC / WebSocket (When Online)"]
            T4["Optional Sub-GHz LoRa Dongle (USB / BLE)"]
        end

        L1 --> T1
        L1 --> T2
        L1 --> T3
        L1 --> T4
    end

    subgraph Cloud["MrGram Cloud Relay Server"]
        S1["Active WebSocket / Push Dispatcher (Online Users & Bridges)"]
        S2["Reachability Lease Registry (Offline User Tag -> Active Bridge ID + Expiry)"]
        S3["Encrypted Mailbox Queue (Holds Unreachable E2EE Bundles Until TTL)"]
    end

    T3 <-->|"Encrypted Envelopes + Reachability Leases"| S1
    S1 <--> S2
    S1 <--> S3
```

### What Each Layer Owns

| Layer | Plain-English Job | Technical Responsibilities |
| :--- | :--- | :--- |
| **Layer 5: App & UX** | What the user sees and taps | Chat threads, SOS Flare button, local Crowd Channels, Volunteer Bridge quota sliders, 5-stage delivery receipts, offline QR scanner. |
| **Layer 4: Payload & QoS** | Keeps small urgent texts fast and stops big files from clogging the airwaves | Priority queue (`SOS > Control > Text > Voice > File Chunks`), automatic photo/voice compression, 16–64 KB SHA-256 file chunking & resume. |
| **Layer 3: Security & Privacy** | Locks envelopes and prevents crowd tracking or spam floods | Signal/Noise-style E2EE (`X25519` + `XChaCha20-Poly1305`), Sealed Sender, rotating pseudonymous routing tags, per-peer rate limiting, anti-spam Proof-of-Work. |
| **Layer 2: Hybrid Routing** | Decides *how* and *where* every packet travels | Maintains local neighbor table, Gateway Gradient hop distances, DTN Store-Carry-Forward SQLite queue, `packet_id` dedup cache, Bloom-filter inventory sync. |
| **Layer 1: Physical Transports** | Talks to the phone's actual radios | BLE scanning/advertising + GATT + Coded PHY, automatic Wi-Fi Direct/Aware upgrade for large transfers, Internet WebSocket/QUIC, optional LoRa bridge. |
| **Cloud Server** | Traffic controller when internet is involved | Knows which users are directly online, tracks which Bridges can reach offline users via Leases, queues encrypted payloads temporarily. **Never holds decryption keys.** |

---

## 4. The 5 Communication Scenarios (Step-by-Step Flows)

### Scenario 1: Local Direct & Multi-Hop Bluetooth Mesh (Same Offline Area)
**When it happens:** Both sender and receiver are inside the same jammed or remote area and connected directly or through intermediate MrGram phones.

```mermaid
sequenceDiagram
    participant You as You (Offline)
    participant R1 as Relay Phone 1
    participant R2 as Relay Phone 2
    participant Target as Target Friend (Offline)

    Note over You,Target: Target's rotating routing tag is known in local Neighbor Table (3 hops via R1)
    You->>R1: BLE Unicast [MRGRAM_MSG, packet_id=P1, ttl=6, next_hop=R1]
    Note over R1: Checks Seen Cache (new P1), decrements ttl=5
    R1->>R2: BLE Unicast [MRGRAM_MSG, packet_id=P1, ttl=5, next_hop=R2]
    Note over R2: If sending a file (>8 KB), negotiates Wi-Fi Direct upgrade here
    R2->>Target: BLE / Wi-Fi Direct [MRGRAM_MSG, packet_id=P1, ttl=4]
    Target->>R2: Tiny Signed DELIVERY_ACK
    R2->>R1: Forward DELIVERY_ACK
    R1->>You: Forward DELIVERY_ACK (Status: Delivered via 3 BT Hops)
```

* **Why this beats naive flooding:** Because neighbor routing tables remember which neighbor last heard from `Target` (and at what hop count), packets move along a single directed path instead of screaming to all 5,000 phones in the crowd.

---

### Scenario 2: Offline Sender → Bridge → Server → Online Target
**When it happens:** `Target` is outside the Bluetooth mesh, and someone within Bluetooth range of you has cellular/Wi-Fi signal.

```mermaid
sequenceDiagram
    participant You as You (Offline)
    participant R1 as Relay Phone
    participant G1 as Bridge G1 (Has 4G/Wi-Fi)
    participant Srv as MrGram Server
    participant Target as Target Friend (Online)

    G1-->>R1: Periodic GW_BEACON (hop=0)
    R1-->>You: Rebroadcasts GW_BEACON (hop=1)
    Note over You: You know G1 is 2 hops away via R1!
    You->>R1: Unicast [MRGRAM_MSG, mode=GATEWAY_UP]
    R1->>G1: Unicast toward G1 (hop 0)
    Note over G1: Checks user Bridge Quota (battery & MB limit OK)
    G1->>Srv: HTTPS/QUIC Upload [Encrypted Envelope]
    Note over Srv: Target has active WebSocket / Push token
    Srv->>Target: Push E2EE Envelope directly over Internet
    Target->>Srv: Signed DELIVERY_ACK
    Srv->>G1: Forward DELIVERY_ACK
    G1-->>You: Relays DELIVERY_ACK down mesh (Status: Delivered via Cloud)
```

* **Key Enhancement — Gateway Gradient Routing:** Bridges periodically emit a tiny `GW_BEACON`. Phones keep only the lowest hop count toward a Bridge—just like water naturally flows downhill. So `You` don't flood the crowd looking for internet; your phone already knows which neighbor leads "downhill" to a Bridge.

---

### Scenario 3: Dual-Bridge Indirect Delivery (Offline → Bridge → Server → Bridge → Offline)
**When it happens:** *Both* you and your target are offline in completely separate places (e.g., two different jammed zones or remote villages), and each zone has at least one nearby Bridge device with internet.

This answers the hardest design question: **How does the server know an offline target is connected indirectly through a specific internet device?**

```mermaid
sequenceDiagram
    participant Target as Target (Offline Zone B)
    participant RB as Relay B
    participant G2 as Bridge G2 (Online Zone B)
    participant Srv as MrGram Server
    participant G1 as Bridge G1 (Online Zone A)
    participant You as You (Offline Zone A)

    Note over Target,Srv: Step A: Background Reachability Lease Registration (Every ~3-5 min or on Bridge change)
    G2-->>RB: GW_BEACON (hop=0)
    RB-->>Target: GW_BEACON (hop=1)
    Target->>RB: REACH_LEASE [tag=T_rot, gw=G2, hops=2, exp=10m, sig]
    RB->>G2: Forward REACH_LEASE up gradient
    G2->>Srv: Register Lease (T_rot -> G2, expires in 10m)

    Note over You,Target: Step B: Sending the Message
    You->>G1: Mesh hops -> Bridge G1 [MRGRAM_MSG for T_rot]
    G1->>Srv: Upload Encrypted Envelope
    Note over Srv: Lookup T_rot -> Found active Lease via Bridge G2!
    Srv->>G2: Push Encrypted Envelope over WebSocket/Push
    G2->>RB: Mesh Unicast down to Target (2 hops)
    RB->>Target: Deliver Encrypted Envelope
    Target->>RB: Signed DELIVERY_ACK -> G2 -> Srv -> G1 -> You
```

* **What if Target moved away from `G2` before the lease expired?**
  * The Server keeps the **top 2 most recent active Leases** (or falls back to the Encrypted Mailbox Queue until `Target` sends a fresh Lease or comes online).
  * `G2` reports `REACH_FAILED` if `Target` is no longer reachable locally, preventing stale retries.

---

### Scenario 4: Total Blackout Mode — Store-Carry-Forward (DTN "Data Mule")
**When it happens:** You are in a dead zone or full RF blackout where **no** local path to `Target` exists AND **no** Bridge with internet is reachable right now.

```mermaid
sequenceDiagram
    participant You as You (Total Blackout)
    participant Mule as Passerby Phone (Offline, Moving)
    participant Srv as MrGram Server
    participant Target as Target (Online or Later Reachable)

    Note over You: No local path, no Gateway beacon found -> Save to DTN Outbox (TTL 48h, copies_left=3)
    You-->>Mule: Proximity Detected via BLE Scan
    You->>Mule: BLOOM_SYNC_REQ (compact bit-array of queued msg hashes)
    Mule->>You: BLOOM_SYNC_RES (lists missing bundles Mule can carry)
    You->>Mule: Transfer Encrypted Bundle (decrement copies_left=2)
    Note over Mule: Mule physically walks/drives out of jammed/remote zone
    Note over Mule: Mule regains 4G / Wi-Fi!
    Mule->>Srv: Auto-Upload all queued DTN Bundles in background
    Srv->>Target: Deliver Message (or store in Server Mailbox until Target connects)
```

* **Why bounded "Spray-and-Wait" (`copies_left = 3 to 5`) matters:** If every passing phone copied every message endlessly, storage and Bluetooth airtime would fill up. Giving each bundle a small replication budget (e.g., hand copies to at most 4 distinct mobile carriers) achieves high delivery probability with minimal battery and storage waste.

---

### Scenario 5: Normal Direct Internet Mode (Seamless Fallback)
**When it happens:** Both phones currently have normal internet.
* MrGram behaves like a fast cloud messenger (direct HTTPS/QUIC/WebSocket via Server), avoiding unnecessary Bluetooth traffic, while optionally keeping low-duty-cycle BLE listening enabled if the user wants to help bridge messages for nearby offline strangers.

---

## 5. Exact Routing Decision Flowchart (For Implementers)

Every MrGram device executes this exact decision logic whenever it creates a new outbound message or receives a transit packet from a neighbor:

```mermaid
flowchart TD
    Start["Packet Arrives or Created Locally"] --> CheckDedup{"packet_id in Seen Cache?"}
    CheckDedup -- "Yes" --> Drop["Drop Duplicate"]
    CheckDedup -- "No" --> AddCache["Add packet_id to LRU Seen Cache"]

    AddCache --> IsForMe{"dest_tag matches My Rotating Tag?"}
    IsForMe -- "Yes" --> Decrypt["Decrypt E2EE Payload & Verify Sender Sig"]
    Decrypt --> MsgDedup{"msg_id already delivered?"}
    MsgDedup -- "Yes" --> SendAckOnly["Send ACK if needed, Discard duplicate UI copy"]
    MsgDedup -- "No" --> ShowUI["Save to Chat DB, Show in UI, Send DELIVERY_ACK"]

    IsForMe -- "No (Transit / Outbound)" --> CheckTTL{"hop_limit > 0 and not expired?"}
    CheckTTL -- "No" --> DropExpired["Drop Expired Packet"]

    CheckTTL -- "Yes" --> HasNet{"Do I have Internet & Bridge Mode Enabled?"}
    HasNet -- "Yes" --> UploadSrv["Upload to MrGram Server (check Bridge Quota)"]
    UploadSrv --> AlsoLocal{"Is Target known locally at <= 2 hops?"}
    AlsoLocal -- "Yes" --> SendLocalFast["Also forward locally for instant offline delivery"]
    AlsoLocal -- "No" --> DoneBridge["Wait for Server Dispatch / ACK"]

    HasNet -- "No" --> CheckLocalTable{"Target in Local Neighbor Table?"}
    CheckLocalTable -- "Yes" --> UnicastLocal["Unicast to next_hop (BLE or Wi-Fi Direct for files)"]
    CheckLocalTable -- "No" --> CheckGW{"Active Gateway Gradient <= max_hops?"}

    CheckGW -- "Yes" --> UnicastGW["Unicast toward best Bridge (lowest hop_count)"]
    CheckGW -- "No" --> CheckUrgency{"Is Packet SOS_FLARE or Route Discovery?"}

    CheckUrgency -- "Yes" --> JitterFlood["Controlled Flood (random 20-120ms jitter backoff)"]
    CheckUrgency -- "No" --> StoreDTN["Store in DTN Outbox (Bloom-sync with passing peers)"]
```

---

## 6. File & Media Transfer Architecture (BLE + Wi-Fi Direct Hybrid)

Sending a 5 MB photo or PDF over raw multi-hop Bluetooth Low Energy (BLE) fails in real life because BLE real-world throughput is small (~10–100 KB/s) and drops whenever two people walk 20 meters apart.

MrGram solves this with **Dual-Transport Negotiation + Resumable Chunking**:

```mermaid
sequenceDiagram
    participant A as Sender Node
    participant B as Next-Hop / Receiver Node

    Note over A: Compresses image (e.g., WebP 40 KB preview + full file split into 32 KB SHA-256 chunks)
    A->>B: BLE GATT: FILE_OFFER [transfer_id, total_size, chunk_count, preview_bytes]
    B->>A: BLE GATT: FILE_ACCEPT [have_bitmap, wifi_direct_supported=true, p2p_pin]
    Note over A,B: Both devices spin up offline Wi-Fi Direct / Wi-Fi Aware link (10-50+ Mbps)
    A->>B: Wi-Fi Direct TCP: FILE_CHUNK #0..#N (only missing chunks from bitmap)
    Note over A,B: Connection drops at 65%! No problem.
    B->>A: Later reconnect (BLE or Wi-Fi): FILE_RESUME [have_bitmap=0..65%]
    A->>B: Sends only remaining 35% chunks
    B->>A: Verify SHA-256 of assembled file -> Send FILE_COMPLETE_ACK
```

### Key File-Transfer Rules
1. **Payload Size Routing Thresholds:**
   * `< 1 KB` (Text, SOS coordinates, ACKs, Leases): Sent directly over **BLE** (or BLE Extended Advertising).
   * `1 KB – 32 KB` (Opus voice clips, WebP thumbnail previews): Sent over **BLE GATT**, or Wi-Fi Direct if available.
   * `> 32 KB` (Photos, PDFs, Documents): **Auto-upgrades to Wi-Fi Direct / Wi-Fi Aware** hop-by-hop, or only travels over direct/1-2 hop fast links + Internet Bridges so slow BLE relays don't choke.
2. **Progressive Media UX:** Send a **tiny 5–15 KB preview thumbnail** immediately with the message so the receiver sees the photo right away; fetch the full-resolution file asynchronously or on tap.
3. **Voice Notes (Walkie-Talkie Style):** Encode at **12–16 kbps Opus** (`~1.5–2 KB per second`). A 5-second voice note is under 10 KB—small enough to hop cleanly even without Wi-Fi Direct!

---

## 7. Jammer & Harsh RF Environment Resilience

Understanding what jammers block is critical to making accurate promises to users:

| Jammer / Interference Type | Effect on Radios | How MrGram Survives It |
| :--- | :--- | :--- |
| **Cellular Jammer** (700 MHz – 3.5 GHz) | Kills 3G/4G/5G cell towers; **does NOT block 2.4 GHz Bluetooth or Wi-Fi** | MrGram's BLE Mesh + Wi-Fi Direct operates normally across the crowd; any device outside the jammer perimeter acts as a Bridge. |
| **Crowd RF Congestion** (50,000 phones in a stadium) | High 2.4 GHz packet collisions and short range | **BLE Adaptive Frequency Hopping (AFH)** dodges busy channels; **BLE 5.0 Coded PHY (Long Range S=2/S=8)** adds Forward Error Correction to recover corrupted packets; unicast gradient routing avoids broadcast storms. |
| **Broadband 2.4 GHz Jammer** | Degrades or blocks Bluetooth & Wi-Fi inside jam radius | **DTN Store-Carry-Forward** queues messages until carriers step outside the jam radius; optional **Sub-GHz LoRa External Dongle (433/868/915 MHz)** bypasses 2.4 GHz interference entirely for multi-km emergency text. |
| **Zero-RF Emergency Fallback** | Total RF silence or hardware failure | **QR-Code / NFC Air-Gap Handoff** (optional): display an encrypted message bundle as animated QR codes for a nearby trusted phone to scan and carry out! |

---

## 8. End-to-End Security, Privacy & Anti-Abuse Design

When strangers carry your packets, security cannot be an afterthought.

### Cryptographic Design
1. **Identity Keys (`Ed25519` + `X25519`):** Generated once on-device. Verified either via the MrGram Server directory (when online) or **face-to-face QR code scan** (100% offline).
2. **End-to-End Payload Encryption:** Every message and file chunk is encrypted using **X25519 ECDH + HKDF + XChaCha20-Poly1305** (or Signal Double Ratchet for forward secrecy).
   * **What Relays & Bridges see:** Only the routing header (`packet_id`, `dest_tag`, `hop_limit`, `priority`, `ttl_expiry`).
   * **What the MrGram Server sees:** Only `dest_tag`, active Bridge routing metadata, and an opaque encrypted blob. **The server cannot read messages, filenames, or group contents.**
3. **Privacy-Preserving Routing Tags (Sealed Sender):**
   * Never broadcast raw phone numbers, emails, or permanent user IDs in Bluetooth headers—otherwise attackers in a protest or crowd can track everyone's location.
   * Instead, sender and receiver derive **time-rotating pseudonymous routing tags**:
     `dest_tag = HMAC-SHA256(shared_rendezvous_secret, floor(unix_time / 3600))` (truncated to 8–12 bytes).
   * Only the intended recipient (and the server if registered for Bridge lookup using a blind server routing token) recognizes which tags belong to them!

### Anti-Spam & Resource Protection
* **Per-Neighbor Token Bucket:** If a rogue phone floods 100 packets/second, neighbors immediately throttle and ignore it.
* **Lightweight Proof-of-Work (Hashcash) on Public Floods:** Public broadcasts (like Crowd Channels or discovery floods) require a tiny CPU puzzle (~20–50ms on a phone). Normal users never notice 50ms when sending a text, while spammers cannot flood thousands of fake messages per second.
* **Bridge Mode Consent & Quotas:** Internet-connected devices never bridge strangers' traffic silently without user control. Users choose:
  * *Bridge Mode:* Off / Text & SOS Only / Full (including small files)
  * *Daily Cellular Cap:* e.g., 25 MB/day (Unlimited on Wi-Fi)
  * *Battery Floor:* Auto-pause bridging below 25% battery

### Security Threat Matrix

| Attack / Threat | Impact Without Defense | MrGram Defense |
| :--- | :--- | :--- |
| **Relay / Bridge snoops traffic** | Reads private chats/files | End-to-End `XChaCha20-Poly1305` encryption + encrypted filenames |
| **Passive BLE sniffer tracks users** | Maps who is near whom in a crowd | Rotating pseudonymous `dest_tag` + randomized BLE MAC rotation |
| **Fake `GW_BEACON` "Blackhole" attack** | Attacker claims `hop=0` to internet and drops all packets | Signed Bridge capability attestations + multi-path fallback + failure timeout switches to 2nd-best Bridge or DTN |
| **Replay attack** | Re-sends old message packets endlessly | `seen_packet_cache` + signed timestamps inside encrypted payload |
| **Battery-drain spam flood** | Attacker floods 10,000 dummy packets | Per-neighbor rate limits + PoW stamp on unaddressed broadcasts |

---

## 9. Wire Protocol & Data Schemas (AI-Agent Implementation Spec)

> **For AI Agents implementing MrGram:** Encode wire packets efficiently using **CBOR** or **Protocol Buffers (Protobuf)** over BLE/Wi-Fi Direct (binary framing keeps BLE packets compact). JSON equivalents below define the exact fields.

### 9.1 Core Packet Envelope (`MRGRAM_PKT`)

```json
{
  "v": 1,
  "type": "MSG | GW_BEACON | REACH_LEASE | BLOOM_REQ | BLOOM_RES | FILE_OFFER | ACK | SOS_FLARE",
  "packet_id": "16-byte-uuid-or-blake3",
  "msg_id": "16-byte-idempotent-message-id",
  "priority": 0,
  "hop_count": 1,
  "hop_limit": 7,
  "created_at": 1797916200,
  "expires_at": 1798089000,
  "copies_left": 3,
  "dest_tag": "12-byte-rotating-tag-or-channel-hash",
  "route_hint": "LOCAL | GATEWAY_UP | GATEWAY_DOWN | DTN",
  "pow_nonce": 48291,
  "payload_ciphertext": "base64-encrypted-e2ee-blob-with-sealed-sender-and-auth-tag"
}
```
* **Priority values:** `0 = SOS_FLARE` (highest), `1 = CONTROL/ACK/LEASE`, `2 = TEXT/VOICE`, `3 = FILE_CHUNK`, `4 = DTN_BACKGROUND`.

### 9.2 Gateway Beacon (`GW_BEACON`)

```json
{
  "type": "GW_BEACON",
  "gw_id": "ephemeral-bridge-id",
  "seq": 1042,
  "hop_count": 0,
  "max_hops": 4,
  "accepts_files": false,
  "congestion_score": 15,
  "ttl_sec": 90
}
```

### 9.3 Reachability Lease (`REACH_LEASE`) — Solves Dual-Bridge Server Lookup

```json
{
  "type": "REACH_LEASE",
  "server_routing_token": "rotating-blind-token-for-target",
  "gw_id": "bridge-g2-server-session-id",
  "hop_distance": 2,
  "issued_at": 1797916200,
  "expires_at": 1797916800,
  "target_sig": "ed25519-signature-over-lease-fields"
}
```

### 9.4 Local Client SQLite Tables (Minimum Required)

| Table | Purpose |
| :--- | :--- |
| `contacts` | `user_id`, `display_name`, `ed25519_pub`, `x25519_pub`, `shared_rendezvous_secret`, `verified_via_qr` |
| `messages` | `msg_id` (PK), `chat_id`, `sender_id`, `body_or_media_ref`, `status` (`QUEUED`, `RELAYED`, `AT_BRIDGE`, `AT_SERVER`, `DELIVERED`), `route_trace`, `timestamp` |
| `neighbor_routes` | `dest_tag` (PK), `next_hop_peer_id`, `hop_count`, `rssi`, `last_seen_at` |
| `gateway_table` | `gw_id` (PK), `next_hop_peer_id`, `hop_count`, `accepts_files`, `congestion_score`, `expires_at` |
| `seen_packets` | `packet_id` (PK), `seen_at` (LRU/TTL pruned after 24–72h) |
| `dtn_outbox` | `packet_id` (PK), `raw_packet_blob`, `priority`, `copies_left`, `expires_at`, `byte_size` |
| `file_transfers` | `transfer_id` (PK), `file_path`, `sha256_root`, `chunk_size`, `total_chunks`, `received_bitmap` |

### 9.5 Cloud Server Tables (Minimum Required)

| Table | Purpose |
| :--- | :--- |
| `active_connections` | `server_routing_token` / `gw_id` → WebSocket/QUIC session ID + push notification token |
| `reachability_leases` | `server_routing_token` → `[{gw_id, hop_distance, expires_at}]` (keep top 2 freshest leases) |
| `mailbox_queue` | `msg_id` (PK), `server_routing_token`, `opaque_e2ee_blob`, `expires_at` (deleted once delivered & ACKed) |

---

## 10. Mobile OS Realities (Critical Caveats for Developers & AI Agents)

Anyone building MrGram on real smartphones must handle OS restrictions upfront:

1. **Android Implementation Notes:**
   * **Foreground Service Required:** Android kills background Bluetooth scanning within minutes unless you run a Foreground Service (`connectedDevice` / `dataSync` foreground service type on Android 14+) with a clear user notification (*"MrGram Mesh Active — 4 peers nearby"*).
   * **Hardware Scan Filters:** Always scan using MrGram's dedicated 128-bit **BLE Service UUID** filter so the Bluetooth chip wakes the CPU only when another MrGram device is nearby.
   * **Manufacturer Battery Killers:** Samsung, Xiaomi, Oppo, and Vivo aggressively pause background apps. Prompt users to exempt MrGram from battery optimization when enabling Always-On Mesh or Bridge Mode.
   * **Nearby Connections / Wi-Fi Direct:** Works great on Android for high-speed offline file transfers without manual Wi-Fi hotspot passwords.

2. **iOS Implementation Notes:**
   * **Strict Background BLE Limits:** On iOS, when the app is backgrounded or the screen is locked, `CoreBluetooth` throttles scanning heavily and removes custom service data from advertisements (moving UUIDs into an overflow area).
   * **Practical Architecture Decision:** Treat Android devices (and foregrounded iPhones) as primary multi-hop mesh relays/Bridges, while backgrounded iOS devices wake via `CoreBluetooth` state restoration + Apple `MultipeerConnectivity` when the app is open.

---

## 11. Standout Features That Make MrGram a Complete Product

1. **One-Tap SOS "Flare" Mode:**
   * Sends a priority-`0` emergency packet containing last-known GPS coordinates, battery level, and preset condition tag (*"Medical" / "Trapped" / "Safe - Need Pickup"*).
   * Bypasses normal rate limits and automatically spreads to every reachable peer and Bridge.
2. **Local Crowd Channels (Serverless Geo-Rooms):**
   * Users in the same area can join public topic hashes like `#main-stage`, `#camp-north`, or `#rescue-updates` capped at 2–3 hops—zero phone numbers, internet, or friend requests needed.
3. **Volunteer "Bridge Mode" Dashboard:**
   * Lets users toggle internet sharing cleanly with battery/data guardrails and shows motivating impact stats (*"You bridged 38 offline messages today"*).
4. **Pre-Trip Offline Contact Sync & In-Person QR Verification:**
   * Before going trekking or to an event, tap *"Sync Offline Keys"* to cache contacts' public keys and rotating tags. In the field, scan a stranger's QR code offline to start an E2EE chat instantly.
5. **5-Stage Delivery Ticks & "How My Message Traveled" Route Trace:**
   * Clear visual states: `Queued Locally` → `Hopped via Bluetooth` → `Uploaded by Bridge` → `At Server` → `Delivered`.
   * Users can tap any delivered message to see its journey: e.g., `You → 2 BT hops → Bridge → Cloud → 1 BT hop → Friend`.
6. **Offline Map Pins & Micro Voice Notes:**
   * Share lightweight GPS pin packets (~100 bytes) rendered onto cached offline vector maps, plus 5-second Opus voice notes (~8–10 KB).

---

## 12. Phased Build Roadmap (Ready for AI Coding Agents)

If you hand this document to coding agents, build MrGram in **4 clean milestones**:

* **Phase 1 — Local BLE Mesh + E2EE Core (MVP):**
  * Identity key generation (`Ed25519` / `X25519`), QR contact exchange, BLE advertising/GATT discovery, `seen_packets` deduplication, multi-hop text messaging, and 1-tap SOS Flare.
* **Phase 2 — Bridges & Cloud Server (Including Dual-Bridge Leases):**
  * Lightweight Cloud Relay Server (WebSocket + Push + Lease Registry), `GW_BEACON` gradient beacons, `REACH_LEASE` registration, Bridge Mode battery/MB quotas, and 5-stage ACKs.
* **Phase 3 — Total Blackout DTN & High-Speed Files:**
  * SQLite `dtn_outbox`, Bloom-filter proximity sync, bounded Spray-and-Wait replication, automatic BLE-to-Wi-Fi Direct upgrade, resumable SHA-256 chunking, WebP thumbnails, and Opus voice notes.
* **Phase 4 — Hardening & Extreme Resilience:**
  * BLE 5.0 Coded PHY Long-Range mode, Sealed Sender rotating routing tags, Proof-of-Work anti-spam, Crowd Channels, and optional USB/BLE LoRa transceiver plugin.
