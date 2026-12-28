package com.mrgram.daemon

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.PowStamp
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.RouteHint
import com.mrgram.daemon.ble.BleAdvertPayload
import com.mrgram.daemon.ble.BleAdvertiserLoop
import com.mrgram.daemon.ble.BlePhyCapabilities
import com.mrgram.daemon.ble.BlePhyMode
import com.mrgram.daemon.ble.BleScannerLoop
import com.mrgram.daemon.ble.PeerRegistry
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

/**
 * Step 8 Automated Exit Verification (`S8-H1`..`S8-H6`):
 * - `S8-H1`: BLE 5.0 Coded PHY capability probing & graceful 1M fallback
 * - `S8-H2`: Zero-PII Sealed Sender BLE & CBOR header audit
 * - `S8-H3`: Crowd Channel BLAKE3 PowStamp validation + 100 pkt/s spam flood throttling preserving Priority-0 SOS
 * - `S8-H5`: Optional USB-OTG/BLE LoRaBridgeAdapter KISS framing, band selection, 220 B MTU, & mid-session detach recovery
 * - `S8-H6`: 8-hour stability soak & 20-node crowd stress bounded memory/DB verification
 */
@RunWith(RobolectricTestRunner::class)
class Step8ResilienceTest {

    private lateinit var ctx: Context
    private lateinit var dbAlice: MrGramDatabase
    private lateinit var dbRelay: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class SimulatedLoraDriver(
        private var connectedHardwarePresent: Boolean = true,
    ) : LoraLinkDriver {
        val sentFrames = ArrayList<ByteArray>()
        var currentBand: LoraBand = LoraBand.IN865
        var closed = false
        private val _rx = MutableSharedFlow<ByteArray>(extraBufferCapacity = 16)
        override val incomingKissFrames: Flow<ByteArray> = _rx

        override suspend fun scanDevices(): List<LoraDeviceDescriptor> =
            if (connectedHardwarePresent) {
                listOf(LoraDeviceDescriptor("usb:/dev/ttyUSB0", "Heltec V3 SX1262", LoraConnectionMode.USB_OTG, 0x10C4, 0xEA60))
            } else {
                emptyList()
            }

        override suspend fun open(device: LoraDeviceDescriptor, band: LoraBand): Boolean {
            if (!connectedHardwarePresent) return false
            currentBand = band
            closed = false
            return true
        }

        override suspend fun setBand(band: LoraBand): Boolean {
            if (!connectedHardwarePresent) return false
            currentBand = band
            return true
        }

        override suspend fun sendRawFrame(kissBytes: ByteArray): Boolean {
            if (!connectedHardwarePresent || closed) return false
            sentFrames.add(kissBytes)
            return true
        }

        override suspend fun sendPing(band: LoraBand): LoraPingResult? =
            if (connectedHardwarePresent && !closed) LoraPingResult(band, -84, 9.0, 12L, System.currentTimeMillis()) else null

        suspend fun injectIncoming(rawPkt: ByteArray) {
            _rx.emit(LoraKissCodec.encodeFrame(rawPkt))
        }

        fun simulateUnplug() {
            connectedHardwarePresent = false
        }

        override suspend fun close() {
            closed = true
        }
    }

    @Before
    fun setUp() {
        ctx = ApplicationProvider.getApplicationContext()
        dbAlice = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
        dbRelay = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
    }

    @After
    fun tearDown() {
        dbAlice.close()
        dbRelay.close()
    }

    @Test
    fun `S8-H1 Coded PHY feature probe and graceful 1M fallback operate without crashing`() {
        val advertiser = BleAdvertiserLoop(ctx)
        val scanner = BleScannerLoop(ctx)
        val caps: BlePhyCapabilities = advertiser.queryPhyCapabilities()
        assertNotNull(caps)
        // Must gracefully return false (adapter disabled/absent in test sandbox) in 1M fallback without throwing
        assertFalse(advertiser.start(ByteArray(6) { 0x01 }, isBridge = false, preferCodedPhy = true))
        assertEquals(BlePhyMode.STANDARD_1M, advertiser.activePhyMode)
        assertEquals(BlePhyMode.STANDARD_1M, scanner.activeScanPhyMode)
        advertiser.stop()
        scanner.stop()
    }

    @Test
    fun `S8-H2 BLE advert and CBOR packet headers contain zero plaintext PII`() = runTest {
        val secretName = "Priya_Secret_Name_9911"
        val secretPhone = "+919876543210"
        val secretFile = "passport_scan_private.pdf"

        val idAlice = IdentityRepository(dbAlice.identityDao(), FakeVault()).apply {
            createIdentity(secretName, handle = "priya_hidden", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        }
        val idRelay = IdentityRepository(dbRelay.identityDao(), FakeVault()).apply {
            createIdentity("BobTarget", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 20).toByte() }), nowEpochSec = 100L)
        }

        val engineAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao())
        val noop = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val chatAlice = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), idAlice, engineAlice, noop, MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao()))
        val bobContact = (chatAlice.pairFromQrUri(idRelay.buildSignedQrUri(), 100L) as QrPairResult.Success).contact

        val dmFrame = engineAlice.prepareOutboundText(bobContact.userId, "Meet at gate: $secretFile / $secretPhone", nowSec = 10_000L)
        val wireStr = String(dmFrame.wireBytes, Charsets.ISO_8859_1)
        assertFalse(wireStr.contains(secretName))
        assertFalse(wireStr.contains("priya_hidden"))
        assertFalse(wireStr.contains(secretPhone))
        assertFalse(wireStr.contains(secretFile))
        assertFalse(wireStr.contains(bobContact.userId))

        val advertBytes = BleAdvertPayload(ephemeralNodeId = ByteArray(6) { 0x5A }, isBridge = true, bridgeHopCount = 1).encode()
        assertEquals(8, advertBytes.size)
        val advStr = String(advertBytes, Charsets.ISO_8859_1)
        assertFalse(advStr.contains(secretName))
        assertFalse(advStr.contains(bobContact.userId))
    }

    @Test
    fun `S8-H3 enforces Hashcash PowStamp on Crowd Channels and throttles 100 pkt_per_s flood while passing Priority 0 SOS`() = runTest {
        val idAlice = IdentityRepository(dbAlice.identityDao(), FakeVault()).apply {
            createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        }
        val idRelay = IdentityRepository(dbRelay.identityDao(), FakeVault()).apply {
            createIdentity("Relay", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 30).toByte() }), nowEpochSec = 100L)
        }

        val engineAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao(), dbAlice.neighborRouteDao(), dbAlice.localChannelDao(), dbAlice.sosFlareDao())
        val engineRelay = DirectMessageEngine(dbRelay.identityDao(), dbRelay.contactDao(), dbRelay.messageDao(), dbRelay.seenPacketDao(), dbRelay.neighborRouteDao(), dbRelay.localChannelDao(), dbRelay.sosFlareDao())
        dbRelay.localChannelDao().upsert(com.mrgram.data.local.entities.LocalChannelEntity("rescue", HexUtils.toHex(com.mrgram.core.crypto.RotatingTagGenerator.deriveChannelTag("rescue")), 2, 100L, 100L))

        // 1) Forged non-zero PoW nonce MUST be rejected cryptographically
        val validChan = engineAlice.prepareChannelText("rescue", "All clear at gate 2", nowSec = 10_000L)
        val validPkt = CborCodec.decodePacket(validChan.wireBytes)
        var forgedNonce = 1L
        while (PowStamp.verify(DirectMessageEngine.channelPowInput(validPkt.destTag, validPkt.msgId, validPkt.createdAt), forgedNonce, DirectMessageEngine.CHANNEL_POW_BITS)) {
            forgedNonce++
        }
        val forgedWire = CborCodec.encodePacket(validPkt.copy(packetId = ByteArray(16) { 0x77 }, powNonce = forgedNonce))
        val forgedRes = engineRelay.handleIncomingFrame(forgedWire, "Spammer", "SP:AM", nowSec = 10_001L)
        assertTrue("Forged PoW nonce must be dropped", forgedRes is IncomingPacketResult.Dropped)

        val validRes = engineRelay.handleIncomingFrame(validChan.wireBytes, "Alice", "AA:01", nowSec = 10_001L)
        assertTrue("Valid PoW channel msg must be accepted", validRes is IncomingPacketResult.ChannelMessageReceived)

        // 2) 100 pkts/s spam flood from one neighbor throttles excess packets while SOS Priority-0 breaks through
        val floodPeer = "AA:FF:00:11:22:33"
        var dropped = 0
        var accepted = 0
        val tBaseMs = 2_000_000L
        for (i in 0 until 100) {
            val spamWire = CborCodec.encodePacket(
                MrGramPacket(
                    v = 1,
                    type = PacketType.MSG,
                    packetId = ByteArray(16) { i.toByte() }.also { it[15] = (i ushr 8).toByte() },
                    msgId = ByteArray(16) { (i + 10).toByte() },
                    priority = 2,
                    hopCount = 0,
                    hopLimit = 4,
                    createdAt = tBaseMs / 1000L,
                    expiresAt = tBaseMs / 1000L + 3600L,
                    copiesLeft = 1,
                    destTag = ByteArray(12) { 0x33 },
                    routeHint = RouteHint.LOCAL,
                    powNonce = 0L,
                    payloadCiphertext = ByteArray(24) { 0x11 },
                )
            )
            val rx = engineRelay.handleIncomingFrame(spamWire, "Spam", floodPeer, nowSec = tBaseMs / 1000L, nowMs = tBaseMs + i * 10L)
            if (rx is IncomingPacketResult.Dropped) dropped++ else accepted++
        }
        assertTrue("Token bucket must allow initial burst <= 18 packets across 1s and drop >= 80 spam packets (dropped=$dropped)", dropped >= 80 && accepted <= 20)

        // Immediately after flooding, Priority-0 SOS from same neighbor STILL bypasses rate limiter!
        val (_, sosFrame) = engineAlice.prepareSosFlare("Medical", DeviceTelemetry(12.9, 77.6, 40), nowSec = tBaseMs / 1000L + 1L)
        val sosRx = engineRelay.handleIncomingFrame(sosFrame.wireBytes, "Spam", floodPeer, nowSec = tBaseMs / 1000L + 1L, nowMs = tBaseMs + 1_000L)
        assertTrue("Priority-0 SOS must bypass per-neighbor rate cap", sosRx is IncomingPacketResult.SosReceived)
    }

    @Test
    fun `S8-H5 LoRaBridgeAdapter KISS framing, regional band switch, 220B MTU, and mid-session USB unplug degrade gracefully`() = runBlocking {
        // 1) KISS frame corruption / escape roundtrip
        val raw = byteArrayOf(0xC0.toByte(), 0xDB.toByte(), 0x01, 0x02, 0xC0.toByte(), 0x44)
        val encoded = LoraKissCodec.encodeFrame(raw)
        assertTrue(LoraKissCodec.decodeFrame(encoded)!!.contentEquals(raw))
        val corrupted = encoded.copyOf().also { it[3] = (it[3].toInt() xor 0xFF).toByte() }
        assertNull(LoraKissCodec.decodeFrame(corrupted))

        val adapter = LoraBridgeAdapter(ctx)
        val simDriver = SimulatedLoraDriver(connectedHardwarePresent = true)
        adapter.setDriverForTesting(simDriver)

        val devices = adapter.scanTransceivers()
        assertEquals(1, devices.size)
        assertTrue(adapter.connect(devices.first()))
        assertTrue(adapter.isConnected())

        assertTrue(adapter.selectBand(LoraBand.EU868))
        assertEquals(LoraBand.EU868, simDriver.currentBand)
        assertNotNull(adapter.sendRangeTestPing())

        // Incoming LoRa frame decodes into adapter.incomingFrames
        val collected = ArrayList<ByteArray>()
        val rxReady = kotlinx.coroutines.CompletableDeferred<Unit>()
        val rxJob = launch(kotlinx.coroutines.Dispatchers.Default) {
            withTimeout(5_000L) {
                (adapter.incomingFrames as SharedFlow<ByteArray>)
                    .onSubscription { rxReady.complete(Unit) }
                    .take(1)
                    .toList(collected)
            }
        }
        rxReady.await()
        val testPayload = ByteArray(140) { 0x5E }
        simDriver.injectIncoming(testPayload)
        rxJob.join()
        assertTrue(collected.single().contentEquals(testPayload))

        // Oversized >220 B payload rejected cleanly without dropping connection
        assertFalse(adapter.sendPacket(ByteArray(LoraBridgeAdapter.MAX_LORA_PAYLOAD_BYTES + 1)))
        assertTrue(adapter.isConnected())
        assertTrue(adapter.sendPacket(ByteArray(180) { 0x2A }))

        // Simulate physical USB-OTG unplug mid-session -> TX fails safely, adapter marks disconnected for BLE/DTN fallback
        simDriver.simulateUnplug()
        assertFalse(adapter.sendPacket(ByteArray(64) { 0x11 }))
        assertFalse(adapter.isConnected())
        assertEquals(LoraConnectionMode.DISCONNECTED, adapter.status.value.mode)
        assertEquals(0, adapter.scanTransceivers().size)
    }

    @Test
    fun `S8-H6 8-hour stability soak and 20-node crowd stress keep caches, PeerRegistry, and RateLimiter bounded`() = runTest {
        val registry = PeerRegistry()
        val engine = DirectMessageEngine(
            dbAlice.identityDao(),
            dbAlice.contactDao(),
            dbAlice.messageDao(),
            dbAlice.seenPacketDao(),
            dbAlice.neighborRouteDao(),
            dbAlice.localChannelDao(),
            dbAlice.sosFlareDao(),
            dbAlice.dtnOutboxDao(),
            dbAlice.gatewayDao(),
        )

        val t0Sec = 100_000L
        var firstPktIdHex = ""
        // Simulate 8 hours (28,800s) stepped every 30 minutes across 20 crowd peers
        for (tick in 0..16) {
            val nowSec = t0Sec + tick * 1_800L
            val nowMs = nowSec * 1000L

            for (nodeIdx in 0 until 20) {
                val peerAddr = "AA:BB:CC:DD:EE:${nodeIdx.toString(16).padStart(2, '0')}"
                val nodeHex = "0000000000${nodeIdx.toString(16).padStart(2, '0')}"
                registry.onPeerSeen(nodeHex, peerAddr, -65 - (nodeIdx % 20), isBridge = nodeIdx == 0, bridgeHopCount = nodeIdx % 3, nowMs = nowMs)

                val pid = ByteArray(16) { ((tick * 20 + nodeIdx) and 0xFF).toByte() }.also { it[0] = tick.toByte(); it[1] = nodeIdx.toByte() }
                if (tick == 0 && nodeIdx == 0) firstPktIdHex = HexUtils.toHex(pid)
                // Receive a packet from each crowd node every tick
                val pkt = MrGramPacket(
                    v = 1,
                    type = PacketType.MSG,
                    packetId = pid,
                    msgId = ByteArray(16) { nodeIdx.toByte() },
                    priority = 2,
                    hopCount = 1,
                    hopLimit = 5,
                    createdAt = nowSec,
                    expiresAt = nowSec + 3600L,
                    copiesLeft = 1,
                    destTag = ByteArray(12) { nodeIdx.toByte() },
                    routeHint = RouteHint.LOCAL,
                    powNonce = 0L,
                    payloadCiphertext = ByteArray(32) { 0x42 },
                )
                engine.handleIncomingFrame(CborCodec.encodePacket(pkt), "Node$nodeIdx", peerAddr, nowSec = nowSec, nowMs = nowMs)
            }

            engine.pruneOldData(nowSec = nowSec)
            registry.pruneStale(nowMs = nowMs + 60_000L) // Prune stale peers after 60s inactivity
        }

        // After 8h + final 60s prune, PeerRegistry is completely clean and RateLimiter + neighborRoutes stayed bounded
        assertEquals(0, registry.snapshotSortedBySignal().size)
        val retainedRoutes = dbAlice.neighborRouteDao().observeAll().first()
        assertTrue("Route retention 15m cap must prune stale 8h routes cleanly (got ${retainedRoutes.size})", retainedRoutes.size <= 20)
        assertTrue(dbAlice.seenPacketDao().hasSeen(firstPktIdHex))

        // Advance past exact SEEN_RETENTION_SEC window -> seen_packets + neighbor_routes prune completely
        engine.pruneOldData(nowSec = t0Sec + com.mrgram.daemon.ble.BleConstants.SEEN_RETENTION_SEC + 60L)
        assertFalse(dbAlice.seenPacketDao().hasSeen(firstPktIdHex))
        assertEquals(0, dbAlice.neighborRouteDao().observeAll().first().size)
    }

    @Test
    fun `S8_1 KissStreamAccumulator reassembles 64B USB chunks and coalesced multi-frame bursts`() = runBlocking {
        val adapter = LoraBridgeAdapter(ctx)
        val rxFlow = MutableSharedFlow<ByteArray>(extraBufferCapacity = 16)
        adapter.setDriverForTesting(object : LoraLinkDriver {
            override val incomingKissFrames: Flow<ByteArray> = rxFlow
            override suspend fun scanDevices() = listOf(LoraDeviceDescriptor("usb:/dev/ttyUSB0", "Heltec V3", LoraConnectionMode.USB_OTG))
            override suspend fun open(device: LoraDeviceDescriptor, band: LoraBand) = true
            override suspend fun setBand(band: LoraBand) = true
            override suspend fun sendRawFrame(kissBytes: ByteArray) = true
            override suspend fun sendPing(band: LoraBand): LoraPingResult? = null
            override suspend fun close() {}
        })

        val dev = adapter.scanTransceivers().first()
        assertTrue(adapter.connect(dev))

        val collected = ArrayList<ByteArray>()
        val rxReady = kotlinx.coroutines.CompletableDeferred<Unit>()
        val collectJob = launch(kotlinx.coroutines.Dispatchers.Default) {
            withTimeout(5_000L) {
                (adapter.incomingFrames as SharedFlow<ByteArray>)
                    .onSubscription { rxReady.complete(Unit) }
                    .take(3)
                    .toList(collected)
            }
        }
        rxReady.await()

        // 1) Fragmented 160-byte packet across 64-byte USB bulk reads
        val bigPayload = ByteArray(160) { ((it * 7) and 0xFF).toByte() }
        val encodedBig = LoraKissCodec.encodeFrame(bigPayload)
        var offset = 0
        while (offset < encodedBig.size) {
            val end = minOf(encodedBig.size, offset + 64)
            rxFlow.emit(encodedBig.copyOfRange(offset, end))
            offset = end
        }

        // 2) Two back-to-back packets coalesced in one read transfer
        val p2 = "LoRa burst two".toByteArray(Charsets.UTF_8)
        val p3 = "LoRa burst three".toByteArray(Charsets.UTF_8)
        rxFlow.emit(LoraKissCodec.encodeFrame(p2) + LoraKissCodec.encodeFrame(p3))

        collectJob.join()
        assertEquals(3, collected.size)
        assertTrue(collected[0].contentEquals(bigPayload))
        assertTrue(collected[1].contentEquals(p2))
        assertTrue(collected[2].contentEquals(p3))
        adapter.disconnect()
    }

    @Test
    fun `S8_1 LoRa duty-cycle backoff blocks 15s retransmission spam and RateLimiter caps 5000 MAC bursts at 2048`() {
        // 1) LoRa 120s backoff check via OutboundDeliveryTracker
        val tracker = com.mrgram.daemon.ble.OutboundDeliveryTracker()
        val msgId = "deadbeef01020304"
        val t0 = 1_000_000L
        assertTrue(tracker.canAttemptTarget(msgId, MeshDaemonService.LORA_SUB_GHZ_TARGET, t0, MeshDaemonService.LORA_RETRY_BACKOFF_MS))
        tracker.recordAttempt(msgId, MeshDaemonService.LORA_SUB_GHZ_TARGET, t0)

        // 15s, 60s, and 119s later must still remain suppressed
        assertFalse(tracker.canAttemptTarget(msgId, MeshDaemonService.LORA_SUB_GHZ_TARGET, t0 + 15_000L, MeshDaemonService.LORA_RETRY_BACKOFF_MS))
        assertFalse(tracker.canAttemptTarget(msgId, MeshDaemonService.LORA_SUB_GHZ_TARGET, t0 + 60_000L, MeshDaemonService.LORA_RETRY_BACKOFF_MS))
        assertFalse(tracker.canAttemptTarget(msgId, MeshDaemonService.LORA_SUB_GHZ_TARGET, t0 + 119_999L, MeshDaemonService.LORA_RETRY_BACKOFF_MS))

        // At 120s cooldown expiry, next LoRa retry is allowed again
        assertTrue(tracker.canAttemptTarget(msgId, MeshDaemonService.LORA_SUB_GHZ_TARGET, t0 + 120_000L, MeshDaemonService.LORA_RETRY_BACKOFF_MS))

        // 2) RateLimiter hard cap under 5,000 random-MAC Sybil flood
        val limiter = RateLimiter()
        for (i in 0 until 5_000) {
            limiter.allowNeighborPacket("AA:BB:CC:${(i ushr 16) and 0xFF}:${(i ushr 8) and 0xFF}:${i and 0xFF}", priority = 2, nowMs = t0 + i)
        }
        assertEquals(RateLimiter.MAX_TRACKED_NEIGHBORS, limiter.trackedNeighborCount())
    }
}
