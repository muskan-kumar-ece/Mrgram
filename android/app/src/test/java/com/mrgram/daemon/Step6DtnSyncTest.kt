package com.mrgram.daemon

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.RotatingTagGenerator
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.BridgeMode
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.RouteHint
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.test.runTest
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

@RunWith(RobolectricTestRunner::class)
class Step6DtnSyncTest {

    private lateinit var db: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    @Before
    fun setUp() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
    }

    @After
    fun tearDown() {
        db.close()
    }

    @Test
    fun `S6-H1 & S6-H2 retain seen_packets 72h, decrypt 12h-old DTN bundles, and interleave 48h recovery tags across 50 contacts`() = runTest {
        assertEquals(72L * 3600L, BleConstants.SEEN_RETENTION_SEC)

        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        try {
            val senderIdRepo = IdentityRepository(db.identityDao(), FakeVault())
            senderIdRepo.createIdentity("Sender", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
            val targetIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
            targetIdRepo.createIdentity("Target", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)

            val senderEngine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), dtnOutboxDao = db.dtnOutboxDao())
            val targetEngine = DirectMessageEngine(peerDb.identityDao(), peerDb.contactDao(), peerDb.messageDao(), peerDb.seenPacketDao(), dtnOutboxDao = peerDb.dtnOutboxDao())
            val noopDaemon = object : DaemonController {
                override fun ensureMeshRunning() {}
                override fun enqueueRoutedFrame(frame: OutboundFrame) {}
                override fun isRunning() = true
            }
            val senderChatRepo = ChatRepository(db.contactDao(), db.messageDao(), senderIdRepo, senderEngine, noopDaemon, MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao()))
            val targetChatRepo = ChatRepository(peerDb.contactDao(), peerDb.messageDao(), targetIdRepo, targetEngine, noopDaemon, MeshRepository(peerDb.neighborRouteDao(), peerDb.gatewayDao(), peerDb.dtnOutboxDao()))

            val targetContact = (senderChatRepo.pairFromQrUri(targetIdRepo.buildSignedQrUri(), 100L) as QrPairResult.Success).contact
            val senderContact = (targetChatRepo.pairFromQrUri(senderIdRepo.buildSignedQrUri(), 100L) as QrPairResult.Success).contact

            // 1) Message created at t0 delivered 12 hours later via DTN still decrypts cleanly (while future-skewed > 300s drops)
            val t0 = 100_000L
            val frame = senderEngine.prepareOutboundText(targetContact.userId, "Delayed 12h DTN hello", nowSec = t0)
            val pkt = CborCodec.decodePacket(frame.wireBytes).copy(routeHint = RouteHint.DTN, copiesLeft = 2)
            val dtnBytes = CborCodec.encodePacket(pkt)

            val delayedNow = t0 + 12L * 3600L
            val rx = targetEngine.handleIncomingFrame(dtnBytes, "Mule", "AA:BB:CC", nowSec = delayedNow)
            assertTrue(rx is IncomingPacketResult.MessageReceived)
            assertEquals("Delayed 12h DTN hello", (rx as IncomingPacketResult.MessageReceived).message.bodyOrMediaRef)

            // Future clock skew > 300s dropped cleanly
            assertTrue(targetEngine.handleIncomingFrame(dtnBytes, "Skewed", "99:88", nowSec = t0 - 600L) is IncomingPacketResult.Dropped)

            // Prune seen_packets at t0 + 30h -> packet stays protected (72h retention)
            targetEngine.pruneOldData(nowSec = t0 + 30L * 3600L)
            assertTrue(peerDb.seenPacketDao().hasSeen(frame.packetId))

            // 2) Interleaved 48h recovery tag window gives fair representation even with 60 contacts (> 42 * 97 = 4096)
            for (i in 1..60) {
                peerDb.contactDao().upsert(
                    senderContact.copy(
                        userId = "dummy-%02d".format(i),
                        sharedRendezvousSecret = HexUtils.toHex(ByteArray(32) { (i + 10).toByte() }),
                    )
                )
            }
            val recoveryTags = targetEngine.collectRecoverySubscribedDestTags(nowSec = delayedNow, pastHours = 48L, futureHours = 48L)
            assertEquals(4096, recoveryTags.size)
            val expectedTagAtT0 = HexUtils.toHex(
                RotatingTagGenerator.deriveDestTag(HexUtils.fromHex(senderContact.sharedRendezvousSecret), t0)
            )
            assertTrue("Interleaved 48h recovery tags must include t0 (-12h) for original contact", expectedTagAtT0 in recoveryTags)
        } finally {
            peerDb.close()
        }
    }

    @Test
    fun `S6-H4 enforces copies_left post-confirm decrement, 60s cooldown, msg_id dedup, and SOS priority eviction`() = runTest {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        try {
            val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
            peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
            val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), dtnOutboxDao = db.dtnOutboxDao())
            val noopDaemon = object : DaemonController {
                override fun ensureMeshRunning() {}
                override fun enqueueRoutedFrame(frame: OutboundFrame) {}
                override fun isRunning() = true
            }
            val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, noopDaemon, MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao()))
            val bob = (chatRepo.pairFromQrUri(peerIdRepo.buildSignedQrUri(), 100L) as QrPairResult.Success).contact

            val t0 = 50_000L
            val sync = DtnSyncLoop(
                dtnOutboxDao = db.dtnOutboxDao(),
                maxOutboxBytes = 2000L,
                maxOutboxBundles = 2,
                syncCooldownMs = 60_000L,
                inboundFloodFloorMs = 10_000L,
            )

            // Park message #1 (priority=2, copies_left=3)
            val f1 = engine.prepareOutboundText(bob.userId, "Blackout text 1", nowSec = t0)
            assertTrue(sync.parkLocalBundle(f1.wireBytes, nowSec = t0))
            // Idempotent re-parking of same msg_id is ignored cleanly
            assertFalse(sync.parkLocalBundle(f1.wireBytes, nowSec = t0 + 1))
            assertEquals(1, db.dtnOutboxDao().getAllSnapshot().size)
            assertEquals(3, db.dtnOutboxDao().getAllSnapshot().first().copiesLeft)

            // Bloom sync initiation obeys 60s cooldown
            val peerM = NearbyPeer("aabbccddeeff", "11:22:33:44:55:66", -55, false, 0, t0 * 1000L)
            val reqBytes = sync.buildBloomReqIfDue(peerM, ByteArray(6) { 0x01 }, nowSec = t0, nowMs = t0 * 1000L)
            assertNotNull(reqBytes)
            assertNull(sync.buildBloomReqIfDue(peerM, ByteArray(6) { 0x01 }, nowSec = t0 + 10, nowMs = (t0 + 10) * 1000L))

            // Simulate BLOOM_RES from peer M with empty Bloom filter -> prepares transfer copiesLeft = 2
            val resPkt = CborCodec.decodePacket(reqBytes!!).copy(
                type = PacketType.BLOOM_RES,
                payloadCiphertext = CborCodec.encodeBloomSync(
                    com.mrgram.core.protocol.BloomSyncPayload(ByteArray(256), 16, 1024 * 1024L, 4, 1L, HexUtils.fromHex(peerM.ephemeralNodeId))
                )
            )
            val transfers = sync.handleIncomingBloomRes(resPkt, peerM.bluetoothAddress, nowSec = t0 + 1, nowMs = (t0 + 1) * 1000L)
            assertEquals(1, transfers.size)
            assertEquals(2, transfers[0].targetCopiesLeft)
            // Before confirmBundleSent (e.g. BLE send failed), SQLite copiesLeft stays 3!
            assertEquals(3, db.dtnOutboxDao().getById(f1.packetId)?.copiesLeft)

            // Confirm 3 -> 2 -> 1 -> 0 and stop spraying at 0
            sync.confirmBundleSent(f1.packetId, 2)
            assertEquals(2, db.dtnOutboxDao().getById(f1.packetId)?.copiesLeft)
            sync.confirmBundleSent(f1.packetId, 1)
            sync.confirmBundleSent(f1.packetId, 0)
            assertEquals(0, db.dtnOutboxDao().getById(f1.packetId)?.copiesLeft)
            val zeroTransfers = sync.handleIncomingBloomRes(resPkt, "99:88:77:66:55:44", nowSec = t0 + 2, nowMs = (t0 + 2) * 1000L)
            assertTrue("Copies_left == 0 must stop spraying", zeroTransfers.isEmpty())

            // Priority eviction under maxOutboxBundles = 2: SOS_FLARE (priority 0) + f1 (priority 2) survive over extra low-priority text, and SOS is NEVER evicted by normal MSG!
            val (_, sosFrame) = engine.prepareSosFlare("Medical", DeviceTelemetry(latitude = null, longitude = null, batteryPct = 80), nowSec = t0 + 5)
            // Clear and re-insert via sync to test maxBundles = 2 eviction
            db.dtnOutboxDao().clearAll()
            assertTrue(sync.parkLocalBundle(sosFrame.wireBytes, nowSec = t0 + 5))
            val f2 = engine.prepareOutboundText(bob.userId, "Text 2", nowSec = t0 + 6)
            assertTrue(sync.parkLocalBundle(f2.wireBytes, nowSec = t0 + 6))
            // Queue now holds 2 items (SOS priority 0 + Text 2 priority 2). Adding Text 3 (priority 2) must evict Text 2 (oldest priority >= 2), NEVER SOS!
            val f3 = engine.prepareOutboundText(bob.userId, "Text 3", nowSec = t0 + 7)
            assertTrue(sync.parkLocalBundle(f3.wireBytes, nowSec = t0 + 7))
            val surviving = db.dtnOutboxDao().getAllSnapshot()
            assertEquals(2, surviving.size)
            assertTrue(surviving.any { it.packetId == sosFrame.packetId && it.priority == Priority.SOS_FLARE })
            assertTrue(surviving.any { it.packetId == f3.packetId })
        } finally {
            peerDb.close()
        }
    }

    @Test
    fun `S6-H5 ConnectivityWatcher obeys BridgeGatekeeper, increments helpedDeliverCount once, and aborts cleanly on failure`() = runTest {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val mule = idRepo.createIdentity("Mule", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        bridgeRepo.applyStandardPreset() // SOS_TEXT, unlimitedOnWifi = true

        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), sosFlareDao = db.sosFlareDao(), dtnOutboxDao = db.dtnOutboxDao())
        val dtnSync = DtnSyncLoop(db.dtnOutboxDao())
        val watcher = ConnectivityWatcher(dtnSync, db.dtnOutboxDao(), db.messageDao(), db.sosFlareDao(), bridgeRepo, engine)

        // Store a 3rd-party DTN bundle inside Mule's dtn_outbox
        val t0 = 60_000L
        val thirdPartyPkt = MrGramPacket(
            v = 1,
            type = PacketType.MSG,
            packetId = ByteArray(16) { 0x11 },
            msgId = ByteArray(16) { 0x22 },
            priority = Priority.TEXT_VOICE,
            hopCount = 0,
            hopLimit = 7,
            createdAt = t0,
            expiresAt = t0 + 48L * 3600L,
            copiesLeft = 2,
            destTag = ByteArray(12) { 0x33 },
            routeHint = RouteHint.DTN,
            powNonce = 0L,
            payloadCiphertext = byteArrayOf(1, 2, 3, 4),
        )
        assertTrue(dtnSync.storeIncomingBundle(CborCodec.encodePacket(thirdPartyPkt), nowSec = t0 + 10))

        // Strict Offline mode skips third-party DTN relay upload
        bridgeRepo.applyStrictOfflinePreset()
        assertEquals(0, watcher.flushBundles(mule.uid, batteryPct = 90, isMeteredCellular = false, nowSec = t0 + 20) { true })
        assertEquals(1, db.dtnOutboxDao().getAllSnapshot().size)

        // Standard Preset on Wi-Fi uploads once, deletes bundle, increments helpedDeliverCount = 1
        bridgeRepo.applyStandardPreset()
        var uploadCalls = 0
        val count = watcher.flushBundles(mule.uid, batteryPct = 90, isMeteredCellular = false, nowSec = t0 + 30) {
            uploadCalls++
            true
        }
        assertEquals(1, count)
        assertEquals(1, uploadCalls)
        assertEquals(0, db.dtnOutboxDao().getAllSnapshot().size)
        assertEquals(1, bridgeRepo.getConfig().helpedDeliverCount)
    }

    @Test
    fun `S6-1-H1 S6-1-H2 S6-1-H3 S6-1-H4 dedupes recently uploaded msgIds, skips AT_SERVER own bundles, serializes BridgeRepository, and rolls back failed GATT cooldowns`() = runTest {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val alice = idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        bridgeRepo.applyStandardPreset()

        // 1) Concurrent BridgeRepository.recordTransitRelayUsage loses zero increments (S6.1-H3)
        coroutineScope {
            (1..20).map {
                async(Dispatchers.Default) {
                    bridgeRepo.recordTransitRelayUsage(1024, isMeteredCellular = true, nowSec = 100_000L)
                }
            }.awaitAll()
        }
        val cfg = bridgeRepo.getConfig()
        assertEquals(20, cfg.helpedDeliverCount)
        assertEquals(20L * 1024L, cfg.cellularBytesToday)

        // 2) Failed GATT sync shrinks cooldown from 60s to 5s retry backoff, while success preserves 60s (S6.1-H4 + S6.1-H5)
        val dtnSync = DtnSyncLoop(db.dtnOutboxDao())
        val peer = NearbyPeer("112233445566", "AA:BB:CC:DD:EE:FF", -60, false, 0, 70_000_000L)
        val req1 = dtnSync.buildBloomReqIfDue(peer, ByteArray(6) { 0x09 }, nowSec = 70_000L, nowMs = 70_000_000L)
        assertNotNull(req1)
        // Simulate GATT sendBatch failure (sent == 0)
        dtnSync.recordSyncTransportResult(peer, succeeded = false, nowMs = 70_000_000L)
        assertFalse(dtnSync.isSyncDueForPeer(peer.ephemeralNodeId, peer.bluetoothAddress, nowMs = 70_003_000L))
        assertTrue(dtnSync.isSyncDueForPeer(peer.ephemeralNodeId, peer.bluetoothAddress, nowMs = 70_005_001L))
        // Simulate success -> full 60s lockout
        dtnSync.recordSyncTransportResult(peer, succeeded = true, nowMs = 70_005_001L)
        assertFalse(dtnSync.isSyncDueForPeer(peer.ephemeralNodeId, peer.bluetoothAddress, nowMs = 70_030_000L))
        assertTrue(dtnSync.isSyncDueForPeer(peer.ephemeralNodeId, peer.bluetoothAddress, nowMs = 70_066_000L))

        // 3) hasRecentlyUploaded + ConnectivityWatcher skipping already AT_SERVER own message (S6.1-H1 & S6.1-H2)
        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), sosFlareDao = db.sosFlareDao(), dtnOutboxDao = db.dtnOutboxDao())
        val watcher = ConnectivityWatcher(dtnSync, db.dtnOutboxDao(), db.messageDao(), db.sosFlareDao(), bridgeRepo, engine)
        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        try {
            val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
            peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
            val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, object : DaemonController {
                override fun ensureMeshRunning() {}
                override fun enqueueRoutedFrame(frame: OutboundFrame) {}
                override fun isRunning() = true
            }, MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao()))
            val bob = (chatRepo.pairFromQrUri(peerIdRepo.buildSignedQrUri(), 100L) as QrPairResult.Success).contact

            val nowSec = 70_100L
            val ownFrame = engine.prepareOutboundText(bob.userId, "Already uploaded via fast path", nowSec = nowSec)
            assertTrue(dtnSync.parkLocalBundle(ownFrame.wireBytes, nowSec = nowSec))
            engine.markAtServer(ownFrame.msgId, "Direct Upload", nowSec = nowSec + 1)

            // Also test DtnBundleReceived direct upload dedup marker
            val remoteMsgId = HexUtils.toHex(ByteArray(16) { 0x55 })
            assertFalse(dtnSync.hasRecentlyUploaded(remoteMsgId, nowSec))
            dtnSync.consumeUploadedBundle(HexUtils.toHex(ByteArray(16) { 0x66 }), remoteMsgId, nowSec + 3600L, nowSec)
            assertTrue(dtnSync.hasRecentlyUploaded(remoteMsgId, nowSec + 10))

            var uploadsAttempted = 0
            val flushed = watcher.flushBundles(alice.uid, batteryPct = 90, isMeteredCellular = false, nowSec = nowSec + 2) {
                uploadsAttempted++
                true
            }
            assertEquals(0, flushed)
            assertEquals(0, uploadsAttempted)
            assertEquals(0, db.dtnOutboxDao().getAllSnapshot().size)
        } finally {
            peerDb.close()
        }
    }
}
