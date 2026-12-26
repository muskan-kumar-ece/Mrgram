package com.mrgram.daemon

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.RotatingTagGenerator
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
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
class Step5DualBridgeTest {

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
    fun `BeaconLeaseLoop 3m lease cadence and Bridge-switch debounce work offline only`() {
        val loop = BeaconLeaseLoop(db.seenPacketDao())
        val gw1 = GatewayEntity("gw-g1", "11:00:00:00:00:01", hopCount = 2, acceptsFiles = false, congestionScore = 10, expiresAt = 2_000L)
        val gw2 = GatewayEntity("gw-g2", "22:00:00:00:00:02", hopCount = 1, acceptsFiles = true, congestionScore = 5, expiresAt = 2_000L)

        // Online -> never emits REACH_LEASE
        assertNull(loop.selectLeaseGatewayToAnnounce(gw1, cloudConnected = true, nowSec = 1000L, nowMs = 1_000_000L))

        // Initial offline with active bridge -> emits immediately
        assertEquals(gw1, loop.selectLeaseGatewayToAnnounce(gw1, cloudConnected = false, nowSec = 1000L, nowMs = 1_000_000L))
        loop.recordLeaseEmitted(gw1.gwId, gw1.hopCount, nowMs = 1_000_000L)

        // Same bridge within 3m -> throttled
        assertNull(loop.selectLeaseGatewayToAnnounce(gw1, cloudConnected = false, nowSec = 1060L, nowMs = 1_060_000L))

        // Same bridge after 3m (180s) -> refreshes lease
        assertEquals(gw1, loop.selectLeaseGatewayToAnnounce(gw1, cloudConnected = false, nowSec = 1180L, nowMs = 1_180_000L))

        // Bridge switch within 5s debounce -> suppressed; after 5s -> emits immediately
        assertNull(loop.selectLeaseGatewayToAnnounce(gw2, cloudConnected = false, nowSec = 1002L, nowMs = 1_002_000L))
        assertEquals(gw2, loop.selectLeaseGatewayToAnnounce(gw2, cloudConnected = false, nowSec = 1006L, nowMs = 1_006_000L))
    }

    @Test
    fun `OutboundRouterLoop enforces strict GATEWAY_UP vs GATEWAY_DOWN direction isolation`() {
        val router = OutboundRouterLoop(routeTtlSec = 900L)
        val nowSec = 2_000L
        val peerDown = NearbyPeer("DOWN01", "DD:00:00:00:00:01", -60, false, 0, nowSec * 1000L)
        val peerUp = NearbyPeer("UP0001", "AA:00:00:00:00:02", -65, true, 0, nowSec * 1000L)
        val downRoute = NeighborRouteEntity("tag1234", "DD:00:00:00:00:01", hopCount = 1, rssi = -60, lastSeenAt = nowSec)
        val bestGw = GatewayEntity("gw-up", "AA:00:00:00:00:02", hopCount = 1, acceptsFiles = false, congestionScore = 10, expiresAt = nowSec + 90L)

        // REACH_LEASE routes strictly upstream via bestGateway (ignores neighbor_routes & never floods)
        val leaseItem = RoutedOutboundItem("l1", "tag1234", PacketType.REACH_LEASE, Priority.CONTROL, nowSec, byteArrayOf(1))
        val leaseDecision = router.resolveTargets(leaseItem, downRoute, listOf(peerDown, peerUp), nowSec, bestGw)
        assertTrue(leaseDecision.isUnicast)
        assertEquals(listOf(peerUp), leaseDecision.targets)
        assertTrue(router.resolveTargets(leaseItem, downRoute, listOf(peerDown), nowSec, bestGw).targets.isEmpty())

        // BRIDGE_DELIVER routes strictly downstream via neighbor_routes (ignores bestGateway & never floods)
        val deliverItem = RoutedOutboundItem("d1", "tag1234", PacketType.BRIDGE_DELIVER, Priority.TEXT_VOICE, nowSec, byteArrayOf(2))
        val deliverDecision = router.resolveTargets(deliverItem, downRoute, listOf(peerDown, peerUp), nowSec, bestGw)
        assertTrue(deliverDecision.isUnicast)
        assertEquals(listOf(peerDown), deliverDecision.targets)
        assertTrue(router.resolveTargets(deliverItem, null, listOf(peerDown, peerUp), nowSec, bestGw).targets.isEmpty())
    }

    @Test
    fun `DirectMessageEngine signs REACH_LEASE, collects 48h tags, and caps unencrypted Bridge receipts below DELIVERED`() = runTest {
        val vault = FakeVault()
        val idRepo = IdentityRepository(db.identityDao(), vault)
        val alice = idRepo.createIdentity(
            "Alice",
            mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }),
            nowEpochSec = 1000L,
        )
        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
        peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 1000L)
        val bobQr = peerIdRepo.buildSignedQrUri()
        peerDb.close()

        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val engine = DirectMessageEngine(
            db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(),
            db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao(), db.gatewayDao(),
        )
        val fakeDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) {}
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, fakeDaemon, meshRepo)
        val paired = (chatRepo.pairFromQrUri(bobQr, 1000L) as QrPairResult.Success).contact

        // Forward window collects 50 hourly tags (-1h..+48h)
        val tags = engine.collectSubscribedDestTags(nowSec = 10_000L)
        assertEquals(50, tags.size)

        // Signed REACH_LEASE verifies cleanly against Alice's Ed25519 key
        val secrets = idRepo.getVaultSecrets()!!
        val leaseFrame = engine.buildReachLeasePacket("bridge-g2", 2, secrets.ed25519Priv, nowSec = 10_000L, ttlSec = 600)
        assertNotNull(leaseFrame)
        val leasePkt = CborCodec.decodePacket(leaseFrame!!.wireBytes)
        val lease = CborCodec.decodeReachLease(leasePkt.payloadCiphertext)
        assertEquals("bridge-g2", lease.gwId)
        val unsigned = CborCodec.encodeReachLeaseUnsigned(
            lease.serverRoutingToken, lease.gwId, lease.hopDistance, lease.issuedAt, lease.expiresAt,
        )
        assertTrue(CryptoManager.verifyEd25519(HexUtils.fromHex(alice.ed25519Pub), unsigned, lease.targetSig))

        // Outbound message accepts AT_BRIDGE / AT_SERVER progress hints once RELAYED, never spoofed DELIVERED
        val msgFrame = engine.prepareOutboundText(paired.userId, "Bridge receipt test", nowSec = 10_000L)
        engine.markRelayed(msgFrame.msgId, "Peer #11", nowSec = 10_001L)
        assertTrue(db.messageDao().getPendingOutbound(alice.uid).any { it.msgId == msgFrame.msgId })

        val msgBytes = HexUtils.fromHex(msgFrame.msgId)
        val destBytes = HexUtils.fromHex(msgFrame.destTagHex)
        val bridgeDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        try {
            val bridgeEngine = DirectMessageEngine(bridgeDb.identityDao(), bridgeDb.contactDao(), bridgeDb.messageDao(), bridgeDb.seenPacketDao())
            val atBridgeReceipt = bridgeEngine.buildBridgeProgressReceipt(msgBytes, destBytes, DeliveryStatus.AT_BRIDGE, "gw-g1", nowSec = 10_002L)!!
            assertTrue(engine.handleIncomingFrame(atBridgeReceipt.wireBytes, "Peer", "11:22:33", nowSec = 10_002L) is IncomingPacketResult.AckApplied)
            assertEquals(DeliveryStatus.AT_BRIDGE.name, db.messageDao().getById(msgFrame.msgId)?.status)
            // AT_BRIDGE stays retry-eligible in getPendingOutbound in case G1 loses signal before server upload
            assertTrue(db.messageDao().getPendingOutbound(alice.uid).any { it.msgId == msgFrame.msgId })

            val atServerReceipt = bridgeEngine.buildBridgeProgressReceipt(msgBytes, destBytes, DeliveryStatus.AT_SERVER, "gw-g1", nowSec = 10_003L)!!
            assertTrue(engine.handleIncomingFrame(atServerReceipt.wireBytes, "Peer", "11:22:33", nowSec = 10_003L) is IncomingPacketResult.AckApplied)
            assertEquals(DeliveryStatus.AT_SERVER.name, db.messageDao().getById(msgFrame.msgId)?.status)

            // Attempt to spoof DELIVERED (stage 4) via 0xFE marker must be dropped!
            val spoofPayload = byteArrayOf(DirectMessageEngine.BRIDGE_RECEIPT_MARKER, DeliveryStatus.DELIVERED.stage.toByte()) + "evil".toByteArray()
            val spoofPkt = CborCodec.decodePacket(atServerReceipt.wireBytes).copy(
                packetId = ByteArray(16) { 0x77 },
                payloadCiphertext = spoofPayload,
            )
            assertTrue(engine.handleIncomingFrame(CborCodec.encodePacket(spoofPkt), "Evil", "99:88:77", nowSec = 10_004L) is IncomingPacketResult.Dropped)
            assertEquals(DeliveryStatus.AT_SERVER.name, db.messageDao().getById(msgFrame.msgId)?.status)
        } finally {
            bridgeDb.close()
        }
    }

    @Test
    fun `S5-H4 and S5-H5 OutboundDeliveryTracker honors 60s AT_BRIDGE override and DirectMessageEngine sanitizes gw label in ACK`() = runTest {
        val tracker = com.mrgram.daemon.ble.OutboundDeliveryTracker()
        val peer = com.mrgram.daemon.ble.NearbyPeer("PEER01", "AA:BB:CC:DD:EE:01", -60, false, 0, 1_000L)
        tracker.recordAttempt("msg-at-bridge", peer.ephemeralNodeId, nowMs = 10_000L)

        // With 15s default backoff, peer is eligible at t=30s; with 60s AT_BRIDGE backoff, peer is skipped at t=30s and allowed at t=75s
        assertEquals(1, tracker.selectPeersToAttempt("msg-at-bridge", listOf(peer), nowMs = 30_000L).size)
        assertTrue(tracker.selectPeersToAttempt("msg-at-bridge", listOf(peer), nowMs = 30_000L, backoffMs = 60_000L).isEmpty())
        assertEquals(1, tracker.selectPeersToAttempt("msg-at-bridge", listOf(peer), nowMs = 75_000L, backoffMs = 60_000L).size)

        // Verify DirectMessageEngine carries sanitized gw label across BRIDGE_DELIVER -> encrypted ACK -> sender trace
        val senderDb = db
        val targetDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        try {
            val senderIdRepo = IdentityRepository(senderDb.identityDao(), FakeVault())
            val alice = senderIdRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 1000L)
            val targetIdRepo = IdentityRepository(targetDb.identityDao(), FakeVault())
            val bob = targetIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 1000L)

            val senderMeshRepo = MeshRepository(senderDb.neighborRouteDao(), senderDb.gatewayDao(), senderDb.dtnOutboxDao())
            val senderEngine = DirectMessageEngine(senderDb.identityDao(), senderDb.contactDao(), senderDb.messageDao(), senderDb.seenPacketDao())
            val targetEngine = DirectMessageEngine(targetDb.identityDao(), targetDb.contactDao(), targetDb.messageDao(), targetDb.seenPacketDao())
            val noopDaemon = object : DaemonController {
                override fun ensureMeshRunning() {}
                override fun enqueueRoutedFrame(frame: OutboundFrame) {}
                override fun isRunning() = true
            }
            val senderChatRepo = ChatRepository(senderDb.contactDao(), senderDb.messageDao(), senderIdRepo, senderEngine, noopDaemon, senderMeshRepo)
            val targetChatRepo = ChatRepository(targetDb.contactDao(), targetDb.messageDao(), targetIdRepo, targetEngine, noopDaemon, MeshRepository(targetDb.neighborRouteDao(), targetDb.gatewayDao(), targetDb.dtnOutboxDao()))

            val bobOnAlice = (senderChatRepo.pairFromQrUri(targetIdRepo.buildSignedQrUri(), 1000L) as QrPairResult.Success).contact
            targetChatRepo.pairFromQrUri(senderIdRepo.buildSignedQrUri(), 1000L)

            val msgFrame = senderEngine.prepareOutboundText(bobOnAlice.userId, "Bridge label ping", nowSec = 20_000L)
            val targetEdPub = HexUtils.fromHex(bob.ed25519Pub)
            val leaseTag = CryptoManager.deriveServerRoutingToken(targetEdPub).copyOf(RotatingTagGenerator.TAG_LENGTH_BYTES)
            val bridgeDeliverBytes = CborCodec.encodePacket(
                com.mrgram.core.protocol.MrGramPacket(
                    v = 1,
                    type = PacketType.BRIDGE_DELIVER,
                    packetId = ByteArray(16) { 0x55 },
                    msgId = HexUtils.fromHex(msgFrame.msgId),
                    priority = Priority.TEXT_VOICE,
                    hopCount = 0,
                    hopLimit = 7,
                    createdAt = 20_000L,
                    expiresAt = 23_600L,
                    copiesLeft = 1,
                    destTag = leaseTag,
                    routeHint = com.mrgram.core.protocol.RouteHint.GATEWAY_DOWN,
                    powNonce = 0L,
                    payloadCiphertext = msgFrame.wireBytes,
                )
            )

            // Deliver with dirty control chars in peer label -> sanitized inside remoteMeta
            val received = targetEngine.handleIncomingFrame(bridgeDeliverBytes, "GW\u0007 #9B\u202E", "11:22:33:44", nowSec = 20_001L)
                as IncomingPacketResult.MessageReceived
            val ackResult = senderEngine.handleIncomingFrame(received.ackWireBytes, "Cloud Relay", DirectMessageEngine.CLOUD_PEER_ADDRESS, nowSec = 20_002L)
            assertTrue(ackResult is IncomingPacketResult.AckApplied)
            val savedMsg = senderDb.messageDao().getById(msgFrame.msgId)!!
            assertEquals(DeliveryStatus.DELIVERED.name, savedMsg.status)
            assertTrue("Expected sanitized GW #9B label in trace: ${savedMsg.routeTrace}", savedMsg.routeTrace.contains("GW #9B Delivery (1 hop)"))
        } finally {
            targetDb.close()
        }
    }
}
