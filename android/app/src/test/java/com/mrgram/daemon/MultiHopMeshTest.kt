package com.mrgram.daemon

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.RotatingTagGenerator
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.RouteHint
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.LocalChannelEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@RunWith(RobolectricTestRunner::class)
class MultiHopMeshTest {

    private lateinit var dbA: MrGramDatabase
    private lateinit var dbB: MrGramDatabase
    private lateinit var dbC: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private fun newDb(ctx: Context): MrGramDatabase =
        Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()

    @Before
    fun setUp() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        dbA = newDb(ctx)
        dbB = newDb(ctx)
        dbC = newDb(ctx)
    }

    @After
    fun tearDown() {
        dbA.close()
        dbB.close()
        dbC.close()
    }

    @Test
    fun `RateLimiter throttles 50-packet spam flood, bypasses SOS, and enforces 60s SOS cooldown`() {
        val limiter = RateLimiter(capacity = 15.0, refillTokensPerSec = 3.0, sosCooldownMs = 60_000L)
        var allowed = 0
        var dropped = 0
        repeat(50) {
            if (limiter.allowNeighborPacket("AA:BB:CC", Priority.TEXT_VOICE, nowMs = 1_000L)) allowed++ else dropped++
        }
        assertEquals(15, allowed)
        assertEquals(35, dropped)
        assertEquals(35L, limiter.throttledCount)

        // Priority 0 SOS_FLARE bypasses depleted normal bucket
        assertTrue(limiter.allowNeighborPacket("AA:BB:CC", Priority.SOS_FLARE, nowMs = 1_000L))

        // 60s per-sender SOS cooldown
        assertTrue(limiter.allowSosFromSender("uid-1", nowMs = 1_000L))
        assertFalse(limiter.allowSosFromSender("uid-1", nowMs = 30_000L))
        assertTrue(limiter.allowSosFromSender("uid-1", nowMs = 61_000L))
    }

    @Test
    fun `OutboundRouterLoop prioritizes SOS over Files and DTN, and uses unicast neighbor_routes with split-horizon`() {
        val router = OutboundRouterLoop(routeTtlSec = 900L)
        val t0 = 1_000L
        router.enqueue(RoutedOutboundItem("dtn1", "tag1", PacketType.MSG, Priority.DTN_BACKGROUND, t0, byteArrayOf(4)))
        router.enqueue(RoutedOutboundItem("file1", "tag1", PacketType.FILE_CHUNK, Priority.FILE_CHUNK, t0, byteArrayOf(3)))
        router.enqueue(RoutedOutboundItem("txt1", "tag1", PacketType.MSG, Priority.TEXT_VOICE, t0, byteArrayOf(2)))
        router.enqueue(RoutedOutboundItem("sos1", "ffff", PacketType.SOS_FLARE, Priority.SOS_FLARE, t0 + 5, byteArrayOf(0), forceFlood = true))

        assertEquals("sos1", router.pollNext()?.msgId)
        assertEquals("txt1", router.pollNext()?.msgId)
        assertEquals("file1", router.pollNext()?.msgId)
        assertEquals("dtn1", router.pollNext()?.msgId)

        val peerA = NearbyPeer("PEERA", "00:AA", -60, false, 0, t0 * 1000L)
        val peerC = NearbyPeer("PEERC", "00:CC", -70, false, 0, t0 * 1000L)
        val route = NeighborRouteEntity("tagC", "00:CC", hopCount = 1, rssi = -70, lastSeenAt = t0)
        val msgItem = RoutedOutboundItem("m1", "tagC", PacketType.MSG, Priority.TEXT_VOICE, t0, byteArrayOf(1), excludePeerAddress = "00:AA", isRelayForward = true)

        val unicast = router.resolveTargets(msgItem, route, listOf(peerA, peerC), nowSec = t0 + 10)
        assertTrue(unicast.isUnicast)
        assertEquals(listOf("00:CC"), unicast.targets.map { it.bluetoothAddress })
        assertEquals(0L, unicast.jitterDelayMs)

        // Without route -> controlled jittered flood excluding sender peerA
        val flood = router.resolveTargets(msgItem, null, listOf(peerA, peerC), nowSec = t0 + 10)
        assertFalse(flood.isUnicast)
        assertEquals(listOf("00:CC"), flood.targets.map { it.bluetoothAddress })
        assertTrue(flood.jitterDelayMs in 20L..120L)
    }

    @Test
    fun `3-phone A-B-C multi-hop relays 1-on-1 text + ACK, Crowd Channel w_ PoW, and SOS Flare with min_hops dedup`() = runTest {
        val t0 = 1_797_916_200L
        val fakeDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }

        val idA = IdentityRepository(dbA.identityDao(), FakeVault())
        val idB = IdentityRepository(dbB.identityDao(), FakeVault())
        val idC = IdentityRepository(dbC.identityDao(), FakeVault())
        val alice = idA.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = t0)
        idB.createIdentity("RelayB", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = t0)
        val charlie = idC.createIdentity("Charlie", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 32).toByte() }), nowEpochSec = t0)

        val engA = DirectMessageEngine(dbA.identityDao(), dbA.contactDao(), dbA.messageDao(), dbA.seenPacketDao(), dbA.neighborRouteDao(), dbA.localChannelDao(), dbA.sosFlareDao(), dbA.dtnOutboxDao())
        val engB = DirectMessageEngine(dbB.identityDao(), dbB.contactDao(), dbB.messageDao(), dbB.seenPacketDao(), dbB.neighborRouteDao(), dbB.localChannelDao(), dbB.sosFlareDao(), dbB.dtnOutboxDao())
        val engC = DirectMessageEngine(dbC.identityDao(), dbC.contactDao(), dbC.messageDao(), dbC.seenPacketDao(), dbC.neighborRouteDao(), dbC.localChannelDao(), dbC.sosFlareDao(), dbC.dtnOutboxDao())

        val chatA = ChatRepository(dbA.contactDao(), dbA.messageDao(), idA, engA, fakeDaemon, MeshRepository(dbA.neighborRouteDao(), dbA.gatewayDao(), dbA.dtnOutboxDao()))
        val chatC = ChatRepository(dbC.contactDao(), dbC.messageDao(), idC, engC, fakeDaemon, MeshRepository(dbC.neighborRouteDao(), dbC.gatewayDao(), dbC.dtnOutboxDao()))
        // Only Alice and Charlie pair via QR; RelayB has ZERO contacts!
        assertTrue(chatA.pairFromQrUri(idC.buildSignedQrUri(), t0) is QrPairResult.Success)
        assertTrue(chatC.pairFromQrUri(idA.buildSignedQrUri(), t0) is QrPairResult.Success)

        // 1) A -> B -> C 1-on-1 E2EE text + reverse ACK via symmetric neighbor_routes
        val outMsg = engA.prepareOutboundText(charlie.uid, "Multi-hop hello!", nowSec = t0)
        val bRx = engB.handleIncomingFrame(outMsg.wireBytes, "PeerA", fromPeerAddress = "ADDR_A", nowSec = t0)
        assertTrue(bRx is IncomingPacketResult.Forward)
        val fwdToC = (bRx as IncomingPacketResult.Forward).directive
        assertEquals(1, fwdToC.packet.hopCount)
        assertEquals(6, fwdToC.packet.hopLimit)
        // B recorded reverse ACK path for msg_id back to ADDR_A
        assertEquals("ADDR_A", dbB.neighborRouteDao().getRoute("ack:${outMsg.msgId}")?.nextHopPeerId)

        val cRx = engC.handleIncomingFrame(fwdToC.wireBytes, "PeerB", fromPeerAddress = "ADDR_B", nowSec = t0 + 1)
        assertTrue(cRx is IncomingPacketResult.MessageReceived)
        val ackBytes = (cRx as IncomingPacketResult.MessageReceived).ackWireBytes

        // B routes ACK back to A via reverse path and learns forward dest_tag -> ADDR_C
        val bAckRx = engB.handleIncomingFrame(ackBytes, "PeerC", fromPeerAddress = "ADDR_C", nowSec = t0 + 2)
        assertTrue(bAckRx is IncomingPacketResult.Forward)
        assertEquals("ADDR_C", dbB.neighborRouteDao().getRoute(outMsg.destTagHex)?.nextHopPeerId)
        val ackRouter = OutboundRouterLoop()
        val ackRoute = dbB.neighborRouteDao().getRoute("ack:${outMsg.msgId}")
        val ackDecision = ackRouter.resolveTargets(
            OutboundRouterLoop.fromPacket((bAckRx as IncomingPacketResult.Forward).directive.packet, bAckRx.directive.wireBytes, excludePeerAddress = "ADDR_C"),
            ackRoute,
            listOf(NearbyPeer("NODEA", "ADDR_A", -60, false, 0, t0 * 1000L), NearbyPeer("NODEC", "ADDR_C", -65, false, 0, t0 * 1000L)),
            nowSec = t0 + 2,
        )
        assertTrue(ackDecision.isUnicast)
        assertEquals(listOf("ADDR_A"), ackDecision.targets.map { it.bluetoothAddress })

        val aAckRx = engA.handleIncomingFrame(bAckRx.directive.wireBytes, "PeerB", fromPeerAddress = "ADDR_B", nowSec = t0 + 3)
        assertTrue(aAckRx is IncomingPacketResult.AckApplied)
        assertEquals(DeliveryStatus.DELIVERED.name, dbA.messageDao().getById(outMsg.msgId)?.status)

        // Loop prevention: echoing B's forward back to A drops immediately
        assertTrue(engA.handleIncomingFrame(fwdToC.wireBytes, "PeerB", fromPeerAddress = "ADDR_B", nowSec = t0 + 4) is IncomingPacketResult.Dropped)

        // 2) Crowd Channel #main-stage (A & C join with zero QR; B relays with PowStamp check)
        val chanA = ChannelRepository(dbA.localChannelDao(), dbA.messageDao(), engA, fakeDaemon)
        val chanC = ChannelRepository(dbC.localChannelDao(), dbC.messageDao(), engC, fakeDaemon)
        chanA.joinOrCreateChannel("#main-stage", hopRadius = 3, nowSec = t0)
        chanC.joinOrCreateChannel("main-stage", hopRadius = 2, nowSec = t0)

        val chanFrame = engA.prepareChannelText("main-stage", "Stage gate open!", hopRadius = 3, nowSec = t0)
        val bChanRx = engB.handleIncomingFrame(chanFrame.wireBytes, "PeerA", fromPeerAddress = "ADDR_A", nowSec = t0)
        assertTrue(bChanRx is IncomingPacketResult.Forward)
        val cChanRx = engC.handleIncomingFrame((bChanRx as IncomingPacketResult.Forward).directive.wireBytes, "PeerB", fromPeerAddress = "ADDR_B", nowSec = t0 + 1)
        assertTrue(cChanRx is IncomingPacketResult.ChannelMessageReceived)
        assertEquals("Stage gate open!", (cChanRx as IncomingPacketResult.ChannelMessageReceived).message.bodyOrMediaRef)

        // Forged channel PoW nonce rejected by RelayB
        val forgedPkt = CborCodec.decodePacket(chanFrame.wireBytes).copy(
            packetId = ByteArray(16) { 0x77 },
            powNonce = 999999999L,
        )
        assertTrue(engB.handleIncomingFrame(CborCodec.encodePacket(forgedPkt), "Spammer", nowSec = t0) is IncomingPacketResult.Dropped)

        // 3) SOS_FLARE with GPS Unavailable + min_hops deduplication
        val (_, sosFrame) = engA.prepareSosFlare("Trapped", DeviceTelemetry(null, null, 42), nowSec = t0)
        val bSosRx = engB.handleIncomingFrame(sosFrame.wireBytes, "PeerA", fromPeerAddress = "ADDR_A", nowSec = t0)
        assertTrue(bSosRx is IncomingPacketResult.SosReceived)
        val sosFwdFromB = (bSosRx as IncomingPacketResult.SosReceived).forward!!

        // C receives via 2-hop first (hopCount = 1 -> 2 hops), then sees 1-hop direct copy -> keeps 1 row with minHops = 1
        val cSosFirst = engC.handleIncomingFrame(sosFwdFromB.wireBytes, "PeerB", fromPeerAddress = "ADDR_B", nowSec = t0 + 1)
        assertTrue(cSosFirst is IncomingPacketResult.SosReceived)
        assertEquals(2, (cSosFirst as IncomingPacketResult.SosReceived).flare.minHops)

        // Direct packet copy arrives at C (same packetId, hopCount = 0 -> min_hops updated to 1)
        val directPktCopy = CborCodec.decodePacket(sosFrame.wireBytes)
        engC.handleIncomingFrame(CborCodec.encodePacket(directPktCopy), "PeerA", fromPeerAddress = "ADDR_A", nowSec = t0 + 2)
        val flaresOnC = dbC.sosFlareDao().observeActive(t0).first()
        assertEquals(1, flaresOnC.size)
        assertEquals(1, flaresOnC.first().minHops)

        // 4) 50-packet spam flood on B throttles cleanly
        var bAllowed = 0
        repeat(50) { idx ->
            val dummy = CborCodec.encodePacket(
                MrGramPacket(
                    type = PacketType.MSG,
                    packetId = ByteArray(16) { (idx + 1).toByte() },
                    msgId = ByteArray(16) { (idx + 101).toByte() },
                    priority = Priority.TEXT_VOICE,
                    hopCount = 0,
                    hopLimit = 2,
                    createdAt = t0,
                    expiresAt = t0 + 600,
                    copiesLeft = 1,
                    destTag = RotatingTagGenerator.deriveChannelTag("flood-$idx"),
                    routeHint = RouteHint.LOCAL,
                    powNonce = 0L,
                    payloadCiphertext = byteArrayOf(1, 2, 3),
                )
            )
            if (engB.handleIncomingFrame(dummy, "Flooder", fromPeerAddress = "ADDR_FLOOD", nowSec = t0, nowMs = t0 * 1000L) !is IncomingPacketResult.Dropped) {
                bAllowed++
            }
        }
        assertEquals(15, bAllowed)
        assertEquals(35L, engB.rateLimiter.throttledCount)
    }

    @Test
    fun `zero-powNonce Crowd Channel message is rejected even by subscribed nodes`() = runTest {
        val t0 = 1_797_916_200L
        val fakeDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val idA = IdentityRepository(dbA.identityDao(), FakeVault())
        val idC = IdentityRepository(dbC.identityDao(), FakeVault())
        idA.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = t0)
        idC.createIdentity("Charlie", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 32).toByte() }), nowEpochSec = t0)

        val engA = DirectMessageEngine(dbA.identityDao(), dbA.contactDao(), dbA.messageDao(), dbA.seenPacketDao(), dbA.neighborRouteDao(), dbA.localChannelDao(), dbA.sosFlareDao(), dbA.dtnOutboxDao())
        val engC = DirectMessageEngine(dbC.identityDao(), dbC.contactDao(), dbC.messageDao(), dbC.seenPacketDao(), dbC.neighborRouteDao(), dbC.localChannelDao(), dbC.sosFlareDao(), dbC.dtnOutboxDao())
        ChannelRepository(dbC.localChannelDao(), dbC.messageDao(), engC, fakeDaemon).joinOrCreateChannel("main-stage", 2, t0)

        val validFrame = engA.prepareChannelText("main-stage", "Legit message", 2, t0)
        val zeroPowPkt = CborCodec.decodePacket(validFrame.wireBytes).copy(
            packetId = ByteArray(16) { 0x55 },
            powNonce = 0L,
        )
        val res = engC.handleIncomingFrame(CborCodec.encodePacket(zeroPowPkt), "Spammer", nowSec = t0)
        assertTrue(res is IncomingPacketResult.Dropped)
    }

    @Test
    fun `SOS Flare sanitizes bidi-override names, unknown conditions, and out-of-range GPS`() = runTest {
        val t0 = 1_797_916_200L
        val idC = IdentityRepository(dbC.identityDao(), FakeVault())
        idC.createIdentity("Charlie", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 32).toByte() }), nowEpochSec = t0)
        val engC = DirectMessageEngine(dbC.identityDao(), dbC.contactDao(), dbC.messageDao(), dbC.seenPacketDao(), dbC.neighborRouteDao(), dbC.localChannelDao(), dbC.sosFlareDao(), dbC.dtnOutboxDao())

        val badJson = """{"uid":"attacker1","name":"Att\u202Eacker\nX","cond":"FakeCondition","lat":999.0,"lon":-200.0,"bat":500,"ts":$t0}"""
        val pkt = CborCodec.encodePacket(
            MrGramPacket(
                type = PacketType.SOS_FLARE,
                packetId = ByteArray(16) { 0x12 },
                msgId = ByteArray(16) { 0x34 },
                priority = Priority.SOS_FLARE,
                hopCount = 0,
                hopLimit = 5,
                createdAt = t0,
                expiresAt = t0 + 3600,
                copiesLeft = 5,
                destTag = ByteArray(12) { 0xFF.toByte() },
                routeHint = RouteHint.DTN,
                powNonce = 0L,
                payloadCiphertext = badJson.toByteArray(Charsets.UTF_8),
            )
        )
        val res = engC.handleIncomingFrame(pkt, "Peer", nowSec = t0)
        assertTrue(res is IncomingPacketResult.SosReceived)
        val flare = (res as IncomingPacketResult.SosReceived).flare
        assertEquals("AttackerX", flare.senderName)
        assertEquals("Emergency", flare.condition)
        assertEquals(null, flare.latitude)
        assertEquals(null, flare.longitude)
        assertEquals(-1, flare.batteryPct)
    }
}
