package com.mrgram.qa

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.RouteHint
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.IncomingPacketResult
import com.mrgram.daemon.OutboundFrame
import com.mrgram.daemon.OutboundRouterLoop
import com.mrgram.daemon.RoutedOutboundItem
import com.mrgram.daemon.ble.BleAdvertPayload
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.daemon.ble.GattFrameCodec
import com.mrgram.daemon.ble.GattFrameReassembler
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.data.repo.SosRepository
import com.mrgram.ui.screens.S4ViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

/**
 * Full simulated 3-phone offline QA gate (Phone A — Phone B — Phone C, no direct A<->C BLE link).
 * Exercises Step 1 (QR E2EE), Step 2 (MTU-23 BLE chunking + 20-msg bidirectional ACK),
 * and Step 3 (Multi-hop neighbor_routes, Crowd Channel PoW, Priority-0 SOS Flare, 50-pkt flood).
 */
@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class ThreePhoneEndToEndQaTest {

    private val dispatcher = UnconfinedTestDispatcher()
    private val viewModelStore = androidx.lifecycle.ViewModelStore()
    private lateinit var nodeA: VirtualPhone
    private lateinit var nodeB: VirtualPhone
    private lateinit var nodeC: VirtualPhone

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private inner class VirtualPhone(
        val name: String,
        val btAddr: String,
        val nodeIdBytes: ByteArray,
        ctx: Context,
    ) {
        val db: MrGramDatabase = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()
        val vault = FakeVault()
        val idRepo = IdentityRepository(db.identityDao(), vault)
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val router = OutboundRouterLoop()
        val reassembler = GattFrameReassembler()
        val engine = DirectMessageEngine(
            db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(),
            db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao(),
        )
        val daemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) {
                router.enqueue(
                    RoutedOutboundItem(
                        msgId = frame.msgId,
                        destTagHex = frame.destTagHex,
                        packetType = frame.packetType,
                        priority = frame.priority,
                        createdAtSec = frame.createdAtSec,
                        wireBytes = frame.wireBytes,
                        forceFlood = frame.forceFlood,
                    )
                )
            }
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, daemon, meshRepo)
        val channelRepo = ChannelRepository(db.localChannelDao(), db.messageDao(), engine, daemon)
        val sosRepo = SosRepository(
            db.sosFlareDao(), engine,
            object : DeviceTelemetryProvider {
                override fun readSnapshot() = DeviceTelemetry(null, null, 74)
            },
            daemon,
        )
        val advert = BleAdvertPayload(ephemeralNodeId = nodeIdBytes)
        val peerEntry = NearbyPeer(advert.nodeIdHex, btAddr, -62, false, 0, 0L)
        val neighbors = mutableListOf<VirtualPhone>()
    }

    /** Simulates real MTU-23 BLE chunk splitting + reassembly + Priority 0..4 routing across A — B — C. */
    private suspend fun pumpMeshNetwork(nodes: List<VirtualPhone>, baseNowSec: Long) {
        var progress = true
        var guard = 0
        var tickMs = baseNowSec * 1000L
        while (progress && guard < 200) {
            progress = false
            guard++
            for (sender in nodes) {
                val item = sender.router.pollNext() ?: continue
                progress = true
                tickMs += 650L
                val stepSec = tickMs / 1000L
                val route = when {
                    item.packetType == PacketType.ACK ->
                        sender.db.neighborRouteDao().getRoute("ack:${item.msgId}")
                            ?: item.destTagHex.takeIf { it.isNotEmpty() }?.let { sender.db.neighborRouteDao().getRoute(it) }
                    item.destTagHex.isNotEmpty() -> sender.db.neighborRouteDao().getRoute(item.destTagHex)
                    else -> null
                }
                val peerEntries = sender.neighbors.map { it.peerEntry.copy(lastSeenMs = tickMs) }
                val decision = sender.router.resolveTargets(item, route, peerEntries, stepSec)
                for (targetPeer in decision.targets) {
                    val receiver = sender.neighbors.first { it.btAddr == targetPeer.bluetoothAddress }
                    // Transmit across default ATT MTU 23 (20B GATT write chunks)
                    val chunks = GattFrameCodec.split(item.wireBytes, attMtu = BleConstants.DEFAULT_ATT_MTU)
                    var assembled: ByteArray? = null
                    for (chunk in chunks) {
                        val done = receiver.reassembler.onChunk(sender.btAddr, chunk, tickMs)
                        if (done != null) assembled = done
                    }
                    val frameBytes = assembled ?: error("MTU-23 reassembly failed between ${sender.name} and ${receiver.name}")
                    if (!item.isRelayForward && item.packetType == PacketType.MSG) {
                        sender.engine.markRelayed(item.msgId, receiver.name, stepSec)
                    }
                    when (val rx = receiver.engine.handleIncomingFrame(frameBytes, sender.name, sender.btAddr, -62, stepSec, tickMs)) {
                        is IncomingPacketResult.MessageReceived -> {
                            receiver.router.enqueue(OutboundRouterLoop.fromPacket(rx.ackPacket, rx.ackWireBytes))
                        }
                        is IncomingPacketResult.ChannelMessageReceived -> {
                            rx.forward?.let { fwd ->
                                receiver.router.enqueue(
                                    OutboundRouterLoop.fromPacket(fwd.packet, fwd.wireBytes, fwd.excludePeerAddress, fwd.forceFlood, isRelayForward = true)
                                )
                            }
                        }
                        is IncomingPacketResult.SosReceived -> {
                            rx.forward?.let { fwd ->
                                receiver.router.enqueue(
                                    OutboundRouterLoop.fromPacket(fwd.packet, fwd.wireBytes, fwd.excludePeerAddress, forceFlood = true, isRelayForward = true)
                                )
                            }
                        }
                        is IncomingPacketResult.Forward -> {
                            receiver.router.enqueue(
                                OutboundRouterLoop.fromPacket(rx.directive.packet, rx.directive.wireBytes, rx.directive.excludePeerAddress, rx.directive.forceFlood, isRelayForward = true)
                            )
                        }
                        is IncomingPacketResult.GatewayBeaconReceived -> Unit
                        is IncomingPacketResult.AckApplied, IncomingPacketResult.Dropped -> Unit
                        else -> Unit
                    }
                }
            }
        }
        assertTrue("Mesh pump exceeded guard iterations (possible loop!)", guard < 200)
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(dispatcher)
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        nodeA = VirtualPhone("PhoneA", "AA:00:00:00:00:01", byteArrayOf(1, 2, 3, 4, 5, 6), ctx)
        nodeB = VirtualPhone("PhoneB", "BB:00:00:00:00:02", byteArrayOf(2, 2, 3, 4, 5, 6), ctx)
        nodeC = VirtualPhone("PhoneC", "CC:00:00:00:00:03", byteArrayOf(3, 2, 3, 4, 5, 6), ctx)
        // Topology: A <-> B <-> C (A and C CANNOT hear each other directly)
        nodeA.neighbors.add(nodeB)
        nodeB.neighbors.addAll(listOf(nodeA, nodeC))
        nodeC.neighbors.add(nodeB)
    }

    @After
    fun tearDown() {
        viewModelStore.clear()
        nodeA.db.close()
        nodeB.db.close()
        nodeC.db.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `full 3-phone offline QA gate across MTU-23 BLE topology A-B-C`() = runTest(dispatcher) {
        val t0 = System.currentTimeMillis() / 1000L
        val all = listOf(nodeA, nodeB, nodeC)

        // Step 1 Gate: Offline BIP-39 identity + QR handshake A <-> C (Relay B has zero contacts)
        val alice = nodeA.idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = t0)
        nodeB.idRepo.createIdentity("RelayB", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = t0)
        val charlie = nodeC.idRepo.createIdentity("Charlie", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 32).toByte() }), nowEpochSec = t0)

        assertTrue(nodeA.chatRepo.pairFromQrUri(nodeC.idRepo.buildSignedQrUri(), t0) is QrPairResult.Success)
        assertTrue(nodeC.chatRepo.pairFromQrUri(nodeA.idRepo.buildSignedQrUri(), t0) is QrPairResult.Success)
        assertEquals(0, nodeB.db.contactDao().getAllSnapshot().size)

        // Step 2 + Step 3 Gate: 20 bidirectional encrypted messages A <-> C via Relay B over MTU-23 chunks
        repeat(10) { i ->
            nodeA.chatRepo.sendDirectText(charlie.uid, "A->C msg #$i")
            nodeC.chatRepo.sendDirectText(alice.uid, "C->A reply #$i")
        }
        pumpMeshNetwork(all, t0)

        val msgsOnA = nodeA.db.messageDao().observeForChat(charlie.uid).first()
        val msgsOnC = nodeC.db.messageDao().observeForChat(alice.uid).first()
        assertEquals(20, msgsOnA.size)
        assertEquals(20, msgsOnC.size)
        assertTrue(msgsOnA.filter { it.senderId == alice.uid }.all { it.status == DeliveryStatus.DELIVERED.name })
        assertTrue(msgsOnC.filter { it.senderId == charlie.uid }.all { it.status == DeliveryStatus.DELIVERED.name })

        // Verify S4 on A sees Charlie via 2 BT hops (learned from B's ACK relay)
        nodeA.meshRepo.updateNearbyPeers(listOf(nodeB.peerEntry))
        val s4A = androidx.lifecycle.ViewModelProvider(
            viewModelStore,
            object : androidx.lifecycle.ViewModelProvider.Factory {
                @Suppress("UNCHECKED_CAST")
                override fun <T : androidx.lifecycle.ViewModel> create(modelClass: Class<T>): T =
                    S4ViewModel(nodeA.chatRepo, nodeA.sosRepo) as T
            },
        )["s4A", S4ViewModel::class.java]
        assertEquals("2 BT hops", s4A.chats.first { it.isNotEmpty() }.first().reachabilityLabel)

        // Step 3 Gate: Crowd Channel #main-stage between A & C (zero QR for channel) via B
        nodeA.channelRepo.joinOrCreateChannel("#main-stage", hopRadius = 3, nowSec = t0)
        nodeC.channelRepo.joinOrCreateChannel("main-stage", hopRadius = 3, nowSec = t0)
        nodeA.channelRepo.sendChannelMessage("main-stage", "Gate 3 open!")
        pumpMeshNetwork(all, t0 + 1)
        val chanMsgsOnC = nodeC.channelRepo.observeMessages("main-stage").first()
        assertEquals(1, chanMsgsOnC.size)
        assertEquals("Gate 3 open!", chanMsgsOnC.first().bodyOrMediaRef)
        assertTrue(chanMsgsOnC.first().senderId.startsWith("Alice"))

        // Step 3 Gate: Priority-0 SOS Flare overtakes queued File/DTN, reaches B & C, activates S4 banner
        nodeA.router.enqueue(RoutedOutboundItem("file_low", "000000000000000000000000", PacketType.FILE_CHUNK, Priority.FILE_CHUNK, t0, byteArrayOf(1, 2, 3)))
        nodeA.sosRepo.broadcastSosFlare("Medical")
        assertEquals(PacketType.SOS_FLARE, nodeA.router.pollNext()?.packetType) // Priority 0 popped first!
        nodeA.router.clear()

        // Broadcast fresh SOS through full mesh A -> B -> C
        nodeA.sosRepo.broadcastSosFlare("Trapped")
        pumpMeshNetwork(all, t0 + 2)

        val flaresOnB = nodeB.db.sosFlareDao().observeActive(t0).first()
        val flaresOnC = nodeC.db.sosFlareDao().observeActive(t0).first()
        assertEquals(1, flaresOnB.size)
        assertEquals(1, flaresOnC.size)
        assertEquals(1, flaresOnB.first().minHops)
        assertEquals(2, flaresOnC.first().minHops)
        assertEquals("Trapped", flaresOnC.first().condition)
        assertFalse(flaresOnC.first().isMine)

        val s4C = androidx.lifecycle.ViewModelProvider(
            viewModelStore,
            object : androidx.lifecycle.ViewModelProvider.Factory {
                @Suppress("UNCHECKED_CAST")
                override fun <T : androidx.lifecycle.ViewModel> create(modelClass: Class<T>): T =
                    S4ViewModel(nodeC.chatRepo, nodeC.sosRepo) as T
            },
        )["s4C", S4ViewModel::class.java]
        assertEquals(1, s4C.unreadSosCount.first { it == 1 })

        // Step 3 Gate: 50-packet spam flood on B throttles cleanly via RateLimiter
        var accepted = 0
        repeat(50) { idx ->
            val spam = CborCodec.encodePacket(
                MrGramPacket(
                    type = PacketType.MSG,
                    packetId = ByteArray(16) { (idx + 1).toByte() },
                    msgId = ByteArray(16) { (idx + 80).toByte() },
                    priority = Priority.TEXT_VOICE,
                    hopCount = 0,
                    hopLimit = 3,
                    createdAt = t0 + 5,
                    expiresAt = t0 + 600,
                    copiesLeft = 1,
                    destTag = ByteArray(12) { idx.toByte() },
                    routeHint = RouteHint.LOCAL,
                    powNonce = 0L,
                    payloadCiphertext = byteArrayOf(9, 8, 7),
                )
            )
            if (nodeB.engine.handleIncomingFrame(spam, "Flooder", "ADDR_FLOOD", nowSec = t0 + 5, nowMs = (t0 + 5) * 1000L) !is IncomingPacketResult.Dropped) {
                accepted++
            }
        }
        assertEquals(15, accepted)
        assertEquals(35L, nodeB.engine.rateLimiter.throttledCount)
    }
}
