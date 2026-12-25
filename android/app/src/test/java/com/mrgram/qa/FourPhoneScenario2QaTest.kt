package com.mrgram.qa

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
import com.mrgram.core.protocol.PacketType
import com.mrgram.daemon.BeaconLeaseLoop
import com.mrgram.daemon.BridgeGatekeeper
import com.mrgram.daemon.BridgePauseReason
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.IncomingPacketResult
import com.mrgram.daemon.OutboundFrame
import com.mrgram.daemon.OutboundRouterLoop
import com.mrgram.daemon.ble.BleAdvertPayload
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.daemon.ble.GattFrameCodec
import com.mrgram.daemon.ble.GattFrameReassembler
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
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
 * Full 4-phone Scenario 2 QA simulation:
 * Offline Phone A <-> Relay B <-> Bridge C (Internet) <==Cloud Server==> Online Phone D
 * Verifies MTU-23 BLE chunking, GW_BEACON gradient propagation, BridgeGatekeeper quota/battery
 * cutoffs, Cloud Server dispatch, and return DELIVERY_ACK (D -> Server -> C -> B -> A).
 */
@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class FourPhoneScenario2QaTest {

    private val dispatcher = UnconfinedTestDispatcher()
    private lateinit var nodeA: VirtualPhone
    private lateinit var nodeB: VirtualPhone
    private lateinit var nodeC: VirtualPhone
    private lateinit var nodeD: VirtualPhone
    private lateinit var cloudServer: InMemoryCloudRelay

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class InMemoryCloudRelay {
        val originBridgeByMsgId = HashMap<String, VirtualPhone>()
        val subscribersByTag = HashMap<String, MutableList<VirtualPhone>>()
        val outboundServerFrames = ArrayDeque<Pair<VirtualPhone, ByteArray>>()
        var mailboxCount = 0

        fun subscribe(phone: VirtualPhone, tags: Set<String>) {
            for (tag in tags) {
                subscribersByTag.getOrPut(tag) { mutableListOf() }.add(phone)
            }
        }

        fun uploadFrom(sender: VirtualPhone, wireBytes: ByteArray): Boolean {
            val pkt = CborCodec.decodePacket(wireBytes)
            val msgIdHex = HexUtils.toHex(pkt.msgId)
            val destTagHex = HexUtils.toHex(pkt.destTag)
            if (sender.hasInternet && pkt.type != PacketType.ACK) {
                originBridgeByMsgId[msgIdHex] = sender
            }
            val subs = subscribersByTag[destTagHex].orEmpty().filter { it !== sender && it.hasInternet }
            if (subs.isNotEmpty()) {
                subs.forEach { outboundServerFrames.addLast(it to wireBytes) }
                return true
            }
            if (pkt.type == PacketType.ACK) {
                val bridge = originBridgeByMsgId[msgIdHex]
                if (bridge != null && bridge.hasInternet) {
                    outboundServerFrames.addLast(bridge to wireBytes)
                    return true
                }
            }
            mailboxCount++
            return false
        }
    }

    private inner class VirtualPhone(
        val name: String,
        val btAddr: String,
        val nodeIdBytes: ByteArray,
        var hasInternet: Boolean,
        var batteryPct: Int,
        var isMeteredCellular: Boolean,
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
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val router = OutboundRouterLoop()
        val reassembler = GattFrameReassembler()
        val beaconLoop = BeaconLeaseLoop(db.seenPacketDao())
        val engine = DirectMessageEngine(
            db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(),
            db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao(), db.gatewayDao(),
        )
        val daemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) {
                router.enqueue(
                    OutboundRouterLoop.fromPacket(
                        CborCodec.decodePacket(frame.wireBytes),
                        frame.wireBytes,
                        forceFlood = frame.forceFlood,
                    )
                )
            }
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, daemon, meshRepo)
        val sosRepo = SosRepository(
            db.sosFlareDao(), engine,
            object : DeviceTelemetryProvider {
                override fun readSnapshot() = DeviceTelemetry(null, null, batteryPct)
            },
            daemon,
        )
        val advert = BleAdvertPayload(ephemeralNodeId = nodeIdBytes)
        val peerEntry = NearbyPeer(advert.nodeIdHex, btAddr, -62, false, 0, 0L)
        val bleNeighbors = mutableListOf<VirtualPhone>()
    }

    private suspend fun pumpScenario2(nodes: List<VirtualPhone>, baseNowSec: Long) {
        var progress = true
        var guard = 0
        var tickMs = baseNowSec * 1000L
        while (progress && guard < 250) {
            progress = false
            guard++

            // Drain Cloud Relay server pushes first
            while (cloudServer.outboundServerFrames.isNotEmpty()) {
                progress = true
                tickMs += 200L
                val stepSec = tickMs / 1000L
                val (target, bytes) = cloudServer.outboundServerFrames.removeFirst()
                when (val rx = target.engine.handleIncomingFrame(bytes, "Cloud Relay", DirectMessageEngine.CLOUD_PEER_ADDRESS, null, stepSec, tickMs)) {
                    is IncomingPacketResult.MessageReceived -> {
                        cloudServer.uploadFrom(target, rx.ackWireBytes)
                    }
                    is IncomingPacketResult.Forward -> {
                        target.router.enqueue(
                            OutboundRouterLoop.fromPacket(rx.directive.packet, rx.directive.wireBytes, rx.directive.excludePeerAddress, rx.directive.forceFlood, isRelayForward = true)
                        )
                    }
                    else -> Unit
                }
            }

            // Drain BLE outbound queues
            for (sender in nodes) {
                val item = sender.router.pollNext() ?: continue
                progress = true
                tickMs += 400L
                val stepSec = tickMs / 1000L

                val route = when {
                    item.packetType == PacketType.ACK ->
                        sender.db.neighborRouteDao().getRoute("ack:${item.msgId}")
                            ?: item.destTagHex.takeIf { it.isNotEmpty() }?.let { sender.db.neighborRouteDao().getRoute(it) }
                    item.destTagHex.isNotEmpty() -> sender.db.neighborRouteDao().getRoute(item.destTagHex)
                    else -> null
                }
                val bestGw = sender.db.gatewayDao().getBestGateway(stepSec)
                val peerEntries = sender.bleNeighbors.map { it.peerEntry.copy(lastSeenMs = tickMs) }
                val decision = sender.router.resolveTargets(item, route, peerEntries, stepSec, bestGw)

                for (targetPeer in decision.targets) {
                    val receiver = sender.bleNeighbors.first { it.btAddr == targetPeer.bluetoothAddress }
                    val chunks = GattFrameCodec.split(item.wireBytes, attMtu = BleConstants.DEFAULT_ATT_MTU)
                    var assembled: ByteArray? = null
                    for (chunk in chunks) {
                        val done = receiver.reassembler.onChunk(sender.btAddr, chunk, tickMs)
                        if (done != null) assembled = done
                    }
                    val frameBytes = assembled ?: error("MTU-23 reassembly failed")
                    if (!item.isRelayForward && item.packetType == PacketType.MSG) {
                        sender.engine.markRelayed(item.msgId, receiver.name, stepSec)
                    }
                    when (val rx = receiver.engine.handleIncomingFrame(frameBytes, sender.name, sender.btAddr, -62, stepSec, tickMs)) {
                        is IncomingPacketResult.GatewayBeaconReceived -> {
                            rx.forward?.let { fwd ->
                                receiver.router.enqueue(
                                    OutboundRouterLoop.fromPacket(fwd.packet, fwd.wireBytes, fwd.excludePeerAddress, fwd.forceFlood, isRelayForward = true)
                                )
                            }
                        }
                        is IncomingPacketResult.MessageReceived -> {
                            receiver.router.enqueue(OutboundRouterLoop.fromPacket(rx.ackPacket, rx.ackWireBytes))
                        }
                        is IncomingPacketResult.Forward -> {
                            val fwd = rx.directive
                            if (receiver.hasInternet) {
                                val cfg = receiver.bridgeRepo.getConfig()
                                val allowed = BridgeGatekeeper.canRelayToServer(
                                    fwd.packet, fwd.wireBytes.size, cfg, receiver.batteryPct, receiver.isMeteredCellular, true, stepSec,
                                )
                                if (allowed) {
                                    cloudServer.uploadFrom(receiver, fwd.wireBytes)
                                    receiver.bridgeRepo.recordTransitRelayUsage(fwd.wireBytes.size, receiver.isMeteredCellular, stepSec)
                                }
                            } else {
                                receiver.router.enqueue(
                                    OutboundRouterLoop.fromPacket(fwd.packet, fwd.wireBytes, fwd.excludePeerAddress, fwd.forceFlood, isRelayForward = true)
                                )
                            }
                        }
                        else -> Unit
                    }
                }
            }
        }
        assertTrue("Pump exceeded guard iterations", guard < 250)
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(dispatcher)
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        cloudServer = InMemoryCloudRelay()
        nodeA = VirtualPhone("PhoneA", "AA:00:00:00:00:01", byteArrayOf(1, 0, 0, 0, 0, 1), hasInternet = false, batteryPct = 85, isMeteredCellular = false, ctx = ctx)
        nodeB = VirtualPhone("PhoneB", "BB:00:00:00:00:02", byteArrayOf(2, 0, 0, 0, 0, 2), hasInternet = false, batteryPct = 80, isMeteredCellular = false, ctx = ctx)
        nodeC = VirtualPhone("PhoneC", "CC:00:00:00:00:03", byteArrayOf(3, 0, 0, 0, 0, 3), hasInternet = true, batteryPct = 90, isMeteredCellular = true, ctx = ctx)
        nodeD = VirtualPhone("PhoneD", "DD:00:00:00:00:04", byteArrayOf(4, 0, 0, 0, 0, 4), hasInternet = true, batteryPct = 95, isMeteredCellular = false, ctx = ctx)

        // BLE topology: A <-> B <-> C; D is far away (Internet only, NO BLE link to A, B, or C!)
        nodeA.bleNeighbors.add(nodeB)
        nodeB.bleNeighbors.addAll(listOf(nodeA, nodeC))
        nodeC.bleNeighbors.add(nodeB)
    }

    @After
    fun tearDown() {
        listOf(nodeA, nodeB, nodeC, nodeD).forEach { it.db.close() }
        Dispatchers.resetMain()
    }

    @Test
    fun `Scenario 2 4-phone gate A-B-BridgeC-Server-OnlineD delivers and returns DELIVERY_ACK`() = runTest(dispatcher) {
        val t0 = System.currentTimeMillis() / 1000L
        val all = listOf(nodeA, nodeB, nodeC, nodeD)

        // Identities & QR pair A <-> D only (B and C have zero contacts!)
        val alice = nodeA.idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = t0)
        nodeB.idRepo.createIdentity("RelayB", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = t0)
        nodeC.idRepo.createIdentity("BridgeC", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 32).toByte() }), nowEpochSec = t0)
        val devD = nodeD.idRepo.createIdentity("DaveOnline", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 48).toByte() }), nowEpochSec = t0)

        assertTrue(nodeA.chatRepo.pairFromQrUri(nodeD.idRepo.buildSignedQrUri(), t0) is QrPairResult.Success)
        assertTrue(nodeD.chatRepo.pairFromQrUri(nodeA.idRepo.buildSignedQrUri(), t0) is QrPairResult.Success)

        // Online D subscribes its rotating dest_tags on Cloud Server
        val dTags = nodeD.engine.collectSubscribedDestTags(t0).toSet()
        cloudServer.subscribe(nodeD, dTags)

        // Bridge C advertises GW_BEACON -> B (1 hop) -> A (2 hops)
        nodeC.bridgeRepo.applyStandardPreset()
        val gwIdC = BeaconLeaseLoop.gwIdFromNodeHex(HexUtils.toHex(nodeC.nodeIdBytes))
        val beacon = nodeC.beaconLoop.buildGwBeaconFrame(gwIdC, acceptsFiles = false, nowSec = t0)
        nodeC.router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(beacon.wireBytes), beacon.wireBytes, forceFlood = true))
        pumpScenario2(all, t0)

        val gwOnB = nodeB.db.gatewayDao().getBestGateway(t0)
        val gwOnA = nodeA.db.gatewayDao().getBestGateway(t0)
        assertEquals(1, gwOnB?.hopCount)
        assertEquals(2, gwOnA?.hopCount)
        assertEquals(nodeB.btAddr, gwOnA?.nextHopPeerId)

        // Verify A's S4 shows "Via Bridge" when offline near B
        nodeA.meshRepo.updateNearbyPeers(listOf(nodeB.peerEntry))
        val s4A = S4ViewModel(nodeA.chatRepo, nodeA.sosRepo)
        assertEquals("Via Bridge", s4A.chats.first { it.isNotEmpty() }.first().reachabilityLabel)

        // Offline A sends message to D -> A -> B -> Bridge C -> Server -> Online D -> ACK -> Server -> C -> B -> A
        val msgId = nodeA.chatRepo.sendDirectText(devD.uid, "Hello D over Scenario 2 Bridge!")
        pumpScenario2(all, t0 + 1)

        val msgsOnD = nodeD.db.messageDao().observeForChat(alice.uid).first()
        assertEquals(1, msgsOnD.size)
        assertEquals("Hello D over Scenario 2 Bridge!", msgsOnD.first().bodyOrMediaRef)
        assertEquals(DeliveryStatus.DELIVERED.name, msgsOnD.first().status)

        val savedOnA = nodeA.db.messageDao().getById(msgId)
        assertEquals(DeliveryStatus.DELIVERED.name, savedOnA?.status)
        assertEquals(1, nodeC.bridgeRepo.getConfig().helpedDeliverCount)
        assertTrue(nodeC.bridgeRepo.getConfig().cellularBytesToday > 0L)

        // Verify Bridge C stopping via Mode = OFF or Battery < floor stops GW_BEACON & rejects transit uploads
        nodeC.bridgeRepo.updateBridgeSettings(mode = BridgeMode.OFF)
        val offPolicy = nodeC.beaconLoop.evaluatePolicy(nodeC.bridgeRepo.getConfig(), nodeC.batteryPct, nodeC.isMeteredCellular, cloudConnected = true, nowSec = t0 + 2)
        assertFalse(offPolicy.canAdvertiseBeacon)
        assertEquals(BridgePauseReason.MODE_OFF, offPolicy.pauseReason)

        nodeA.chatRepo.sendDirectText(devD.uid, "Should NOT bridge while C is OFF")
        pumpScenario2(all, t0 + 3)
        assertEquals(1, nodeD.db.messageDao().observeForChat(alice.uid).first().size)

        // Re-enable Bridge mode, then drop battery below floor -> must still stop beacon & block transit
        nodeC.bridgeRepo.updateBridgeSettings(mode = BridgeMode.SOS_TEXT, batteryFloorPct = 25)
        nodeC.batteryPct = 18
        val lowBatPolicy = nodeC.beaconLoop.evaluatePolicy(nodeC.bridgeRepo.getConfig(), nodeC.batteryPct, nodeC.isMeteredCellular, cloudConnected = true, nowSec = t0 + 4)
        assertFalse(lowBatPolicy.canAdvertiseBeacon)
        assertEquals(BridgePauseReason.LOW_BATTERY, lowBatPolicy.pauseReason)
        pumpScenario2(all, t0 + 5)
        assertEquals(1, nodeD.db.messageDao().observeForChat(alice.uid).first().size)
    }
}
