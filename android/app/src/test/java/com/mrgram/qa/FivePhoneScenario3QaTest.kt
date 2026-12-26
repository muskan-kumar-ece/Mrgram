package com.mrgram.qa

import android.content.Context
import androidx.lifecycle.SavedStateHandle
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
import com.mrgram.daemon.BeaconLeaseLoop
import com.mrgram.daemon.BridgeGatekeeper
import com.mrgram.daemon.DaemonController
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
import com.mrgram.ui.screens.S11ViewModel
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
 * Full 5-phone Scenario 3 QA simulation:
 * Zone A: (Offline Phone A <-> Bridge G1) <== Cloud Server ==> Zone B: (Bridge G2 <-> Relay R <-> Offline Target D)
 *
 * Verifies:
 * 1. Pre-registered tag bindings + Ed25519-signed REACH_LEASE (`D -> R -> G2 -> Server`).
 * 2. Dual-Bridge E2EE delivery (`A -> G1 -> Server -> BRIDGE_DELIVER -> G2 -> R -> D`) and
 *    return `DELIVERY_ACK` (`D -> R -> G2 -> Server -> G1 -> A`) with zero direct BLE between Zone A & B.
 * 3. All 5 DeliveryStatus stages (`QUEUED -> RELAYED -> AT_BRIDGE -> AT_SERVER -> DELIVERED`) in S11.
 * 4. Multi-hop `REACH_FAILED` failover when Target D walks out of Zone B (`R -> G2 -> Server -> Mailbox`),
 *    then D reconnects online and drains the queued mailbox message cleanly.
 */
@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class FivePhoneScenario3QaTest {

    private val dispatcher = UnconfinedTestDispatcher()
    private lateinit var phoneA: VirtualNode
    private lateinit var bridgeG1: VirtualNode
    private lateinit var bridgeG2: VirtualNode
    private lateinit var relayR: VirtualNode
    private lateinit var phoneD: VirtualNode
    private lateinit var server: DualBridgeInMemoryServer

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private data class LeaseRec(
        val token: String,
        val gwId: String,
        val leaseTagHex: String,
        val bridge: VirtualNode,
        val hopDistance: Int,
        val expiresAt: Long,
    )

    private class DualBridgeInMemoryServer {
        val pubKeys = HashMap<String, ByteArray>()
        val tagToToken = HashMap<String, String>()
        val leasesByToken = HashMap<String, MutableList<LeaseRec>>()
        val originBridgeByMsgId = HashMap<String, VirtualNode>()
        val bridgesByGwId = HashMap<String, VirtualNode>()
        val pendingBridgePayloads = HashMap<String, Pair<String, ByteArray>>()
        val mailbox = ArrayList<Triple<String, String, ByteArray>>() // msgId, destTag, wireBytes
        val pushQueue = ArrayDeque<Pair<VirtualNode, ServerDownEvent>>()

        data class ServerDownEvent(
            val reason: String,
            val wireBytes: ByteArray,
            val leaseTag: String = "",
            val msgId: String = "",
        )

        fun registerPreTrip(node: VirtualNode, edPubHex: String, tokenHex: String, forwardTags: List<String>) {
            pubKeys[tokenHex] = HexUtils.fromHex(edPubHex)
            for (tag in forwardTags) {
                tagToToken[tag] = tokenHex
            }
        }

        fun uploadFromBridge(senderBridge: VirtualNode, gwId: String, wireBytes: ByteArray, nowSec: Long): Boolean {
            bridgesByGwId[gwId] = senderBridge
            val pkt = CborCodec.decodePacket(wireBytes)
            val msgIdHex = HexUtils.toHex(pkt.msgId)
            val destTagHex = HexUtils.toHex(pkt.destTag)

            if (pkt.type == PacketType.REACH_LEASE) {
                val lease = CborCodec.decodeReachLease(pkt.payloadCiphertext)
                val tokHex = HexUtils.toHex(lease.serverRoutingToken)
                val edPub = pubKeys[tokHex] ?: return false
                val unsigned = CborCodec.encodeReachLeaseUnsigned(
                    lease.serverRoutingToken, lease.gwId, lease.hopDistance, lease.issuedAt, lease.expiresAt,
                )
                if (!CryptoManager.verifyEd25519(edPub, unsigned, lease.targetSig)) return false
                val list = leasesByToken.getOrPut(tokHex) { mutableListOf() }
                list.removeAll { it.gwId == lease.gwId || it.expiresAt <= nowSec }
                list.add(LeaseRec(tokHex, lease.gwId, destTagHex, senderBridge, lease.hopDistance, lease.expiresAt))
                list.sortBy { it.hopDistance }
                if (list.size > 2) list.subList(2, list.size).clear()
                return true
            }

            if (pkt.type == PacketType.ACK) {
                pendingBridgePayloads.remove(msgIdHex)
                mailbox.removeAll { it.first == msgIdHex }
                val origin = originBridgeByMsgId[msgIdHex]
                if (origin != null && origin.hasInternet) {
                    pushQueue.addLast(origin to ServerDownEvent("RETURN_ACK", wireBytes, msgId = msgIdHex))
                    return true
                }
                return false
            }

            if (senderBridge.hasInternet) {
                originBridgeByMsgId[msgIdHex] = senderBridge
            }

            val tok = tagToToken[destTagHex]
            val activeLeases = if (tok != null) leasesByToken[tok].orEmpty().filter { it.expiresAt > nowSec && it.gwId != gwId } else emptyList()
            val primary = activeLeases.firstOrNull()
            if (primary != null && primary.bridge.hasInternet) {
                pendingBridgePayloads[msgIdHex] = destTagHex to wireBytes
                pushQueue.addLast(
                    primary.bridge to ServerDownEvent(
                        reason = "BRIDGE_DELIVER",
                        wireBytes = wireBytes,
                        leaseTag = primary.leaseTagHex,
                        msgId = msgIdHex,
                    )
                )
                return true
            }

            mailbox.add(Triple(msgIdHex, destTagHex, wireBytes))
            return false
        }

        fun reportReachFailed(msgIdHex: String, gwId: String) {
            for (list in leasesByToken.values) {
                list.removeAll { it.gwId == gwId }
            }
            val pending = pendingBridgePayloads.remove(msgIdHex) ?: return
            if (mailbox.none { it.first == msgIdHex }) {
                mailbox.add(Triple(msgIdHex, pending.first, pending.second))
            }
        }

        fun drainMailboxOnReconnect(onlineNode: VirtualNode, subscribedTags: Set<String>) {
            val iter = mailbox.iterator()
            while (iter.hasNext()) {
                val (msgId, tag, bytes) = iter.next()
                if (tag in subscribedTags) {
                    iter.remove()
                    pushQueue.addLast(onlineNode to ServerDownEvent("MAILBOX_DRAIN", bytes, msgId = msgId))
                }
            }
        }
    }

    private inner class VirtualNode(
        val name: String,
        val btAddr: String,
        val nodeIdBytes: ByteArray,
        var hasInternet: Boolean,
        val gwId: String?,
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
        val peerEntry = NearbyPeer(BleAdvertPayload(ephemeralNodeId = nodeIdBytes).nodeIdHex, btAddr, -60, hasInternet, 0, 0L)
        val bleNeighbors = mutableListOf<VirtualNode>()
    }

    private suspend fun pumpScenario3(nodes: List<VirtualNode>, baseNowSec: Long) {
        var progress = true
        var guard = 0
        var tickMs = baseNowSec * 1000L
        while (progress && guard < 350) {
            progress = false
            guard++

            while (server.pushQueue.isNotEmpty()) {
                progress = true
                tickMs += 150L
                val stepSec = tickMs / 1000L
                val (target, down) = server.pushQueue.removeFirst()

                if (down.reason == "BRIDGE_DELIVER") {
                    val leaseTagBytes = HexUtils.fromHex(down.leaseTag)
                    val wrapped = target.engine.buildBridgeDeliverPacket(down.wireBytes, leaseTagBytes, stepSec)
                    if (wrapped == null) {
                        server.reportReachFailed(down.msgId, target.gwId.orEmpty())
                        continue
                    }
                    val route = target.db.neighborRouteDao().getRoute(down.leaseTag)
                    val hasPeer = route != null && target.bleNeighbors.any { it.btAddr == route.nextHopPeerId }
                    if (!hasPeer) {
                        server.reportReachFailed(down.msgId, target.gwId.orEmpty())
                        continue
                    }
                    target.router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(wrapped.wireBytes), wrapped.wireBytes))
                } else {
                    when (val rx = target.engine.handleIncomingFrame(down.wireBytes, "Cloud Relay", DirectMessageEngine.CLOUD_PEER_ADDRESS, null, stepSec, tickMs)) {
                        is IncomingPacketResult.Forward -> {
                            target.router.enqueue(
                                OutboundRouterLoop.fromPacket(
                                    rx.directive.packet,
                                    rx.directive.wireBytes,
                                    rx.directive.excludePeerAddress,
                                    rx.directive.forceFlood,
                                    isRelayForward = true,
                                )
                            )
                        }
                        is IncomingPacketResult.MessageReceived -> {
                            if (target.hasInternet) {
                                server.uploadFromBridge(target, target.gwId.orEmpty(), rx.ackWireBytes, stepSec)
                            } else {
                                target.router.enqueue(OutboundRouterLoop.fromPacket(rx.ackPacket, rx.ackWireBytes))
                            }
                        }
                        else -> Unit
                    }
                }
            }

            for (sender in nodes) {
                val item = sender.router.pollNext() ?: continue
                progress = true
                tickMs += 250L
                val stepSec = tickMs / 1000L

                val route = when {
                    item.packetType == PacketType.ACK || item.packetType == PacketType.REACH_FAILED ->
                        sender.db.neighborRouteDao().getRoute("ack:${item.msgId}")
                            ?: item.destTagHex.takeIf { it.isNotEmpty() }?.let { sender.db.neighborRouteDao().getRoute(it) }
                    item.packetType == PacketType.REACH_LEASE -> null
                    item.destTagHex.isNotEmpty() -> sender.db.neighborRouteDao().getRoute(item.destTagHex)
                    else -> null
                }
                val bestGw = sender.db.gatewayDao().getBestGateway(stepSec)
                val peers = sender.bleNeighbors.map { it.peerEntry.copy(lastSeenMs = tickMs) }
                val decision = sender.router.resolveTargets(item, route, peers, stepSec, bestGw)

                if (decision.targets.isEmpty()) {
                    if (item.packetType == PacketType.BRIDGE_DELIVER) {
                        if (!item.isRelayForward && sender.hasInternet) {
                            server.reportReachFailed(item.msgId, sender.gwId.orEmpty())
                        } else if (item.isRelayForward) {
                            val rf = sender.engine.buildReachFailedPacket(
                                HexUtils.fromHex(item.msgId), "", HexUtils.fromHex(item.destTagHex), "TARGET_UNREACHABLE", stepSec,
                            )
                            if (rf != null) {
                                sender.router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(rf.wireBytes), rf.wireBytes))
                            }
                        }
                    }
                    continue
                }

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

                    when (val rx = receiver.engine.handleIncomingFrame(frameBytes, sender.name, sender.btAddr, -60, stepSec, tickMs)) {
                        is IncomingPacketResult.GatewayBeaconReceived -> {
                            rx.forward?.let { fwd ->
                                receiver.router.enqueue(
                                    OutboundRouterLoop.fromPacket(fwd.packet, fwd.wireBytes, fwd.excludePeerAddress, fwd.forceFlood, isRelayForward = true)
                                )
                            }
                        }
                        is IncomingPacketResult.MessageReceived -> {
                            if (receiver.hasInternet) {
                                server.uploadFromBridge(receiver, receiver.gwId.orEmpty(), rx.ackWireBytes, stepSec)
                            } else {
                                receiver.router.enqueue(OutboundRouterLoop.fromPacket(rx.ackPacket, rx.ackWireBytes))
                            }
                        }
                        is IncomingPacketResult.ReachFailedReceived -> {
                            if (receiver.hasInternet) {
                                server.reportReachFailed(HexUtils.toHex(rx.payload.msgId), receiver.gwId.orEmpty())
                            } else {
                                rx.forward?.let { fwd ->
                                    receiver.router.enqueue(
                                        OutboundRouterLoop.fromPacket(fwd.packet, fwd.wireBytes, fwd.excludePeerAddress, false, isRelayForward = true)
                                    )
                                }
                            }
                        }
                        is IncomingPacketResult.BridgeDeliverFailed -> {
                            val rf = receiver.engine.buildReachFailedPacket(
                                HexUtils.fromHex(rx.msgId), "", HexUtils.fromHex(rx.destTagHex), rx.reason, stepSec,
                            )
                            if (rf != null) {
                                receiver.router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(rf.wireBytes), rf.wireBytes))
                            }
                        }
                        is IncomingPacketResult.Forward -> {
                            val fwd = rx.directive
                            if (receiver.hasInternet) {
                                val cfg = receiver.bridgeRepo.getConfig()
                                if (BridgeGatekeeper.canRelayToServer(fwd.packet, fwd.wireBytes.size, cfg, 85, false, true, stepSec)) {
                                    if (fwd.packet.type == PacketType.MSG) {
                                        val receiptBridge = receiver.engine.buildBridgeProgressReceipt(
                                            fwd.packet.msgId, fwd.packet.destTag, DeliveryStatus.AT_BRIDGE, receiver.gwId.orEmpty(), stepSec,
                                        )
                                        if (receiptBridge != null) {
                                            receiver.router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(receiptBridge.wireBytes), receiptBridge.wireBytes))
                                        }
                                    }
                                    val ok = server.uploadFromBridge(receiver, receiver.gwId.orEmpty(), fwd.wireBytes, stepSec)
                                    if (fwd.packet.type == PacketType.MSG && ok) {
                                        val receiptSrv = receiver.engine.buildBridgeProgressReceipt(
                                            fwd.packet.msgId, fwd.packet.destTag, DeliveryStatus.AT_SERVER, receiver.gwId.orEmpty(), stepSec,
                                        )
                                        if (receiptSrv != null) {
                                            receiver.router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(receiptSrv.wireBytes), receiptSrv.wireBytes))
                                        }
                                    }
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
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(dispatcher)
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        server = DualBridgeInMemoryServer()
        phoneA = VirtualNode("PhoneA", "AA:00:00:00:00:01", byteArrayOf(1, 1, 1, 1, 1, 1), hasInternet = false, gwId = null, ctx)
        bridgeG1 = VirtualNode("BridgeG1", "11:00:00:00:00:02", byteArrayOf(2, 2, 2, 2, 2, 2), hasInternet = true, gwId = "gw-zone-a", ctx)
        bridgeG2 = VirtualNode("BridgeG2", "22:00:00:00:00:03", byteArrayOf(3, 3, 3, 3, 3, 3), hasInternet = true, gwId = "gw-zone-b", ctx)
        relayR = VirtualNode("RelayR", "BB:00:00:00:00:04", byteArrayOf(4, 4, 4, 4, 4, 4), hasInternet = false, gwId = null, ctx)
        phoneD = VirtualNode("PhoneD", "DD:00:00:00:00:05", byteArrayOf(5, 5, 5, 5, 5, 5), hasInternet = false, gwId = null, ctx)

        // Two completely isolated offline BLE islands:
        // Zone A: phoneA <-> bridgeG1
        phoneA.bleNeighbors.add(bridgeG1)
        bridgeG1.bleNeighbors.add(phoneA)
        // Zone B: bridgeG2 <-> relayR <-> phoneD
        bridgeG2.bleNeighbors.add(relayR)
        relayR.bleNeighbors.addAll(listOf(bridgeG2, phoneD))
        phoneD.bleNeighbors.add(relayR)
    }

    @After
    fun tearDown() {
        listOf(phoneA, bridgeG1, bridgeG2, relayR, phoneD).forEach { it.db.close() }
        Dispatchers.resetMain()
    }

    @Test
    fun `Scenario 3 Dual-Bridge delivery achieves 5-stage S11 trace and fails over cleanly via multi-hop REACH_FAILED`() = runTest(dispatcher) {
        val nowSec = System.currentTimeMillis() / 1000L
        val idA = phoneA.idRepo.createIdentity("Sender A", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x11 }), nowEpochSec = nowSec)
        bridgeG1.idRepo.createIdentity("Bridge G1", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x22 }), nowEpochSec = nowSec)
        bridgeG2.idRepo.createIdentity("Bridge G2", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x33 }), nowEpochSec = nowSec)
        relayR.idRepo.createIdentity("Relay R", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x44 }), nowEpochSec = nowSec)
        val idD = phoneD.idRepo.createIdentity("Target D", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x55 }), nowEpochSec = nowSec)

        // Pair A <-> D offline via QR; leave G1, G2, R as zero-contact relays
        assertTrue(phoneA.chatRepo.pairFromQrUri(phoneD.idRepo.buildSignedQrUri(), nowSec) is QrPairResult.Success)
        assertTrue(phoneD.chatRepo.pairFromQrUri(phoneA.idRepo.buildSignedQrUri(), nowSec) is QrPairResult.Success)

        // Pre-Trip online sync registered D's pubKey + 48h rotating tags on Server before D went offline
        val tokenD = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(HexUtils.fromHex(idD.ed25519Pub)))
        server.registerPreTrip(phoneD, idD.ed25519Pub, tokenD, phoneD.engine.collectSubscribedDestTags(nowSec))

        val allNodes = listOf(phoneA, bridgeG1, bridgeG2, relayR, phoneD)

        // Step A: Bridges G1 & G2 emit GW_BEACON in their isolated zones
        val beaconG1 = bridgeG1.beaconLoop.buildGwBeaconFrame("gw-zone-a", acceptsFiles = false, nowSec = nowSec)
        bridgeG1.daemon.enqueueRoutedFrame(beaconG1)
        val beaconG2 = bridgeG2.beaconLoop.buildGwBeaconFrame("gw-zone-b", acceptsFiles = false, nowSec = nowSec)
        bridgeG2.daemon.enqueueRoutedFrame(beaconG2)
        pumpScenario3(allNodes, nowSec)

        assertEquals("gw-zone-a", phoneA.db.gatewayDao().getBestGateway(nowSec + 5)?.gwId)
        val gwForD = phoneD.db.gatewayDao().getBestGateway(nowSec + 5)
        assertEquals("gw-zone-b", gwForD?.gwId)
        assertEquals(2, gwForD?.hopCount)

        // Target D in Zone B registers signed REACH_LEASE: D -> Relay R -> Bridge G2 -> Server
        val leaseCandidate = phoneD.beaconLoop.selectLeaseGatewayToAnnounce(gwForD, cloudConnected = false, nowSec = nowSec + 5, nowMs = (nowSec + 5) * 1000L)!!
        val leaseFrame = phoneD.engine.buildReachLeasePacket(
            gwId = leaseCandidate.gwId,
            hopDistance = leaseCandidate.hopCount,
            ed25519Priv = phoneD.idRepo.getVaultSecrets()!!.ed25519Priv,
            nowSec = nowSec + 5,
        )!!
        phoneD.beaconLoop.recordLeaseEmitted(leaseCandidate.gwId, leaseCandidate.hopCount, (nowSec + 5) * 1000L)
        phoneD.daemon.enqueueRoutedFrame(leaseFrame)
        pumpScenario3(allNodes, nowSec + 5)

        assertEquals(1, server.leasesByToken[tokenD]?.size)
        assertEquals("gw-zone-b", server.leasesByToken[tokenD]?.first()?.gwId)

        // Step B: Phone A in Zone A messages Offline D -> G1 -> Server -> BRIDGE_DELIVER -> G2 -> R -> D -> RETURN ACK
        val msgId1 = phoneA.chatRepo.sendDirectText(idD.uid, "Camp 2 clear via Dual Bridge")
        pumpScenario3(allNodes, nowSec + 10)

        // D received message
        val dMsgs = phoneD.db.messageDao().observeForChat(idA.uid).first()
        assertEquals(1, dMsgs.size)
        assertEquals("Camp 2 clear via Dual Bridge", dMsgs.first().bodyOrMediaRef)

        // A updated to DELIVERED with all 5 stages in S11 route_trace!
        val aMsg = phoneA.db.messageDao().getById(msgId1)!!
        assertEquals(DeliveryStatus.DELIVERED.name, aMsg.status)
        val s11Vm = S11ViewModel(SavedStateHandle(mapOf("msgId" to msgId1)), phoneA.chatRepo, phoneA.db.fileTransferDao(), phoneA.idRepo)
        val timeline = s11Vm.timeline.first { it.isNotEmpty() }
        val stagesSeen = timeline.map { it.stage }.toSet()
        assertTrue(stagesSeen.contains(DeliveryStatus.QUEUED))
        assertTrue(stagesSeen.contains(DeliveryStatus.RELAYED))
        assertTrue(stagesSeen.contains(DeliveryStatus.AT_BRIDGE))
        assertTrue(stagesSeen.contains(DeliveryStatus.AT_SERVER))
        assertTrue(stagesSeen.contains(DeliveryStatus.DELIVERED))
        assertFalse(s11Vm.canRetry.first())

        // Step C: D walks out of Relay R's range (Zone B disconnected) -> R emits REACH_FAILED -> G2 -> Server -> Mailbox!
        relayR.bleNeighbors.remove(phoneD)
        phoneD.bleNeighbors.remove(relayR)
        val msgId2 = phoneA.chatRepo.sendDirectText(idD.uid, "Fallback when D leaves Zone B")
        pumpScenario3(allNodes, nowSec + 20)

        assertTrue("Stale lease for gw-zone-b evicted after REACH_FAILED", server.leasesByToken[tokenD].isNullOrEmpty())
        assertEquals(1, server.mailbox.size)
        assertEquals(msgId2, server.mailbox.first().first)

        // When D regains internet and drains mailbox, D gets the 2nd message cleanly
        phoneD.hasInternet = true
        server.drainMailboxOnReconnect(phoneD, phoneD.engine.collectSubscribedDestTags(nowSec + 25).toSet())
        pumpScenario3(allNodes, nowSec + 25)
        assertEquals(0, server.mailbox.size)
        assertEquals(2, phoneD.db.messageDao().observeForChat(idA.uid).first().size)
    }
}
