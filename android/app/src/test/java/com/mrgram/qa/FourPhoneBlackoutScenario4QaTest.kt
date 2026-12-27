package com.mrgram.qa

import android.content.Context
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.ViewModelStore
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.PacketType
import com.mrgram.daemon.ConnectivityWatcher
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.DtnSyncLoop
import com.mrgram.daemon.IncomingPacketResult
import com.mrgram.daemon.OutboundFrame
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
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

/**
 * Full 4-phone Scenario 4 Blackout DTN Store-Carry-Forward QA gate:
 * Offline Phone A -> (MTU-23 BLE Bloom sync) -> Mule M1 -> Mule M2 -> Cloud Mailbox (6h delay) -> Target D -> ACK.
 */
@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class FourPhoneBlackoutScenario4QaTest {

    private val dispatcher = UnconfinedTestDispatcher()
    private val vmStore = ViewModelStore()
    private lateinit var phoneA: VirtualDtnNode
    private lateinit var muleM1: VirtualDtnNode
    private lateinit var muleM2: VirtualDtnNode
    private lateinit var phoneD: VirtualDtnNode

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class InMemoryBlackoutServer {
        val mailbox = LinkedHashMap<String, Pair<String, ByteArray>>() // msgIdHex -> (destTagHex, wireBytes)
        var fcmNotifyCount = 0

        fun uploadFromCarrier(wireBytes: ByteArray): Boolean {
            val pkt = CborCodec.decodePacket(wireBytes)
            val msgIdHex = HexUtils.toHex(pkt.msgId)
            if (msgIdHex in mailbox) return true // idempotent server dedup (no 2nd FCM)
            mailbox[msgIdHex] = HexUtils.toHex(pkt.destTag) to wireBytes
            fcmNotifyCount++
            return true
        }

        fun drainByTags(subscribedTags: Set<String>): List<ByteArray> {
            val hits = mailbox.filterValues { (tag, _) -> tag in subscribedTags }
            val out = hits.values.map { it.second }
            hits.keys.forEach { mailbox.remove(it) }
            return out
        }
    }

    private class VirtualDtnNode(
        val name: String,
        val btAddr: String,
        val nodeIdBytes: ByteArray,
        ctx: Context,
    ) {
        val nodeIdHex = HexUtils.toHex(nodeIdBytes)
        val peerInfo = NearbyPeer(nodeIdHex, btAddr, -58, false, 0, 1_000L)
        val db: MrGramDatabase = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()
        val vault = FakeVault()
        val idRepo = IdentityRepository(db.identityDao(), vault)
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val engine = DirectMessageEngine(
            db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(),
            db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao(), db.gatewayDao(),
        )
        val dtnSync = DtnSyncLoop(db.dtnOutboxDao())
        val watcher = ConnectivityWatcher(dtnSync, db.dtnOutboxDao(), db.messageDao(), db.sosFlareDao(), bridgeRepo, engine)
        val daemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) {}
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, daemon, meshRepo)
        val reassembler = GattFrameReassembler()

        fun sendOverMtu23(payload: ByteArray): ByteArray {
            val chunks = GattFrameCodec.split(payload, attMtu = 23)
            var out: ByteArray? = null
            chunks.forEach { c -> out = reassembler.onChunk(btAddr, c) }
            return out ?: error("MTU-23 reassembly failed on $name")
        }
    }

    private suspend fun syncOverMtu23Ble(
        initiator: VirtualDtnNode,
        responder: VirtualDtnNode,
        nowSec: Long,
        nowMs: Long,
    ): Boolean {
        val reqBytes = initiator.dtnSync.buildBloomReqIfDue(responder.peerInfo, initiator.nodeIdBytes, nowSec, nowMs)
            ?: return false
        val rxReq = responder.engine.handleIncomingFrame(
            rawBytes = initiator.sendOverMtu23(reqBytes),
            fromPeerLabel = initiator.name,
            fromPeerAddress = initiator.btAddr,
            nowSec = nowSec,
            nowMs = nowMs,
        ) as IncomingPacketResult.BloomReqReceived

        val reqResp = responder.dtnSync.handleIncomingBloomReq(rxReq.packet, initiator.btAddr, responder.nodeIdBytes, nowSec, nowMs)
            ?: return false
        for (transfer in reqResp.outgoingTransfers) {
            val delivered = responder.sendOverMtu23(transfer.wireBytes)
            val rx = initiator.engine.handleIncomingFrame(delivered, responder.name, responder.btAddr, nowSec = nowSec, nowMs = nowMs)
            if (rx is IncomingPacketResult.DtnBundleReceived) {
                initiator.dtnSync.storeIncomingBundle(rx.rawBytes, nowSec)
            }
            initiator.dtnSync.confirmBundleSent(transfer.packetId, transfer.targetCopiesLeft)
        }

        val rxRes = initiator.engine.handleIncomingFrame(
            rawBytes = responder.sendOverMtu23(reqResp.bloomResBytes),
            fromPeerLabel = responder.name,
            fromPeerAddress = responder.btAddr,
            nowSec = nowSec,
            nowMs = nowMs,
        ) as IncomingPacketResult.BloomResReceived

        val toSend = initiator.dtnSync.handleIncomingBloomRes(rxRes.packet, responder.btAddr, nowSec, nowMs)
        for (transfer in toSend) {
            val delivered = initiator.sendOverMtu23(transfer.wireBytes)
            val rx = responder.engine.handleIncomingFrame(delivered, initiator.name, initiator.btAddr, nowSec = nowSec, nowMs = nowMs)
            if (rx is IncomingPacketResult.DtnBundleReceived) {
                responder.dtnSync.storeIncomingBundle(rx.rawBytes, nowSec)
            }
            initiator.dtnSync.confirmBundleSent(transfer.packetId, transfer.targetCopiesLeft)
        }
        return true
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(dispatcher)
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        phoneA = VirtualDtnNode("PhoneA", "AA:00:00:00:00:01", byteArrayOf(1, 0, 0, 0, 0, 1), ctx)
        muleM1 = VirtualDtnNode("MuleM1", "BB:00:00:00:00:02", byteArrayOf(2, 0, 0, 0, 0, 2), ctx)
        muleM2 = VirtualDtnNode("MuleM2", "CC:00:00:00:00:03", byteArrayOf(3, 0, 0, 0, 0, 3), ctx)
        phoneD = VirtualDtnNode("TargetD", "DD:00:00:00:00:04", byteArrayOf(4, 0, 0, 0, 0, 4), ctx)
    }

    @After
    fun tearDown() {
        vmStore.clear()
        phoneA.db.close()
        muleM1.db.close()
        muleM2.db.close()
        phoneD.db.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `full Scenario 4 Blackout DTN gate over MTU-23 BLE Bloom sync, Spray-and-Wait, 6h delay recovery, and Cloud auto-flush`() = runTest(dispatcher) {
        val t0 = System.currentTimeMillis() / 1000L
        val alice = phoneA.idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = t0)
        muleM1.idRepo.createIdentity("Mule1", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = t0)
        muleM2.idRepo.createIdentity("Mule2", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 32).toByte() }), nowEpochSec = t0)
        val dave = phoneD.idRepo.createIdentity("Dave", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 48).toByte() }), nowEpochSec = t0)

        muleM1.bridgeRepo.applyStandardPreset()
        muleM2.bridgeRepo.applyStandardPreset()
        assertTrue(phoneA.chatRepo.pairFromQrUri(phoneD.idRepo.buildSignedQrUri(), t0) is QrPairResult.Success)
        assertTrue(phoneD.chatRepo.pairFromQrUri(phoneA.idRepo.buildSignedQrUri(), t0) is QrPairResult.Success)

        // 1) Phone A is in total blackout (no internet, no peers, no Bridge) and queues E2EE message -> parked in dtn_outbox copies_left=3
        val outFrame = phoneA.engine.prepareOutboundText(dave.uid, "Help needed at Trailhead 7", nowSec = t0)
        assertTrue(phoneA.dtnSync.parkLocalBundle(outFrame.wireBytes, nowSec = t0))
        phoneA.engine.recordDtnParkedTrace(outFrame.msgId, nowSec = t0)
        assertEquals(3, phoneA.db.dtnOutboxDao().getAllSnapshot().first().copiesLeft)

        val s11 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : androidx.lifecycle.ViewModel> create(c: Class<T>): T =
                S11ViewModel(SavedStateHandle(mapOf("msgId" to outFrame.msgId)), phoneA.chatRepo, phoneA.db.fileTransferDao(), phoneA.idRepo, phoneA.meshRepo) as T
        })["s11a", S11ViewModel::class.java]
        assertEquals(3, s11.dtnCopiesLeft.first { it == 3 })

        // 2) Mule M1 walks past Phone A (MTU-23 BLE Bloom sync) -> A copies_left decrements 3 -> 2, M1 holds bundle cleanly
        assertTrue(syncOverMtu23Ble(phoneA, muleM1, nowSec = t0 + 10, nowMs = (t0 + 10) * 1000L))
        assertEquals(2, phoneA.db.dtnOutboxDao().getById(outFrame.packetId)?.copiesLeft)
        assertEquals(2, s11.dtnCopiesLeft.first { it == 2 })
        assertEquals(1, muleM1.db.dtnOutboxDao().getAllSnapshot().size)
        // Second sync attempt within 60s cooldown skipped automatically
        assertTrue(!syncOverMtu23Ble(phoneA, muleM1, nowSec = t0 + 30, nowMs = (t0 + 30) * 1000L))

        // 3) Mule M1 later passes Mule M2 offline -> copies_left decrements 2 -> 1
        assertTrue(syncOverMtu23Ble(muleM1, muleM2, nowSec = t0 + 120, nowMs = (t0 + 120) * 1000L))
        assertEquals(1, muleM1.db.dtnOutboxDao().getById(outFrame.packetId)?.copiesLeft)
        assertEquals(1, muleM2.db.dtnOutboxDao().getAllSnapshot().size)

        // 4) Six hours later, Mule M1 exits tunnel and gets Wi-Fi -> ConnectivityWatcher flushes automatically!
        val server = InMemoryBlackoutServer()
        val tSixHoursLater = t0 + 6L * 3600L
        val m1Flushed = muleM1.watcher.flushBundles(
            myUid = muleM1.idRepo.getIdentity()?.uid,
            batteryPct = 85,
            isMeteredCellular = false,
            nowSec = tSixHoursLater,
        ) { bytes -> server.uploadFromCarrier(bytes) }
        assertEquals(1, m1Flushed)
        assertEquals(0, muleM1.db.dtnOutboxDao().getAllSnapshot().size)
        assertEquals(1, muleM1.bridgeRepo.getConfig().helpedDeliverCount)

        // Mule M2 also regains signal and uploads same msgId -> server deduplicates (fcmNotifyCount remains 1!)
        val m2Flushed = muleM2.watcher.flushBundles(
            myUid = muleM2.idRepo.getIdentity()?.uid,
            batteryPct = 85,
            isMeteredCellular = false,
            nowSec = tSixHoursLater + 5,
        ) { bytes -> server.uploadFromCarrier(bytes) }
        assertEquals(1, m2Flushed)
        assertEquals(1, server.mailbox.size)
        assertEquals(1, server.fcmNotifyCount)

        // 5) Target D comes online 6h after A sent -> subscribes 48h recovery tags -> drains & decrypts & sends ACK!
        val dTags = phoneD.engine.collectRecoverySubscribedDestTags(nowSec = tSixHoursLater + 10).toSet()
        val drained = server.drainByTags(dTags)
        assertEquals(1, drained.size)
        val rxD = phoneD.engine.handleIncomingFrame(
            rawBytes = drained[0],
            fromPeerLabel = "Cloud Relay",
            fromPeerAddress = DirectMessageEngine.CLOUD_PEER_ADDRESS,
            nowSec = tSixHoursLater + 10,
        ) as IncomingPacketResult.MessageReceived
        assertEquals("Help needed at Trailhead 7", rxD.message.bodyOrMediaRef)

        // Sender A receives Dave's ACK -> marks DELIVERED & clears dtn_outbox cleanly!
        val rxAck = phoneA.engine.handleIncomingFrame(
            rawBytes = rxD.ackWireBytes,
            fromPeerLabel = "Cloud Relay",
            fromPeerAddress = DirectMessageEngine.CLOUD_PEER_ADDRESS,
            nowSec = tSixHoursLater + 11,
        )
        assertTrue(rxAck is IncomingPacketResult.AckApplied)
        phoneA.dtnSync.markDeliveredOrAtServer(outFrame.msgId, nowSec = tSixHoursLater + 11)
        val finalMsgOnA = phoneA.db.messageDao().getById(outFrame.msgId)
        assertNotNull(finalMsgOnA)
        assertEquals(DeliveryStatus.DELIVERED.name, finalMsgOnA!!.status)
        assertEquals(0, phoneA.db.dtnOutboxDao().getAllSnapshot().size)
        assertNull(s11.dtnCopiesLeft.first { it == null })
        assertTrue(alice.uid != dave.uid)
    }
}
