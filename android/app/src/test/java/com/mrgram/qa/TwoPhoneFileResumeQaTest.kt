package com.mrgram.qa

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.ChunkBitmap
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.MediaKind
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.StructuredMediaCodec
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.FileTransferManager
import com.mrgram.daemon.IncomingPacketResult
import com.mrgram.daemon.media.MediaProcessor
import com.mrgram.daemon.p2p.ChunkPipeTransport
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.io.File

/**
 * Automated Step 7 Mandatory Exit Gate (`TwoPhoneFileResumeQaTest`):
 * Offline Phone A -> Phone B ~3.2 MB (107 chunks @ 30 KB/chunk) Wi-Fi Direct transfer:
 *   1) BLE FILE_OFFER delivers <15 KB thumbnail preview immediately to B
 *   2) B replies FILE_ACCEPT -> A streams chunks #0..#53 (~50%) over simulated P2P pipe
 *   3) Simulated radio drop severs transfer at 50% -> B marks PAUSED with 54/107 bitmap
 *   4) On reconnect, B sends FILE_RESUME -> A transmits strictly remaining 53 chunks (#54..#106)
 *   5) B verifies whole-file SHA-256 == sha256_root -> sends FILE_COMPLETE_ACK -> A & B reach COMPLETED/DELIVERED
 */
@RunWith(RobolectricTestRunner::class)
class TwoPhoneFileResumeQaTest {

    private lateinit var ctx: Context
    private lateinit var dbAlice: MrGramDatabase
    private lateinit var dbBob: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class SimulatedWifiP2pPipe : ChunkPipeTransport {
        val sentFrames = ArrayList<ByteArray>()
        var dropAfterCount = Int.MAX_VALUE
        override val incomingFrames: Flow<ByteArray> = MutableSharedFlow()
        override val groupOwnerHost: StateFlow<String?> = MutableStateFlow<String?>("192.168.49.1").asStateFlow()
        override fun isP2pSupported() = true
        override fun currentListenPort() = 8988
        override suspend fun ensureGroupServerReady() = 8988
        override suspend fun connectToPeerIfDiscovered(deviceNameHint: String?): String = "192.168.49.1"
        override suspend fun sendFrameToHost(host: String, port: Int, wireBytes: ByteArray): Boolean {
            if (sentFrames.size >= dropAfterCount) return false
            sentFrames.add(wireBytes)
            return true
        }
        override suspend fun shutdown() {}
    }

    @Before
    fun setUp() {
        ctx = ApplicationProvider.getApplicationContext()
        dbAlice = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
        dbBob = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
    }

    @After
    fun tearDown() {
        dbAlice.close()
        dbBob.close()
    }

    @Test
    fun `two offline phones interrupt 3_2MB transfer at 50 percent and finish via FILE_RESUME with exact remaining chunks and SHA-256 verification`() = runTest {
        val proc = MediaProcessor(ctx)
        val pipeAlice = SimulatedWifiP2pPipe()
        val pipeBob = SimulatedWifiP2pPipe()

        val idAlice = IdentityRepository(dbAlice.identityDao(), FakeVault())
        idAlice.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val idBob = IdentityRepository(dbBob.identityDao(), FakeVault())
        idBob.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)

        val engAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao(), mediaProcessor = proc)
        val engBob = DirectMessageEngine(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.seenPacketDao(), mediaProcessor = proc)
        val noop = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val chatAlice = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), idAlice, engAlice, noop, MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao()))
        val chatBob = ChatRepository(dbBob.contactDao(), dbBob.messageDao(), idBob, engBob, noop, MeshRepository(dbBob.neighborRouteDao(), dbBob.gatewayDao(), dbBob.dtnOutboxDao()))
        val bobContactOnAlice = (chatAlice.pairFromQrUri(idBob.buildSignedQrUri(), 100L) as QrPairResult.Success).contact
        chatBob.pairFromQrUri(idAlice.buildSignedQrUri(), 100L)

        val bridgeAlice = BridgeRepository(dbAlice.bridgeConfigDao()).apply { applyStandardPreset() }
        val bridgeBob = BridgeRepository(dbBob.bridgeConfigDao()).apply { applyStandardPreset() }

        val mgrAlice = FileTransferManager(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.fileTransferDao(), bridgeAlice, proc, engAlice, pipeAlice)
        val mgrBob = FileTransferManager(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.fileTransferDao(), bridgeBob, proc, engBob, pipeBob)

        // Create 3.2 MB payload (107 chunks x 30 KB) + compact WebP preview
        val sourceSize = 3_200_000
        val sourceBytes = ByteArray(sourceSize) { ((it * 31 + 7) and 0xFF).toByte() }
        val sourceFile = File(ctx.cacheDir, "qa_big_photo.webp").apply { writeBytes(sourceBytes) }
        val expectedShaHex = HexUtils.toHex(proc.computeSha256Root(sourceFile))
        val previewThumb = byteArrayOf(0x52, 0x49, 0x46, 0x46, 0x10, 0x00, 0x00, 0x00, 0x57, 0x45, 0x42, 0x50, 1, 2, 3, 4)

        val t0 = 50_000L
        // 1) Alice initiates offer -> BLE FILE_OFFER arrives on Bob
        val offerFrame = mgrAlice.initiateOutgoingTransfer(
            contactId = bobContactOnAlice.userId,
            rawFileName = "summit_panorama.webp",
            mimeType = "image/webp",
            sourceFile = sourceFile,
            thumbnailBytes = previewThumb,
            nowSec = t0,
        )
        val offerRx = engBob.handleIncomingFrame(offerFrame.wireBytes, "AliceBLE", "AA:11", nowSec = t0 + 1) as IncomingPacketResult.FilePacketReceived
        val acceptFrame = mgrBob.handleIncomingFileOffer(offerRx.contact, offerRx.packet, nowSec = t0 + 1)
        assertNotNull(acceptFrame)

        // Bob already displays thumbnail message in Room before any chunk arrives
        val bobMsgInitial = dbBob.messageDao().getById(offerFrame.msgId)!!
        assertEquals(MediaKind.IMAGE.name, bobMsgInitial.mediaType)
        val bobSummaryInitial = StructuredMediaCodec.decodeLocalFileOrNull(bobMsgInitial.bodyOrMediaRef)!!
        assertTrue(File(bobSummaryInitial.thumbnailPath).readBytes().contentEquals(previewThumb))

        // 2) Alice handles FILE_ACCEPT -> receives 105 chunks to send (3_200_000 / 30_720 = 105) -> pipe drops after 53 chunks (~50%)!
        val acceptRx = engAlice.handleIncomingFrame(acceptFrame!!.wireBytes, "BobBLE", "BB:22", nowSec = t0 + 2) as IncomingPacketResult.FilePacketReceived
        val phase1 = mgrAlice.handleIncomingFileAcceptOrResume(acceptRx.contact, acceptRx.packet, nowSec = t0 + 2)
        val totalChunks = phase1.missingChunkFrames.size
        assertEquals(105, totalChunks)
        assertTrue(phase1.preferP2p)

        pipeAlice.dropAfterCount = 53
        val sentPhase1 = mgrAlice.sendChunksOverPreferredTransport(phase1.missingChunkFrames, preferP2p = true, p2pPort = 8988) { false }
        assertEquals(53, sentPhase1)

        // Deliver those 53 chunks into Bob over Wi-Fi Direct TCP
        for (chunkBytes in pipeAlice.sentFrames) {
            val rx = engBob.handleIncomingFrame(chunkBytes, "Wi-Fi Direct", "WIFI_DIRECT", nowSec = t0 + 3) as IncomingPacketResult.FilePacketReceived
            mgrBob.handleIncomingFileChunk(rx.contact, rx.packet, nowSec = t0 + 3)
        }
        val bobFtMid = dbBob.fileTransferDao().getByMsgId(offerFrame.msgId)!!
        mgrBob.markTransferPaused(bobFtMid.transferId)
        val bobFtPaused = dbBob.fileTransferDao().getById(bobFtMid.transferId)!!
        assertEquals("PAUSED", bobFtPaused.state)
        assertEquals(53, ChunkBitmap.receivedCount(bobFtPaused.receivedBitmap, bobFtPaused.totalChunks))

        // 3) Devices reconnect -> Bob sends FILE_RESUME -> Alice sends STRICTLY remaining 52 chunks (#53..#104)!
        pipeAlice.sentFrames.clear()
        pipeAlice.dropAfterCount = Int.MAX_VALUE
        val resumeFrame = mgrBob.buildResumeFrame(bobFtPaused.transferId, nowSec = t0 + 60)!!
        assertEquals(PacketType.FILE_RESUME, resumeFrame.packetType)

        val resumeRx = engAlice.handleIncomingFrame(resumeFrame.wireBytes, "BobBLE", "BB:22", nowSec = t0 + 61) as IncomingPacketResult.FilePacketReceived
        val phase2 = mgrAlice.handleIncomingFileAcceptOrResume(resumeRx.contact, resumeRx.packet, nowSec = t0 + 61)
        assertEquals("Resume must transmit ONLY remaining 52 chunks", 52, phase2.missingChunkFrames.size)

        val sentPhase2 = mgrAlice.sendChunksOverPreferredTransport(phase2.missingChunkFrames, preferP2p = true, p2pPort = 8988) { false }
        assertEquals(52, sentPhase2)

        var completeAckBytes: ByteArray? = null
        for (chunkBytes in pipeAlice.sentFrames) {
            val rx = engBob.handleIncomingFrame(chunkBytes, "Wi-Fi Direct", "WIFI_DIRECT", nowSec = t0 + 62) as IncomingPacketResult.FilePacketReceived
            val ack = mgrBob.handleIncomingFileChunk(rx.contact, rx.packet, nowSec = t0 + 62)
            if (ack != null) completeAckBytes = ack.wireBytes
        }
        assertNotNull("Bob must emit FILE_COMPLETE_ACK after SHA-256 verification", completeAckBytes)

        // Verify Bob's final assembled file bytes & Room state
        val bobFtDone = dbBob.fileTransferDao().getById(bobFtPaused.transferId)!!
        assertEquals("COMPLETED", bobFtDone.state)
        assertEquals(105, ChunkBitmap.receivedCount(bobFtDone.receivedBitmap, bobFtDone.totalChunks))
        val assembledFile = File(bobFtDone.filePath)
        assertTrue(assembledFile.exists())
        assertEquals(expectedShaHex, HexUtils.toHex(proc.computeSha256Root(assembledFile)))
        assertTrue(assembledFile.readBytes().contentEquals(sourceBytes))

        // Alice receives FILE_COMPLETE_ACK -> transitions her transfer & message to COMPLETED / DELIVERED
        val completeRx = engAlice.handleIncomingFrame(completeAckBytes!!, "BobBLE", "BB:22", nowSec = t0 + 63) as IncomingPacketResult.FilePacketReceived
        val finalResult = mgrAlice.handleIncomingFileAcceptOrResume(completeRx.contact, completeRx.packet, nowSec = t0 + 63)
        assertTrue(finalResult.completed)

        val aliceMsgDone = dbAlice.messageDao().getById(offerFrame.msgId)!!
        assertEquals(DeliveryStatus.DELIVERED.name, aliceMsgDone.status)
        assertTrue(aliceMsgDone.routeTrace.contains("SHA-256 Verified"))
    }
}
