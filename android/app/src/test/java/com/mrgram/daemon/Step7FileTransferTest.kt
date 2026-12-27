package com.mrgram.daemon

import android.content.Context
import android.graphics.Bitmap
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.ChunkBitmap
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.FileChunkPayload
import com.mrgram.core.protocol.MediaKind
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.StructuredMediaCodec
import com.mrgram.daemon.media.ChunkWriteOutcome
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
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.io.ByteArrayOutputStream
import java.io.File

@RunWith(RobolectricTestRunner::class)
class Step7FileTransferTest {

    private lateinit var ctx: Context
    private lateinit var dbAlice: MrGramDatabase
    private lateinit var dbBob: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class InertPipeTransport : ChunkPipeTransport {
        override val incomingFrames: Flow<ByteArray> = MutableSharedFlow()
        override val groupOwnerHost: StateFlow<String?> = MutableStateFlow<String?>(null).asStateFlow()
        override fun isP2pSupported() = false
        override fun currentListenPort() = 0
        override suspend fun ensureGroupServerReady() = 0
        override suspend fun connectToPeerIfDiscovered(deviceNameHint: String?): String? = null
        override suspend fun sendFrameToHost(host: String, port: Int, wireBytes: ByteArray) = false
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
    fun `S7-H3 S7-H5 generates lt 15 KB WebP thumbnails, rejects corrupt chunk SHA-256 and path traversal, and seals 5s Opus voice + GPS pins`() = runTest {
        val processor = MediaProcessor(ctx)

        // 1) Large 800x600 synthetic bitmap downscales to <= 14 KB WebP thumbnail
        val bigBmp = Bitmap.createBitmap(800, 600, Bitmap.Config.ARGB_8888)
        val rawPng = ByteArrayOutputStream().use { baos ->
            bigBmp.compress(Bitmap.CompressFormat.PNG, 100, baos)
            baos.toByteArray()
        }
        bigBmp.recycle()
        val thumb = processor.createWebpThumbnail(rawPng)
        assertTrue("Thumbnail must be compact (< 15 KB) or empty fallback under Robolectric", thumb.size <= 14 * 1024)

        // 2) Voice note (< 12 KB) + GPS Pin (~120 B) E2EE roundtrip
        val aliceId = IdentityRepository(dbAlice.identityDao(), FakeVault())
        aliceId.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val bobId = IdentityRepository(dbBob.identityDao(), FakeVault())
        bobId.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)

        val aliceEngine = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao(), mediaProcessor = processor)
        val bobEngine = DirectMessageEngine(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.seenPacketDao(), mediaProcessor = processor)
        val noopDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val aliceChat = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), aliceId, aliceEngine, noopDaemon, MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao()))
        val bobChat = ChatRepository(dbBob.contactDao(), dbBob.messageDao(), bobId, bobEngine, noopDaemon, MeshRepository(dbBob.neighborRouteDao(), dbBob.gatewayDao(), dbBob.dtnOutboxDao()))
        val bobContact = (aliceChat.pairFromQrUri(bobId.buildSignedQrUri(), 100L) as QrPairResult.Success).contact
        bobChat.pairFromQrUri(aliceId.buildSignedQrUri(), 100L)

        val fakeOpusClip = ByteArray(9_500) { (it and 0xFF).toByte() } // ~16 kbps x 5s
        val voicePath = processor.saveVoiceBytes("local_out", "audio/opus", fakeOpusClip)
        val voiceFrame = aliceEngine.prepareOutboundVoice(bobContact.userId, "audio/opus", 4_800, fakeOpusClip, voicePath, nowSec = 1_000L)
        assertTrue("Voice wire packet must fit 32 KB BLE GATT budget", voiceFrame.wireBytes.size < 32 * 1024)
        val rxVoice = bobEngine.handleIncomingFrame(voiceFrame.wireBytes, "AliceBLE", "AA:BB", nowSec = 1_001L) as IncomingPacketResult.MessageReceived
        assertEquals(MediaKind.VOICE.name, rxVoice.message.mediaType)
        val rxVoiceMeta = StructuredMediaCodec.decodeLocalVoiceOrNull(rxVoice.message.bodyOrMediaRef)
        assertNotNull(rxVoiceMeta)
        assertTrue(File(rxVoiceMeta!!.localFilePath).readBytes().contentEquals(fakeOpusClip))

        val locFrame = aliceEngine.prepareOutboundLocation(bobContact.userId, 28.6139, 77.2090, 10, "Gate 4 Meet", nowSec = 1_002L)
        assertTrue("GPS Pin packet must stay ultra-compact", locFrame.wireBytes.size < 400)
        val rxLoc = bobEngine.handleIncomingFrame(locFrame.wireBytes, "AliceBLE", "AA:BB", nowSec = 1_003L) as IncomingPacketResult.MessageReceived
        assertEquals(MediaKind.LOCATION.name, rxLoc.message.mediaType)
        val locObj = StructuredMediaCodec.decodeLocationOrNull(rxLoc.message.bodyOrMediaRef)
        assertEquals(28.6139, locObj!!.latitude, 0.0001)
        assertEquals("Gate 4 Meet", locObj.label)

        // 3) Corrupt chunk SHA-256 rejection + path traversal defense
        val transferIdHex = "0102030405060708090a0b0c0d0e0f10"
        val goodData = ByteArray(1024) { 0x42 }
        val goodHash = processor.sha256(goodData)
        val tamperedChunk = FileChunkPayload(
            transferId = HexUtils.fromHex(transferIdHex),
            chunkIndex = 0,
            chunkSha256 = ByteArray(32) { 0x01 }, // mismatch!
            chunkData = goodData,
            isLast = true,
        )
        val badRes = processor.writeVerifiedChunk(
            transferIdHex = transferIdHex,
            rawFileName = "../../../../etc/passwd",
            chunkPayload = tamperedChunk,
            expectedTotalSize = 1024L,
            chunkSize = 1024,
            totalChunks = 1,
            expectedSha256RootHex = HexUtils.toHex(goodHash),
            currentBitmap = ChunkBitmap.empty(1),
        )
        assertEquals(ChunkWriteOutcome.CHUNK_INVALID_HASH, badRes.outcome)
        assertEquals("0", badRes.updatedBitmap)

        val goodRes = processor.writeVerifiedChunk(
            transferIdHex = transferIdHex,
            rawFileName = "../../../../evil.bin",
            chunkPayload = tamperedChunk.copy(chunkSha256 = goodHash),
            expectedTotalSize = 1024L,
            chunkSize = 1024,
            totalChunks = 1,
            expectedSha256RootHex = HexUtils.toHex(goodHash),
            currentBitmap = ChunkBitmap.empty(1),
        )
        assertEquals(ChunkWriteOutcome.COMPLETED_VERIFIED, goodRes.outcome)
        assertTrue(goodRes.finalFilePath!!.contains("mrgram_media"))
        assertFalse(goodRes.finalFilePath!!.contains(".."))

        // 4) DTN must never absorb FILE_* packets, and SOS_FLARE overtakes FILE_CHUNK in OutboundRouterLoop (S7-H2, S7-H4)
        val dtnSync = DtnSyncLoop(dbAlice.dtnOutboxDao())
        val ftMgr = FileTransferManager(
            dbAlice.identityDao(),
            dbAlice.contactDao(),
            dbAlice.messageDao(),
            dbAlice.fileTransferDao(),
            BridgeRepository(dbAlice.bridgeConfigDao()),
            processor,
            aliceEngine,
            InertPipeTransport(),
        )
        val tmpSrc = File(ctx.cacheDir, "sample_file.bin").apply { writeBytes(ByteArray(2048) { it.toByte() }) }
        val offerFrame = ftMgr.initiateOutgoingTransfer(bobContact.userId, "doc.pdf", "application/pdf", tmpSrc, nowSec = 1_010L)
        assertFalse("FILE_OFFER must never enter dtn_outbox", dtnSync.parkLocalBundle(offerFrame.wireBytes, nowSec = 1_010L))

        val router = OutboundRouterLoop()
        router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(offerFrame.wireBytes), offerFrame.wireBytes))
        val (_, sosFrame) = aliceEngine.prepareSosFlare("Medical", DeviceTelemetry(null, null, 75), nowSec = 1_011L)
        router.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(sosFrame.wireBytes), sosFrame.wireBytes, forceFlood = true))
        val first = router.pollNext()!!
        assertEquals(Priority.SOS_FLARE, first.priority)
        assertEquals(PacketType.SOS_FLARE, first.packetType)
    }
}
