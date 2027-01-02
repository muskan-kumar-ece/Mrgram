package com.mrgram.daemon

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.ChunkBitmap
import com.mrgram.core.protocol.FileAcceptPayload
import com.mrgram.core.protocol.FileOfferPayload
import com.mrgram.core.protocol.PacketType
import com.mrgram.daemon.media.MediaProcessor
import com.mrgram.daemon.p2p.ChunkPipeTransport
import com.mrgram.daemon.p2p.WifiDirectTransport
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.FileTransferEntity
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.ui.navigation.PermissionChecker
import com.mrgram.ui.navigation.PermissionSnapshot
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.io.ByteArrayInputStream
import java.io.File
import java.io.InputStream

/**
 * Step 7.1 Audit Hardening Verification (`S7.1-H1`..`S7.1-H5`):
 * 1) Receiver-hosted Wi-Fi Direct TCP port negotiation & persistent multi-frame TCP session
 * 2) Bounded stream ingestion rejecting >50 MB mid-stream without heap OOM + zero-materialization chunk streaming
 * 3) Role-filtered `getPendingResumable()` excluding SENDER rows
 * 4) Persisted PIN/port survival across FileTransferManager restarts + LRU media cache eviction
 * 5) Idempotent `FILE_OFFER` handling on COMPLETED transfers
 */
@RunWith(RobolectricTestRunner::class)
class Step7TransferHardeningTest {

    private lateinit var ctx: Context
    private lateinit var dbAlice: MrGramDatabase
    private lateinit var dbBob: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class ConfigurablePipe(
        private val supported: Boolean,
        private val rxListenPort: Int,
        private val localListenPort: Int,
        private val acceptFrames: MutableList<ByteArray> = mutableListOf(),
    ) : ChunkPipeTransport {
        var ensureServerCalled = 0
        var sessionCallCount = 0
        override val incomingFrames: Flow<ByteArray> = MutableSharedFlow()
        override val groupOwnerHost: StateFlow<String?> = MutableStateFlow("127.0.0.1").asStateFlow()
        override fun isP2pSupported() = supported
        override fun currentListenPort() = localListenPort
        override suspend fun ensureGroupServerReady(): Int {
            ensureServerCalled++
            return rxListenPort
        }
        override suspend fun connectToPeerIfDiscovered(deviceNameHint: String?): String = "127.0.0.1"
        override suspend fun sendFrameToHost(host: String, port: Int, wireBytes: ByteArray): Boolean {
            acceptFrames.add(wireBytes)
            return true
        }
        override suspend fun sendFramesOverSession(
            host: String,
            port: Int,
            streamLoop: suspend (writeFrame: suspend (ByteArray) -> Boolean) -> Int,
        ): Int {
            sessionCallCount++
            return super.sendFramesOverSession(host, port, streamLoop)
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
    fun `S7_1-H1 receiver advertises listening port in FILE_ACCEPT and sender streams over single WifiDirectTransport TCP session`() = kotlinx.coroutines.runBlocking(kotlinx.coroutines.Dispatchers.IO) {
        val noPerms = object : PermissionChecker {
            override fun snapshot() = PermissionSnapshot(
                bluetoothGranted = false,
                wifiLocationGranted = false,
                notificationsGranted = false,
                batteryUnrestricted = false,
                cameraGranted = false,
            )
            override fun requiredBluetoothPermissions() = emptyArray<String>()
            override fun wifiLocationPermissions() = emptyArray<String>()
            override fun notificationPermissions() = emptyArray<String>()
        }
        val transportServer = WifiDirectTransport(ctx, noPerms)
        val port = transportServer.ensureGroupServerReady()
        assertTrue("Receiver TCP ServerSocket must bind ephemeral port", port in 1..65535)

        val collected = ArrayList<ByteArray>()
        val rxReady = kotlinx.coroutines.CompletableDeferred<Unit>()
        val rxJob = launch {
            withTimeout(5_000L) {
                (transportServer.incomingFrames as SharedFlow<ByteArray>)
                    .onSubscription { rxReady.complete(Unit) }
                    .take(5)
                    .toList(collected)
            }
        }
        rxReady.await()

        val transportClient = WifiDirectTransport(ctx, noPerms)
        val framesToSend = (0 until 5).map { idx -> ByteArray(512) { (idx + 1).toByte() } }
        val sent = transportClient.sendFramesOverSession("127.0.0.1", port) { writeFrame ->
            var okCount = 0
            for (f in framesToSend) {
                if (!writeFrame(f)) break
                okCount++
            }
            okCount
        }
        assertEquals(5, sent)
        rxJob.join()
        assertEquals(5, collected.size)
        for (i in 0 until 5) {
            assertTrue(collected[i].contentEquals(framesToSend[i]))
        }

        transportClient.shutdown()
        transportServer.shutdown()

        // Verify optional key 5 CBOR parity: p2pPort=0 omits key 5; p2pPort>0 roundtrips cleanly
        val tid = ByteArray(16) { 0x11 }
        val bmp = byteArrayOf(0x01)
        val baseBytes = CborCodec.encodeFileAccept(FileAcceptPayload(tid, bmp, true, "pin", false, p2pPort = 0))
        val portPayload = FileAcceptPayload(tid, bmp, true, "pin", false, p2pPort = port)
        val portBytes = CborCodec.encodeFileAccept(portPayload)
        assertTrue(portBytes.size > baseBytes.size)
        val decoded = CborCodec.decodeFileAccept(portBytes)
        assertEquals(port, decoded.p2pPort)
        assertEquals(0, CborCodec.decodeFileAccept(baseBytes).p2pPort)
    }

    @Test
    fun `S7_1-H1 H2 H3 H4 H5 validates receiver-only resume, zero-materialization chunk streaming, restart PIN persistence, mid-stream 50MB guard, and LRU cache cleanup`() = runTest {
        val proc = MediaProcessor(ctx)
        val pipeAlice = ConfigurablePipe(supported = true, rxListenPort = 0, localListenPort = 9999)
        val pipeBob = ConfigurablePipe(supported = true, rxListenPort = 43210, localListenPort = 43210)

        val idAlice = IdentityRepository(dbAlice.identityDao(), FakeVault()).apply {
            createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        }
        val idBob = IdentityRepository(dbBob.identityDao(), FakeVault()).apply {
            createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
        }

        val engAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao(), mediaProcessor = proc)
        val engBob = DirectMessageEngine(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.seenPacketDao(), mediaProcessor = proc)
        val noop = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val chatAlice = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), idAlice, engAlice, noop, MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao()))
        val chatBob = ChatRepository(dbBob.contactDao(), dbBob.messageDao(), idBob, engBob, noop, MeshRepository(dbBob.neighborRouteDao(), dbBob.gatewayDao(), dbBob.dtnOutboxDao()))
        val bobContact = (chatAlice.pairFromQrUri(idBob.buildSignedQrUri(), 100L) as QrPairResult.Success).contact
        chatBob.pairFromQrUri(idAlice.buildSignedQrUri(), 100L)

        val bridgeAlice = BridgeRepository(dbAlice.bridgeConfigDao()).apply { applyStandardPreset() }
        val bridgeBob = BridgeRepository(dbBob.bridgeConfigDao()).apply { applyStandardPreset() }

        val mgrAlice1 = FileTransferManager(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.fileTransferDao(), bridgeAlice, proc, engAlice, pipeAlice)
        val mgrBob1 = FileTransferManager(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.fileTransferDao(), bridgeBob, proc, engBob, pipeBob)

        // 1) Bounded stream ingestion aborts >50 MB stream without allocating heap and deletes temp file
        val oversizedStream = object : InputStream() {
            private var remaining = FileOfferPayload.MAX_FILE_BYTES + 1024L
            override fun read(): Int = if (remaining-- > 0) 0 else -1
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (remaining <= 0) return -1
                val take = minOf(len.toLong(), remaining).toInt()
                remaining -= take
                return take
            }
        }
        var oversizedFailed = false
        try {
            proc.copyStreamIntoPrivateMedia("deadbeef", "huge.bin", oversizedStream)
        } catch (_: IllegalArgumentException) {
            oversizedFailed = true
        }
        assertTrue("copyStreamIntoPrivateMedia must reject >50 MB files", oversizedFailed)
        assertFalse(proc.finalFileForTransfer("deadbeef", "huge.bin").exists())

        // 2) Valid streaming upload via ChatRepository + verify sender didn't call ensureGroupServerReady
        val payloadBytes = ByteArray(150_000) { (it and 0x7F).toByte() }
        val chatAliceWithMedia = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), idAlice, engAlice, noop, MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao()), mediaProcessor = proc, fileTransferManager = mgrAlice1)
        val capturedOffers = ArrayList<OutboundFrame>()
        val captureDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) { capturedOffers.add(frame) }
            override fun isRunning() = true
        }
        val chatAliceCapture = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), idAlice, engAlice, captureDaemon, MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao()), mediaProcessor = proc, fileTransferManager = mgrAlice1)
        val msgId = chatAliceCapture.sendAttachmentStream(bobContact.userId, "notes.txt", "text/plain", { ByteArrayInputStream(payloadBytes) }, nowSec = 10_000L)
        assertEquals(0, pipeAlice.ensureServerCalled)
        assertEquals(0, dbAlice.fileTransferDao().getPendingResumable().size) // ROLE_SENDER excluded!

        // 3) Receiver receives offer -> starts rx server port (43210) -> persists PIN & returns p2pPort=43210 in FILE_ACCEPT
        val offerFrame = capturedOffers.single()
        val offerRx = engBob.handleIncomingFrame(offerFrame.wireBytes, "Alice", "AA:11", nowSec = 10_001L) as IncomingPacketResult.FilePacketReceived
        val acceptFrame = mgrBob1.handleIncomingFileOffer(offerRx.contact, offerRx.packet, nowSec = 10_001L)!!
        assertEquals(1, pipeBob.ensureServerCalled)
        assertEquals(1, dbBob.fileTransferDao().getPendingResumable().size)

        // 4) Simulate daemon restart on BOTH Alice & Bob by constructing fresh FileTransferManager instances (empty in-memory maps!)
        val sentWire = ArrayList<ByteArray>()
        val pipeAlice2 = ConfigurablePipe(supported = true, rxListenPort = 0, localListenPort = 9999, acceptFrames = sentWire)
        val pipeBob2 = ConfigurablePipe(supported = true, rxListenPort = 43211, localListenPort = 43211)
        val mgrAlice2 = FileTransferManager(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.fileTransferDao(), bridgeAlice, proc, engAlice, pipeAlice2)
        val mgrBob2 = FileTransferManager(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.fileTransferDao(), bridgeBob, proc, engBob, pipeBob2)

        // Bob builds FILE_RESUME after restart -> still retains persisted PIN & advertises new rx port 43211
        val resumeFrame = mgrBob2.buildResumeFrame(msgId, nowSec = 10_010L)!!
        val resumeRx = engAlice.handleIncomingFrame(resumeFrame.wireBytes, "Bob", "BB:22", nowSec = 10_011L) as IncomingPacketResult.FilePacketReceived
        val handling = mgrAlice2.handleIncomingFileAcceptOrResume(resumeRx.contact, resumeRx.packet, nowSec = 10_011L, materializeFrames = false)
        assertTrue("Expected non-zero missingChunkIndices", handling.missingChunkIndices.isNotEmpty())
        assertTrue("Expected zero pre-materialized frames", handling.missingChunkFrames.isEmpty())
        assertEquals(43211, handling.p2pPort)

        val streamed = mgrAlice2.streamMissingChunksOverPreferredTransport(
            transferIdHex = handling.transferIdHex,
            contact = resumeRx.contact,
            missingChunkIndices = handling.missingChunkIndices,
            preferP2p = handling.preferP2p,
            p2pHost = "127.0.0.1",
            p2pPort = handling.p2pPort,
            nowSec = 10_011L,
        ) { false }
        assertEquals(handling.missingChunkIndices.size, streamed)
        assertEquals(1, pipeAlice2.sessionCallCount)

        // Deliver chunks to Bob2 -> completes & verifies SHA-256
        var ackFrame: OutboundFrame? = null
        for (raw in sentWire) {
            val rx = engBob.handleIncomingFrame(raw, "Wi-Fi Direct", "WIFI_DIRECT", nowSec = 10_012L) as IncomingPacketResult.FilePacketReceived
            val ack = mgrBob2.handleIncomingFileChunk(rx.contact, rx.packet, nowSec = 10_012L)
            if (ack != null) ackFrame = ack
        }
        assertNotNull(ackFrame)
        assertEquals(0, dbBob.fileTransferDao().getPendingResumable().size)

        // Replay FILE_OFFER on already-COMPLETED Bob -> returns completed=true & doesn't start server again
        val callsBeforeReplay = pipeBob2.ensureServerCalled
        val replayAccept = mgrBob2.handleIncomingFileOffer(offerRx.contact, offerRx.packet, nowSec = 10_020L)!!
        val replayPkt = CborCodec.decodePacket(replayAccept.wireBytes)
        val replayPlain = engAlice.decryptContactPayload(resumeRx.contact, replayPkt)!!
        val replayDecoded = CborCodec.decodeFileAccept(replayPlain)
        assertTrue(replayDecoded.completed)
        assertEquals(callsBeforeReplay, pipeBob2.ensureServerCalled)

        // 5) Verify pruneMediaCache removes orphaned .part files without deleting active transfer parts
        val orphanPart = proc.partFileForTransfer("00000000000000000000000000000099").apply { writeBytes(ByteArray(1024)) }
        val activePart = proc.partFileForTransfer("000000000000000000000000000000aa").apply { writeBytes(ByteArray(1024)) }
        dbBob.fileTransferDao().upsert(
            FileTransferEntity(
                transferId = "000000000000000000000000000000aa",
                msgId = "m_active",
                filePath = activePart.absolutePath,
                sha256Root = "root",
                chunkSize = 30720,
                totalChunks = 1,
                receivedBitmap = "0",
                state = "PAUSED",
                role = FileTransferManager.ROLE_RECEIVER,
            )
        )
        mgrBob2.pruneMediaCache()
        assertFalse("Orphan .part file must be pruned", orphanPart.exists())
        assertTrue("Active PAUSED .part file must be preserved", activePart.exists())
    }
}
