package com.mrgram.ui

import android.content.Context
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.ViewModelStore
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.ChunkBitmap
import com.mrgram.core.protocol.MediaKind
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.FileTransferManager
import com.mrgram.daemon.OutboundFrame
import com.mrgram.daemon.media.MediaProcessor
import com.mrgram.daemon.p2p.ChunkPipeTransport
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.ui.screens.S11ViewModel
import com.mrgram.ui.screens.S8ViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import kotlin.time.Duration.Companion.seconds

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class Step7ViewModelsTest {

    private val testDispatcher = UnconfinedTestDispatcher()
    private val vmStore = ViewModelStore()
    private lateinit var db: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class InertPipe : ChunkPipeTransport {
        override val incomingFrames: Flow<ByteArray> = MutableSharedFlow()
        override val groupOwnerHost: StateFlow<String?> = MutableStateFlow<String?>(null).asStateFlow()
        override fun isP2pSupported() = true
        override fun currentListenPort() = 0
        override suspend fun ensureGroupServerReady() = 0
        override suspend fun connectToPeerIfDiscovered(deviceNameHint: String?): String? = null
        override suspend fun sendFrameToHost(host: String, port: Int, wireBytes: ByteArray) = false
        override suspend fun shutdown() {}
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(testDispatcher)
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()
    }

    @After
    fun tearDown() {
        vmStore.clear()
        db.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `S8ViewModel and S11ViewModel send file voice location and trigger chunk resume cleanly`() = runTest(testDispatcher, timeout = 30.seconds) {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        val proc = MediaProcessor(ctx)
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)

        val peerDb = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
        val bobIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
        bobIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
        val bobQr = bobIdRepo.buildSignedQrUri()
        peerDb.close()

        val enqueued = ArrayList<OutboundFrame>()
        val resumedIds = ArrayList<String>()
        val fakeDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) { enqueued.add(frame) }
            override fun requestFileResume(msgIdOrTransferId: String) { resumedIds.add(msgIdOrTransferId) }
            override fun isRunning() = true
        }
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), mediaProcessor = proc)
        val ftMgr = FileTransferManager(db.identityDao(), db.contactDao(), db.messageDao(), db.fileTransferDao(), bridgeRepo, proc, engine, InertPipe())
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, fakeDaemon, meshRepo, db.fileTransferDao(), ftMgr, proc)
        val chanRepo = ChannelRepository(db.localChannelDao(), db.messageDao(), engine, fakeDaemon)
        val bob = (chatRepo.pairFromQrUri(bobQr, 100L) as QrPairResult.Success).contact

        val s8 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T = S8ViewModel(
                SavedStateHandle(mapOf("chatId" to bob.userId)),
                chatRepo,
                chanRepo,
                idRepo,
                meshRepo,
                null,
                object : DeviceTelemetryProvider {
                    override fun readSnapshot() = DeviceTelemetry(12.9716, 77.5946, 85)
                },
            ) as T
        })["s8", S8ViewModel::class.java]

        // 1) Attach 70 KB file, send GPS Pin, and send 5s Voice clip
        s8.sendAttachmentBytes("field_notes.pdf", "application/pdf", ByteArray(70_000) { it.toByte() })
        s8.sendLocationPin()
        s8.sendVoiceClipBytes("audio/opus", 4200, ByteArray(8_000) { 0x11 })

        val msgs = s8.messages.first { it.size == 3 }
        val fileMsg = msgs.first { it.mediaType == MediaKind.FILE.name }
        assertTrue(msgs.any { it.mediaType == MediaKind.LOCATION.name })
        assertTrue(msgs.any { it.mediaType == MediaKind.VOICE.name })
        kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.Default.limitedParallelism(1)) {
            kotlinx.coroutines.withTimeout(10_000L) {
                while (enqueued.size < 3) kotlinx.coroutines.delay(15L)
            }
        }
        assertEquals(3, enqueued.size)

        val transferMap = s8.fileTransfersByMsgId.first { it.containsKey(fileMsg.msgId) }
        val ft = transferMap[fileMsg.msgId]
        assertNotNull(ft)
        assertEquals(3, ft!!.totalChunks) // 70_000 / 30_720 = 3 chunks
        db.fileTransferDao().updateProgress(ft.transferId, ChunkBitmap.withBitSet("000", 0, 3), "PAUSED")

        // 2) S11 inspects chunk bitmap & triggers resumeTransfer()
        val s11 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T =
                S11ViewModel(SavedStateHandle(mapOf("msgId" to fileMsg.msgId)), chatRepo, db.fileTransferDao(), idRepo, meshRepo) as T
        })["s11", S11ViewModel::class.java]

        val ftS11 = s11.fileTransfer.first { it?.state == "PAUSED" }!!
        assertEquals(1, ChunkBitmap.receivedCount(ftS11.receivedBitmap, ftS11.totalChunks))
        s11.resumeTransfer()
        assertTrue(fileMsg.msgId in resumedIds)
    }
}
