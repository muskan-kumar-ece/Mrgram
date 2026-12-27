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
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.OutboundFrame
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.FileTransferEntity
import com.mrgram.data.local.entities.MessageEntity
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

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class Step5ViewModelsTest {

    private val testDispatcher = UnconfinedTestDispatcher()
    private val vmStore = ViewModelStore()
    private lateinit var db: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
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
    fun `S11ViewModel parses 5-stage route_trace timeline, enforces retry guards, and re-enqueues on retry`() = runTest(testDispatcher) {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val alice = idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)

        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
        peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
        val bobQr = peerIdRepo.buildSignedQrUri()
        peerDb.close()

        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao())
        val retriedFrames = ArrayList<OutboundFrame>()
        val fakeDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) { retriedFrames.add(frame) }
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, fakeDaemon, meshRepo)
        val bob = (chatRepo.pairFromQrUri(bobQr, 100L) as QrPairResult.Success).contact

        val frame = engine.prepareOutboundText(bob.userId, "Inspect route trace", nowSec = 1000L)
        engine.markRelayed(frame.msgId, "Peer #AA", nowSec = 1001L)
        engine.markAtBridge(frame.msgId, "gw-g1", nowSec = 1002L)
        engine.markAtServer(frame.msgId, "Server Lease Match", nowSec = 1003L)

        db.fileTransferDao().upsert(
            FileTransferEntity(
                transferId = "ft-1",
                msgId = frame.msgId,
                filePath = "/tmp/photo.jpg",
                sha256Root = "abcdef0123456789abcdef0123456789",
                chunkSize = 32768,
                totalChunks = 10,
                receivedBitmap = "1111100000",
                state = "PAUSED",
            )
        )

        val vm = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T = S11ViewModel(
                savedStateHandle = SavedStateHandle(mapOf("msgId" to frame.msgId)),
                chatRepository = chatRepo,
                fileTransferDao = db.fileTransferDao(),
                identityRepository = idRepo,
            ) as T
        })["vm1", S11ViewModel::class.java]

        val timeline = vm.timeline.first { it.size == 4 }
        assertEquals(DeliveryStatus.QUEUED, timeline[0].stage)
        assertEquals(DeliveryStatus.RELAYED, timeline[1].stage)
        assertEquals(DeliveryStatus.AT_BRIDGE, timeline[2].stage)
        assertEquals(DeliveryStatus.AT_SERVER, timeline[3].stage)
        assertTrue(vm.canRetry.first { it })
        assertEquals("PAUSED", vm.fileTransfer.first { it != null }?.state)

        // Manual retry rebuilds packet & updates trace
        vm.retryDelivery()
        val updatedTimeline = vm.timeline.first { it.size == 5 }
        assertEquals(1, retriedFrames.size)
        assertTrue(updatedTimeline.last().note.contains("Manual retry"))

        // Delivered messages disable Retry CTA
        db.messageDao().updateStatus(
            frame.msgId,
            DeliveryStatus.DELIVERED.name,
            DirectMessageEngine.appendTrace(vm.message.value!!.routeTrace, DeliveryStatus.DELIVERED.name, 1005L, "Target ACK"),
        )
        assertFalse(vm.canRetry.first { !it })

        // Inbound/Channel messages disable Retry CTA even if not DELIVERED
        db.messageDao().insertIgnore(
            MessageEntity(
                msgId = "inbound-1",
                chatId = "chan:camp",
                senderId = bob.userId,
                isChannel = true,
                bodyOrMediaRef = "Hello",
                status = DeliveryStatus.QUEUED.name,
                timestamp = 1010L,
            )
        )
        val inboundVm = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T =
                S11ViewModel(SavedStateHandle(mapOf("msgId" to "inbound-1")), chatRepo, db.fileTransferDao(), idRepo) as T
        })["vm2", S11ViewModel::class.java]
        inboundVm.retryDelivery()
        assertTrue(inboundVm.retryNotice.first { it != null }!!.contains("Channel"))
        assertEquals(1, retriedFrames.size)
        assertFalse(S11ViewModel.parseTrace("corrupt-json", alice.displayName, 50L).isEmpty())

        // S5-H5: uiState emits Ready for known msgId, NotFound for missing msgId, and isOutbound is false for inbound/channel
        assertTrue(vm.uiState.first { it is com.mrgram.ui.screens.S11UiState.Ready } is com.mrgram.ui.screens.S11UiState.Ready)
        assertTrue(vm.isOutbound.first { it })
        assertFalse(inboundVm.isOutbound.value)
        val missingVm = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T =
                S11ViewModel(SavedStateHandle(mapOf("msgId" to "does-not-exist")), chatRepo, db.fileTransferDao(), idRepo) as T
        })["vm3", S11ViewModel::class.java]
        assertTrue(missingVm.uiState.first { it is com.mrgram.ui.screens.S11UiState.NotFound } is com.mrgram.ui.screens.S11UiState.NotFound)
    }
}
