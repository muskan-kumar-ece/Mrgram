package com.mrgram.ui

import android.content.Context
import androidx.lifecycle.SavedStateHandle
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.ui.screens.S4ViewModel
import com.mrgram.ui.screens.S8ViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class Step2ViewModelsTest {

    private val testDispatcher = UnconfinedTestDispatcher()
    private lateinit var db: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class RecordingDaemon : DaemonController {
        val notifiedMsgIds = mutableListOf<String>()
        override fun ensureMeshRunning() {}
        override fun notifyOutboundQueued(msgId: String) { notifiedMsgIds.add(msgId) }
        override fun isRunning(): Boolean = true
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(testDispatcher)
        val context = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(context, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()
    }

    @After
    fun tearDown() {
        db.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `S4ViewModel filters chats, shows unread count, and updates BT Mesh label`() = runTest(testDispatcher) {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()
        val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val bob = peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)

        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao())
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, RecordingDaemon(), meshRepo)
        assertTrue(chatRepo.pairFromQrUri(peerIdRepo.buildSignedQrUri(), 100L) is QrPairResult.Success)
        peerDb.close()

        db.messageDao().insertIgnore(
            MessageEntity("m1", bob.uid, bob.uid, false, "Campfire ready", "TEXT", "DELIVERED", "[]", 120L, unread = true)
        )

        val sosRepo = com.mrgram.data.repo.SosRepository(
            db.sosFlareDao(), engine,
            object : com.mrgram.daemon.DeviceTelemetryProvider {
                override fun readSnapshot() = com.mrgram.daemon.DeviceTelemetry(null, null, 85)
            },
            RecordingDaemon(),
        )
        val vm = S4ViewModel(chatRepo, sosRepo)
        val initial = vm.chats.first { it.isNotEmpty() }
        assertEquals(1, initial.size)
        assertEquals(1, initial.first().unreadCount)
        assertEquals("DTN Queued", initial.first().reachabilityLabel)

        meshRepo.updateNearbyPeers(listOf(NearbyPeer("NODE01", "00:11", -60, false, 0, 1000L)))
        val withPeer = vm.chats.first { it.firstOrNull()?.isDirectlyReachable == true }
        assertEquals("BT Mesh", withPeer.first().reachabilityLabel)

        vm.onQueryChange("zzzz-nomatch")
        val filtered = vm.chats.first { it.isEmpty() }
        assertTrue(filtered.isEmpty())
    }

    @Test
    fun `S8ViewModel marks chat read and queues outbound encrypted message`() = runTest(testDispatcher) {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()
        val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val bob = peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)

        val daemon = RecordingDaemon()
        val firstQueued = kotlinx.coroutines.CompletableDeferred<String>()
        val awaitingDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: com.mrgram.daemon.OutboundFrame) {
                daemon.notifyOutboundQueued(frame.msgId)
                firstQueued.complete(frame.msgId)
            }
            override fun isRunning(): Boolean = true
        }
        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao())
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, awaitingDaemon, meshRepo)
        val channelRepo = com.mrgram.data.repo.ChannelRepository(db.localChannelDao(), db.messageDao(), engine, awaitingDaemon)
        assertTrue(chatRepo.pairFromQrUri(peerIdRepo.buildSignedQrUri(), 100L) is QrPairResult.Success)
        peerDb.close()

        db.messageDao().insertIgnore(
            MessageEntity("in1", bob.uid, bob.uid, false, "Ping", "TEXT", "DELIVERED", "[]", 120L, unread = true)
        )

        val vm = S8ViewModel(SavedStateHandle(mapOf("chatId" to bob.uid)), chatRepo, channelRepo, idRepo, meshRepo)
        assertEquals(false, db.messageDao().getById("in1")?.unread)

        vm.onDraftChange("Reply over BLE")
        vm.sendMessage()
        val queuedMsgId = kotlinx.coroutines.withContext(Dispatchers.Default) {
            kotlinx.coroutines.withTimeoutOrNull(5_000L) { firstQueued.await() }
        }
        assertTrue("Expected queued msgId, sendError=${vm.sendError.value}", queuedMsgId != null)
        assertEquals(1, daemon.notifiedMsgIds.size)
        val saved = db.messageDao().getById(queuedMsgId!!)
        assertEquals("QUEUED", saved?.status)
        assertEquals("Reply over BLE", saved?.bodyOrMediaRef)
    }
}
