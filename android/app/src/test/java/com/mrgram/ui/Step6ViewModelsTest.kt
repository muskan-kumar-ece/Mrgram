package com.mrgram.ui

import android.content.Context
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.ViewModelStore
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.DtnSyncLoop
import com.mrgram.daemon.OutboundFrame
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.ui.screens.S11ViewModel
import com.mrgram.ui.screens.S4ViewModel
import com.mrgram.ui.screens.S6ViewModel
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
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class Step6ViewModelsTest {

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
    fun `S4, S6, S8, S11 and Global Banner reflect live DTN blackout carrier state and copies_left`() = runTest(testDispatcher) {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)

        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
        peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
        val bobQr = peerIdRepo.buildSignedQrUri()
        peerDb.close()

        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        meshRepo.setBluetoothEnabled(true)
        meshRepo.setMeshRunning(true)
        meshRepo.setCloudConnected(false)

        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        bridgeRepo.applyStandardPreset()
        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), sosFlareDao = db.sosFlareDao(), dtnOutboxDao = db.dtnOutboxDao())
        val dtnSync = DtnSyncLoop(db.dtnOutboxDao())
        val noopDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) {}
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, noopDaemon, meshRepo)
        val chanRepo = ChannelRepository(db.localChannelDao(), db.messageDao(), engine, noopDaemon)
        val sosRepo = com.mrgram.data.repo.SosRepository(
            db.sosFlareDao(),
            engine,
            object : com.mrgram.daemon.DeviceTelemetryProvider {
                override fun readSnapshot() = com.mrgram.daemon.DeviceTelemetry(latitude = null, longitude = null, batteryPct = 80)
            },
            noopDaemon,
        )
        val bob = (chatRepo.pairFromQrUri(bobQr, 100L) as QrPairResult.Success).contact

        val nowSec = System.currentTimeMillis() / 1000L
        val msgFrame = engine.prepareOutboundText(bob.userId, "Blackout DTN check", nowSec = nowSec)
        assertTrue(dtnSync.parkLocalBundle(msgFrame.wireBytes, nowSec = nowSec))
        val (_, sosFrame) = engine.prepareSosFlare("Medical", com.mrgram.daemon.DeviceTelemetry(latitude = null, longitude = null, batteryPct = 70), nowSec = nowSec)

        // Banner shows Blackout DTN · Carrying 2
        val banner = meshRepo.networkBannerState.first { it.text.contains("Carrying 2") }
        assertTrue(banner.text.contains("Blackout DTN"))

        // S4 shows "DTN Queued" when offline with zero peers/bridges
        val s4 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : androidx.lifecycle.ViewModel> create(c: Class<T>): T = S4ViewModel(chatRepo, sosRepo) as T
        })["s4", S4ViewModel::class.java]
        assertEquals("DTN Queued", s4.chats.first { it.isNotEmpty() }.first().reachabilityLabel)

        // S6 shows count=2, sosCount=1, non-zero bytes, and clearDtnCache empties queue
        val s6 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : androidx.lifecycle.ViewModel> create(c: Class<T>): T = S6ViewModel(meshRepo, bridgeRepo) as T
        })["s6", S6ViewModel::class.java]
        val summary = s6.dtnSummary.first { it.count == 2 }
        assertEquals(1, summary.sosCount)
        assertTrue(summary.totalBytes > 0L)

        // S8 reflects Blackout DTN carrying subtitle
        val s8 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : androidx.lifecycle.ViewModel> create(c: Class<T>): T =
                S8ViewModel(SavedStateHandle(mapOf("chatId" to bob.userId)), chatRepo, chanRepo, idRepo, meshRepo) as T
        })["s8", S8ViewModel::class.java]
        assertEquals("Blackout DTN · Carrying 2", s8.routeSubtitle.first { it.contains("Blackout DTN") })

        // S11 tracks live dtnCopiesLeft (3 -> 2 -> null after cache clear)
        val s11 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : androidx.lifecycle.ViewModel> create(c: Class<T>): T =
                S11ViewModel(SavedStateHandle(mapOf("msgId" to msgFrame.msgId)), chatRepo, db.fileTransferDao(), idRepo, meshRepo) as T
        })["s11", S11ViewModel::class.java]
        assertEquals(3, s11.dtnCopiesLeft.first { it != null })
        dtnSync.confirmBundleSent(msgFrame.packetId, 2)
        assertEquals(2, s11.dtnCopiesLeft.first { it == 2 })

        s6.clearDtnCache()
        assertEquals(0, s6.dtnSummary.first { it.count == 0 }.count)
        assertNull(s11.dtnCopiesLeft.first { it == null })
        val decodedSos = CborCodec.decodePacket(sosFrame.wireBytes)
        assertEquals(Priority.SOS_FLARE, decodedSos.priority)
        assertEquals(PacketType.SOS_FLARE, decodedSos.type)
    }
}
