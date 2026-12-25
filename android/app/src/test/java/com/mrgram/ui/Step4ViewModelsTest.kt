package com.mrgram.ui

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.BridgeMode
import com.mrgram.daemon.BridgePauseReason
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BannerTone
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.data.repo.SosRepository
import com.mrgram.ui.screens.S4ViewModel
import com.mrgram.ui.screens.S6ViewModel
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
class Step4ViewModelsTest {

    private val testDispatcher = UnconfinedTestDispatcher()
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
        db.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `S6ViewModel updates Bridge sliders cleanly with 5-unit snapping`() = runTest(testDispatcher) {
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val vm = S6ViewModel(meshRepo, bridgeRepo)

        vm.setBridgeMode(BridgeMode.FULL)
        vm.setDailyCapMb(77) // snaps to 75
        vm.setUnlimitedOnWifi(false)
        vm.setBatteryFloor(33) // snaps to 35

        val cfg = vm.bridgeConfig.first { it.bridgeMode == BridgeMode.FULL.name }
        assertEquals(75, cfg.dailyCapMb)
        assertEquals(false, cfg.unlimitedOnWifi)
        assertEquals(35, cfg.batteryFloorPct)
    }

    @Test
    fun `GlobalStatusStrip banner and S4ViewModel reflect Online and Bridge states accurately`() = runTest(testDispatcher) {
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        meshRepo.setBluetoothEnabled(true)
        meshRepo.setMeshRunning(true)

        // Banner with nearest bridge 2 hops -> Amber
        val bridgeBanner = MeshRepository.computeBannerState(2, btEnabled = true, running = true, dtnCount = 0, cloudConnected = false, nearestBridgeHops = 2)
        assertEquals(BannerTone.AMBER, bridgeBanner.tone)
        assertEquals("Offline Mesh · Bridge 2 hops", bridgeBanner.text)

        // Banner when Cloud WSS online -> Green
        val onlineBanner = MeshRepository.computeBannerState(3, btEnabled = true, running = true, dtnCount = 0, cloudConnected = true, nearestBridgeHops = null)
        assertEquals(BannerTone.GREEN, onlineBanner.tone)
        assertEquals("Online + Mesh (3 peers)", onlineBanner.text)

        // S4 contact shows "Online" when both own WSS active & peer token online
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())
        val bob = peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
        val bobToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(HexUtils.fromHex(bob.ed25519Pub)))

        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao())
        val fakeDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, fakeDaemon, meshRepo)
        assertTrue(chatRepo.pairFromQrUri(peerIdRepo.buildSignedQrUri(), 100L) is QrPairResult.Success)
        peerDb.close()

        meshRepo.setCloudConnected(true)
        meshRepo.setOnlineContactTokens(setOf(bobToken))
        meshRepo.setBridgeStatusSnapshot(BridgePauseReason.ACTIVE, 88)

        val sosRepo = SosRepository(
            db.sosFlareDao(), engine,
            object : DeviceTelemetryProvider {
                override fun readSnapshot() = DeviceTelemetry(null, null, 88)
            },
            fakeDaemon,
        )
        val s4 = S4ViewModel(chatRepo, sosRepo)
        val items = s4.chats.first { it.isNotEmpty() }
        assertEquals("Online", items.first().reachabilityLabel)
        assertTrue(items.first().isDirectlyReachable)
    }
}
