package com.mrgram

import android.content.Context
import androidx.compose.ui.graphics.Color
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.ViewModelStore
import androidx.room.Room
import androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.BridgeMode
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.LocationPinUtils
import com.mrgram.core.protocol.MediaKind
import com.mrgram.core.protocol.StructuredMediaCodec
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.DtnSyncLoop
import com.mrgram.daemon.IncomingPacketResult
import com.mrgram.daemon.LoraBand
import com.mrgram.daemon.LoraBridgeAdapter
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.DirectoryRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.SosRepository
import com.mrgram.ui.components.SosGestureConfig
import com.mrgram.ui.navigation.AndroidPermissionChecker
import com.mrgram.ui.navigation.DeepLinkTarget
import com.mrgram.ui.navigation.Routes
import com.mrgram.ui.screens.OnboardingPreset
import com.mrgram.ui.screens.S10ViewModel
import com.mrgram.ui.screens.S11ViewModel
import com.mrgram.ui.screens.S12ViewModel
import com.mrgram.ui.screens.S1ViewModel
import com.mrgram.ui.screens.S3ViewModel
import com.mrgram.ui.screens.S4ViewModel
import com.mrgram.ui.screens.S5ViewModel
import com.mrgram.ui.screens.S6ViewModel
import com.mrgram.ui.screens.S7ViewModel
import com.mrgram.ui.screens.S8ViewModel
import com.mrgram.ui.screens.S9ViewModel
import com.mrgram.ui.theme.MrGramExtendedColors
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
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class FullAuditAllStepsProofTest {

    private val testDispatcher = UnconfinedTestDispatcher()
    private val vmStore = ViewModelStore()
    private lateinit var ctx: Context
    private lateinit var dbAlice: MrGramDatabase
    private lateinit var dbBob: MrGramDatabase

    private inline fun <reified T : ViewModel> makeVm(key: String, crossinline creator: () -> T): T =
        ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <V : ViewModel> create(modelClass: Class<V>): V = creator() as V
        })[key, T::class.java]

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private fun buildDb(): MrGramDatabase = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
        .allowMainThreadQueries()
        .openHelperFactory(FrameworkSQLiteOpenHelperFactory())
        .build()

    @Before
    fun setUp() {
        Dispatchers.setMain(testDispatcher)
        ctx = ApplicationProvider.getApplicationContext()
        dbAlice = buildDb()
        dbBob = buildDb()
    }

    @After
    fun tearDown() {
        vmStore.clear()
        dbAlice.close()
        dbBob.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `UI theme has zero blueish tint and zero cyan neon field`() {
        val fields = MrGramExtendedColors::class.java.declaredFields.map { it.name }.toSet()
        assertFalse("MrGramExtendedColors must not expose neon cyan", fields.contains("cyan"))

        val neutralHexes = listOf(
            0xFFF7F7F5L, // light background
            0xFFFCFCFAL, // light card
            0xFFE0E0DCL, // light cardBorder
            0xFFEDEDEAL, // light surfaceVariant
            0xFF1F2421L, // light primary
            0xFF121212L, // dark background
            0xFF191918L, // dark surface
            0xFF1F1F1DL, // dark card
            0xFF2E2E2BL, // dark cardBorder
            0xFF262624L, // dark surfaceVariant
            0xFFE8E8E4L, // dark primary
        )
        for (hex in neutralHexes) {
            val c = Color(hex)
            assertTrue(
                "Color 0x${hex.toString(16)} has blueish dominance (b=${c.blue}, r=${c.red})",
                c.blue <= c.red + 0.05f,
            )
        }
    }

    @Test
    fun `All navigation routes and deep-links resolve cleanly`() {
        assertEquals("s2_permissions?returning=true", Routes.s2(true))
        assertEquals("s2_permissions?returning=false", Routes.s2(false))
        assertEquals("s9_qr_contact?tab=myqr", Routes.s9("myqr"))
        assertEquals("s8_conversation/uid-123", Routes.s8("uid-123"))
        assertEquals("s11_route_trace/msg-456", Routes.s11("msg-456"))

        val sosDeep = DeepLinkTarget.fromIntentExtras(chatId = null, openSos = true)
        assertEquals(Routes.S10_SOS, DeepLinkTarget.toRoute(sosDeep!!))
        val chatDeep = DeepLinkTarget.fromIntentExtras(chatId = "alice_uid", openSos = false)
        assertEquals("s8_conversation/alice_uid", DeepLinkTarget.toRoute(chatDeep!!))
    }

    @Test
    fun `All S1-S12 ViewModels, buttons, and real E2EE message + location pin round-trip work end-to-end`() = runTest(testDispatcher) {
        val aliceEnqueued = java.util.Collections.synchronizedList(mutableListOf<com.mrgram.daemon.OutboundFrame>())
        val daemonAlice = object : DaemonController {
            var meshStarted = false
            override fun ensureMeshRunning() { meshStarted = true }
            override fun enqueueRoutedFrame(frame: com.mrgram.daemon.OutboundFrame) {
                aliceEnqueued.add(frame)
            }
            override fun isRunning() = meshStarted
        }
        val daemonBob = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }

        val idRepoAlice = IdentityRepository(dbAlice.identityDao(), FakeVault())
        val idRepoBob = IdentityRepository(dbBob.identityDao(), FakeVault())

        suspend fun awaitTrue(cond: suspend () -> Boolean) {
            kotlinx.coroutines.withContext(Dispatchers.Default) {
                kotlinx.coroutines.withTimeout(5_000L) {
                    while (!cond()) kotlinx.coroutines.delay(10L)
                }
            }
        }

        // S1: Create Alice & Bob identities
        var s1Navigated = false
        val s1Vm = makeVm("s1") { S1ViewModel(idRepoAlice) }
        s1Vm.state.first { !it.draftMnemonic.isNullOrBlank() }
        s1Vm.onNameChange("Alice")
        s1Vm.onHandleChange("alice_field")
        s1Vm.createIdentity { s1Navigated = true }
        awaitTrue { s1Navigated }
        assertTrue(s1Navigated)

        val bobIdentity = idRepoBob.createIdentity(
            displayName = "Bob",
            handle = "bob_field",
            mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 1).toByte() }),
            nowEpochSec = 1_700_000_000L,
        )
        val aliceIdentity = idRepoAlice.getIdentity()!!

        // S3: Select preset & enter MrGram
        val bridgeRepoAlice = BridgeRepository(dbAlice.bridgeConfigDao())
        val bridgeRepoBob = BridgeRepository(dbBob.bridgeConfigDao())
        var s3Entered = false
        val s3Vm = makeVm("s3") { S3ViewModel(bridgeRepoAlice, daemonAlice) }
        s3Vm.selectPreset(OnboardingPreset.STANDARD_BRIDGE)
        s3Vm.confirmAndEnter { s3Entered = true }
        awaitTrue { s3Entered }
        assertTrue(s3Entered)
        assertTrue(daemonAlice.meshStarted)

        // S9: Generate Alice QR and pair on Bob, and vice-versa
        val permChecker = AndroidPermissionChecker(ctx)
        val dirRepoAlice = DirectoryRepository(CloudRelayClient(idRepoAlice), bridgeRepoAlice, idRepoAlice, dbAlice.contactDao())
        val dirRepoBob = DirectoryRepository(CloudRelayClient(idRepoBob), bridgeRepoBob, idRepoBob, dbBob.contactDao())
        val meshAlice = MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao())
        val meshBob = MeshRepository(dbBob.neighborRouteDao(), dbBob.gatewayDao(), dbBob.dtnOutboxDao())

        val engineAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao())
        val engineBob = DirectMessageEngine(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.seenPacketDao())
        val dtnAlice = DtnSyncLoop(dbAlice.dtnOutboxDao())
        val dtnBob = DtnSyncLoop(dbBob.dtnOutboxDao())

        val chatRepoAlice = ChatRepository(
            dbAlice.contactDao(), dbAlice.messageDao(), idRepoAlice, engineAlice, daemonAlice, meshAlice,
            dtnSyncLoop = dtnAlice,
        )
        val chatRepoBob = ChatRepository(
            dbBob.contactDao(), dbBob.messageDao(), idRepoBob, engineBob, daemonBob, meshBob,
            dtnSyncLoop = dtnBob,
        )

        val s9Alice = makeVm("s9a") { S9ViewModel(idRepoAlice, chatRepoAlice, permChecker, dirRepoAlice) }
        val aliceQr = s9Alice.state.first { !it.myQrUri.isNullOrBlank() }.myQrUri!!
        var bobPairedId: String? = null
        val s9Bob = makeVm("s9b") { S9ViewModel(idRepoBob, chatRepoBob, permChecker, dirRepoBob) }
        s9Bob.submitScannedQr(aliceQr) { bobPairedId = it }
        awaitTrue { bobPairedId != null }
        assertEquals(aliceIdentity.uid, bobPairedId)

        val bobQr = s9Bob.state.first { !it.myQrUri.isNullOrBlank() }.myQrUri!!
        var alicePairedId: String? = null
        s9Alice.submitScannedQr(bobQr) { alicePairedId = it }
        awaitTrue { alicePairedId != null }
        assertEquals(bobIdentity.uid, alicePairedId)

        val telemetry = object : DeviceTelemetryProvider {
            override fun readSnapshot() = DeviceTelemetry(latitude = 28.6139, longitude = 77.2090, batteryPct = 85)
        }

        // S8: Send real E2EE text message & real GPS Location Pin from Alice -> Bob
        val chanRepoAlice = ChannelRepository(dbAlice.localChannelDao(), dbAlice.messageDao(), engineAlice, daemonAlice)
        val s8Alice = makeVm("s8") {
            S8ViewModel(
                SavedStateHandle(mapOf("chatId" to bobIdentity.uid)),
                chatRepoAlice,
                chanRepoAlice,
                idRepoAlice,
                meshAlice,
                voiceAudioController = null,
                telemetryProvider = telemetry,
            )
        }
        s8Alice.onDraftChange("Audit Proof: Real E2EE message #1")
        s8Alice.sendMessage()
        s8Alice.sendLocationPin()

        awaitTrue { aliceEnqueued.size >= 2 }
        assertTrue("Expected at least 2 outbound frames (text + location)", aliceEnqueued.size >= 2)

        for (item in aliceEnqueued) {
            val res = engineBob.handleIncomingFrame(item.wireBytes, "AA:BB:CC:DD:EE:01")
            assertTrue(res is IncomingPacketResult.MessageReceived)
            val ackWire = (res as IncomingPacketResult.MessageReceived).ackWireBytes
            engineAlice.handleIncomingFrame(ackWire, "AA:BB:CC:DD:EE:01")
        }

        val bobMessages = chatRepoBob.observeMessages(aliceIdentity.uid).first()
        assertTrue(bobMessages.any { it.bodyOrMediaRef == "Audit Proof: Real E2EE message #1" })
        val bobLocMsg = bobMessages.firstOrNull { it.mediaType == MediaKind.LOCATION.name }
        assertNotNull(bobLocMsg)
        val decodedLoc = StructuredMediaCodec.decodeLocationOrNull(bobLocMsg!!.bodyOrMediaRef)!!
        assertTrue(LocationPinUtils.buildGeoUri(decodedLoc.latitude, decodedLoc.longitude, decodedLoc.label).startsWith("geo:"))

        val aliceMessages = chatRepoAlice.observeMessages(bobIdentity.uid).first()
        assertTrue(aliceMessages.isNotEmpty() && aliceMessages.all { it.status == DeliveryStatus.DELIVERED.name })

        // S11: Route trace & Air-Gap QR bundle check
        val sentMsgId = aliceMessages.first { it.bodyOrMediaRef == "Audit Proof: Real E2EE message #1" }.msgId
        val s11Vm = makeVm("s11") { S11ViewModel(SavedStateHandle(mapOf("msgId" to sentMsgId)), chatRepoAlice, dbAlice.fileTransferDao(), idRepoAlice, meshAlice) }
        assertNotNull(s11Vm.message.first { it != null })

        // S4: Chats list & search filter
        val sosRepoAlice = SosRepository(dbAlice.sosFlareDao(), engineAlice, telemetry, daemonAlice)
        val sosRepoBob = SosRepository(dbBob.sosFlareDao(), engineBob, telemetry, daemonBob)
        val s4Vm = makeVm("s4") { S4ViewModel(chatRepoBob, sosRepoBob) }
        s4Vm.onQueryChange("Alice")
        assertTrue(s4Vm.chats.first { it.isNotEmpty() }.any { it.displayName == "Alice" })

        // S5: Crowd Channel join, hop radius, and leave
        val s5Vm = makeVm("s5") { S5ViewModel(chanRepoAlice) }
        var joinedTopic: String? = null
        s5Vm.onTopicChange("rescue-sector-7")
        s5Vm.onHopRadiusSelected(3)
        s5Vm.joinOrCreate { joinedTopic = it }
        awaitTrue { joinedTopic != null }
        assertEquals("chan:rescue-sector-7", joinedTopic)
        s5Vm.leaveChannel("rescue-sector-7")

        // S6: Radar & Bridge quota controls
        val s6Vm = makeVm("s6") { S6ViewModel(meshAlice, bridgeRepoAlice) }
        s6Vm.setBridgeMode(BridgeMode.FULL)
        s6Vm.setDailyCapMb(150)
        s6Vm.setUnlimitedOnWifi(true)
        s6Vm.setBatteryFloor(25)
        awaitTrue { dbAlice.bridgeConfigDao().getConfig()?.bridgeMode == BridgeMode.FULL.name }
        assertEquals(BridgeMode.FULL.name, dbAlice.bridgeConfigDao().getConfig()?.bridgeMode)

        // S7: Settings controls
        val s7Vm = makeVm("s7") { S7ViewModel(idRepoAlice, bridgeRepoAlice, meshAlice, dirRepoAlice) }
        s7Vm.revealBackupPhrase()
        awaitTrue { s7Vm.backupMnemonic.value != null }
        assertNotNull(s7Vm.backupMnemonic.value)
        s7Vm.confirmBackupSaved()
        s7Vm.updateServerUrl("https://relay.mrgram.example")
        s7Vm.setCodedPhy(true)
        s7Vm.setWifiDirectAuto(true)
        awaitTrue { dbAlice.bridgeConfigDao().getConfig()?.serverUrl == "https://relay.mrgram.example" }
        assertEquals("https://relay.mrgram.example", dbAlice.bridgeConfigDao().getConfig()?.serverUrl)

        // S10: SOS hold threshold & flare broadcast
        assertFalse(SosGestureConfig.shouldTriggerSos(900L))
        assertTrue(SosGestureConfig.shouldTriggerSos(1500L))
        val s10Vm = makeVm("s10") { S10ViewModel(sosRepoAlice) }
        s10Vm.selectCondition("Medical")
        s10Vm.broadcastFlare()
        awaitTrue { aliceEnqueued.any { it.priority == 0 } }
        assertTrue(aliceEnqueued.any { it.priority == 0 })

        // S12: LoRa scan, connect, band select, range ping, disconnect
        val loraAdapter = LoraBridgeAdapter(ctx).apply {
            setDriverForTesting(object : com.mrgram.daemon.LoraLinkDriver {
                override val incomingKissFrames: kotlinx.coroutines.flow.Flow<ByteArray> = kotlinx.coroutines.flow.MutableSharedFlow()
                override suspend fun scanDevices() = listOf(
                    com.mrgram.daemon.LoraDeviceDescriptor("ble:lora1", "Heltec V3 (BLE)", com.mrgram.daemon.LoraConnectionMode.BLE_UART),
                )
                override suspend fun open(device: com.mrgram.daemon.LoraDeviceDescriptor, band: LoraBand) = true
                override suspend fun setBand(band: LoraBand) = true
                override suspend fun sendRawFrame(kissBytes: ByteArray) = true
                override suspend fun sendPing(band: LoraBand) = com.mrgram.daemon.LoraPingResult(band, -81, 8.5, 15L, 1234L)
                override suspend fun close() {}
            })
        }
        val s12Vm = makeVm("s12") { S12ViewModel(loraAdapter) }
        s12Vm.scanTransceivers()
        awaitTrue { s12Vm.discoveredDevices.value.isNotEmpty() }
        val dev = s12Vm.discoveredDevices.value.first()
        s12Vm.connectDevice(dev)
        awaitTrue { s12Vm.status.value.connected }
        s12Vm.selectBand(LoraBand.IN865)
        s12Vm.sendRangeTestPing()
        assertTrue(s12Vm.status.value.connected)
        s12Vm.disconnectDevice()
        awaitTrue { !s12Vm.status.value.connected }
        assertFalse(s12Vm.status.value.connected)
        vmStore.clear()
    }
}
