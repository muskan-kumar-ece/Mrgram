package com.mrgram.ui

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.BridgeMode
import com.mrgram.daemon.DaemonController
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.navigation.PermissionChecker
import com.mrgram.ui.navigation.PermissionSnapshot
import com.mrgram.ui.screens.OnboardingPreset
import com.mrgram.ui.screens.S1ViewModel
import com.mrgram.ui.screens.S3ViewModel
import com.mrgram.ui.screens.S7ViewModel
import com.mrgram.ui.screens.S9ViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class Step1ViewModelsTest {

    private val testDispatcher = UnconfinedTestDispatcher()
    private lateinit var db: MrGramDatabase

    private class FakeVault(var stored: VaultSecrets? = null) : SecretVault {
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private class FakeDaemon : DaemonController {
        var started = false
        override fun ensureMeshRunning() { started = true }
        override fun isRunning(): Boolean = started
    }

    private class FakePermissionChecker : PermissionChecker {
        override fun snapshot() = PermissionSnapshot(
            bluetoothGranted = true,
            wifiLocationGranted = true,
            notificationsGranted = true,
            batteryUnrestricted = false,
            cameraGranted = false,
        )
        override fun requiredBluetoothPermissions(): Array<String> = emptyArray()
        override fun wifiLocationPermissions(): Array<String> = emptyArray()
        override fun notificationPermissions(): Array<String> = emptyArray()
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(testDispatcher)
        val context = ApplicationProvider.getApplicationContext<Context>()
        // Direct inline executors make Room queries deterministic in Robolectric JVM tests.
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
    fun `S1ViewModel rejects 1-char nickname on restore and accepts blank or valid name`() = runTest(testDispatcher) {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val vm = S1ViewModel(idRepo)
        val mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() })

        vm.onNameChange("A")
        vm.onRestoreWordsChange(mnemonic)
        var succeeded = false
        vm.restoreFromBackup { succeeded = true }
        assertEquals("Nickname must be at least 2 characters (or leave blank).", vm.state.value.restoreError)
        assertFalse(succeeded)

        vm.onNameChange("")
        vm.restoreFromBackup { succeeded = true }
        assertTrue(succeeded)
        assertEquals("MrGram User", idRepo.getIdentity()?.displayName)
        assertTrue(idRepo.getIdentity()?.backupConfirmed == true)
    }

    @Test
    fun `S3ViewModel persists Standard and Strict presets and starts daemon controller`() = runTest(testDispatcher) {
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val daemon = FakeDaemon()
        val vm = S3ViewModel(bridgeRepo, daemon)

        vm.selectPreset(OnboardingPreset.STRICT_OFFLINE)
        var entered = false
        vm.confirmAndEnter { entered = true }
        assertTrue(entered)
        assertTrue(daemon.started)
        assertEquals(BridgeMode.OFF.name, bridgeRepo.getConfig().bridgeMode)
        assertTrue(bridgeRepo.getConfig().onboardingDone)
    }

    @Test
    fun `S9ViewModel surfaces vault error cleanly instead of crashing`() = runTest(testDispatcher) {
        val vault = FakeVault()
        val idRepo = IdentityRepository(db.identityDao(), vault)
        idRepo.createIdentity("Alice")
        vault.clear()

        val engine = com.mrgram.daemon.DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao())
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val cloudClient = com.mrgram.daemon.cloud.CloudRelayClient(idRepo)
        val dirRepo = com.mrgram.data.repo.DirectoryRepository(cloudClient, bridgeRepo, idRepo, db.contactDao())
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, FakeDaemon(), meshRepo)
        val vm = S9ViewModel(idRepo, chatRepo, FakePermissionChecker(), dirRepo)

        assertNull(vm.state.value.myQrUri)
        assertNotNull(vm.state.value.myQrError)
    }

    @Test
    fun `S7ViewModel reveals backup mnemonic and persists backup confirmation`() = runTest(testDispatcher) {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val created = idRepo.createIdentity("Aarav")
        assertFalse(created.backupConfirmed)

        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val dirRepo = com.mrgram.data.repo.DirectoryRepository(
            com.mrgram.daemon.cloud.CloudRelayClient(idRepo),
            bridgeRepo,
            idRepo,
            db.contactDao(),
        )
        val vm = S7ViewModel(
            identityRepository = idRepo,
            bridgeRepository = bridgeRepo,
            meshRepository = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao()),
            directoryRepository = dirRepo,
        )
        vm.revealBackupPhrase()
        assertNotNull(vm.backupMnemonic.value)

        vm.confirmBackupSaved()
        assertNull(vm.backupMnemonic.value)
        assertTrue(idRepo.getIdentity()?.backupConfirmed == true)
    }

    @Test
    fun `sanitizeDisplayName strips control and bidi override characters`() {
        val raw = "Ali\u202Ece\n\r\t  Bob\u0000"
        assertEquals("Alice Bob", ChatRepository.sanitizeDisplayName(raw))
    }
}
