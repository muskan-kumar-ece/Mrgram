package com.mrgram.ui

import android.content.Context
import androidx.lifecycle.ViewModel
import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.ViewModelStore
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.IncomingPacketResult
import com.mrgram.daemon.LoraBand
import com.mrgram.daemon.LoraBridgeAdapter
import com.mrgram.daemon.LoraConnectionMode
import com.mrgram.daemon.LoraDeviceDescriptor
import com.mrgram.daemon.LoraLinkDriver
import com.mrgram.daemon.LoraPingResult
import com.mrgram.daemon.OutboundFrame
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.DirectoryRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.screens.S12ViewModel
import com.mrgram.ui.screens.S7ViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.resetMain
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.test.setMain
import kotlinx.coroutines.withTimeout
import org.json.JSONArray
import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.net.ServerSocket
import kotlin.concurrent.thread

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class Step8ViewModelsTest {

    private val testDispatcher = UnconfinedTestDispatcher()
    private val vmStore = ViewModelStore()
    private lateinit var ctx: Context
    private lateinit var dbAlice: MrGramDatabase
    private lateinit var dbBob: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    @Before
    fun setUp() {
        Dispatchers.setMain(testDispatcher)
        ctx = ApplicationProvider.getApplicationContext()
        dbAlice = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
        dbBob = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
    }

    @After
    fun tearDown() {
        vmStore.clear()
        dbAlice.close()
        dbBob.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `S7 Pre-Trip Offline Sync caches verified directory keys and enables offline E2EE chat without QR scan`() = runTest(testDispatcher) {
        val aliceId = IdentityRepository(dbAlice.identityDao(), FakeVault()).apply {
            createIdentity("Alice", handle = "alice_a", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        }
        val bobId = IdentityRepository(dbBob.identityDao(), FakeVault()).apply {
            createIdentity("Bob", handle = "bob_b", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = 100L)
        }
        val aliceEnt = aliceId.getIdentity()!!
        val bobEnt = bobId.getIdentity()!!
        val bobSecrets = bobId.getVaultSecrets()!!
        val bobToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(HexUtils.fromHex(bobEnt.ed25519Pub)))
        val aliceToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(HexUtils.fromHex(aliceEnt.ed25519Pub)))

        val bobSig = HexUtils.toHex(
            CryptoManager.signEd25519(
                bobSecrets.ed25519Priv,
                CryptoManager.buildDirectoryRegisterPayload(bobToken, "bob_b", bobEnt.x25519Pub),
            )
        )
        // Third party with valid Ed25519 UID/token/sig for original X25519, but relay swapped X25519 pubkey -> MUST BE REJECTED!
        val malloryDerived = CryptoManager.deriveIdentityFromMnemonic(MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x55 }))
        val malloryToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(malloryDerived.ed25519Pub))
        val malloryRealSig = HexUtils.toHex(
            CryptoManager.signEd25519(
                malloryDerived.ed25519Priv,
                CryptoManager.buildDirectoryRegisterPayload(malloryToken, "mallory_m", HexUtils.toHex(malloryDerived.x25519Pub)),
            )
        )

        val entries = JSONArray()
            .put(
                JSONObject()
                    .put("uid", bobEnt.uid)
                    .put("serverRoutingToken", bobToken)
                    .put("handle", "bob_b")
                    .put("displayName", "Bob Peak")
                    .put("ed25519Pub", bobEnt.ed25519Pub)
                    .put("x25519Pub", bobEnt.x25519Pub)
                    .put("sig", bobSig)
            )
            .put(
                // Forged X25519 substitution keeping Mallory's valid UID + token + original sig -> MUST BE REJECTED!
                JSONObject()
                    .put("uid", HexUtils.toHex(malloryDerived.uid))
                    .put("serverRoutingToken", malloryToken)
                    .put("handle", "mallory_m")
                    .put("displayName", "Mallory")
                    .put("ed25519Pub", HexUtils.toHex(malloryDerived.ed25519Pub))
                    .put("x25519Pub", bobEnt.x25519Pub)
                    .put("sig", malloryRealSig)
            )
        val payloadBytes = JSONObject().put("entries", entries).put("syncedAt", 5_000L).toString().toByteArray(Charsets.UTF_8)
        val forgedLookupBytes = JSONObject()
            .put(
                "entry",
                JSONObject()
                    .put("uid", HexUtils.toHex(malloryDerived.uid))
                    .put("serverRoutingToken", malloryToken)
                    .put("handle", "mallory_m")
                    .put("displayName", "Mallory")
                    .put("ed25519Pub", HexUtils.toHex(malloryDerived.ed25519Pub))
                    .put("x25519Pub", bobEnt.x25519Pub)
                    .put("sig", malloryRealSig)
            )
            .toString()
            .toByteArray(Charsets.UTF_8)

        val serverSocket = ServerSocket(0)
        val serverThread = thread(isDaemon = true) {
            runCatching {
                repeat(2) {
                    val sock = runCatching { serverSocket.accept() }.getOrNull() ?: return@runCatching
                    sock.use {
                        val reader = it.getInputStream().bufferedReader(Charsets.UTF_8)
                        val firstLine = reader.readLine() ?: return@use
                        while (true) {
                            val line = reader.readLine() ?: break
                            if (line.isEmpty()) break
                        }
                        val body = if (firstLine.contains("/directory/lookup")) forgedLookupBytes else payloadBytes
                        val header = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: ${body.size}\r\nConnection: close\r\n\r\n"
                        it.getOutputStream().use { out ->
                            out.write(header.toByteArray(Charsets.US_ASCII))
                            out.write(body)
                            out.flush()
                        }
                    }
                }
            }
        }
        try {
            val bridgeAlice = BridgeRepository(dbAlice.bridgeConfigDao())
            bridgeAlice.saveServerUrl("http://127.0.0.1:${serverSocket.localPort}").getOrThrow()

            val meshAlice = MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao())
            val relayAlice = CloudRelayClient(aliceId)
            val dirAlice = DirectoryRepository(relayAlice, bridgeAlice, aliceId, dbAlice.contactDao())

            val s7 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
                @Suppress("UNCHECKED_CAST")
                override fun <T : ViewModel> create(modelClass: Class<T>): T =
                    S7ViewModel(aliceId, bridgeAlice, meshAlice, dirAlice) as T
            })["s7", S7ViewModel::class.java]

            s7.triggerPreTripOfflineSync()
            kotlinx.coroutines.withContext(Dispatchers.Default) {
                withTimeout(5_000L) {
                    while (s7.isPreTripSyncing.value || s7.preTripSyncNotice.value == null || s7.preTripSyncNotice.value == "Syncing directory keys…") {
                        delay(10L)
                    }
                }
            }
            assertTrue(s7.preTripSyncNotice.value!!.contains("Synced 1 contact keys"))
            val cachedBob = dbAlice.contactDao().getById(bobEnt.uid)
            assertNotNull("Bob must be cached locally after Pre-Trip Sync", cachedBob)
            assertEquals(null, dbAlice.contactDao().getById(HexUtils.toHex(malloryDerived.uid)))
            assertFalse("Directory-synced contact should not claim verifiedViaQr until scanned", cachedBob!!.verifiedViaQr)

            // Direct @handle lookup must also reject tampered X25519 signature
            val forgedLookupRes = dirAlice.lookupAndAddContact("mallory_m", nowEpochSec = 1005L)
            assertTrue("Forged directory lookup entry must fail signature verification", forgedLookupRes.isFailure)

            // Now simulate going COMPLETELY OFFLINE: Bob pairs Alice via directory too, Alice sends E2EE text with zero QR scan
            val sharedOnBob = CryptoManager.deriveSharedRendezvousSecret(
                myX25519Priv = bobSecrets.x25519Priv,
                peerX25519Pub = HexUtils.fromHex(aliceEnt.x25519Pub),
                myUid = HexUtils.fromHex(bobEnt.uid),
                peerUid = HexUtils.fromHex(aliceEnt.uid),
            )
            dbBob.contactDao().upsert(
                com.mrgram.data.local.entities.ContactEntity(
                    userId = aliceEnt.uid,
                    displayName = "Alice",
                    handle = "alice_a",
                    ed25519Pub = aliceEnt.ed25519Pub,
                    x25519Pub = aliceEnt.x25519Pub,
                    sharedRendezvousSecret = HexUtils.toHex(sharedOnBob),
                    serverRoutingToken = aliceToken,
                    verifiedViaQr = false,
                    addedAt = 100L,
                )
            )
            val engAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao())
            val engBob = DirectMessageEngine(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.seenPacketDao())
            val frame = engAlice.prepareOutboundText(bobEnt.uid, "Offline chat after pre-trip sync!", nowSec = 20_000L)
            val rx = engBob.handleIncomingFrame(frame.wireBytes, "AliceBLE", "AA:11", nowSec = 20_001L) as IncomingPacketResult.MessageReceived
            assertEquals("Offline chat after pre-trip sync!", rx.message.bodyOrMediaRef)
        } finally {
            runCatching { serverSocket.close() }
            serverThread.join(1000L)
        }
    }

    @Test
    fun `S12ViewModel scans, connects, switches regional bands, runs ping, and handles disconnect cleanly`() = runTest(testDispatcher) {
        val adapter = LoraBridgeAdapter(ctx)
        var present = true
        adapter.setDriverForTesting(object : LoraLinkDriver {
            var band = LoraBand.IN865
            override val incomingKissFrames: Flow<ByteArray> = MutableSharedFlow()
            override suspend fun scanDevices() = if (present) {
                listOf(LoraDeviceDescriptor("ble:lora1", "Heltec V3 (BLE)", LoraConnectionMode.BLE_UART))
            } else emptyList()
            override suspend fun open(device: LoraDeviceDescriptor, band: LoraBand) = present.also { this.band = band }
            override suspend fun setBand(band: LoraBand) = present.also { this.band = band }
            override suspend fun sendRawFrame(kissBytes: ByteArray) = present
            override suspend fun sendPing(band: LoraBand) = if (present) LoraPingResult(band, -81, 8.5, 15L, 1234L) else null
            override suspend fun close() {}
        })

        val s12 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T = S12ViewModel(adapter) as T
        })["s12", S12ViewModel::class.java]

        s12.scanTransceivers()
        val devs = s12.discoveredDevices.first { it.isNotEmpty() }
        assertEquals("Heltec V3 (BLE)", devs.first().name)

        s12.connectDevice(devs.first())
        val connectedState = s12.status.first { it.connected }
        assertEquals(LoraBand.IN865, connectedState.band)

        s12.selectBand(LoraBand.US915)
        assertEquals(LoraBand.US915, s12.status.first { it.band == LoraBand.US915 }.band)

        s12.sendRangeTestPing()
        val pinged = s12.status.first { it.lastPing != null }
        assertEquals(-81, pinged.lastPing!!.rssiDbm)

        present = false
        s12.disconnectDevice()
        assertFalse(s12.status.first { !it.connected }.connected)
    }
}
