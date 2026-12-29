package com.mrgram

import android.content.Context
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.ViewModelStore
import androidx.room.Room
import androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.AirGapQrCodec
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.DtnSyncLoop
import com.mrgram.daemon.IncomingPacketResult
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.AirGapIngestResult
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.DirectoryRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.ui.navigation.PermissionChecker
import com.mrgram.ui.screens.S11ViewModel
import com.mrgram.ui.screens.S7ViewModel
import com.mrgram.ui.screens.S9ViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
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
import java.io.File
import java.net.ServerSocket
import kotlin.concurrent.thread

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class Step9AirGapAndReleaseTest {

    private val testDispatcher = UnconfinedTestDispatcher()
    private val vmStore = ViewModelStore()
    private lateinit var ctx: Context
    private lateinit var dbAlice: MrGramDatabase
    private lateinit var dbCourier: MrGramDatabase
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
        dbCourier = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
        dbBob = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java).allowMainThreadQueries().build()
    }

    @After
    fun tearDown() {
        vmStore.clear()
        dbAlice.close()
        dbCourier.close()
        dbBob.close()
        Dispatchers.resetMain()
    }

    @Test
    fun `AirGapQrCodec enforces CBOR integrity and 1800B limit while supporting S11 export to S9 courier and target decryption`() = runTest(testDispatcher) {
        assertFalse(AirGapQrCodec.isPacketQrUri("mrgram://v1/contact"))
        assertTrue(AirGapQrCodec.isPacketQrUri("mrgram://pkt/AAAA"))

        val oversized = ByteArray(AirGapQrCodec.MAX_AIR_GAP_WIRE_BYTES + 1) { 0x11 }
        val overRes = runCatching { AirGapQrCodec.encodePacketUri(oversized) }
        assertTrue(overRes.isFailure)

        val idAlice = IdentityRepository(dbAlice.identityDao(), FakeVault()).apply {
            createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = 100L)
        }
        val idCourier = IdentityRepository(dbCourier.identityDao(), FakeVault()).apply {
            createIdentity("Courier", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 10).toByte() }), nowEpochSec = 100L)
        }
        val idBob = IdentityRepository(dbBob.identityDao(), FakeVault()).apply {
            createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 20).toByte() }), nowEpochSec = 100L)
        }

        val noopCtrl = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val engineAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao())
        val engineCourier = DirectMessageEngine(dbCourier.identityDao(), dbCourier.contactDao(), dbCourier.messageDao(), dbCourier.seenPacketDao())
        val engineBob = DirectMessageEngine(dbBob.identityDao(), dbBob.contactDao(), dbBob.messageDao(), dbBob.seenPacketDao())

        val meshAlice = MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao())
        val meshCourier = MeshRepository(dbCourier.neighborRouteDao(), dbCourier.gatewayDao(), dbCourier.dtnOutboxDao())
        val meshBob = MeshRepository(dbBob.neighborRouteDao(), dbBob.gatewayDao(), dbBob.dtnOutboxDao())

        val dtnCourier = DtnSyncLoop(dbCourier.dtnOutboxDao())
        val dtnBob = DtnSyncLoop(dbBob.dtnOutboxDao())

        val chatAlice = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), idAlice, engineAlice, noopCtrl, meshAlice)
        val chatCourier = ChatRepository(dbCourier.contactDao(), dbCourier.messageDao(), idCourier, engineCourier, noopCtrl, meshCourier, null, null, null, dtnCourier)
        val chatBob = ChatRepository(dbBob.contactDao(), dbBob.messageDao(), idBob, engineBob, noopCtrl, meshBob, null, null, null, dtnBob)

        // Pair Alice & Bob offline first
        val bobContact = (chatAlice.pairFromQrUri(idBob.buildSignedQrUri(), 100L) as QrPairResult.Success).contact
        assertTrue(chatBob.pairFromQrUri(idAlice.buildSignedQrUri(), 100L) is QrPairResult.Success)

        // Alice sends secret offline text; exports Air-Gap QR bundle via S11ViewModel (current clock so S11 & S9 agree)
        val msgId = chatAlice.sendDirectText(bobContact.userId, "Meet at Ridge Pass via Air-Gap QR!")
        val s11Alice = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T =
                S11ViewModel(SavedStateHandle(mapOf("msgId" to msgId)), chatAlice, dbAlice.fileTransferDao(), idAlice, meshAlice) as T
        })["s11", S11ViewModel::class.java]

        s11Alice.generateAirGapQr()
        val airGapUri = kotlinx.coroutines.withContext(Dispatchers.Default) {
            withTimeout(5_000L) {
                s11Alice.airGapQrUri.first { !it.isNullOrBlank() }!!
            }
        }
        assertTrue(AirGapQrCodec.isPacketQrUri(airGapUri))

        // Courier M (stranger who does NOT have Alice or Bob as contacts!) scans Air-Gap QR via S9ViewModel
        val permChecker = com.mrgram.ui.navigation.AndroidPermissionChecker(ctx)
        val dirCourier = DirectoryRepository(CloudRelayClient(idCourier), BridgeRepository(dbCourier.bridgeConfigDao()), idCourier, dbCourier.contactDao())
        val s9Courier = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
            @Suppress("UNCHECKED_CAST")
            override fun <T : ViewModel> create(modelClass: Class<T>): T =
                S9ViewModel(idCourier, chatCourier, permChecker, dirCourier) as T
        })["s9_courier", S9ViewModel::class.java]

        var courierOpenedChat = false
        s9Courier.submitScannedQr(airGapUri) { courierOpenedChat = true }
        val courierNotice = kotlinx.coroutines.withContext(Dispatchers.Default) {
            withTimeout(5_000L) {
                s9Courier.state.first { it.airGapNotice != null }.airGapNotice!!
            }
        }
        assertFalse("Courier must NOT open a DM chat for an opaque stranger packet", courierOpenedChat)
        assertTrue("Courier notice must confirm DTN parking ($courierNotice)", courierNotice.contains("DTN courier queue"))

        val carriedBundles = dbCourier.dtnOutboxDao().getAllSnapshot()
        assertEquals(1, carriedBundles.size)
        val carriedWire = carriedBundles.single().rawPacketBlob

        // Courier later leaves blackout and delivers carriedWire (or Bob scans the QR directly) -> Bob decrypts!
        val bobRx = engineBob.handleIncomingFrame(carriedWire, "Courier", "CR:01")
        assertTrue("Target Bob must decrypt carried Air-Gap DTN bundle", bobRx is IncomingPacketResult.MessageReceived)
        assertEquals("Meet at Ridge Pass via Air-Gap QR!", (bobRx as IncomingPacketResult.MessageReceived).message.bodyOrMediaRef)
    }

    @Test
    fun `Incremental Pre-Trip Sync advances lastDirSyncSec cursor and registerMyHandle persists handle locally`() = runTest(testDispatcher) {
        val idAlice = IdentityRepository(dbAlice.identityDao(), FakeVault()).apply {
            createIdentity("Alice", handle = null, mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x01 }), nowEpochSec = 100L)
        }
        val idBob = IdentityRepository(dbBob.identityDao(), FakeVault()).apply {
            createIdentity("Bob", handle = "bob_step9", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x02 }), nowEpochSec = 100L)
        }
        val aliceEnt = idAlice.getIdentity()!!
        val bobEnt = idBob.getIdentity()!!
        val bobSecrets = idBob.getVaultSecrets()!!
        val bobToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(HexUtils.fromHex(bobEnt.ed25519Pub)))
        val bobSig = HexUtils.toHex(
            CryptoManager.signEd25519(
                bobSecrets.ed25519Priv,
                CryptoManager.buildDirectoryRegisterPayload(bobToken, "bob_step9", bobEnt.x25519Pub),
            )
        )

        val observedSinceValues = ArrayList<String>()
        val registerRespJson = JSONObject().put(
            "entry",
            JSONObject()
                .put("uid", aliceEnt.uid)
                .put("serverRoutingToken", HexUtils.toHex(CryptoManager.deriveServerRoutingToken(HexUtils.fromHex(aliceEnt.ed25519Pub))))
                .put("handle", "alice_step9")
                .put("displayName", "Alice")
                .put("ed25519Pub", aliceEnt.ed25519Pub)
                .put("x25519Pub", aliceEnt.x25519Pub)
                .put("sig", "00".repeat(64))
                .put("updatedAt", 1200L)
        ).toString().toByteArray(Charsets.UTF_8)

        val syncFirstBytes = JSONObject()
            .put(
                "entries",
                JSONArray().put(
                    JSONObject()
                        .put("uid", bobEnt.uid)
                        .put("serverRoutingToken", bobToken)
                        .put("handle", "bob_step9")
                        .put("displayName", "Bob Step9")
                        .put("ed25519Pub", bobEnt.ed25519Pub)
                        .put("x25519Pub", bobEnt.x25519Pub)
                        .put("sig", bobSig)
                        .put("updatedAt", 2_500L)
                )
            )
            .put("syncedAt", 3_000L)
            .toString()
            .toByteArray(Charsets.UTF_8)
        val syncSecondBytes = JSONObject()
            .put("entries", JSONArray())
            .put("syncedAt", 3_200L)
            .toString()
            .toByteArray(Charsets.UTF_8)

        val serverSocket = ServerSocket(0)
        val serverThread = thread(isDaemon = true) {
            runCatching {
                repeat(4) {
                    val sock = runCatching { serverSocket.accept() }.getOrNull() ?: return@runCatching
                    sock.use {
                        val reader = it.getInputStream().bufferedReader(Charsets.UTF_8)
                        val reqLine = reader.readLine() ?: return@use
                        var contentLen = 0
                        while (true) {
                            val line = reader.readLine() ?: break
                            if (line.startsWith("Content-Length:", ignoreCase = true)) {
                                contentLen = line.substringAfter(":").trim().toIntOrNull() ?: 0
                            }
                            if (line.isEmpty()) break
                        }
                        if (contentLen > 0) {
                            val chars = CharArray(contentLen)
                            reader.read(chars)
                        }
                        val body = when {
                            reqLine.contains("/directory/register") -> registerRespJson
                            reqLine.contains("/directory/sync") -> {
                                val sincePart = reqLine.substringAfter("since=").substringBefore("&").substringBefore(" ")
                                observedSinceValues.add(sincePart)
                                if (observedSinceValues.size == 1) syncFirstBytes else syncSecondBytes
                            }
                            else -> "{}".toByteArray(Charsets.UTF_8)
                        }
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
            val bridgeRepo = BridgeRepository(dbAlice.bridgeConfigDao())
            bridgeRepo.saveServerUrl("http://127.0.0.1:${serverSocket.localPort}").getOrThrow()
            val meshRepo = MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao())
            val dirRepo = DirectoryRepository(CloudRelayClient(idAlice), bridgeRepo, idAlice, dbAlice.contactDao())
            val s7 = ViewModelProvider(vmStore, object : ViewModelProvider.Factory {
                @Suppress("UNCHECKED_CAST")
                override fun <T : ViewModel> create(modelClass: Class<T>): T =
                    S7ViewModel(idAlice, bridgeRepo, meshRepo, dirRepo) as T
            })["s7", S7ViewModel::class.java]

            // 1) Online @handle registration updates local Room IdentityEntity.handle immediately
            s7.registerHandleOnline("alice_step9")
            kotlinx.coroutines.withContext(Dispatchers.Default) {
                withTimeout(5_000L) {
                    while (idAlice.getIdentity()?.handle != "alice_step9") delay(10L)
                }
            }
            assertEquals("alice_step9", idAlice.getIdentity()?.handle)

            // 2) First sync sends since=0 and saves cursor = 3000; second sync sends since=3000; forceFullSync sends since=0
            s7.triggerPreTripOfflineSync(forceFullSync = false)
            kotlinx.coroutines.withContext(Dispatchers.Default) {
                withTimeout(5_000L) {
                    while (s7.isPreTripSyncing.value || bridgeRepo.getConfig().lastDirSyncSec < 3_000L) delay(10L)
                }
            }
            assertEquals(3_000L, bridgeRepo.getConfig().lastDirSyncSec)

            s7.triggerPreTripOfflineSync(forceFullSync = false)
            kotlinx.coroutines.withContext(Dispatchers.Default) {
                withTimeout(5_000L) {
                    while (s7.isPreTripSyncing.value || observedSinceValues.size < 2) delay(10L)
                }
            }

            s7.triggerPreTripOfflineSync(forceFullSync = true)
            kotlinx.coroutines.withContext(Dispatchers.Default) {
                withTimeout(5_000L) {
                    while (s7.isPreTripSyncing.value || observedSinceValues.size < 3) delay(10L)
                }
            }

            assertEquals(listOf("0", "3000", "0"), observedSinceValues)
        } finally {
            runCatching { serverSocket.close() }
            serverThread.join(1000L)
        }
    }

    @Test
    fun `Room MIGRATION_4_5 preserves bridge_config row and adds last_dir_sync_sec column`() {
        val dbFile = File(ctx.cacheDir, "migration_4_5_test.db").also { it.delete() }
        val openHelper = FrameworkSQLiteOpenHelperFactory().create(
            androidx.sqlite.db.SupportSQLiteOpenHelper.Configuration.builder(ctx)
                .name(dbFile.absolutePath)
                .callback(object : androidx.sqlite.db.SupportSQLiteOpenHelper.Callback(4) {
                    override fun onCreate(db: androidx.sqlite.db.SupportSQLiteDatabase) {
                        db.execSQL(
                            """
                            CREATE TABLE IF NOT EXISTS `bridge_config` (
                                `singleton_id` INTEGER NOT NULL,
                                `bridge_mode` TEXT NOT NULL,
                                `daily_cap_mb` INTEGER NOT NULL,
                                `unlimited_on_wifi` INTEGER NOT NULL,
                                `battery_floor_pct` INTEGER NOT NULL,
                                `coded_phy_enabled` INTEGER NOT NULL,
                                `wifi_direct_auto` INTEGER NOT NULL,
                                `tag_window_sec` INTEGER NOT NULL,
                                `onboarding_done` INTEGER NOT NULL,
                                `helped_deliver_count` INTEGER NOT NULL,
                                `cellular_bytes_today` INTEGER NOT NULL,
                                `quota_day_epoch` INTEGER NOT NULL,
                                `server_url` TEXT NOT NULL,
                                PRIMARY KEY(`singleton_id`)
                            )
                            """.trimIndent()
                        )
                        db.execSQL(
                            "INSERT INTO `bridge_config` VALUES (1, 'FULL', 100, 1, 20, 1, 1, 3600, 1, 12, 512, 99, 'https://relay.mrgram.org')"
                        )
                    }

                    override fun onUpgrade(db: androidx.sqlite.db.SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) {}
                })
                .build()
        )
        val rawDb = openHelper.writableDatabase
        MrGramDatabase.MIGRATION_4_5.migrate(rawDb)
        rawDb.query("SELECT bridge_mode, server_url, last_dir_sync_sec FROM bridge_config WHERE singleton_id = 1").use { c ->
            assertTrue(c.moveToFirst())
            assertEquals("FULL", c.getString(0))
            assertEquals("https://relay.mrgram.org", c.getString(1))
            assertEquals(0L, c.getLong(2))
        }
        rawDb.close()
        dbFile.delete()
    }

    @Test
    fun `S9_1 duplicate Air-Gap QR returns AlreadyCarried with zero fake neighbor routes and rejects hijacked register handle`() = runTest(testDispatcher) {
        val idAlice = IdentityRepository(dbAlice.identityDao(), FakeVault()).apply {
            createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x11 }), nowEpochSec = 100L)
        }
        val idCourier = IdentityRepository(dbCourier.identityDao(), FakeVault()).apply {
            createIdentity("Courier", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x22 }), nowEpochSec = 100L)
        }
        val idBob = IdentityRepository(dbBob.identityDao(), FakeVault()).apply {
            createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { 0x33 }), nowEpochSec = 100L)
        }

        val noopCtrl = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val engineAlice = DirectMessageEngine(dbAlice.identityDao(), dbAlice.contactDao(), dbAlice.messageDao(), dbAlice.seenPacketDao(), dbAlice.neighborRouteDao())
        val engineCourier = DirectMessageEngine(dbCourier.identityDao(), dbCourier.contactDao(), dbCourier.messageDao(), dbCourier.seenPacketDao(), dbCourier.neighborRouteDao())
        val meshAlice = MeshRepository(dbAlice.neighborRouteDao(), dbAlice.gatewayDao(), dbAlice.dtnOutboxDao())
        val meshCourier = MeshRepository(dbCourier.neighborRouteDao(), dbCourier.gatewayDao(), dbCourier.dtnOutboxDao())
        val dtnCourier = DtnSyncLoop(dbCourier.dtnOutboxDao())

        val chatAlice = ChatRepository(dbAlice.contactDao(), dbAlice.messageDao(), idAlice, engineAlice, noopCtrl, meshAlice)
        val chatCourier = ChatRepository(dbCourier.contactDao(), dbCourier.messageDao(), idCourier, engineCourier, noopCtrl, meshCourier, null, null, null, dtnCourier)

        val bobContact = (chatAlice.pairFromQrUri(idBob.buildSignedQrUri(), 100L) as QrPairResult.Success).contact
        val msgId = chatAlice.sendDirectText(bobContact.userId, "Air-Gap route safety check")
        val qrUri = chatAlice.exportAirGapQrUri(msgId).getOrThrow()

        // First courier scan parks bundle; immediate camera frame rescan returns AlreadyCarried (not error!)
        val firstRes = chatCourier.ingestAirGapPacketUri(qrUri)
        assertTrue(firstRes is AirGapIngestResult.ParkedForRelay)
        val secondRes = chatCourier.ingestAirGapPacketUri(qrUri)
        assertTrue("Rescanning valid carried QR must return AlreadyCarried ($secondRes)", secondRes is AirGapIngestResult.AlreadyCarried)

        // Neighbor routes on courier must never contain a bogus AIR_GAP_QR MAC address
        val courierRoutes = dbCourier.neighborRouteDao().observeAll().first()
        assertFalse(courierRoutes.any { it.nextHopPeerId == DirectMessageEngine.AIR_GAP_PEER_ADDRESS })

        // Hijacked server response substituting another handle must be rejected without modifying IdentityEntity
        val aliceEnt = idAlice.getIdentity()!!
        val hijackedBody = JSONObject().put(
            "entry",
            JSONObject()
                .put("uid", aliceEnt.uid)
                .put("serverRoutingToken", HexUtils.toHex(CryptoManager.deriveServerRoutingToken(HexUtils.fromHex(aliceEnt.ed25519Pub))))
                .put("handle", "admin_hijacked")
                .put("displayName", "Alice")
                .put("ed25519Pub", aliceEnt.ed25519Pub)
                .put("x25519Pub", aliceEnt.x25519Pub)
                .put("sig", "00".repeat(64))
        ).toString().toByteArray(Charsets.UTF_8)

        val sockSrv = ServerSocket(0)
        val srvThread = thread(isDaemon = true) {
            runCatching {
                sockSrv.accept().use { sock ->
                    val reader = sock.getInputStream().bufferedReader(Charsets.UTF_8)
                    var len = 0
                    while (true) {
                        val line = reader.readLine() ?: break
                        if (line.startsWith("Content-Length:", ignoreCase = true)) len = line.substringAfter(":").trim().toIntOrNull() ?: 0
                        if (line.isEmpty()) break
                    }
                    if (len > 0) reader.read(CharArray(len))
                    val hdr = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: ${hijackedBody.size}\r\nConnection: close\r\n\r\n"
                    sock.getOutputStream().use { out ->
                        out.write(hdr.toByteArray(Charsets.US_ASCII))
                        out.write(hijackedBody)
                        out.flush()
                    }
                }
            }
        }
        try {
            val bridgeAlice = BridgeRepository(dbAlice.bridgeConfigDao())
            bridgeAlice.saveServerUrl("http://127.0.0.1:${sockSrv.localPort}").getOrThrow()
            val dirAlice = DirectoryRepository(CloudRelayClient(idAlice), bridgeAlice, idAlice, dbAlice.contactDao())
            val hijackRes = dirAlice.registerMyHandle("alice_intended")
            assertTrue("Mismatched handle from compromised relay must fail", hijackRes.isFailure)
            assertEquals(null, idAlice.getIdentity()?.handle)
        } finally {
            runCatching { sockSrv.close() }
            srvThread.join(1000L)
        }
    }
}
