package com.mrgram.ui

import android.content.Context
import androidx.room.Room
import androidx.room.RoomDatabase
import androidx.sqlite.db.SupportSQLiteDatabase
import androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.OutboundFrame
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.SosFlareEntity
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.SosRepository
import com.mrgram.ui.screens.S10ViewModel
import com.mrgram.ui.screens.S4ViewModel
import com.mrgram.ui.screens.S5ViewModel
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
class Step3ViewModelsTest {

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
    fun `Room MIGRATION_1_2 creates sos_flares table without wiping existing v1 data`() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbFile = context.getDatabasePath("migration_test_v1_v2.db")
        dbFile.delete()

        // Create a v1 database manually matching v1 schema
        val config = androidx.sqlite.db.SupportSQLiteOpenHelper.Configuration.builder(context)
            .name(dbFile.absolutePath)
            .callback(object : androidx.sqlite.db.SupportSQLiteOpenHelper.Callback(1) {
                override fun onCreate(db: SupportSQLiteDatabase) {
                    db.execSQL("CREATE TABLE IF NOT EXISTS `identity` (`singleton_id` INTEGER NOT NULL, `uid` TEXT NOT NULL, `display_name` TEXT NOT NULL, `handle` TEXT, `ed25519_pub` TEXT NOT NULL, `x25519_pub` TEXT NOT NULL, `fingerprint` TEXT NOT NULL, `created_at` INTEGER NOT NULL, `backup_confirmed` INTEGER NOT NULL, PRIMARY KEY(`singleton_id`))")
                    db.execSQL("INSERT INTO `identity` VALUES (1, 'uid123', 'Aarav', NULL, 'ed', 'x', 'fp', 1000, 1)")
                }
                override fun onUpgrade(db: SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) {}
            })
            .build()
        val helper = FrameworkSQLiteOpenHelperFactory().create(config)
        val rawDb = helper.writableDatabase
        MrGramDatabase.MIGRATION_1_2.migrate(rawDb)

        // Verify v1 identity survived and sos_flares exists
        rawDb.query("SELECT display_name FROM identity WHERE singleton_id = 1").use { c ->
            assertTrue(c.moveToFirst())
            assertEquals("Aarav", c.getString(0))
        }
        rawDb.execSQL("INSERT INTO `sos_flares` VALUES ('m1', 'u1', 'Bob', 'Medical', NULL, NULL, 55, 1, 1000, 9999, 1, 0)")
        rawDb.query("SELECT condition FROM sos_flares WHERE msg_id = 'm1'").use { c ->
            assertTrue(c.moveToFirst())
            assertEquals("Medical", c.getString(0))
        }
        rawDb.close()
        dbFile.delete()
    }

    @Test
    fun `S5ViewModel joins #main-stage with hop radius and computes BLAKE3 channel tag`() = runTest(testDispatcher) {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }))
        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao())
        val daemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val channelRepo = ChannelRepository(db.localChannelDao(), db.messageDao(), engine, daemon)
        val vm = S5ViewModel(channelRepo)

        vm.onTopicChange("#Main-Stage!")
        vm.onHopRadiusSelected(3)
        var openedChatId: String? = null
        vm.joinOrCreate { openedChatId = it }

        assertEquals("chan:main-stage", openedChatId)
        val channels = vm.channels.first { it.isNotEmpty() }
        assertEquals("main-stage", channels.first().topic)
        assertEquals(3, channels.first().hopRadius)
    }

    @Test
    fun `S10ViewModel broadcasts Priority-0 flare without GPS and S4 banner clears on acknowledge`() = runTest(testDispatcher) {
        val nowSec = System.currentTimeMillis() / 1000L
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = nowSec)
        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao())
        val enqueued = mutableListOf<OutboundFrame>()
        val daemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun enqueueRoutedFrame(frame: OutboundFrame) { enqueued.add(frame) }
            override fun isRunning() = true
        }
        val telemetry = object : DeviceTelemetryProvider {
            override fun readSnapshot() = DeviceTelemetry(null, null, 38)
        }
        val sosRepo = SosRepository(db.sosFlareDao(), engine, telemetry, daemon)
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, daemon, meshRepo)

        // Incoming peer SOS activates S4 banner
        db.sosFlareDao().insertIgnore(
            SosFlareEntity("inSos", "u2", "Bob", "Lost", null, null, 20, 2, nowSec, nowSec + 3600, unread = true, isMine = false)
        )
        val s4Vm = S4ViewModel(chatRepo, sosRepo)
        assertEquals(1, s4Vm.unreadSosCount.first { it == 1 })

        val s10Vm = S10ViewModel(sosRepo)
        assertEquals("GPS Unavailable", s10Vm.telemetry.value.locationLabel)
        assertEquals("38%", s10Vm.telemetry.value.batteryLabel)

        s10Vm.selectCondition("Trapped")
        s10Vm.broadcastFlare()
        val queued = kotlinx.coroutines.withContext(Dispatchers.Default) {
            var waited = 0
            while (enqueued.isEmpty() && waited < 50) {
                kotlinx.coroutines.delay(50)
                waited++
            }
            enqueued.firstOrNull()
        }
        assertTrue(queued != null)
        assertEquals(0, queued!!.priority)

        s10Vm.acknowledgeAll()
        assertEquals(0, s4Vm.unreadSosCount.first { it == 0 })
    }

    @Test
    fun `S4ViewModel computes Direct BT and K BT hops from neighbor_routes and DeepLinkTarget resolves routes`() = runTest(testDispatcher) {
        val nowSec = System.currentTimeMillis() / 1000L
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        val peerDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries().setQueryExecutor { it.run() }.setTransactionExecutor { it.run() }.build()
        val peerIdRepo = IdentityRepository(peerDb.identityDao(), FakeVault())

        idRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = nowSec)
        val bob = peerIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = nowSec)

        val engine = DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(), db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao())
        val meshRepo = MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val daemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val chatRepo = ChatRepository(db.contactDao(), db.messageDao(), idRepo, engine, daemon, meshRepo)
        val sosRepo = SosRepository(db.sosFlareDao(), engine, object : DeviceTelemetryProvider {
            override fun readSnapshot() = DeviceTelemetry(null, null, 90)
        }, daemon)

        assertTrue(chatRepo.pairFromQrUri(peerIdRepo.buildSignedQrUri(), nowSec) is com.mrgram.data.repo.QrPairResult.Success)
        val contact = db.contactDao().getById(bob.uid)!!
        peerDb.close()

        val tagHex = com.mrgram.core.crypto.HexUtils.toHex(
            com.mrgram.core.crypto.RotatingTagGenerator.deriveDestTag(
                com.mrgram.core.crypto.HexUtils.fromHex(contact.sharedRendezvousSecret),
                nowSec,
            )
        )
        val s4Vm = S4ViewModel(chatRepo, sosRepo)

        // 2-hop learned route -> "2 BT hops"
        db.neighborRouteDao().upsert(com.mrgram.data.local.entities.NeighborRouteEntity(tagHex, "ADDR_B", 2, -72, nowSec))
        assertEquals("2 BT hops", s4Vm.chats.first { it.isNotEmpty() }.first().reachabilityLabel)

        // 1-hop learned route -> "Direct BT"
        db.neighborRouteDao().upsert(com.mrgram.data.local.entities.NeighborRouteEntity(tagHex, "ADDR_BOB", 1, -55, nowSec))
        assertEquals("Direct BT", s4Vm.chats.first { it.firstOrNull()?.reachabilityLabel == "Direct BT" }.first().reachabilityLabel)

        // Deep-link verification
        val sosLink = com.mrgram.ui.navigation.DeepLinkTarget.fromIntentExtras(null, true)
        assertEquals(com.mrgram.ui.navigation.Routes.S10_SOS, com.mrgram.ui.navigation.DeepLinkTarget.toRoute(sosLink!!))
        val chatLink = com.mrgram.ui.navigation.DeepLinkTarget.fromIntentExtras("chan:main-stage", false)
        assertEquals(com.mrgram.ui.navigation.Routes.s8("chan:main-stage"), com.mrgram.ui.navigation.DeepLinkTarget.toRoute(chatLink!!))
    }
}
