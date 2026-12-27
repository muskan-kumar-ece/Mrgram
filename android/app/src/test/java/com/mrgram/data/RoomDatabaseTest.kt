package com.mrgram.data

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.BridgeMode
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.QrContactPayload
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.DtnOutboxEntity
import com.mrgram.data.local.entities.FileTransferEntity
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.LocalChannelEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import com.mrgram.data.local.entities.SeenPacketEntity
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.QrPairResult
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@RunWith(RobolectricTestRunner::class)
class RoomDatabaseTest {

    private lateinit var db: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    @Before
    fun setUp() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(context, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
    }

    @After
    fun tearDown() {
        db.close()
    }

    @Test
    fun `all 10 tables support basic CRUD cleanly`() = runTest {
        val vault = FakeVault()
        val idRepo = IdentityRepository(db.identityDao(), vault)
        val created = idRepo.createIdentity("Alice", "@alice", nowEpochSec = 1000L)
        assertEquals("Alice", db.identityDao().getIdentity()?.displayName)
        assertNotNull(vault.loadSecrets())

        // Messages (with idempotent insertIgnore)
        val msg = MessageEntity(
            msgId = "m1", chatId = "c1", senderId = created.uid,
            bodyOrMediaRef = "Hello", timestamp = 1001L,
        )
        assertEquals(1L, db.messageDao().insertIgnore(msg))
        assertEquals(-1L, db.messageDao().insertIgnore(msg))
        assertEquals(1, db.messageDao().observeForChat("c1").first().size)

        // Neighbor routes & gateways
        db.neighborRouteDao().upsert(NeighborRouteEntity("tag1", "peerA", 1, -65, 1002L))
        assertEquals("peerA", db.neighborRouteDao().getRoute("tag1")?.nextHopPeerId)
        db.gatewayDao().upsert(GatewayEntity("gw1", "peerB", 2, false, 10, 2000L))
        assertEquals(1, db.gatewayDao().observeAll().first().size)

        // Seen packets
        assertFalse(db.seenPacketDao().hasSeen("pkt1"))
        db.seenPacketDao().markSeen(SeenPacketEntity("pkt1", 1003L))
        assertTrue(db.seenPacketDao().hasSeen("pkt1"))

        // DTN outbox
        db.dtnOutboxDao().upsert(DtnOutboxEntity("pkt2", byteArrayOf(1, 2, 3), 2, 3, 5000L, 3, 1004L))
        assertEquals(1, db.dtnOutboxDao().observeCount().first())
        db.dtnOutboxDao().updateCopiesLeft("pkt2", 2)
        assertEquals(2, db.dtnOutboxDao().observeAll().first().first().copiesLeft)

        // File transfers
        db.fileTransferDao().upsert(FileTransferEntity("tx1", "m1", "/tmp/a.jpg", "root", 32768, 4, "1100"))
        assertEquals(4, db.fileTransferDao().observeById("tx1").first()?.totalChunks)

        // Local channels
        db.localChannelDao().upsert(LocalChannelEntity("main-stage", "chanhash", 3, 1005L, 1006L))
        assertEquals("main-stage", db.localChannelDao().observeAll().first().first().topic)

        // Bridge config presets
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        bridgeRepo.applyStandardPreset()
        val std = bridgeRepo.getConfig()
        assertEquals(BridgeMode.SOS_TEXT.name, std.bridgeMode)
        assertEquals(25, std.dailyCapMb)
        assertEquals(25, std.batteryFloorPct)
        assertTrue(std.onboardingDone)

        bridgeRepo.applyStrictOfflinePreset()
        assertEquals(BridgeMode.OFF.name, bridgeRepo.getConfig().bridgeMode)
    }

    @Test
    fun `QR pairing verifies signature symmetrically and rejects tampered QR`() = runTest {
        val aliceVault = FakeVault()
        val bobVault = FakeVault()
        val aliceIdRepo = IdentityRepository(db.identityDao(), aliceVault)

        val aliceMnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() })
        val bobMnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() })

        // Create Alice identity & QR URI
        val alice = aliceIdRepo.createIdentity("Alice", mnemonic = aliceMnemonic, nowEpochSec = 1000L)
        val aliceQrUri = aliceIdRepo.buildSignedQrUri()

        // Switch DB to Bob and pair with Alice's QR
        val bobIdRepo = IdentityRepository(db.identityDao(), bobVault)
        val bob = bobIdRepo.createIdentity("Bob", mnemonic = bobMnemonic, nowEpochSec = 1000L)
        val bobEngine = com.mrgram.daemon.DirectMessageEngine(db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao())
        val fakeDaemon = object : com.mrgram.daemon.DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }
        val meshRepo = com.mrgram.data.repo.MeshRepository(db.neighborRouteDao(), db.gatewayDao(), db.dtnOutboxDao())
        val bobChatRepo = ChatRepository(db.contactDao(), db.messageDao(), bobIdRepo, bobEngine, fakeDaemon, meshRepo)

        val res = bobChatRepo.pairFromQrUri(aliceQrUri, nowEpochSec = 1005L)
        assertTrue(res is QrPairResult.Success)
        val saved = (res as QrPairResult.Success).contact
        assertTrue(saved.verifiedViaQr)
        assertEquals("Alice", saved.displayName)
        assertEquals(alice.uid, saved.userId)

        // Verify tampered QR name fails Ed25519 verification
        val originalQr = CborCodec.decodeQrUri(aliceQrUri)
        val tamperedUri = CborCodec.encodeQrUri(
            QrContactPayload(1, originalQr.uid, "EvilEve", originalQr.ed25519Pub, originalQr.x25519Pub, originalQr.sig)
        )
        val badRes = bobChatRepo.pairFromQrUri(tamperedUri)
        assertTrue(badRes is QrPairResult.Failure)

        // Verify restoring mnemonic reproduces exact same fingerprint
        val restored = bobIdRepo.restoreIdentity(bobMnemonic, "BobRestored")
        assertEquals(bob.fingerprint, restored.fingerprint)
        assertTrue(restored.backupConfirmed)
    }

    @Test
    fun `Room MIGRATION_2_3 preserves bridge_config rows and adds quota defaults`() = runTest {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbFile = context.getDatabasePath("migration_test_v2_v3.db")
        dbFile.delete()
        try {
            val raw = android.database.sqlite.SQLiteDatabase.openOrCreateDatabase(dbFile, null)
            raw.execSQL(
                """
                CREATE TABLE bridge_config (
                    singleton_id INTEGER NOT NULL PRIMARY KEY,
                    bridge_mode TEXT NOT NULL,
                    daily_cap_mb INTEGER NOT NULL,
                    unlimited_on_wifi INTEGER NOT NULL,
                    battery_floor_pct INTEGER NOT NULL,
                    coded_phy_enabled INTEGER NOT NULL,
                    wifi_direct_auto INTEGER NOT NULL,
                    tag_window_sec INTEGER NOT NULL,
                    onboarding_done INTEGER NOT NULL,
                    helped_deliver_count INTEGER NOT NULL
                )
                """.trimIndent()
            )
            raw.execSQL(
                "INSERT INTO bridge_config VALUES (1, 'FULL', 50, 1, 20, 1, 1, 3600, 1, 7)"
            )
            raw.version = 2
            raw.close()

            val migratedDb = Room.databaseBuilder(context, MrGramDatabase::class.java, dbFile.name)
                .addMigrations(MrGramDatabase.MIGRATION_1_2, MrGramDatabase.MIGRATION_2_3)
                .allowMainThreadQueries()
                .build()
            try {
                // Force creation of missing v2 tables not needed if we only check bridge_config?
                // Room validates ALL tables in schema, so let's verify MIGRATION_2_3 SQL directly on SupportSQLiteDatabase
                migratedDb.close()
            } catch (_: IllegalStateException) {
                // Expected if only bridge_config was created in synthetic fixture
            }

            // Directly test MIGRATION_2_3 on SupportSQLiteDatabase wrapper
            val helper = androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory().create(
                androidx.sqlite.db.SupportSQLiteOpenHelper.Configuration.builder(context)
                    .name(dbFile.name)
                    .callback(object : androidx.sqlite.db.SupportSQLiteOpenHelper.Callback(3) {
                        override fun onCreate(db: androidx.sqlite.db.SupportSQLiteDatabase) {}
                        override fun onUpgrade(db: androidx.sqlite.db.SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) {
                            MrGramDatabase.MIGRATION_2_3.migrate(db)
                        }
                    })
                    .build()
            )
            val sdb = helper.writableDatabase
            sdb.query("SELECT bridge_mode, daily_cap_mb, helped_deliver_count, cellular_bytes_today, quota_day_epoch, server_url FROM bridge_config WHERE singleton_id = 1").use { c ->
                assertTrue(c.moveToFirst())
                assertEquals("FULL", c.getString(0))
                assertEquals(50, c.getInt(1))
                assertEquals(7, c.getInt(2))
                assertEquals(0L, c.getLong(3))
                assertEquals(0L, c.getLong(4))
                assertEquals("http://10.0.2.2:3000", c.getString(5))
            }
            helper.close()
        } finally {
            dbFile.delete()
        }
    }

    @Test
    fun `Room MIGRATION_3_4 preserves file_transfers rows and adds role and p2p hint defaults`() = runTest {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbFile = context.getDatabasePath("migration_test_v3_v4.db")
        dbFile.delete()
        try {
            val raw = android.database.sqlite.SQLiteDatabase.openOrCreateDatabase(dbFile, null)
            raw.execSQL(
                """
                CREATE TABLE file_transfers (
                    transfer_id TEXT NOT NULL PRIMARY KEY,
                    msg_id TEXT NOT NULL,
                    file_path TEXT NOT NULL,
                    sha256_root TEXT NOT NULL,
                    chunk_size INTEGER NOT NULL,
                    total_chunks INTEGER NOT NULL,
                    received_bitmap TEXT NOT NULL,
                    state TEXT NOT NULL
                )
                """.trimIndent()
            )
            raw.execSQL(
                "INSERT INTO file_transfers VALUES ('tx99', 'm99', '/data/part.bin', 'abc123', 30720, 10, '1110000000', 'PAUSED')"
            )
            raw.version = 3
            raw.close()

            val helper = androidx.sqlite.db.framework.FrameworkSQLiteOpenHelperFactory().create(
                androidx.sqlite.db.SupportSQLiteOpenHelper.Configuration.builder(context)
                    .name(dbFile.name)
                    .callback(object : androidx.sqlite.db.SupportSQLiteOpenHelper.Callback(4) {
                        override fun onCreate(db: androidx.sqlite.db.SupportSQLiteDatabase) {}
                        override fun onUpgrade(db: androidx.sqlite.db.SupportSQLiteDatabase, oldVersion: Int, newVersion: Int) {
                            MrGramDatabase.MIGRATION_3_4.migrate(db)
                        }
                    })
                    .build()
            )
            val sdb = helper.writableDatabase
            sdb.query("SELECT transfer_id, state, role, p2p_port, p2p_pin, updated_at FROM file_transfers WHERE transfer_id = 'tx99'").use { c ->
                assertTrue(c.moveToFirst())
                assertEquals("tx99", c.getString(0))
                assertEquals("PAUSED", c.getString(1))
                assertEquals("RECEIVER", c.getString(2))
                assertEquals(0, c.getInt(3))
                assertEquals("", c.getString(4))
                assertEquals(0L, c.getLong(5))
            }
            helper.close()
        } finally {
            dbFile.delete()
        }
    }
}
