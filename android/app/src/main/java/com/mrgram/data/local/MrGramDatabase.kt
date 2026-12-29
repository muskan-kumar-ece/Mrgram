package com.mrgram.data.local

import androidx.room.Database
import androidx.room.RoomDatabase
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase
import com.mrgram.data.local.dao.BridgeConfigDao
import com.mrgram.data.local.dao.ContactDao
import com.mrgram.data.local.dao.DtnOutboxDao
import com.mrgram.data.local.dao.FileTransferDao
import com.mrgram.data.local.dao.GatewayDao
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.dao.LocalChannelDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.dao.NeighborRouteDao
import com.mrgram.data.local.dao.SeenPacketDao
import com.mrgram.data.local.dao.SosFlareDao
import com.mrgram.data.local.entities.BridgeConfigEntity
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.local.entities.DtnOutboxEntity
import com.mrgram.data.local.entities.FileTransferEntity
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.IdentityEntity
import com.mrgram.data.local.entities.LocalChannelEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import com.mrgram.data.local.entities.SeenPacketEntity
import com.mrgram.data.local.entities.SosFlareEntity

@Database(
    entities = [
        IdentityEntity::class,
        ContactEntity::class,
        MessageEntity::class,
        NeighborRouteEntity::class,
        GatewayEntity::class,
        SeenPacketEntity::class,
        DtnOutboxEntity::class,
        FileTransferEntity::class,
        LocalChannelEntity::class,
        BridgeConfigEntity::class,
        SosFlareEntity::class,
    ],
    version = 5,
    exportSchema = true,
)
abstract class MrGramDatabase : RoomDatabase() {
    abstract fun identityDao(): IdentityDao
    abstract fun contactDao(): ContactDao
    abstract fun messageDao(): MessageDao
    abstract fun neighborRouteDao(): NeighborRouteDao
    abstract fun gatewayDao(): GatewayDao
    abstract fun seenPacketDao(): SeenPacketDao
    abstract fun dtnOutboxDao(): DtnOutboxDao
    abstract fun fileTransferDao(): FileTransferDao
    abstract fun localChannelDao(): LocalChannelDao
    abstract fun bridgeConfigDao(): BridgeConfigDao
    abstract fun sosFlareDao(): SosFlareDao

    companion object {
        const val DB_NAME = "mrgram.db"

        val MIGRATION_1_2 = object : Migration(1, 2) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL(
                    """
                    CREATE TABLE IF NOT EXISTS `sos_flares` (
                        `msg_id` TEXT NOT NULL,
                        `sender_uid` TEXT NOT NULL,
                        `sender_name` TEXT NOT NULL,
                        `condition` TEXT NOT NULL,
                        `latitude` REAL,
                        `longitude` REAL,
                        `battery_pct` INTEGER NOT NULL,
                        `min_hops` INTEGER NOT NULL,
                        `timestamp` INTEGER NOT NULL,
                        `expires_at` INTEGER NOT NULL,
                        `unread` INTEGER NOT NULL,
                        `is_mine` INTEGER NOT NULL,
                        PRIMARY KEY(`msg_id`)
                    )
                    """.trimIndent()
                )
                db.execSQL("CREATE INDEX IF NOT EXISTS `index_sos_flares_timestamp` ON `sos_flares` (`timestamp`)")
            }
        }

        val MIGRATION_2_3 = object : Migration(2, 3) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE `bridge_config` ADD COLUMN `cellular_bytes_today` INTEGER NOT NULL DEFAULT 0")
                db.execSQL("ALTER TABLE `bridge_config` ADD COLUMN `quota_day_epoch` INTEGER NOT NULL DEFAULT 0")
                db.execSQL("ALTER TABLE `bridge_config` ADD COLUMN `server_url` TEXT NOT NULL DEFAULT 'http://10.0.2.2:3000'")
            }
        }

        val MIGRATION_3_4 = object : Migration(3, 4) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE `file_transfers` ADD COLUMN `role` TEXT NOT NULL DEFAULT 'RECEIVER'")
                db.execSQL("ALTER TABLE `file_transfers` ADD COLUMN `p2p_port` INTEGER NOT NULL DEFAULT 0")
                db.execSQL("ALTER TABLE `file_transfers` ADD COLUMN `p2p_pin` TEXT NOT NULL DEFAULT ''")
                db.execSQL("ALTER TABLE `file_transfers` ADD COLUMN `updated_at` INTEGER NOT NULL DEFAULT 0")
            }
        }

        val MIGRATION_4_5 = object : Migration(4, 5) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE `bridge_config` ADD COLUMN `last_dir_sync_sec` INTEGER NOT NULL DEFAULT 0")
            }
        }
    }
}
