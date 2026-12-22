package com.mrgram.data.local

import androidx.room.Database
import androidx.room.RoomDatabase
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
    ],
    version = 1,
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

    companion object {
        const val DB_NAME = "mrgram.db"
    }
}
