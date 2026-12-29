package com.mrgram.data.local

import android.content.Context
import androidx.room.Room
import com.mrgram.core.crypto.KeystoreVault
import com.mrgram.core.crypto.SecretVault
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
import dagger.Binds
import dagger.Module
import dagger.Provides
import dagger.hilt.InstallIn
import dagger.hilt.android.qualifiers.ApplicationContext
import dagger.hilt.components.SingletonComponent
import javax.inject.Singleton

@Module
@InstallIn(SingletonComponent::class)
object DatabaseModule {
    @Provides
    @Singleton
    fun provideDatabase(@ApplicationContext context: Context): MrGramDatabase =
        Room.databaseBuilder(context, MrGramDatabase::class.java, MrGramDatabase.DB_NAME)
            .addMigrations(
                MrGramDatabase.MIGRATION_1_2,
                MrGramDatabase.MIGRATION_2_3,
                MrGramDatabase.MIGRATION_3_4,
                MrGramDatabase.MIGRATION_4_5,
            )
            .build()

    @Provides fun provideIdentityDao(db: MrGramDatabase): IdentityDao = db.identityDao()
    @Provides fun provideContactDao(db: MrGramDatabase): ContactDao = db.contactDao()
    @Provides fun provideMessageDao(db: MrGramDatabase): MessageDao = db.messageDao()
    @Provides fun provideNeighborRouteDao(db: MrGramDatabase): NeighborRouteDao = db.neighborRouteDao()
    @Provides fun provideGatewayDao(db: MrGramDatabase): GatewayDao = db.gatewayDao()
    @Provides fun provideSeenPacketDao(db: MrGramDatabase): SeenPacketDao = db.seenPacketDao()
    @Provides fun provideDtnOutboxDao(db: MrGramDatabase): DtnOutboxDao = db.dtnOutboxDao()
    @Provides fun provideFileTransferDao(db: MrGramDatabase): FileTransferDao = db.fileTransferDao()
    @Provides fun provideLocalChannelDao(db: MrGramDatabase): LocalChannelDao = db.localChannelDao()
    @Provides fun provideBridgeConfigDao(db: MrGramDatabase): BridgeConfigDao = db.bridgeConfigDao()
    @Provides fun provideSosFlareDao(db: MrGramDatabase): SosFlareDao = db.sosFlareDao()
}

@Module
@InstallIn(SingletonComponent::class)
abstract class VaultModule {
    @Binds
    @Singleton
    abstract fun bindSecretVault(impl: KeystoreVault): SecretVault
}
