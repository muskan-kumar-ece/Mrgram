package com.mrgram.data.local.dao

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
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
import kotlinx.coroutines.flow.Flow

@Dao
interface IdentityDao {
    @Query("SELECT * FROM identity WHERE singleton_id = 1 LIMIT 1")
    fun observeIdentity(): Flow<IdentityEntity?>

    @Query("SELECT * FROM identity WHERE singleton_id = 1 LIMIT 1")
    suspend fun getIdentity(): IdentityEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(identity: IdentityEntity)

    @Query("UPDATE identity SET backup_confirmed = :confirmed WHERE singleton_id = 1")
    suspend fun setBackupConfirmed(confirmed: Boolean)

    @Query("UPDATE identity SET handle = :handle WHERE singleton_id = 1")
    suspend fun updateHandle(handle: String)

    @Query("DELETE FROM identity")
    suspend fun clear()
}

@Dao
interface ContactDao {
    @Query("SELECT * FROM contacts ORDER BY display_name ASC")
    fun observeAll(): Flow<List<ContactEntity>>

    @Query("SELECT * FROM contacts ORDER BY display_name ASC")
    suspend fun getAllSnapshot(): List<ContactEntity>

    @Query("SELECT * FROM contacts WHERE user_id = :userId LIMIT 1")
    fun observeById(userId: String): Flow<ContactEntity?>

    @Query("SELECT * FROM contacts WHERE user_id = :userId LIMIT 1")
    suspend fun getById(userId: String): ContactEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(contact: ContactEntity)

    @Query("DELETE FROM contacts WHERE user_id = :userId")
    suspend fun delete(userId: String)
}

@Dao
interface MessageDao {
    @Query("SELECT * FROM messages WHERE chat_id = :chatId ORDER BY timestamp ASC")
    fun observeForChat(chatId: String): Flow<List<MessageEntity>>

    @Query("SELECT * FROM messages WHERE is_channel = 0 ORDER BY timestamp DESC")
    fun observeAllDirectDesc(): Flow<List<MessageEntity>>

    @Query("SELECT * FROM messages WHERE is_channel = 1 ORDER BY timestamp DESC")
    fun observeAllChannelDesc(): Flow<List<MessageEntity>>

    @Query("SELECT * FROM messages WHERE status IN ('QUEUED', 'RELAYED', 'AT_BRIDGE') AND is_channel = 0 AND sender_id = :myUid ORDER BY timestamp ASC")
    suspend fun getPendingOutbound(myUid: String): List<MessageEntity>

    @Query("SELECT * FROM messages WHERE msg_id = :msgId LIMIT 1")
    fun observeById(msgId: String): Flow<MessageEntity?>

    @Query("SELECT * FROM messages WHERE msg_id = :msgId LIMIT 1")
    suspend fun getById(msgId: String): MessageEntity?

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertIgnore(message: MessageEntity): Long

    @Query("UPDATE messages SET status = :status, route_trace = :routeTrace WHERE msg_id = :msgId")
    suspend fun updateStatus(msgId: String, status: String, routeTrace: String)

    @Query("UPDATE messages SET body_or_media_ref = :bodyOrMediaRef, status = :status, route_trace = :routeTrace WHERE msg_id = :msgId")
    suspend fun updateBodyAndStatus(msgId: String, bodyOrMediaRef: String, status: String, routeTrace: String)

    @Query("UPDATE messages SET unread = 0 WHERE chat_id = :chatId AND unread = 1")
    suspend fun markChatRead(chatId: String)
}

@Dao
interface NeighborRouteDao {
    @Query("SELECT * FROM neighbor_routes ORDER BY hop_count ASC, rssi DESC")
    fun observeAll(): Flow<List<NeighborRouteEntity>>

    @Query("SELECT * FROM neighbor_routes WHERE dest_tag = :destTag LIMIT 1")
    suspend fun getRoute(destTag: String): NeighborRouteEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(route: NeighborRouteEntity)

    @Query("DELETE FROM neighbor_routes WHERE last_seen_at < :cutoffSec")
    suspend fun pruneOlderThan(cutoffSec: Long)
}

@Dao
interface GatewayDao {
    @Query("SELECT * FROM gateway_table ORDER BY hop_count ASC, congestion_score ASC")
    fun observeAll(): Flow<List<GatewayEntity>>

    @Query("SELECT * FROM gateway_table WHERE expires_at > :nowSec ORDER BY hop_count ASC, congestion_score ASC LIMIT 1")
    suspend fun getBestGateway(nowSec: Long): GatewayEntity?

    @Query("SELECT * FROM gateway_table WHERE gw_id = :gwId LIMIT 1")
    suspend fun getById(gwId: String): GatewayEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(gateway: GatewayEntity)

    @Query("DELETE FROM gateway_table WHERE expires_at < :nowSec")
    suspend fun pruneExpired(nowSec: Long)

    @Query("DELETE FROM gateway_table")
    suspend fun clearAll()
}

@Dao
interface SeenPacketDao {
    @Query("SELECT EXISTS(SELECT 1 FROM seen_packets WHERE packet_id = :packetId)")
    suspend fun hasSeen(packetId: String): Boolean

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun markSeen(packet: SeenPacketEntity): Long

    @Query("DELETE FROM seen_packets WHERE seen_at < :cutoffSec")
    suspend fun pruneOlderThan(cutoffSec: Long)
}

@Dao
interface DtnOutboxDao {
    @Query("SELECT * FROM dtn_outbox ORDER BY priority ASC, created_at ASC")
    fun observeAll(): Flow<List<DtnOutboxEntity>>

    @Query("SELECT * FROM dtn_outbox ORDER BY priority ASC, created_at ASC")
    suspend fun getAllSnapshot(): List<DtnOutboxEntity>

    @Query("SELECT * FROM dtn_outbox WHERE packet_id = :packetId LIMIT 1")
    suspend fun getById(packetId: String): DtnOutboxEntity?

    @Query("SELECT COUNT(*) FROM dtn_outbox")
    fun observeCount(): Flow<Int>

    @Query("SELECT COALESCE(SUM(byte_size), 0) FROM dtn_outbox")
    suspend fun getTotalBytes(): Long

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(item: DtnOutboxEntity)

    @Query("UPDATE dtn_outbox SET copies_left = :copiesLeft WHERE packet_id = :packetId")
    suspend fun updateCopiesLeft(packetId: String, copiesLeft: Int)

    @Query("DELETE FROM dtn_outbox WHERE packet_id = :packetId")
    suspend fun delete(packetId: String)

    @Query("DELETE FROM dtn_outbox WHERE expires_at <= :nowSec")
    suspend fun pruneExpired(nowSec: Long)

    @Query("DELETE FROM dtn_outbox")
    suspend fun clearAll()
}

@Dao
interface FileTransferDao {
    @Query("SELECT * FROM file_transfers WHERE transfer_id = :transferId LIMIT 1")
    fun observeById(transferId: String): Flow<FileTransferEntity?>

    @Query("SELECT * FROM file_transfers WHERE transfer_id = :transferId LIMIT 1")
    suspend fun getById(transferId: String): FileTransferEntity?

    @Query("SELECT * FROM file_transfers WHERE msg_id = :msgId LIMIT 1")
    fun observeByMsgId(msgId: String): Flow<FileTransferEntity?>

    @Query("SELECT * FROM file_transfers WHERE msg_id = :msgId LIMIT 1")
    suspend fun getByMsgId(msgId: String): FileTransferEntity?

    @Query("SELECT * FROM file_transfers")
    fun observeAll(): Flow<List<FileTransferEntity>>

    @Query("SELECT * FROM file_transfers WHERE role = 'RECEIVER' AND state IN ('OFFERED', 'PENDING', 'TRANSFERRING', 'PAUSED')")
    suspend fun getPendingResumable(): List<FileTransferEntity>

    @Query("SELECT * FROM file_transfers WHERE state IN ('COMPLETED', 'FAILED_HASH') ORDER BY updated_at ASC")
    suspend fun getEvictableTransfers(): List<FileTransferEntity>

    @Query("SELECT file_path FROM file_transfers WHERE state IN ('OFFERED', 'PENDING', 'TRANSFERRING', 'PAUSED') AND file_path != ''")
    suspend fun getActiveFilePaths(): List<String>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(transfer: FileTransferEntity)

    @Query("UPDATE file_transfers SET received_bitmap = :receivedBitmap, state = :state WHERE transfer_id = :transferId")
    suspend fun updateProgress(transferId: String, receivedBitmap: String, state: String)

    @Query("UPDATE file_transfers SET p2p_port = :p2pPort, p2p_pin = :p2pPin, updated_at = :updatedAt WHERE transfer_id = :transferId")
    suspend fun updateP2pHints(transferId: String, p2pPort: Int, p2pPin: String, updatedAt: Long)

    @Query("UPDATE file_transfers SET file_path = '' WHERE transfer_id = :transferId")
    suspend fun clearFilePath(transferId: String)

    @Query("UPDATE file_transfers SET file_path = :filePath, received_bitmap = :receivedBitmap, state = :state WHERE transfer_id = :transferId")
    suspend fun completeTransfer(transferId: String, filePath: String, receivedBitmap: String, state: String)
}

@Dao
interface LocalChannelDao {
    @Query("SELECT * FROM local_channels ORDER BY last_activity_at DESC")
    fun observeAll(): Flow<List<LocalChannelEntity>>

    @Query("SELECT * FROM local_channels WHERE dest_tag = :destTag LIMIT 1")
    suspend fun getByDestTag(destTag: String): LocalChannelEntity?

    @Query("SELECT * FROM local_channels WHERE topic = :topic LIMIT 1")
    suspend fun getByTopic(topic: String): LocalChannelEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(channel: LocalChannelEntity)

    @Query("UPDATE local_channels SET last_activity_at = :lastActivityAt WHERE topic = :topic")
    suspend fun touchActivity(topic: String, lastActivityAt: Long)

    @Query("DELETE FROM local_channels WHERE topic = :topic")
    suspend fun delete(topic: String)
}

@Dao
interface BridgeConfigDao {
    @Query("SELECT * FROM bridge_config WHERE singleton_id = 1 LIMIT 1")
    fun observeConfig(): Flow<BridgeConfigEntity?>

    @Query("SELECT * FROM bridge_config WHERE singleton_id = 1 LIMIT 1")
    suspend fun getConfig(): BridgeConfigEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(config: BridgeConfigEntity)
}

@Dao
interface SosFlareDao {
    @Query("SELECT * FROM sos_flares WHERE expires_at > :nowSec ORDER BY timestamp DESC, min_hops ASC")
    fun observeActive(nowSec: Long): Flow<List<SosFlareEntity>>

    @Query("SELECT COUNT(*) FROM sos_flares WHERE expires_at > :nowSec AND unread = 1 AND is_mine = 0")
    fun observeUnreadIncomingCount(nowSec: Long): Flow<Int>

    @Query("SELECT * FROM sos_flares WHERE msg_id = :msgId LIMIT 1")
    suspend fun getById(msgId: String): SosFlareEntity?

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertIgnore(flare: SosFlareEntity): Long

    @Query("UPDATE sos_flares SET min_hops = :hops WHERE msg_id = :msgId AND min_hops > :hops")
    suspend fun updateMinHopsIfLower(msgId: String, hops: Int)

    @Query("UPDATE sos_flares SET unread = 0 WHERE unread = 1")
    suspend fun acknowledgeAll()

    @Query("DELETE FROM sos_flares WHERE expires_at <= :nowSec")
    suspend fun pruneExpired(nowSec: Long)
}
