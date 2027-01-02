package com.mrgram.data.local.entities

import androidx.room.ColumnInfo
import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

@Entity(tableName = "identity")
data class IdentityEntity(
    @PrimaryKey @ColumnInfo(name = "singleton_id") val singletonId: Int = 1,
    val uid: String, // hex 16B
    @ColumnInfo(name = "display_name") val displayName: String,
    val handle: String? = null,
    @ColumnInfo(name = "ed25519_pub") val ed25519Pub: String, // hex 32B
    @ColumnInfo(name = "x25519_pub") val x25519Pub: String, // hex 32B
    val fingerprint: String,
    @ColumnInfo(name = "created_at") val createdAt: Long,
    @ColumnInfo(name = "backup_confirmed") val backupConfirmed: Boolean = false,
)

@Entity(
    tableName = "contacts",
    indices = [Index(value = ["handle"])],
)
data class ContactEntity(
    @PrimaryKey @ColumnInfo(name = "user_id") val userId: String, // hex 16B uid
    @ColumnInfo(name = "display_name") val displayName: String,
    val handle: String? = null,
    @ColumnInfo(name = "ed25519_pub") val ed25519Pub: String, // hex 32B
    @ColumnInfo(name = "x25519_pub") val x25519Pub: String, // hex 32B
    @ColumnInfo(name = "shared_rendezvous_secret") val sharedRendezvousSecret: String, // hex 32B
    @ColumnInfo(name = "server_routing_token") val serverRoutingToken: String? = null,
    @ColumnInfo(name = "verified_via_qr") val verifiedViaQr: Boolean = false,
    @ColumnInfo(name = "added_at") val addedAt: Long,
)

@Entity(
    tableName = "messages",
    indices = [Index(value = ["chat_id", "timestamp"])],
)
data class MessageEntity(
    @PrimaryKey @ColumnInfo(name = "msg_id") val msgId: String,
    @ColumnInfo(name = "chat_id") val chatId: String,
    @ColumnInfo(name = "sender_id") val senderId: String,
    @ColumnInfo(name = "is_channel") val isChannel: Boolean = false,
    @ColumnInfo(name = "body_or_media_ref") val bodyOrMediaRef: String,
    @ColumnInfo(name = "media_type") val mediaType: String = "TEXT",
    val status: String = "QUEUED", // QUEUED | RELAYED | AT_BRIDGE | AT_SERVER | DELIVERED
    @ColumnInfo(name = "route_trace") val routeTrace: String = "[]",
    val timestamp: Long,
    val unread: Boolean = false,
)

@Entity(tableName = "neighbor_routes")
data class NeighborRouteEntity(
    @PrimaryKey @ColumnInfo(name = "dest_tag") val destTag: String,
    @ColumnInfo(name = "next_hop_peer_id") val nextHopPeerId: String,
    @ColumnInfo(name = "hop_count") val hopCount: Int,
    val rssi: Int,
    @ColumnInfo(name = "last_seen_at") val lastSeenAt: Long,
)

@Entity(tableName = "gateway_table")
data class GatewayEntity(
    @PrimaryKey @ColumnInfo(name = "gw_id") val gwId: String,
    @ColumnInfo(name = "next_hop_peer_id") val nextHopPeerId: String,
    @ColumnInfo(name = "hop_count") val hopCount: Int,
    @ColumnInfo(name = "accepts_files") val acceptsFiles: Boolean,
    @ColumnInfo(name = "congestion_score") val congestionScore: Int,
    @ColumnInfo(name = "expires_at") val expiresAt: Long,
)

@Entity(
    tableName = "seen_packets",
    indices = [Index(value = ["seen_at"])],
)
data class SeenPacketEntity(
    @PrimaryKey @ColumnInfo(name = "packet_id") val packetId: String,
    @ColumnInfo(name = "seen_at") val seenAt: Long,
)

@Entity(
    tableName = "dtn_outbox",
    indices = [Index(value = ["priority", "created_at"])],
)
data class DtnOutboxEntity(
    @PrimaryKey @ColumnInfo(name = "packet_id") val packetId: String,
    @ColumnInfo(name = "raw_packet_blob", typeAffinity = ColumnInfo.BLOB) val rawPacketBlob: ByteArray,
    val priority: Int,
    @ColumnInfo(name = "copies_left") val copiesLeft: Int,
    @ColumnInfo(name = "expires_at") val expiresAt: Long,
    @ColumnInfo(name = "byte_size") val byteSize: Int,
    @ColumnInfo(name = "created_at") val createdAt: Long,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is DtnOutboxEntity) return false
        return packetId == other.packetId &&
            rawPacketBlob.contentEquals(other.rawPacketBlob) &&
            priority == other.priority &&
            copiesLeft == other.copiesLeft &&
            expiresAt == other.expiresAt &&
            byteSize == other.byteSize &&
            createdAt == other.createdAt
    }

    override fun hashCode(): Int {
        var result = packetId.hashCode()
        result = 31 * result + rawPacketBlob.contentHashCode()
        result = 31 * result + priority
        result = 31 * result + copiesLeft
        result = 31 * result + expiresAt.hashCode()
        result = 31 * result + byteSize
        result = 31 * result + createdAt.hashCode()
        return result
    }
}

@Entity(tableName = "file_transfers")
data class FileTransferEntity(
    @PrimaryKey @ColumnInfo(name = "transfer_id") val transferId: String,
    @ColumnInfo(name = "msg_id") val msgId: String,
    @ColumnInfo(name = "file_path") val filePath: String,
    @ColumnInfo(name = "sha256_root") val sha256Root: String,
    @ColumnInfo(name = "chunk_size") val chunkSize: Int,
    @ColumnInfo(name = "total_chunks") val totalChunks: Int,
    @ColumnInfo(name = "received_bitmap") val receivedBitmap: String,
    val state: String = "PENDING",
    val role: String = "RECEIVER",
    @ColumnInfo(name = "p2p_port") val p2pPort: Int = 0,
    @ColumnInfo(name = "p2p_pin") val p2pPin: String = "",
    @ColumnInfo(name = "updated_at") val updatedAt: Long = 0L,
)

@Entity(tableName = "local_channels")
data class LocalChannelEntity(
    @PrimaryKey val topic: String,
    @ColumnInfo(name = "dest_tag") val destTag: String,
    @ColumnInfo(name = "hop_radius") val hopRadius: Int = 2,
    @ColumnInfo(name = "joined_at") val joinedAt: Long,
    @ColumnInfo(name = "last_activity_at") val lastActivityAt: Long,
)

@Entity(tableName = "bridge_config")
data class BridgeConfigEntity(
    @PrimaryKey @ColumnInfo(name = "singleton_id") val singletonId: Int = 1,
    @ColumnInfo(name = "bridge_mode") val bridgeMode: String = "SOS_TEXT", // OFF | SOS_TEXT | FULL
    @ColumnInfo(name = "daily_cap_mb") val dailyCapMb: Int = 25,
    @ColumnInfo(name = "unlimited_on_wifi") val unlimitedOnWifi: Boolean = true,
    @ColumnInfo(name = "battery_floor_pct") val batteryFloorPct: Int = 25,
    @ColumnInfo(name = "coded_phy_enabled") val codedPhyEnabled: Boolean = true,
    @ColumnInfo(name = "wifi_direct_auto") val wifiDirectAuto: Boolean = true,
    @ColumnInfo(name = "tag_window_sec") val tagWindowSec: Long = 3600L,
    @ColumnInfo(name = "onboarding_done") val onboardingDone: Boolean = false,
    @ColumnInfo(name = "helped_deliver_count") val helpedDeliverCount: Int = 0,
    @ColumnInfo(name = "cellular_bytes_today") val cellularBytesToday: Long = 0L,
    @ColumnInfo(name = "quota_day_epoch") val quotaDayEpoch: Long = 0L,
    @ColumnInfo(name = "server_url") val serverUrl: String = DEFAULT_SERVER_URL,
    @ColumnInfo(name = "last_dir_sync_sec") val lastDirSyncSec: Long = 0L,
) {
    companion object {
        const val DEFAULT_SERVER_URL = "https://mrgram-relay-541929898967.asia-south1.run.app"
    }
}

@Entity(
    tableName = "sos_flares",
    indices = [Index(value = ["timestamp"])],
)
data class SosFlareEntity(
    @PrimaryKey @ColumnInfo(name = "msg_id") val msgId: String,
    @ColumnInfo(name = "sender_uid") val senderUid: String,
    @ColumnInfo(name = "sender_name") val senderName: String,
    val condition: String, // Medical | Trapped | Lost | Safe
    val latitude: Double? = null,
    val longitude: Double? = null,
    @ColumnInfo(name = "battery_pct") val batteryPct: Int = -1,
    @ColumnInfo(name = "min_hops") val minHops: Int = 0,
    val timestamp: Long,
    @ColumnInfo(name = "expires_at") val expiresAt: Long,
    val unread: Boolean = true,
    @ColumnInfo(name = "is_mine") val isMine: Boolean = false,
)
