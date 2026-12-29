package com.mrgram.daemon

import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.PowStamp
import com.mrgram.core.crypto.RotatingTagGenerator
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketAadInput
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.ReachFailedPayload
import com.mrgram.core.protocol.ReachLeasePayload
import com.mrgram.core.protocol.RouteHint
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.data.local.dao.ContactDao
import com.mrgram.data.local.dao.DtnOutboxDao
import com.mrgram.data.local.dao.GatewayDao
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.dao.LocalChannelDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.dao.NeighborRouteDao
import com.mrgram.data.local.dao.SeenPacketDao
import com.mrgram.data.local.dao.SosFlareDao
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.local.entities.DtnOutboxEntity
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import com.mrgram.data.local.entities.SeenPacketEntity
import com.mrgram.data.local.entities.SosFlareEntity
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.json.JSONArray
import org.json.JSONObject
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.security.SecureRandom
import javax.inject.Inject
import javax.inject.Singleton

data class OutboundFrame(
    val msgId: String,
    val packetId: String,
    val wireBytes: ByteArray,
    val priority: Int = Priority.TEXT_VOICE,
    val destTagHex: String = "",
    val packetType: PacketType = PacketType.MSG,
    val createdAtSec: Long = 0L,
    val forceFlood: Boolean = false,
)

data class ForwardDirective(
    val packet: MrGramPacket,
    val wireBytes: ByteArray,
    val excludePeerAddress: String,
    val forceFlood: Boolean,
)

sealed class IncomingPacketResult {
    data object Dropped : IncomingPacketResult()
    data class MessageReceived(
        val message: MessageEntity,
        val senderName: String,
        val isDuplicateMsg: Boolean,
        val ackWireBytes: ByteArray,
        val ackPacket: MrGramPacket,
    ) : IncomingPacketResult()
    data class ChannelMessageReceived(
        val message: MessageEntity,
        val topic: String,
        val senderName: String,
        val isDuplicateMsg: Boolean,
        val forward: ForwardDirective?,
    ) : IncomingPacketResult()
    data class SosReceived(
        val flare: SosFlareEntity,
        val isNew: Boolean,
        val forward: ForwardDirective?,
        val rawBytes: ByteArray = ByteArray(0),
    ) : IncomingPacketResult()
    data class GatewayBeaconReceived(
        val gateway: GatewayEntity,
        val forward: ForwardDirective?,
    ) : IncomingPacketResult()
    data class ReachFailedReceived(
        val payload: ReachFailedPayload,
        val forward: ForwardDirective?,
    ) : IncomingPacketResult()
    data class BridgeDeliverFailed(
        val msgId: String,
        val destTagHex: String,
        val reason: String,
        val returnPeerAddress: String,
    ) : IncomingPacketResult()
    data class BloomReqReceived(
        val packet: MrGramPacket,
        val fromPeerAddress: String,
    ) : IncomingPacketResult()
    data class BloomResReceived(
        val packet: MrGramPacket,
        val fromPeerAddress: String,
    ) : IncomingPacketResult()
    data class DtnBundleReceived(
        val packet: MrGramPacket,
        val rawBytes: ByteArray,
        val fromPeerAddress: String,
    ) : IncomingPacketResult()
    data class FilePacketReceived(
        val contact: ContactEntity,
        val packet: MrGramPacket,
        val fromPeerAddress: String,
    ) : IncomingPacketResult()
    data class AckApplied(val msgId: String) : IncomingPacketResult()
    data class Forward(val directive: ForwardDirective) : IncomingPacketResult()
}

/**
 * Unified Step 2–7 packet engine handling:
 * - 1-on-1 E2EE MSG (Text/Voice/Location) & ACK with multi-hop forwarding & symmetric neighbor_routes
 * - Serverless Crowd Channels (#topic) with HKDF topic sealing & Hashcash PowStamp verification
 * - Priority-0 SOS Flares (GPS + battery %, 60s per-sender cooldown, min_hops deduplication)
 * - Step 4 GW_BEACON gradient updates & Cloud Relay AT_SERVER status tracking
 * - Step 5 Dual-Bridge REACH_LEASE, BRIDGE_DELIVER, REACH_FAILED & 5-stage route_trace
 * - Step 7 FILE_OFFER / FILE_ACCEPT / FILE_CHUNK / FILE_RESUME E2EE dispatch
 */
@Singleton
class DirectMessageEngine @Inject constructor(
    private val identityDao: IdentityDao,
    private val contactDao: ContactDao,
    private val messageDao: MessageDao,
    private val seenPacketDao: SeenPacketDao,
    private val neighborRouteDao: NeighborRouteDao? = null,
    private val localChannelDao: LocalChannelDao? = null,
    private val sosFlareDao: SosFlareDao? = null,
    private val dtnOutboxDao: DtnOutboxDao? = null,
    private val gatewayDao: GatewayDao? = null,
    private val mediaProcessor: com.mrgram.daemon.media.MediaProcessor? = null,
) {
    private val random = SecureRandom()
    private val traceMutex = Mutex()
    val rateLimiter = RateLimiter()

    suspend fun prepareOutboundText(
        contactId: String,
        plaintext: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame {
        val cleanText = plaintext.trim()
        require(cleanText.isNotEmpty()) { "Message text cannot be empty" }
        require(cleanText.toByteArray(Charsets.UTF_8).size <= MAX_TEXT_BYTES) {
            "Message exceeds $MAX_TEXT_BYTES UTF-8 bytes"
        }

        val myIdentity = identityDao.getIdentity() ?: error("Identity missing")
        val contact = contactDao.getById(contactId) ?: error("Contact not found: $contactId")

        val msgIdBytes = randomBytes(16)
        val packetIdBytes = randomBytes(16)
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val packetIdHex = HexUtils.toHex(packetIdBytes)

        val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
        val destTag = RotatingTagGenerator.deriveDestTag(secret, nowSec)
        val wireBytes = encodeEncryptedMsg(
            contact = contact,
            msgIdBytes = msgIdBytes,
            packetIdBytes = packetIdBytes,
            plaintext = cleanText,
            createdAtSec = nowSec,
            destTagTimeSec = nowSec,
        )

        val trace = appendTrace("[]", DeliveryStatus.QUEUED.name, nowSec, "Queued locally")
        messageDao.insertIgnore(
            MessageEntity(
                msgId = msgIdHex,
                chatId = contact.userId,
                senderId = myIdentity.uid,
                isChannel = false,
                bodyOrMediaRef = cleanText,
                mediaType = "TEXT",
                status = DeliveryStatus.QUEUED.name,
                routeTrace = trace,
                timestamp = nowSec,
                unread = false,
            )
        )
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = msgIdHex,
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.TEXT_VOICE,
            destTagHex = HexUtils.toHex(destTag),
            packetType = PacketType.MSG,
            createdAtSec = nowSec,
        )
    }

    suspend fun prepareOutboundVoice(
        contactId: String,
        mimeType: String,
        durationMs: Int,
        audioBytes: ByteArray,
        savedLocalPath: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame {
        require(audioBytes.isNotEmpty() && audioBytes.size <= 20 * 1024) { "Voice clip exceeds BLE/DTN budget" }
        val myIdentity = identityDao.getIdentity() ?: error("Identity missing")
        val contact = contactDao.getById(contactId) ?: error("Contact not found: $contactId")

        val msgIdBytes = randomBytes(16)
        val packetIdBytes = randomBytes(16)
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val packetIdHex = HexUtils.toHex(packetIdBytes)

        val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
        val destTag = RotatingTagGenerator.deriveDestTag(secret, nowSec)
        val wirePlain = com.mrgram.core.protocol.StructuredMediaCodec.encodeVoiceWireJson(mimeType, durationMs, audioBytes)
        val wireBytes = encodeEncryptedMsg(
            contact = contact,
            msgIdBytes = msgIdBytes,
            packetIdBytes = packetIdBytes,
            plaintext = wirePlain,
            createdAtSec = nowSec,
            destTagTimeSec = nowSec,
        )

        val localRef = com.mrgram.core.protocol.StructuredMediaCodec.encodeVoiceLocalRef(mimeType, durationMs, savedLocalPath)
        val trace = appendTrace("[]", DeliveryStatus.QUEUED.name, nowSec, "Voice note queued (${(durationMs / 1000.0).coerceAtLeast(0.5)}s)")
        messageDao.insertIgnore(
            MessageEntity(
                msgId = msgIdHex,
                chatId = contact.userId,
                senderId = myIdentity.uid,
                isChannel = false,
                bodyOrMediaRef = localRef,
                mediaType = com.mrgram.core.protocol.MediaKind.VOICE.name,
                status = DeliveryStatus.QUEUED.name,
                routeTrace = trace,
                timestamp = nowSec,
                unread = false,
            )
        )
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = msgIdHex,
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.TEXT_VOICE,
            destTagHex = HexUtils.toHex(destTag),
            packetType = PacketType.MSG,
            createdAtSec = nowSec,
        )
    }

    suspend fun prepareOutboundLocation(
        contactId: String,
        latitude: Double,
        longitude: Double,
        accuracyMeters: Int = 0,
        label: String = "Shared Location Pin",
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame {
        val myIdentity = identityDao.getIdentity() ?: error("Identity missing")
        val contact = contactDao.getById(contactId) ?: error("Contact not found: $contactId")

        val msgIdBytes = randomBytes(16)
        val packetIdBytes = randomBytes(16)
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val packetIdHex = HexUtils.toHex(packetIdBytes)

        val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
        val destTag = RotatingTagGenerator.deriveDestTag(secret, nowSec)
        val wirePlain = com.mrgram.core.protocol.StructuredMediaCodec.encodeLocationWireJson(latitude, longitude, accuracyMeters, label)
        val wireBytes = encodeEncryptedMsg(
            contact = contact,
            msgIdBytes = msgIdBytes,
            packetIdBytes = packetIdBytes,
            plaintext = wirePlain,
            createdAtSec = nowSec,
            destTagTimeSec = nowSec,
        )

        val localRef = wirePlain.removePrefix("mrgram-media:v1:")
        val trace = appendTrace("[]", DeliveryStatus.QUEUED.name, nowSec, "Location pin queued")
        messageDao.insertIgnore(
            MessageEntity(
                msgId = msgIdHex,
                chatId = contact.userId,
                senderId = myIdentity.uid,
                isChannel = false,
                bodyOrMediaRef = localRef,
                mediaType = com.mrgram.core.protocol.MediaKind.LOCATION.name,
                status = DeliveryStatus.QUEUED.name,
                routeTrace = trace,
                timestamp = nowSec,
                unread = false,
            )
        )
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = msgIdHex,
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.TEXT_VOICE,
            destTagHex = HexUtils.toHex(destTag),
            packetType = PacketType.MSG,
            createdAtSec = nowSec,
        )
    }

    suspend fun encodeEncryptedFileFrame(
        contact: ContactEntity,
        type: PacketType,
        msgIdBytes: ByteArray,
        payloadBytes: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame {
        require(
            type == PacketType.FILE_OFFER ||
                type == PacketType.FILE_ACCEPT ||
                type == PacketType.FILE_CHUNK ||
                type == PacketType.FILE_RESUME
        ) { "Unsupported file packet type: $type" }
        val packetIdBytes = randomBytes(16)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
        val destTag = RotatingTagGenerator.deriveDestTag(secret, nowSec)
        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = MrGramPacket.PROTOCOL_VERSION,
                type = type,
                msgId = msgIdBytes,
                destTag = destTag,
                createdAt = nowSec,
            )
        )
        val sealed = CryptoManager.sealXChaCha20(secret, payloadBytes, aad)
        val hopLimit = if (type == PacketType.FILE_CHUNK) 1 else 4
        val ttlSec = if (type == PacketType.FILE_CHUNK) 3600L else MESSAGE_TTL_SEC
        val wireBytes = CborCodec.encodePacket(
            MrGramPacket(
                v = MrGramPacket.PROTOCOL_VERSION,
                type = type,
                packetId = packetIdBytes,
                msgId = msgIdBytes,
                priority = Priority.FILE_CHUNK,
                hopCount = 0,
                hopLimit = hopLimit,
                createdAt = nowSec,
                expiresAt = nowSec + ttlSec,
                copiesLeft = 1,
                destTag = destTag,
                routeHint = RouteHint.LOCAL,
                powNonce = 0L,
                payloadCiphertext = sealed,
            )
        )
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = msgIdHex,
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.FILE_CHUNK,
            destTagHex = HexUtils.toHex(destTag),
            packetType = type,
            createdAtSec = nowSec,
        )
    }

    fun decryptContactPayload(contact: ContactEntity, pkt: MrGramPacket): ByteArray? {
        val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull() ?: return null
        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = pkt.v,
                type = pkt.type,
                msgId = pkt.msgId,
                destTag = pkt.destTag,
                createdAt = pkt.createdAt,
            )
        )
        return try {
            CryptoManager.openXChaCha20(secret, pkt.payloadCiphertext, aad)
        } catch (_: Exception) {
            null
        }
    }

    /**
     * Creates a Crowd Channel message sealed with HKDF("chan:" + topic) + PowStamp(12 bits)
     * and hop_limit = selected hopRadius (1..4).
     */
    suspend fun prepareChannelText(
        topic: String,
        plaintext: String,
        hopRadius: Int = 2,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        powDifficultyBits: Int = CHANNEL_POW_BITS,
    ): OutboundFrame {
        val normalized = normalizeTopic(topic)
        require(normalized.isNotEmpty()) { "Channel topic cannot be empty" }
        val cleanText = plaintext.trim()
        require(cleanText.isNotEmpty()) { "Message text cannot be empty" }
        val clampedHops = hopRadius.coerceIn(1, MAX_CHANNEL_HOPS)

        val myIdentity = identityDao.getIdentity() ?: error("Identity missing")
        val channelTag = RotatingTagGenerator.deriveChannelTag(normalized)
        val channelTagHex = HexUtils.toHex(channelTag)
        val msgIdBytes = randomBytes(16)
        val packetIdBytes = randomBytes(16)
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val packetIdHex = HexUtils.toHex(packetIdBytes)

        val channelKey = deriveChannelKey(normalized, channelTag)
        val payloadJson = JSONObject()
            .put("sender", myIdentity.displayName)
            .put("uid8", myIdentity.uid.take(8))
            .put("text", cleanText)
            .toString()
            .toByteArray(Charsets.UTF_8)

        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = MrGramPacket.PROTOCOL_VERSION,
                type = PacketType.MSG,
                msgId = msgIdBytes,
                destTag = channelTag,
                createdAt = nowSec,
            )
        )
        val sealed = CryptoManager.sealXChaCha20(channelKey, payloadJson, aad)
        val powNonce = PowStamp.computeNonce(channelPowInput(channelTag, msgIdBytes, nowSec), powDifficultyBits)

        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.MSG,
            packetId = packetIdBytes,
            msgId = msgIdBytes,
            priority = Priority.TEXT_VOICE,
            hopCount = 0,
            hopLimit = clampedHops,
            createdAt = nowSec,
            expiresAt = nowSec + CHANNEL_TTL_SEC,
            copiesLeft = 1,
            destTag = channelTag,
            routeHint = RouteHint.LOCAL,
            powNonce = powNonce,
            payloadCiphertext = sealed,
        )
        val wireBytes = CborCodec.encodePacket(pkt)

        val chatId = channelChatId(normalized)
        messageDao.insertIgnore(
            MessageEntity(
                msgId = msgIdHex,
                chatId = chatId,
                senderId = myIdentity.uid,
                isChannel = true,
                bodyOrMediaRef = cleanText,
                mediaType = "TEXT",
                status = DeliveryStatus.QUEUED.name,
                routeTrace = appendTrace("[]", DeliveryStatus.QUEUED.name, nowSec, "Channel #$normalized ($clampedHops hops)"),
                timestamp = nowSec,
                unread = false,
            )
        )
        localChannelDao?.touchActivity(normalized, nowSec)
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))

        return OutboundFrame(
            msgId = msgIdHex,
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.TEXT_VOICE,
            destTagHex = channelTagHex,
            packetType = PacketType.MSG,
            createdAtSec = nowSec,
            forceFlood = true,
        )
    }

    /**
     * Broadcasts a Priority-0 SOS Flare with condition + optional GPS + battery %.
     * Simultaneously stores in sos_flares and dtn_outbox (copies_left = 5).
     */
    suspend fun prepareSosFlare(
        condition: String,
        telemetry: DeviceTelemetry,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Pair<SosFlareEntity, OutboundFrame> {
        val cleanCond = condition.trim().ifEmpty { "Medical" }
        val myIdentity = identityDao.getIdentity() ?: error("Identity missing")
        val msgIdBytes = randomBytes(16)
        val packetIdBytes = randomBytes(16)
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val packetIdHex = HexUtils.toHex(packetIdBytes)

        val payloadJson = JSONObject().apply {
            put("uid", myIdentity.uid)
            put("name", myIdentity.displayName)
            put("cond", cleanCond)
            if (telemetry.latitude != null) put("lat", telemetry.latitude)
            if (telemetry.longitude != null) put("lon", telemetry.longitude)
            put("bat", telemetry.batteryPct)
            put("ts", nowSec)
        }.toString().toByteArray(Charsets.UTF_8)

        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.SOS_FLARE,
            packetId = packetIdBytes,
            msgId = msgIdBytes,
            priority = Priority.SOS_FLARE,
            hopCount = 0,
            hopLimit = SOS_HOP_LIMIT,
            createdAt = nowSec,
            expiresAt = nowSec + SOS_TTL_SEC,
            copiesLeft = SOS_COPIES_LEFT,
            destTag = SOS_DEST_TAG,
            routeHint = RouteHint.DTN,
            powNonce = 0L,
            payloadCiphertext = payloadJson,
        )
        val wireBytes = CborCodec.encodePacket(pkt)

        val flare = SosFlareEntity(
            msgId = msgIdHex,
            senderUid = myIdentity.uid,
            senderName = myIdentity.displayName,
            condition = cleanCond,
            latitude = telemetry.latitude,
            longitude = telemetry.longitude,
            batteryPct = telemetry.batteryPct,
            minHops = 0,
            timestamp = nowSec,
            expiresAt = nowSec + SOS_TTL_SEC,
            unread = false,
            isMine = true,
        )
        sosFlareDao?.insertIgnore(flare)
        dtnOutboxDao?.upsert(
            DtnOutboxEntity(
                packetId = packetIdHex,
                rawPacketBlob = wireBytes,
                priority = Priority.SOS_FLARE,
                copiesLeft = SOS_COPIES_LEFT,
                expiresAt = nowSec + SOS_TTL_SEC,
                byteSize = wireBytes.size,
                createdAt = nowSec,
            )
        )
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))

        val frame = OutboundFrame(
            msgId = msgIdHex,
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.SOS_FLARE,
            destTagHex = HexUtils.toHex(SOS_DEST_TAG),
            packetType = PacketType.SOS_FLARE,
            createdAtSec = nowSec,
            forceFlood = true,
        )
        return flare to frame
    }

    /** Re-encodes an existing QUEUED/RELAYED 1-on-1 message for retry. */
    suspend fun buildWireBytesForMessage(
        message: MessageEntity,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        if (message.mediaType == com.mrgram.core.protocol.MediaKind.IMAGE.name ||
            message.mediaType == com.mrgram.core.protocol.MediaKind.FILE.name
        ) {
            return null // Resumed via FileTransferManager FILE_OFFER / FILE_RESUME
        }
        val plaintext = when (message.mediaType) {
            com.mrgram.core.protocol.MediaKind.VOICE.name -> {
                val local = com.mrgram.core.protocol.StructuredMediaCodec.decodeLocalVoiceOrNull(message.bodyOrMediaRef)
                    ?: return null
                val file = java.io.File(local.localFilePath)
                if (!file.exists()) return null
                val bytes = runCatching { file.readBytes() }.getOrNull() ?: return null
                com.mrgram.core.protocol.StructuredMediaCodec.encodeVoiceWireJson(local.mimeType, local.durationMs, bytes)
            }
            com.mrgram.core.protocol.MediaKind.LOCATION.name -> "mrgram-media:v1:${message.bodyOrMediaRef}"
            else -> message.bodyOrMediaRef
        }
        val contact = contactDao.getById(message.chatId) ?: return null
        val msgIdBytes = HexUtils.fromHex(message.msgId)
        if (msgIdBytes.size != 16) return null
        val packetIdBytes = randomBytes(16)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
        val destTag = RotatingTagGenerator.deriveDestTag(secret, nowSec)
        val wireBytes = encodeEncryptedMsg(
            contact = contact,
            msgIdBytes = msgIdBytes,
            packetIdBytes = packetIdBytes,
            plaintext = plaintext,
            createdAtSec = message.timestamp,
            destTagTimeSec = nowSec,
        )
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = message.msgId,
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.TEXT_VOICE,
            destTagHex = HexUtils.toHex(destTag),
            packetType = PacketType.MSG,
            createdAtSec = message.timestamp,
        )
    }

    suspend fun markRelayed(
        msgId: String,
        peerLabel: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        traceMutex.withLock {
            val existing = messageDao.getById(msgId) ?: return
            val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
            if (currentStage.stage >= DeliveryStatus.RELAYED.stage) return
            val safePeer = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(peerLabel, 32).ifBlank { "Peer" }
            val updatedTrace = appendTrace(existing.routeTrace, DeliveryStatus.RELAYED.name, nowSec, "Sent to $safePeer")
            messageDao.updateStatus(msgId, DeliveryStatus.RELAYED.name, updatedTrace)
        }
    }

    suspend fun markAtBridge(
        msgId: String,
        gwLabel: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        traceMutex.withLock {
            val existing = messageDao.getById(msgId) ?: return
            val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
            if (currentStage.stage >= DeliveryStatus.AT_BRIDGE.stage) return
            val safeGw = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(gwLabel, 32).ifBlank { "Bridge" }
            val updatedTrace = appendTrace(existing.routeTrace, DeliveryStatus.AT_BRIDGE.name, nowSec, "Bridge $safeGw Upload")
            messageDao.updateStatus(msgId, DeliveryStatus.AT_BRIDGE.name, updatedTrace)
        }
    }

    suspend fun markAtServer(
        msgId: String,
        note: String = "Uploaded to Cloud Relay",
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        traceMutex.withLock {
            val existing = messageDao.getById(msgId) ?: return
            val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
            if (currentStage.stage >= DeliveryStatus.AT_SERVER.stage) return
            val safeNote = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(note, 64).ifBlank { "Uploaded to Cloud Relay" }
            val updatedTrace = appendTrace(existing.routeTrace, DeliveryStatus.AT_SERVER.name, nowSec, safeNote)
            messageDao.updateStatus(msgId, DeliveryStatus.AT_SERVER.name, updatedTrace)
        }
    }

    suspend fun recordManualRetryTrace(
        msgId: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        traceMutex.withLock {
            val existing = messageDao.getById(msgId) ?: return
            val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
            if (currentStage == DeliveryStatus.DELIVERED) return
            val updatedTrace = appendTrace(existing.routeTrace, existing.status, nowSec, "Manual retry queued")
            messageDao.updateStatus(msgId, existing.status, updatedTrace)
        }
    }

    suspend fun recordDtnParkedTrace(
        msgId: String,
        copiesLeft: Int = DtnSyncLoop.DEFAULT_DTN_COPIES_LEFT,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        traceMutex.withLock {
            val existing = messageDao.getById(msgId) ?: return
            val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
            if (currentStage.stage >= DeliveryStatus.AT_SERVER.stage) return
            if (existing.routeTrace.contains("DTN Outbox")) return
            val updatedTrace = appendTrace(
                existing.routeTrace,
                existing.status,
                nowSec,
                "Stored in DTN Outbox (copies=$copiesLeft)",
            )
            messageDao.updateStatus(msgId, existing.status, updatedTrace)
        }
    }

    suspend fun buildReachLeasePacket(
        gwId: String,
        hopDistance: Int,
        ed25519Priv: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        ttlSec: Int = BeaconLeaseLoop.DEFAULT_LEASE_TTL_SEC,
    ): OutboundFrame? {
        val myIdentity = identityDao.getIdentity() ?: return null
        val cleanGwId = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(gwId, 48)
        if (cleanGwId.isEmpty()) return null

        val clampedTtl = ttlSec.coerceIn(60, 600)
        val clampedHops = hopDistance.coerceIn(0, 7)
        val edPubBytes = HexUtils.fromHex(myIdentity.ed25519Pub)
        val tokenBytes = CryptoManager.deriveServerRoutingToken(edPubBytes)
        val leaseTag = tokenBytes.copyOf(RotatingTagGenerator.TAG_LENGTH_BYTES)
        val expiresAt = nowSec + clampedTtl

        val unsigned = CborCodec.encodeReachLeaseUnsigned(
            serverRoutingToken = tokenBytes,
            gwId = cleanGwId,
            hopDistance = clampedHops,
            issuedAt = nowSec,
            expiresAt = expiresAt,
        )
        val sig = CryptoManager.signEd25519(ed25519Priv, unsigned)
        val leaseBytes = CborCodec.encodeReachLease(
            ReachLeasePayload(
                serverRoutingToken = tokenBytes,
                gwId = cleanGwId,
                hopDistance = clampedHops,
                issuedAt = nowSec,
                expiresAt = expiresAt,
                targetSig = sig,
            )
        )

        val packetIdBytes = randomBytes(16)
        val msgIdBytes = randomBytes(16)
        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.REACH_LEASE,
            packetId = packetIdBytes,
            msgId = msgIdBytes,
            priority = Priority.CONTROL,
            hopCount = 0,
            hopLimit = DIRECT_MSG_HOP_LIMIT,
            createdAt = nowSec,
            expiresAt = expiresAt,
            copiesLeft = 1,
            destTag = leaseTag,
            routeHint = RouteHint.GATEWAY_UP,
            powNonce = 0L,
            payloadCiphertext = leaseBytes,
        )
        val wireBytes = CborCodec.encodePacket(pkt)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = HexUtils.toHex(msgIdBytes),
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.CONTROL,
            destTagHex = HexUtils.toHex(leaseTag),
            packetType = PacketType.REACH_LEASE,
            createdAtSec = nowSec,
        )
    }

    suspend fun buildBridgeDeliverPacket(
        innerPacketBytes: ByteArray,
        leaseTagBytes: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        if (leaseTagBytes.size != RotatingTagGenerator.TAG_LENGTH_BYTES) return null
        if (innerPacketBytes.size > MrGramPacket.MAX_PACKET_PAYLOAD_BYTES) return null
        val inner = runCatching { CborCodec.decodePacket(innerPacketBytes) }.getOrNull() ?: return null
        val packetIdBytes = randomBytes(16)
        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.BRIDGE_DELIVER,
            packetId = packetIdBytes,
            msgId = inner.msgId,
            priority = inner.priority,
            hopCount = 0,
            hopLimit = DIRECT_MSG_HOP_LIMIT,
            createdAt = nowSec,
            expiresAt = maxOf(nowSec + 60L, inner.expiresAt),
            copiesLeft = 1,
            destTag = leaseTagBytes,
            routeHint = RouteHint.GATEWAY_DOWN,
            powNonce = 0L,
            payloadCiphertext = innerPacketBytes,
        )
        val wireBytes = CborCodec.encodePacket(pkt)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = HexUtils.toHex(inner.msgId),
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = pkt.priority,
            destTagHex = HexUtils.toHex(leaseTagBytes),
            packetType = PacketType.BRIDGE_DELIVER,
            createdAtSec = nowSec,
        )
    }

    suspend fun buildReachFailedPacket(
        msgIdBytes: ByteArray,
        gwId: String,
        destTagBytes: ByteArray,
        reason: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        if (msgIdBytes.size != 16 || destTagBytes.size != RotatingTagGenerator.TAG_LENGTH_BYTES) return null
        val safeGw = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(gwId, 48)
        val safeReason = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(reason, 64).ifBlank { "TARGET_UNREACHABLE" }
        val payload = CborCodec.encodeReachFailed(
            ReachFailedPayload(
                msgId = msgIdBytes,
                gwId = safeGw,
                destTag = destTagBytes,
                reason = safeReason,
            )
        )
        val packetIdBytes = randomBytes(16)
        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.REACH_FAILED,
            packetId = packetIdBytes,
            msgId = msgIdBytes,
            priority = Priority.CONTROL,
            hopCount = 0,
            hopLimit = DIRECT_MSG_HOP_LIMIT,
            createdAt = nowSec,
            expiresAt = nowSec + 120L,
            copiesLeft = 1,
            destTag = destTagBytes,
            routeHint = RouteHint.GATEWAY_UP,
            powNonce = 0L,
            payloadCiphertext = payload,
        )
        val wireBytes = CborCodec.encodePacket(pkt)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = HexUtils.toHex(msgIdBytes),
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.CONTROL,
            destTagHex = HexUtils.toHex(destTagBytes),
            packetType = PacketType.REACH_FAILED,
            createdAtSec = nowSec,
        )
    }

    suspend fun buildBridgeProgressReceipt(
        msgIdBytes: ByteArray,
        destTagBytes: ByteArray,
        stage: DeliveryStatus,
        gwId: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        if (stage != DeliveryStatus.AT_BRIDGE && stage != DeliveryStatus.AT_SERVER) return null
        if (msgIdBytes.size != 16 || destTagBytes.size != RotatingTagGenerator.TAG_LENGTH_BYTES) return null
        val safeGw = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(gwId, 32).ifBlank { "Bridge" }
        val payload = byteArrayOf(BRIDGE_RECEIPT_MARKER, stage.stage.toByte()) + safeGw.toByteArray(Charsets.UTF_8)
        val packetIdBytes = randomBytes(16)
        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.ACK,
            packetId = packetIdBytes,
            msgId = msgIdBytes,
            priority = Priority.CONTROL,
            hopCount = 0,
            hopLimit = DIRECT_MSG_HOP_LIMIT,
            createdAt = nowSec,
            expiresAt = nowSec + ACK_TTL_SEC,
            copiesLeft = 1,
            destTag = destTagBytes,
            routeHint = RouteHint.GATEWAY_DOWN,
            powNonce = 0L,
            payloadCiphertext = payload,
        )
        val wireBytes = CborCodec.encodePacket(pkt)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(
            msgId = HexUtils.toHex(msgIdBytes),
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.CONTROL,
            destTagHex = HexUtils.toHex(destTagBytes),
            packetType = PacketType.ACK,
            createdAtSec = nowSec,
        )
    }

    suspend fun collectSubscribedDestTags(
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): List<String> = contactDao.getAllSnapshot().flatMap { contact ->
        runCatching {
            val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
            RotatingTagGenerator.forwardWindowTags(secret, nowSec, pastHours = 1L, futureHours = 48L)
        }.getOrDefault(emptyList())
    }.distinct().take(4096)

    suspend fun collectRecoverySubscribedDestTags(
        nowSec: Long = System.currentTimeMillis() / 1000L,
        pastHours: Long = 48L,
        futureHours: Long = 48L,
    ): List<String> {
        val secrets = contactDao.getAllSnapshot().mapNotNull { contact ->
            runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
        }
        if (secrets.isEmpty()) return emptyList()

        val deltas = buildList {
            add(0L)
            val maxSpan = maxOf(pastHours, futureHours)
            for (d in 1L..maxSpan) {
                if (d <= pastHours) add(-d)
                if (d <= futureHours) add(d)
            }
        }
        val out = LinkedHashSet<String>()
        for (delta in deltas) {
            val windowSec = nowSec + delta * RotatingTagGenerator.TAG_WINDOW_SECONDS
            for (secret in secrets) {
                if (out.size >= 4096) return out.toList()
                out.add(HexUtils.toHex(RotatingTagGenerator.deriveDestTag(secret, windowSec)))
            }
        }
        return out.toList()
    }

    private fun tagMatchesForPacket(secret: ByteArray, pkt: MrGramPacket, nowSec: Long): Boolean {
        if (RotatingTagGenerator.matches(secret, pkt.destTag, nowSec)) return true
        return pkt.createdAt in (nowSec - MESSAGE_TTL_SEC)..(nowSec + 3600L) &&
            RotatingTagGenerator.matches(secret, pkt.destTag, pkt.createdAt)
    }

    suspend fun handleIncomingFrame(
        rawBytes: ByteArray,
        fromPeerLabel: String,
        fromPeerAddress: String = fromPeerLabel,
        rssi: Int? = null,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        nowMs: Long = nowSec * 1000L,
    ): IncomingPacketResult {
        val pkt = try {
            CborCodec.decodePacket(rawBytes)
        } catch (_: Exception) {
            return IncomingPacketResult.Dropped
        }

        if (pkt.expiresAt < nowSec || pkt.createdAt > nowSec + 300L) {
            return IncomingPacketResult.Dropped
        }

        val packetIdHex = HexUtils.toHex(pkt.packetId)
        if (seenPacketDao.hasSeen(packetIdHex)) {
            // Even on duplicate packet_id, update SOS lowest observed hop count without re-forwarding
            if (pkt.type == PacketType.SOS_FLARE) {
                sosFlareDao?.updateMinHopsIfLower(HexUtils.toHex(pkt.msgId), pkt.hopCount + 1)
            }
            return IncomingPacketResult.Dropped
        }

        // Enforce per-neighbor BLE token-bucket rate limiter (Priority 0 SOS, authenticated Cloud Relay,
        // and high-speed Wi-Fi Direct FILE_CHUNK TCP streams bypass the low-rate BLE cap)
        val bypassBleRateCap = fromPeerAddress == CLOUD_PEER_ADDRESS ||
            (fromPeerAddress == WIFI_DIRECT_PEER_ADDRESS && pkt.type == PacketType.FILE_CHUNK)
        if (!bypassBleRateCap && !rateLimiter.allowNeighborPacket(fromPeerAddress, pkt.priority, nowMs)) {
            return IncomingPacketResult.Dropped
        }

        // Verify Hashcash PoW if attached (powNonce > 0) before accepting or relaying
        if (pkt.powNonce > 0L) {
            val validPow = PowStamp.verify(
                channelPowInput(pkt.destTag, pkt.msgId, pkt.createdAt),
                pkt.powNonce,
                CHANNEL_POW_BITS,
            )
            if (!validPow) return IncomingPacketResult.Dropped
        }

        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))

        // Guard against recording non-BLE virtual transports (Cloud Relay or Air-Gap QR) as BLE next-hop MACs
        val isVirtualTransport = fromPeerAddress == CLOUD_PEER_ADDRESS || fromPeerAddress == AIR_GAP_PEER_ADDRESS
        if (!isVirtualTransport) {
            when (pkt.type) {
                PacketType.BRIDGE_DELIVER -> {
                    val msgReverseKey = "ack:${HexUtils.toHex(pkt.msgId)}"
                    neighborRouteDao?.upsert(
                        NeighborRouteEntity(
                            destTag = msgReverseKey,
                            nextHopPeerId = fromPeerAddress,
                            hopCount = pkt.hopCount + 1,
                            rssi = rssi ?: DEFAULT_RSSI,
                            lastSeenAt = nowSec,
                        )
                    )
                }
                PacketType.MSG -> if (pkt.routeHint != RouteHint.DTN) {
                    val msgReverseKey = "ack:${HexUtils.toHex(pkt.msgId)}"
                    neighborRouteDao?.upsert(
                        NeighborRouteEntity(
                            destTag = msgReverseKey,
                            nextHopPeerId = fromPeerAddress,
                            hopCount = pkt.hopCount + 1,
                            rssi = rssi ?: DEFAULT_RSSI,
                            lastSeenAt = nowSec,
                        )
                    )
                }
                PacketType.REACH_LEASE, PacketType.ACK -> {
                    learnSymmetricRoute(pkt.destTag, fromPeerAddress, pkt.hopCount, rssi ?: DEFAULT_RSSI, nowSec)
                }
                else -> Unit
            }
        }

        return when (pkt.type) {
            PacketType.GW_BEACON -> {
                if (fromPeerAddress == CLOUD_PEER_ADDRESS) IncomingPacketResult.Dropped
                else handleIncomingGwBeacon(pkt, fromPeerAddress, nowSec)
            }
            PacketType.REACH_LEASE -> {
                if (fromPeerAddress == CLOUD_PEER_ADDRESS) IncomingPacketResult.Dropped
                else handleIncomingReachLease(pkt, fromPeerAddress, nowSec)
            }
            PacketType.BLOOM_REQ -> {
                if (fromPeerAddress == CLOUD_PEER_ADDRESS) IncomingPacketResult.Dropped
                else IncomingPacketResult.BloomReqReceived(pkt, fromPeerAddress)
            }
            PacketType.BLOOM_RES -> {
                if (fromPeerAddress == CLOUD_PEER_ADDRESS) IncomingPacketResult.Dropped
                else IncomingPacketResult.BloomResReceived(pkt, fromPeerAddress)
            }
            PacketType.BRIDGE_DELIVER -> handleIncomingBridgeDeliver(pkt, fromPeerLabel, fromPeerAddress, rssi, nowSec)
            PacketType.REACH_FAILED -> handleIncomingReachFailed(pkt, fromPeerAddress)
            PacketType.SOS_FLARE -> handleIncomingSosFlare(pkt, rawBytes, fromPeerAddress, nowSec, nowMs)
            PacketType.MSG -> handleIncomingMsgOrChannel(pkt, rawBytes, fromPeerLabel, fromPeerAddress, rssi, nowSec)
            PacketType.ACK -> handleIncomingAck(pkt, fromPeerLabel, fromPeerAddress, nowSec)
            PacketType.FILE_OFFER,
            PacketType.FILE_ACCEPT,
            PacketType.FILE_CHUNK,
            PacketType.FILE_RESUME -> handleIncomingFilePacket(pkt, fromPeerAddress, nowSec)
            else -> IncomingPacketResult.Dropped
        }
    }

    private suspend fun handleIncomingFilePacket(
        pkt: MrGramPacket,
        fromPeerAddress: String,
        nowSec: Long,
    ): IncomingPacketResult {
        if (pkt.type == PacketType.FILE_CHUNK && fromPeerAddress == CLOUD_PEER_ADDRESS) {
            return IncomingPacketResult.Dropped
        }
        val contacts = contactDao.getAllSnapshot()
        val matchedContact = contacts.firstOrNull { contact ->
            val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
                ?: return@firstOrNull false
            tagMatchesForPacket(secret, pkt, nowSec)
        }
        if (matchedContact != null) {
            return IncomingPacketResult.FilePacketReceived(
                contact = matchedContact,
                packet = pkt,
                fromPeerAddress = fromPeerAddress,
            )
        }
        if (pkt.type == PacketType.FILE_CHUNK) {
            return IncomingPacketResult.Dropped
        }
        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = false)
        return if (forward != null) IncomingPacketResult.Forward(forward) else IncomingPacketResult.Dropped
    }

    suspend fun pruneOldData(nowSec: Long = System.currentTimeMillis() / 1000L) {
        seenPacketDao.pruneOlderThan(nowSec - BleConstants.SEEN_RETENTION_SEC)
        neighborRouteDao?.pruneOlderThan(nowSec - ROUTE_RETENTION_SEC)
        gatewayDao?.pruneExpired(nowSec)
        sosFlareDao?.pruneExpired(nowSec)
        dtnOutboxDao?.pruneExpired(nowSec)
        rateLimiter.pruneStale(nowSec * 1000L)
    }

    // Keep Step 2 method name compatible
    suspend fun pruneOldSeenPackets(nowSec: Long = System.currentTimeMillis() / 1000L) {
        pruneOldData(nowSec)
    }

    private suspend fun learnSymmetricRoute(
        destTag: ByteArray,
        fromPeerAddress: String,
        incomingHopCount: Int,
        rssi: Int,
        nowSec: Long,
    ) {
        val dao = neighborRouteDao ?: return
        val tagHex = HexUtils.toHex(destTag)
        val hopDistance = incomingHopCount + 1
        val existing = dao.getRoute(tagHex)
        val shouldReplace = existing == null ||
            hopDistance <= existing.hopCount ||
            (nowSec - existing.lastSeenAt) > 300L
        if (shouldReplace) {
            dao.upsert(
                NeighborRouteEntity(
                    destTag = tagHex,
                    nextHopPeerId = fromPeerAddress,
                    hopCount = hopDistance,
                    rssi = rssi,
                    lastSeenAt = nowSec,
                )
            )
        }
    }

    private suspend fun handleIncomingMsgOrChannel(
        pkt: MrGramPacket,
        rawBytes: ByteArray,
        fromPeerLabel: String,
        fromPeerAddress: String,
        rssi: Int?,
        nowSec: Long,
    ): IncomingPacketResult {
        // 1. Check 1-on-1 contacts first (including 48h createdAt window for DTN bundles)
        val contacts = contactDao.getAllSnapshot()
        val matchedContact = contacts.firstOrNull { contact ->
            val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
                ?: return@firstOrNull false
            tagMatchesForPacket(secret, pkt, nowSec)
        }
        if (matchedContact != null) {
            return decryptAndStoreDirectMsg(pkt, matchedContact, fromPeerLabel, rssi, nowSec)
        }

        // 2. Check subscribed Crowd Channels (#topic)
        val destTagHex = HexUtils.toHex(pkt.destTag)
        val subscribedChannel = localChannelDao?.getByDestTag(destTagHex)
        if (subscribedChannel != null) {
            if (pkt.powNonce <= 0L) return IncomingPacketResult.Dropped
            val decrypted = decryptAndStoreChannelMsg(pkt, subscribedChannel.topic, fromPeerAddress, nowSec)
            return decrypted ?: IncomingPacketResult.Dropped
        }

        // 3. Carried DTN bundles are parked in dtn_outbox for offline Bloom sync / reconnect upload
        if (pkt.routeHint == RouteHint.DTN && pkt.powNonce == 0L) {
            return if (fromPeerAddress == CLOUD_PEER_ADDRESS) {
                IncomingPacketResult.Dropped
            } else {
                IncomingPacketResult.DtnBundleReceived(pkt, rawBytes, fromPeerAddress)
            }
        }

        // 4. Not for us -> relay onward if hopLimit > 0
        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = pkt.powNonce > 0L)
        return if (forward != null) IncomingPacketResult.Forward(forward) else IncomingPacketResult.Dropped
    }

    private suspend fun decryptAndStoreDirectMsg(
        pkt: MrGramPacket,
        matchedContact: ContactEntity,
        fromPeerLabel: String,
        rssi: Int?,
        nowSec: Long,
        bridgeHopCount: Int? = null,
    ): IncomingPacketResult {
        val secret = HexUtils.fromHex(matchedContact.sharedRendezvousSecret)
        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = pkt.v,
                type = pkt.type,
                msgId = pkt.msgId,
                destTag = pkt.destTag,
                createdAt = pkt.createdAt,
            )
        )
        val plaintextBytes = try {
            CryptoManager.openXChaCha20(secret, pkt.payloadCiphertext, aad)
        } catch (_: Exception) {
            return IncomingPacketResult.Dropped
        }

        val rawBody = String(plaintextBytes, Charsets.UTF_8)
        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val voice = com.mrgram.core.protocol.StructuredMediaCodec.decodeWireVoiceOrNull(rawBody)
        val loc = if (voice == null) com.mrgram.core.protocol.StructuredMediaCodec.decodeLocationOrNull(rawBody) else null
        val (mediaType, body) = when {
            voice != null -> {
                val savedPath = mediaProcessor?.saveVoiceBytes(msgIdHex, voice.mimeType, voice.audioBytes).orEmpty()
                com.mrgram.core.protocol.MediaKind.VOICE.name to
                    com.mrgram.core.protocol.StructuredMediaCodec.encodeVoiceLocalRef(voice.mimeType, voice.durationMs, savedPath)
            }
            loc != null -> {
                com.mrgram.core.protocol.MediaKind.LOCATION.name to
                    com.mrgram.core.protocol.StructuredMediaCodec.encodeLocationWireJson(
                        loc.latitude,
                        loc.longitude,
                        loc.accuracyMeters,
                        loc.label,
                    ).removePrefix("mrgram-media:v1:")
            }
            else -> com.mrgram.core.protocol.MediaKind.TEXT.name to rawBody
        }
        val rssiNote = if (rssi != null) " (${rssi} dBm)" else ""
        val totalHops = bridgeHopCount ?: (pkt.hopCount + 1)
        val note = if (bridgeHopCount != null) {
            "Dual-Bridge delivery from $fromPeerLabel ($totalHops ${if (totalHops == 1) "hop" else "hops"})$rssiNote"
        } else {
            val hopNote = if (pkt.hopCount > 0) " via ${pkt.hopCount + 1} hops" else ""
            "Received from $fromPeerLabel$hopNote$rssiNote"
        }
        val trace = appendTrace("[]", DeliveryStatus.DELIVERED.name, nowSec, note)
        val entity = MessageEntity(
            msgId = msgIdHex,
            chatId = matchedContact.userId,
            senderId = matchedContact.userId,
            isChannel = false,
            bodyOrMediaRef = body,
            mediaType = mediaType,
            status = DeliveryStatus.DELIVERED.name,
            routeTrace = trace,
            timestamp = pkt.createdAt,
            unread = true,
        )
        val inserted = messageDao.insertIgnore(entity) != -1L
        val remoteMeta = if (bridgeHopCount != null) {
            JSONObject()
                .put("hops", bridgeHopCount)
                .put("gw", com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(fromPeerLabel, 32).ifBlank { "Bridge" })
                .toString()
        } else null
        val (ackPkt, ackBytes) = buildAckPacket(matchedContact, pkt.msgId, nowSec, remoteMeta)
        return IncomingPacketResult.MessageReceived(
            message = entity,
            senderName = matchedContact.displayName,
            isDuplicateMsg = !inserted,
            ackWireBytes = ackBytes,
            ackPacket = ackPkt,
        )
    }

    private suspend fun decryptAndStoreChannelMsg(
        pkt: MrGramPacket,
        topic: String,
        fromPeerAddress: String,
        nowSec: Long,
    ): IncomingPacketResult.ChannelMessageReceived? {
        // Enforce full Hashcash PowStamp cryptographic verification on all Crowd Channel broadcasts
        if (pkt.powNonce <= 0L ||
            !PowStamp.verify(channelPowInput(pkt.destTag, pkt.msgId, pkt.createdAt), pkt.powNonce, CHANNEL_POW_BITS)
        ) {
            return null
        }

        val channelKey = deriveChannelKey(topic, pkt.destTag)
        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = pkt.v,
                type = pkt.type,
                msgId = pkt.msgId,
                destTag = pkt.destTag,
                createdAt = pkt.createdAt,
            )
        )
        val plaintextBytes = try {
            CryptoManager.openXChaCha20(channelKey, pkt.payloadCiphertext, aad)
        } catch (_: Exception) {
            return null
        }

        val json = runCatching { JSONObject(String(plaintextBytes, Charsets.UTF_8)) }.getOrNull() ?: return null
        val senderName = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(json.optString("sender", ""), 32)
            .ifBlank { "Nearby Peer" }
        val uid8 = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(json.optString("uid8", "anon"), 8)
            .ifBlank { "anon" }
        val text = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(json.optString("text", ""), 1000)
        if (text.isBlank()) return null

        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val myUid = identityDao.getIdentity()?.uid
        val senderLabel = if (myUid != null && myUid.startsWith(uid8)) myUid else "$senderName (#$uid8)"

        val entity = MessageEntity(
            msgId = msgIdHex,
            chatId = channelChatId(topic),
            senderId = senderLabel,
            isChannel = true,
            bodyOrMediaRef = text,
            mediaType = "TEXT",
            status = DeliveryStatus.DELIVERED.name,
            routeTrace = appendTrace("[]", DeliveryStatus.DELIVERED.name, nowSec, "Channel #$topic (${pkt.hopCount + 1} hops)"),
            timestamp = pkt.createdAt,
            unread = true,
        )
        val inserted = messageDao.insertIgnore(entity) != -1L
        localChannelDao?.touchActivity(topic, nowSec)
        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = true)
        return IncomingPacketResult.ChannelMessageReceived(
            message = entity,
            topic = topic,
            senderName = senderName,
            isDuplicateMsg = !inserted,
            forward = forward,
        )
    }

    private suspend fun handleIncomingAck(
        pkt: MrGramPacket,
        fromPeerLabel: String,
        fromPeerAddress: String,
        nowSec: Long,
    ): IncomingPacketResult {
        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val existing = messageDao.getById(msgIdHex)
        if (existing == null) {
            // ACK is for another node -> forward along symmetric neighbor_routes
            val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = false)
            return if (forward != null) IncomingPacketResult.Forward(forward) else IncomingPacketResult.Dropped
        }

        // Check unencrypted Bridge progress hints (strictly capped at AT_BRIDGE / AT_SERVER, never DELIVERED)
        if (pkt.payloadCiphertext.size >= 2 && pkt.payloadCiphertext[0] == BRIDGE_RECEIPT_MARKER) {
            val myUid = identityDao.getIdentity()?.uid ?: return IncomingPacketResult.Dropped
            if (existing.senderId != myUid || existing.isChannel) return IncomingPacketResult.Dropped
            val hintStage = pkt.payloadCiphertext[1].toInt() and 0xFF
            if (hintStage != DeliveryStatus.AT_BRIDGE.stage && hintStage != DeliveryStatus.AT_SERVER.stage) {
                return IncomingPacketResult.Dropped
            }
            val rawLabel = String(pkt.payloadCiphertext, 2, pkt.payloadCiphertext.size - 2, Charsets.UTF_8)
            val gwLabel = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(rawLabel, 32).ifBlank { fromPeerLabel }
            traceMutex.withLock {
                val latest = messageDao.getById(msgIdHex) ?: return@withLock
                val currentStage = DeliveryStatus.fromNameOrDefault(latest.status)
                if (currentStage.stage >= DeliveryStatus.RELAYED.stage && currentStage.stage < hintStage) {
                    val targetStatus = if (hintStage == DeliveryStatus.AT_BRIDGE.stage) DeliveryStatus.AT_BRIDGE else DeliveryStatus.AT_SERVER
                    val note = if (targetStatus == DeliveryStatus.AT_BRIDGE) {
                        "Bridge $gwLabel Upload"
                    } else {
                        "Server Dispatch via $gwLabel"
                    }
                    val updatedTrace = appendTrace(latest.routeTrace, targetStatus.name, nowSec, note)
                    messageDao.updateStatus(msgIdHex, targetStatus.name, updatedTrace)
                }
            }
            return IncomingPacketResult.AckApplied(msgIdHex)
        }

        val contact = contactDao.getById(existing.chatId) ?: return IncomingPacketResult.Dropped
        val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
            ?: return IncomingPacketResult.Dropped
        if (!tagMatchesForPacket(secret, pkt, nowSec)) {
            return IncomingPacketResult.Dropped
        }

        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = pkt.v,
                type = PacketType.ACK,
                msgId = pkt.msgId,
                destTag = pkt.destTag,
                createdAt = pkt.createdAt,
            )
        )
        val statusBytes = try {
            CryptoManager.openXChaCha20(secret, pkt.payloadCiphertext, aad)
        } catch (_: Exception) {
            return IncomingPacketResult.Dropped
        }
        if (statusBytes.isEmpty() || statusBytes[0].toInt() != DeliveryStatus.DELIVERED.stage) {
            return IncomingPacketResult.Dropped
        }

        val remoteMeta = if (statusBytes.size > 1) {
            runCatching { JSONObject(String(statusBytes, 1, statusBytes.size - 1, Charsets.UTF_8)) }.getOrNull()
        } else null

        traceMutex.withLock {
            val latest = messageDao.getById(msgIdHex) ?: return@withLock
            val currentStage = DeliveryStatus.fromNameOrDefault(latest.status)
            if (currentStage.stage < DeliveryStatus.DELIVERED.stage) {
                var traceJson = latest.routeTrace
                if (currentStage.stage < DeliveryStatus.AT_SERVER.stage && fromPeerAddress == CLOUD_PEER_ADDRESS) {
                    traceJson = appendTrace(traceJson, DeliveryStatus.AT_SERVER.name, nowSec, "Server Dispatch")
                }
                val remoteHops = remoteMeta?.optInt("hops", 0) ?: 0
                if (remoteHops > 0) {
                    val hopWord = if (remoteHops == 1) "hop" else "hops"
                    val gwLabel = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(
                        remoteMeta?.optString("gw", "") ?: "",
                        32,
                    ).ifBlank { "Bridge G2" }
                    traceJson = appendTrace(traceJson, DeliveryStatus.AT_SERVER.name, nowSec, "$gwLabel Delivery ($remoteHops $hopWord)")
                }
                val hopText = if (pkt.hopCount > 0) " (${pkt.hopCount + 1} hops)" else ""
                val updatedTrace = appendTrace(traceJson, DeliveryStatus.DELIVERED.name, nowSec, "Target ACK from $fromPeerLabel$hopText")
                messageDao.updateStatus(msgIdHex, DeliveryStatus.DELIVERED.name, updatedTrace)
            }
        }
        return IncomingPacketResult.AckApplied(msgIdHex)
    }

    private suspend fun handleIncomingSosFlare(
        pkt: MrGramPacket,
        rawBytes: ByteArray,
        fromPeerAddress: String,
        nowSec: Long,
        nowMs: Long,
    ): IncomingPacketResult {
        val json = runCatching { JSONObject(String(pkt.payloadCiphertext, Charsets.UTF_8)) }.getOrNull()
            ?: return IncomingPacketResult.Dropped
        val senderUid = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(json.optString("uid", ""), 32)
        if (senderUid.isBlank()) return IncomingPacketResult.Dropped
        val myUid = identityDao.getIdentity()?.uid
        if (senderUid == myUid) return IncomingPacketResult.Dropped // Never re-import our own echoed SOS

        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val existing = sosFlareDao?.getById(msgIdHex)
        val observedHops = pkt.hopCount + 1

        if (existing != null) {
            sosFlareDao?.updateMinHopsIfLower(msgIdHex, observedHops)
            return IncomingPacketResult.Dropped
        }

        if (!rateLimiter.allowSosFromSender(senderUid, nowMs)) {
            return IncomingPacketResult.Dropped
        }

        val rawLat = if (json.has("lat") && !json.isNull("lat")) json.optDouble("lat", Double.NaN) else null
        val rawLon = if (json.has("lon") && !json.isNull("lon")) json.optDouble("lon", Double.NaN) else null
        val validCoords = com.mrgram.core.protocol.InputSanitizer.validCoordinatesOrNull(rawLat, rawLon)
        val rawBat = json.optInt("bat", -1)

        val flare = SosFlareEntity(
            msgId = msgIdHex,
            senderUid = senderUid,
            senderName = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(json.optString("name", ""), 32)
                .ifBlank { "Nearby Person" },
            condition = com.mrgram.core.protocol.InputSanitizer.sanitizeSosCondition(json.optString("cond", "Medical")),
            latitude = validCoords?.first,
            longitude = validCoords?.second,
            batteryPct = if (rawBat in 0..100) rawBat else -1,
            minHops = observedHops,
            timestamp = json.optLong("ts", pkt.createdAt),
            expiresAt = pkt.expiresAt,
            unread = true,
            isMine = false,
        )
        val inserted = sosFlareDao?.insertIgnore(flare) ?: 1L
        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = true)
        return IncomingPacketResult.SosReceived(
            flare = flare,
            isNew = inserted != -1L,
            forward = forward,
            rawBytes = rawBytes,
        )
    }

    private suspend fun handleIncomingGwBeacon(
        pkt: MrGramPacket,
        fromPeerAddress: String,
        nowSec: Long,
    ): IncomingPacketResult {
        val beacon = runCatching { CborCodec.decodeGwBeacon(pkt.payloadCiphertext) }.getOrNull()
            ?: return IncomingPacketResult.Dropped
        val cleanGwId = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(beacon.gwId, 48)
        if (cleanGwId.isEmpty() || beacon.ttlSec !in 1..600 || beacon.maxHops !in 1..7) {
            return IncomingPacketResult.Dropped
        }
        if (beacon.hopCount < 0 || beacon.hopCount >= beacon.maxHops) {
            return IncomingPacketResult.Dropped
        }

        val newHopCount = beacon.hopCount + 1
        val ttlCapped = minOf(beacon.ttlSec, 300)
        val existing = gatewayDao?.getById(cleanGwId)
        val shouldUpdate = existing == null ||
            existing.expiresAt <= nowSec ||
            newHopCount <= existing.hopCount ||
            existing.nextHopPeerId == fromPeerAddress

        val entity = GatewayEntity(
            gwId = cleanGwId,
            nextHopPeerId = fromPeerAddress,
            hopCount = newHopCount,
            acceptsFiles = beacon.acceptsFiles,
            congestionScore = beacon.congestionScore.coerceIn(0, 100),
            expiresAt = nowSec + ttlCapped,
        )
        if (shouldUpdate) {
            gatewayDao?.upsert(entity)
        }

        val forward = if (newHopCount < beacon.maxHops && pkt.hopLimit > 0 && shouldUpdate) {
            val forwardedBeacon = beacon.copy(gwId = cleanGwId, hopCount = newHopCount)
            val forwardedPkt = pkt.copy(
                hopCount = pkt.hopCount + 1,
                hopLimit = pkt.hopLimit - 1,
                payloadCiphertext = CborCodec.encodeGwBeacon(forwardedBeacon),
            )
            ForwardDirective(
                packet = forwardedPkt,
                wireBytes = CborCodec.encodePacket(forwardedPkt),
                excludePeerAddress = fromPeerAddress,
                forceFlood = true,
            )
        } else {
            null
        }

        return IncomingPacketResult.GatewayBeaconReceived(
            gateway = entity,
            forward = forward,
        )
    }

    private fun handleIncomingReachLease(
        pkt: MrGramPacket,
        fromPeerAddress: String,
        nowSec: Long,
    ): IncomingPacketResult {
        val lease = runCatching { CborCodec.decodeReachLease(pkt.payloadCiphertext) }.getOrNull()
            ?: return IncomingPacketResult.Dropped
        val cleanGwId = com.mrgram.core.protocol.InputSanitizer.sanitizeLabel(lease.gwId, 48)
        if (cleanGwId.isEmpty() || lease.hopDistance !in 0..7 || lease.expiresAt <= nowSec) {
            return IncomingPacketResult.Dropped
        }
        val expectedLeaseTag = lease.serverRoutingToken.copyOf(RotatingTagGenerator.TAG_LENGTH_BYTES)
        if (!pkt.destTag.contentEquals(expectedLeaseTag)) {
            return IncomingPacketResult.Dropped
        }
        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = false)
            ?: return IncomingPacketResult.Dropped
        return IncomingPacketResult.Forward(forward)
    }

    private suspend fun handleIncomingBridgeDeliver(
        pkt: MrGramPacket,
        fromPeerLabel: String,
        fromPeerAddress: String,
        rssi: Int?,
        nowSec: Long,
    ): IncomingPacketResult {
        val myIdentity = identityDao.getIdentity()
        if (myIdentity != null) {
            val myEdPub = runCatching { HexUtils.fromHex(myIdentity.ed25519Pub) }.getOrNull()
            if (myEdPub != null && myEdPub.size == 32) {
                val myLeaseTag = CryptoManager.deriveServerRoutingToken(myEdPub)
                    .copyOf(RotatingTagGenerator.TAG_LENGTH_BYTES)
                if (pkt.destTag.contentEquals(myLeaseTag)) {
                    val innerPkt = runCatching { CborCodec.decodePacket(pkt.payloadCiphertext) }.getOrNull()
                        ?: return IncomingPacketResult.Dropped
                    if (innerPkt.expiresAt < nowSec || innerPkt.type != PacketType.MSG) {
                        return IncomingPacketResult.Dropped
                    }
                    val matchedContact = contactDao.getAllSnapshot().firstOrNull { contact ->
                        val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
                            ?: return@firstOrNull false
                        RotatingTagGenerator.matches(secret, innerPkt.destTag, nowSec)
                    } ?: return IncomingPacketResult.Dropped
                    return decryptAndStoreDirectMsg(
                        pkt = innerPkt,
                        matchedContact = matchedContact,
                        fromPeerLabel = fromPeerLabel,
                        rssi = rssi,
                        nowSec = nowSec,
                        bridgeHopCount = pkt.hopCount + 1,
                    )
                }
            }
        }

        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = false)
        return if (forward != null) {
            IncomingPacketResult.Forward(forward)
        } else {
            IncomingPacketResult.BridgeDeliverFailed(
                msgId = HexUtils.toHex(pkt.msgId),
                destTagHex = HexUtils.toHex(pkt.destTag),
                reason = "HOP_LIMIT_EXCEEDED",
                returnPeerAddress = fromPeerAddress,
            )
        }
    }

    private fun handleIncomingReachFailed(
        pkt: MrGramPacket,
        fromPeerAddress: String,
    ): IncomingPacketResult {
        val payload = runCatching { CborCodec.decodeReachFailed(pkt.payloadCiphertext) }.getOrNull()
            ?: return IncomingPacketResult.Dropped
        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = false)
        return IncomingPacketResult.ReachFailedReceived(payload = payload, forward = forward)
    }

    private fun buildForwardDirective(
        pkt: MrGramPacket,
        excludePeerAddress: String,
        forceFlood: Boolean,
    ): ForwardDirective? {
        if (pkt.hopLimit <= 0) return null
        val forwarded = pkt.copy(
            hopCount = pkt.hopCount + 1,
            hopLimit = pkt.hopLimit - 1,
        )
        val wireBytes = CborCodec.encodePacket(forwarded)
        return ForwardDirective(
            packet = forwarded,
            wireBytes = wireBytes,
            excludePeerAddress = excludePeerAddress,
            forceFlood = forceFlood,
        )
    }

    private fun encodeEncryptedMsg(
        contact: ContactEntity,
        msgIdBytes: ByteArray,
        packetIdBytes: ByteArray,
        plaintext: String,
        createdAtSec: Long,
        destTagTimeSec: Long = createdAtSec,
    ): ByteArray {
        val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
        val destTag = RotatingTagGenerator.deriveDestTag(secret, destTagTimeSec)
        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = MrGramPacket.PROTOCOL_VERSION,
                type = PacketType.MSG,
                msgId = msgIdBytes,
                destTag = destTag,
                createdAt = createdAtSec,
            )
        )
        val sealed = CryptoManager.sealXChaCha20(
            sharedSecret = secret,
            plaintext = plaintext.toByteArray(Charsets.UTF_8),
            aad = aad,
        )
        return CborCodec.encodePacket(
            MrGramPacket(
                v = MrGramPacket.PROTOCOL_VERSION,
                type = PacketType.MSG,
                packetId = packetIdBytes,
                msgId = msgIdBytes,
                priority = Priority.TEXT_VOICE,
                hopCount = 0,
                hopLimit = DIRECT_MSG_HOP_LIMIT,
                createdAt = createdAtSec,
                expiresAt = createdAtSec + MESSAGE_TTL_SEC,
                copiesLeft = 1,
                destTag = destTag,
                routeHint = RouteHint.LOCAL,
                powNonce = 0L,
                payloadCiphertext = sealed,
            )
        )
    }

    private fun buildAckPacket(
        contact: ContactEntity,
        msgIdBytes: ByteArray,
        nowSec: Long,
        remoteMetaJson: String? = null,
    ): Pair<MrGramPacket, ByteArray> {
        val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
        val destTag = RotatingTagGenerator.deriveDestTag(secret, nowSec)
        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = MrGramPacket.PROTOCOL_VERSION,
                type = PacketType.ACK,
                msgId = msgIdBytes,
                destTag = destTag,
                createdAt = nowSec,
            )
        )
        val ackPlaintext = if (!remoteMetaJson.isNullOrBlank()) {
            byteArrayOf(DeliveryStatus.DELIVERED.stage.toByte()) + remoteMetaJson.toByteArray(Charsets.UTF_8)
        } else {
            byteArrayOf(DeliveryStatus.DELIVERED.stage.toByte())
        }
        val sealed = CryptoManager.sealXChaCha20(
            sharedSecret = secret,
            plaintext = ackPlaintext,
            aad = aad,
        )
        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.ACK,
            packetId = randomBytes(16),
            msgId = msgIdBytes,
            priority = Priority.CONTROL,
            hopCount = 0,
            hopLimit = DIRECT_MSG_HOP_LIMIT,
            createdAt = nowSec,
            expiresAt = nowSec + ACK_TTL_SEC,
            copiesLeft = 1,
            destTag = destTag,
            routeHint = RouteHint.LOCAL,
            powNonce = 0L,
            payloadCiphertext = sealed,
        )
        return pkt to CborCodec.encodePacket(pkt)
    }

    private fun randomBytes(size: Int): ByteArray = ByteArray(size).also { random.nextBytes(it) }

    companion object {
        const val CLOUD_PEER_ADDRESS = "CLOUD_RELAY"
        const val WIFI_DIRECT_PEER_ADDRESS = "WIFI_DIRECT"
        const val LORA_PEER_ADDRESS = "LORA_SUB_GHZ"
        const val AIR_GAP_PEER_ADDRESS = "AIR_GAP_QR"
        const val BRIDGE_RECEIPT_MARKER: Byte = 0xFE.toByte()
        const val MAX_TEXT_BYTES = 16 * 1024
        const val DIRECT_MSG_HOP_LIMIT = 7
        const val MAX_CHANNEL_HOPS = 4
        const val CHANNEL_POW_BITS = 12
        const val SOS_HOP_LIMIT = 10
        const val SOS_COPIES_LEFT = 5
        private const val MESSAGE_TTL_SEC = 48L * 3600L
        private const val CHANNEL_TTL_SEC = 24L * 3600L
        private const val SOS_TTL_SEC = 24L * 3600L
        private const val ACK_TTL_SEC = 3600L
        private const val ROUTE_RETENTION_SEC = 15L * 60L
        private const val DEFAULT_RSSI = -70
        private val CHANNEL_SALT = "mrgram-channel-v1".toByteArray(Charsets.UTF_8)
        private val SOS_DEST_TAG = ByteArray(12) { 0xFF.toByte() }

        fun normalizeTopic(raw: String): String =
            raw.trim().trimStart('#').lowercase().replace(Regex("[^a-z0-9_-]"), "").take(32)

        fun channelChatId(normalizedTopic: String): String = "chan:$normalizedTopic"

        fun isChannelChatId(chatId: String): Boolean = chatId.startsWith("chan:")

        fun topicFromChatId(chatId: String): String = chatId.removePrefix("chan:")

        fun deriveChannelKey(normalizedTopic: String, channelTag: ByteArray): ByteArray =
            CryptoManager.hkdfSha256(
                ikm = "chan:$normalizedTopic".toByteArray(Charsets.UTF_8),
                salt = CHANNEL_SALT,
                info = channelTag,
                outLen = 32,
            )

        fun channelPowInput(destTag: ByteArray, msgId: ByteArray, createdAtSec: Long): ByteArray {
            val buf = ByteBuffer.allocate(destTag.size + msgId.size + 8).order(ByteOrder.BIG_ENDIAN)
            buf.put(destTag)
            buf.put(msgId)
            buf.putLong(createdAtSec)
            return buf.array()
        }

        fun appendTrace(existingJson: String, stage: String, atSec: Long, note: String): String {
            val arr = runCatching { JSONArray(existingJson) }.getOrElse { JSONArray() }
            arr.put(
                JSONObject()
                    .put("stage", stage)
                    .put("at", atSec)
                    .put("note", note)
            )
            return arr.toString()
        }
    }
}
