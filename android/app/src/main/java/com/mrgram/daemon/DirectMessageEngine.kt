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
    ) : IncomingPacketResult()
    data class GatewayBeaconReceived(
        val gateway: GatewayEntity,
        val forward: ForwardDirective?,
    ) : IncomingPacketResult()
    data class AckApplied(val msgId: String) : IncomingPacketResult()
    data class Forward(val directive: ForwardDirective) : IncomingPacketResult()
}

/**
 * Unified Step 2 + Step 3 + Step 4 packet engine handling:
 * - 1-on-1 E2EE MSG & ACK with multi-hop forwarding (hopLimit=7) & symmetric neighbor_routes
 * - Serverless Crowd Channels (#topic) with HKDF topic sealing & Hashcash PowStamp verification
 * - Priority-0 SOS Flares (GPS + battery %, 60s per-sender cooldown, min_hops deduplication)
 * - Step 4 GW_BEACON gradient updates & Cloud Relay AT_SERVER status tracking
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
) {
    private val random = SecureRandom()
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
            plaintext = message.bodyOrMediaRef,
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
        val existing = messageDao.getById(msgId) ?: return
        val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
        if (currentStage.stage >= DeliveryStatus.RELAYED.stage) return
        val updatedTrace = appendTrace(existing.routeTrace, DeliveryStatus.RELAYED.name, nowSec, "Sent to $peerLabel")
        messageDao.updateStatus(msgId, DeliveryStatus.RELAYED.name, updatedTrace)
    }

    suspend fun markAtServer(
        msgId: String,
        note: String = "Uploaded to Cloud Relay",
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        val existing = messageDao.getById(msgId) ?: return
        val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
        if (currentStage.stage >= DeliveryStatus.AT_SERVER.stage) return
        val updatedTrace = appendTrace(existing.routeTrace, DeliveryStatus.AT_SERVER.name, nowSec, note)
        messageDao.updateStatus(msgId, DeliveryStatus.AT_SERVER.name, updatedTrace)
    }

    suspend fun collectSubscribedDestTags(
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): List<String> = contactDao.getAllSnapshot().flatMap { contact ->
        runCatching {
            val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
            RotatingTagGenerator.acceptableTags(secret, nowSec)
        }.getOrDefault(emptySet())
    }.distinct()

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

        if (pkt.expiresAt < nowSec) {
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

        // Enforce per-neighbor BLE token-bucket rate limiter (Priority 0 SOS & authenticated Cloud Relay bypass BLE cap)
        if (fromPeerAddress != CLOUD_PEER_ADDRESS && !rateLimiter.allowNeighborPacket(fromPeerAddress, pkt.priority, nowMs)) {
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

        // Record BLE reverse paths ("ack:<msgId>") on MSG, and forward dest_tag route on ACK
        if (fromPeerAddress != CLOUD_PEER_ADDRESS) {
            when (pkt.type) {
                PacketType.MSG -> {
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
                PacketType.ACK -> {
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
            PacketType.SOS_FLARE -> handleIncomingSosFlare(pkt, fromPeerAddress, nowSec, nowMs)
            PacketType.MSG -> handleIncomingMsgOrChannel(pkt, fromPeerLabel, fromPeerAddress, rssi, nowSec)
            PacketType.ACK -> handleIncomingAck(pkt, fromPeerLabel, fromPeerAddress, nowSec)
            else -> IncomingPacketResult.Dropped // REACH_LEASE, BLOOM, FILE arrive in Steps 5-7
        }
    }

    suspend fun pruneOldData(nowSec: Long = System.currentTimeMillis() / 1000L) {
        seenPacketDao.pruneOlderThan(nowSec - BleConstants.SEEN_RETENTION_SEC)
        neighborRouteDao?.pruneOlderThan(nowSec - ROUTE_RETENTION_SEC)
        gatewayDao?.pruneExpired(nowSec)
        sosFlareDao?.pruneExpired(nowSec)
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
        fromPeerLabel: String,
        fromPeerAddress: String,
        rssi: Int?,
        nowSec: Long,
    ): IncomingPacketResult {
        // 1. Check 1-on-1 contacts first
        val contacts = contactDao.getAllSnapshot()
        val matchedContact = contacts.firstOrNull { contact ->
            val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
                ?: return@firstOrNull false
            RotatingTagGenerator.matches(secret, pkt.destTag, nowSec)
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

        // 3. Not for us -> relay onward if hopLimit > 0
        val forward = buildForwardDirective(pkt, fromPeerAddress, forceFlood = pkt.powNonce > 0L)
        return if (forward != null) IncomingPacketResult.Forward(forward) else IncomingPacketResult.Dropped
    }

    private suspend fun decryptAndStoreDirectMsg(
        pkt: MrGramPacket,
        matchedContact: ContactEntity,
        fromPeerLabel: String,
        rssi: Int?,
        nowSec: Long,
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

        val body = String(plaintextBytes, Charsets.UTF_8)
        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val rssiNote = if (rssi != null) " (${rssi} dBm)" else ""
        val hopNote = if (pkt.hopCount > 0) " via ${pkt.hopCount + 1} hops" else ""
        val trace = appendTrace("[]", DeliveryStatus.DELIVERED.name, nowSec, "Received from $fromPeerLabel$hopNote$rssiNote")
        val entity = MessageEntity(
            msgId = msgIdHex,
            chatId = matchedContact.userId,
            senderId = matchedContact.userId,
            isChannel = false,
            bodyOrMediaRef = body,
            mediaType = "TEXT",
            status = DeliveryStatus.DELIVERED.name,
            routeTrace = trace,
            timestamp = pkt.createdAt,
            unread = true,
        )
        val inserted = messageDao.insertIgnore(entity) != -1L
        val (ackPkt, ackBytes) = buildAckPacket(matchedContact, pkt.msgId, nowSec)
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
        // Require valid Hashcash PowStamp on all Crowd Channel broadcasts (line 413 verified powNonce > 0)
        if (pkt.powNonce <= 0L) return null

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

        val contact = contactDao.getById(existing.chatId) ?: return IncomingPacketResult.Dropped
        val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
            ?: return IncomingPacketResult.Dropped
        if (!RotatingTagGenerator.matches(secret, pkt.destTag, nowSec)) {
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

        val currentStage = DeliveryStatus.fromNameOrDefault(existing.status)
        if (currentStage.stage < DeliveryStatus.DELIVERED.stage) {
            val hopText = if (pkt.hopCount > 0) " (${pkt.hopCount + 1} hops)" else ""
            val updatedTrace = appendTrace(existing.routeTrace, DeliveryStatus.DELIVERED.name, nowSec, "ACK from $fromPeerLabel$hopText")
            messageDao.updateStatus(msgIdHex, DeliveryStatus.DELIVERED.name, updatedTrace)
        }
        return IncomingPacketResult.AckApplied(msgIdHex)
    }

    private suspend fun handleIncomingSosFlare(
        pkt: MrGramPacket,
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
        val sealed = CryptoManager.sealXChaCha20(
            sharedSecret = secret,
            plaintext = byteArrayOf(DeliveryStatus.DELIVERED.stage.toByte()),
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
