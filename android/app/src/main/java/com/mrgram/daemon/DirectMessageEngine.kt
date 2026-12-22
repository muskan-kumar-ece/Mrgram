package com.mrgram.daemon

import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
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
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.dao.SeenPacketDao
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.local.entities.SeenPacketEntity
import org.json.JSONArray
import org.json.JSONObject
import java.security.SecureRandom
import javax.inject.Inject
import javax.inject.Singleton

data class OutboundFrame(
    val msgId: String,
    val packetId: String,
    val wireBytes: ByteArray,
)

sealed class IncomingPacketResult {
    data object Dropped : IncomingPacketResult()
    data class MessageReceived(
        val message: MessageEntity,
        val senderName: String,
        val isDuplicateMsg: Boolean,
        val ackWireBytes: ByteArray,
    ) : IncomingPacketResult()
    data class AckApplied(val msgId: String) : IncomingPacketResult()
}

/**
 * Pure 1-hop encrypted packet pipeline connecting Step 1 CryptoManager + CborCodec
 * with Room persistence (contacts, messages, seen_packets).
 *
 * Transport-agnostic: works identically with real GattTransport on phones and unit tests on JVM.
 */
@Singleton
class DirectMessageEngine @Inject constructor(
    private val identityDao: IdentityDao,
    private val contactDao: ContactDao,
    private val messageDao: MessageDao,
    private val seenPacketDao: SeenPacketDao,
) {
    private val random = SecureRandom()

    suspend fun prepareOutboundText(
        contactId: String,
        plaintext: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame {
        val cleanText = plaintext.trim()
        require(cleanText.isNotEmpty()) { "Message text cannot be empty" }
        require(cleanText.toByteArray(Charsets.UTF_8).size <= MAX_TEXT_BYTES) {
            "Message exceeds $MAX_TEXT_BYTES UTF-8 bytes for 1-hop BLE text"
        }

        val myIdentity = identityDao.getIdentity() ?: error("Identity missing")
        val contact = contactDao.getById(contactId) ?: error("Contact not found: $contactId")

        val msgIdBytes = randomBytes(16)
        val packetIdBytes = randomBytes(16)
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val packetIdHex = HexUtils.toHex(packetIdBytes)

        val wireBytes = encodeEncryptedMsg(
            contact = contact,
            msgIdBytes = msgIdBytes,
            packetIdBytes = packetIdBytes,
            plaintext = cleanText,
            createdAtSec = nowSec,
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
        return OutboundFrame(msgId = msgIdHex, packetId = packetIdHex, wireBytes = wireBytes)
    }

    /** Re-encodes an existing QUEUED outbound message for retry after app restart or peer appearance. */
    suspend fun buildWireBytesForMessage(
        message: MessageEntity,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        val contact = contactDao.getById(message.chatId) ?: return null
        val msgIdBytes = HexUtils.fromHex(message.msgId)
        if (msgIdBytes.size != 16) return null
        val packetIdBytes = randomBytes(16)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        val wireBytes = encodeEncryptedMsg(
            contact = contact,
            msgIdBytes = msgIdBytes,
            packetIdBytes = packetIdBytes,
            plaintext = message.bodyOrMediaRef,
            createdAtSec = message.timestamp,
            destTagTimeSec = nowSec,
        )
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))
        return OutboundFrame(msgId = message.msgId, packetId = packetIdHex, wireBytes = wireBytes)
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

    suspend fun handleIncomingFrame(
        rawBytes: ByteArray,
        fromPeerLabel: String,
        rssi: Int? = null,
        nowSec: Long = System.currentTimeMillis() / 1000L,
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
            return IncomingPacketResult.Dropped
        }
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))

        return when (pkt.type) {
            PacketType.MSG -> handleIncomingMsg(pkt, fromPeerLabel, rssi, nowSec)
            PacketType.ACK -> handleIncomingAck(pkt, fromPeerLabel, nowSec)
            else -> IncomingPacketResult.Dropped // Multi-hop, Beacon, SOS, DTN arrive in Steps 3-6
        }
    }

    suspend fun pruneOldSeenPackets(nowSec: Long = System.currentTimeMillis() / 1000L) {
        seenPacketDao.pruneOlderThan(nowSec - BleConstants.SEEN_RETENTION_SEC)
    }

    private suspend fun handleIncomingMsg(
        pkt: MrGramPacket,
        fromPeerLabel: String,
        rssi: Int?,
        nowSec: Long,
    ): IncomingPacketResult {
        val contacts = contactDao.getAllSnapshot()
        val matchedContact = contacts.firstOrNull { contact ->
            val secret = runCatching { HexUtils.fromHex(contact.sharedRendezvousSecret) }.getOrNull()
                ?: return@firstOrNull false
            RotatingTagGenerator.matches(secret, pkt.destTag, nowSec)
        } ?: return IncomingPacketResult.Dropped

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
        val trace = appendTrace("[]", DeliveryStatus.DELIVERED.name, nowSec, "Received via $fromPeerLabel$rssiNote")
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
        val ackBytes = buildAckPacket(matchedContact, pkt.msgId, nowSec)
        return IncomingPacketResult.MessageReceived(
            message = entity,
            senderName = matchedContact.displayName,
            isDuplicateMsg = !inserted,
            ackWireBytes = ackBytes,
        )
    }

    private suspend fun handleIncomingAck(
        pkt: MrGramPacket,
        fromPeerLabel: String,
        nowSec: Long,
    ): IncomingPacketResult {
        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val existing = messageDao.getById(msgIdHex) ?: return IncomingPacketResult.Dropped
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
            val updatedTrace = appendTrace(existing.routeTrace, DeliveryStatus.DELIVERED.name, nowSec, "ACK from $fromPeerLabel")
            messageDao.updateStatus(msgIdHex, DeliveryStatus.DELIVERED.name, updatedTrace)
        }
        return IncomingPacketResult.AckApplied(msgIdHex)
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
                hopLimit = 1,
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
    ): ByteArray {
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
        return CborCodec.encodePacket(
            MrGramPacket(
                v = MrGramPacket.PROTOCOL_VERSION,
                type = PacketType.ACK,
                packetId = randomBytes(16),
                msgId = msgIdBytes,
                priority = Priority.CONTROL,
                hopCount = 0,
                hopLimit = 1,
                createdAt = nowSec,
                expiresAt = nowSec + ACK_TTL_SEC,
                copiesLeft = 1,
                destTag = destTag,
                routeHint = RouteHint.LOCAL,
                powNonce = 0L,
                payloadCiphertext = sealed,
            )
        )
    }

    private fun randomBytes(size: Int): ByteArray = ByteArray(size).also { random.nextBytes(it) }

    companion object {
        const val MAX_TEXT_BYTES = 16 * 1024
        private const val MESSAGE_TTL_SEC = 48L * 3600L
        private const val ACK_TTL_SEC = 3600L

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
