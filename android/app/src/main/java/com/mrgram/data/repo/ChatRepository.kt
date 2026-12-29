package com.mrgram.data.repo

import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.data.local.dao.ContactDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.local.entities.MessageEntity
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.combine
import javax.inject.Inject
import javax.inject.Singleton

sealed class QrPairResult {
    data class Success(val contact: ContactEntity) : QrPairResult()
    data class Failure(val reason: String) : QrPairResult()
}

sealed class AirGapIngestResult {
    data class DeliveredToMe(val chatId: String, val senderName: String) : AirGapIngestResult()
    data class ChannelDelivered(val topic: String) : AirGapIngestResult()
    data class ParkedForRelay(val msgId: String, val newlyParked: Boolean) : AirGapIngestResult()
    data class AlreadyCarried(val msgId: String) : AirGapIngestResult()
    data class Rejected(val reason: String) : AirGapIngestResult()
}

data class ChatListItem(
    val userId: String,
    val displayName: String,
    val verifiedViaQr: Boolean,
    val lastMessagePreview: String,
    val lastTimestampSec: Long?,
    val unreadCount: Int,
    val reachabilityLabel: String,
    val isDirectlyReachable: Boolean,
)

@Singleton
class ChatRepository @Inject constructor(
    private val contactDao: ContactDao,
    private val messageDao: MessageDao,
    private val identityRepository: IdentityRepository,
    private val directMessageEngine: DirectMessageEngine,
    private val daemonController: DaemonController,
    private val meshRepository: MeshRepository,
    private val fileTransferDao: com.mrgram.data.local.dao.FileTransferDao? = null,
    private val fileTransferManager: com.mrgram.daemon.FileTransferManager? = null,
    private val mediaProcessor: com.mrgram.daemon.media.MediaProcessor? = null,
    private val dtnSyncLoop: com.mrgram.daemon.DtnSyncLoop? = null,
) {
    constructor(
        contactDao: ContactDao,
        messageDao: MessageDao,
        identityRepository: IdentityRepository,
        directMessageEngine: DirectMessageEngine,
        daemonController: DaemonController,
        meshRepository: MeshRepository,
    ) : this(contactDao, messageDao, identityRepository, directMessageEngine, daemonController, meshRepository, null, null, null, null)

    fun observeContacts(): Flow<List<ContactEntity>> = contactDao.observeAll()

    fun observeContact(userId: String): Flow<ContactEntity?> = contactDao.observeById(userId)

    fun observeMessages(chatId: String): Flow<List<MessageEntity>> = messageDao.observeForChat(chatId)

    fun observeMessage(msgId: String): Flow<MessageEntity?> = messageDao.observeById(msgId)

    fun observeFileTransfersByMsgId(): Flow<Map<String, com.mrgram.data.local.entities.FileTransferEntity>> =
        (fileTransferDao?.observeAll() ?: kotlinx.coroutines.flow.flowOf(emptyList())).let { flow ->
            kotlinx.coroutines.flow.combine(flow) { arr ->
                arr[0].associateBy { it.msgId }
            }
        }

    suspend fun getContact(userId: String): ContactEntity? = contactDao.getById(userId)

    fun observeChatListItems(): Flow<List<ChatListItem>> = combine(
        contactDao.observeAll(),
        messageDao.observeAllDirectDesc(),
        meshRepository.nearbyPeers,
        meshRepository.observeNeighborRoutes(),
        combine(
            meshRepository.cloudConnected,
            meshRepository.onlineContactTokens,
            meshRepository.observeGateways(),
        ) { cloud, onlineTokens, gateways ->
            Triple(cloud, onlineTokens, gateways)
        },
    ) { contacts, messagesDesc, peers, routes, (cloud, onlineTokens, gateways) ->
        val nowSec = System.currentTimeMillis() / 1000L
        val byChat = messagesDesc.groupBy { it.chatId }
        val hasDirectPeers = peers.isNotEmpty()
        val hasActiveBridge = gateways.any { it.expiresAt > nowSec }
        val freshRoutesByTag = routes
            .filter { !it.destTag.startsWith("ack:") && (nowSec - it.lastSeenAt) <= 900L }
            .associateBy { it.destTag }

        contacts.map { contact ->
            val thread = byChat[contact.userId].orEmpty()
            val latest = thread.firstOrNull() // already DESC
            val unread = thread.count { it.unread }
            val isContactOnline = cloud &&
                !contact.serverRoutingToken.isNullOrBlank() &&
                onlineTokens.contains(contact.serverRoutingToken.lowercase())

            val matchedRoute = runCatching {
                val secret = HexUtils.fromHex(contact.sharedRendezvousSecret)
                com.mrgram.core.crypto.RotatingTagGenerator.acceptableTags(secret, nowSec)
                    .mapNotNull { freshRoutesByTag[it] }
                    .minByOrNull { it.hopCount }
            }.getOrNull()

            val reachLabel = when {
                isContactOnline -> "Online"
                matchedRoute != null && matchedRoute.hopCount <= 1 -> "Direct BT"
                matchedRoute != null -> "${matchedRoute.hopCount} BT hops"
                hasActiveBridge && hasDirectPeers -> "Via Bridge"
                hasDirectPeers -> "BT Mesh"
                cloud -> "Cloud Standby"
                else -> "DTN Queued"
            }

            ChatListItem(
                userId = contact.userId,
                displayName = contact.displayName,
                verifiedViaQr = contact.verifiedViaQr,
                lastMessagePreview = formatChatPreview(latest),
                lastTimestampSec = latest?.timestamp,
                unreadCount = unread,
                reachabilityLabel = reachLabel,
                isDirectlyReachable = isContactOnline || hasDirectPeers || matchedRoute != null,
            )
        }.sortedByDescending { it.lastTimestampSec ?: 0L }
    }

    private fun formatChatPreview(latest: MessageEntity?): String {
        if (latest == null) return "QR-verified · Start encrypted chat"
        return when (latest.mediaType) {
            com.mrgram.core.protocol.MediaKind.IMAGE.name -> {
                val name = com.mrgram.core.protocol.StructuredMediaCodec.decodeLocalFileOrNull(latest.bodyOrMediaRef)?.fileName
                if (name != null) "Photo · $name" else "Photo"
            }
            com.mrgram.core.protocol.MediaKind.FILE.name -> {
                val name = com.mrgram.core.protocol.StructuredMediaCodec.decodeLocalFileOrNull(latest.bodyOrMediaRef)?.fileName
                if (name != null) "File · $name" else "Encrypted File"
            }
            com.mrgram.core.protocol.MediaKind.VOICE.name -> "Voice Note (5s)"
            com.mrgram.core.protocol.MediaKind.LOCATION.name -> "Location Pin"
            else -> latest.bodyOrMediaRef
        }
    }

    suspend fun sendDirectText(contactId: String, text: String): String {
        val frame = kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.Default) {
            directMessageEngine.prepareOutboundText(contactId, text)
        }
        daemonController.enqueueRoutedFrame(frame)
        return frame.msgId
    }

    suspend fun sendVoiceNote(
        contactId: String,
        mimeType: String,
        durationMs: Int,
        audioBytes: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): String {
        val proc = mediaProcessor ?: error("MediaProcessor unavailable")
        val tempHex = HexUtils.toHex(java.security.SecureRandom().let { r -> ByteArray(16).also { r.nextBytes(it) } })
        val localPath = proc.saveVoiceBytes(tempHex, mimeType, audioBytes)
        val frame = kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.Default) {
            directMessageEngine.prepareOutboundVoice(contactId, mimeType, durationMs, audioBytes, localPath, nowSec)
        }
        daemonController.enqueueRoutedFrame(frame)
        return frame.msgId
    }

    suspend fun sendLocationPin(
        contactId: String,
        latitude: Double,
        longitude: Double,
        accuracyMeters: Int = 0,
        label: String = "Shared Location Pin",
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): String {
        val frame = kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.Default) {
            directMessageEngine.prepareOutboundLocation(contactId, latitude, longitude, accuracyMeters, label, nowSec)
        }
        daemonController.enqueueRoutedFrame(frame)
        return frame.msgId
    }

    suspend fun sendAttachmentBytes(
        contactId: String,
        fileName: String,
        mimeType: String,
        rawBytes: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): String {
        val proc = mediaProcessor ?: error("MediaProcessor unavailable")
        val ftMgr = fileTransferManager ?: error("FileTransferManager unavailable")
        val idHex = HexUtils.toHex(java.security.SecureRandom().let { r -> ByteArray(16).also { r.nextBytes(it) } })
        val file = proc.copySourceIntoPrivateMedia(idHex, fileName, rawBytes)
        val thumb = if (mimeType.startsWith("image/", ignoreCase = true)) {
            proc.createWebpThumbnailFromFile(file)
        } else ByteArray(0)
        val offerFrame = ftMgr.initiateOutgoingTransfer(contactId, fileName, mimeType, file, thumb, nowSec = nowSec)
        daemonController.enqueueRoutedFrame(offerFrame)
        return offerFrame.msgId
    }

    suspend fun sendAttachmentStream(
        contactId: String,
        fileName: String,
        mimeType: String,
        openStream: () -> java.io.InputStream?,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): String {
        val proc = mediaProcessor ?: error("MediaProcessor unavailable")
        val ftMgr = fileTransferManager ?: error("FileTransferManager unavailable")
        val idHex = HexUtils.toHex(java.security.SecureRandom().let { r -> ByteArray(16).also { r.nextBytes(it) } })
        val file = kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
            val stream = openStream() ?: error("Unable to read selected file")
            stream.use { ins -> proc.copyStreamIntoPrivateMedia(idHex, fileName, ins) }
        }
        val thumb = if (mimeType.startsWith("image/", ignoreCase = true)) {
            proc.createWebpThumbnailFromFile(file)
        } else ByteArray(0)
        val offerFrame = ftMgr.initiateOutgoingTransfer(contactId, fileName, mimeType, file, thumb, nowSec = nowSec)
        daemonController.enqueueRoutedFrame(offerFrame)
        return offerFrame.msgId
    }

    fun requestFileResume(msgIdOrTransferId: String) {
        daemonController.requestFileResume(msgIdOrTransferId)
    }

    suspend fun retryMessage(
        msgId: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Result<Unit> = runCatching {
        val myUid = identityRepository.getIdentity()?.uid ?: error("Identity missing")
        val msg = messageDao.getById(msgId) ?: error("Message not found")
        require(!msg.isChannel) { "Channel broadcasts cannot be manually retried" }
        require(msg.senderId == myUid) { "Only outbound messages can be retried" }
        require(DeliveryStatus.fromNameOrDefault(msg.status) != DeliveryStatus.DELIVERED) {
            "Message already delivered"
        }
        if (msg.mediaType == com.mrgram.core.protocol.MediaKind.IMAGE.name ||
            msg.mediaType == com.mrgram.core.protocol.MediaKind.FILE.name
        ) {
            directMessageEngine.recordManualRetryTrace(msgId, nowSec)
            daemonController.requestFileResume(msgId)
            return@runCatching
        }
        val frame = kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.Default) {
            directMessageEngine.buildWireBytesForMessage(msg, nowSec)
        } ?: error("Contact keys missing for retry")
        directMessageEngine.recordManualRetryTrace(msgId, nowSec)
        daemonController.enqueueRoutedFrame(frame)
    }

    suspend fun exportAirGapQrUri(
        msgId: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Result<String> = runCatching {
        val myUid = identityRepository.getIdentity()?.uid ?: error("Identity missing")
        val msg = messageDao.getById(msgId) ?: error("Message not found")
        require(!msg.isChannel) { "Channel posts use PoW broadcast instead of private Air-Gap QR" }
        require(msg.senderId == myUid) { "Only outbound messages can be exported as Air-Gap QR" }
        require(
            msg.mediaType != com.mrgram.core.protocol.MediaKind.IMAGE.name &&
                msg.mediaType != com.mrgram.core.protocol.MediaKind.FILE.name
        ) {
            "Large files exceed QR byte capacity; export compact text/location/voice messages only"
        }
        val frame = kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.Default) {
            directMessageEngine.buildWireBytesForMessage(msg, nowSec)
        } ?: error("Contact keys unavailable for Air-Gap QR export")
        val pkt = CborCodec.decodePacket(frame.wireBytes)
        val dtnWire = CborCodec.encodePacket(
            pkt.copy(
                routeHint = com.mrgram.core.protocol.RouteHint.DTN,
                copiesLeft = maxOf(pkt.copiesLeft, 2),
            )
        )
        com.mrgram.core.protocol.AirGapQrCodec.encodePacketUri(dtnWire)
    }

    suspend fun ingestAirGapPacketUri(
        rawUri: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): AirGapIngestResult {
        val (pkt, wireBytes) = try {
            com.mrgram.core.protocol.AirGapQrCodec.decodePacketUri(rawUri)
        } catch (e: Exception) {
            return AirGapIngestResult.Rejected(e.message ?: "Invalid Air-Gap QR packet")
        }
        if (pkt.expiresAt < nowSec) {
            return AirGapIngestResult.Rejected("Air-Gap QR bundle has expired.")
        }
        val msgIdHex = HexUtils.toHex(pkt.msgId)
        return when (
            val res = directMessageEngine.handleIncomingFrame(
                rawBytes = wireBytes,
                fromPeerLabel = "Air-Gap QR",
                fromPeerAddress = DirectMessageEngine.AIR_GAP_PEER_ADDRESS,
                nowSec = nowSec,
            )
        ) {
            is com.mrgram.daemon.IncomingPacketResult.MessageReceived -> {
                daemonController.enqueueRoutedFrame(
                    com.mrgram.daemon.OutboundFrame(
                        msgId = msgIdHex,
                        packetId = HexUtils.toHex(res.ackPacket.packetId),
                        wireBytes = res.ackWireBytes,
                        priority = res.ackPacket.priority,
                        destTagHex = HexUtils.toHex(res.ackPacket.destTag),
                        packetType = com.mrgram.core.protocol.PacketType.ACK,
                        createdAtSec = nowSec,
                    )
                )
                AirGapIngestResult.DeliveredToMe(res.message.chatId, res.senderName)
            }
            is com.mrgram.daemon.IncomingPacketResult.ChannelMessageReceived -> {
                AirGapIngestResult.ChannelDelivered(res.topic)
            }
            is com.mrgram.daemon.IncomingPacketResult.DtnBundleReceived -> {
                val parked = dtnSyncLoop?.storeIncomingBundle(
                    rawBytes = res.rawBytes,
                    nowSec = nowSec,
                ) ?: false
                daemonController.notifyOutboundQueued(msgIdHex)
                AirGapIngestResult.ParkedForRelay(HexUtils.toHex(res.packet.msgId), parked)
            }
            is com.mrgram.daemon.IncomingPacketResult.SosReceived -> {
                val parked = dtnSyncLoop?.storeIncomingBundle(wireBytes, nowSec = nowSec) ?: false
                daemonController.notifyOutboundQueued(msgIdHex)
                AirGapIngestResult.ParkedForRelay(msgIdHex, parked)
            }
            is com.mrgram.daemon.IncomingPacketResult.Forward -> {
                val parked = dtnSyncLoop?.storeIncomingBundle(res.directive.wireBytes, nowSec = nowSec) ?: false
                daemonController.notifyOutboundQueued(msgIdHex)
                AirGapIngestResult.ParkedForRelay(msgIdHex, parked)
            }
            else -> {
                val validPow = pkt.powNonce == 0L || com.mrgram.core.crypto.PowStamp.verify(
                    DirectMessageEngine.channelPowInput(pkt.destTag, pkt.msgId, pkt.createdAt),
                    pkt.powNonce,
                    DirectMessageEngine.CHANNEL_POW_BITS,
                )
                if (validPow && pkt.createdAt <= nowSec + 300L) {
                    daemonController.notifyOutboundQueued(msgIdHex)
                    AirGapIngestResult.AlreadyCarried(msgIdHex)
                } else {
                    AirGapIngestResult.Rejected("Invalid Air-Gap QR bundle (bad stamp or clock skew).")
                }
            }
        }
    }

    suspend fun markChatRead(chatId: String) {
        messageDao.markChatRead(chatId)
    }

    /**
     * Verifies a scanned offline QR URI (Ed25519 signature + UID binding),
     * derives the symmetric X25519 shared rendezvous secret, and persists the contact
     * with verified_via_qr = true.
     */
    suspend fun pairFromQrUri(
        qrUri: String,
        nowEpochSec: Long = System.currentTimeMillis() / 1000L,
    ): QrPairResult {
        val myIdentity = identityRepository.getIdentity()
            ?: return QrPairResult.Failure("Create your offline identity first.")
        val mySecrets = identityRepository.getVaultSecrets()
            ?: return QrPairResult.Failure("Local private keys unavailable.")

        val payload = try {
            CborCodec.decodeQrUri(qrUri)
        } catch (e: Exception) {
            return QrPairResult.Failure("Invalid MrGram QR code format: ${e.message}")
        }

        val peerUidHex = HexUtils.toHex(payload.uid)
        if (peerUidHex == myIdentity.uid) {
            return QrPairResult.Failure("That is your own QR code.")
        }

        val expectedUidHex = HexUtils.toHex(CryptoManager.blake3(payload.ed25519Pub, 16))
        if (peerUidHex != expectedUidHex) {
            return QrPairResult.Failure("QR identity mismatch — key may be spoofed.")
        }

        val unsigned = CborCodec.encodeQrContactUnsigned(
            v = payload.v,
            uid = payload.uid,
            name = payload.name,
            ed25519Pub = payload.ed25519Pub,
            x25519Pub = payload.x25519Pub,
        )
        if (!CryptoManager.verifyEd25519(payload.ed25519Pub, unsigned, payload.sig)) {
            return QrPairResult.Failure("Invalid QR signature — contact rejected.")
        }

        val sanitizedName = sanitizeDisplayName(payload.name)
        if (sanitizedName.isEmpty()) {
            return QrPairResult.Failure("QR contact name is empty or contains invalid characters.")
        }

        val sharedSecret = try {
            CryptoManager.deriveSharedRendezvousSecret(
                myX25519Priv = mySecrets.x25519Priv,
                peerX25519Pub = payload.x25519Pub,
                myUid = HexUtils.fromHex(myIdentity.uid),
                peerUid = payload.uid,
            )
        } catch (e: Exception) {
            return QrPairResult.Failure("Invalid peer encryption key: ${e.message}")
        }

        val entity = ContactEntity(
            userId = peerUidHex,
            displayName = sanitizedName,
            handle = null,
            ed25519Pub = HexUtils.toHex(payload.ed25519Pub),
            x25519Pub = HexUtils.toHex(payload.x25519Pub),
            sharedRendezvousSecret = HexUtils.toHex(sharedSecret),
            serverRoutingToken = HexUtils.toHex(
                CryptoManager.deriveServerRoutingToken(payload.ed25519Pub)
            ),
            verifiedViaQr = true,
            addedAt = nowEpochSec,
        )
        contactDao.upsert(entity)
        return QrPairResult.Success(entity)
    }

    suspend fun insertMessageIfNew(message: MessageEntity): Boolean =
        messageDao.insertIgnore(message) != -1L

    companion object {
        /** Strips ISO control, format (including bidi override), and line-break characters from untrusted names. */
        fun sanitizeDisplayName(raw: String): String =
            raw.filter { ch ->
                val type = Character.getType(ch)
                type != Character.CONTROL.toInt() &&
                    type != Character.FORMAT.toInt() &&
                    type != Character.LINE_SEPARATOR.toInt() &&
                    type != Character.PARAGRAPH_SEPARATOR.toInt()
            }.trim().replace(Regex("\\s+"), " ").take(32)
    }
}
