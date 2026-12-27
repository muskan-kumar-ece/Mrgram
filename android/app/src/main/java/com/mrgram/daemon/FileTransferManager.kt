package com.mrgram.daemon

import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.ChunkBitmap
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.FileAcceptPayload
import com.mrgram.core.protocol.FileMediaSummary
import com.mrgram.core.protocol.FileOfferPayload
import com.mrgram.core.protocol.InputSanitizer
import com.mrgram.core.protocol.MediaKind
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.StructuredMediaCodec
import com.mrgram.daemon.media.ChunkWriteOutcome
import com.mrgram.daemon.media.MediaProcessor
import com.mrgram.daemon.p2p.ChunkPipeTransport
import com.mrgram.daemon.p2p.WifiDirectTransport
import com.mrgram.data.local.dao.ContactDao
import com.mrgram.data.local.dao.FileTransferDao
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.local.entities.FileTransferEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.repo.BridgeRepository
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.io.File
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap
import javax.inject.Inject
import javax.inject.Singleton

data class FileAcceptHandlingResult(
    val completed: Boolean,
    val transferIdHex: String = "",
    val missingChunkIndices: List<Int> = emptyList(),
    val missingChunkFrames: List<OutboundFrame> = emptyList(),
    val preferP2p: Boolean = false,
    val p2pPort: Int = 0,
    val peerNameHint: String? = null,
)

/**
 * Coordinates BLE FILE_OFFER / FILE_ACCEPT / FILE_RESUME handshakes and
 * Wi-Fi Direct TCP (with BLE GATT fallback) SHA-256 verified FILE_CHUNK pipes (`S7-H1`..`S7-H6`, `S7.1-H1`..`S7.1-H4`).
 */
@Singleton
class FileTransferManager @Inject constructor(
    private val identityDao: IdentityDao,
    private val contactDao: ContactDao,
    private val messageDao: MessageDao,
    private val fileTransferDao: FileTransferDao,
    private val bridgeRepository: BridgeRepository,
    private val mediaProcessor: MediaProcessor,
    private val directMessageEngine: DirectMessageEngine,
    private val chunkPipeTransport: ChunkPipeTransport,
) {
    private val transferMutex = Mutex()
    private val random = SecureRandom()

    private data class PeerP2pHint(
        val p2pPort: Int,
        val p2pPin: String,
        val senderContactId: String,
    )

    private val peerHints = ConcurrentHashMap<String, PeerP2pHint>()
    private val localPins = ConcurrentHashMap<String, String>()

    suspend fun initiateOutgoingTransfer(
        contactId: String,
        rawFileName: String,
        mimeType: String,
        sourceFile: File,
        thumbnailBytes: ByteArray = ByteArray(0),
        chunkSize: Int = FileOfferPayload.DEFAULT_CHUNK_BYTES,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame {
        val myIdentity = identityDao.getIdentity() ?: error("Identity missing")
        val contact = contactDao.getById(contactId) ?: error("Contact not found: $contactId")
        val safeName = InputSanitizer.sanitizeFileName(rawFileName)
        val cleanMime = InputSanitizer.sanitizeLabel(mimeType, 64).ifBlank { "application/octet-stream" }
        val totalSize = sourceFile.length()
        require(totalSize in 1L..FileOfferPayload.MAX_FILE_BYTES) {
            "File exceeds 50 MB size limit or is empty"
        }
        val clampedChunk = chunkSize.coerceIn(1024, FileOfferPayload.MAX_CHUNK_BYTES)
        val totalChunks = ((totalSize + clampedChunk - 1L) / clampedChunk).toInt()
        require(totalChunks in 1..FileOfferPayload.MAX_CHUNKS) { "Too many file chunks: $totalChunks" }

        val transferIdBytes = ByteArray(16).also { random.nextBytes(it) }
        val transferIdHex = HexUtils.toHex(transferIdBytes)
        val msgIdBytes = ByteArray(16).also { random.nextBytes(it) }
        val msgIdHex = HexUtils.toHex(msgIdBytes)
        val shaRootBytes = mediaProcessor.computeSha256Root(sourceFile)
        val shaRootHex = HexUtils.toHex(shaRootBytes)
        val thumbPath = mediaProcessor.saveThumbnailBytes(transferIdHex, thumbnailBytes)
        val p2pPin = HexUtils.toHex(ByteArray(6).also { random.nextBytes(it) })
        localPins[transferIdHex] = p2pPin

        val isImage = cleanMime.startsWith("image/", ignoreCase = true)
        val mediaKind = if (isImage) MediaKind.IMAGE else MediaKind.FILE
        val summary = FileMediaSummary(
            transferId = transferIdHex,
            fileName = safeName,
            mimeType = cleanMime,
            totalSize = totalSize,
            totalChunks = totalChunks,
            thumbnailPath = thumbPath,
            fullFilePath = sourceFile.absolutePath,
        )

        transferMutex.withLock {
            fileTransferDao.upsert(
                FileTransferEntity(
                    transferId = transferIdHex,
                    msgId = msgIdHex,
                    filePath = sourceFile.absolutePath,
                    sha256Root = shaRootHex,
                    chunkSize = clampedChunk,
                    totalChunks = totalChunks,
                    receivedBitmap = ChunkBitmap.allSet(totalChunks),
                    state = "OFFERED",
                    role = ROLE_SENDER,
                    p2pPort = 0,
                    p2pPin = p2pPin,
                    updatedAt = nowSec,
                )
            )
            messageDao.insertIgnore(
                MessageEntity(
                    msgId = msgIdHex,
                    chatId = contactId,
                    senderId = myIdentity.uid,
                    isChannel = false,
                    bodyOrMediaRef = StructuredMediaCodec.encodeFileLocalRef(summary),
                    mediaType = mediaKind.name,
                    status = DeliveryStatus.QUEUED.name,
                    routeTrace = DirectMessageEngine.appendTrace(
                        "[]",
                        DeliveryStatus.QUEUED.name,
                        nowSec,
                        "File offered ($safeName, $totalChunks chunks)",
                    ),
                    timestamp = nowSec,
                    unread = false,
                )
            )
        }

        val offerPayload = FileOfferPayload(
            transferId = transferIdBytes,
            fileName = safeName,
            mimeType = cleanMime,
            totalSize = totalSize,
            chunkSize = clampedChunk,
            totalChunks = totalChunks,
            sha256Root = shaRootBytes,
            thumbWebp = thumbnailBytes.takeIf { it.size <= FileOfferPayload.MAX_THUMB_BYTES } ?: ByteArray(0),
            p2pPort = 0,
            p2pPin = p2pPin,
        )
        return directMessageEngine.encodeEncryptedFileFrame(
            contact = contact,
            type = PacketType.FILE_OFFER,
            msgIdBytes = msgIdBytes,
            payloadBytes = CborCodec.encodeFileOffer(offerPayload),
            nowSec = nowSec,
        )
    }

    suspend fun handleIncomingFileOffer(
        contact: ContactEntity,
        pkt: MrGramPacket,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        val plain = directMessageEngine.decryptContactPayload(contact, pkt) ?: return null
        val offer = runCatching { CborCodec.decodeFileOffer(plain) }.getOrNull() ?: return null
        val transferIdHex = HexUtils.toHex(offer.transferId)
        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val shaRootHex = HexUtils.toHex(offer.sha256Root)

        val expectedChunks = ((offer.totalSize + offer.chunkSize - 1L) / offer.chunkSize).toInt()
        if (expectedChunks != offer.totalChunks) return null

        val existingCompleted = fileTransferDao.getById(transferIdHex)
        if (existingCompleted != null &&
            existingCompleted.state == "COMPLETED" &&
            ChunkBitmap.isComplete(existingCompleted.receivedBitmap, offer.totalChunks)
        ) {
            val doneAccept = FileAcceptPayload(
                transferId = offer.transferId,
                haveBitmap = ChunkBitmap.toPackedBytes(existingCompleted.receivedBitmap, offer.totalChunks),
                wifiDirectSupported = false,
                p2pPin = existingCompleted.p2pPin.ifEmpty { offer.p2pPin },
                completed = true,
                p2pPort = 0,
            )
            return directMessageEngine.encodeEncryptedFileFrame(
                contact = contact,
                type = PacketType.FILE_ACCEPT,
                msgIdBytes = pkt.msgId,
                payloadBytes = CborCodec.encodeFileAccept(doneAccept),
                nowSec = nowSec,
            )
        }

        if (!mediaProcessor.canStoreIncomingSize(offer.totalSize)) {
            pruneMediaCache(neededHeadroomBytes = offer.totalSize)
            if (!mediaProcessor.canStoreIncomingSize(offer.totalSize)) {
                return null
            }
        }

        val safeName = InputSanitizer.sanitizeFileName(offer.fileName)
        val cleanMime = InputSanitizer.sanitizeLabel(offer.mimeType, 64).ifBlank { "application/octet-stream" }
        val thumbPath = mediaProcessor.saveThumbnailBytes(transferIdHex, offer.thumbWebp)
        val isImage = cleanMime.startsWith("image/", ignoreCase = true)
        val mediaKind = if (isImage) MediaKind.IMAGE else MediaKind.FILE

        val cfg = bridgeRepository.getConfig()
        val p2pEnabled = cfg.wifiDirectAuto && chunkPipeTransport.isP2pSupported()
        val rxP2pPort = if (p2pEnabled) chunkPipeTransport.ensureGroupServerReady() else 0
        peerHints[transferIdHex] = PeerP2pHint(rxP2pPort, offer.p2pPin, contact.userId)

        val existing = transferMutex.withLock {
            val prev = fileTransferDao.getById(transferIdHex)
            if (prev == null) {
                val emptyBits = ChunkBitmap.empty(offer.totalChunks)
                fileTransferDao.upsert(
                    FileTransferEntity(
                        transferId = transferIdHex,
                        msgId = msgIdHex,
                        filePath = mediaProcessor.partFileForTransfer(transferIdHex).absolutePath,
                        sha256Root = shaRootHex,
                        chunkSize = offer.chunkSize,
                        totalChunks = offer.totalChunks,
                        receivedBitmap = emptyBits,
                        state = "TRANSFERRING",
                        role = ROLE_RECEIVER,
                        p2pPort = rxP2pPort,
                        p2pPin = offer.p2pPin,
                        updatedAt = nowSec,
                    )
                )
                val summary = FileMediaSummary(
                    transferId = transferIdHex,
                    fileName = safeName,
                    mimeType = cleanMime,
                    totalSize = offer.totalSize,
                    totalChunks = offer.totalChunks,
                    thumbnailPath = thumbPath,
                )
                messageDao.insertIgnore(
                    MessageEntity(
                        msgId = msgIdHex,
                        chatId = contact.userId,
                        senderId = contact.userId,
                        isChannel = false,
                        bodyOrMediaRef = StructuredMediaCodec.encodeFileLocalRef(summary),
                        mediaType = mediaKind.name,
                        status = DeliveryStatus.RELAYED.name,
                        routeTrace = DirectMessageEngine.appendTrace(
                            "[]",
                            DeliveryStatus.RELAYED.name,
                            nowSec,
                            "Preview thumbnail received ($safeName)",
                        ),
                        timestamp = pkt.createdAt,
                        unread = true,
                    )
                )
                null
            } else {
                fileTransferDao.updateP2pHints(
                    transferId = transferIdHex,
                    p2pPort = rxP2pPort,
                    p2pPin = offer.p2pPin.ifEmpty { prev.p2pPin },
                    updatedAt = nowSec,
                )
                prev
            }
        }

        val currentBitmap = existing?.receivedBitmap ?: ChunkBitmap.empty(offer.totalChunks)
        val isAlreadyDone = existing?.state == "COMPLETED" && ChunkBitmap.isComplete(currentBitmap, offer.totalChunks)
        val accept = FileAcceptPayload(
            transferId = offer.transferId,
            haveBitmap = ChunkBitmap.toPackedBytes(currentBitmap, offer.totalChunks),
            wifiDirectSupported = p2pEnabled && rxP2pPort > 0,
            p2pPin = offer.p2pPin,
            completed = isAlreadyDone,
            p2pPort = rxP2pPort,
        )
        return directMessageEngine.encodeEncryptedFileFrame(
            contact = contact,
            type = PacketType.FILE_ACCEPT,
            msgIdBytes = pkt.msgId,
            payloadBytes = CborCodec.encodeFileAccept(accept),
            nowSec = nowSec,
        )
    }

    suspend fun handleIncomingFileAcceptOrResume(
        contact: ContactEntity,
        pkt: MrGramPacket,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        materializeFrames: Boolean = true,
    ): FileAcceptHandlingResult {
        val plain = directMessageEngine.decryptContactPayload(contact, pkt) ?: return FileAcceptHandlingResult(false)
        val accept = runCatching { CborCodec.decodeFileAccept(plain) }.getOrNull() ?: return FileAcceptHandlingResult(false)
        val transferIdHex = HexUtils.toHex(accept.transferId)

        val ft = fileTransferDao.getById(transferIdHex) ?: return FileAcceptHandlingResult(false)
        val msg = messageDao.getById(ft.msgId) ?: return FileAcceptHandlingResult(false)
        if (msg.chatId != contact.userId) return FileAcceptHandlingResult(false)

        val expectedPin = ft.p2pPin.ifEmpty { localPins[transferIdHex].orEmpty() }
        if (expectedPin.isNotEmpty() && accept.p2pPin != expectedPin) {
            return FileAcceptHandlingResult(false)
        }

        if (accept.completed) {
            transferMutex.withLock {
                fileTransferDao.updateProgress(transferIdHex, ChunkBitmap.allSet(ft.totalChunks), "COMPLETED")
                val latestMsg = messageDao.getById(ft.msgId) ?: return@withLock
                val updatedTrace = DirectMessageEngine.appendTrace(
                    latestMsg.routeTrace,
                    DeliveryStatus.DELIVERED.name,
                    nowSec,
                    "Wi-Fi Direct SHA-256 Verified",
                )
                messageDao.updateStatus(ft.msgId, DeliveryStatus.DELIVERED.name, updatedTrace)
            }
            return FileAcceptHandlingResult(completed = true, transferIdHex = transferIdHex)
        }

        val sourceFile = File(ft.filePath)
        if (!sourceFile.exists()) return FileAcceptHandlingResult(false)

        val peerBitmap = ChunkBitmap.fromPackedBytes(accept.haveBitmap, ft.totalChunks)
        val missing = ChunkBitmap.missingIndices(peerBitmap, ft.totalChunks)
        if (missing.isEmpty()) return FileAcceptHandlingResult(completed = false, transferIdHex = transferIdHex)

        val targetPort = when {
            accept.p2pPort in 1..65535 -> accept.p2pPort
            ft.p2pPort in 1..65535 -> ft.p2pPort
            else -> peerHints[transferIdHex]?.p2pPort ?: 0
        }

        transferMutex.withLock {
            fileTransferDao.updateProgress(transferIdHex, ChunkBitmap.allSet(ft.totalChunks), "TRANSFERRING")
            if (targetPort > 0) {
                fileTransferDao.updateP2pHints(transferIdHex, targetPort, expectedPin, nowSec)
            }
        }

        val frames = if (materializeFrames) {
            buildChunkFrames(ft, contact, accept.transferId, sourceFile, missing, nowSec)
        } else {
            emptyList()
        }

        val cfg = bridgeRepository.getConfig()
        val canUseP2p = accept.wifiDirectSupported && cfg.wifiDirectAuto && targetPort in 1..65535
        return FileAcceptHandlingResult(
            completed = false,
            transferIdHex = transferIdHex,
            missingChunkIndices = missing,
            missingChunkFrames = frames,
            preferP2p = canUseP2p,
            p2pPort = if (canUseP2p) targetPort else 0,
            peerNameHint = contact.displayName,
        )
    }

    private suspend fun buildChunkFrames(
        ft: FileTransferEntity,
        contact: ContactEntity,
        transferIdBytes: ByteArray,
        sourceFile: File,
        indices: List<Int>,
        nowSec: Long,
    ): List<OutboundFrame> {
        val msgIdBytes = HexUtils.fromHex(ft.msgId)
        val frames = ArrayList<OutboundFrame>(indices.size)
        for (idx in indices) {
            val chunkPayload = mediaProcessor.readVerifiedChunk(
                file = sourceFile,
                transferIdBytes = transferIdBytes,
                chunkIndex = idx,
                chunkSize = ft.chunkSize,
                totalChunks = ft.totalChunks,
            )
            frames.add(
                directMessageEngine.encodeEncryptedFileFrame(
                    contact = contact,
                    type = PacketType.FILE_CHUNK,
                    msgIdBytes = msgIdBytes,
                    payloadBytes = CborCodec.encodeFileChunk(chunkPayload),
                    nowSec = nowSec,
                )
            )
        }
        return frames
    }

    suspend fun handleIncomingFileChunk(
        contact: ContactEntity,
        pkt: MrGramPacket,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        val plain = directMessageEngine.decryptContactPayload(contact, pkt) ?: return null
        val chunk = runCatching { CborCodec.decodeFileChunk(plain) }.getOrNull() ?: return null
        val transferIdHex = HexUtils.toHex(chunk.transferId)

        var completeAck: OutboundFrame? = null
        transferMutex.withLock {
            val ft = fileTransferDao.getById(transferIdHex) ?: return@withLock
            val msg = messageDao.getById(ft.msgId) ?: return@withLock
            if (msg.chatId != contact.userId || ft.state == "COMPLETED") return@withLock
            val summary = StructuredMediaCodec.decodeLocalFileOrNull(msg.bodyOrMediaRef) ?: return@withLock

            val result = mediaProcessor.writeVerifiedChunk(
                transferIdHex = transferIdHex,
                rawFileName = summary.fileName,
                chunkPayload = chunk,
                expectedTotalSize = summary.totalSize,
                chunkSize = ft.chunkSize,
                totalChunks = ft.totalChunks,
                expectedSha256RootHex = ft.sha256Root,
                currentBitmap = ft.receivedBitmap,
            )

            when (result.outcome) {
                ChunkWriteOutcome.CHUNK_INVALID_HASH -> return@withLock
                ChunkWriteOutcome.CHUNK_STORED -> {
                    fileTransferDao.updateProgress(transferIdHex, result.updatedBitmap, "TRANSFERRING")
                }
                ChunkWriteOutcome.FAILED_FINAL_HASH -> {
                    fileTransferDao.updateProgress(transferIdHex, result.updatedBitmap, "FAILED_HASH")
                }
                ChunkWriteOutcome.COMPLETED_VERIFIED -> {
                    val finalPath = result.finalFilePath ?: ft.filePath
                    fileTransferDao.completeTransfer(transferIdHex, finalPath, result.updatedBitmap, "COMPLETED")
                    fileTransferDao.updateP2pHints(transferIdHex, ft.p2pPort, ft.p2pPin, nowSec)
                    val updatedRef = StructuredMediaCodec.encodeFileLocalRef(summary.copy(fullFilePath = finalPath))
                    val trace = DirectMessageEngine.appendTrace(
                        msg.routeTrace,
                        DeliveryStatus.DELIVERED.name,
                        nowSec,
                        "Wi-Fi Direct SHA-256 Verified",
                    )
                    messageDao.updateBodyAndStatus(msg.msgId, updatedRef, DeliveryStatus.DELIVERED.name, trace)

                    val ackPayload = FileAcceptPayload(
                        transferId = chunk.transferId,
                        haveBitmap = ChunkBitmap.toPackedBytes(result.updatedBitmap, ft.totalChunks),
                        wifiDirectSupported = true,
                        p2pPin = ft.p2pPin.ifEmpty { peerHints[transferIdHex]?.p2pPin.orEmpty() },
                        completed = true,
                        p2pPort = 0,
                    )
                    completeAck = directMessageEngine.encodeEncryptedFileFrame(
                        contact = contact,
                        type = PacketType.FILE_ACCEPT,
                        msgIdBytes = HexUtils.fromHex(ft.msgId),
                        payloadBytes = CborCodec.encodeFileAccept(ackPayload),
                        nowSec = nowSec,
                    )
                }
            }
        }
        return completeAck
    }

    suspend fun buildResumeFrame(
        msgIdOrTransferId: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame? {
        val ft = fileTransferDao.getById(msgIdOrTransferId)
            ?: fileTransferDao.getByMsgId(msgIdOrTransferId)
            ?: return null
        if (ft.state == "COMPLETED" || ft.state == "FAILED_HASH") return null
        val msg = messageDao.getById(ft.msgId) ?: return null
        val contact = contactDao.getById(msg.chatId) ?: return null

        val myUid = identityDao.getIdentity()?.uid
        if (ft.role == ROLE_SENDER || msg.senderId == myUid) {
            val sourceFile = File(ft.filePath)
            val summary = StructuredMediaCodec.decodeLocalFileOrNull(msg.bodyOrMediaRef) ?: return null
            if (!sourceFile.exists()) return null
            val thumbBytes = summary.thumbnailPath.takeIf { it.isNotBlank() }?.let { path ->
                runCatching { File(path).readBytes() }.getOrNull()
            } ?: ByteArray(0)
            val p2pPin = ft.p2pPin.ifEmpty {
                localPins[ft.transferId] ?: HexUtils.toHex(ByteArray(6).also { random.nextBytes(it) }).also {
                    localPins[ft.transferId] = it
                }
            }
            if (ft.p2pPin.isEmpty()) {
                fileTransferDao.updateP2pHints(ft.transferId, 0, p2pPin, nowSec)
            }
            val offer = FileOfferPayload(
                transferId = HexUtils.fromHex(ft.transferId),
                fileName = summary.fileName,
                mimeType = summary.mimeType,
                totalSize = summary.totalSize,
                chunkSize = ft.chunkSize,
                totalChunks = ft.totalChunks,
                sha256Root = HexUtils.fromHex(ft.sha256Root),
                thumbWebp = thumbBytes.takeIf { it.size <= FileOfferPayload.MAX_THUMB_BYTES } ?: ByteArray(0),
                p2pPort = 0,
                p2pPin = p2pPin,
            )
            return directMessageEngine.encodeEncryptedFileFrame(
                contact = contact,
                type = PacketType.FILE_OFFER,
                msgIdBytes = HexUtils.fromHex(ft.msgId),
                payloadBytes = CborCodec.encodeFileOffer(offer),
                nowSec = nowSec,
            )
        }

        val cfg = bridgeRepository.getConfig()
        val p2pEnabled = cfg.wifiDirectAuto && chunkPipeTransport.isP2pSupported()
        val rxP2pPort = if (p2pEnabled) chunkPipeTransport.ensureGroupServerReady() else 0
        val persistedPin = ft.p2pPin.ifEmpty { peerHints[ft.transferId]?.p2pPin.orEmpty() }
        val resumePayload = FileAcceptPayload(
            transferId = HexUtils.fromHex(ft.transferId),
            haveBitmap = ChunkBitmap.toPackedBytes(ft.receivedBitmap, ft.totalChunks),
            wifiDirectSupported = p2pEnabled && rxP2pPort > 0,
            p2pPin = persistedPin,
            completed = false,
            p2pPort = rxP2pPort,
        )
        transferMutex.withLock {
            fileTransferDao.updateProgress(ft.transferId, ft.receivedBitmap, "TRANSFERRING")
            fileTransferDao.updateP2pHints(ft.transferId, rxP2pPort, persistedPin, nowSec)
        }
        return directMessageEngine.encodeEncryptedFileFrame(
            contact = contact,
            type = PacketType.FILE_RESUME,
            msgIdBytes = HexUtils.fromHex(ft.msgId),
            payloadBytes = CborCodec.encodeFileAccept(resumePayload),
            nowSec = nowSec,
        )
    }

    suspend fun markTransferPaused(transferId: String) {
        transferMutex.withLock {
            val ft = fileTransferDao.getById(transferId) ?: return@withLock
            if (ft.state != "COMPLETED" && ft.state != "FAILED_HASH") {
                fileTransferDao.updateProgress(transferId, ft.receivedBitmap, "PAUSED")
            }
        }
    }

    suspend fun streamMissingChunksOverPreferredTransport(
        transferIdHex: String,
        contact: ContactEntity,
        missingChunkIndices: List<Int>,
        preferP2p: Boolean,
        p2pHost: String = WifiDirectTransport.DEFAULT_GO_IP,
        p2pPort: Int = 0,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        sendBleFallback: suspend (OutboundFrame) -> Boolean,
    ): Int {
        if (missingChunkIndices.isEmpty()) return 0
        val ft = fileTransferDao.getById(transferIdHex) ?: return 0
        val sourceFile = File(ft.filePath)
        if (!sourceFile.exists()) return 0

        val transferIdBytes = HexUtils.fromHex(transferIdHex)
        val msgIdBytes = HexUtils.fromHex(ft.msgId)
        val useP2p = preferP2p && p2pPort in 1..65535
        val resolvedHost = if (useP2p) {
            chunkPipeTransport.groupOwnerHost.value?.takeIf { it.isNotBlank() } ?: p2pHost
        } else ""

        var sentCount = 0
        if (useP2p && resolvedHost.isNotBlank()) {
            var nextCursor = 0
            val p2pSent = chunkPipeTransport.sendFramesOverSession(resolvedHost, p2pPort) { writeFrame ->
                var written = 0
                for (i in missingChunkIndices.indices) {
                    val idx = missingChunkIndices[i]
                    val chunkPayload = mediaProcessor.readVerifiedChunk(
                        file = sourceFile,
                        transferIdBytes = transferIdBytes,
                        chunkIndex = idx,
                        chunkSize = ft.chunkSize,
                        totalChunks = ft.totalChunks,
                    )
                    val frame = directMessageEngine.encodeEncryptedFileFrame(
                        contact = contact,
                        type = PacketType.FILE_CHUNK,
                        msgIdBytes = msgIdBytes,
                        payloadBytes = CborCodec.encodeFileChunk(chunkPayload),
                        nowSec = nowSec,
                    )
                    if (!writeFrame(frame.wireBytes)) break
                    written++
                    nextCursor = i + 1
                }
                written
            }
            sentCount += p2pSent

            // Fallback to BLE only for remaining chunks if persistent P2P session ended early
            for (i in nextCursor until missingChunkIndices.size) {
                val idx = missingChunkIndices[i]
                val chunkPayload = mediaProcessor.readVerifiedChunk(
                    file = sourceFile,
                    transferIdBytes = transferIdBytes,
                    chunkIndex = idx,
                    chunkSize = ft.chunkSize,
                    totalChunks = ft.totalChunks,
                )
                val frame = directMessageEngine.encodeEncryptedFileFrame(
                    contact = contact,
                    type = PacketType.FILE_CHUNK,
                    msgIdBytes = msgIdBytes,
                    payloadBytes = CborCodec.encodeFileChunk(chunkPayload),
                    nowSec = nowSec,
                )
                if (!sendBleFallback(frame)) break
                sentCount++
            }
        } else {
            for (idx in missingChunkIndices) {
                val chunkPayload = mediaProcessor.readVerifiedChunk(
                    file = sourceFile,
                    transferIdBytes = transferIdBytes,
                    chunkIndex = idx,
                    chunkSize = ft.chunkSize,
                    totalChunks = ft.totalChunks,
                )
                val frame = directMessageEngine.encodeEncryptedFileFrame(
                    contact = contact,
                    type = PacketType.FILE_CHUNK,
                    msgIdBytes = msgIdBytes,
                    payloadBytes = CborCodec.encodeFileChunk(chunkPayload),
                    nowSec = nowSec,
                )
                if (!sendBleFallback(frame)) break
                sentCount++
            }
        }

        if (sentCount < missingChunkIndices.size) {
            markTransferPaused(transferIdHex)
        }
        return sentCount
    }

    suspend fun sendChunksOverPreferredTransport(
        frames: List<OutboundFrame>,
        preferP2p: Boolean,
        p2pHost: String = WifiDirectTransport.DEFAULT_GO_IP,
        p2pPort: Int = 0,
        sendBleFallback: suspend (OutboundFrame) -> Boolean,
    ): Int {
        if (frames.isEmpty()) return 0
        var sentCount = 0
        val useP2p = preferP2p && p2pPort in 1..65535
        val resolvedHost = if (useP2p) {
            chunkPipeTransport.groupOwnerHost.value?.takeIf { it.isNotBlank() } ?: p2pHost
        } else ""

        if (useP2p && resolvedHost.isNotBlank()) {
            var nextCursor = 0
            val p2pSent = chunkPipeTransport.sendFramesOverSession(resolvedHost, p2pPort) { writeFrame ->
                var written = 0
                for (i in frames.indices) {
                    if (!writeFrame(frames[i].wireBytes)) break
                    written++
                    nextCursor = i + 1
                }
                written
            }
            sentCount += p2pSent
            for (i in nextCursor until frames.size) {
                if (!sendBleFallback(frames[i])) break
                sentCount++
            }
        } else {
            for (frame in frames) {
                if (!sendBleFallback(frame)) break
                sentCount++
            }
        }
        return sentCount
    }

    suspend fun pruneMediaCache(neededHeadroomBytes: Long = 0L) {
        val activePaths = fileTransferDao.getActiveFilePaths().toSet()
        val evictable = fileTransferDao.getEvictableTransfers()
        val deleted = mediaProcessor.pruneMediaCacheIfNeeded(
            activeFilePaths = activePaths,
            evictableMediaPathsLru = evictable.map { it.filePath },
            neededHeadroomBytes = neededHeadroomBytes,
        )
        if (deleted.isNotEmpty()) {
            val deletedSet = deleted.toSet()
            for (row in evictable) {
                if (row.filePath in deletedSet) {
                    fileTransferDao.clearFilePath(row.transferId)
                }
            }
        }
    }

    companion object {
        const val ROLE_SENDER = "SENDER"
        const val ROLE_RECEIVER = "RECEIVER"
    }
}
