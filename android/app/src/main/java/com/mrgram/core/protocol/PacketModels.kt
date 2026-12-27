package com.mrgram.core.protocol

/**
 * Core MrGram v1 wire models matching MRGRAM_ARCHITECTURE.md §9 and test-vectors/cbor_packets.json.
 */
data class MrGramPacket(
    val v: Int = PROTOCOL_VERSION,
    val type: PacketType,
    val packetId: ByteArray, // 16 bytes
    val msgId: ByteArray, // 16 bytes
    val priority: Int, // 0..4
    val hopCount: Int,
    val hopLimit: Int,
    val createdAt: Long,
    val expiresAt: Long,
    val copiesLeft: Int,
    val destTag: ByteArray, // 12 bytes
    val routeHint: RouteHint,
    val powNonce: Long,
    val payloadCiphertext: ByteArray,
) {
    init {
        require(v == PROTOCOL_VERSION) { "Unsupported packet version: $v" }
        require(packetId.size == 16) { "packetId must be 16 bytes, got ${packetId.size}" }
        require(msgId.size == 16) { "msgId must be 16 bytes, got ${msgId.size}" }
        require(destTag.size == 12) { "destTag must be 12 bytes, got ${destTag.size}" }
        require(priority in 0..4) { "priority must be in 0..4, got $priority" }
        require(hopCount >= 0 && hopLimit in 0..MAX_HOP_LIMIT) { "Invalid hop counts: $hopCount/$hopLimit" }
        require(copiesLeft >= 0) { "copiesLeft must be non-negative" }
        require(payloadCiphertext.size <= MAX_PACKET_PAYLOAD_BYTES) {
            "payloadCiphertext exceeds $MAX_PACKET_PAYLOAD_BYTES bytes"
        }
    }

    companion object {
        const val PROTOCOL_VERSION = 1
        const val MAX_HOP_LIMIT = 15
        const val MAX_PACKET_PAYLOAD_BYTES = 32 * 1024
    }
}

data class PacketAadInput(
    val v: Int = MrGramPacket.PROTOCOL_VERSION,
    val type: PacketType,
    val msgId: ByteArray,
    val destTag: ByteArray,
    val createdAt: Long,
)

data class GwBeaconPayload(
    val gwId: String,
    val seq: Long,
    val hopCount: Int,
    val maxHops: Int,
    val acceptsFiles: Boolean,
    val congestionScore: Int,
    val ttlSec: Int,
)

data class ReachLeasePayload(
    val serverRoutingToken: ByteArray, // 16 bytes
    val gwId: String,
    val hopDistance: Int,
    val issuedAt: Long,
    val expiresAt: Long,
    val targetSig: ByteArray, // 64 bytes
) {
    init {
        require(serverRoutingToken.size == 16) { "serverRoutingToken must be 16 bytes" }
        require(targetSig.size == 64) { "targetSig must be 64 bytes" }
    }
}

data class ReachFailedPayload(
    val msgId: ByteArray, // 16 bytes
    val gwId: String,
    val destTag: ByteArray, // 12 bytes
    val reason: String,
) {
    init {
        require(msgId.size == 16) { "msgId must be 16 bytes" }
        require(destTag.size == 12) { "destTag must be 12 bytes" }
        require(reason.length <= 64) { "reason exceeds 64 chars" }
    }
}

data class BloomSyncPayload(
    val bloomBits: ByteArray, // 256 bytes
    val maxBundles: Int, // 1..64
    val freeBytes: Long,
    val minPriority: Int, // 0..4
    val syncSeq: Long,
    val senderNodeId: ByteArray = ByteArray(0), // 0 or 6 bytes (ephemeral BLE node ID)
) {
    init {
        require(bloomBits.size == 256) { "bloomBits must be 256 bytes, got ${bloomBits.size}" }
        require(maxBundles in 1..64) { "maxBundles must be in 1..64, got $maxBundles" }
        require(freeBytes >= 0L) { "freeBytes must be non-negative" }
        require(minPriority in 0..4) { "minPriority must be in 0..4, got $minPriority" }
        require(syncSeq >= 0L) { "syncSeq must be non-negative" }
        require(senderNodeId.isEmpty() || senderNodeId.size == 6) {
            "senderNodeId must be 0 or 6 bytes, got ${senderNodeId.size}"
        }
    }
}

data class FileOfferPayload(
    val transferId: ByteArray, // 16 bytes
    val fileName: String,
    val mimeType: String,
    val totalSize: Long,
    val chunkSize: Int = DEFAULT_CHUNK_BYTES,
    val totalChunks: Int,
    val sha256Root: ByteArray, // 32 bytes
    val thumbWebp: ByteArray = ByteArray(0), // 0..14 KB
    val p2pPort: Int = 0,
    val p2pPin: String = "",
) {
    init {
        require(transferId.size == 16) { "transferId must be 16 bytes" }
        require(fileName.isNotEmpty() && fileName.length <= 128) { "fileName length out of bounds" }
        require(mimeType.isNotEmpty() && mimeType.length <= 64) { "mimeType length out of bounds" }
        require(totalSize in 1L..MAX_FILE_BYTES) { "totalSize out of bounds: $totalSize" }
        require(chunkSize in 1024..MAX_CHUNK_BYTES) { "chunkSize out of bounds: $chunkSize" }
        require(totalChunks in 1..MAX_CHUNKS) { "totalChunks out of bounds: $totalChunks" }
        require(sha256Root.size == 32) { "sha256Root must be 32 bytes" }
        require(thumbWebp.size <= MAX_THUMB_BYTES) { "thumbWebp exceeds 14 KB limit" }
        require(p2pPort in 0..65535) { "p2pPort out of bounds: $p2pPort" }
        require(p2pPin.length <= 32) { "p2pPin exceeds 32 chars" }
    }

    companion object {
        const val MAX_FILE_BYTES = 50L * 1024L * 1024L
        const val MAX_CHUNK_BYTES = 31_744
        const val DEFAULT_CHUNK_BYTES = 30 * 1024
        const val MAX_CHUNKS = 2048
        const val MAX_THUMB_BYTES = 14 * 1024
    }
}

data class FileAcceptPayload(
    val transferId: ByteArray, // 16 bytes
    val haveBitmap: ByteArray, // ceil(totalChunks / 8)
    val wifiDirectSupported: Boolean,
    val p2pPin: String = "",
    val completed: Boolean = false,
    val p2pPort: Int = 0,
) {
    init {
        require(transferId.size == 16) { "transferId must be 16 bytes" }
        require(haveBitmap.size <= (FileOfferPayload.MAX_CHUNKS + 7) / 8) { "haveBitmap length out of bounds" }
        require(p2pPin.length <= 32) { "p2pPin exceeds 32 chars" }
        require(p2pPort in 0..65535) { "p2pPort out of bounds: $p2pPort" }
    }
}

data class FileChunkPayload(
    val transferId: ByteArray, // 16 bytes
    val chunkIndex: Int,
    val chunkSha256: ByteArray, // 32 bytes
    val chunkData: ByteArray, // 1..MAX_CHUNK_BYTES
    val isLast: Boolean,
) {
    init {
        require(transferId.size == 16) { "transferId must be 16 bytes" }
        require(chunkIndex in 0 until FileOfferPayload.MAX_CHUNKS) { "chunkIndex out of bounds: $chunkIndex" }
        require(chunkSha256.size == 32) { "chunkSha256 must be 32 bytes" }
        require(chunkData.isNotEmpty() && chunkData.size <= FileOfferPayload.MAX_CHUNK_BYTES) {
            "chunkData length out of bounds: ${chunkData.size}"
        }
    }
}

data class QrContactPayload(
    val v: Int = MrGramPacket.PROTOCOL_VERSION,
    val uid: ByteArray, // 16 bytes
    val name: String,
    val ed25519Pub: ByteArray, // 32 bytes
    val x25519Pub: ByteArray, // 32 bytes
    val sig: ByteArray, // 64 bytes
) {
    init {
        require(v == MrGramPacket.PROTOCOL_VERSION) { "Unsupported QR version: $v" }
        require(uid.size == 16) { "uid must be 16 bytes" }
        require(name.length in 1..64) { "Invalid contact name length" }
        require(ed25519Pub.size == 32) { "ed25519Pub must be 32 bytes" }
        require(x25519Pub.size == 32) { "x25519Pub must be 32 bytes" }
        require(sig.size == 64) { "sig must be 64 bytes" }
    }
}
