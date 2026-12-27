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
