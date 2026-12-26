package com.mrgram.core.crypto

import java.nio.ByteBuffer
import java.nio.ByteOrder

/**
 * Generates time-rotating pseudonymous routing tags (1h windows, ±1 clock-skew tolerance)
 * and deterministic BLAKE3 hashes for serverless Crowd Channels (#topic).
 */
object RotatingTagGenerator {
    const val TAG_WINDOW_SECONDS = 3600L
    const val TAG_LENGTH_BYTES = 12

    fun deriveDestTag(sharedRendezvousSecret: ByteArray, unixTimeSec: Long): ByteArray {
        val window = Math.floorDiv(unixTimeSec, TAG_WINDOW_SECONDS)
        val windowBytes = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN).putLong(window).array()
        return CryptoManager.hmacSha256(sharedRendezvousSecret, windowBytes).copyOf(TAG_LENGTH_BYTES)
    }

    fun acceptableTags(sharedRendezvousSecret: ByteArray, unixTimeSec: Long): Set<String> {
        val baseWindow = Math.floorDiv(unixTimeSec, TAG_WINDOW_SECONDS)
        return (-1L..1L).map { delta ->
            val windowBytes = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN).putLong(baseWindow + delta).array()
            HexUtils.toHex(CryptoManager.hmacSha256(sharedRendezvousSecret, windowBytes).copyOf(TAG_LENGTH_BYTES))
        }.toSet()
    }

    fun forwardWindowTags(
        sharedRendezvousSecret: ByteArray,
        unixTimeSec: Long,
        pastHours: Long = 1L,
        futureHours: Long = 48L,
    ): List<String> {
        val baseWindow = Math.floorDiv(unixTimeSec, TAG_WINDOW_SECONDS)
        return (-pastHours..futureHours).map { delta ->
            val windowBytes = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN).putLong(baseWindow + delta).array()
            HexUtils.toHex(CryptoManager.hmacSha256(sharedRendezvousSecret, windowBytes).copyOf(TAG_LENGTH_BYTES))
        }
    }

    fun matches(sharedRendezvousSecret: ByteArray, candidateTag: ByteArray, unixTimeSec: Long): Boolean {
        if (candidateTag.size != TAG_LENGTH_BYTES) return false
        val candidateHex = HexUtils.toHex(candidateTag)
        return acceptableTags(sharedRendezvousSecret, unixTimeSec).contains(candidateHex)
    }

    fun deriveChannelTag(topic: String): ByteArray {
        val normalized = topic.trim().trimStart('#').lowercase()
        val input = "chan:$normalized".toByteArray(Charsets.UTF_8)
        return CryptoManager.blake3(input, TAG_LENGTH_BYTES)
    }
}
