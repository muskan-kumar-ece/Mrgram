package com.mrgram.core.crypto

import java.nio.ByteBuffer
import java.nio.ByteOrder

/**
 * Lightweight Hashcash-style Proof-of-Work stamp for public Crowd Channel broadcasts
 * and unaddressed discovery floods (anti-spam defense per MRGRAM_ARCHITECTURE.md §8).
 */
object PowStamp {
    const val DEFAULT_DIFFICULTY_BITS = 14

    fun computeNonce(payload: ByteArray, difficultyBits: Int = DEFAULT_DIFFICULTY_BITS): Long {
        require(difficultyBits in 1..28) { "difficultyBits must be in 1..28" }
        var nonce = 0L
        val buf = ByteBuffer.allocate(payload.size + 8).order(ByteOrder.BIG_ENDIAN)
        while (true) {
            buf.clear()
            buf.put(payload)
            buf.putLong(nonce)
            val hash = CryptoManager.blake3(buf.array(), 32)
            if (hasLeadingZeroBits(hash, difficultyBits)) return nonce
            nonce++
        }
    }

    fun verify(payload: ByteArray, nonce: Long, difficultyBits: Int = DEFAULT_DIFFICULTY_BITS): Boolean {
        if (difficultyBits !in 1..28 || nonce < 0L) return false
        val buf = ByteBuffer.allocate(payload.size + 8).order(ByteOrder.BIG_ENDIAN)
        buf.put(payload)
        buf.putLong(nonce)
        return hasLeadingZeroBits(CryptoManager.blake3(buf.array(), 32), difficultyBits)
    }

    private fun hasLeadingZeroBits(bytes: ByteArray, requiredBits: Int): Boolean {
        var remaining = requiredBits
        for (b in bytes) {
            val v = b.toInt() and 0xFF
            if (remaining >= 8) {
                if (v != 0) return false
                remaining -= 8
            } else {
                val mask = (0xFF shl (8 - remaining)) and 0xFF
                return (v and mask) == 0
            }
        }
        return true
    }
}
