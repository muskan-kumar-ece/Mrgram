package com.mrgram.core.protocol

import com.mrgram.core.crypto.CryptoManager

/**
 * Deterministic 256-byte (2048-bit) BLAKE3 Bloom filter matching server/src/protocol/crypto.ts
 * byte-for-byte for compact BLE DTN proximity sync (`BLOOM_REQ` / `BLOOM_RES`).
 */
object BloomFilterCodec {
    const val BLOOM_BYTES = 256
    const val BLOOM_HASHES = 4
    private const val TOTAL_BITS = BLOOM_BYTES * 8

    fun build(ids: Iterable<ByteArray>): ByteArray {
        val bits = ByteArray(BLOOM_BYTES)
        for (id in ids) {
            val digest = CryptoManager.blake3(id, 16)
            for (i in 0 until BLOOM_HASHES) {
                val u16 = ((digest[i * 2].toInt() and 0xFF) shl 8) or (digest[i * 2 + 1].toInt() and 0xFF)
                val bitIdx = u16 % TOTAL_BITS
                val byteIdx = bitIdx ushr 3
                bits[byteIdx] = (bits[byteIdx].toInt() or (1 shl (bitIdx and 7))).toByte()
            }
        }
        return bits
    }

    fun mightContain(bits: ByteArray, id: ByteArray): Boolean {
        if (bits.size != BLOOM_BYTES) return false
        val digest = CryptoManager.blake3(id, 16)
        for (i in 0 until BLOOM_HASHES) {
            val u16 = ((digest[i * 2].toInt() and 0xFF) shl 8) or (digest[i * 2 + 1].toInt() and 0xFF)
            val bitIdx = u16 % TOTAL_BITS
            val byteIdx = bitIdx ushr 3
            if ((bits[byteIdx].toInt() and (1 shl (bitIdx and 7))) == 0) {
                return false
            }
        }
        return true
    }
}
