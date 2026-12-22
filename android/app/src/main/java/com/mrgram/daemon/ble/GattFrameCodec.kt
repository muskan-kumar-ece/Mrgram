package com.mrgram.daemon.ble

import java.io.ByteArrayOutputStream
import java.util.concurrent.atomic.AtomicInteger

/**
 * MTU-agnostic BLE GATT chunk framer supporting packets up to 32 KB even at default MTU 23.
 *
 * 6-byte header per chunk:
 * - byte 0: frameId (0..255 rolling)
 * - bytes 1..2: seq (uint16 big-endian, 0..total-1)
 * - bytes 3..4: total (uint16 big-endian, >= 1)
 * - byte 5: flags (reserved = 0; bit 0 = ACK hint)
 *
 * Using 16-bit seq/total avoids the 255-chunk ceiling that would break 32 KB payloads at MTU 23.
 */
object GattFrameCodec {
    const val HEADER_BYTES = 6
    const val FLAG_IS_ACK: Byte = 0x01

    private val frameCounter = AtomicInteger(0)

    fun nextFrameId(): Int = frameCounter.getAndIncrement() and 0xFF

    fun usablePayloadBytes(attMtu: Int): Int {
        val rawValueMax = (attMtu - BleConstants.ATT_HEADER_OVERHEAD).coerceAtLeast(HEADER_BYTES + 1)
        return (rawValueMax - HEADER_BYTES).coerceAtLeast(1)
    }

    fun split(
        payload: ByteArray,
        attMtu: Int = BleConstants.DEFAULT_ATT_MTU,
        frameId: Int = nextFrameId(),
        flags: Byte = 0,
    ): List<ByteArray> {
        require(payload.isNotEmpty()) { "Cannot frame empty payload" }
        require(payload.size <= BleConstants.MAX_FRAME_BYTES) {
            "Payload exceeds ${BleConstants.MAX_FRAME_BYTES} bytes: ${payload.size}"
        }
        val chunkPayloadSize = usablePayloadBytes(attMtu)
        val total = (payload.size + chunkPayloadSize - 1) / chunkPayloadSize
        require(total in 1..0xFFFF) { "Chunk count out of uint16 range: $total" }

        val chunks = ArrayList<ByteArray>(total)
        for (seq in 0 until total) {
            val start = seq * chunkPayloadSize
            val end = minOf(start + chunkPayloadSize, payload.size)
            val dataLen = end - start
            val chunk = ByteArray(HEADER_BYTES + dataLen)
            chunk[0] = (frameId and 0xFF).toByte()
            chunk[1] = ((seq ushr 8) and 0xFF).toByte()
            chunk[2] = (seq and 0xFF).toByte()
            chunk[3] = ((total ushr 8) and 0xFF).toByte()
            chunk[4] = (total and 0xFF).toByte()
            chunk[5] = flags
            System.arraycopy(payload, start, chunk, HEADER_BYTES, dataLen)
            chunks.add(chunk)
        }
        return chunks
    }

    data class ChunkHeader(
        val frameId: Int,
        val seq: Int,
        val total: Int,
        val flags: Byte,
    )

    fun parseHeader(chunk: ByteArray): ChunkHeader? {
        if (chunk.size <= HEADER_BYTES) return null
        val frameId = chunk[0].toInt() and 0xFF
        val seq = ((chunk[1].toInt() and 0xFF) shl 8) or (chunk[2].toInt() and 0xFF)
        val total = ((chunk[3].toInt() and 0xFF) shl 8) or (chunk[4].toInt() and 0xFF)
        val flags = chunk[5]
        if (total <= 0 || seq >= total) return null
        return ChunkHeader(frameId, seq, total, flags)
    }
}

/**
 * Stateful per-sender frame reassembler handling out-of-order chunks, duplicates,
 * hard max-size protection, and 10-second stale partial-frame eviction.
 */
class GattFrameReassembler(
    private val maxFrameBytes: Int = BleConstants.MAX_FRAME_BYTES,
    private val timeoutMs: Long = BleConstants.FRAME_REASSEMBLY_TIMEOUT_MS,
    private val maxInFlightFrames: Int = MAX_INFLIGHT_FRAMES,
) {
    private data class InFlightKey(val peerKey: String, val frameId: Int)

    private class InFlightFrame(
        val total: Int,
        var createdAtMs: Long,
        var totalBytes: Int = 0,
        val chunks: MutableMap<Int, ByteArray> = HashMap(),
    )

    private val frames = LinkedHashMap<InFlightKey, InFlightFrame>()

    @Synchronized
    fun onChunk(peerKey: String, chunk: ByteArray, nowMs: Long = System.currentTimeMillis()): ByteArray? {
        evictExpired(nowMs)
        val header = GattFrameCodec.parseHeader(chunk) ?: return null
        val part = chunk.copyOfRange(GattFrameCodec.HEADER_BYTES, chunk.size)
        val key = InFlightKey(peerKey, header.frameId)

        val existing = frames[key]
        if (existing != null && existing.total != header.total) {
            // Frame ID recycled mid-flight with different chunk count; reset cleanly.
            frames.remove(key)
        }
        val frame = frames.getOrPut(key) {
            if (frames.size >= maxInFlightFrames) {
                val oldestKey = frames.entries.minByOrNull { it.value.createdAtMs }?.key
                if (oldestKey != null) frames.remove(oldestKey)
            }
            InFlightFrame(header.total, nowMs)
        }
        frame.createdAtMs = nowMs

        if (header.seq in frame.chunks) {
            // Ignore duplicate chunk cleanly.
            return null
        }

        if (frame.totalBytes + part.size > maxFrameBytes) {
            frames.remove(key)
            return null
        }

        frame.chunks[header.seq] = part
        frame.totalBytes += part.size

        if (frame.chunks.size == frame.total) {
            frames.remove(key)
            val out = ByteArrayOutputStream(frame.totalBytes)
            for (i in 0 until frame.total) {
                out.write(frame.chunks[i] ?: return null)
            }
            return out.toByteArray()
        }
        return null
    }

    companion object {
        const val MAX_INFLIGHT_FRAMES = 16
    }

    @Synchronized
    fun evictExpired(nowMs: Long = System.currentTimeMillis()) {
        val it = frames.entries.iterator()
        while (it.hasNext()) {
            val entry = it.next()
            if (nowMs - entry.value.createdAtMs > timeoutMs) {
                it.remove()
            }
        }
    }

    @Synchronized
    fun activeFrameCount(): Int = frames.size

    @Synchronized
    fun clearPeer(peerKey: String) {
        frames.keys.removeAll { it.peerKey == peerKey }
    }
}
