package com.mrgram.daemon

import com.mrgram.core.protocol.Priority

/**
 * Per-neighbor token bucket + per-sender SOS cooldown protecting relay nodes
 * against 50–100 pkt/s BLE spam floods while allowing Priority-0 SOS Flares through.
 */
class RateLimiter(
    private val capacity: Double = DEFAULT_CAPACITY,
    private val refillTokensPerSec: Double = DEFAULT_REFILL_PER_SEC,
    private val sosCooldownMs: Long = DEFAULT_SOS_COOLDOWN_MS,
) {
    private data class Bucket(var tokens: Double, var lastRefillMs: Long)

    private val neighborBuckets = HashMap<String, Bucket>()
    private val sosLastSeenMs = HashMap<String, Long>()

    @Volatile
    var throttledCount: Long = 0L
        private set

    @Volatile
    var sosCooldownDroppedCount: Long = 0L
        private set

    /**
     * Checks per-neighbor token bucket for normal packets (priority >= 1).
     * Priority 0 (SOS_FLARE) bypasses neighbor rate limits per MRGRAM_ARCHITECTURE.md §8/§11.
     */
    @Synchronized
    fun allowNeighborPacket(
        peerKey: String,
        priority: Int,
        nowMs: Long = System.currentTimeMillis(),
    ): Boolean {
        if (priority == Priority.SOS_FLARE) return true

        val bucket = neighborBuckets.getOrPut(peerKey) { Bucket(capacity, nowMs) }
        val elapsedSec = ((nowMs - bucket.lastRefillMs).coerceAtLeast(0L)) / 1000.0
        if (elapsedSec > 0.0) {
            bucket.tokens = minOf(capacity, bucket.tokens + elapsedSec * refillTokensPerSec)
            bucket.lastRefillMs = nowMs
        }

        return if (bucket.tokens >= 1.0) {
            bucket.tokens -= 1.0
            true
        } else {
            throttledCount++
            false
        }
    }

    /**
     * Bounds Priority-0 SOS Flares to at most once per 60 seconds per sender UID.
     */
    @Synchronized
    fun allowSosFromSender(
        senderUid: String,
        nowMs: Long = System.currentTimeMillis(),
    ): Boolean {
        val last = sosLastSeenMs[senderUid]
        if (last != null && nowMs - last < sosCooldownMs) {
            sosCooldownDroppedCount++
            return false
        }
        sosLastSeenMs[senderUid] = nowMs
        return true
    }

    @Synchronized
    fun pruneStale(nowMs: Long = System.currentTimeMillis(), maxIdleMs: Long = 300_000L) {
        neighborBuckets.entries.removeAll { (_, b) -> nowMs - b.lastRefillMs > maxIdleMs }
        sosLastSeenMs.entries.removeAll { (_, ts) -> nowMs - ts > sosCooldownMs * 2 }
    }

    companion object {
        const val DEFAULT_CAPACITY = 15.0
        const val DEFAULT_REFILL_PER_SEC = 3.0
        const val DEFAULT_SOS_COOLDOWN_MS = 60_000L
    }
}
