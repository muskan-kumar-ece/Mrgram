package com.mrgram.daemon.ble

import com.mrgram.core.crypto.RotatingTagGenerator
import com.mrgram.daemon.OutboundFrame

/**
 * Pure Kotlin tracker preventing wrong-peer blackholes and redundant crypto/seen_packets churn.
 *
 * - Caches sealed OutboundFrame per (msgId, hourWindow) so sweeps reuse identical packet bytes.
 * - Tracks per-(msgId, peerNodeId) last attempt timestamp so un-ACKed messages are sent to
 *   ALL discovered peers (not just the strongest-RSSI one) with a retry backoff window.
 */
class OutboundDeliveryTracker(
    private val retryBackoffMs: Long = DEFAULT_RETRY_BACKOFF_MS,
) {
    private data class CachedFrame(val hourWindow: Long, val frame: OutboundFrame)

    private val attemptedPeers = HashMap<String, MutableMap<String, Long>>()
    private val cachedFrames = HashMap<String, CachedFrame>()

    @Synchronized
    fun selectPeersToAttempt(
        msgId: String,
        candidates: List<NearbyPeer>,
        nowMs: Long,
        backoffMs: Long = retryBackoffMs,
    ): List<NearbyPeer> {
        val attempts = attemptedPeers[msgId] ?: return candidates
        return candidates.filter { peer ->
            val lastAttempt = attempts[peer.ephemeralNodeId] ?: return@filter true
            nowMs - lastAttempt >= backoffMs
        }
    }

    @Synchronized
    fun canAttemptTarget(
        msgId: String,
        targetKey: String,
        nowMs: Long,
        backoffMs: Long,
    ): Boolean {
        val lastAttempt = attemptedPeers[msgId]?.get(targetKey) ?: return true
        return nowMs - lastAttempt >= backoffMs
    }

    @Synchronized
    fun recordAttempt(msgId: String, peerNodeId: String, nowMs: Long) {
        val map = attemptedPeers.getOrPut(msgId) { HashMap() }
        map[peerNodeId] = nowMs
    }

    @Synchronized
    fun getCachedFrame(msgId: String, nowSec: Long): OutboundFrame? {
        val currentWindow = Math.floorDiv(nowSec, RotatingTagGenerator.TAG_WINDOW_SECONDS)
        val cached = cachedFrames[msgId] ?: return null
        return if (cached.hourWindow == currentWindow) cached.frame else null
    }

    @Synchronized
    fun cacheFrame(msgId: String, nowSec: Long, frame: OutboundFrame) {
        val currentWindow = Math.floorDiv(nowSec, RotatingTagGenerator.TAG_WINDOW_SECONDS)
        cachedFrames[msgId] = CachedFrame(currentWindow, frame)
    }

    @Synchronized
    fun markDelivered(msgId: String) {
        attemptedPeers.remove(msgId)
        cachedFrames.remove(msgId)
    }

    @Synchronized
    fun retainOnly(activeMsgIds: Set<String>) {
        attemptedPeers.keys.retainAll(activeMsgIds)
        cachedFrames.keys.retainAll(activeMsgIds)
    }

    companion object {
        const val DEFAULT_RETRY_BACKOFF_MS = 15_000L
    }
}
