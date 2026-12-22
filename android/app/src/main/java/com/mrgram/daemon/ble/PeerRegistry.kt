package com.mrgram.daemon.ble

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.security.SecureRandom

data class NearbyPeer(
    val ephemeralNodeId: String,
    val bluetoothAddress: String,
    val rssi: Int,
    val isBridge: Boolean,
    val bridgeHopCount: Int,
    val lastSeenMs: Long,
)

/**
 * Pure Kotlin registry of nearby BLE peers with 45-second stale eviction
 * and ephemeral rotating node ID management (zero static identity exposure).
 */
class PeerRegistry(
    private val staleTimeoutMs: Long = BleConstants.STALE_PEER_TIMEOUT_MS,
    private val rotateIntervalMs: Long = BleConstants.NODE_ID_ROTATE_INTERVAL_MS,
) {
    private val random = SecureRandom()
    private val peersByNodeId = LinkedHashMap<String, NearbyPeer>()
    private val _peers = MutableStateFlow<List<NearbyPeer>>(emptyList())
    val peers: StateFlow<List<NearbyPeer>> = _peers.asStateFlow()

    private var currentNodeIdBytes: ByteArray = generateRandomNodeId()
    private var nodeIdGeneratedAtMs: Long = 0L

    @Synchronized
    fun currentEphemeralNodeId(nowMs: Long = System.currentTimeMillis()): ByteArray {
        if (nodeIdGeneratedAtMs == 0L || nowMs - nodeIdGeneratedAtMs >= rotateIntervalMs) {
            currentNodeIdBytes = generateRandomNodeId()
            nodeIdGeneratedAtMs = nowMs
        }
        return currentNodeIdBytes.copyOf()
    }

    @Synchronized
    fun onPeerSeen(
        ephemeralNodeId: String,
        bluetoothAddress: String,
        rssi: Int,
        isBridge: Boolean,
        bridgeHopCount: Int,
        nowMs: Long = System.currentTimeMillis(),
    ): Boolean {
        val isNew = ephemeralNodeId !in peersByNodeId
        peersByNodeId[ephemeralNodeId] = NearbyPeer(
            ephemeralNodeId = ephemeralNodeId,
            bluetoothAddress = bluetoothAddress,
            rssi = rssi,
            isBridge = isBridge,
            bridgeHopCount = bridgeHopCount,
            lastSeenMs = nowMs,
        )
        emitSorted()
        return isNew
    }

    @Synchronized
    fun pruneStale(nowMs: Long = System.currentTimeMillis()): Int {
        val before = peersByNodeId.size
        peersByNodeId.entries.removeAll { (_, peer) -> nowMs - peer.lastSeenMs > staleTimeoutMs }
        val removed = before - peersByNodeId.size
        if (removed > 0) emitSorted()
        return removed
    }

    @Synchronized
    fun snapshotSortedBySignal(): List<NearbyPeer> =
        peersByNodeId.values.sortedByDescending { it.rssi }

    @Synchronized
    fun clear() {
        peersByNodeId.clear()
        emitSorted()
    }

    private fun emitSorted() {
        _peers.value = peersByNodeId.values.sortedByDescending { it.rssi }
    }

    private fun generateRandomNodeId(): ByteArray =
        ByteArray(BleConstants.EPHEMERAL_NODE_ID_BYTES).also { random.nextBytes(it) }
}
