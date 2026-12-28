package com.mrgram.data.repo

import com.mrgram.daemon.BridgePauseReason
import com.mrgram.daemon.ble.BlePhyMode
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.dao.DtnOutboxDao
import com.mrgram.data.local.dao.GatewayDao
import com.mrgram.data.local.dao.NeighborRouteDao
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.map
import javax.inject.Inject
import javax.inject.Singleton

enum class BannerTone { GREEN, AMBER, RED }

data class NetworkBannerState(
    val text: String,
    val tone: BannerTone,
    val peerCount: Int,
)

/**
 * UI-facing read/command boundary for mesh & cloud relay state.
 * Screens never call BLE, Wi-Fi Direct, or WebSocket APIs directly.
 */
@Singleton
class MeshRepository @Inject constructor(
    private val neighborRouteDao: NeighborRouteDao,
    private val gatewayDao: GatewayDao,
    private val dtnOutboxDao: DtnOutboxDao,
) {
    private val _nearbyPeers = MutableStateFlow<List<NearbyPeer>>(emptyList())
    val nearbyPeers: StateFlow<List<NearbyPeer>> = _nearbyPeers.asStateFlow()

    private val _meshRunning = MutableStateFlow(false)
    val meshRunning: StateFlow<Boolean> = _meshRunning.asStateFlow()

    private val _bluetoothEnabled = MutableStateFlow(false)
    val bluetoothEnabled: StateFlow<Boolean> = _bluetoothEnabled.asStateFlow()

    private val _cloudConnected = MutableStateFlow(false)
    val cloudConnected: StateFlow<Boolean> = _cloudConnected.asStateFlow()

    private val _isMeteredCellular = MutableStateFlow(false)
    val isMeteredCellular: StateFlow<Boolean> = _isMeteredCellular.asStateFlow()

    private val _onlineContactTokens = MutableStateFlow<Set<String>>(emptySet())
    val onlineContactTokens: StateFlow<Set<String>> = _onlineContactTokens.asStateFlow()

    private val _bridgePauseReason = MutableStateFlow(BridgePauseReason.OFFLINE)
    val bridgePauseReason: StateFlow<BridgePauseReason> = _bridgePauseReason.asStateFlow()

    private val _batteryPct = MutableStateFlow(-1)
    val batteryPct: StateFlow<Int> = _batteryPct.asStateFlow()

    private val _activeBlePhyMode = MutableStateFlow(BlePhyMode.STANDARD_1M)
    val activeBlePhyMode: StateFlow<BlePhyMode> = _activeBlePhyMode.asStateFlow()

    val networkBannerState: Flow<NetworkBannerState> = combine(
        _nearbyPeers,
        _bluetoothEnabled,
        _meshRunning,
        dtnOutboxDao.observeCount(),
        combine(_cloudConnected, gatewayDao.observeAll()) { cloud, gateways ->
            val nowSec = System.currentTimeMillis() / 1000L
            val bestHop = gateways.firstOrNull { it.expiresAt > nowSec }?.hopCount
            cloud to bestHop
        },
    ) { peers, btEnabled, running, dtnCount, (cloud, bestBridgeHop) ->
        computeBannerState(
            peerCount = peers.size,
            btEnabled = btEnabled,
            running = running,
            dtnCount = dtnCount,
            cloudConnected = cloud,
            nearestBridgeHops = bestBridgeHop,
        )
    }

    fun updateNearbyPeers(peers: List<NearbyPeer>) {
        _nearbyPeers.value = peers
    }

    fun setMeshRunning(running: Boolean) {
        _meshRunning.value = running
    }

    fun setBluetoothEnabled(enabled: Boolean) {
        _bluetoothEnabled.value = enabled
    }

    fun setCloudConnected(connected: Boolean) {
        _cloudConnected.value = connected
    }

    fun setMeteredCellular(metered: Boolean) {
        _isMeteredCellular.value = metered
    }

    fun setOnlineContactTokens(tokens: Set<String>) {
        _onlineContactTokens.value = tokens
    }

    fun setBridgeStatusSnapshot(reason: BridgePauseReason, batteryPct: Int) {
        _bridgePauseReason.value = reason
        _batteryPct.value = batteryPct
    }

    fun setActiveBlePhyMode(mode: BlePhyMode) {
        _activeBlePhyMode.value = mode
    }

    fun observeNeighborRoutes(): Flow<List<NeighborRouteEntity>> = neighborRouteDao.observeAll()
    fun observeGateways(): Flow<List<GatewayEntity>> = gatewayDao.observeAll()
    fun observeDtnCount(): Flow<Int> = dtnOutboxDao.observeCount()
    fun observeDtnSummary(): Flow<com.mrgram.daemon.DtnSummarySnapshot> =
        dtnOutboxDao.observeAll().map { com.mrgram.daemon.DtnSyncLoop.summarize(it) }

    fun observeDtnCopiesLeft(msgId: String): Flow<Int?> =
        dtnOutboxDao.observeAll().map { com.mrgram.daemon.DtnSyncLoop.findCopiesLeftForMsgId(it, msgId) }

    suspend fun clearDtnCache() {
        dtnOutboxDao.clearAll()
    }

    companion object {
        fun computeBannerState(
            peerCount: Int,
            btEnabled: Boolean,
            running: Boolean,
            dtnCount: Int,
            cloudConnected: Boolean = false,
            nearestBridgeHops: Int? = null,
        ): NetworkBannerState = when {
            cloudConnected -> NetworkBannerState(
                text = "Online + Mesh ($peerCount ${if (peerCount == 1) "peer" else "peers"})",
                tone = BannerTone.GREEN,
                peerCount = peerCount,
            )
            !btEnabled -> NetworkBannerState(
                text = "Bluetooth Off · Mesh Paused",
                tone = BannerTone.RED,
                peerCount = 0,
            )
            nearestBridgeHops != null -> NetworkBannerState(
                text = "Offline Mesh · Bridge $nearestBridgeHops ${if (nearestBridgeHops == 1) "hop" else "hops"}",
                tone = BannerTone.AMBER,
                peerCount = peerCount,
            )
            peerCount > 0 -> NetworkBannerState(
                text = "Offline Mesh · $peerCount ${if (peerCount == 1) "peer" else "peers"}",
                tone = BannerTone.AMBER,
                peerCount = peerCount,
            )
            running -> NetworkBannerState(
                text = if (dtnCount > 0) "Blackout DTN · Carrying $dtnCount" else "Offline Mesh · Scanning (0 peers)",
                tone = if (dtnCount > 0) BannerTone.RED else BannerTone.AMBER,
                peerCount = 0,
            )
            else -> NetworkBannerState(
                text = "Mesh Starting…",
                tone = BannerTone.AMBER,
                peerCount = 0,
            )
        }
    }
}
