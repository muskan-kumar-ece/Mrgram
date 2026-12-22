package com.mrgram.data.repo

import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.dao.DtnOutboxDao
import com.mrgram.data.local.dao.GatewayDao
import com.mrgram.data.local.dao.NeighborRouteDao
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.stateIn
import javax.inject.Inject
import javax.inject.Singleton

enum class BannerTone { GREEN, AMBER, RED }

data class NetworkBannerState(
    val text: String,
    val tone: BannerTone,
    val peerCount: Int,
)

/**
 * UI-facing read/command boundary for mesh state.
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

    val networkBannerState: Flow<NetworkBannerState> = combine(
        _nearbyPeers,
        _bluetoothEnabled,
        _meshRunning,
        dtnOutboxDao.observeCount(),
    ) { peers, btEnabled, running, dtnCount ->
        computeBannerState(peers.size, btEnabled, running, dtnCount)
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

    fun observeNeighborRoutes(): Flow<List<NeighborRouteEntity>> = neighborRouteDao.observeAll()
    fun observeGateways(): Flow<List<GatewayEntity>> = gatewayDao.observeAll()
    fun observeDtnCount(): Flow<Int> = dtnOutboxDao.observeCount()

    suspend fun clearDtnCache() {
        dtnOutboxDao.clearAll()
    }

    companion object {
        fun computeBannerState(
            peerCount: Int,
            btEnabled: Boolean,
            running: Boolean,
            dtnCount: Int,
        ): NetworkBannerState = when {
            !btEnabled -> NetworkBannerState(
                text = "Bluetooth Off · Mesh Paused",
                tone = BannerTone.RED,
                peerCount = 0,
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
