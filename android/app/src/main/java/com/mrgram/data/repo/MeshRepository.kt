package com.mrgram.data.repo

import com.mrgram.data.local.dao.DtnOutboxDao
import com.mrgram.data.local.dao.GatewayDao
import com.mrgram.data.local.dao.NeighborRouteDao
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import kotlinx.coroutines.flow.Flow
import javax.inject.Inject
import javax.inject.Singleton

/**
 * UI-facing read/command boundary for mesh state.
 * Screens never call BLE, Wi-Fi Direct, or WebSocket APIs directly.
 * Live daemon loops populate these tables starting in Step 2.
 */
@Singleton
class MeshRepository @Inject constructor(
    private val neighborRouteDao: NeighborRouteDao,
    private val gatewayDao: GatewayDao,
    private val dtnOutboxDao: DtnOutboxDao,
) {
    fun observeNeighborRoutes(): Flow<List<NeighborRouteEntity>> = neighborRouteDao.observeAll()
    fun observeGateways(): Flow<List<GatewayEntity>> = gatewayDao.observeAll()
    fun observeDtnCount(): Flow<Int> = dtnOutboxDao.observeCount()

    suspend fun clearDtnCache() {
        dtnOutboxDao.clearAll()
    }
}
