package com.mrgram.data.repo

import com.mrgram.daemon.DaemonController
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.data.local.dao.SosFlareDao
import com.mrgram.data.local.entities.SosFlareEntity
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.withContext
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class SosRepository @Inject constructor(
    private val sosFlareDao: SosFlareDao,
    private val directMessageEngine: DirectMessageEngine,
    private val telemetryProvider: DeviceTelemetryProvider,
    private val daemonController: DaemonController,
) {
    fun observeActiveFlares(nowSec: Long = System.currentTimeMillis() / 1000L): Flow<List<SosFlareEntity>> =
        sosFlareDao.observeActive(nowSec)

    fun observeUnreadIncomingCount(nowSec: Long = System.currentTimeMillis() / 1000L): Flow<Int> =
        sosFlareDao.observeUnreadIncomingCount(nowSec)

    fun readTelemetry(): DeviceTelemetry = telemetryProvider.readSnapshot()

    suspend fun broadcastSosFlare(condition: String): SosFlareEntity {
        val telemetry = telemetryProvider.readSnapshot()
        val (flare, frame) = withContext(Dispatchers.Default) {
            directMessageEngine.prepareSosFlare(condition, telemetry)
        }
        daemonController.enqueueRoutedFrame(frame)
        return flare
    }

    suspend fun acknowledgeAll() {
        sosFlareDao.acknowledgeAll()
    }
}
