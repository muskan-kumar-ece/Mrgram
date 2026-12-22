package com.mrgram.data.repo

import com.mrgram.core.protocol.BridgeMode
import com.mrgram.data.local.dao.BridgeConfigDao
import com.mrgram.data.local.entities.BridgeConfigEntity
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class BridgeRepository @Inject constructor(
    private val bridgeConfigDao: BridgeConfigDao,
) {
    fun observeConfig(): Flow<BridgeConfigEntity> =
        bridgeConfigDao.observeConfig().map { it ?: BridgeConfigEntity() }

    suspend fun getConfig(): BridgeConfigEntity =
        bridgeConfigDao.getConfig() ?: BridgeConfigEntity()

    suspend fun applyStandardPreset() {
        val current = getConfig()
        bridgeConfigDao.upsert(
            current.copy(
                bridgeMode = BridgeMode.SOS_TEXT.name,
                dailyCapMb = 25,
                unlimitedOnWifi = true,
                batteryFloorPct = 25,
                onboardingDone = true,
            )
        )
    }

    suspend fun applyStrictOfflinePreset() {
        val current = getConfig()
        bridgeConfigDao.upsert(
            current.copy(
                bridgeMode = BridgeMode.OFF.name,
                onboardingDone = true,
            )
        )
    }

    suspend fun updateBridgeSettings(
        mode: BridgeMode? = null,
        dailyCapMb: Int? = null,
        unlimitedOnWifi: Boolean? = null,
        batteryFloorPct: Int? = null,
        codedPhyEnabled: Boolean? = null,
        wifiDirectAuto: Boolean? = null,
    ) {
        val c = getConfig()
        bridgeConfigDao.upsert(
            c.copy(
                bridgeMode = mode?.name ?: c.bridgeMode,
                dailyCapMb = dailyCapMb?.coerceIn(10, 200) ?: c.dailyCapMb,
                unlimitedOnWifi = unlimitedOnWifi ?: c.unlimitedOnWifi,
                batteryFloorPct = batteryFloorPct?.coerceIn(10, 50) ?: c.batteryFloorPct,
                codedPhyEnabled = codedPhyEnabled ?: c.codedPhyEnabled,
                wifiDirectAuto = wifiDirectAuto ?: c.wifiDirectAuto,
            )
        )
    }
}
