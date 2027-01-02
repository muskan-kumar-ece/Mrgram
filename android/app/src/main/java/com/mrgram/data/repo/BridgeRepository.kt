package com.mrgram.data.repo

import com.mrgram.core.protocol.BridgeMode
import com.mrgram.data.local.dao.BridgeConfigDao
import com.mrgram.data.local.entities.BridgeConfigEntity
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class BridgeRepository @Inject constructor(
    private val bridgeConfigDao: BridgeConfigDao,
) {
    private val configMutex = Mutex()

    private fun upgradeLegacyServerUrl(config: BridgeConfigEntity): BridgeConfigEntity =
        if (config.serverUrl == "http://10.0.2.2:3000" || config.serverUrl == "http://127.0.0.1:3000") {
            config.copy(serverUrl = BridgeConfigEntity.DEFAULT_SERVER_URL)
        } else {
            config
        }

    private suspend fun getConfigLocked(): BridgeConfigEntity {
        val raw = bridgeConfigDao.getConfig() ?: return BridgeConfigEntity()
        val upgraded = upgradeLegacyServerUrl(raw)
        if (upgraded.serverUrl != raw.serverUrl) {
            bridgeConfigDao.upsert(upgraded)
        }
        return upgraded
    }

    fun observeConfig(): Flow<BridgeConfigEntity> =
        bridgeConfigDao.observeConfig().map { upgradeLegacyServerUrl(it ?: BridgeConfigEntity()) }

    suspend fun getConfig(): BridgeConfigEntity =
        configMutex.withLock { getConfigLocked() }

    suspend fun applyStandardPreset() {
        configMutex.withLock {
            val current = getConfigLocked()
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
    }

    suspend fun applyStrictOfflinePreset() {
        configMutex.withLock {
            val current = getConfigLocked()
            bridgeConfigDao.upsert(
                current.copy(
                    bridgeMode = BridgeMode.OFF.name,
                    onboardingDone = true,
                )
            )
        }
    }

    suspend fun updateBridgeSettings(
        mode: BridgeMode? = null,
        dailyCapMb: Int? = null,
        unlimitedOnWifi: Boolean? = null,
        batteryFloorPct: Int? = null,
        codedPhyEnabled: Boolean? = null,
        wifiDirectAuto: Boolean? = null,
        serverUrl: String? = null,
    ) {
        configMutex.withLock {
            val c = getConfigLocked()
            val cleanUrl = serverUrl?.let { normalizeValidServerUrl(it) }
            bridgeConfigDao.upsert(
                c.copy(
                    bridgeMode = mode?.name ?: c.bridgeMode,
                    dailyCapMb = dailyCapMb?.coerceIn(10, 200) ?: c.dailyCapMb,
                    unlimitedOnWifi = unlimitedOnWifi ?: c.unlimitedOnWifi,
                    batteryFloorPct = batteryFloorPct?.coerceIn(10, 50) ?: c.batteryFloorPct,
                    codedPhyEnabled = codedPhyEnabled ?: c.codedPhyEnabled,
                    wifiDirectAuto = wifiDirectAuto ?: c.wifiDirectAuto,
                    serverUrl = cleanUrl ?: c.serverUrl,
                )
            )
        }
    }

    suspend fun saveServerUrl(rawUrl: String): Result<String> = runCatching {
        val clean = normalizeValidServerUrl(rawUrl)
            ?: throw IllegalArgumentException("Invalid URL — use http://host:port or https://host")
        updateBridgeSettings(serverUrl = clean)
        clean
    }

    suspend fun saveDirectorySyncCursor(syncedSec: Long) {
        configMutex.withLock {
            val c = getConfigLocked()
            val clamped = syncedSec.coerceAtLeast(0L)
            if (clamped != c.lastDirSyncSec) {
                bridgeConfigDao.upsert(c.copy(lastDirSyncSec = clamped))
            }
        }
    }

    companion object {
        fun normalizeValidServerUrl(raw: String): String? {
            val trimmed = raw.trim().trimEnd('/')
            if (!trimmed.startsWith("http://") && !trimmed.startsWith("https://")) return null
            val uri = runCatching { java.net.URI(trimmed) }.getOrNull() ?: return null
            if (uri.host.isNullOrBlank()) return null
            return trimmed
        }
    }

    suspend fun recordTransitRelayUsage(
        byteCount: Int,
        isMeteredCellular: Boolean,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        configMutex.withLock {
            val c = getConfigLocked()
            val today = nowSec / 86_400L
            val baseBytes = if (c.quotaDayEpoch == today) c.cellularBytesToday else 0L
            val addedBytes = if (isMeteredCellular) byteCount.coerceAtLeast(0).toLong() else 0L
            bridgeConfigDao.upsert(
                c.copy(
                    helpedDeliverCount = c.helpedDeliverCount + 1,
                    cellularBytesToday = baseBytes + addedBytes,
                    quotaDayEpoch = today,
                )
            )
        }
    }

    suspend fun resetDailyQuotaIfNewDay(nowSec: Long = System.currentTimeMillis() / 1000L) {
        configMutex.withLock {
            val c = getConfigLocked()
            val today = nowSec / 86_400L
            if (c.quotaDayEpoch != today && c.cellularBytesToday != 0L) {
                bridgeConfigDao.upsert(c.copy(cellularBytesToday = 0L, quotaDayEpoch = today))
            }
        }
    }
}
