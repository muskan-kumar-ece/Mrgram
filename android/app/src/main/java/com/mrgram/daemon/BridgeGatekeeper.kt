package com.mrgram.daemon

import com.mrgram.core.protocol.BridgeMode
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.data.local.entities.BridgeConfigEntity

enum class BridgePauseReason {
    ACTIVE,
    OFFLINE,
    MODE_OFF,
    LOW_BATTERY,
    CELLULAR_CAP_REACHED,
}

data class BridgePolicySnapshot(
    val canAdvertiseBeacon: Boolean,
    val acceptsFiles: Boolean,
    val pauseReason: BridgePauseReason,
    val effectiveCellularBytesToday: Long,
    val dailyCapBytes: Long,
)

/**
 * Pure policy engine enforcing Volunteer Bridge consent, battery floor,
 * daily cellular MB cap vs Unlimited Wi-Fi, and packet type filtering.
 */
object BridgeGatekeeper {

    fun evaluate(
        config: BridgeConfigEntity,
        batteryPct: Int,
        isMeteredCellular: Boolean,
        cloudConnected: Boolean,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): BridgePolicySnapshot {
        val mode = BridgeMode.fromNameOrDefault(config.bridgeMode)
        val today = nowSec / 86_400L
        val usedToday = if (config.quotaDayEpoch == today) config.cellularBytesToday else 0L
        val capBytes = config.dailyCapMb.toLong() * 1024L * 1024L

        if (mode == BridgeMode.OFF) {
            return BridgePolicySnapshot(false, false, BridgePauseReason.MODE_OFF, usedToday, capBytes)
        }
        if (!cloudConnected) {
            return BridgePolicySnapshot(false, false, BridgePauseReason.OFFLINE, usedToday, capBytes)
        }
        if (batteryPct in 0 until config.batteryFloorPct) {
            return BridgePolicySnapshot(false, false, BridgePauseReason.LOW_BATTERY, usedToday, capBytes)
        }
        val cellularBlocked = isMeteredCellular && usedToday >= capBytes
        if (cellularBlocked) {
            return BridgePolicySnapshot(
                canAdvertiseBeacon = false,
                acceptsFiles = false,
                pauseReason = BridgePauseReason.CELLULAR_CAP_REACHED,
                effectiveCellularBytesToday = usedToday,
                dailyCapBytes = capBytes,
            )
        }

        val wifiOrMeteredFileAllowed = !isMeteredCellular || !config.unlimitedOnWifi || usedToday < capBytes
        return BridgePolicySnapshot(
            canAdvertiseBeacon = true,
            acceptsFiles = mode == BridgeMode.FULL && wifiOrMeteredFileAllowed,
            pauseReason = BridgePauseReason.ACTIVE,
            effectiveCellularBytesToday = usedToday,
            dailyCapBytes = capBytes,
        )
    }

    fun canRelayToServer(
        pkt: MrGramPacket,
        wireByteSize: Int,
        config: BridgeConfigEntity,
        batteryPct: Int,
        isMeteredCellular: Boolean,
        cloudConnected: Boolean,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Boolean {
        if (!cloudConnected) return false
        if (pkt.type == PacketType.GW_BEACON) return false

        val mode = BridgeMode.fromNameOrDefault(config.bridgeMode)
        if (mode == BridgeMode.OFF) return false
        if (batteryPct in 0 until config.batteryFloorPct) return false

        val isFilePacket = pkt.type == PacketType.FILE_OFFER ||
            pkt.type == PacketType.FILE_ACCEPT ||
            pkt.type == PacketType.FILE_CHUNK ||
            pkt.type == PacketType.FILE_RESUME
        if (mode == BridgeMode.SOS_TEXT && isFilePacket) return false

        val today = nowSec / 86_400L
        val usedToday = if (config.quotaDayEpoch == today) config.cellularBytesToday else 0L
        val capBytes = config.dailyCapMb.toLong() * 1024L * 1024L

        // Priority 0 SOS Flares bypass cellular MB quota (still subject to Mode != OFF & battery floor)
        if (pkt.priority == Priority.SOS_FLARE || pkt.type == PacketType.SOS_FLARE) {
            return true
        }

        if (isMeteredCellular && (usedToday + wireByteSize) > capBytes) {
            return false
        }
        return true
    }
}
