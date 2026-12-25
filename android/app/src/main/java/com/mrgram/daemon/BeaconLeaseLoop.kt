package com.mrgram.daemon

import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.GwBeaconPayload
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.RouteHint
import com.mrgram.data.local.dao.SeenPacketDao
import com.mrgram.data.local.entities.BridgeConfigEntity
import com.mrgram.data.local.entities.SeenPacketEntity
import java.security.SecureRandom
import java.util.concurrent.atomic.AtomicLong
import javax.inject.Inject
import javax.inject.Singleton

/**
 * Loop 2 controller managing GW_BEACON generation (30s interval when Bridge eligible)
 * and immediate policy-driven cutoff when Bridge Mode = OFF, battery < batteryFloor,
 * or cellular daily cap is exceeded.
 */
@Singleton
class BeaconLeaseLoop @Inject constructor(
    private val seenPacketDao: SeenPacketDao,
) {
    private val seqCounter = AtomicLong(0L)
    private val random = SecureRandom()

    fun evaluatePolicy(
        config: BridgeConfigEntity,
        batteryPct: Int,
        isMeteredCellular: Boolean,
        cloudConnected: Boolean,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): BridgePolicySnapshot = BridgeGatekeeper.evaluate(
        config = config,
        batteryPct = batteryPct,
        isMeteredCellular = isMeteredCellular,
        cloudConnected = cloudConnected,
        nowSec = nowSec,
    )

    suspend fun buildGwBeaconFrame(
        gwId: String,
        acceptsFiles: Boolean,
        congestionScore: Int = 10,
        maxHops: Int = DEFAULT_MAX_HOPS,
        ttlSec: Int = DEFAULT_BEACON_TTL_SEC,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): OutboundFrame {
        val seq = seqCounter.incrementAndGet()
        val beacon = GwBeaconPayload(
            gwId = gwId,
            seq = seq,
            hopCount = 0,
            maxHops = maxHops.coerceIn(1, 7),
            acceptsFiles = acceptsFiles,
            congestionScore = congestionScore.coerceIn(0, 100),
            ttlSec = ttlSec.coerceIn(30, 300),
        )
        val payloadBytes = CborCodec.encodeGwBeacon(beacon)
        val packetIdBytes = ByteArray(16).also { random.nextBytes(it) }
        val msgIdBytes = ByteArray(16).also { random.nextBytes(it) }
        val pkt = MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = PacketType.GW_BEACON,
            packetId = packetIdBytes,
            msgId = msgIdBytes,
            priority = Priority.CONTROL,
            hopCount = 0,
            hopLimit = beacon.maxHops,
            createdAt = nowSec,
            expiresAt = nowSec + beacon.ttlSec,
            copiesLeft = 1,
            destTag = ByteArray(12),
            routeHint = RouteHint.LOCAL,
            powNonce = 0L,
            payloadCiphertext = payloadBytes,
        )
        val wireBytes = CborCodec.encodePacket(pkt)
        val packetIdHex = HexUtils.toHex(packetIdBytes)
        seenPacketDao.markSeen(SeenPacketEntity(packetId = packetIdHex, seenAt = nowSec))

        return OutboundFrame(
            msgId = HexUtils.toHex(msgIdBytes),
            packetId = packetIdHex,
            wireBytes = wireBytes,
            priority = Priority.CONTROL,
            destTagHex = "",
            packetType = PacketType.GW_BEACON,
            createdAtSec = nowSec,
            forceFlood = true,
        )
    }

    companion object {
        const val BEACON_INTERVAL_MS = 30_000L
        const val DEFAULT_BEACON_TTL_SEC = 90
        const val DEFAULT_MAX_HOPS = 4

        fun gwIdFromNodeHex(ephemeralNodeHex: String): String =
            "gw-${ephemeralNodeHex.take(12).lowercase()}"
    }
}
