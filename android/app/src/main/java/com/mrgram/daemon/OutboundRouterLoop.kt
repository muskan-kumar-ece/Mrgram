package com.mrgram.daemon

import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.local.entities.NeighborRouteEntity
import java.util.PriorityQueue
import java.util.concurrent.atomic.AtomicLong
import javax.inject.Inject
import javax.inject.Singleton
import kotlin.random.Random

data class RoutedOutboundItem(
    val msgId: String,
    val destTagHex: String,
    val packetType: PacketType,
    val priority: Int,
    val createdAtSec: Long,
    val wireBytes: ByteArray,
    val excludePeerAddress: String? = null,
    val forceFlood: Boolean = false,
    val isRelayForward: Boolean = false,
    val retriesRemaining: Int = 2,
)

/**
 * Pure Kotlin Priority 0..4 Outbound Router implementing:
 * - Priority Queue ordering: 0 (SOS_FLARE) > 1 (CONTROL/ACK) > 2 (TEXT) > 3 (FILE_CHUNK) > 4 (DTN)
 * - Unicast-first delivery using symmetric neighbor_routes when fresh & reachable
 * - Gateway gradient unicast using lowest-hop active gateway_table entry when no local route exists
 * - Controlled jittered flood (20–120ms) with split-horizon exclusion when no unicast route exists
 */
@Singleton
class OutboundRouterLoop(
    private val routeTtlSec: Long = DEFAULT_ROUTE_TTL_SEC,
) {
    @Inject
    constructor() : this(DEFAULT_ROUTE_TTL_SEC)
    private data class QueuedEntry(
        val item: RoutedOutboundItem,
        val seq: Long,
    ) : Comparable<QueuedEntry> {
        override fun compareTo(other: QueuedEntry): Int {
            val pCmp = item.priority.compareTo(other.item.priority)
            if (pCmp != 0) return pCmp
            val tCmp = item.createdAtSec.compareTo(other.item.createdAtSec)
            if (tCmp != 0) return tCmp
            return seq.compareTo(other.seq)
        }
    }

    private val seqGen = AtomicLong(0L)
    private val queue = PriorityQueue<QueuedEntry>()

    @Synchronized
    fun enqueue(item: RoutedOutboundItem) {
        queue.add(QueuedEntry(item, seqGen.getAndIncrement()))
    }

    @Synchronized
    fun pollNext(): RoutedOutboundItem? = queue.poll()?.item

    @Synchronized
    fun size(): Int = queue.size

    @Synchronized
    fun clear() {
        queue.clear()
    }

    data class RoutingDecision(
        val targets: List<NearbyPeer>,
        val isUnicast: Boolean,
        val jitterDelayMs: Long,
    )

    fun resolveTargets(
        item: RoutedOutboundItem,
        neighborRoute: NeighborRouteEntity?,
        nearbyPeers: List<NearbyPeer>,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        bestGateway: GatewayEntity? = null,
    ): RoutingDecision {
        val eligible = nearbyPeers.filter { it.bluetoothAddress != item.excludePeerAddress }
        if (eligible.isEmpty()) {
            return RoutingDecision(targets = emptyList(), isUnicast = false, jitterDelayMs = 0L)
        }

        // 0a. REACH_LEASE (GATEWAY_UP): route strictly upstream via active gateway_table (never neighbor_routes, never flood)
        if (item.packetType == PacketType.REACH_LEASE) {
            if (bestGateway != null && bestGateway.expiresAt > nowSec) {
                val gwNextHop = eligible.firstOrNull {
                    it.bluetoothAddress == bestGateway.nextHopPeerId ||
                        it.ephemeralNodeId == bestGateway.nextHopPeerId
                }
                if (gwNextHop != null) {
                    return RoutingDecision(targets = listOf(gwNextHop), isUnicast = true, jitterDelayMs = 0L)
                }
            }
            return RoutingDecision(targets = emptyList(), isUnicast = false, jitterDelayMs = 0L)
        }

        // 0b. BRIDGE_DELIVER (GATEWAY_DOWN): route strictly downstream via fresh neighbor_routes[leaseTag] (never flood)
        if (item.packetType == PacketType.BRIDGE_DELIVER) {
            if (neighborRoute != null && (nowSec - neighborRoute.lastSeenAt) <= routeTtlSec) {
                val nextHop = eligible.firstOrNull {
                    it.bluetoothAddress == neighborRoute.nextHopPeerId ||
                        it.ephemeralNodeId == neighborRoute.nextHopPeerId
                }
                if (nextHop != null) {
                    return RoutingDecision(targets = listOf(nextHop), isUnicast = true, jitterDelayMs = 0L)
                }
            }
            return RoutingDecision(targets = emptyList(), isUnicast = false, jitterDelayMs = 0L)
        }

        // 0c. REACH_FAILED: reverse unicast back up ack:<msgId> toward origin Bridge G2 (never flood)
        if (item.packetType == PacketType.REACH_FAILED) {
            if (neighborRoute != null && (nowSec - neighborRoute.lastSeenAt) <= routeTtlSec) {
                val nextHop = eligible.firstOrNull {
                    it.bluetoothAddress == neighborRoute.nextHopPeerId ||
                        it.ephemeralNodeId == neighborRoute.nextHopPeerId
                }
                if (nextHop != null) {
                    return RoutingDecision(targets = listOf(nextHop), isUnicast = true, jitterDelayMs = 0L)
                }
            }
            return RoutingDecision(targets = emptyList(), isUnicast = false, jitterDelayMs = 0L)
        }

        val allowUnicast = !item.forceFlood &&
            item.priority != Priority.SOS_FLARE &&
            item.packetType != PacketType.SOS_FLARE &&
            item.packetType != PacketType.GW_BEACON

        // 1. Local neighbor_routes unicast (lowest-hop path to target or reverse ACK)
        if (allowUnicast && neighborRoute != null && (nowSec - neighborRoute.lastSeenAt) <= routeTtlSec) {
            val nextHop = eligible.firstOrNull {
                it.bluetoothAddress == neighborRoute.nextHopPeerId ||
                    it.ephemeralNodeId == neighborRoute.nextHopPeerId
            }
            if (nextHop != null) {
                return RoutingDecision(targets = listOf(nextHop), isUnicast = true, jitterDelayMs = 0L)
            }
        }

        // 2. Active Bridge gateway_table gradient unicast (only for upstream traffic, never return ACKs)
        if (allowUnicast && item.packetType != PacketType.ACK && bestGateway != null && bestGateway.expiresAt > nowSec) {
            val gwNextHop = eligible.firstOrNull {
                it.bluetoothAddress == bestGateway.nextHopPeerId ||
                    it.ephemeralNodeId == bestGateway.nextHopPeerId
            }
            if (gwNextHop != null) {
                return RoutingDecision(targets = listOf(gwNextHop), isUnicast = true, jitterDelayMs = 0L)
            }
        }

        val jitter = if (item.isRelayForward || item.packetType == PacketType.SOS_FLARE || item.packetType == PacketType.GW_BEACON) {
            Random.nextLong(FLOOD_JITTER_MIN_MS, FLOOD_JITTER_MAX_MS + 1)
        } else {
            0L
        }
        return RoutingDecision(targets = eligible, isUnicast = false, jitterDelayMs = jitter)
    }

    companion object {
        const val DEFAULT_ROUTE_TTL_SEC = 15L * 60L
        const val FLOOD_JITTER_MIN_MS = 20L
        const val FLOOD_JITTER_MAX_MS = 120L

        fun fromPacket(
            pkt: MrGramPacket,
            wireBytes: ByteArray,
            excludePeerAddress: String? = null,
            forceFlood: Boolean = false,
            isRelayForward: Boolean = false,
        ): RoutedOutboundItem = RoutedOutboundItem(
            msgId = HexUtils.toHex(pkt.msgId),
            destTagHex = HexUtils.toHex(pkt.destTag),
            packetType = pkt.type,
            priority = pkt.priority,
            createdAtSec = pkt.createdAt,
            wireBytes = wireBytes,
            excludePeerAddress = excludePeerAddress,
            forceFlood = forceFlood,
            isRelayForward = isRelayForward,
        )
    }
}
