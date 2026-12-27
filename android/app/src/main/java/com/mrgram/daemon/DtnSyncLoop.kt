package com.mrgram.daemon

import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.BloomFilterCodec
import com.mrgram.core.protocol.BloomSyncPayload
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.RouteHint
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.dao.DtnOutboxDao
import com.mrgram.data.local.entities.DtnOutboxEntity
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import javax.inject.Inject
import javax.inject.Singleton
import kotlin.math.min

data class PreparedDtnTransfer(
    val packetId: String,
    val msgId: String,
    val wireBytes: ByteArray,
    val targetCopiesLeft: Int,
)

data class BloomReqResponse(
    val bloomResBytes: ByteArray,
    val outgoingTransfers: List<PreparedDtnTransfer>,
)

data class DtnSummarySnapshot(
    val count: Int = 0,
    val totalBytes: Long = 0L,
    val sosCount: Int = 0,
    val minCopiesLeft: Int = 0,
)

/**
 * Loop 4: DTN Store-Carry-Forward engine implementing:
 * - 48h TTL + priority storage eviction (SOS_FLARE priority 0 protected)
 * - Compact 256B BLAKE3 Bloom sync (`BLOOM_REQ` / `BLOOM_RES`)
 * - Atomic post-confirmation Spray-and-Wait (`copies_left = 3 -> 2 -> 1 -> 0`)
 * - 60s per-peer cooldown + 10s inbound flood guard + msg_id deduplication
 */
@Singleton
class DtnSyncLoop(
    private val dtnOutboxDao: DtnOutboxDao,
    private val maxOutboxBytes: Long = DEFAULT_MAX_OUTBOX_BYTES,
    private val maxOutboxBundles: Int = DEFAULT_MAX_OUTBOX_BUNDLES,
    private val syncCooldownMs: Long = DEFAULT_SYNC_COOLDOWN_MS,
    private val inboundFloodFloorMs: Long = DEFAULT_INBOUND_FLOOD_FLOOR_MS,
) {
    @Inject
    constructor(dtnOutboxDao: DtnOutboxDao) : this(
        dtnOutboxDao = dtnOutboxDao,
        maxOutboxBytes = DEFAULT_MAX_OUTBOX_BYTES,
        maxOutboxBundles = DEFAULT_MAX_OUTBOX_BUNDLES,
        syncCooldownMs = DEFAULT_SYNC_COOLDOWN_MS,
        inboundFloodFloorMs = DEFAULT_INBOUND_FLOOD_FLOOR_MS,
    )

    private data class DecodedOutboxItem(
        val entity: DtnOutboxEntity,
        val packet: MrGramPacket,
        val msgIdHex: String,
    )

    private val dtnMutex = Mutex()
    private val peerCooldownUntilMs = ConcurrentHashMap<String, Long>()
    private val lastInboundReqMs = ConcurrentHashMap<String, Long>()
    private val recentlyUploadedMsgIds = LinkedHashMap<String, Long>()
    private val syncSeqGen = AtomicLong(1L)
    private val random = SecureRandom()

    suspend fun pruneExpired(nowSec: Long = System.currentTimeMillis() / 1000L) {
        dtnMutex.withLock {
            pruneExpiredLocked(nowSec)
        }
    }

    private suspend fun pruneExpiredLocked(nowSec: Long) {
        dtnOutboxDao.pruneExpired(nowSec)
        val iter = recentlyUploadedMsgIds.entries.iterator()
        while (iter.hasNext()) {
            if (iter.next().value <= nowSec) {
                iter.remove()
            }
        }
        val cutoffMs = nowSec * 1000L - COOLDOWN_PRUNE_AGE_MS
        if (cutoffMs > 0L) {
            peerCooldownUntilMs.entries.removeIf { it.value < cutoffMs }
            lastInboundReqMs.entries.removeIf { it.value < cutoffMs }
        }
    }

    private suspend fun scanValidLocked(nowSec: Long): MutableList<DecodedOutboxItem> {
        pruneExpiredLocked(nowSec)
        val rows = dtnOutboxDao.getAllSnapshot()
        val out = ArrayList<DecodedOutboxItem>(rows.size)
        for (row in rows) {
            val pkt = runCatching { CborCodec.decodePacket(row.rawPacketBlob) }.getOrNull()
            if (pkt == null || row.expiresAt <= nowSec) {
                dtnOutboxDao.delete(row.packetId)
                continue
            }
            out.add(DecodedOutboxItem(row, pkt, HexUtils.toHex(pkt.msgId)))
        }
        return out
    }

    /**
     * Parks an unreachable local outbound MSG/SOS into dtn_outbox (48h TTL, copies_left=3 for MSG)
     * with idempotent msg_id deduplication.
     */
    suspend fun parkLocalBundle(
        rawBytes: ByteArray,
        defaultCopiesLeft: Int = DEFAULT_DTN_COPIES_LEFT,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Boolean = dtnMutex.withLock {
        if (rawBytes.size > BleConstants.MAX_FRAME_BYTES) return@withLock false
        val pkt = runCatching { CborCodec.decodePacket(rawBytes) }.getOrNull() ?: return@withLock false
        if (!isDtnCarriableType(pkt.type)) return@withLock false
        if (pkt.createdAt > nowSec + MAX_CLOCK_SKEW_SEC) return@withLock false

        val cappedExpiresAt = min(pkt.expiresAt, pkt.createdAt + DTN_TTL_SEC)
        if (cappedExpiresAt <= nowSec) return@withLock false

        val msgIdHex = HexUtils.toHex(pkt.msgId)
        val items = scanValidLocked(nowSec)
        if (msgIdHex in recentlyUploadedMsgIds) return@withLock false
        if (items.any { it.msgIdHex == msgIdHex }) return@withLock false

        val copies = if (pkt.type == PacketType.SOS_FLARE) {
            SOS_DTN_COPIES_LEFT
        } else {
            defaultCopiesLeft.coerceIn(1, SOS_DTN_COPIES_LEFT)
        }
        val dtnPkt = pkt.copy(
            routeHint = RouteHint.DTN,
            copiesLeft = copies,
            expiresAt = cappedExpiresAt,
        )
        val dtnBytes = CborCodec.encodePacket(dtnPkt)
        if (dtnBytes.size > BleConstants.MAX_FRAME_BYTES) return@withLock false

        if (!ensureCapacityLocked(items, dtnBytes.size, dtnPkt.priority)) {
            return@withLock false
        }
        val packetIdHex = HexUtils.toHex(dtnPkt.packetId)
        dtnOutboxDao.upsert(
            DtnOutboxEntity(
                packetId = packetIdHex,
                rawPacketBlob = dtnBytes,
                priority = dtnPkt.priority,
                copiesLeft = dtnPkt.copiesLeft,
                expiresAt = dtnPkt.expiresAt,
                byteSize = dtnBytes.size,
                createdAt = dtnPkt.createdAt,
            )
        )
        true
    }

    /**
     * Stores an incoming encrypted DTN bundle received from a passing peer during Bloom sync.
     */
    suspend fun storeIncomingBundle(
        rawBytes: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Boolean = dtnMutex.withLock {
        if (rawBytes.size > BleConstants.MAX_FRAME_BYTES) return@withLock false
        val pkt = runCatching { CborCodec.decodePacket(rawBytes) }.getOrNull() ?: return@withLock false
        if (!isDtnCarriableType(pkt.type)) return@withLock false
        if (pkt.createdAt > nowSec + MAX_CLOCK_SKEW_SEC) return@withLock false
        val clampedExpires = min(pkt.expiresAt, pkt.createdAt + DTN_TTL_SEC)
        if (clampedExpires <= nowSec) return@withLock false

        val normalizedPkt = pkt.copy(
            routeHint = RouteHint.DTN,
            copiesLeft = pkt.copiesLeft.coerceIn(0, SOS_DTN_COPIES_LEFT),
            expiresAt = clampedExpires,
        )
        val normalizedBytes = CborCodec.encodePacket(normalizedPkt)
        if (normalizedBytes.size > BleConstants.MAX_FRAME_BYTES) return@withLock false

        val msgIdHex = HexUtils.toHex(normalizedPkt.msgId)
        val packetIdHex = HexUtils.toHex(normalizedPkt.packetId)
        val items = scanValidLocked(nowSec)
        if (msgIdHex in recentlyUploadedMsgIds) return@withLock false
        if (items.any { it.msgIdHex == msgIdHex || it.entity.packetId == packetIdHex }) {
            return@withLock false
        }
        if (!ensureCapacityLocked(items, normalizedBytes.size, normalizedPkt.priority)) {
            return@withLock false
        }

        dtnOutboxDao.upsert(
            DtnOutboxEntity(
                packetId = packetIdHex,
                rawPacketBlob = normalizedBytes,
                priority = normalizedPkt.priority,
                copiesLeft = normalizedPkt.copiesLeft,
                expiresAt = normalizedPkt.expiresAt,
                byteSize = normalizedBytes.size,
                createdAt = normalizedPkt.createdAt,
            )
        )
        true
    }

    /**
     * Builds a BLOOM_REQ packet for a newly discovered peer if outside the 60s cooldown window.
     */
    suspend fun buildBloomReqIfDue(
        peer: NearbyPeer,
        localNodeIdBytes: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        nowMs: Long = System.currentTimeMillis(),
        force: Boolean = false,
    ): ByteArray? = dtnMutex.withLock {
        if (!force && !isCooldownElapsedLocked(peer.ephemeralNodeId, peer.bluetoothAddress, nowMs)) {
            return@withLock null
        }
        markPeerCooldownLocked(peer.ephemeralNodeId, peer.bluetoothAddress, nowMs + syncCooldownMs)
        val items = scanValidLocked(nowSec)
        val totalBytes = items.sumOf { it.entity.byteSize.toLong() }
        val payload = buildBloomSyncPayloadLocked(
            items = items,
            freeBytes = (maxOutboxBytes - totalBytes).coerceAtLeast(0L),
            localNodeIdBytes = localNodeIdBytes,
        )
        val reqPkt = wrapControlPacket(PacketType.BLOOM_REQ, payload, nowSec)
        CborCodec.encodePacket(reqPkt)
    }

    /**
     * Adjusts peer cooldown based on actual BLE transport outcome (`S6.1-H4`):
     * failed GATT handshakes drop from 60s lockout down to a short 5s retry backoff.
     */
    suspend fun recordSyncTransportResult(
        peer: NearbyPeer,
        succeeded: Boolean,
        nowMs: Long = System.currentTimeMillis(),
    ) {
        dtnMutex.withLock {
            val nextAllowed = if (succeeded) nowMs + syncCooldownMs else nowMs + FAILED_RETRY_BACKOFF_MS
            markPeerCooldownLocked(peer.ephemeralNodeId, peer.bluetoothAddress, nextAllowed)
        }
    }

    /**
     * Processes an inbound BLOOM_REQ, returns BLOOM_RES + missing DTN bundles (with copiesLeft - 1 in wire header).
     * Note: Caller must call confirmBundleSent(...) only after BLE transport succeeds.
     */
    suspend fun handleIncomingBloomReq(
        reqPkt: MrGramPacket,
        fromPeerAddress: String,
        localNodeIdBytes: ByteArray,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        nowMs: Long = System.currentTimeMillis(),
    ): BloomReqResponse? = dtnMutex.withLock {
        if (reqPkt.type != PacketType.BLOOM_REQ || reqPkt.expiresAt <= nowSec) return@withLock null
        val req = runCatching { CborCodec.decodeBloomSync(reqPkt.payloadCiphertext) }.getOrNull() ?: return@withLock null
        val peerNodeHex = req.senderNodeId.takeIf { it.size == 6 }?.let { HexUtils.toHex(it) }
        val antiSpamKey = peerNodeHex ?: fromPeerAddress
        val prevInbound = lastInboundReqMs[antiSpamKey] ?: 0L
        if (nowMs - prevInbound < inboundFloodFloorMs) {
            return@withLock null
        }
        lastInboundReqMs[antiSpamKey] = nowMs
        markPeerCooldownLocked(peerNodeHex, fromPeerAddress, nowMs + syncCooldownMs)

        val items = scanValidLocked(nowSec)
        val totalBytes = items.sumOf { it.entity.byteSize.toLong() }
        val resPayload = buildBloomSyncPayloadLocked(
            items = items,
            freeBytes = (maxOutboxBytes - totalBytes).coerceAtLeast(0L),
            localNodeIdBytes = localNodeIdBytes,
        )
        val resBytes = CborCodec.encodePacket(wrapControlPacket(PacketType.BLOOM_RES, resPayload, nowSec))
        val outgoing = selectTransfersForPeerLocked(items, req, nowSec)
        BloomReqResponse(bloomResBytes = resBytes, outgoingTransfers = outgoing)
    }

    /**
     * Processes an inbound BLOOM_RES from peer and selects missing DTN bundles to transfer.
     * Note: Caller must call confirmBundleSent(...) only after BLE transport succeeds.
     */
    suspend fun handleIncomingBloomRes(
        resPkt: MrGramPacket,
        fromPeerAddress: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        nowMs: Long = System.currentTimeMillis(),
    ): List<PreparedDtnTransfer> = dtnMutex.withLock {
        if (resPkt.type != PacketType.BLOOM_RES || resPkt.expiresAt <= nowSec) return@withLock emptyList()
        val res = runCatching { CborCodec.decodeBloomSync(resPkt.payloadCiphertext) }.getOrNull() ?: return@withLock emptyList()
        val peerNodeHex = res.senderNodeId.takeIf { it.size == 6 }?.let { HexUtils.toHex(it) }
        markPeerCooldownLocked(peerNodeHex, fromPeerAddress, nowMs + syncCooldownMs)

        val items = scanValidLocked(nowSec)
        selectTransfersForPeerLocked(items, res, nowSec)
    }

    /**
     * Atomically decrements copies_left in Room ONLY after BLE GATT transmission succeeded (`S6-H4`).
     */
    suspend fun confirmBundleSent(packetId: String, targetCopiesLeft: Int) {
        dtnMutex.withLock {
            val row = dtnOutboxDao.getById(packetId) ?: return@withLock
            if (row.copiesLeft <= 0) return@withLock
            val next = minOf(row.copiesLeft - 1, targetCopiesLeft).coerceAtLeast(0)
            val updatedBlob = runCatching {
                val pkt = CborCodec.decodePacket(row.rawPacketBlob)
                CborCodec.encodePacket(pkt.copy(copiesLeft = next))
            }.getOrNull() ?: row.rawPacketBlob
            dtnOutboxDao.upsert(row.copy(copiesLeft = next, rawPacketBlob = updatedBlob))
        }
    }

    /**
     * Returns true if msg_id was already uploaded to Cloud Relay during this session window (`S6.1-H1`).
     */
    suspend fun hasRecentlyUploaded(
        msgIdHex: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Boolean = dtnMutex.withLock {
        pruneExpiredLocked(nowSec)
        msgIdHex in recentlyUploadedMsgIds
    }

    /**
     * Atomically removes an uploaded bundle from dtn_outbox; returns true only if present and removed,
     * preventing duplicate helpedDeliverCount increments.
     */
    suspend fun consumeUploadedBundle(
        packetId: String,
        msgIdHex: String,
        expiresAtSec: Long,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Boolean = dtnMutex.withLock {
        val existing = dtnOutboxDao.getById(packetId)
        recordRecentlyUploadedLocked(msgIdHex, expiresAtSec, nowSec)
        if (existing == null) return@withLock false
        dtnOutboxDao.delete(packetId)
        true
    }

    suspend fun markDeliveredOrAtServer(
        msgIdHex: String,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ) {
        dtnMutex.withLock {
            recordRecentlyUploadedLocked(msgIdHex, nowSec + DTN_TTL_SEC, nowSec)
            val items = scanValidLocked(nowSec)
            items.filter { it.msgIdHex == msgIdHex }.forEach {
                dtnOutboxDao.delete(it.entity.packetId)
            }
        }
    }

    suspend fun clearAll() {
        dtnMutex.withLock {
            dtnOutboxDao.clearAll()
        }
    }

    suspend fun isSyncDueForPeer(
        peerNodeId: String,
        peerAddress: String,
        nowMs: Long = System.currentTimeMillis(),
    ): Boolean = dtnMutex.withLock {
        isCooldownElapsedLocked(peerNodeId, peerAddress, nowMs)
    }

    private fun isCooldownElapsedLocked(
        peerNodeId: String,
        peerAddress: String,
        nowMs: Long,
    ): Boolean {
        val untilNode = peerCooldownUntilMs[peerNodeId] ?: 0L
        val untilAddr = peerCooldownUntilMs[peerAddress] ?: 0L
        return nowMs >= maxOf(untilNode, untilAddr)
    }

    private fun markPeerCooldownLocked(
        peerNodeId: String?,
        peerAddress: String,
        untilMs: Long,
    ) {
        if (!peerNodeId.isNullOrBlank()) {
            peerCooldownUntilMs[peerNodeId] = untilMs
        }
        if (peerAddress.isNotBlank()) {
            peerCooldownUntilMs[peerAddress] = untilMs
        }
    }

    private fun recordRecentlyUploadedLocked(msgIdHex: String, expiresAtSec: Long, nowSec: Long) {
        if (recentlyUploadedMsgIds.size >= MAX_RECENT_UPLOADED_IDS) {
            val oldest = recentlyUploadedMsgIds.entries.firstOrNull()?.key
            if (oldest != null) recentlyUploadedMsgIds.remove(oldest)
        }
        recentlyUploadedMsgIds[msgIdHex] = maxOf(expiresAtSec, nowSec + 3600L)
    }

    private fun selectTransfersForPeerLocked(
        items: List<DecodedOutboxItem>,
        remoteReq: BloomSyncPayload,
        nowSec: Long,
    ): List<PreparedDtnTransfer> {
        val out = ArrayList<PreparedDtnTransfer>()
        var remainingBytes = remoteReq.freeBytes
        for (item in items) {
            if (out.size >= remoteReq.maxBundles) break
            if (item.entity.copiesLeft <= 0) continue
            if (item.entity.expiresAt <= nowSec) continue
            if (item.entity.priority > remoteReq.minPriority) continue
            if (BloomFilterCodec.mightContain(remoteReq.bloomBits, item.packet.msgId)) continue

            val nextCopies = (item.entity.copiesLeft - 1).coerceAtLeast(0)
            val wireBytes = CborCodec.encodePacket(item.packet.copy(copiesLeft = nextCopies))
            if (wireBytes.size > BleConstants.MAX_FRAME_BYTES) continue
            if (wireBytes.size > remainingBytes) continue

            remainingBytes -= wireBytes.size
            out.add(
                PreparedDtnTransfer(
                    packetId = item.entity.packetId,
                    msgId = item.msgIdHex,
                    wireBytes = wireBytes,
                    targetCopiesLeft = nextCopies,
                )
            )
        }
        return out
    }

    private fun buildBloomSyncPayloadLocked(
        items: List<DecodedOutboxItem>,
        freeBytes: Long,
        localNodeIdBytes: ByteArray,
    ): BloomSyncPayload {
        val idList = ArrayList<ByteArray>(items.size + recentlyUploadedMsgIds.size)
        items.forEach { idList.add(it.packet.msgId) }
        recentlyUploadedMsgIds.keys.forEach { hex ->
            runCatching { HexUtils.fromHex(hex) }.getOrNull()?.takeIf { it.size == 16 }?.let { idList.add(it) }
        }
        val cleanNodeId = if (localNodeIdBytes.size == 6) localNodeIdBytes.copyOf() else ByteArray(0)
        return BloomSyncPayload(
            bloomBits = BloomFilterCodec.build(idList),
            maxBundles = DEFAULT_MAX_SYNC_BUNDLES,
            freeBytes = freeBytes,
            minPriority = if (freeBytes < 64 * 1024L) Priority.SOS_FLARE else Priority.DTN_BACKGROUND,
            syncSeq = syncSeqGen.getAndIncrement(),
            senderNodeId = cleanNodeId,
        )
    }

    private suspend fun ensureCapacityLocked(
        items: MutableList<DecodedOutboxItem>,
        incomingBytes: Int,
        incomingPriority: Int,
    ): Boolean {
        if (incomingBytes > maxOutboxBytes) return false
        var totalBytes = items.sumOf { it.entity.byteSize.toLong() }
        while (items.size >= maxOutboxBundles || (totalBytes + incomingBytes) > maxOutboxBytes) {
            // Evict lowest-importance (highest priority number), oldest item.
            // Non-SOS traffic (priority > 0) may NEVER evict SOS_FLARE (priority == 0).
            val victimIdx = items.indices
                .filter { idx ->
                    val victimPrio = items[idx].entity.priority
                    (incomingPriority == Priority.SOS_FLARE || victimPrio != Priority.SOS_FLARE) &&
                        victimPrio >= incomingPriority
                }
                .maxWithOrNull(
                    compareBy<Int> { items[it].entity.priority }
                        .thenByDescending { -items[it].entity.createdAt }
                ) ?: return false

            val victim = items.removeAt(victimIdx)
            dtnOutboxDao.delete(victim.entity.packetId)
            totalBytes -= victim.entity.byteSize
        }
        return true
    }

    private fun wrapControlPacket(
        type: PacketType,
        payload: BloomSyncPayload,
        nowSec: Long,
    ): MrGramPacket {
        val pktId = ByteArray(16).also { random.nextBytes(it) }
        val msgId = ByteArray(16).also { random.nextBytes(it) }
        return MrGramPacket(
            v = MrGramPacket.PROTOCOL_VERSION,
            type = type,
            packetId = pktId,
            msgId = msgId,
            priority = Priority.CONTROL,
            hopCount = 0,
            hopLimit = 0,
            createdAt = nowSec,
            expiresAt = nowSec + CONTROL_TTL_SEC,
            copiesLeft = 0,
            destTag = ByteArray(12),
            routeHint = RouteHint.DTN,
            powNonce = 0L,
            payloadCiphertext = CborCodec.encodeBloomSync(payload),
        )
    }

    private fun isDtnCarriableType(type: PacketType): Boolean =
        type == PacketType.MSG || type == PacketType.SOS_FLARE

    companion object {
        const val DEFAULT_MAX_OUTBOX_BYTES = 8L * 1024L * 1024L
        const val DEFAULT_MAX_OUTBOX_BUNDLES = 250
        const val DEFAULT_SYNC_COOLDOWN_MS = 60_000L
        const val FAILED_RETRY_BACKOFF_MS = 5_000L
        const val DEFAULT_INBOUND_FLOOD_FLOOR_MS = 10_000L
        const val DEFAULT_MAX_SYNC_BUNDLES = 16
        const val DEFAULT_DTN_COPIES_LEFT = 3
        const val SOS_DTN_COPIES_LEFT = 5
        const val DTN_TTL_SEC = 48L * 3600L
        private const val COOLDOWN_PRUNE_AGE_MS = 3_600_000L
        private const val CONTROL_TTL_SEC = 120L
        private const val MAX_CLOCK_SKEW_SEC = 300L
        private const val MAX_RECENT_UPLOADED_IDS = 512

        fun summarize(entities: List<DtnOutboxEntity>, nowSec: Long = System.currentTimeMillis() / 1000L): DtnSummarySnapshot {
            val active = entities.filter { it.expiresAt > nowSec }
            if (active.isEmpty()) return DtnSummarySnapshot()
            return DtnSummarySnapshot(
                count = active.size,
                totalBytes = active.sumOf { it.byteSize.toLong() },
                sosCount = active.count { it.priority == Priority.SOS_FLARE },
                minCopiesLeft = active.minOf { it.copiesLeft },
            )
        }

        fun findCopiesLeftForMsgId(entities: List<DtnOutboxEntity>, msgIdHex: String): Int? {
            for (entity in entities) {
                val pkt = runCatching { CborCodec.decodePacket(entity.rawPacketBlob) }.getOrNull() ?: continue
                if (HexUtils.toHex(pkt.msgId) == msgIdHex) return entity.copiesLeft
            }
            return null
        }
    }
}
