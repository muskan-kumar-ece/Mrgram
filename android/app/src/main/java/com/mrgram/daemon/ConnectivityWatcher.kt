package com.mrgram.daemon

import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.CborCodec
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.data.local.dao.DtnOutboxDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.dao.SosFlareDao
import com.mrgram.data.repo.BridgeRepository
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import javax.inject.Inject
import javax.inject.Singleton

/**
 * Loop 5: Internet reconnection auto-flush orchestrator.
 *
 * Guarantees (`S6-H5`):
 * - Serialized under `flushMutex` so rapid NET_CAPABILITY_VALIDATED events cannot double-upload or double-count.
 * - Own queued messages & own SOS Flares upload unconditionally when online; carried third-party DTN bundles
 *   obey BridgeGatekeeper consent/quotas and increment `helpedDeliverCount` only once upon confirmed deletion.
 * - Aborts cleanly on socket drop without thrashing.
 */
@Singleton
class ConnectivityWatcher @Inject constructor(
    private val dtnSyncLoop: DtnSyncLoop,
    private val dtnOutboxDao: DtnOutboxDao,
    private val messageDao: MessageDao,
    private val sosFlareDao: SosFlareDao,
    private val bridgeRepository: BridgeRepository,
    private val directMessageEngine: DirectMessageEngine,
) {
    private val flushMutex = Mutex()

    suspend fun flushOnCloudAuthenticated(
        myUid: String?,
        batteryPct: Int,
        isMeteredCellular: Boolean,
        cloudRelayClient: CloudRelayClient,
        nowSec: Long = System.currentTimeMillis() / 1000L,
    ): Int {
        if (!cloudRelayClient.isAuthenticated.value) return 0
        return flushBundles(
            myUid = myUid,
            batteryPct = batteryPct,
            isMeteredCellular = isMeteredCellular,
            nowSec = nowSec,
            isStillOnline = { cloudRelayClient.isAuthenticated.value },
            uploadPacket = { bytes -> cloudRelayClient.uploadPacket(bytes) != null },
        )
    }

    suspend fun flushBundles(
        myUid: String?,
        batteryPct: Int,
        isMeteredCellular: Boolean,
        nowSec: Long = System.currentTimeMillis() / 1000L,
        isStillOnline: () -> Boolean = { true },
        uploadPacket: suspend (ByteArray) -> Boolean,
    ): Int = flushMutex.withLock {
        dtnSyncLoop.pruneExpired(nowSec)
        val bundles = dtnOutboxDao.getAllSnapshot()
        if (bundles.isEmpty()) return@withLock 0

        var uploadedCount = 0
        for (bundle in bundles) {
            if (!isStillOnline()) break

            val pkt = runCatching { CborCodec.decodePacket(bundle.rawPacketBlob) }.getOrNull()
            if (pkt == null || pkt.expiresAt <= nowSec) {
                dtnOutboxDao.delete(bundle.packetId)
                continue
            }

            val msgIdHex = HexUtils.toHex(pkt.msgId)
            val ownMessage = if (myUid != null) messageDao.getById(msgIdHex) else null
            val ownSos = if (myUid != null && ownMessage == null) sosFlareDao.getById(msgIdHex) else null
            val isOwnPacket = (ownMessage?.senderId == myUid) || (ownSos?.isMine == true)

            if (ownMessage != null && ownMessage.senderId == myUid) {
                val stage = com.mrgram.core.protocol.DeliveryStatus.fromNameOrDefault(ownMessage.status)
                if (stage.stage >= com.mrgram.core.protocol.DeliveryStatus.AT_SERVER.stage) {
                    dtnSyncLoop.consumeUploadedBundle(bundle.packetId, msgIdHex, pkt.expiresAt, nowSec)
                    continue
                }
            }
            if (dtnSyncLoop.hasRecentlyUploaded(msgIdHex, nowSec)) {
                dtnSyncLoop.consumeUploadedBundle(bundle.packetId, msgIdHex, pkt.expiresAt, nowSec)
                continue
            }

            if (!isOwnPacket) {
                val cfg = bridgeRepository.getConfig()
                val allowed = BridgeGatekeeper.canRelayToServer(
                    pkt = pkt,
                    wireByteSize = bundle.byteSize,
                    config = cfg,
                    batteryPct = batteryPct,
                    isMeteredCellular = isMeteredCellular,
                    cloudConnected = true,
                    nowSec = nowSec,
                )
                if (!allowed) continue
            }

            val ok = runCatching { uploadPacket(bundle.rawPacketBlob) }.getOrDefault(false)
            if (!ok) {
                // Socket lost or timeout mid-flush: keep remaining bundles queued cleanly
                break
            }

            val consumed = dtnSyncLoop.consumeUploadedBundle(
                packetId = bundle.packetId,
                msgIdHex = msgIdHex,
                expiresAtSec = pkt.expiresAt,
                nowSec = nowSec,
            )
            if (consumed) {
                uploadedCount++
                if (isOwnPacket) {
                    directMessageEngine.markAtServer(msgIdHex, "Cloud Auto-Flush", nowSec)
                } else {
                    bridgeRepository.recordTransitRelayUsage(bundle.byteSize, isMeteredCellular, nowSec)
                }
            }
        }
        uploadedCount
    }
}
