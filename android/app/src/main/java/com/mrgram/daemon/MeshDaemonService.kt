package com.mrgram.daemon

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothManager
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import android.util.Log
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.mrgram.MainActivity
import com.mrgram.core.protocol.PacketType
import com.mrgram.daemon.ble.BleAdvertiserLoop
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.daemon.ble.BleScannerLoop
import com.mrgram.daemon.ble.GattTransport
import com.mrgram.daemon.ble.OutboundDeliveryTracker
import com.mrgram.daemon.ble.PeerRegistry
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.dao.NeighborRouteDao
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.navigation.PermissionChecker
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import javax.inject.Inject

/**
 * Persistent Android Foreground Service hosting MrGram's BLE mesh loops:
 * - Loop 1: Hardware-filtered BLE Advertiser (hourly ephemeral ID rotation) + Scanner + 45s prune
 * - Loop 3: Priority 0..4 OutboundRouterLoop (unicast neighbor_routes + 20-120ms jittered flood)
 * - DirectMessageEngine (1-on-1 E2EE MSG/ACK, Crowd Channels w/ PowStamp, Priority-0 SOS Flare, RateLimiter)
 */
@AndroidEntryPoint
class MeshDaemonService : Service() {

    @Inject lateinit var permissionChecker: PermissionChecker
    @Inject lateinit var advertiserLoop: BleAdvertiserLoop
    @Inject lateinit var scannerLoop: BleScannerLoop
    @Inject lateinit var gattTransport: GattTransport
    @Inject lateinit var directMessageEngine: DirectMessageEngine
    @Inject lateinit var outboundRouterLoop: OutboundRouterLoop
    @Inject lateinit var meshRepository: MeshRepository
    @Inject lateinit var identityDao: IdentityDao
    @Inject lateinit var messageDao: MessageDao
    @Inject lateinit var neighborRouteDao: NeighborRouteDao

    private val peerRegistry = PeerRegistry()
    private val deliveryTracker = OutboundDeliveryTracker()
    private val flushSignal = Channel<Unit>(Channel.CONFLATED)
    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var loopsActive = false
    private var rotateJob: Job? = null

    private val btStateReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            if (intent?.action != BluetoothAdapter.ACTION_STATE_CHANGED) return
            val state = intent.getIntExtra(BluetoothAdapter.EXTRA_STATE, BluetoothAdapter.ERROR)
            when (state) {
                BluetoothAdapter.STATE_ON -> {
                    meshRepository.setBluetoothEnabled(true)
                    startRadioLoopsIfAllowed()
                    requestFlush()
                }
                BluetoothAdapter.STATE_OFF, BluetoothAdapter.STATE_TURNING_OFF -> {
                    meshRepository.setBluetoothEnabled(false)
                    stopRadioLoops()
                    updateMeshNotification(0, btEnabled = false)
                }
            }
        }
    }

    override fun onCreate() {
        super.onCreate()
        createNotificationChannels()
        ContextCompat.registerReceiver(
            this,
            btStateReceiver,
            IntentFilter(BluetoothAdapter.ACTION_STATE_CHANGED),
            ContextCompat.RECEIVER_EXPORTED,
        )

        // Single conflated worker draining Priority 0..4 OutboundRouterLoop + pending retries
        serviceScope.launch {
            for (ignored in flushSignal) {
                drainPriorityQueue()
                flushPendingOutboundRetries()
            }
        }

        // Observe live peer list and propagate to MeshRepository + foreground notification
        serviceScope.launch {
            peerRegistry.peers.collectLatest { peers ->
                meshRepository.updateNearbyPeers(peers)
                updateMeshNotification(peers.size, btEnabled = isBluetoothEnabled())
            }
        }

        // Process incoming reassembled GATT frames
        serviceScope.launch {
            gattTransport.incomingFrames.collect { frame ->
                val result = directMessageEngine.handleIncomingFrame(
                    rawBytes = frame.payload,
                    fromPeerLabel = "BLE ${frame.deviceAddress.takeLast(5)}",
                    fromPeerAddress = frame.deviceAddress,
                )
                when (result) {
                    is IncomingPacketResult.MessageReceived -> {
                        if (!result.isDuplicateMsg) {
                            postIncomingMessageNotification(result.message.chatId, result.senderName, result.message.bodyOrMediaRef)
                        }
                        // Fast path: notify ACK on open GATT Server link; fallback to multi-hop/reverse route
                        serviceScope.launch {
                            val notified = gattTransport.sendNotification(frame.deviceAddress, result.ackWireBytes)
                            if (!notified) {
                                outboundRouterLoop.enqueue(
                                    OutboundRouterLoop.fromPacket(result.ackPacket, result.ackWireBytes)
                                )
                                requestFlush()
                            }
                        }
                    }
                    is IncomingPacketResult.ChannelMessageReceived -> {
                        if (!result.isDuplicateMsg) {
                            postIncomingMessageNotification(
                                chatId = result.message.chatId,
                                senderName = "#${result.topic} · ${result.senderName}",
                                body = result.message.bodyOrMediaRef,
                            )
                        }
                        result.forward?.let { fwd ->
                            outboundRouterLoop.enqueue(
                                OutboundRouterLoop.fromPacket(
                                    pkt = fwd.packet,
                                    wireBytes = fwd.wireBytes,
                                    excludePeerAddress = fwd.excludePeerAddress,
                                    forceFlood = fwd.forceFlood,
                                    isRelayForward = true,
                                )
                            )
                            requestFlush()
                        }
                    }
                    is IncomingPacketResult.SosReceived -> {
                        if (result.isNew) {
                            postSosNotification(result.flare.condition, result.flare.senderName, result.flare.minHops)
                        }
                        result.forward?.let { fwd ->
                            outboundRouterLoop.enqueue(
                                OutboundRouterLoop.fromPacket(
                                    pkt = fwd.packet,
                                    wireBytes = fwd.wireBytes,
                                    excludePeerAddress = fwd.excludePeerAddress,
                                    forceFlood = true,
                                    isRelayForward = true,
                                )
                            )
                            requestFlush()
                        }
                    }
                    is IncomingPacketResult.AckApplied -> {
                        deliveryTracker.markDelivered(result.msgId)
                    }
                    is IncomingPacketResult.Forward -> {
                        outboundRouterLoop.enqueue(
                            OutboundRouterLoop.fromPacket(
                                pkt = result.directive.packet,
                                wireBytes = result.directive.wireBytes,
                                excludePeerAddress = result.directive.excludePeerAddress,
                                forceFlood = result.directive.forceFlood,
                                isRelayForward = true,
                            )
                        )
                        requestFlush()
                    }
                    IncomingPacketResult.Dropped -> Unit
                }
            }
        }

        // Periodic seen_packets / route / SOS cleanup + outbound retry sweep
        serviceScope.launch {
            while (isActive) {
                delay(OUTBOUND_SWEEP_INTERVAL_MS)
                directMessageEngine.pruneOldData()
                requestFlush()
            }
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (!permissionChecker.snapshot().canEnterMesh) {
            Log.w(TAG, "Stopping MeshDaemonService: critical BLE permissions missing")
            stopSelf()
            return START_NOT_STICKY
        }

        val startedForeground = runCatching {
            val notification = buildMeshNotification(peerRegistry.peers.value.size, isBluetoothEnabled())
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                startForeground(
                    BleConstants.NOTIFICATION_ID,
                    notification,
                    ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE,
                )
            } else {
                startForeground(BleConstants.NOTIFICATION_ID, notification)
            }
            true
        }.onFailure { err ->
            Log.w(TAG, "Failed to enter foreground state", err)
        }.getOrDefault(false)

        if (!startedForeground) {
            stopSelf()
            return START_NOT_STICKY
        }

        meshRepository.setMeshRunning(true)
        meshRepository.setBluetoothEnabled(isBluetoothEnabled())
        startRadioLoopsIfAllowed()

        if (intent?.action == ACTION_FLUSH_OUTBOUND) {
            requestFlush()
        }
        return START_STICKY
    }

    override fun onDestroy() {
        runCatching { unregisterReceiver(btStateReceiver) }
        stopRadioLoops()
        flushSignal.close()
        meshRepository.setMeshRunning(false)
        meshRepository.updateNearbyPeers(emptyList())
        serviceScope.cancel()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun requestFlush() {
        flushSignal.trySend(Unit)
    }

    private fun startRadioLoopsIfAllowed() {
        if (loopsActive || !permissionChecker.snapshot().canEnterMesh || !isBluetoothEnabled()) return
        loopsActive = true
        gattTransport.startServer()
        advertiserLoop.start(peerRegistry.currentEphemeralNodeId())
        rotateJob?.cancel()
        rotateJob = serviceScope.launch {
            while (isActive) {
                delay(BleConstants.NODE_ID_ROTATE_INTERVAL_MS)
                if (loopsActive && isBluetoothEnabled()) {
                    advertiserLoop.start(peerRegistry.currentEphemeralNodeId())
                }
            }
        }
        scannerLoop.start(serviceScope, peerRegistry) {
            requestFlush()
        }
    }

    private fun stopRadioLoops() {
        loopsActive = false
        rotateJob?.cancel()
        rotateJob = null
        advertiserLoop.stop()
        scannerLoop.stop()
        gattTransport.stopServer()
        peerRegistry.clear()
    }

    private suspend fun drainPriorityQueue() {
        val peers = peerRegistry.snapshotSortedBySignal()
        if (peers.isEmpty() || !isBluetoothEnabled()) return

        val nowMs = System.currentTimeMillis()
        val nowSec = nowMs / 1000L
        val deferredRetries = ArrayList<RoutedOutboundItem>()

        while (true) {
            val item = outboundRouterLoop.pollNext() ?: break
            val route = when {
                item.packetType == PacketType.ACK ->
                    neighborRouteDao.getRoute("ack:${item.msgId}")
                        ?: item.destTagHex.takeIf { it.isNotEmpty() }?.let { neighborRouteDao.getRoute(it) }
                item.destTagHex.isNotEmpty() -> neighborRouteDao.getRoute(item.destTagHex)
                else -> null
            }
            val decision = outboundRouterLoop.resolveTargets(item, route, peers)
            if (decision.targets.isEmpty()) {
                if (item.retriesRemaining > 0 && (item.packetType == PacketType.SOS_FLARE || item.forceFlood)) {
                    deferredRetries.add(item.copy(retriesRemaining = item.retriesRemaining - 1))
                }
                continue
            }
            if (decision.jitterDelayMs > 0L) delay(decision.jitterDelayMs)

            var anySent = false
            for (peer in decision.targets) {
                if (!item.isRelayForward && item.packetType == PacketType.MSG && !item.forceFlood) {
                    deliveryTracker.recordAttempt(item.msgId, peer.ephemeralNodeId, nowMs)
                }
                val sent = gattTransport.sendPacket(peer.bluetoothAddress, item.wireBytes)
                if (sent) {
                    anySent = true
                    if (!item.isRelayForward && item.packetType == PacketType.MSG) {
                        directMessageEngine.markRelayed(item.msgId, "Peer #${peer.ephemeralNodeId.take(4)}", nowSec)
                    }
                }
            }
            if (!anySent && item.retriesRemaining > 0 && (item.packetType == PacketType.SOS_FLARE || item.forceFlood)) {
                deferredRetries.add(item.copy(retriesRemaining = item.retriesRemaining - 1))
            }
        }

        deferredRetries.forEach { outboundRouterLoop.enqueue(it) }
    }

    private suspend fun flushPendingOutboundRetries() {
        val peers = peerRegistry.snapshotSortedBySignal()
        if (peers.isEmpty() || !isBluetoothEnabled()) return
        val myUid = identityDao.getIdentity()?.uid ?: return
        val pending = messageDao.getPendingOutbound(myUid)
        deliveryTracker.retainOnly(pending.map { it.msgId }.toSet())
        if (pending.isEmpty()) return

        val nowMs = System.currentTimeMillis()
        val nowSec = nowMs / 1000L

        for (msg in pending) {
            val targetPeers = deliveryTracker.selectPeersToAttempt(msg.msgId, peers, nowMs)
            if (targetPeers.isEmpty()) continue

            val frame = deliveryTracker.getCachedFrame(msg.msgId, nowSec)
                ?: directMessageEngine.buildWireBytesForMessage(msg, nowSec)?.also {
                    deliveryTracker.cacheFrame(msg.msgId, nowSec, it)
                }
                ?: continue

            for (peer in targetPeers) {
                deliveryTracker.recordAttempt(msg.msgId, peer.ephemeralNodeId, nowMs)
                val sent = gattTransport.sendPacket(peer.bluetoothAddress, frame.wireBytes)
                if (sent) {
                    directMessageEngine.markRelayed(msg.msgId, "Peer #${peer.ephemeralNodeId.take(4)}", nowSec)
                }
            }
        }
    }

    private fun isBluetoothEnabled(): Boolean = runCatching {
        (getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager)?.adapter?.isEnabled ?: false
    }.getOrDefault(false)

    private fun createNotificationChannels() {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        val meshChannel = NotificationChannel(
            BleConstants.NOTIFICATION_CHANNEL_ID,
            "MrGram Mesh Service",
            NotificationManager.IMPORTANCE_LOW,
        ).apply {
            description = "Keeps offline Bluetooth mesh discovery and relay active."
            setShowBadge(false)
        }
        val msgChannel = NotificationChannel(
            MESSAGES_CHANNEL_ID,
            "MrGram Messages",
            NotificationManager.IMPORTANCE_HIGH,
        ).apply {
            description = "Incoming encrypted mesh and channel messages."
        }
        val sosChannel = NotificationChannel(
            SOS_CHANNEL_ID,
            "MrGram SOS Alerts",
            NotificationManager.IMPORTANCE_HIGH,
        ).apply {
            description = "Emergency Priority-0 SOS Flares received from nearby devices."
        }
        nm.createNotificationChannel(meshChannel)
        nm.createNotificationChannel(msgChannel)
        nm.createNotificationChannel(sosChannel)
    }

    private fun updateMeshNotification(peerCount: Int, btEnabled: Boolean) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        runCatching { nm.notify(BleConstants.NOTIFICATION_ID, buildMeshNotification(peerCount, btEnabled)) }
    }

    private fun postIncomingMessageNotification(chatId: String, senderName: String, body: String) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        val launchIntent = PendingIntent.getActivity(
            this,
            chatId.hashCode(),
            Intent(this, MainActivity::class.java).putExtra("chat_id", chatId),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
        val notification = NotificationCompat.Builder(this, MESSAGES_CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_notify_chat)
            .setContentTitle(senderName)
            .setContentText(body.take(120))
            .setContentIntent(launchIntent)
            .setAutoCancel(true)
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .build()
        runCatching { nm.notify(MESSAGE_NOTIF_BASE_ID + (chatId.hashCode() and 0x0FFF), notification) }
    }

    private fun postSosNotification(condition: String, senderName: String, hops: Int) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        val launchIntent = PendingIntent.getActivity(
            this,
            SOS_NOTIF_ID,
            Intent(this, MainActivity::class.java).putExtra("open_sos", true),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
        val notification = NotificationCompat.Builder(this, SOS_CHANNEL_ID)
            .setSmallIcon(android.R.drawable.ic_dialog_alert)
            .setContentTitle("SOS Flare: $condition ($hops ${if (hops == 1) "hop" else "hops"})")
            .setContentText("From $senderName — tap to open SOS Radar")
            .setContentIntent(launchIntent)
            .setAutoCancel(true)
            .setPriority(NotificationCompat.PRIORITY_MAX)
            .build()
        runCatching { nm.notify(SOS_NOTIF_ID, notification) }
    }

    private fun buildMeshNotification(peerCount: Int, btEnabled: Boolean): Notification {
        val launchIntent = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
        val text = when {
            !btEnabled -> "Bluetooth is off — mesh paused"
            peerCount == 0 -> "Searching for nearby peers…"
            peerCount == 1 -> "1 peer nearby"
            else -> "$peerCount peers nearby"
        }
        return NotificationCompat.Builder(this, BleConstants.NOTIFICATION_CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_sys_data_bluetooth)
            .setContentTitle("MrGram Mesh Active")
            .setContentText(text)
            .setContentIntent(launchIntent)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .build()
    }

    companion object {
        private const val TAG = "MeshDaemonService"
        private const val MESSAGES_CHANNEL_ID = "mrgram_messages"
        private const val SOS_CHANNEL_ID = "mrgram_sos"
        private const val MESSAGE_NOTIF_BASE_ID = 2000
        private const val SOS_NOTIF_ID = 3001
        const val ACTION_FLUSH_OUTBOUND = "com.mrgram.action.FLUSH_OUTBOUND"
        private const val OUTBOUND_SWEEP_INTERVAL_MS = 15_000L
    }
}
