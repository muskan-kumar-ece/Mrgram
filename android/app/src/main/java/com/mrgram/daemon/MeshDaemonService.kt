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
import com.mrgram.MainActivity
import com.mrgram.daemon.ble.BleAdvertiserLoop
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.daemon.ble.BleScannerLoop
import com.mrgram.daemon.ble.GattTransport
import com.mrgram.daemon.ble.PeerRegistry
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.navigation.PermissionChecker
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import javax.inject.Inject

/**
 * Persistent Android Foreground Service hosting MrGram's Step 2 BLE mesh loops:
 * - Loop 1: Hardware-filtered BLE Advertiser + Scanner + 45s stale pruning
 * - GATT Server + serialized Client transport
 * - DirectMessageEngine (1-hop E2EE MSG / ACK / seen_packets deduplication)
 */
@AndroidEntryPoint
class MeshDaemonService : Service() {

    @Inject lateinit var permissionChecker: PermissionChecker
    @Inject lateinit var advertiserLoop: BleAdvertiserLoop
    @Inject lateinit var scannerLoop: BleScannerLoop
    @Inject lateinit var gattTransport: GattTransport
    @Inject lateinit var directMessageEngine: DirectMessageEngine
    @Inject lateinit var meshRepository: MeshRepository
    @Inject lateinit var identityDao: IdentityDao
    @Inject lateinit var messageDao: MessageDao

    private val peerRegistry = PeerRegistry()
    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var loopsActive = false

    private val btStateReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            if (intent?.action != BluetoothAdapter.ACTION_STATE_CHANGED) return
            val state = intent.getIntExtra(BluetoothAdapter.EXTRA_STATE, BluetoothAdapter.ERROR)
            when (state) {
                BluetoothAdapter.STATE_ON -> {
                    meshRepository.setBluetoothEnabled(true)
                    startRadioLoopsIfAllowed()
                }
                BluetoothAdapter.STATE_OFF, BluetoothAdapter.STATE_TURNING_OFF -> {
                    meshRepository.setBluetoothEnabled(false)
                    stopRadioLoops()
                    updateNotification(0, btEnabled = false)
                }
            }
        }
    }

    override fun onCreate() {
        super.onCreate()
        createNotificationChannel()
        registerReceiver(btStateReceiver, IntentFilter(BluetoothAdapter.ACTION_STATE_CHANGED))

        // Observe live peer list and propagate to MeshRepository + foreground notification
        serviceScope.launch {
            peerRegistry.peers.collectLatest { peers ->
                meshRepository.updateNearbyPeers(peers)
                updateNotification(peers.size, btEnabled = isBluetoothEnabled())
            }
        }

        // Process incoming reassembled GATT frames
        serviceScope.launch {
            gattTransport.incomingFrames.collect { frame ->
                val result = directMessageEngine.handleIncomingFrame(
                    rawBytes = frame.payload,
                    fromPeerLabel = "BLE ${frame.deviceAddress.takeLast(5)}",
                )
                if (result is IncomingPacketResult.MessageReceived) {
                    // Best-effort 1-hop ACK return over GATT
                    serviceScope.launch {
                        gattTransport.sendPacket(frame.deviceAddress, result.ackWireBytes)
                    }
                }
            }
        }

        // Periodic seen_packets cleanup + outbound retry sweep when peers are nearby
        serviceScope.launch {
            while (isActive) {
                delay(OUTBOUND_SWEEP_INTERVAL_MS)
                directMessageEngine.pruneOldSeenPackets()
                flushPendingOutbound()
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
            val notification = buildNotification(peerRegistry.peers.value.size, isBluetoothEnabled())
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
            serviceScope.launch { flushPendingOutbound() }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        runCatching { unregisterReceiver(btStateReceiver) }
        stopRadioLoops()
        meshRepository.setMeshRunning(false)
        meshRepository.updateNearbyPeers(emptyList())
        serviceScope.cancel()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun startRadioLoopsIfAllowed() {
        if (loopsActive || !permissionChecker.snapshot().canEnterMesh || !isBluetoothEnabled()) return
        loopsActive = true
        gattTransport.startServer()
        advertiserLoop.start(peerRegistry.currentEphemeralNodeId())
        scannerLoop.start(serviceScope, peerRegistry) {
            // Wake outbound retry promptly when a new MrGram peer appears
            serviceScope.launch { flushPendingOutbound() }
        }
    }

    private fun stopRadioLoops() {
        loopsActive = false
        advertiserLoop.stop()
        scannerLoop.stop()
        gattTransport.stopServer()
        peerRegistry.clear()
    }

    private suspend fun flushPendingOutbound() {
        val peers = peerRegistry.snapshotSortedBySignal()
        if (peers.isEmpty() || !isBluetoothEnabled()) return
        val myUid = identityDao.getIdentity()?.uid ?: return
        val pending = messageDao.getPendingOutbound(myUid)
        if (pending.isEmpty()) return

        for (msg in pending) {
            val frame = directMessageEngine.buildWireBytesForMessage(msg) ?: continue
            for (peer in peers) {
                val sent = gattTransport.sendPacket(peer.bluetoothAddress, frame.wireBytes)
                if (sent) {
                    directMessageEngine.markRelayed(msg.msgId, "Peer #${peer.ephemeralNodeId.take(4)}")
                    break
                }
            }
        }
    }

    private fun isBluetoothEnabled(): Boolean = runCatching {
        (getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager)?.adapter?.isEnabled ?: false
    }.getOrDefault(false)

    private fun createNotificationChannel() {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        val channel = NotificationChannel(
            BleConstants.NOTIFICATION_CHANNEL_ID,
            "MrGram Mesh Service",
            NotificationManager.IMPORTANCE_LOW,
        ).apply {
            description = "Keeps offline Bluetooth mesh discovery and relay active."
            setShowBadge(false)
        }
        nm.createNotificationChannel(channel)
    }

    private fun updateNotification(peerCount: Int, btEnabled: Boolean) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        nm.notify(BleConstants.NOTIFICATION_ID, buildNotification(peerCount, btEnabled))
    }

    private fun buildNotification(peerCount: Int, btEnabled: Boolean): Notification {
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
        const val ACTION_FLUSH_OUTBOUND = "com.mrgram.action.FLUSH_OUTBOUND"
        private const val OUTBOUND_SWEEP_INTERVAL_MS = 15_000L
    }
}
