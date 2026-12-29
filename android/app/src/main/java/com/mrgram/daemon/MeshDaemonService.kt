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
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.os.BatteryManager
import android.os.Build
import android.os.IBinder
import android.util.Log
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.mrgram.MainActivity
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.daemon.ble.BleAdvertiserLoop
import com.mrgram.daemon.ble.BleConstants
import com.mrgram.daemon.ble.BleScannerLoop
import com.mrgram.daemon.ble.GattTransport
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.daemon.ble.OutboundDeliveryTracker
import com.mrgram.daemon.ble.PeerRegistry
import com.mrgram.daemon.cloud.CloudDownPacket
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.data.local.dao.ContactDao
import com.mrgram.data.local.dao.GatewayDao
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.dao.MessageDao
import com.mrgram.data.local.dao.NeighborRouteDao
import com.mrgram.data.local.entities.BridgeConfigEntity
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.IdentityRepository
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
 * Persistent Android Foreground Service hosting MrGram's 5 cooperative mesh + bridge loops:
 * - Loop 1: Hardware-filtered BLE Advertiser (hourly ephemeral ID rotation) + Scanner + 45s prune
 * - Loop 2: BeaconLeaseLoop (30s GW_BEACON when Bridge eligible, 3m REACH_LEASE when offline near Bridge)
 * - Loop 3: Priority 0..4 OutboundRouterLoop (Online WSS -> neighbor_routes -> gateway_table -> jittered flood)
 */
@AndroidEntryPoint
class MeshDaemonService : Service() {

    @Inject lateinit var permissionChecker: PermissionChecker
    @Inject lateinit var advertiserLoop: BleAdvertiserLoop
    @Inject lateinit var scannerLoop: BleScannerLoop
    @Inject lateinit var gattTransport: GattTransport
    @Inject lateinit var directMessageEngine: DirectMessageEngine
    @Inject lateinit var outboundRouterLoop: OutboundRouterLoop
    @Inject lateinit var beaconLeaseLoop: BeaconLeaseLoop
    @Inject lateinit var cloudRelayClient: CloudRelayClient
    @Inject lateinit var telemetryProvider: DeviceTelemetryProvider
    @Inject lateinit var bridgeRepository: BridgeRepository
    @Inject lateinit var identityRepository: IdentityRepository
    @Inject lateinit var meshRepository: MeshRepository
    @Inject lateinit var identityDao: IdentityDao
    @Inject lateinit var contactDao: ContactDao
    @Inject lateinit var messageDao: MessageDao
    @Inject lateinit var neighborRouteDao: NeighborRouteDao
    @Inject lateinit var gatewayDao: GatewayDao
    @Inject lateinit var dtnSyncLoop: DtnSyncLoop
    @Inject lateinit var connectivityWatcher: ConnectivityWatcher
    @Inject lateinit var fileTransferDao: com.mrgram.data.local.dao.FileTransferDao
    @Inject lateinit var fileTransferManager: FileTransferManager
    @Inject lateinit var chunkPipeTransport: com.mrgram.daemon.p2p.ChunkPipeTransport
    @Inject lateinit var loraBridgeAdapter: LoraBridgeAdapter

    private val peerRegistry = PeerRegistry()
    private val deliveryTracker = OutboundDeliveryTracker()
    private val flushSignal = Channel<Unit>(Channel.CONFLATED)
    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var loopsActive = false
    private var rotateJob: Job? = null
    private var beaconJob: Job? = null
    private var leaseJob: Job? = null
    private var leaseTickerJob: Job? = null
    @Volatile private var hasValidatedInternet = false
    @Volatile private var isMeteredCellular = false
    @Volatile private var latestConfig = BridgeConfigEntity()
    @Volatile private var configLoaded = false
    @Volatile private var lastBridgeAdvertising = false
    @Volatile private var lastSentBridgeStatus: Triple<String, Boolean, Boolean>? = null
    @Volatile private var lastSyncedTags: List<String>? = null
    private val lastFileResumeAttemptMs = java.util.concurrent.ConcurrentHashMap<String, Long>()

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

    private val batteryReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            if (intent?.action != Intent.ACTION_BATTERY_CHANGED) return
            val level = intent.getIntExtra(BatteryManager.EXTRA_LEVEL, -1)
            val scale = intent.getIntExtra(BatteryManager.EXTRA_SCALE, 100)
            if (level >= 0 && scale > 0) {
                evaluateBridgePolicyNow((level * 100) / scale)
            }
        }
    }

    private val networkCallback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            refreshConnectivitySnapshot()
        }

        override fun onCapabilitiesChanged(network: Network, networkCapabilities: NetworkCapabilities) {
            refreshConnectivitySnapshot()
        }

        override fun onLost(network: Network) {
            refreshConnectivitySnapshot()
        }
    }

    override fun onCreate() {
        super.onCreate()
        createNotificationChannels()
        loraBridgeAdapter.startMonitoring()
        ContextCompat.registerReceiver(
            this,
            btStateReceiver,
            IntentFilter(BluetoothAdapter.ACTION_STATE_CHANGED),
            ContextCompat.RECEIVER_EXPORTED,
        )
        ContextCompat.registerReceiver(
            this,
            batteryReceiver,
            IntentFilter(Intent.ACTION_BATTERY_CHANGED),
            ContextCompat.RECEIVER_EXPORTED,
        )

        // Load persisted BridgeConfig (serverUrl/mode) BEFORE opening initial WebSocket
        serviceScope.launch {
            latestConfig = bridgeRepository.getConfig()
            configLoaded = true
            runCatching {
                val cm = getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
                val req = NetworkRequest.Builder()
                    .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
                    .build()
                cm?.registerNetworkCallback(req, networkCallback)
            }
            refreshConnectivitySnapshot()
        }

        // Single conflated worker draining Priority 0..4 OutboundRouterLoop + pending retries + online DTN courier bundles
        serviceScope.launch {
            for (ignored in flushSignal) {
                drainPriorityQueue()
                flushPendingOutboundRetries()
                if (cloudRelayClient.isAuthenticated.value) {
                    val myUid = identityDao.getIdentity()?.uid
                    val bat = telemetryProvider.readSnapshot().batteryPct
                    connectivityWatcher.flushOnCloudAuthenticated(
                        myUid = myUid,
                        batteryPct = bat,
                        isMeteredCellular = isMeteredCellular,
                        cloudRelayClient = cloudRelayClient,
                    )
                }
            }
        }

        // Observe Cloud Relay auth & presence state
        serviceScope.launch {
            var wasConnected = cloudRelayClient.isAuthenticated.value
            cloudRelayClient.isAuthenticated.collectLatest { connected ->
                val droppedOffline = wasConnected && !connected
                wasConnected = connected
                meshRepository.setCloudConnected(connected)
                if (!connected) {
                    lastSentBridgeStatus = null
                    lastSyncedTags = null
                }
                evaluateBridgePolicyNow()
                if (connected) {
                    pushRecoverySubscriptionsIfChanged(force = false)
                    val myUid = identityDao.getIdentity()?.uid
                    val bat = telemetryProvider.readSnapshot().batteryPct
                    serviceScope.launch {
                        connectivityWatcher.flushOnCloudAuthenticated(
                            myUid = myUid,
                            batteryPct = bat,
                            isMeteredCellular = isMeteredCellular,
                            cloudRelayClient = cloudRelayClient,
                        )
                        requestFlush()
                    }
                } else if (droppedOffline) {
                    emitReachLeaseIfDue()
                }
            }
        }

        serviceScope.launch {
            cloudRelayClient.onlineTokens.collectLatest { tokens ->
                meshRepository.setOnlineContactTokens(tokens)
            }
        }

        // Observe BridgeConfig changes for instant Bridge Mode / quota / serverUrl / Coded PHY reactions
        serviceScope.launch {
            bridgeRepository.observeConfig().collectLatest { cfg ->
                val prevUrl = latestConfig.serverUrl
                val prevCodedPhy = latestConfig.codedPhyEnabled
                latestConfig = cfg
                if (configLoaded && hasValidatedInternet && prevUrl != cfg.serverUrl) {
                    connectCloudRelay(cfg)
                }
                if (configLoaded) {
                    if (prevCodedPhy != cfg.codedPhyEnabled && loopsActive && isBluetoothEnabled()) {
                        restartBleLoopsWithCurrentPhy()
                    }
                    evaluateBridgePolicyNow()
                }
            }
        }

        // Keep Cloud Relay subscribed to paired contacts' rotating dest_tags (48h DTN recovery + 48h forward)
        serviceScope.launch {
            contactDao.observeAll().collectLatest { contacts ->
                pushRecoverySubscriptionsIfChanged(force = true)
                val tokens = contacts.mapNotNull { it.serverRoutingToken }
                cloudRelayClient.queryPresence(tokens)
            }
        }

        // Process packets delivered down from Cloud Relay WSS (Target D, Bridge G2 BRIDGE_DELIVER, or Bridge C RETURN_ACK)
        serviceScope.launch {
            cloudRelayClient.incomingPackets.collect { down ->
                if (down.reason == "BRIDGE_DELIVER") {
                    handleBridgeDeliverDownlink(down)
                } else {
                    val result = directMessageEngine.handleIncomingFrame(
                        rawBytes = down.packetBytes,
                        fromPeerLabel = "Cloud Relay",
                        fromPeerAddress = DirectMessageEngine.CLOUD_PEER_ADDRESS,
                    )
                    handleEngineResult(result, gattReturnAddress = null, cameFromCloud = true)
                }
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
                handleEngineResult(result, gattReturnAddress = frame.deviceAddress, cameFromCloud = false)
            }
        }

        // Process incoming Wi-Fi Direct TCP file frames
        serviceScope.launch {
            chunkPipeTransport.incomingFrames.collect { raw ->
                val result = directMessageEngine.handleIncomingFrame(
                    rawBytes = raw,
                    fromPeerLabel = "Wi-Fi Direct",
                    fromPeerAddress = "WIFI_DIRECT",
                )
                handleEngineResult(result, gattReturnAddress = null, cameFromCloud = false)
            }
        }

        // Process incoming optional Sub-GHz LoRa emergency/text frames
        serviceScope.launch {
            loraBridgeAdapter.incomingFrames.collect { raw ->
                val result = directMessageEngine.handleIncomingFrame(
                    rawBytes = raw,
                    fromPeerLabel = "LoRa Sub-GHz",
                    fromPeerAddress = DirectMessageEngine.LORA_PEER_ADDRESS,
                )
                handleEngineResult(result, gattReturnAddress = null, cameFromCloud = false)
            }
        }

        // Loop 2a: Periodic 30s GW_BEACON when online and Bridge-eligible
        beaconJob = serviceScope.launch {
            while (isActive) {
                delay(BeaconLeaseLoop.BEACON_INTERVAL_MS)
                emitGwBeaconIfEligible()
            }
        }

        // Loop 2b: Reachability Lease emission on Bridge change + 3-minute interval when offline
        leaseJob?.cancel()
        leaseJob = serviceScope.launch {
            gatewayDao.observeAll().collectLatest {
                emitReachLeaseIfDue()
            }
        }
        leaseTickerJob?.cancel()
        leaseTickerJob = serviceScope.launch {
            while (isActive) {
                delay(BeaconLeaseLoop.LEASE_INTERVAL_MS)
                emitReachLeaseIfDue()
            }
        }

        // Periodic seen_packets / route / gateway / SOS / DTN cleanup + 48h tag refresh + outbound & DTN flush
        serviceScope.launch {
            while (isActive) {
                delay(OUTBOUND_SWEEP_INTERVAL_MS)
                directMessageEngine.pruneOldData()
                dtnSyncLoop.pruneExpired()
                fileTransferManager.pruneMediaCache()
                bridgeRepository.resetDailyQuotaIfNewDay()
                if (cloudRelayClient.isAuthenticated.value) {
                    pushRecoverySubscriptionsIfChanged(force = false)
                    cloudRelayClient.queryPresence(contactDao.getAllSnapshot().mapNotNull { it.serverRoutingToken })
                    connectivityWatcher.flushOnCloudAuthenticated(
                        myUid = identityDao.getIdentity()?.uid,
                        batteryPct = telemetryProvider.readSnapshot().batteryPct,
                        isMeteredCellular = isMeteredCellular,
                        cloudRelayClient = cloudRelayClient,
                    )
                }
                requestFlush()
            }
        }
    }

    private suspend fun handleEngineResult(
        result: IncomingPacketResult,
        gattReturnAddress: String?,
        cameFromCloud: Boolean,
    ) {
        when (result) {
            is IncomingPacketResult.MessageReceived -> {
                if (!result.isDuplicateMsg) {
                    postIncomingMessageNotification(result.message.chatId, result.senderName, result.message.bodyOrMediaRef)
                }
                if (cameFromCloud) {
                    serviceScope.launch {
                        val uploaded = cloudRelayClient.uploadPacket(result.ackWireBytes)
                        if (uploaded == null) {
                            outboundRouterLoop.enqueue(
                                OutboundRouterLoop.fromPacket(result.ackPacket, result.ackWireBytes)
                            )
                            requestFlush()
                        }
                    }
                } else if (gattReturnAddress != null) {
                    serviceScope.launch {
                        val notified = gattTransport.sendNotification(gattReturnAddress, result.ackWireBytes)
                        if (!notified) {
                            outboundRouterLoop.enqueue(
                                OutboundRouterLoop.fromPacket(result.ackPacket, result.ackWireBytes)
                            )
                            requestFlush()
                        }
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
                if (!cameFromCloud && !cloudRelayClient.isAuthenticated.value && result.rawBytes.isNotEmpty()) {
                    dtnSyncLoop.storeIncomingBundle(result.rawBytes)
                }
                result.forward?.let { fwd ->
                    if (!cameFromCloud && cloudRelayClient.isAuthenticated.value) {
                        attemptBridgeUpload(fwd)
                    }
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
            is IncomingPacketResult.GatewayBeaconReceived -> {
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
            is IncomingPacketResult.ReachFailedReceived -> {
                if (!cameFromCloud && cloudRelayClient.isAuthenticated.value) {
                    cloudRelayClient.sendReachFailed(
                        msgIdHex = HexUtils.toHex(result.payload.msgId),
                        gwId = currentGwId(),
                        destTagHex = HexUtils.toHex(result.payload.destTag),
                        reason = result.payload.reason,
                    )
                } else {
                    result.forward?.let { fwd ->
                        outboundRouterLoop.enqueue(
                            OutboundRouterLoop.fromPacket(
                                pkt = fwd.packet,
                                wireBytes = fwd.wireBytes,
                                excludePeerAddress = fwd.excludePeerAddress,
                                forceFlood = false,
                                isRelayForward = true,
                            )
                        )
                        requestFlush()
                    }
                }
            }
            is IncomingPacketResult.BridgeDeliverFailed -> {
                emitLocalReachFailed(result.msgId, result.destTagHex, result.reason)
            }
            is IncomingPacketResult.BloomReqReceived -> {
                val localNodeBytes = peerRegistry.currentEphemeralNodeId()
                val response = dtnSyncLoop.handleIncomingBloomReq(
                    reqPkt = result.packet,
                    fromPeerAddress = result.fromPeerAddress,
                    localNodeIdBytes = localNodeBytes,
                ) ?: return
                val reqPayload = runCatching { CborCodec.decodeBloomSync(result.packet.payloadCiphertext) }.getOrNull()
                val peerAddrFromRegistry = reqPayload?.senderNodeId?.takeIf { it.size == 6 }?.let { nodeId ->
                    val hex = HexUtils.toHex(nodeId)
                    peerRegistry.snapshotSortedBySignal().firstOrNull { it.ephemeralNodeId == hex }?.bluetoothAddress
                }
                val returnAddr = gattReturnAddress ?: result.fromPeerAddress
                val notifiedRes = gattTransport.sendNotification(returnAddr, response.bloomResBytes)
                if (!notifiedRes && peerAddrFromRegistry != null) {
                    gattTransport.sendBatch(
                        deviceAddress = peerAddrFromRegistry,
                        payloads = listOf(response.bloomResBytes),
                    )
                }
                if (response.outgoingTransfers.isNotEmpty()) {
                    var sentViaNotify = 0
                    if (notifiedRes) {
                        for (transfer in response.outgoingTransfers) {
                            if (!gattTransport.sendNotification(returnAddr, transfer.wireBytes)) break
                            sentViaNotify++
                            dtnSyncLoop.confirmBundleSent(transfer.packetId, transfer.targetCopiesLeft)
                        }
                    }
                    val remaining = response.outgoingTransfers.drop(sentViaNotify)
                    val targetAddr = peerAddrFromRegistry ?: returnAddr
                    if (remaining.isNotEmpty() && targetAddr.isNotBlank()) {
                        val batchSent = gattTransport.sendBatch(
                            deviceAddress = targetAddr,
                            payloads = remaining.map { it.wireBytes },
                        )
                        for (i in 0 until batchSent) {
                            dtnSyncLoop.confirmBundleSent(remaining[i].packetId, remaining[i].targetCopiesLeft)
                        }
                    }
                }
            }
            is IncomingPacketResult.BloomResReceived -> {
                val transfers = dtnSyncLoop.handleIncomingBloomRes(
                    resPkt = result.packet,
                    fromPeerAddress = result.fromPeerAddress,
                )
                if (transfers.isNotEmpty()) {
                    val resPayload = runCatching { CborCodec.decodeBloomSync(result.packet.payloadCiphertext) }.getOrNull()
                    val peerAddrFromRegistry = resPayload?.senderNodeId?.takeIf { it.size == 6 }?.let { nodeId ->
                        val hex = HexUtils.toHex(nodeId)
                        peerRegistry.snapshotSortedBySignal().firstOrNull { it.ephemeralNodeId == hex }?.bluetoothAddress
                    }
                    val targetAddr = peerAddrFromRegistry ?: result.fromPeerAddress
                    val batchSent = gattTransport.sendBatch(
                        deviceAddress = targetAddr,
                        payloads = transfers.map { it.wireBytes },
                    )
                    for (i in 0 until batchSent) {
                        dtnSyncLoop.confirmBundleSent(transfers[i].packetId, transfers[i].targetCopiesLeft)
                    }
                }
            }
            is IncomingPacketResult.DtnBundleReceived -> {
                val msgIdHex = HexUtils.toHex(result.packet.msgId)
                val packetIdHex = HexUtils.toHex(result.packet.packetId)
                if (dtnSyncLoop.hasRecentlyUploaded(msgIdHex)) {
                    dtnSyncLoop.consumeUploadedBundle(packetIdHex, msgIdHex, result.packet.expiresAt)
                    return
                }
                if (cloudRelayClient.isAuthenticated.value &&
                    BridgeGatekeeper.canRelayToServer(
                        pkt = result.packet,
                        wireByteSize = result.rawBytes.size,
                        config = latestConfig,
                        batteryPct = telemetryProvider.readSnapshot().batteryPct,
                        isMeteredCellular = isMeteredCellular,
                        cloudConnected = true,
                    )
                ) {
                    val uploaded = cloudRelayClient.uploadPacket(result.rawBytes)
                    if (uploaded != null) {
                        dtnSyncLoop.consumeUploadedBundle(packetIdHex, msgIdHex, result.packet.expiresAt)
                        bridgeRepository.recordTransitRelayUsage(result.rawBytes.size, isMeteredCellular)
                        return
                    }
                }
                dtnSyncLoop.storeIncomingBundle(result.rawBytes)
            }
            is IncomingPacketResult.AckApplied -> {
                deliveryTracker.markDelivered(result.msgId)
                val updated = messageDao.getById(result.msgId)
                val stage = updated?.let { DeliveryStatus.fromNameOrDefault(it.status) }
                if (stage == DeliveryStatus.AT_SERVER || stage == DeliveryStatus.DELIVERED) {
                    dtnSyncLoop.markDeliveredOrAtServer(result.msgId)
                }
            }
            is IncomingPacketResult.FilePacketReceived -> {
                handleFilePacketReceived(result, gattReturnAddress)
            }
            is IncomingPacketResult.Forward -> {
                val fwd = result.directive
                if (!cameFromCloud && cloudRelayClient.isAuthenticated.value) {
                    val uploaded = attemptBridgeUpload(fwd)
                    if (uploaded) {
                        // Also deliver locally if recipient is known <= 2 hops in neighbor_routes
                        val localRoute = neighborRouteDao.getRoute(HexUtils.toHex(fwd.packet.destTag))
                        if (localRoute != null && localRoute.hopCount <= 2) {
                            outboundRouterLoop.enqueue(
                                OutboundRouterLoop.fromPacket(
                                    pkt = fwd.packet,
                                    wireBytes = fwd.wireBytes,
                                    excludePeerAddress = fwd.excludePeerAddress,
                                    forceFlood = false,
                                    isRelayForward = true,
                                )
                            )
                            requestFlush()
                        }
                        return
                    }
                    // If BridgeGatekeeper rejected transit upload while online, only allow local neighbor unicast
                    val localRoute = neighborRouteDao.getRoute(HexUtils.toHex(fwd.packet.destTag))
                    val ackRoute = if (fwd.packet.type == PacketType.ACK) {
                        neighborRouteDao.getRoute("ack:${HexUtils.toHex(fwd.packet.msgId)}")
                    } else null
                    if (localRoute == null && ackRoute == null) return
                }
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
            IncomingPacketResult.Dropped -> Unit
        }
    }

    private suspend fun attemptBridgeUpload(fwd: ForwardDirective): Boolean {
        val batteryPct = telemetryProvider.readSnapshot().batteryPct
        val nowSec = System.currentTimeMillis() / 1000L
        val allowed = BridgeGatekeeper.canRelayToServer(
            pkt = fwd.packet,
            wireByteSize = fwd.wireBytes.size,
            config = latestConfig,
            batteryPct = batteryPct,
            isMeteredCellular = isMeteredCellular,
            cloudConnected = cloudRelayClient.isAuthenticated.value,
            nowSec = nowSec,
        )
        if (!allowed) {
            Log.d(TAG, "BridgeGatekeeper rejected transit upload (mode=${latestConfig.bridgeMode}, bat=$batteryPct)")
            return false
        }
        val myGwId = currentGwId()
        if (fwd.packet.type == PacketType.MSG && fwd.packet.powNonce == 0L) {
            sendBridgeProgressHint(fwd.packet, DeliveryStatus.AT_BRIDGE, myGwId, nowSec)
        }
        val ack = cloudRelayClient.uploadPacket(fwd.wireBytes)
        if (ack != null) {
            bridgeRepository.recordTransitRelayUsage(fwd.wireBytes.size, isMeteredCellular, nowSec)
            if (fwd.packet.type == PacketType.MSG && fwd.packet.powNonce == 0L) {
                sendBridgeProgressHint(fwd.packet, DeliveryStatus.AT_SERVER, myGwId, nowSec)
            }
            return true
        }
        return false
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
        refreshConnectivitySnapshot()

        if (intent?.action == ACTION_FLUSH_OUTBOUND) {
            requestFlush()
        } else if (intent?.action == ACTION_RESUME_FILE) {
            val id = intent.getStringExtra(EXTRA_TRANSFER_OR_MSG_ID).orEmpty()
            if (id.isNotBlank()) {
                serviceScope.launch {
                    val resumeFrame = fileTransferManager.buildResumeFrame(id) ?: return@launch
                    outboundRouterLoop.enqueue(
                        OutboundRouterLoop.fromPacket(
                            CborCodec.decodePacket(resumeFrame.wireBytes),
                            resumeFrame.wireBytes,
                        )
                    )
                    requestFlush()
                }
            }
        }
        return START_STICKY
    }

    private suspend fun handleFilePacketReceived(
        result: IncomingPacketResult.FilePacketReceived,
        gattReturnAddress: String?,
    ) {
        when (result.packet.type) {
            PacketType.FILE_OFFER -> {
                val acceptFrame = fileTransferManager.handleIncomingFileOffer(result.contact, result.packet) ?: return
                val sentDirect = if (gattReturnAddress != null) {
                    gattTransport.sendNotification(gattReturnAddress, acceptFrame.wireBytes)
                } else false
                if (!sentDirect) {
                    outboundRouterLoop.enqueue(
                        OutboundRouterLoop.fromPacket(
                            CborCodec.decodePacket(acceptFrame.wireBytes),
                            acceptFrame.wireBytes,
                        )
                    )
                    requestFlush()
                }
            }
            PacketType.FILE_ACCEPT, PacketType.FILE_RESUME -> {
                val handling = fileTransferManager.handleIncomingFileAcceptOrResume(
                    contact = result.contact,
                    pkt = result.packet,
                    materializeFrames = false,
                )
                if (handling.missingChunkIndices.isNotEmpty()) {
                    serviceScope.launch {
                        val host = if (handling.preferP2p) {
                            chunkPipeTransport.connectToPeerIfDiscovered(deviceNameHint = handling.peerNameHint)
                                ?: com.mrgram.daemon.p2p.WifiDirectTransport.DEFAULT_GO_IP
                        } else ""
                        fileTransferManager.streamMissingChunksOverPreferredTransport(
                            transferIdHex = handling.transferIdHex,
                            contact = result.contact,
                            missingChunkIndices = handling.missingChunkIndices,
                            preferP2p = handling.preferP2p,
                            p2pHost = host,
                            p2pPort = handling.p2pPort,
                            sendBleFallback = { chunkFrame ->
                                val livePeers = peerRegistry.snapshotSortedBySignal()
                                val directAddr = result.fromPeerAddress.takeIf {
                                    it.isNotBlank() &&
                                        it != DirectMessageEngine.CLOUD_PEER_ADDRESS &&
                                        it != DirectMessageEngine.WIFI_DIRECT_PEER_ADDRESS
                                }
                                val targetAddr = when {
                                    directAddr != null && livePeers.any { it.bluetoothAddress == directAddr } -> directAddr
                                    else -> {
                                        val routed = neighborRouteDao.getRoute(chunkFrame.destTagHex)?.nextHopPeerId
                                        routed?.takeIf { addr -> livePeers.any { it.bluetoothAddress == addr } }
                                    }
                                }
                                if (targetAddr != null) {
                                    gattTransport.sendPacket(targetAddr, chunkFrame.wireBytes, awaitAckWindowMs = 0L)
                                } else {
                                    false
                                }
                            },
                        )
                    }
                }
            }
            PacketType.FILE_CHUNK -> {
                val completeAck = fileTransferManager.handleIncomingFileChunk(result.contact, result.packet)
                if (completeAck != null) {
                    outboundRouterLoop.enqueue(
                        OutboundRouterLoop.fromPacket(
                            CborCodec.decodePacket(completeAck.wireBytes),
                            completeAck.wireBytes,
                        )
                    )
                    requestFlush()
                }
            }
            else -> Unit
        }
    }

    override fun onDestroy() {
        beaconJob?.cancel()
        leaseJob?.cancel()
        leaseTickerJob?.cancel()
        runCatching { unregisterReceiver(btStateReceiver) }
        runCatching { unregisterReceiver(batteryReceiver) }
        runCatching {
            val cm = getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            cm?.unregisterNetworkCallback(networkCallback)
        }
        cloudRelayClient.disconnect()
        stopRadioLoops()
        loraBridgeAdapter.stopMonitoring()
        kotlinx.coroutines.runBlocking {
            runCatching { loraBridgeAdapter.disconnect() }
            runCatching { chunkPipeTransport.shutdown() }
        }
        flushSignal.close()
        meshRepository.setCloudConnected(false)
        meshRepository.setMeshRunning(false)
        meshRepository.updateNearbyPeers(emptyList())
        serviceScope.cancel()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun requestFlush() {
        flushSignal.trySend(Unit)
    }

    private fun refreshConnectivitySnapshot() {
        val cm = getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
        val active = cm?.activeNetwork
        val caps = if (active != null) cm.getNetworkCapabilities(active) else null
        val validated = caps?.hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET) == true &&
            caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED)
        val meteredCell = validated &&
            caps?.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) == true &&
            !caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_METERED)

        hasValidatedInternet = validated
        isMeteredCellular = meteredCell
        meshRepository.setMeteredCellular(meteredCell)

        if (validated) {
            connectCloudRelay(latestConfig)
        } else {
            cloudRelayClient.disconnect()
        }
        evaluateBridgePolicyNow()
    }

    private fun connectCloudRelay(cfg: BridgeConfigEntity) {
        serviceScope.launch {
            val gwId = BeaconLeaseLoop.gwIdFromNodeHex(HexUtils.toHex(peerRegistry.currentEphemeralNodeId()))
            val policy = beaconLeaseLoop.evaluatePolicy(
                config = cfg,
                batteryPct = telemetryProvider.readSnapshot().batteryPct,
                isMeteredCellular = isMeteredCellular,
                cloudConnected = true,
            )
            val tags = directMessageEngine.collectRecoverySubscribedDestTags()
            lastSyncedTags = tags
            val tokens = contactDao.getAllSnapshot().mapNotNull { it.serverRoutingToken }
            cloudRelayClient.connect(
                serverUrl = cfg.serverUrl,
                gwId = gwId,
                bridgeActive = policy.canAdvertiseBeacon,
                acceptsFiles = policy.acceptsFiles,
                destTags = tags,
                contactTokens = tokens,
            )
        }
    }

    private suspend fun pushRecoverySubscriptionsIfChanged(force: Boolean = false) {
        if (!cloudRelayClient.isAuthenticated.value) return
        val tags = directMessageEngine.collectRecoverySubscribedDestTags()
        if (force || tags != lastSyncedTags) {
            lastSyncedTags = tags
            cloudRelayClient.updateSubscriptions(tags)
        }
    }

    private fun evaluateBridgePolicyNow(explicitBatteryPct: Int? = null) {
        val bat = explicitBatteryPct ?: telemetryProvider.readSnapshot().batteryPct
        val policy = beaconLeaseLoop.evaluatePolicy(
            config = latestConfig,
            batteryPct = bat,
            isMeteredCellular = isMeteredCellular,
            cloudConnected = cloudRelayClient.isAuthenticated.value,
        )
        meshRepository.setBridgeStatusSnapshot(policy.pauseReason, bat)
        val gwId = BeaconLeaseLoop.gwIdFromNodeHex(HexUtils.toHex(peerRegistry.currentEphemeralNodeId()))
        val desiredStatus = Triple(gwId, policy.canAdvertiseBeacon, policy.acceptsFiles)
        if (cloudRelayClient.isAuthenticated.value && desiredStatus != lastSentBridgeStatus) {
            lastSentBridgeStatus = desiredStatus
            cloudRelayClient.updateBridgeStatus(policy.canAdvertiseBeacon, gwId, policy.acceptsFiles)
        }

        if (policy.canAdvertiseBeacon != lastBridgeAdvertising) {
            lastBridgeAdvertising = policy.canAdvertiseBeacon
            if (loopsActive && isBluetoothEnabled()) {
                advertiserLoop.start(
                    ephemeralNodeId = peerRegistry.currentEphemeralNodeId(),
                    isBridge = policy.canAdvertiseBeacon,
                    bridgeHopCount = 0,
                    preferCodedPhy = latestConfig.codedPhyEnabled,
                )
                meshRepository.setActiveBlePhyMode(advertiserLoop.activePhyMode)
            }
            if (policy.canAdvertiseBeacon) {
                serviceScope.launch { emitGwBeaconIfEligible() }
            }
        }
    }

    private suspend fun emitGwBeaconIfEligible() {
        if (!loopsActive || !isBluetoothEnabled()) return
        val bat = telemetryProvider.readSnapshot().batteryPct
        val policy = beaconLeaseLoop.evaluatePolicy(
            config = latestConfig,
            batteryPct = bat,
            isMeteredCellular = isMeteredCellular,
            cloudConnected = cloudRelayClient.isAuthenticated.value,
        )
        if (!policy.canAdvertiseBeacon) return
        val gwId = currentGwId()
        val frame = beaconLeaseLoop.buildGwBeaconFrame(
            gwId = gwId,
            acceptsFiles = policy.acceptsFiles,
            congestionScore = (outboundRouterLoop.size() * 5).coerceIn(0, 100),
        )
        outboundRouterLoop.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(frame.wireBytes), frame.wireBytes, forceFlood = true))
        requestFlush()
    }

    private fun currentGwId(): String =
        BeaconLeaseLoop.gwIdFromNodeHex(HexUtils.toHex(peerRegistry.currentEphemeralNodeId()))

    private suspend fun emitReachLeaseIfDue() {
        if (!loopsActive || !isBluetoothEnabled()) return
        val nowMs = System.currentTimeMillis()
        val nowSec = nowMs / 1000L
        val bestGateway = gatewayDao.getBestGateway(nowSec)
        val candidate = beaconLeaseLoop.selectLeaseGatewayToAnnounce(
            bestGateway = bestGateway,
            cloudConnected = cloudRelayClient.isAuthenticated.value,
            nowSec = nowSec,
            nowMs = nowMs,
        ) ?: return

        val secrets = identityRepository.getVaultSecrets() ?: return
        val frame = directMessageEngine.buildReachLeasePacket(
            gwId = candidate.gwId,
            hopDistance = candidate.hopCount,
            ed25519Priv = secrets.ed25519Priv,
            nowSec = nowSec,
        ) ?: return

        beaconLeaseLoop.recordLeaseEmitted(candidate.gwId, candidate.hopCount, nowMs)
        outboundRouterLoop.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(frame.wireBytes), frame.wireBytes))
        requestFlush()
    }

    private suspend fun handleBridgeDeliverDownlink(down: CloudDownPacket) {
        val myGwId = currentGwId()
        val bat = telemetryProvider.readSnapshot().batteryPct
        val nowSec = System.currentTimeMillis() / 1000L
        val policy = beaconLeaseLoop.evaluatePolicy(
            config = latestConfig,
            batteryPct = bat,
            isMeteredCellular = isMeteredCellular,
            cloudConnected = cloudRelayClient.isAuthenticated.value,
            nowSec = nowSec,
        )
        val leaseTagHex = down.leaseTag.ifBlank { down.destTag }
        if (!policy.canAdvertiseBeacon || !loopsActive || !isBluetoothEnabled()) {
            cloudRelayClient.sendReachFailed(down.msgId, myGwId, leaseTagHex, "BRIDGE_PAUSED")
            return
        }

        val leaseTagBytes = runCatching { HexUtils.fromHex(leaseTagHex) }.getOrNull()
        if (leaseTagBytes == null || leaseTagBytes.size != 12) {
            cloudRelayClient.sendReachFailed(down.msgId, myGwId, leaseTagHex, "INVALID_LEASE_TAG")
            return
        }
        val frame = directMessageEngine.buildBridgeDeliverPacket(down.packetBytes, leaseTagBytes, nowSec)
        if (frame == null) {
            cloudRelayClient.sendReachFailed(down.msgId, myGwId, leaseTagHex, "PAYLOAD_TOO_LARGE")
            return
        }

        val route = neighborRouteDao.getRoute(leaseTagHex) ?: neighborRouteDao.getRoute(down.destTag)
        val peers = peerRegistry.snapshotSortedBySignal()
        val hasTarget = route != null &&
            (nowSec - route.lastSeenAt) <= OutboundRouterLoop.DEFAULT_ROUTE_TTL_SEC &&
            peers.any { it.bluetoothAddress == route.nextHopPeerId || it.ephemeralNodeId == route.nextHopPeerId }

        if (!hasTarget) {
            cloudRelayClient.sendReachFailed(down.msgId, myGwId, leaseTagHex, "TARGET_UNREACHABLE")
            return
        }

        bridgeRepository.recordTransitRelayUsage(frame.wireBytes.size, isMeteredCellular, nowSec)
        outboundRouterLoop.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(frame.wireBytes), frame.wireBytes))
        requestFlush()
    }

    private suspend fun emitLocalReachFailed(msgIdHex: String, destTagHex: String, reason: String) {
        val msgIdBytes = runCatching { HexUtils.fromHex(msgIdHex) }.getOrNull() ?: return
        val destTagBytes = runCatching { HexUtils.fromHex(destTagHex) }.getOrNull() ?: return
        val frame = directMessageEngine.buildReachFailedPacket(msgIdBytes, "", destTagBytes, reason) ?: return
        outboundRouterLoop.enqueue(OutboundRouterLoop.fromPacket(CborCodec.decodePacket(frame.wireBytes), frame.wireBytes))
        requestFlush()
    }

    private suspend fun sendBridgeProgressHint(
        originalMsg: MrGramPacket,
        stage: DeliveryStatus,
        gwId: String,
        nowSec: Long,
    ) {
        val ackRoute = neighborRouteDao.getRoute("ack:${HexUtils.toHex(originalMsg.msgId)}") ?: return
        val peers = peerRegistry.snapshotSortedBySignal()
        val peer = peers.firstOrNull {
            it.bluetoothAddress == ackRoute.nextHopPeerId || it.ephemeralNodeId == ackRoute.nextHopPeerId
        } ?: return
        if (!loopsActive || !isBluetoothEnabled()) return
        val receipt = directMessageEngine.buildBridgeProgressReceipt(
            msgIdBytes = originalMsg.msgId,
            destTagBytes = originalMsg.destTag,
            stage = stage,
            gwId = gwId,
            nowSec = nowSec,
        ) ?: return
        gattTransport.sendPacket(peer.bluetoothAddress, receipt.wireBytes)
    }

    private fun restartBleLoopsWithCurrentPhy() {
        if (!loopsActive || !isBluetoothEnabled()) return
        val useCoded = latestConfig.codedPhyEnabled
        advertiserLoop.start(
            ephemeralNodeId = peerRegistry.currentEphemeralNodeId(),
            isBridge = lastBridgeAdvertising,
            preferCodedPhy = useCoded,
        ) { mode ->
            meshRepository.setActiveBlePhyMode(mode)
        }
        scannerLoop.start(serviceScope, peerRegistry, preferCodedPhy = useCoded) { peer ->
            requestFlush()
            scheduleDtnSyncWithPeer(peer)
            schedulePendingFileResumeOnPeer()
        }
        meshRepository.setActiveBlePhyMode(advertiserLoop.activePhyMode)
    }

    private fun startRadioLoopsIfAllowed() {
        if (loopsActive || !permissionChecker.snapshot().canEnterMesh || !isBluetoothEnabled()) return
        loopsActive = true
        gattTransport.startServer()
        val useCoded = latestConfig.codedPhyEnabled
        advertiserLoop.start(
            ephemeralNodeId = peerRegistry.currentEphemeralNodeId(),
            isBridge = lastBridgeAdvertising,
            preferCodedPhy = useCoded,
        ) { mode ->
            meshRepository.setActiveBlePhyMode(mode)
        }
        meshRepository.setActiveBlePhyMode(advertiserLoop.activePhyMode)
        rotateJob?.cancel()
        rotateJob = serviceScope.launch {
            while (isActive) {
                delay(BleConstants.NODE_ID_ROTATE_INTERVAL_MS)
                if (loopsActive && isBluetoothEnabled()) {
                    advertiserLoop.start(
                        ephemeralNodeId = peerRegistry.currentEphemeralNodeId(),
                        isBridge = lastBridgeAdvertising,
                        preferCodedPhy = latestConfig.codedPhyEnabled,
                    ) { mode ->
                        meshRepository.setActiveBlePhyMode(mode)
                    }
                    meshRepository.setActiveBlePhyMode(advertiserLoop.activePhyMode)
                    evaluateBridgePolicyNow()
                }
            }
        }
        scannerLoop.start(serviceScope, peerRegistry, preferCodedPhy = useCoded) { peer ->
            requestFlush()
            scheduleDtnSyncWithPeer(peer)
            schedulePendingFileResumeOnPeer()
        }
    }

    private fun schedulePendingFileResumeOnPeer() {
        serviceScope.launch {
            if (!loopsActive || !isBluetoothEnabled()) return@launch
            val nowMs = System.currentTimeMillis()
            lastFileResumeAttemptMs.entries.removeIf { (_, ts) -> (nowMs - ts) > 3_600_000L }

            val pending = fileTransferDao.getPendingResumable()
            var enqueuedCount = 0
            for (ft in pending) {
                if (enqueuedCount >= 4) break
                val lastAt = lastFileResumeAttemptMs[ft.transferId] ?: 0L
                if ((nowMs - lastAt) < FILE_RESUME_COOLDOWN_MS) continue
                val frame = fileTransferManager.buildResumeFrame(ft.transferId) ?: continue
                lastFileResumeAttemptMs[ft.transferId] = nowMs
                outboundRouterLoop.enqueue(
                    OutboundRouterLoop.fromPacket(
                        CborCodec.decodePacket(frame.wireBytes),
                        frame.wireBytes,
                    )
                )
                enqueuedCount++
            }
            if (enqueuedCount > 0) requestFlush()
        }
    }

    private fun scheduleDtnSyncWithPeer(peer: NearbyPeer) {
        serviceScope.launch {
            if (!loopsActive || !isBluetoothEnabled()) return@launch
            val localNodeBytes = peerRegistry.currentEphemeralNodeId()
            val localNodeHex = HexUtils.toHex(localNodeBytes)
            if (localNodeHex > peer.ephemeralNodeId) {
                delay(DTN_TIE_BREAK_DELAY_MS)
                if (!loopsActive || !isBluetoothEnabled()) return@launch
            }
            val reqBytes = dtnSyncLoop.buildBloomReqIfDue(peer, localNodeBytes) ?: return@launch
            val sent = gattTransport.sendBatch(
                deviceAddress = peer.bluetoothAddress,
                payloads = listOf(reqBytes),
                awaitFirstNotifyMs = DTN_SYNC_FIRST_NOTIFY_MS,
                awaitIdleAfterNotifyMs = DTN_SYNC_IDLE_NOTIFY_MS,
            )
            dtnSyncLoop.recordSyncTransportResult(peer, succeeded = sent > 0)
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
        val nowMs = System.currentTimeMillis()
        val nowSec = nowMs / 1000L
        val peers = peerRegistry.snapshotSortedBySignal()
        val cloudReady = cloudRelayClient.isAuthenticated.value

        val deferredRetries = ArrayList<RoutedOutboundItem>()

        while (true) {
            val item = outboundRouterLoop.pollNext() ?: break
            val isChannel = runCatching {
                val pkt = CborCodec.decodePacket(item.wireBytes)
                pkt.type == PacketType.MSG && pkt.powNonce > 0L
            }.getOrDefault(false)

            // Priority 1: Direct Cloud Relay upload for own online 1-on-1 MSG / ACK / SOS (never GW_BEACON, BRIDGE_DELIVER, or REACH_FAILED)
            if (cloudReady && !item.isRelayForward && !isChannel &&
                item.packetType != PacketType.GW_BEACON &&
                item.packetType != PacketType.BRIDGE_DELIVER &&
                item.packetType != PacketType.REACH_FAILED
            ) {
                val uploaded = cloudRelayClient.uploadPacket(item.wireBytes)
                if (uploaded != null) {
                    if (item.packetType == PacketType.MSG) {
                        directMessageEngine.markAtServer(item.msgId)
                        dtnSyncLoop.markDeliveredOrAtServer(item.msgId, nowSec)
                    }
                    val hasLocalRoute = item.destTagHex.isNotEmpty() &&
                        neighborRouteDao.getRoute(item.destTagHex) != null
                    if (item.packetType != PacketType.SOS_FLARE && (uploaded.deliveredToSocket || !hasLocalRoute)) {
                        continue // Delivered to live socket or no local BLE route; no BLE needed
                    }
                }
            }

            if (peers.isEmpty() || !isBluetoothEnabled()) {
                if (item.packetType == PacketType.BRIDGE_DELIVER) {
                    if (!item.isRelayForward && cloudReady) {
                        cloudRelayClient.sendReachFailed(item.msgId, currentGwId(), item.destTagHex, "BT_OFFLINE")
                    } else if (item.isRelayForward) {
                        emitLocalReachFailed(item.msgId, item.destTagHex, "BT_OFFLINE")
                    }
                    continue
                }
                val loraSent = !cloudReady && !isChannel &&
                    tryLoraBackupRelay(item.wireBytes, item.msgId, item.packetType, nowSec, nowMs)
                if (!loraSent && !cloudReady && !isChannel && !item.isRelayForward &&
                    (item.packetType == PacketType.MSG || item.packetType == PacketType.SOS_FLARE)
                ) {
                    if (dtnSyncLoop.parkLocalBundle(item.wireBytes, nowSec = nowSec) && item.packetType == PacketType.MSG) {
                        directMessageEngine.recordDtnParkedTrace(item.msgId, nowSec = nowSec)
                    }
                }
                if (!loraSent && item.retriesRemaining > 0 && (item.packetType == PacketType.SOS_FLARE || item.forceFlood)) {
                    deferredRetries.add(item.copy(retriesRemaining = item.retriesRemaining - 1))
                }
                continue
            }

            val route = when {
                item.packetType == PacketType.ACK || item.packetType == PacketType.REACH_FAILED ->
                    neighborRouteDao.getRoute("ack:${item.msgId}")
                        ?: item.destTagHex.takeIf { it.isNotEmpty() }?.let { neighborRouteDao.getRoute(it) }
                item.packetType == PacketType.REACH_LEASE -> null // Strictly gateway_table upstream
                item.destTagHex.isNotEmpty() -> neighborRouteDao.getRoute(item.destTagHex)
                else -> null
            }
            val bestGateway = gatewayDao.getBestGateway(nowSec)
            val decision = outboundRouterLoop.resolveTargets(item, route, peers, nowSec, bestGateway)
            if (decision.targets.isEmpty()) {
                if (item.packetType == PacketType.BRIDGE_DELIVER) {
                    if (!item.isRelayForward && cloudReady) {
                        cloudRelayClient.sendReachFailed(item.msgId, currentGwId(), item.destTagHex, "TARGET_UNREACHABLE")
                    } else if (item.isRelayForward) {
                        emitLocalReachFailed(item.msgId, item.destTagHex, "TARGET_UNREACHABLE")
                    }
                    continue
                }
                val loraSent = !cloudReady && !isChannel &&
                    tryLoraBackupRelay(item.wireBytes, item.msgId, item.packetType, nowSec, nowMs)
                if (!loraSent && !cloudReady && !isChannel && !item.isRelayForward &&
                    (item.packetType == PacketType.MSG || item.packetType == PacketType.SOS_FLARE)
                ) {
                    if (dtnSyncLoop.parkLocalBundle(item.wireBytes, nowSec = nowSec) && item.packetType == PacketType.MSG) {
                        directMessageEngine.recordDtnParkedTrace(item.msgId, nowSec = nowSec)
                    }
                }
                if (!loraSent && item.retriesRemaining > 0 && (item.packetType == PacketType.SOS_FLARE || item.forceFlood)) {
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
            if (!anySent && item.packetType == PacketType.BRIDGE_DELIVER) {
                if (!item.isRelayForward && cloudReady) {
                    cloudRelayClient.sendReachFailed(item.msgId, currentGwId(), item.destTagHex, "GATT_SEND_FAILED")
                } else if (item.isRelayForward) {
                    emitLocalReachFailed(item.msgId, item.destTagHex, "GATT_SEND_FAILED")
                }
                continue
            }
            if (!anySent && !cloudReady && !isChannel && !item.isRelayForward &&
                (item.packetType == PacketType.MSG || item.packetType == PacketType.SOS_FLARE)
            ) {
                if (dtnSyncLoop.parkLocalBundle(item.wireBytes, nowSec = nowSec) && item.packetType == PacketType.MSG) {
                    directMessageEngine.recordDtnParkedTrace(item.msgId, nowSec = nowSec)
                }
            }
            if (!anySent && item.retriesRemaining > 0 && (item.packetType == PacketType.SOS_FLARE || item.forceFlood)) {
                deferredRetries.add(item.copy(retriesRemaining = item.retriesRemaining - 1))
            }
        }

        deferredRetries.forEach { outboundRouterLoop.enqueue(it) }
    }

    private suspend fun tryLoraBackupRelay(
        wireBytes: ByteArray,
        msgId: String,
        packetType: PacketType,
        nowSec: Long,
        nowMs: Long = nowSec * 1000L,
    ): Boolean {
        if (!loraBridgeAdapter.isConnected() || wireBytes.size > loraBridgeAdapter.maxPayloadBytes()) return false
        if (!deliveryTracker.canAttemptTarget(msgId, LORA_SUB_GHZ_TARGET, nowMs, LORA_RETRY_BACKOFF_MS)) {
            return false
        }
        val ok = loraBridgeAdapter.sendPacket(wireBytes)
        if (ok) {
            deliveryTracker.recordAttempt(msgId, LORA_SUB_GHZ_TARGET, nowMs)
            if (packetType == PacketType.MSG) {
                directMessageEngine.markRelayed(msgId, "LoRa Sub-GHz", nowSec)
            }
        }
        return ok
    }

    private suspend fun flushPendingOutboundRetries() {
        val peers = peerRegistry.snapshotSortedBySignal()
        val cloudReady = cloudRelayClient.isAuthenticated.value
        val myUid = identityDao.getIdentity()?.uid ?: return
        val pending = messageDao.getPendingOutbound(myUid)
        deliveryTracker.retainOnly(pending.map { it.msgId }.toSet())
        if (pending.isEmpty()) return

        val nowMs = System.currentTimeMillis()
        val nowSec = nowMs / 1000L

        for (msg in pending) {
            val frame = deliveryTracker.getCachedFrame(msg.msgId, nowSec)
                ?: directMessageEngine.buildWireBytesForMessage(msg, nowSec)?.also {
                    deliveryTracker.cacheFrame(msg.msgId, nowSec, it)
                }
                ?: continue

            if (cloudReady) {
                val uploaded = cloudRelayClient.uploadPacket(frame.wireBytes)
                if (uploaded != null) {
                    directMessageEngine.markAtServer(msg.msgId, nowSec = nowSec)
                    dtnSyncLoop.markDeliveredOrAtServer(msg.msgId, nowSec)
                    continue
                }
            }

            if (peers.isEmpty() || !isBluetoothEnabled()) {
                val loraSent = !cloudReady &&
                    tryLoraBackupRelay(frame.wireBytes, msg.msgId, frame.packetType, nowSec, nowMs)
                if (!loraSent && !cloudReady && dtnSyncLoop.parkLocalBundle(frame.wireBytes, nowSec = nowSec)) {
                    directMessageEngine.recordDtnParkedTrace(msg.msgId, nowSec = nowSec)
                }
                continue
            }
            val retryBackoffMs = if (msg.status == DeliveryStatus.AT_BRIDGE.name) {
                AT_BRIDGE_RETRY_BACKOFF_MS
            } else {
                OutboundDeliveryTracker.DEFAULT_RETRY_BACKOFF_MS
            }
            val route = frame.destTagHex.takeIf { it.isNotEmpty() }?.let { neighborRouteDao.getRoute(it) }
            val bestGw = gatewayDao.getBestGateway(nowSec)
            if (!cloudReady && route == null && bestGw == null) {
                if (dtnSyncLoop.parkLocalBundle(frame.wireBytes, nowSec = nowSec)) {
                    directMessageEngine.recordDtnParkedTrace(msg.msgId, nowSec = nowSec)
                }
            }
            val routedItem = OutboundRouterLoop.fromPacket(CborCodec.decodePacket(frame.wireBytes), frame.wireBytes)
            val fullDecision = outboundRouterLoop.resolveTargets(routedItem, route, peers, nowSec, bestGw)
            if (fullDecision.targets.isEmpty()) {
                if (!cloudReady) {
                    tryLoraBackupRelay(frame.wireBytes, msg.msgId, frame.packetType, nowSec, nowMs)
                }
                continue
            }
            val allowedPeers = deliveryTracker.selectPeersToAttempt(msg.msgId, peers, nowMs, retryBackoffMs)
            if (allowedPeers.isEmpty()) continue
            val decision = outboundRouterLoop.resolveTargets(routedItem, route, allowedPeers, nowSec, bestGw)
            if (decision.targets.isEmpty()) {
                if (!cloudReady) {
                    tryLoraBackupRelay(frame.wireBytes, msg.msgId, frame.packetType, nowSec, nowMs)
                }
                continue
            }
            var anySent = false
            for (peer in decision.targets) {
                deliveryTracker.recordAttempt(msg.msgId, peer.ephemeralNodeId, nowMs)
                val sent = gattTransport.sendPacket(peer.bluetoothAddress, frame.wireBytes)
                if (sent) {
                    anySent = true
                    directMessageEngine.markRelayed(msg.msgId, "Peer #${peer.ephemeralNodeId.take(4)}", nowSec)
                }
            }
            if (!anySent && !cloudReady) {
                tryLoraBackupRelay(frame.wireBytes, msg.msgId, frame.packetType, nowSec, nowMs)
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
        const val ACTION_RESUME_FILE = "com.mrgram.action.RESUME_FILE"
        const val EXTRA_TRANSFER_OR_MSG_ID = "transfer_or_msg_id"
        private const val OUTBOUND_SWEEP_INTERVAL_MS = 15_000L
        private const val AT_BRIDGE_RETRY_BACKOFF_MS = 60_000L
        private const val DTN_TIE_BREAK_DELAY_MS = 1_500L
        private const val DTN_SYNC_FIRST_NOTIFY_MS = 3_000L
        private const val DTN_SYNC_IDLE_NOTIFY_MS = 1_200L
        private const val FILE_RESUME_COOLDOWN_MS = 15_000L
        internal const val LORA_SUB_GHZ_TARGET = "LORA_SUB_GHZ"
        internal const val LORA_RETRY_BACKOFF_MS = 120_000L
    }
}
