package com.mrgram.daemon.p2p

import android.annotation.SuppressLint
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.net.wifi.p2p.WifiP2pConfig
import android.net.wifi.p2p.WifiP2pDevice
import android.net.wifi.p2p.WifiP2pInfo
import android.net.wifi.p2p.WifiP2pManager
import android.os.Looper
import android.util.Log
import androidx.core.content.ContextCompat
import com.mrgram.ui.navigation.PermissionChecker
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.atomic.AtomicBoolean
import javax.inject.Inject
import javax.inject.Singleton
import kotlin.coroutines.resume

interface ChunkPipeTransport {
    val incomingFrames: Flow<ByteArray>
    val groupOwnerHost: StateFlow<String?>

    fun isP2pSupported(): Boolean
    fun currentListenPort(): Int
    suspend fun ensureGroupServerReady(): Int
    suspend fun connectToPeerIfDiscovered(deviceNameHint: String? = null): String?
    suspend fun sendFrameToHost(host: String, port: Int, wireBytes: ByteArray): Boolean

    /**
     * Streams multiple length-prefixed frames over a single persistent TCP session when supported,
     * invoking [streamLoop] with a `writeFrame(wireBytes)` sink. Defaults to per-frame fallback for test doubles.
     */
    suspend fun sendFramesOverSession(
        host: String,
        port: Int,
        streamLoop: suspend (writeFrame: suspend (ByteArray) -> Boolean) -> Int,
    ): Int = streamLoop { frame -> sendFrameToHost(host, port, frame) }

    suspend fun shutdown()
}

/**
 * Physical Wi-Fi Direct (`WifiP2pManager`) + length-prefixed TCP chunk pipe (`S7-H1`, `S7-H5`, `S7.1-H1`).
 * Automatically degrades cleanly when hardware/permissions are absent (`currentListenPort == 0`).
 */
@Singleton
class WifiDirectTransport @Inject constructor(
    @ApplicationContext private val context: Context,
    private val permissionChecker: PermissionChecker,
) : ChunkPipeTransport {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val serverMutex = Mutex()
    private val _incomingFrames = MutableSharedFlow<ByteArray>(extraBufferCapacity = 256)
    override val incomingFrames: Flow<ByteArray> = _incomingFrames.asSharedFlow()

    private val _groupOwnerHost = MutableStateFlow<String?>(null)
    override val groupOwnerHost: StateFlow<String?> = _groupOwnerHost.asStateFlow()

    private val p2pManager: WifiP2pManager? by lazy {
        runCatching { context.getSystemService(Context.WIFI_P2P_SERVICE) as? WifiP2pManager }.getOrNull()
    }
    private var p2pChannel: WifiP2pManager.Channel? = null
    private var receiverRegistered = AtomicBoolean(false)

    @Volatile private var serverSocket: ServerSocket? = null
    @Volatile private var listenPort: Int = 0
    @Volatile private var discoveredDevices: List<WifiP2pDevice> = emptyList()

    private val p2pReceiver = object : BroadcastReceiver() {
        @SuppressLint("MissingPermission")
        override fun onReceive(ctx: Context?, intent: Intent?) {
            val mgr = p2pManager ?: return
            val ch = p2pChannel ?: return
            when (intent?.action) {
                WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION -> {
                    if (hasWifiDirectPermission()) {
                        runCatching {
                            mgr.requestPeers(ch) { list ->
                                discoveredDevices = list.deviceList.toList()
                            }
                        }
                    }
                }
                WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION -> {
                    runCatching {
                        mgr.requestConnectionInfo(ch) { info: WifiP2pInfo? ->
                            val host = info?.groupOwnerAddress?.hostAddress
                            _groupOwnerHost.value = if (info?.groupFormed == true) host else null
                        }
                    }
                }
            }
        }
    }

    private fun hasWifiDirectPermission(): Boolean = permissionChecker.snapshot().wifiLocationGranted

    override fun isP2pSupported(): Boolean = p2pManager != null && hasWifiDirectPermission()

    override fun currentListenPort(): Int = listenPort

    @SuppressLint("MissingPermission")
    override suspend fun ensureGroupServerReady(): Int = serverMutex.withLock {
        if (listenPort > 0 && serverSocket?.isClosed == false) {
            return@withLock listenPort
        }
        val started = withContext(Dispatchers.IO) {
            runCatching {
                val ss = ServerSocket(0)
                serverSocket = ss
                listenPort = ss.localPort
                scope.launch { acceptLoop(ss) }
                ss.localPort
            }.onFailure { err ->
                Log.w(TAG, "Failed to bind Wi-Fi Direct TCP server socket", err)
            }.getOrDefault(0)
        }
        if (started <= 0) return@withLock 0

        if (isP2pSupported()) {
            runCatching {
                val mgr = p2pManager ?: return@runCatching
                if (p2pChannel == null) {
                    p2pChannel = mgr.initialize(context, Looper.getMainLooper(), null)
                }
                registerReceiverIfNeeded()
                p2pChannel?.let { ch ->
                    mgr.createGroup(ch, object : WifiP2pManager.ActionListener {
                        override fun onSuccess() {
                            Log.d(TAG, "WifiP2p Group Owner ready on port $started")
                        }
                        override fun onFailure(reason: Int) {
                            Log.d(TAG, "WifiP2p createGroup deferred/busy ($reason)")
                        }
                    })
                }
            }
        }
        started
    }

    @SuppressLint("MissingPermission")
    override suspend fun connectToPeerIfDiscovered(deviceNameHint: String?): String? {
        _groupOwnerHost.value?.takeIf { it.isNotBlank() }?.let { return it }
        if (!isP2pSupported()) return null
        val mgr = p2pManager ?: return null
        val ch = p2pChannel ?: mgr.initialize(context, Looper.getMainLooper(), null).also { p2pChannel = it }
            ?: return null
        registerReceiverIfNeeded()

        runCatching {
            withTimeoutOrNull(3_000L) {
                suspendCancellableCoroutine { cont ->
                    mgr.discoverPeers(ch, object : WifiP2pManager.ActionListener {
                        override fun onSuccess() { if (cont.isActive) cont.resume(true) }
                        override fun onFailure(reason: Int) { if (cont.isActive) cont.resume(false) }
                    })
                }
            }
        }

        val snapshot = discoveredDevices
        val cleanHint = deviceNameHint?.trim()?.takeIf { it.isNotEmpty() }
        val target = if (cleanHint != null) {
            snapshot.firstOrNull { dev -> dev.deviceName.contains(cleanHint, ignoreCase = true) }
                ?: snapshot.singleOrNull()
                ?: return _groupOwnerHost.value
        } else {
            snapshot.firstOrNull() ?: return _groupOwnerHost.value
        }

        val cfg = WifiP2pConfig().apply {
            deviceAddress = target.deviceAddress
            // Client connects to the Group Owner hosting the ServerSocket at 192.168.49.1
            groupOwnerIntent = 0
        }
        val connectInitiated = withTimeoutOrNull(5_000L) {
            suspendCancellableCoroutine { cont ->
                mgr.connect(ch, cfg, object : WifiP2pManager.ActionListener {
                    override fun onSuccess() { if (cont.isActive) cont.resume(true) }
                    override fun onFailure(reason: Int) { if (cont.isActive) cont.resume(false) }
                })
            }
        } ?: false
        if (!connectInitiated) return _groupOwnerHost.value

        return _groupOwnerHost.value?.takeIf { it.isNotBlank() } ?: withTimeoutOrNull(GO_FORMATION_WAIT_MS) {
            groupOwnerHost.first { !it.isNullOrBlank() }
        }
    }

    override suspend fun sendFrameToHost(host: String, port: Int, wireBytes: ByteArray): Boolean =
        withContext(Dispatchers.IO) {
            if (host.isBlank() || port !in 1..65535 || wireBytes.isEmpty() || wireBytes.size > MAX_TCP_FRAME_BYTES) {
                return@withContext false
            }
            runCatching {
                Socket().use { sock ->
                    sock.connect(InetSocketAddress(host, port), CONNECT_TIMEOUT_MS)
                    sock.tcpNoDelay = true
                    sock.soTimeout = IO_TIMEOUT_MS
                    val dos = DataOutputStream(BufferedOutputStream(sock.getOutputStream()))
                    dos.writeInt(wireBytes.size)
                    dos.write(wireBytes)
                    dos.flush()
                }
                true
            }.onFailure { err ->
                Log.w(TAG, "Wi-Fi Direct TCP write failed to $host:$port", err)
            }.getOrDefault(false)
        }

    override suspend fun sendFramesOverSession(
        host: String,
        port: Int,
        streamLoop: suspend (writeFrame: suspend (ByteArray) -> Boolean) -> Int,
    ): Int = withContext(Dispatchers.IO) {
        if (host.isBlank() || port !in 1..65535) return@withContext 0
        runCatching {
            Socket().use { sock ->
                sock.connect(InetSocketAddress(host, port), CONNECT_TIMEOUT_MS)
                sock.tcpNoDelay = true
                sock.soTimeout = IO_TIMEOUT_MS
                val dos = DataOutputStream(BufferedOutputStream(sock.getOutputStream(), 32 * 1024))
                var bufferedFrames = 0
                val count = streamLoop { wireBytes ->
                    if (wireBytes.isEmpty() || wireBytes.size > MAX_TCP_FRAME_BYTES) {
                        false
                    } else {
                        runCatching {
                            dos.writeInt(wireBytes.size)
                            dos.write(wireBytes)
                            bufferedFrames++
                            if (bufferedFrames % 4 == 0) dos.flush()
                            true
                        }.getOrDefault(false)
                    }
                }
                runCatching { dos.flush() }
                count
            }
        }.onFailure { err ->
            Log.w(TAG, "Wi-Fi Direct persistent TCP session failed to $host:$port", err)
        }.getOrDefault(0)
    }

    override suspend fun shutdown() {
        serverMutex.withLock {
            runCatching { serverSocket?.close() }
            serverSocket = null
            listenPort = 0
            if (receiverRegistered.compareAndSet(true, false)) {
                runCatching { context.unregisterReceiver(p2pReceiver) }
            }
            runCatching {
                val mgr = p2pManager
                val ch = p2pChannel
                if (mgr != null && ch != null && hasWifiDirectPermission()) {
                    mgr.removeGroup(ch, null)
                }
            }
        }
    }

    private fun registerReceiverIfNeeded() {
        if (receiverRegistered.compareAndSet(false, true)) {
            val filter = IntentFilter().apply {
                addAction(WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION)
            }
            runCatching {
                ContextCompat.registerReceiver(context, p2pReceiver, filter, ContextCompat.RECEIVER_EXPORTED)
            }.onFailure {
                receiverRegistered.set(false)
            }
        }
    }

    private fun acceptLoop(ss: ServerSocket) {
        while (!ss.isClosed) {
            val client = runCatching { ss.accept() }.getOrNull() ?: break
            scope.launch {
                runCatching {
                    client.use { s ->
                        s.soTimeout = IO_TIMEOUT_MS
                        val dis = DataInputStream(BufferedInputStream(s.getInputStream(), 32 * 1024))
                        while (!s.isClosed) {
                            val len = dis.readInt()
                            if (len <= 0 || len > MAX_TCP_FRAME_BYTES) break
                            val buf = ByteArray(len)
                            dis.readFully(buf)
                            _incomingFrames.emit(buf)
                        }
                    }
                }
            }
        }
    }

    companion object {
        private const val TAG = "WifiDirectTransport"
        private const val MAX_TCP_FRAME_BYTES = 64 * 1024
        private const val CONNECT_TIMEOUT_MS = 4_000
        private const val IO_TIMEOUT_MS = 8_000
        private const val GO_FORMATION_WAIT_MS = 4_000L
        const val DEFAULT_GO_IP = "192.168.49.1"
    }
}
