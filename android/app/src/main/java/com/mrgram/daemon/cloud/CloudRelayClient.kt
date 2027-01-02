package com.mrgram.daemon.cloud

import android.util.Log
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.CborCodec
import com.mrgram.data.repo.IdentityRepository
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import javax.inject.Inject
import javax.inject.Singleton

data class CloudDownPacket(
    val packetBytes: ByteArray,
    val msgId: String,
    val destTag: String,
    val reason: String,
    val leaseTag: String = "",
    val hopDistance: Int = 0,
    val gwId: String = "",
)

data class UploadAckResult(
    val msgId: String,
    val packetId: String,
    val stage: String,
    val deliveredToSocket: Boolean,
)

data class DirectoryProfile(
    val uid: String,
    val serverRoutingToken: String,
    val handle: String,
    val displayName: String,
    val ed25519Pub: String,
    val x25519Pub: String,
    val sig: String = "",
    val updatedAt: Long = 0L,
)

@Singleton
class CloudRelayClient @Inject constructor(
    private val identityRepository: IdentityRepository,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private val _isAuthenticated = MutableStateFlow(false)
    val isAuthenticated: StateFlow<Boolean> = _isAuthenticated.asStateFlow()

    private val _incomingPackets = MutableSharedFlow<CloudDownPacket>(extraBufferCapacity = 64)
    val incomingPackets: SharedFlow<CloudDownPacket> = _incomingPackets.asSharedFlow()

    private val _onlineTokens = MutableStateFlow<Set<String>>(emptySet())
    val onlineTokens: StateFlow<Set<String>> = _onlineTokens.asStateFlow()

    private val pendingUploadAcks = ConcurrentHashMap<String, CompletableDeferred<UploadAckResult>>()

    @Volatile private var activeSocket: Rfc6455WebSocket? = null
    @Volatile private var desiredUrl: String? = null
    @Volatile private var desiredGwId: String = ""
    @Volatile private var desiredBridgeActive: Boolean = false
    @Volatile private var desiredAcceptsFiles: Boolean = false
    @Volatile private var desiredTags: List<String> = emptyList()
    @Volatile private var desiredContactTokens: List<String> = emptyList()
    @Volatile private var shouldStayConnected: Boolean = false
    private var reconnectJob: Job? = null
    private var pingJob: Job? = null

    init {
        FcmTokenHolder.setOnTokenChangedListener { token ->
            registerFcmToken(token)
        }
    }

    fun registerFcmToken(fcmToken: String) {
        val clean = fcmToken.trim()
        if (clean.isEmpty()) return
        if (_isAuthenticated.value) {
            val payload = JSONObject()
                .put("type", "REGISTER_FCM")
                .put("fcmToken", clean)
                .toString()
            scope.launch { activeSocket?.sendText(payload) }
        }
    }

    fun connect(
        serverUrl: String,
        gwId: String,
        bridgeActive: Boolean,
        acceptsFiles: Boolean,
        destTags: List<String>,
        contactTokens: List<String>,
    ) {
        val normalized = normalizeBaseUrl(serverUrl)
        val urlChanged = desiredUrl != null && desiredUrl != normalized
        desiredUrl = normalized
        desiredGwId = gwId
        desiredBridgeActive = bridgeActive
        desiredAcceptsFiles = acceptsFiles
        desiredTags = destTags.distinct()
        desiredContactTokens = contactTokens.distinct()
        shouldStayConnected = true

        scope.launch {
            if (urlChanged) {
                closeSocketOnly()
            }
            if (activeSocket == null && reconnectJob?.isActive != true) {
                openWebSocket(normalized)
            }
        }
    }

    fun disconnect() {
        shouldStayConnected = false
        reconnectJob?.cancel()
        reconnectJob = null
        _onlineTokens.value = emptySet()
        scope.launch { closeSocketOnly() }
    }

    fun updateSubscriptions(destTags: List<String>) {
        desiredTags = destTags.distinct()
        if (_isAuthenticated.value) {
            scope.launch { sendSubscribeTags(desiredTags) }
        }
    }

    fun updateBridgeStatus(active: Boolean, gwId: String, acceptsFiles: Boolean) {
        desiredBridgeActive = active
        desiredGwId = gwId
        desiredAcceptsFiles = acceptsFiles
        if (_isAuthenticated.value) {
            val payload = JSONObject()
                .put("type", "BRIDGE_STATUS")
                .put("active", active)
                .put("gwId", gwId)
                .put("acceptsFiles", acceptsFiles)
                .toString()
            scope.launch { activeSocket?.sendText(payload) }
        }
    }

    fun queryPresence(contactTokens: List<String>) {
        desiredContactTokens = contactTokens.distinct()
        if (_isAuthenticated.value && desiredContactTokens.isNotEmpty()) {
            val arr = JSONArray()
            desiredContactTokens.forEach { arr.put(it) }
            val payload = JSONObject()
                .put("type", "PRESENCE_QUERY")
                .put("tokens", arr)
                .toString()
            scope.launch { activeSocket?.sendText(payload) }
        }
    }

    fun sendReachFailed(
        msgIdHex: String,
        gwId: String,
        destTagHex: String = "",
        reason: String = "TARGET_UNREACHABLE",
    ) {
        if (!_isAuthenticated.value) return
        val payload = JSONObject()
            .put("type", "REACH_FAILED")
            .put("msgId", msgIdHex)
            .put("gwId", gwId)
            .put("destTag", destTagHex)
            .put("reason", reason)
            .toString()
        scope.launch { activeSocket?.sendText(payload) }
    }

    suspend fun uploadPacket(
        wireBytes: ByteArray,
        targetTokenHex: String? = null,
        timeoutMs: Long = 5_000L,
    ): UploadAckResult? = withContext(Dispatchers.IO) {
        val ws = activeSocket ?: return@withContext null
        if (!_isAuthenticated.value) return@withContext null

        val pkt = runCatching { CborCodec.decodePacket(wireBytes) }.getOrNull() ?: return@withContext null
        val packetIdHex = HexUtils.toHex(pkt.packetId)
        val deferred = CompletableDeferred<UploadAckResult>()
        pendingUploadAcks[packetIdHex] = deferred

        val b64 = Base64.getUrlEncoder().withoutPadding().encodeToString(wireBytes)
        val payload = JSONObject()
            .put("type", "PACKET_UP")
            .put("packetB64", b64)
        if (!targetTokenHex.isNullOrBlank()) {
            payload.put("targetTokenHex", targetTokenHex)
        }

        if (!ws.sendText(payload.toString())) {
            pendingUploadAcks.remove(packetIdHex)
            return@withContext null
        }

        try {
            withTimeoutOrNull(timeoutMs) { deferred.await() }
        } finally {
            pendingUploadAcks.remove(packetIdHex)
        }
    }

    suspend fun registerDirectory(serverUrl: String, handle: String): Result<DirectoryProfile> =
        withContext(Dispatchers.IO) {
            runCatching {
                val id = identityRepository.getIdentity() ?: error("Identity missing")
                val secrets = identityRepository.getVaultSecrets() ?: error("Private keys missing")
                val cleanHandle = handle.trim().trimStart('@').lowercase()
                require(cleanHandle.matches(Regex("^[a-z0-9_]{2,32}$"))) {
                    "Handle must be 2–32 alphanumeric/underscore characters"
                }

                val edPubBytes = HexUtils.fromHex(id.ed25519Pub)
                val tokenHex = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(edPubBytes))
                val msgBytes = CryptoManager.buildDirectoryRegisterPayload(tokenHex, cleanHandle, id.x25519Pub)
                val sigHex = HexUtils.toHex(CryptoManager.signEd25519(secrets.ed25519Priv, msgBytes))

                val bodyJson = JSONObject()
                    .put("uid", id.uid)
                    .put("serverRoutingToken", tokenHex)
                    .put("handle", cleanHandle)
                    .put("displayName", id.displayName)
                    .put("ed25519Pub", id.ed25519Pub)
                    .put("x25519Pub", id.x25519Pub)
                    .put("sig", sigHex)
                    .toString()

                val base = normalizeBaseUrl(serverUrl)
                val conn = (URL("$base/api/v1/directory/register").openConnection() as HttpURLConnection).apply {
                    requestMethod = "POST"
                    connectTimeout = 10_000
                    readTimeout = 10_000
                    doOutput = true
                    setRequestProperty("Content-Type", "application/json")
                }
                try {
                    conn.outputStream.use { it.write(bodyJson.toByteArray(Charsets.UTF_8)) }
                    val code = conn.responseCode
                    val raw = (if (code in 200..299) conn.inputStream else conn.errorStream)
                        ?.bufferedReader(Charsets.UTF_8)?.readText().orEmpty()
                    if (code !in 200..299) {
                        val err = runCatching { JSONObject(raw).optString("error") }.getOrNull()
                        error(err?.takeIf { it.isNotBlank() } ?: "Directory register failed ($code)")
                    }
                    parseDirectoryProfile(JSONObject(raw).getJSONObject("entry"))
                } finally {
                    conn.disconnect()
                }
            }
        }

    suspend fun lookupDirectoryByHandle(serverUrl: String, handle: String): Result<DirectoryProfile> =
        withContext(Dispatchers.IO) {
            runCatching {
                val cleanHandle = handle.trim().trimStart('@').lowercase()
                require(cleanHandle.isNotEmpty()) { "Enter a @handle to search" }
                val base = normalizeBaseUrl(serverUrl)
                val encoded = URLEncoder.encode(cleanHandle, "UTF-8")
                val conn = (URL("$base/api/v1/directory/lookup?handle=$encoded").openConnection() as HttpURLConnection).apply {
                    requestMethod = "GET"
                    connectTimeout = 10_000
                    readTimeout = 10_000
                }
                try {
                    val code = conn.responseCode
                    val raw = (if (code in 200..299) conn.inputStream else conn.errorStream)
                        ?.bufferedReader(Charsets.UTF_8)?.readText().orEmpty()
                    if (code !in 200..299) {
                        val err = runCatching { JSONObject(raw).optString("error") }.getOrNull()
                        error(err?.takeIf { it.isNotBlank() } ?: "Lookup failed ($code)")
                    }
                    parseDirectoryProfile(JSONObject(raw).getJSONObject("entry"))
                } finally {
                    conn.disconnect()
                }
            }
        }

    suspend fun syncDirectory(
        serverUrl: String,
        sinceSec: Long = 0L,
        limit: Int = 200,
        afterToken: String? = null,
    ): Result<Pair<List<DirectoryProfile>, Long>> =
        withContext(Dispatchers.IO) {
            runCatching {
                val base = normalizeBaseUrl(serverUrl)
                val safeSince = sinceSec.coerceAtLeast(0L)
                val safeLimit = limit.coerceIn(1, 500)
                val afterParam = afterToken?.trim()?.lowercase()?.takeIf { it.isNotEmpty() }
                    ?.let { "&afterToken=${URLEncoder.encode(it, "UTF-8")}" }.orEmpty()
                val conn = (URL("$base/api/v1/directory/sync?since=$safeSince&limit=$safeLimit$afterParam").openConnection() as HttpURLConnection).apply {
                    requestMethod = "GET"
                    connectTimeout = 10_000
                    readTimeout = 10_000
                }
                try {
                    val code = conn.responseCode
                    val raw = (if (code in 200..299) conn.inputStream else conn.errorStream)
                        ?.bufferedReader(Charsets.UTF_8)?.readText().orEmpty()
                    if (code !in 200..299) {
                        val err = runCatching { JSONObject(raw).optString("error") }.getOrNull()
                        error(err?.takeIf { it.isNotBlank() } ?: "Directory sync failed ($code)")
                    }
                    val root = JSONObject(raw)
                    val arr = root.optJSONArray("entries") ?: org.json.JSONArray()
                    val list = ArrayList<DirectoryProfile>(arr.length())
                    for (i in 0 until arr.length()) {
                        list.add(parseDirectoryProfile(arr.getJSONObject(i)))
                    }
                    val syncedAt = root.optLong("syncedAt", System.currentTimeMillis() / 1000L)
                    list.toList() to syncedAt
                } finally {
                    conn.disconnect()
                }
            }
        }

    private fun openWebSocket(baseHttpUrl: String) {
        val wsUrl = toWebSocketUrl(baseHttpUrl)
        lateinit var client: Rfc6455WebSocket
        client = Rfc6455WebSocket(
            url = wsUrl,
            onTextMessage = { text -> scope.launch { handleTextFrame(client, text) } },
            onClosed = { reason ->
                Log.d(TAG, "CloudRelay WS closed: $reason")
                handleSocketDown(client)
            },
        )
        activeSocket = client
        client.connectAsync()

        pingJob?.cancel()
        pingJob = scope.launch {
            while (isActive && activeSocket === client) {
                delay(25_000L)
                if (activeSocket === client && _isAuthenticated.value) {
                    client.sendPing()
                }
            }
        }
    }

    private suspend fun handleTextFrame(ws: Rfc6455WebSocket, text: String) {
        val json = runCatching { JSONObject(text) }.getOrNull() ?: return
        when (json.optString("type")) {
            "AUTH_CHALLENGE" -> {
                val nonce = json.optString("nonce", "")
                val id = identityRepository.getIdentity() ?: return
                val secrets = identityRepository.getVaultSecrets() ?: return
                val edPubBytes = HexUtils.fromHex(id.ed25519Pub)
                val tokenHex = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(edPubBytes))
                val gwId = desiredGwId
                val authPayload = CryptoManager.buildWsAuthPayload(nonce, tokenHex, gwId)
                val sigHex = HexUtils.toHex(CryptoManager.signEd25519(secrets.ed25519Priv, authPayload))

                val resp = JSONObject()
                    .put("type", "AUTH_RESPONSE")
                    .put("serverRoutingToken", tokenHex)
                    .put("ed25519Pub", id.ed25519Pub)
                    .put("nonce", nonce)
                    .put("bridgeActive", desiredBridgeActive)
                    .put("bridgeAcceptsFiles", desiredAcceptsFiles)
                    .put("sig", sigHex)
                if (gwId.isNotEmpty()) resp.put("gwId", gwId)
                FcmTokenHolder.currentToken?.takeIf { it.isNotEmpty() }?.let { resp.put("fcmToken", it) }
                ws.sendText(resp.toString())
            }

            "AUTH_OK" -> {
                _isAuthenticated.value = true
                sendSubscribeTags(desiredTags)
                if (desiredContactTokens.isNotEmpty()) {
                    queryPresence(desiredContactTokens)
                }
            }

            "AUTH_ERROR" -> {
                Log.w(TAG, "CloudRelay auth error: ${json.optString("error")}")
                _isAuthenticated.value = false
            }

            "UPLOAD_ACK" -> {
                val ack = UploadAckResult(
                    msgId = json.optString("msgId", ""),
                    packetId = json.optString("packetId", ""),
                    stage = json.optString("stage", "AT_SERVER"),
                    deliveredToSocket = json.optBoolean("deliveredToSocket", false),
                )
                pendingUploadAcks.remove(ack.packetId)?.complete(ack)
            }

            "PACKET_DOWN" -> {
                val b64 = json.optString("packetB64", "")
                val rawBytes = runCatching { Base64.getUrlDecoder().decode(b64) }.getOrNull() ?: return
                _incomingPackets.tryEmit(
                    CloudDownPacket(
                        packetBytes = rawBytes,
                        msgId = json.optString("msgId", ""),
                        destTag = json.optString("destTag", ""),
                        reason = json.optString("reason", "DIRECT_WS"),
                        leaseTag = json.optString("leaseTag", ""),
                        hopDistance = json.optInt("hopDistance", 0),
                        gwId = json.optString("gwId", ""),
                    )
                )
            }

            "PRESENCE_RESULT" -> {
                val onlineObj = json.optJSONObject("online") ?: return
                val activeSet = buildSet {
                    val keys = onlineObj.keys()
                    while (keys.hasNext()) {
                        val k = keys.next()
                        if (onlineObj.optBoolean(k, false)) add(k)
                    }
                }
                _onlineTokens.value = activeSet
            }
        }
    }

    private fun sendSubscribeTags(tags: List<String>) {
        val arr = JSONArray()
        tags.forEach { arr.put(it) }
        activeSocket?.sendText(
            JSONObject()
                .put("type", "SUBSCRIBE_TAGS")
                .put("destTags", arr)
                .toString()
        )
    }

    private fun handleSocketDown(ws: Rfc6455WebSocket) {
        if (activeSocket === ws) {
            activeSocket = null
        }
        pingJob?.cancel()
        pingJob = null
        _isAuthenticated.value = false
        pendingUploadAcks.values.forEach { it.cancel() }
        pendingUploadAcks.clear()

        if (shouldStayConnected) {
            scheduleReconnect()
        }
    }

    private fun scheduleReconnect() {
        if (reconnectJob?.isActive == true) return
        reconnectJob = scope.launch {
            delay(RECONNECT_DELAY_MS)
            val url = desiredUrl
            if (shouldStayConnected && activeSocket == null && !url.isNullOrBlank()) {
                openWebSocket(url)
            }
        }
    }

    private fun closeSocketOnly() {
        pingJob?.cancel()
        pingJob = null
        _isAuthenticated.value = false
        val ws = activeSocket
        activeSocket = null
        ws?.close("Client shutdown")
        pendingUploadAcks.values.forEach { it.cancel() }
        pendingUploadAcks.clear()
    }

    private fun parseDirectoryProfile(entry: JSONObject): DirectoryProfile = DirectoryProfile(
        uid = entry.getString("uid"),
        serverRoutingToken = entry.getString("serverRoutingToken"),
        handle = entry.getString("handle"),
        displayName = entry.getString("displayName"),
        ed25519Pub = entry.getString("ed25519Pub"),
        x25519Pub = entry.getString("x25519Pub"),
        sig = entry.optString("sig", ""),
        updatedAt = entry.optLong("updatedAt", 0L),
    )

    companion object {
        private const val TAG = "CloudRelayClient"
        private const val RECONNECT_DELAY_MS = 4_000L

        fun normalizeBaseUrl(raw: String): String {
            val trimmed = raw.trim().trimEnd('/')
            return when {
                trimmed.startsWith("ws://") -> "http://" + trimmed.removePrefix("ws://")
                trimmed.startsWith("wss://") -> "https://" + trimmed.removePrefix("wss://")
                trimmed.startsWith("http://") || trimmed.startsWith("https://") -> trimmed
                else -> "http://$trimmed"
            }.removeSuffix("/ws")
        }

        fun toWebSocketUrl(baseHttpUrl: String): String {
            val clean = normalizeBaseUrl(baseHttpUrl)
            val wsBase = when {
                clean.startsWith("https://") -> "wss://" + clean.removePrefix("https://")
                else -> "ws://" + clean.removePrefix("http://")
            }
            return "$wsBase/ws"
        }
    }
}
