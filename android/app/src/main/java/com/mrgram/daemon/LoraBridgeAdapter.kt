package com.mrgram.daemon

import android.app.PendingIntent
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.hardware.usb.UsbConstants
import android.hardware.usb.UsbDevice
import android.hardware.usb.UsbManager
import android.os.Build
import android.util.Log
import androidx.core.content.ContextCompat
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.io.ByteArrayOutputStream
import java.util.concurrent.atomic.AtomicBoolean
import javax.inject.Inject
import javax.inject.Singleton

enum class LoraBand(
    val code: String,
    val label: String,
    val frequencyHz: Long,
) {
    IN865("IN865", "IN865 · 865 MHz", 865_200_000L),
    EU868("EU868", "EU868 · 868 MHz", 868_100_000L),
    US915("US915", "US915 · 915 MHz", 915_000_000L),
}

enum class LoraConnectionMode {
    DISCONNECTED,
    USB_OTG,
    BLE_UART,
}

data class LoraDeviceDescriptor(
    val id: String,
    val name: String,
    val mode: LoraConnectionMode,
    val vendorId: Int = 0,
    val productId: Int = 0,
)

data class LoraPingResult(
    val band: LoraBand,
    val rssiDbm: Int?,
    val snrDb: Double?,
    val latencyMs: Long,
    val timestampMs: Long,
)

data class LoraStatusSnapshot(
    val connected: Boolean = false,
    val mode: LoraConnectionMode = LoraConnectionMode.DISCONNECTED,
    val activeDevice: LoraDeviceDescriptor? = null,
    val band: LoraBand = LoraBand.IN865,
    val txCount: Long = 0L,
    val rxCount: Long = 0L,
    val lastPing: LoraPingResult? = null,
    val statusNotice: String = "No external SX1262 LoRa board connected",
)

interface PhysicalTransport {
    val incomingFrames: Flow<ByteArray>
    fun isConnected(): Boolean
    fun maxPayloadBytes(): Int
    suspend fun sendPacket(wireBytes: ByteArray): Boolean
}

interface LoraLinkDriver {
    suspend fun scanDevices(): List<LoraDeviceDescriptor>
    suspend fun open(device: LoraDeviceDescriptor, band: LoraBand): Boolean
    suspend fun setBand(band: LoraBand): Boolean
    suspend fun sendRawFrame(kissBytes: ByteArray): Boolean
    suspend fun sendPing(band: LoraBand): LoraPingResult?
    val incomingKissFrames: Flow<ByteArray>
    suspend fun close()
}

/**
 * KISS-like byte-stuffed serial framing (`FEND=0xC0`, `FESC=0xDB`) with 16-bit CRC
 * for USB-OTG CDC-ACM & BLE UART SX1262 transceivers (`S8-H5`).
 */
object LoraKissCodec {
    internal const val FEND: Int = 0xC0
    private const val FESC: Int = 0xDB
    private const val TFEND: Int = 0xDC
    private const val TFESC: Int = 0xDD
    private const val CMD_DATA: Int = 0x00

    fun encodeFrame(payload: ByteArray): ByteArray {
        val crc = crc16Ccitt(payload)
        val out = ByteArrayOutputStream(payload.size + 12)
        out.write(FEND)
        out.write(CMD_DATA)
        for (b in payload) writeEscaped(out, b.toInt() and 0xFF)
        writeEscaped(out, (crc ushr 8) and 0xFF)
        writeEscaped(out, crc and 0xFF)
        out.write(FEND)
        return out.toByteArray()
    }

    fun decodeFrame(frameBytes: ByteArray): ByteArray? {
        if (frameBytes.size < 6) return null
        val start = frameBytes.indexOfFirst { (it.toInt() and 0xFF) == FEND }
        if (start < 0 || start + 2 >= frameBytes.size) return null
        val buf = ByteArrayOutputStream(frameBytes.size)
        var i = start + 1
        // Skip optional leading FENDs
        while (i < frameBytes.size && (frameBytes[i].toInt() and 0xFF) == FEND) i++
        if (i >= frameBytes.size) return null
        val cmd = frameBytes[i++].toInt() and 0xFF
        if (cmd != CMD_DATA) return null

        var escaped = false
        while (i < frameBytes.size) {
            val v = frameBytes[i++].toInt() and 0xFF
            if (v == FEND) break
            if (escaped) {
                escaped = false
                when (v) {
                    TFEND -> buf.write(FEND)
                    TFESC -> buf.write(FESC)
                    else -> return null
                }
            } else if (v == FESC) {
                escaped = true
            } else {
                buf.write(v)
            }
        }
        val raw = buf.toByteArray()
        if (raw.size < 3) return null
        val body = raw.copyOfRange(0, raw.size - 2)
        val rxCrc = ((raw[raw.size - 2].toInt() and 0xFF) shl 8) or (raw[raw.size - 1].toInt() and 0xFF)
        if (rxCrc != crc16Ccitt(body)) return null
        return body
    }

    private fun writeEscaped(out: ByteArrayOutputStream, byteVal: Int) {
        when (byteVal) {
            FEND -> {
                out.write(FESC)
                out.write(TFEND)
            }
            FESC -> {
                out.write(FESC)
                out.write(TFESC)
            }
            else -> out.write(byteVal)
        }
    }

    private fun crc16Ccitt(data: ByteArray): Int {
        var crc = 0xFFFF
        for (b in data) {
            crc = crc xor ((b.toInt() and 0xFF) shl 8)
            repeat(8) {
                crc = if ((crc and 0x8000) != 0) ((crc shl 1) xor 0x1021) and 0xFFFF else (crc shl 1) and 0xFFFF
            }
        }
        return crc
    }
}

/**
 * Bounded streaming KISS frame reassembler (`S8.1-H2`).
 * Handles both fragmented USB 64-byte bulk transfers and coalesced multi-frame bursts.
 */
class KissStreamAccumulator(
    private val maxFrameBytes: Int = DEFAULT_MAX_BUFFER_BYTES,
) {
    private val buf = ByteArrayOutputStream(256)
    private var inFrame = false

    @Synchronized
    fun push(chunk: ByteArray): List<ByteArray> {
        if (chunk.isEmpty()) return emptyList()
        val frames = ArrayList<ByteArray>(2)
        for (rawByte in chunk) {
            val b = rawByte.toInt() and 0xFF
            if (b == LoraKissCodec.FEND) {
                if (inFrame && buf.size() > 0) {
                    val out = ByteArrayOutputStream(buf.size() + 2)
                    out.write(LoraKissCodec.FEND)
                    buf.writeTo(out)
                    out.write(LoraKissCodec.FEND)
                    frames.add(out.toByteArray())
                    buf.reset()
                }
                inFrame = true
            } else if (inFrame) {
                if (buf.size() >= maxFrameBytes) {
                    // Corrupt/runaway frame exceeding buffer limit: reset cleanly
                    buf.reset()
                    inFrame = false
                } else {
                    buf.write(b)
                }
            }
        }
        return frames
    }

    @Synchronized
    fun reset() {
        buf.reset()
        inFrame = false
    }

    companion object {
        const val DEFAULT_MAX_BUFFER_BYTES = 1024
    }
}

/**
 * Real Android `UsbManager` driver probing USB-OTG serial chips (`CP210x`, `CH340`, `ESP32-S3 USB-JTAG`, `FTDI`)
 * with Android host permission prompting, CDC-ACM `115200 8N1` line coding, and safe detach handling.
 */
class UsbSerialLoraDriver(
    private val context: Context,
) : LoraLinkDriver {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val _incoming = MutableSharedFlow<ByteArray>(extraBufferCapacity = 32)
    override val incomingKissFrames: Flow<ByteArray> = _incoming.asSharedFlow()

    private val usbManager: UsbManager? by lazy {
        runCatching { context.getSystemService(Context.USB_SERVICE) as? UsbManager }.getOrNull()
    }
    private var openConnection: android.hardware.usb.UsbDeviceConnection? = null
    private var openInterface: android.hardware.usb.UsbInterface? = null
    private var outEndpoint: android.hardware.usb.UsbEndpoint? = null
    private var inEndpoint: android.hardware.usb.UsbEndpoint? = null
    private var readJob: Job? = null

    override suspend fun scanDevices(): List<LoraDeviceDescriptor> = withContext(Dispatchers.IO) {
        val mgr = usbManager ?: return@withContext emptyList()
        runCatching {
            mgr.deviceList.values.filter { dev ->
                dev.vendorId in KNOWN_LORA_USB_VIDS || hasBulkEndpoints(dev)
            }.map { dev ->
                LoraDeviceDescriptor(
                    id = "usb:${dev.deviceName}",
                    name = dev.productName?.takeIf { it.isNotBlank() } ?: "USB LoRa (${dev.vendorId.toString(16)})",
                    mode = LoraConnectionMode.USB_OTG,
                    vendorId = dev.vendorId,
                    productId = dev.productId,
                )
            }
        }.getOrDefault(emptyList())
    }

    override suspend fun open(device: LoraDeviceDescriptor, band: LoraBand): Boolean = withContext(Dispatchers.IO) {
        close()
        val mgr = usbManager ?: return@withContext false
        val usbDev = mgr.deviceList.values.firstOrNull { "usb:${it.deviceName}" == device.id }
            ?: return@withContext false
        if (!mgr.hasPermission(usbDev)) {
            val granted = requestUsbPermission(mgr, usbDev)
            if (!granted) return@withContext false
        }

        val intf = findBulkInterface(usbDev) ?: return@withContext false
        val endpoints = findBulkEndpoints(intf) ?: return@withContext false
        val conn = runCatching { mgr.openDevice(usbDev) }.getOrNull() ?: return@withContext false
        if (!conn.claimInterface(intf, true)) {
            runCatching { conn.close() }
            return@withContext false
        }

        configureCdcLineCoding(conn, intf.id)

        openConnection = conn
        openInterface = intf
        inEndpoint = endpoints.first
        outEndpoint = endpoints.second

        setBand(band)
        val readBufSize = endpoints.first.maxPacketSize.coerceIn(64, 512)
        readJob = scope.launch {
            val buf = ByteArray(readBufSize)
            while (isActive && openConnection != null) {
                val read = runCatching {
                    conn.bulkTransfer(inEndpoint, buf, buf.size, 500)
                }.getOrDefault(-1)
                if (read > 0) {
                    _incoming.emit(buf.copyOf(read))
                }
            }
        }
        true
    }

    private suspend fun requestUsbPermission(mgr: UsbManager, usbDev: UsbDevice): Boolean {
        val result = CompletableDeferred<Boolean>()
        val receiver = object : BroadcastReceiver() {
            override fun onReceive(ctx: Context?, intent: Intent?) {
                if (intent?.action != ACTION_USB_PERMISSION) return
                val extraDev = extractUsbDevice(intent)
                if (extraDev != null && extraDev.deviceId != usbDev.deviceId) return
                val granted = intent.getBooleanExtra(UsbManager.EXTRA_PERMISSION_GRANTED, false)
                result.complete(granted)
            }
        }
        val filter = IntentFilter(ACTION_USB_PERMISSION)
        val registered = runCatching {
            ContextCompat.registerReceiver(context, receiver, filter, ContextCompat.RECEIVER_NOT_EXPORTED)
        }.isSuccess
        if (!registered) return false

        return try {
            val permIntent = Intent(ACTION_USB_PERMISSION).setPackage(context.packageName)
            val flags = PendingIntent.FLAG_UPDATE_CURRENT or
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) PendingIntent.FLAG_MUTABLE else 0
            val pendingIntent = PendingIntent.getBroadcast(context, usbDev.deviceId, permIntent, flags)
            mgr.requestPermission(usbDev, pendingIntent)
            withTimeoutOrNull(USB_PERMISSION_TIMEOUT_MS) { result.await() } ?: false
        } finally {
            runCatching { context.unregisterReceiver(receiver) }
        }
    }

    private fun configureCdcLineCoding(
        conn: android.hardware.usb.UsbDeviceConnection,
        interfaceId: Int,
    ) {
        // CDC-ACM SET_LINE_CODING: 115200 baud LE (0x0001C200), 1 stop bit (0), no parity (0), 8 data bits (8)
        val lineCoding = byteArrayOf(
            0x00, 0xC2.toByte(), 0x01, 0x00,
            0x00, 0x00, 0x08,
        )
        runCatching {
            conn.controlTransfer(0x21, 0x20, 0, interfaceId, lineCoding, lineCoding.size, 500)
            // CDC-ACM SET_CONTROL_LINE_STATE: DTR (bit 0) | RTS (bit 1) = 0x03
            conn.controlTransfer(0x21, 0x22, 0x03, interfaceId, null, 0, 500)
        }
    }

    @Suppress("DEPRECATION")
    private fun extractUsbDevice(intent: Intent): UsbDevice? =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            intent.getParcelableExtra(UsbManager.EXTRA_DEVICE, UsbDevice::class.java)
        } else {
            intent.getParcelableExtra(UsbManager.EXTRA_DEVICE)
        }

    override suspend fun setBand(band: LoraBand): Boolean = withContext(Dispatchers.IO) {
        val conn = openConnection ?: return@withContext false
        val outEp = outEndpoint ?: return@withContext false
        val cmd = "AT+FREQ=${band.frequencyHz}\r\n".toByteArray(Charsets.US_ASCII)
        runCatching { conn.bulkTransfer(outEp, cmd, cmd.size, 1_000) >= 0 }.getOrDefault(false)
    }

    override suspend fun sendRawFrame(kissBytes: ByteArray): Boolean = withContext(Dispatchers.IO) {
        val conn = openConnection ?: return@withContext false
        val outEp = outEndpoint ?: return@withContext false
        runCatching { conn.bulkTransfer(outEp, kissBytes, kissBytes.size, 2_000) >= 0 }.getOrDefault(false)
    }

    override suspend fun sendPing(band: LoraBand): LoraPingResult? {
        val t0 = System.currentTimeMillis()
        val pongDeferred = kotlinx.coroutines.CompletableDeferred<Pair<Int?, Double?>>()
        val listenJob = scope.launch {
            incomingKissFrames.collect { raw ->
                val text = LoraKissCodec.decodeFrame(raw)?.toString(Charsets.UTF_8) ?: return@collect
                if (text.startsWith("MRGRAM_LORA_PONG:")) {
                    val parts = text.removePrefix("MRGRAM_LORA_PONG:").split(":")
                    val rssi = parts.getOrNull(0)?.toIntOrNull()
                    val snr = parts.getOrNull(1)?.toDoubleOrNull()
                    pongDeferred.complete(rssi to snr)
                }
            }
        }
        val ok = sendRawFrame(LoraKissCodec.encodeFrame("MRGRAM_LORA_PING:${band.code}".toByteArray(Charsets.UTF_8)))
        if (!ok) {
            listenJob.cancel()
            return null
        }
        val telemetry = withTimeoutOrNull(1_200L) { pongDeferred.await() }
        listenJob.cancel()
        val elapsed = (System.currentTimeMillis() - t0).coerceAtLeast(1L)
        return LoraPingResult(band, telemetry?.first, telemetry?.second, elapsed, System.currentTimeMillis())
    }

    override suspend fun close() {
        readJob?.cancel()
        readJob = null
        val conn = openConnection
        val intf = openInterface
        openConnection = null
        openInterface = null
        inEndpoint = null
        outEndpoint = null
        if (conn != null) {
            if (intf != null) runCatching { conn.releaseInterface(intf) }
            runCatching { conn.close() }
        }
    }

    private fun hasBulkEndpoints(dev: UsbDevice): Boolean = findBulkInterface(dev) != null

    private fun findBulkInterface(dev: UsbDevice): android.hardware.usb.UsbInterface? {
        for (i in 0 until dev.interfaceCount) {
            val intf = dev.getInterface(i)
            if (findBulkEndpoints(intf) != null) return intf
        }
        return null
    }

    private fun findBulkEndpoints(
        intf: android.hardware.usb.UsbInterface,
    ): Pair<android.hardware.usb.UsbEndpoint, android.hardware.usb.UsbEndpoint>? {
        var inEp: android.hardware.usb.UsbEndpoint? = null
        var outEp: android.hardware.usb.UsbEndpoint? = null
        for (i in 0 until intf.endpointCount) {
            val ep = intf.getEndpoint(i)
            if (ep.type == UsbConstants.USB_ENDPOINT_XFER_BULK) {
                if (ep.direction == UsbConstants.USB_DIR_IN) inEp = ep
                else outEp = ep
            }
        }
        return if (inEp != null && outEp != null) inEp to outEp else null
    }

    companion object {
        private val KNOWN_LORA_USB_VIDS = setOf(0x10C4, 0x1A86, 0x303A, 0x0403, 0x239A, 0x2E8A)
        private const val ACTION_USB_PERMISSION = "com.mrgram.USB_PERMISSION"
        private const val USB_PERMISSION_TIMEOUT_MS = 15_000L
    }
}

/**
 * Optional USB-OTG / BLE Sub-GHz LoRa transceiver adapter (`S12`, `S8-H5`).
 * Handles `< 220 B` emergency SOS/text/ACK backup when 2.4 GHz BLE/Wi-Fi are jammed or unreachable,
 * and degrades cleanly without crashing on physical USB unplug or BLE disconnect.
 */
@Singleton
class LoraBridgeAdapter @Inject constructor(
    @ApplicationContext private val context: Context,
) : PhysicalTransport {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val lock = Mutex()
    private var driver: LoraLinkDriver = UsbSerialLoraDriver(context)
    private var driverCollectJob: Job? = null
    private val usbReceiverRegistered = AtomicBoolean(false)
    private val kissAccumulator = KissStreamAccumulator()

    private val _status = MutableStateFlow(LoraStatusSnapshot())
    val status: StateFlow<LoraStatusSnapshot> = _status.asStateFlow()

    private val _discoveredDevices = MutableStateFlow<List<LoraDeviceDescriptor>>(emptyList())
    val discoveredDevices: StateFlow<List<LoraDeviceDescriptor>> = _discoveredDevices.asStateFlow()

    private val _incomingFrames = MutableSharedFlow<ByteArray>(extraBufferCapacity = 64)
    override val incomingFrames: Flow<ByteArray> = _incomingFrames.asSharedFlow()

    private val usbDetachReceiver = object : BroadcastReceiver() {
        override fun onReceive(ctx: Context?, intent: Intent?) {
            if (intent?.action != UsbManager.ACTION_USB_DEVICE_DETACHED) return
            val active = _status.value.activeDevice ?: return
            if (active.mode != LoraConnectionMode.USB_OTG) return
            val detachedDev = extractUsbDeviceExtra(intent)
            if (detachedDev != null && "usb:${detachedDev.deviceName}" != active.id) {
                return
            }
            scope.launch {
                handleHardwareDetached("USB-OTG LoRa unplugged — falling back to BLE/DTN")
            }
        }
    }

    @Suppress("DEPRECATION")
    private fun extractUsbDeviceExtra(intent: Intent): UsbDevice? =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            intent.getParcelableExtra(UsbManager.EXTRA_DEVICE, UsbDevice::class.java)
        } else {
            intent.getParcelableExtra(UsbManager.EXTRA_DEVICE)
        }

    /** Replaces the hardware driver (used by tests or optional BLE UART UART adapter bindings). */
    fun setDriverForTesting(customDriver: LoraLinkDriver) {
        driver = customDriver
    }

    fun startMonitoring() {
        if (usbReceiverRegistered.compareAndSet(false, true)) {
            val filter = IntentFilter(UsbManager.ACTION_USB_DEVICE_DETACHED)
            runCatching {
                ContextCompat.registerReceiver(context, usbDetachReceiver, filter, ContextCompat.RECEIVER_NOT_EXPORTED)
            }.onFailure {
                usbReceiverRegistered.set(false)
            }
        }
    }

    fun stopMonitoring() {
        if (usbReceiverRegistered.compareAndSet(true, false)) {
            runCatching { context.unregisterReceiver(usbDetachReceiver) }
        }
        driverCollectJob?.cancel()
        driverCollectJob = null
    }

    override fun isConnected(): Boolean = _status.value.connected
    override fun maxPayloadBytes(): Int = MAX_LORA_PAYLOAD_BYTES

    suspend fun scanTransceivers(): List<LoraDeviceDescriptor> {
        val found = runCatching { driver.scanDevices() }.getOrDefault(emptyList())
        _discoveredDevices.value = found
        if (found.isEmpty() && !_status.value.connected) {
            _status.value = _status.value.copy(
                statusNotice = "No USB-OTG/BLE LoRa board found. Attach Heltec V3 / SX1262 via OTG.",
            )
        }
        return found
    }

    suspend fun connect(device: LoraDeviceDescriptor): Boolean = lock.withLock {
        val band = _status.value.band
        val opened = runCatching { driver.open(device, band) }.getOrDefault(false)
        if (!opened) {
            _status.value = _status.value.copy(
                connected = false,
                mode = LoraConnectionMode.DISCONNECTED,
                activeDevice = null,
                statusNotice = "Unable to open ${device.name} (check USB permission/cable)",
            )
            return@withLock false
        }

        driverCollectJob?.cancel()
        kissAccumulator.reset()
        driverCollectJob = scope.launch {
            driver.incomingKissFrames.collect { chunk ->
                val completeFrames = kissAccumulator.push(chunk)
                for (frame in completeFrames) {
                    val decoded = LoraKissCodec.decodeFrame(frame) ?: continue
                    _status.value = _status.value.copy(rxCount = _status.value.rxCount + 1L)
                    _incomingFrames.emit(decoded)
                }
            }
        }

        _status.value = _status.value.copy(
            connected = true,
            mode = device.mode,
            activeDevice = device,
            statusNotice = "${device.name} connected (${band.label})",
        )
        true
    }

    suspend fun disconnect(reason: String = "LoRa transceiver disconnected — BLE/DTN active") = lock.withLock {
        driverCollectJob?.cancel()
        driverCollectJob = null
        kissAccumulator.reset()
        runCatching { driver.close() }
        _status.value = _status.value.copy(
            connected = false,
            mode = LoraConnectionMode.DISCONNECTED,
            activeDevice = null,
            statusNotice = reason,
        )
    }

    suspend fun handleHardwareDetached(reason: String = "LoRa device detached cleanly") {
        disconnect(reason)
        scanTransceivers()
    }

    suspend fun selectBand(band: LoraBand): Boolean = lock.withLock {
        _status.value = _status.value.copy(band = band)
        if (!_status.value.connected) {
            _status.value = _status.value.copy(statusNotice = "Selected ${band.label} (disconnected)")
            return@withLock true
        }
        val ok = runCatching { driver.setBand(band) }.getOrDefault(false)
        _status.value = _status.value.copy(
            statusNotice = if (ok) "Band switched to ${band.label}" else "Failed to set ${band.label}",
        )
        ok
    }

    override suspend fun sendPacket(wireBytes: ByteArray): Boolean = lock.withLock {
        if (!_status.value.connected) return@withLock false
        if (wireBytes.isEmpty() || wireBytes.size > MAX_LORA_PAYLOAD_BYTES) return@withLock false
        val encoded = LoraKissCodec.encodeFrame(wireBytes)
        val ok = runCatching { driver.sendRawFrame(encoded) }.getOrDefault(false)
        if (ok) {
            _status.value = _status.value.copy(txCount = _status.value.txCount + 1L)
        } else {
            Log.w(TAG, "LoRa send failed; detaching adapter cleanly for BLE/DTN fallback")
            driverCollectJob?.cancel()
            driverCollectJob = null
            runCatching { driver.close() }
            _status.value = _status.value.copy(
                connected = false,
                mode = LoraConnectionMode.DISCONNECTED,
                activeDevice = null,
                statusNotice = "LoRa link lost during TX — fell back to BLE/DTN",
            )
        }
        ok
    }

    suspend fun sendRangeTestPing(): LoraPingResult? = lock.withLock {
        if (!_status.value.connected) {
            _status.value = _status.value.copy(statusNotice = "Connect a LoRa board before pinging")
            return@withLock null
        }
        val band = _status.value.band
        val res = runCatching { driver.sendPing(band) }.getOrNull()
        if (res != null) {
            val metrics = if (res.rssiDbm != null && res.snrDb != null) {
                "RSSI ${res.rssiDbm} dBm · SNR ${res.snrDb} dB"
            } else {
                "TX OK (awaiting board PONG telemetry)"
            }
            _status.value = _status.value.copy(
                lastPing = res,
                txCount = _status.value.txCount + 1L,
                statusNotice = "Ping OK on ${band.code}: $metrics (${res.latencyMs}ms)",
            )
        } else {
            driverCollectJob?.cancel()
            driverCollectJob = null
            runCatching { driver.close() }
            _status.value = _status.value.copy(
                connected = false,
                mode = LoraConnectionMode.DISCONNECTED,
                activeDevice = null,
                statusNotice = "LoRa ping failed (board unplugged) — fell back to BLE/DTN",
            )
        }
        res
    }

    companion object {
        private const val TAG = "LoraBridgeAdapter"
        const val MAX_LORA_PAYLOAD_BYTES = 220
    }
}
