package com.mrgram.daemon.ble

import android.annotation.SuppressLint
import android.bluetooth.BluetoothDevice
import android.bluetooth.BluetoothGatt
import android.bluetooth.BluetoothGattCallback
import android.bluetooth.BluetoothGattCharacteristic
import android.bluetooth.BluetoothGattDescriptor
import android.bluetooth.BluetoothGattServer
import android.bluetooth.BluetoothGattServerCallback
import android.bluetooth.BluetoothGattService
import android.bluetooth.BluetoothManager
import android.bluetooth.BluetoothProfile
import android.bluetooth.BluetoothStatusCodes
import android.content.Context
import android.os.Build
import android.util.Log
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference
import javax.inject.Inject
import javax.inject.Singleton

data class IncomingGattFrame(
    val deviceAddress: String,
    val payload: ByteArray,
)

/**
 * Pure Kotlin serialized multi-chunk sender helper (100% JVM-testable).
 */
object ChunkedGattSender {
    suspend fun sendAll(
        payload: ByteArray,
        attMtu: Int,
        writeChunk: suspend (ByteArray) -> Boolean,
    ): Boolean {
        val chunks = GattFrameCodec.split(payload, attMtu = attMtu)
        for (chunk in chunks) {
            if (!writeChunk(chunk)) return false
        }
        return true
    }
}

/**
 * Bidirectional BLE GATT Server + serialized Client transport.
 *
 * Guarantees:
 * - Only one outbound GATT connection/write sequence runs at a time (Mutex prevents dropped Android ops).
 * - AtomicReference protects pending callbacks across coroutine & Android Binder threads.
 * - Supports fast TX_CHAR_UUID notification ACK return on the already-open GATT session.
 * - Always closes BluetoothGatt on finish, disconnect, timeout, or error (prevents 32-client leak).
 */
@Singleton
class GattTransport @Inject constructor(
    @ApplicationContext private val context: Context,
) {
    private val sendMutex = Mutex()
    private val serverReassembler = GattFrameReassembler()
    private val clientReassembler = GattFrameReassembler()
    private val subscribedDevices = ConcurrentHashMap<String, BluetoothDevice>()
    private val serverPeerMtus = ConcurrentHashMap<String, Int>()
    private val pendingNotify = AtomicReference<CompletableDeferred<Boolean>?>(null)

    private var gattServer: BluetoothGattServer? = null
    private var txCharacteristic: BluetoothGattCharacteristic? = null

    private val _incomingFrames = MutableSharedFlow<IncomingGattFrame>(extraBufferCapacity = 64)
    val incomingFrames: SharedFlow<IncomingGattFrame> = _incomingFrames.asSharedFlow()

    @SuppressLint("MissingPermission")
    fun startServer(): Boolean {
        stopServer()
        val manager = context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager ?: return false
        val adapter = manager.adapter ?: return false
        if (!adapter.isEnabled) return false

        val rxChar = BluetoothGattCharacteristic(
            BleConstants.RX_CHAR_UUID,
            BluetoothGattCharacteristic.PROPERTY_WRITE or BluetoothGattCharacteristic.PROPERTY_WRITE_NO_RESPONSE,
            BluetoothGattCharacteristic.PERMISSION_WRITE,
        )
        val txChar = BluetoothGattCharacteristic(
            BleConstants.TX_CHAR_UUID,
            BluetoothGattCharacteristic.PROPERTY_NOTIFY or BluetoothGattCharacteristic.PROPERTY_READ,
            BluetoothGattCharacteristic.PERMISSION_READ,
        ).apply {
            addDescriptor(
                BluetoothGattDescriptor(
                    BleConstants.CCCD_UUID,
                    BluetoothGattDescriptor.PERMISSION_READ or BluetoothGattDescriptor.PERMISSION_WRITE,
                )
            )
        }
        val service = BluetoothGattService(
            BleConstants.MRGRAM_SERVICE_UUID,
            BluetoothGattService.SERVICE_TYPE_PRIMARY,
        ).apply {
            addCharacteristic(rxChar)
            addCharacteristic(txChar)
        }

        val callback = object : BluetoothGattServerCallback() {
            override fun onConnectionStateChange(device: BluetoothDevice?, status: Int, newState: Int) {
                val dev = device ?: return
                if (newState == BluetoothProfile.STATE_DISCONNECTED) {
                    subscribedDevices.remove(dev.address)
                    serverPeerMtus.remove(dev.address)
                    serverReassembler.clearPeer(dev.address)
                    pendingNotify.getAndSet(null)?.complete(false)
                }
            }

            override fun onMtuChanged(device: BluetoothDevice?, mtu: Int) {
                val dev = device ?: return
                if (mtu >= BleConstants.DEFAULT_ATT_MTU) {
                    serverPeerMtus[dev.address] = mtu
                }
            }

            override fun onNotificationSent(device: BluetoothDevice?, status: Int) {
                pendingNotify.getAndSet(null)?.complete(status == BluetoothGatt.GATT_SUCCESS)
            }

            override fun onDescriptorWriteRequest(
                device: BluetoothDevice?,
                requestId: Int,
                descriptor: BluetoothGattDescriptor?,
                preparedWrite: Boolean,
                responseNeeded: Boolean,
                offset: Int,
                value: ByteArray?,
            ) {
                val dev = device ?: return
                if (descriptor?.uuid == BleConstants.CCCD_UUID && value != null) {
                    if (value.contentEquals(BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE)) {
                        subscribedDevices[dev.address] = dev
                    } else {
                        subscribedDevices.remove(dev.address)
                    }
                }
                if (responseNeeded) {
                    runCatching { gattServer?.sendResponse(dev, requestId, BluetoothGatt.GATT_SUCCESS, offset, value) }
                }
            }

            override fun onCharacteristicWriteRequest(
                device: BluetoothDevice?,
                requestId: Int,
                characteristic: BluetoothGattCharacteristic?,
                preparedWrite: Boolean,
                responseNeeded: Boolean,
                offset: Int,
                value: ByteArray?,
            ) {
                val dev = device ?: return
                if (characteristic?.uuid == BleConstants.RX_CHAR_UUID && value != null) {
                    val complete = serverReassembler.onChunk(dev.address, value)
                    if (complete != null) {
                        _incomingFrames.tryEmit(IncomingGattFrame(dev.address, complete))
                    }
                }
                if (responseNeeded) {
                    runCatching { gattServer?.sendResponse(dev, requestId, BluetoothGatt.GATT_SUCCESS, offset, null) }
                }
            }
        }

        return runCatching {
            txCharacteristic = txChar
            val server = manager.openGattServer(context, callback) ?: return false
            val added = server.addService(service)
            if (added) {
                gattServer = server
                Log.i(TAG, "GATT server started")
            } else {
                server.close()
            }
            added
        }.onFailure { err ->
            Log.w(TAG, "Failed to start GATT server", err)
        }.getOrDefault(false)
    }

    @SuppressLint("MissingPermission")
    fun stopServer() {
        subscribedDevices.clear()
        serverPeerMtus.clear()
        pendingNotify.getAndSet(null)?.complete(false)
        txCharacteristic = null
        val srv = gattServer
        gattServer = null
        if (srv != null) {
            runCatching { srv.close() }
        }
    }

    /**
     * Fast ACK return path: notifies a subscribed central over the already-open GATT Server link,
     * avoiding reverse connectGatt() failures against randomized Android BLE central addresses.
     */
    @SuppressLint("MissingPermission")
    suspend fun sendNotification(deviceAddress: String, payload: ByteArray): Boolean = sendMutex.withLock {
        val server = gattServer ?: return false
        val txChar = txCharacteristic ?: return false
        val device = subscribedDevices[deviceAddress] ?: return false
        val mtu = serverPeerMtus[deviceAddress] ?: BleConstants.DEFAULT_ATT_MTU

        ChunkedGattSender.sendAll(payload, mtu) { chunk ->
            val sent = CompletableDeferred<Boolean>()
            pendingNotify.set(sent)
            val initiated = notifyCharacteristicCompat(server, device, txChar, chunk)
            if (!initiated) {
                pendingNotify.compareAndSet(sent, null)
                return@sendAll false
            }
            withTimeoutOrNull(BleConstants.GATT_OP_TIMEOUT_MS) { sent.await() } ?: false
        }
    }

    /**
     * Attempts to send a framed packet to a remote BLE peripheral over GATT Client.
     * Subscribes to TX_CHAR_UUID notifications first so ACKs can return on the same session.
     */
    suspend fun sendPacket(
        deviceAddress: String,
        payload: ByteArray,
        awaitAckWindowMs: Long = ACK_NOTIFY_WAIT_MS,
    ): Boolean = sendBatch(
        deviceAddress = deviceAddress,
        payloads = listOf(payload),
        awaitFirstNotifyMs = awaitAckWindowMs,
        awaitIdleAfterNotifyMs = 0L,
    ) == 1

    /**
     * Reuses a single BLE GATT Client session + MTU negotiation across multiple frames (e.g. DTN Bloom sync),
     * optionally collecting a stream of incoming TX_CHAR_UUID notifications until idle.
     */
    @SuppressLint("MissingPermission")
    suspend fun sendBatch(
        deviceAddress: String,
        payloads: List<ByteArray>,
        awaitFirstNotifyMs: Long = 0L,
        awaitIdleAfterNotifyMs: Long = 0L,
    ): Int = sendMutex.withLock {
        if (payloads.isEmpty()) return 0
        val manager = context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager ?: return 0
        val adapter = manager.adapter ?: return 0
        if (!adapter.isEnabled) return 0

        val device = runCatching { adapter.getRemoteDevice(deviceAddress) }.getOrNull() ?: return 0

        val connected = CompletableDeferred<Boolean>()
        val mtuReady = CompletableDeferred<Int>()
        val servicesReady = CompletableDeferred<Boolean>()
        val descriptorReady = CompletableDeferred<Boolean>()
        val notifySignal = kotlinx.coroutines.channels.Channel<Unit>(kotlinx.coroutines.channels.Channel.UNLIMITED)
        val pendingWrite = AtomicReference<CompletableDeferred<Boolean>?>(null)
        var negotiatedMtu = BleConstants.DEFAULT_ATT_MTU

        val callback = object : BluetoothGattCallback() {
            override fun onConnectionStateChange(gatt: BluetoothGatt?, status: Int, newState: Int) {
                if (status != BluetoothGatt.GATT_SUCCESS) {
                    connected.complete(false)
                    mtuReady.complete(negotiatedMtu)
                    servicesReady.complete(false)
                    pendingWrite.getAndSet(null)?.complete(false)
                    descriptorReady.complete(false)
                    notifySignal.close()
                    return
                }
                when (newState) {
                    BluetoothProfile.STATE_CONNECTED -> connected.complete(true)
                    BluetoothProfile.STATE_DISCONNECTED -> {
                        connected.complete(false)
                        servicesReady.complete(false)
                        descriptorReady.complete(false)
                        pendingWrite.getAndSet(null)?.complete(false)
                        notifySignal.close()
                    }
                }
            }

            override fun onMtuChanged(gatt: BluetoothGatt?, mtu: Int, status: Int) {
                if (status == BluetoothGatt.GATT_SUCCESS && mtu >= BleConstants.DEFAULT_ATT_MTU) {
                    negotiatedMtu = mtu
                }
                mtuReady.complete(negotiatedMtu)
            }

            override fun onServicesDiscovered(gatt: BluetoothGatt?, status: Int) {
                servicesReady.complete(status == BluetoothGatt.GATT_SUCCESS)
            }

            override fun onDescriptorWrite(
                gatt: BluetoothGatt?,
                descriptor: BluetoothGattDescriptor?,
                status: Int,
            ) {
                descriptorReady.complete(status == BluetoothGatt.GATT_SUCCESS)
            }

            override fun onCharacteristicWrite(
                gatt: BluetoothGatt?,
                characteristic: BluetoothGattCharacteristic?,
                status: Int,
            ) {
                pendingWrite.getAndSet(null)?.complete(status == BluetoothGatt.GATT_SUCCESS)
            }

            @Suppress("DEPRECATION")
            override fun onCharacteristicChanged(
                gatt: BluetoothGatt?,
                characteristic: BluetoothGattCharacteristic?,
            ) {
                if (Build.VERSION.SDK_INT < Build.VERSION_CODES.TIRAMISU) {
                    val value = characteristic?.value ?: return
                    val complete = clientReassembler.onChunk(deviceAddress, value)
                    if (complete != null) {
                        _incomingFrames.tryEmit(IncomingGattFrame(deviceAddress, complete))
                        notifySignal.trySend(Unit)
                    }
                }
            }

            override fun onCharacteristicChanged(
                gatt: BluetoothGatt,
                characteristic: BluetoothGattCharacteristic,
                value: ByteArray,
            ) {
                val complete = clientReassembler.onChunk(deviceAddress, value)
                if (complete != null) {
                    _incomingFrames.tryEmit(IncomingGattFrame(deviceAddress, complete))
                    notifySignal.trySend(Unit)
                }
            }
        }

        var gatt: BluetoothGatt? = null
        var sentCount = 0
        return try {
            gatt = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                device.connectGatt(context, false, callback, BluetoothDevice.TRANSPORT_LE)
            } else {
                device.connectGatt(context, false, callback)
            }
            if (gatt == null) return 0

            val isConnected = withTimeoutOrNull(BleConstants.GATT_OP_TIMEOUT_MS) { connected.await() } ?: false
            if (!isConnected) return 0

            val mtuRequested = runCatching { gatt.requestMtu(BleConstants.TARGET_ATT_MTU) }.getOrDefault(false)
            val mtu = if (mtuRequested) {
                withTimeoutOrNull(3_000L) { mtuReady.await() } ?: BleConstants.DEFAULT_ATT_MTU
            } else {
                BleConstants.DEFAULT_ATT_MTU
            }

            if (!gatt.discoverServices()) return 0
            val discovered = withTimeoutOrNull(BleConstants.GATT_OP_TIMEOUT_MS) { servicesReady.await() } ?: false
            if (!discovered) return 0

            val service = gatt.getService(BleConstants.MRGRAM_SERVICE_UUID) ?: return 0
            val rxChar = service.getCharacteristic(BleConstants.RX_CHAR_UUID) ?: return 0

            val txChar = service.getCharacteristic(BleConstants.TX_CHAR_UUID)
            val cccd = txChar?.getDescriptor(BleConstants.CCCD_UUID)
            val subscribed = if (txChar != null && cccd != null) {
                val localOk = runCatching { gatt.setCharacteristicNotification(txChar, true) }.getOrDefault(false)
                if (localOk && writeDescriptorCompat(gatt, cccd, BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE)) {
                    withTimeoutOrNull(2_000L) { descriptorReady.await() } ?: false
                } else {
                    false
                }
            } else {
                false
            }

            for (payload in payloads) {
                val ok = ChunkedGattSender.sendAll(payload, mtu) { chunk ->
                    val writeDone = CompletableDeferred<Boolean>()
                    pendingWrite.set(writeDone)
                    val initiated = writeCharacteristicCompat(gatt, rxChar, chunk)
                    if (!initiated) {
                        pendingWrite.compareAndSet(writeDone, null)
                        return@sendAll false
                    }
                    withTimeoutOrNull(BleConstants.GATT_OP_TIMEOUT_MS) { writeDone.await() } ?: false
                }
                if (!ok) break
                sentCount++
            }

            if (sentCount > 0 && subscribed && awaitFirstNotifyMs > 0L) {
                val firstGot = withTimeoutOrNull(awaitFirstNotifyMs) { notifySignal.receiveCatching().isSuccess } ?: false
                if (firstGot && awaitIdleAfterNotifyMs > 0L) {
                    var remainingFrames = MAX_BATCH_NOTIFY_FRAMES
                    while (remainingFrames-- > 0) {
                        val nextGot = withTimeoutOrNull(awaitIdleAfterNotifyMs) { notifySignal.receiveCatching().isSuccess } ?: false
                        if (!nextGot) break
                    }
                }
            }
            sentCount
        } catch (e: Exception) {
            Log.w(TAG, "GATT sendBatch failed to $deviceAddress", e)
            sentCount
        } finally {
            pendingWrite.getAndSet(null)?.complete(false)
            notifySignal.close()
            clientReassembler.clearPeer(deviceAddress)
            runCatching {
                gatt?.disconnect()
                gatt?.close()
            }
        }
    }

    @Suppress("DEPRECATION")
    @SuppressLint("MissingPermission")
    private fun writeCharacteristicCompat(
        gatt: BluetoothGatt,
        characteristic: BluetoothGattCharacteristic,
        value: ByteArray,
    ): Boolean = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
        gatt.writeCharacteristic(
            characteristic,
            value,
            BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT,
        ) == BluetoothStatusCodes.SUCCESS
    } else {
        characteristic.writeType = BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT
        characteristic.value = value
        gatt.writeCharacteristic(characteristic)
    }

    @Suppress("DEPRECATION")
    @SuppressLint("MissingPermission")
    private fun writeDescriptorCompat(
        gatt: BluetoothGatt,
        descriptor: BluetoothGattDescriptor,
        value: ByteArray,
    ): Boolean = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
        gatt.writeDescriptor(descriptor, value) == BluetoothStatusCodes.SUCCESS
    } else {
        descriptor.value = value
        gatt.writeDescriptor(descriptor)
    }

    @Suppress("DEPRECATION")
    @SuppressLint("MissingPermission")
    private fun notifyCharacteristicCompat(
        server: BluetoothGattServer,
        device: BluetoothDevice,
        characteristic: BluetoothGattCharacteristic,
        value: ByteArray,
    ): Boolean = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
        server.notifyCharacteristicChanged(device, characteristic, false, value) == BluetoothStatusCodes.SUCCESS
    } else {
        characteristic.value = value
        server.notifyCharacteristicChanged(device, characteristic, false)
    }

    companion object {
        private const val TAG = "GattTransport"
        private const val ACK_NOTIFY_WAIT_MS = 1_200L
        private const val MAX_BATCH_NOTIFY_FRAMES = 24
    }
}
