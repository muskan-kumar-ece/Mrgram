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
 * - Always closes BluetoothGatt on finish, disconnect, timeout, or error (prevents 32-client leak).
 * - Reassembles frames up to 32 KB even at default ATT MTU 23.
 */
@Singleton
class GattTransport @Inject constructor(
    @ApplicationContext private val context: Context,
) {
    private val sendMutex = Mutex()
    private val serverReassembler = GattFrameReassembler()
    private val clientReassembler = GattFrameReassembler()
    private val subscribedDevices = ConcurrentHashMap<String, BluetoothDevice>()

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
                    serverReassembler.clearPeer(dev.address)
                }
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
        txCharacteristic = null
        val srv = gattServer
        gattServer = null
        if (srv != null) {
            runCatching { srv.close() }
        }
    }

    /**
     * Attempts to send a framed packet to a remote BLE peripheral over GATT Client.
     * Fully serialized by sendMutex so concurrent sends never collide.
     */
    @SuppressLint("MissingPermission")
    suspend fun sendPacket(deviceAddress: String, payload: ByteArray): Boolean = sendMutex.withLock {
        val manager = context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager ?: return false
        val adapter = manager.adapter ?: return false
        if (!adapter.isEnabled) return false

        val device = runCatching { adapter.getRemoteDevice(deviceAddress) }.getOrNull() ?: return false

        val connected = CompletableDeferred<Boolean>()
        val mtuReady = CompletableDeferred<Int>()
        val servicesReady = CompletableDeferred<Boolean>()
        var pendingWrite: CompletableDeferred<Boolean>? = null
        var negotiatedMtu = BleConstants.DEFAULT_ATT_MTU

        val callback = object : BluetoothGattCallback() {
            override fun onConnectionStateChange(gatt: BluetoothGatt?, status: Int, newState: Int) {
                if (status != BluetoothGatt.GATT_SUCCESS) {
                    connected.complete(false)
                    pendingWrite?.complete(false)
                    return
                }
                when (newState) {
                    BluetoothProfile.STATE_CONNECTED -> connected.complete(true)
                    BluetoothProfile.STATE_DISCONNECTED -> {
                        connected.complete(false)
                        servicesReady.complete(false)
                        pendingWrite?.complete(false)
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

            override fun onCharacteristicWrite(
                gatt: BluetoothGatt?,
                characteristic: BluetoothGattCharacteristic?,
                status: Int,
            ) {
                pendingWrite?.complete(status == BluetoothGatt.GATT_SUCCESS)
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
                }
            }
        }

        var gatt: BluetoothGatt? = null
        return try {
            gatt = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                device.connectGatt(context, false, callback, BluetoothDevice.TRANSPORT_LE)
            } else {
                device.connectGatt(context, false, callback)
            }
            if (gatt == null) return false

            val isConnected = withTimeoutOrNull(BleConstants.GATT_OP_TIMEOUT_MS) { connected.await() } ?: false
            if (!isConnected) return false

            runCatching { gatt.requestMtu(BleConstants.TARGET_ATT_MTU) }
            val mtu = withTimeoutOrNull(3_000L) { mtuReady.await() } ?: BleConstants.DEFAULT_ATT_MTU

            if (!gatt.discoverServices()) return false
            val discovered = withTimeoutOrNull(BleConstants.GATT_OP_TIMEOUT_MS) { servicesReady.await() } ?: false
            if (!discovered) return false

            val rxChar = gatt.getService(BleConstants.MRGRAM_SERVICE_UUID)
                ?.getCharacteristic(BleConstants.RX_CHAR_UUID) ?: return false

            ChunkedGattSender.sendAll(payload, mtu) { chunk ->
                val writeDone = CompletableDeferred<Boolean>()
                pendingWrite = writeDone
                val initiated = writeCharacteristicCompat(gatt, rxChar, chunk)
                if (!initiated) return@sendAll false
                withTimeoutOrNull(BleConstants.GATT_OP_TIMEOUT_MS) { writeDone.await() } ?: false
            }
        } catch (e: Exception) {
            Log.w(TAG, "GATT send failed to $deviceAddress", e)
            false
        } finally {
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
        ) == android.bluetooth.BluetoothStatusCodes.SUCCESS
    } else {
        characteristic.writeType = BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT
        characteristic.value = value
        gatt.writeCharacteristic(characteristic)
    }

    companion object {
        private const val TAG = "GattTransport"
    }
}
