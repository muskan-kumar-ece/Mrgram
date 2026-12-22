package com.mrgram.daemon.ble

import android.annotation.SuppressLint
import android.bluetooth.BluetoothManager
import android.bluetooth.le.AdvertiseCallback
import android.bluetooth.le.AdvertiseData
import android.bluetooth.le.AdvertiseSettings
import android.bluetooth.le.BluetoothLeAdvertiser
import android.content.Context
import android.os.ParcelUuid
import android.util.Log
import dagger.hilt.android.qualifiers.ApplicationContext
import javax.inject.Inject
import javax.inject.Singleton

/**
 * Advertises the 128-bit MrGram Service UUID in the primary legacy AD packet (21B <= 31B)
 * and the 8-byte BleAdvertPayload in the Scan Response (12B <= 31B) to avoid
 * ADVERTISE_FAILED_DATA_TOO_LARGE across Android devices.
 */
@Singleton
class BleAdvertiserLoop @Inject constructor(
    @ApplicationContext private val context: Context,
) {
    private var advertiser: BluetoothLeAdvertiser? = null
    private var activeCallback: AdvertiseCallback? = null

    @Volatile
    var isAdvertising: Boolean = false
        private set

    @SuppressLint("MissingPermission")
    fun start(ephemeralNodeId: ByteArray, isBridge: Boolean = false, bridgeHopCount: Int = 0): Boolean {
        stop()
        val adapter = (context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager)?.adapter
        if (adapter == null || !adapter.isEnabled) {
            Log.w(TAG, "Bluetooth adapter unavailable or disabled; skipping advertising")
            return false
        }
        val leAdvertiser = adapter.bluetoothLeAdvertiser ?: run {
            Log.w(TAG, "BLE peripheral advertising not supported on this hardware")
            return false
        }

        val settings = AdvertiseSettings.Builder()
            .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_POWER)
            .setTxPowerLevel(AdvertiseSettings.ADVERTISE_TX_POWER_MEDIUM)
            .setConnectable(true)
            .setTimeout(0)
            .build()

        // Primary AD: Flags (3B) + Complete 128-bit Service UUID (18B) = 21 bytes
        val primaryData = AdvertiseData.Builder()
            .setIncludeDeviceName(false)
            .setIncludeTxPowerLevel(false)
            .addServiceUuid(ParcelUuid(BleConstants.MRGRAM_SERVICE_UUID))
            .build()

        // Scan Response: Manufacturer Specific Data (2B len/type + 2B mfgId + 8B payload = 12 bytes)
        val payload = BleAdvertPayload(
            ephemeralNodeId = ephemeralNodeId,
            isBridge = isBridge,
            bridgeHopCount = bridgeHopCount,
        ).encode()
        val scanResponse = AdvertiseData.Builder()
            .setIncludeDeviceName(false)
            .setIncludeTxPowerLevel(false)
            .addManufacturerData(BleConstants.MANUFACTURER_ID, payload)
            .build()

        val callback = object : AdvertiseCallback() {
            override fun onStartSuccess(settingsInEffect: AdvertiseSettings?) {
                isAdvertising = true
                Log.i(TAG, "BLE advertising started")
            }

            override fun onStartFailure(errorCode: Int) {
                isAdvertising = false
                Log.w(TAG, "BLE advertising failed with code=$errorCode")
            }
        }

        return runCatching {
            advertiser = leAdvertiser
            activeCallback = callback
            leAdvertiser.startAdvertising(settings, primaryData, scanResponse, callback)
            true
        }.onFailure { err ->
            isAdvertising = false
            Log.w(TAG, "Unable to start BLE advertising", err)
        }.getOrDefault(false)
    }

    @SuppressLint("MissingPermission")
    fun stop() {
        val cb = activeCallback
        val adv = advertiser
        activeCallback = null
        advertiser = null
        isAdvertising = false
        if (cb != null && adv != null) {
            runCatching { adv.stopAdvertising(cb) }
        }
    }

    companion object {
        private const val TAG = "BleAdvertiserLoop"
    }
}
