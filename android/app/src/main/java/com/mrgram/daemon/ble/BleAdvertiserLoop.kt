package com.mrgram.daemon.ble

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothDevice
import android.bluetooth.BluetoothManager
import android.bluetooth.le.AdvertiseCallback
import android.bluetooth.le.AdvertiseData
import android.bluetooth.le.AdvertiseSettings
import android.bluetooth.le.AdvertisingSet
import android.bluetooth.le.AdvertisingSetCallback
import android.bluetooth.le.AdvertisingSetParameters
import android.bluetooth.le.BluetoothLeAdvertiser
import android.content.Context
import android.os.ParcelUuid
import android.util.Log
import dagger.hilt.android.qualifiers.ApplicationContext
import javax.inject.Inject
import javax.inject.Singleton

enum class BlePhyMode(val label: String) {
    STANDARD_1M("1M Standard PHY (Legacy Fallback)"),
    CODED_LONG_RANGE("BLE 5.0 Coded PHY (Long Range)"),
}

data class BlePhyCapabilities(
    val codedPhySupported: Boolean,
    val extendedAdvertisingSupported: Boolean,
)

/**
 * Advertises the 128-bit MrGram Service UUID + 8-byte [BleAdvertPayload] (`S2`, `S8-H1`, `S8-H2`).
 * - When `preferCodedPhy = true` AND the hardware supports `PHY_LE_CODED` + Extended Advertising,
 *   uses `startAdvertisingSet` (`PHY_LE_CODED`), falling back automatically to 1M legacy advertising
 *   if unsupported or if extended advertising fails.
 * - Strictly omits device name (`setIncludeDeviceName(false)`) to preserve Sealed Sender privacy.
 */
@Singleton
class BleAdvertiserLoop @Inject constructor(
    @ApplicationContext private val context: Context,
) {
    private val advLock = Any()
    private var advertiser: BluetoothLeAdvertiser? = null
    private var activeCallback: AdvertiseCallback? = null
    private var activeSetCallback: AdvertisingSetCallback? = null
    private var activeAdvertisingSet: AdvertisingSet? = null

    @Volatile
    var isAdvertising: Boolean = false
        private set

    @Volatile
    var activePhyMode: BlePhyMode = BlePhyMode.STANDARD_1M
        private set

    fun queryPhyCapabilities(): BlePhyCapabilities {
        val adapter = (context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager)?.adapter
            ?: return BlePhyCapabilities(codedPhySupported = false, extendedAdvertisingSupported = false)
        return probeCapabilities(adapter)
    }

    @SuppressLint("MissingPermission")
    fun start(
        ephemeralNodeId: ByteArray,
        isBridge: Boolean = false,
        bridgeHopCount: Int = 0,
        preferCodedPhy: Boolean = false,
        onPhyModeChanged: (BlePhyMode) -> Unit = {},
    ): Boolean = synchronized(advLock) {
        stopLocked()
        val adapter = (context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager)?.adapter
        if (adapter == null || !adapter.isEnabled) {
            Log.w(TAG, "Bluetooth adapter unavailable or disabled; skipping advertising")
            return false
        }
        val leAdvertiser = adapter.bluetoothLeAdvertiser ?: run {
            Log.w(TAG, "BLE peripheral advertising not supported on this hardware")
            return false
        }

        val payload = BleAdvertPayload(
            ephemeralNodeId = ephemeralNodeId,
            isBridge = isBridge,
            bridgeHopCount = bridgeHopCount,
        ).encode()

        val caps = probeCapabilities(adapter)
        if (preferCodedPhy && caps.codedPhySupported && caps.extendedAdvertisingSupported) {
            val startedCoded = startCodedExtendedAdvertising(
                leAdvertiser = leAdvertiser,
                ephemeralNodeId = ephemeralNodeId,
                isBridge = isBridge,
                bridgeHopCount = bridgeHopCount,
                mfgPayload = payload,
                onPhyModeChanged = onPhyModeChanged,
            )
            if (startedCoded) return true
        }

        return startLegacyAdvertising(leAdvertiser, payload, onPhyModeChanged)
    }

    @SuppressLint("MissingPermission")
    private fun startCodedExtendedAdvertising(
        leAdvertiser: BluetoothLeAdvertiser,
        ephemeralNodeId: ByteArray,
        isBridge: Boolean,
        bridgeHopCount: Int,
        mfgPayload: ByteArray,
        onPhyModeChanged: (BlePhyMode) -> Unit,
    ): Boolean {
        val params = AdvertisingSetParameters.Builder()
            .setLegacyMode(false)
            .setConnectable(true)
            .setScannable(false)
            .setPrimaryPhy(BluetoothDevice.PHY_LE_CODED)
            .setSecondaryPhy(BluetoothDevice.PHY_LE_CODED)
            .setInterval(AdvertisingSetParameters.INTERVAL_LOW)
            .setTxPowerLevel(AdvertisingSetParameters.TX_POWER_HIGH)
            .build()

        val extData = AdvertiseData.Builder()
            .setIncludeDeviceName(false)
            .setIncludeTxPowerLevel(false)
            .addServiceUuid(ParcelUuid(BleConstants.MRGRAM_SERVICE_UUID))
            .addManufacturerData(BleConstants.MANUFACTURER_ID, mfgPayload)
            .build()

        lateinit var setCallback: AdvertisingSetCallback
        setCallback = object : AdvertisingSetCallback() {
            override fun onAdvertisingSetStarted(advertisingSet: AdvertisingSet?, txPower: Int, status: Int) {
                var fellBack = false
                synchronized(advLock) {
                    if (activeSetCallback !== setCallback) return
                    if (status == ADVERTISE_SUCCESS && advertisingSet != null) {
                        activeAdvertisingSet = advertisingSet
                        isAdvertising = true
                        activePhyMode = BlePhyMode.CODED_LONG_RANGE
                    } else {
                        activeSetCallback = null
                        activeAdvertisingSet = null
                        activePhyMode = BlePhyMode.STANDARD_1M
                        fellBack = true
                        if (advertiser === leAdvertiser) {
                            startLegacyAdvertising(
                                leAdvertiser,
                                BleAdvertPayload(
                                    ephemeralNodeId = ephemeralNodeId,
                                    isBridge = isBridge,
                                    bridgeHopCount = bridgeHopCount,
                                ).encode(),
                                onPhyModeChanged,
                            )
                        }
                    }
                }
                if (fellBack) {
                    Log.w(TAG, "Coded PHY extended advertising rejected (status=$status); fell back to 1M legacy")
                    onPhyModeChanged(BlePhyMode.STANDARD_1M)
                } else {
                    Log.i(TAG, "BLE 5.0 Coded PHY extended advertising started (txPower=$txPower)")
                    onPhyModeChanged(BlePhyMode.CODED_LONG_RANGE)
                }
            }

            override fun onAdvertisingSetStopped(advertisingSet: AdvertisingSet?) {
                synchronized(advLock) {
                    if (activeAdvertisingSet === advertisingSet) {
                        activeAdvertisingSet = null
                        isAdvertising = false
                    }
                }
            }
        }

        return runCatching {
            advertiser = leAdvertiser
            activeSetCallback = setCallback
            leAdvertiser.startAdvertisingSet(params, extData, null, null, null, setCallback)
            activePhyMode = BlePhyMode.CODED_LONG_RANGE
            onPhyModeChanged(BlePhyMode.CODED_LONG_RANGE)
            true
        }.onFailure { err ->
            activeSetCallback = null
            activePhyMode = BlePhyMode.STANDARD_1M
            onPhyModeChanged(BlePhyMode.STANDARD_1M)
            Log.w(TAG, "Coded PHY startAdvertisingSet threw; falling back to 1M legacy", err)
        }.getOrDefault(false)
    }

    @SuppressLint("MissingPermission")
    private fun startLegacyAdvertising(
        leAdvertiser: BluetoothLeAdvertiser,
        payload: ByteArray,
        onPhyModeChanged: (BlePhyMode) -> Unit,
    ): Boolean {
        activePhyMode = BlePhyMode.STANDARD_1M
        onPhyModeChanged(BlePhyMode.STANDARD_1M)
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
        val scanResponse = AdvertiseData.Builder()
            .setIncludeDeviceName(false)
            .setIncludeTxPowerLevel(false)
            .addManufacturerData(BleConstants.MANUFACTURER_ID, payload)
            .build()

        lateinit var callback: AdvertiseCallback
        callback = object : AdvertiseCallback() {
            override fun onStartSuccess(settingsInEffect: AdvertiseSettings?) {
                synchronized(advLock) {
                    if (activeCallback !== callback) return
                    isAdvertising = true
                    activePhyMode = BlePhyMode.STANDARD_1M
                }
                onPhyModeChanged(BlePhyMode.STANDARD_1M)
                Log.i(TAG, "BLE 1M legacy advertising started")
            }

            override fun onStartFailure(errorCode: Int) {
                synchronized(advLock) {
                    if (activeCallback !== callback) return
                    isAdvertising = false
                    activePhyMode = BlePhyMode.STANDARD_1M
                }
                onPhyModeChanged(BlePhyMode.STANDARD_1M)
                Log.w(TAG, "BLE legacy advertising failed with code=$errorCode")
            }
        }

        return runCatching {
            advertiser = leAdvertiser
            activeCallback = callback
            leAdvertiser.startAdvertising(settings, primaryData, scanResponse, callback)
            true
        }.onFailure { err ->
            if (activeCallback === callback) {
                activeCallback = null
            }
            isAdvertising = false
            Log.w(TAG, "Unable to start BLE legacy advertising", err)
        }.getOrDefault(false)
    }

    @SuppressLint("MissingPermission")
    fun stop() = synchronized(advLock) {
        stopLocked()
    }

    @SuppressLint("MissingPermission")
    private fun stopLocked() {
        val cb = activeCallback
        val setCb = activeSetCallback
        val adv = advertiser
        activeCallback = null
        activeSetCallback = null
        activeAdvertisingSet = null
        advertiser = null
        isAdvertising = false
        activePhyMode = BlePhyMode.STANDARD_1M
        if (adv != null) {
            if (cb != null) runCatching { adv.stopAdvertising(cb) }
            if (setCb != null) runCatching { adv.stopAdvertisingSet(setCb) }
        }
    }

    companion object {
        private const val TAG = "BleAdvertiserLoop"

        fun probeCapabilities(adapter: BluetoothAdapter): BlePhyCapabilities {
            val coded = runCatching { adapter.isLeCodedPhySupported }.getOrDefault(false)
            val extAdv = runCatching { adapter.isLeExtendedAdvertisingSupported }.getOrDefault(false)
            return BlePhyCapabilities(codedPhySupported = coded, extendedAdvertisingSupported = extAdv)
        }
    }
}
