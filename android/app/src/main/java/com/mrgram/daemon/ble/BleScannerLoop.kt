package com.mrgram.daemon.ble

import android.annotation.SuppressLint
import android.bluetooth.BluetoothManager
import android.bluetooth.le.BluetoothLeScanner
import android.bluetooth.le.ScanCallback
import android.bluetooth.le.ScanFilter
import android.bluetooth.le.ScanResult
import android.bluetooth.le.ScanSettings
import android.content.Context
import android.os.ParcelUuid
import android.util.Log
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import javax.inject.Inject
import javax.inject.Singleton

/**
 * Hardware-filtered BLE scanner matching MrGram's 128-bit Service UUID.
 * Prunes unseen peers after 45 seconds using PeerRegistry.
 */
@Singleton
class BleScannerLoop @Inject constructor(
    @ApplicationContext private val context: Context,
) {
    private val scanLock = Any()
    private var scanner: BluetoothLeScanner? = null
    private var activeCallback: ScanCallback? = null
    private var pruneJob: Job? = null

    @Volatile
    var isScanning: Boolean = false
        private set

    @Volatile
    var activeScanPhyMode: BlePhyMode = BlePhyMode.STANDARD_1M
        private set

    @SuppressLint("MissingPermission")
    fun start(
        scope: CoroutineScope,
        registry: PeerRegistry,
        preferCodedPhy: Boolean = false,
        onPeerDiscovered: (NearbyPeer) -> Unit = {},
    ): Boolean = synchronized(scanLock) {
        stopLocked()
        val adapter = (context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager)?.adapter
        if (adapter == null || !adapter.isEnabled) {
            Log.w(TAG, "Bluetooth adapter unavailable or disabled; skipping scan")
            return false
        }
        val leScanner = adapter.bluetoothLeScanner ?: run {
            Log.w(TAG, "BLE scanner unavailable on this device")
            return false
        }

        val filter = ScanFilter.Builder()
            .setServiceUuid(ParcelUuid(BleConstants.MRGRAM_SERVICE_UUID))
            .build()

        val supportsCoded = runCatching { adapter.isLeCodedPhySupported }.getOrDefault(false)
        val wantCodedScan = preferCodedPhy && supportsCoded

        var started = if (wantCodedScan) {
            startScanInternal(leScanner, filter, useCodedScan = true, scope = scope, registry = registry, onPeerDiscovered = onPeerDiscovered)
        } else {
            false
        }
        if (!started) {
            started = startScanInternal(leScanner, filter, useCodedScan = false, scope = scope, registry = registry, onPeerDiscovered = onPeerDiscovered)
        }

        if (started) {
            pruneJob = scope.launch {
                while (isActive) {
                    delay(BleConstants.STALE_PRUNE_INTERVAL_MS)
                    registry.pruneStale()
                }
            }
        }
        return started
    }

    @SuppressLint("MissingPermission")
    private fun startScanInternal(
        leScanner: BluetoothLeScanner,
        filter: ScanFilter,
        useCodedScan: Boolean,
        scope: CoroutineScope,
        registry: PeerRegistry,
        onPeerDiscovered: (NearbyPeer) -> Unit,
    ): Boolean {
        val settingsBuilder = ScanSettings.Builder()
            .setScanMode(ScanSettings.SCAN_MODE_LOW_POWER)
        if (useCodedScan) {
            settingsBuilder
                .setLegacy(false)
                .setPhy(ScanSettings.PHY_LE_ALL_SUPPORTED)
        }
        val settings = settingsBuilder.build()

        lateinit var callback: ScanCallback
        callback = object : ScanCallback() {
            override fun onScanResult(callbackType: Int, result: ScanResult?) {
                val r = result ?: return
                val device = r.device ?: return
                val mfgBytes = r.scanRecord?.getManufacturerSpecificData(BleConstants.MANUFACTURER_ID)
                val parsed = mfgBytes?.let { BleAdvertPayload.decode(it) } ?: return
                val nowMs = System.currentTimeMillis()
                val nodeId = parsed.nodeIdHex
                val isNew = registry.onPeerSeen(
                    ephemeralNodeId = nodeId,
                    bluetoothAddress = device.address,
                    rssi = r.rssi,
                    isBridge = parsed.isBridge,
                    bridgeHopCount = parsed.bridgeHopCount,
                    nowMs = nowMs,
                )
                if (isNew) {
                    onPeerDiscovered(
                        NearbyPeer(
                            ephemeralNodeId = nodeId,
                            bluetoothAddress = device.address,
                            rssi = r.rssi,
                            isBridge = parsed.isBridge,
                            bridgeHopCount = parsed.bridgeHopCount,
                            lastSeenMs = nowMs,
                        )
                    )
                }
            }

            override fun onScanFailed(errorCode: Int) {
                var fallbackTo1M = false
                synchronized(scanLock) {
                    if (activeCallback !== callback) return
                    activeCallback = null
                    isScanning = false
                    activeScanPhyMode = BlePhyMode.STANDARD_1M
                    if (useCodedScan) {
                        fallbackTo1M = true
                    }
                }
                Log.w(TAG, "BLE scan failed with code=$errorCode (coded=$useCodedScan)")
                if (fallbackTo1M) {
                    runCatching { leScanner.stopScan(callback) }
                    synchronized(scanLock) {
                        if (scanner === leScanner && scope.isActive) {
                            startScanInternal(
                                leScanner = leScanner,
                                filter = filter,
                                useCodedScan = false,
                                scope = scope,
                                registry = registry,
                                onPeerDiscovered = onPeerDiscovered,
                            )
                        }
                    }
                }
            }
        }

        return runCatching {
            scanner = leScanner
            activeCallback = callback
            leScanner.startScan(listOf(filter), settings, callback)
            isScanning = true
            activeScanPhyMode = if (useCodedScan) BlePhyMode.CODED_LONG_RANGE else BlePhyMode.STANDARD_1M
            true
        }.onFailure { err ->
            if (activeCallback === callback) {
                activeCallback = null
            }
            isScanning = false
            activeScanPhyMode = BlePhyMode.STANDARD_1M
            Log.w(TAG, "Unable to start BLE scan (coded=$useCodedScan)", err)
        }.getOrDefault(false)
    }

    @SuppressLint("MissingPermission")
    fun stop() = synchronized(scanLock) {
        stopLocked()
    }

    @SuppressLint("MissingPermission")
    private fun stopLocked() {
        pruneJob?.cancel()
        pruneJob = null
        val cb = activeCallback
        val sc = scanner
        activeCallback = null
        scanner = null
        isScanning = false
        activeScanPhyMode = BlePhyMode.STANDARD_1M
        if (cb != null && sc != null) {
            runCatching { sc.stopScan(cb) }
        }
    }

    companion object {
        private const val TAG = "BleScannerLoop"
    }
}
