package com.mrgram.ui.navigation

import android.Manifest
import android.bluetooth.BluetoothManager
import android.content.Context
import android.content.pm.PackageManager
import android.os.Build
import android.os.PowerManager
import androidx.core.content.ContextCompat
import dagger.Binds
import dagger.Module
import dagger.hilt.InstallIn
import dagger.hilt.android.qualifiers.ApplicationContext
import dagger.hilt.components.SingletonComponent
import javax.inject.Inject
import javax.inject.Singleton

data class PermissionSnapshot(
    val bluetoothGranted: Boolean,
    val wifiLocationGranted: Boolean,
    val notificationsGranted: Boolean,
    val batteryUnrestricted: Boolean,
    val cameraGranted: Boolean,
    val bluetoothEnabled: Boolean = true,
) {
    val canEnterMesh: Boolean get() = bluetoothGranted
}

interface PermissionChecker {
    fun snapshot(): PermissionSnapshot
    fun requiredBluetoothPermissions(): Array<String>
    fun wifiLocationPermissions(): Array<String>
    fun notificationPermissions(): Array<String>
}

@Singleton
class AndroidPermissionChecker @Inject constructor(
    @ApplicationContext private val context: Context,
) : PermissionChecker {

    override fun requiredBluetoothPermissions(): Array<String> =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            arrayOf(
                Manifest.permission.BLUETOOTH_SCAN,
                Manifest.permission.BLUETOOTH_ADVERTISE,
                Manifest.permission.BLUETOOTH_CONNECT,
            )
        } else {
            arrayOf(Manifest.permission.ACCESS_FINE_LOCATION)
        }

    override fun wifiLocationPermissions(): Array<String> =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            arrayOf(
                Manifest.permission.NEARBY_WIFI_DEVICES,
                Manifest.permission.ACCESS_FINE_LOCATION,
            )
        } else {
            arrayOf(Manifest.permission.ACCESS_FINE_LOCATION)
        }

    override fun notificationPermissions(): Array<String> =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            arrayOf(Manifest.permission.POST_NOTIFICATIONS)
        } else {
            emptyArray()
        }

    override fun snapshot(): PermissionSnapshot {
        val pm = context.getSystemService(Context.POWER_SERVICE) as? PowerManager
        val ignoringBattery = pm?.isIgnoringBatteryOptimizations(context.packageName) ?: false
        val bm = context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager
        val btOn = bm?.adapter?.isEnabled ?: false
        return PermissionSnapshot(
            bluetoothGranted = allGranted(requiredBluetoothPermissions()),
            wifiLocationGranted = allGranted(wifiLocationPermissions()),
            notificationsGranted = allGranted(notificationPermissions()),
            batteryUnrestricted = ignoringBattery,
            cameraGranted = hasPermission(Manifest.permission.CAMERA),
            bluetoothEnabled = btOn,
        )
    }

    private fun allGranted(perms: Array<String>): Boolean =
        perms.all { hasPermission(it) }

    private fun hasPermission(perm: String): Boolean =
        ContextCompat.checkSelfPermission(context, perm) == PackageManager.PERMISSION_GRANTED
}

@Module
@InstallIn(SingletonComponent::class)
abstract class PermissionModule {
    @Binds
    @Singleton
    abstract fun bindPermissionChecker(impl: AndroidPermissionChecker): PermissionChecker
}
