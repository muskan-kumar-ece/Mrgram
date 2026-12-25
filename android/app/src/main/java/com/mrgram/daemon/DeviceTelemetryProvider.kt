package com.mrgram.daemon

import android.Manifest
import android.annotation.SuppressLint
import android.content.Context
import android.content.pm.PackageManager
import android.location.Location
import android.location.LocationManager
import android.os.BatteryManager
import androidx.core.content.ContextCompat
import dagger.Binds
import dagger.Module
import dagger.hilt.InstallIn
import dagger.hilt.android.qualifiers.ApplicationContext
import dagger.hilt.components.SingletonComponent
import javax.inject.Inject
import javax.inject.Singleton

data class DeviceTelemetry(
    val latitude: Double?,
    val longitude: Double?,
    val batteryPct: Int,
) {
    val locationLabel: String
        get() = if (latitude != null && longitude != null) {
            String.format(java.util.Locale.US, "%.5f, %.5f", latitude, longitude)
        } else {
            "GPS Unavailable"
        }

    val batteryLabel: String
        get() = if (batteryPct in 0..100) "$batteryPct%" else "Unknown"
}

interface DeviceTelemetryProvider {
    fun readSnapshot(): DeviceTelemetry
}

@Singleton
class AndroidDeviceTelemetryProvider @Inject constructor(
    @ApplicationContext private val context: Context,
) : DeviceTelemetryProvider {

    @SuppressLint("MissingPermission")
    override fun readSnapshot(): DeviceTelemetry {
        val batteryPct = runCatching {
            val bm = context.getSystemService(Context.BATTERY_SERVICE) as? BatteryManager
            bm?.getIntProperty(BatteryManager.BATTERY_PROPERTY_CAPACITY)?.takeIf { it in 0..100 } ?: -1
        }.getOrDefault(-1)

        val hasFine = ContextCompat.checkSelfPermission(context, Manifest.permission.ACCESS_FINE_LOCATION) ==
            PackageManager.PERMISSION_GRANTED
        val hasCoarse = ContextCompat.checkSelfPermission(context, Manifest.permission.ACCESS_COARSE_LOCATION) ==
            PackageManager.PERMISSION_GRANTED

        var bestLoc: Location? = null
        if (hasFine || hasCoarse) {
            runCatching {
                val lm = context.getSystemService(Context.LOCATION_SERVICE) as? LocationManager
                val providers = listOfNotNull(
                    if (hasFine) LocationManager.GPS_PROVIDER else null,
                    LocationManager.NETWORK_PROVIDER,
                    LocationManager.PASSIVE_PROVIDER,
                )
                for (provider in providers) {
                    val loc = runCatching { lm?.getLastKnownLocation(provider) }.getOrNull() ?: continue
                    if (bestLoc == null || loc.time > bestLoc!!.time) {
                        bestLoc = loc
                    }
                }
            }
        }

        return DeviceTelemetry(
            latitude = bestLoc?.latitude,
            longitude = bestLoc?.longitude,
            batteryPct = batteryPct,
        )
    }
}

@Module
@InstallIn(SingletonComponent::class)
abstract class TelemetryModule {
    @Binds
    @Singleton
    abstract fun bindDeviceTelemetryProvider(impl: AndroidDeviceTelemetryProvider): DeviceTelemetryProvider
}
