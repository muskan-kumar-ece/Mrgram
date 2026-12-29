package com.mrgram.core.protocol

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.Locale

object LocationPinUtils {
    fun isValidCoordinate(latitude: Double, longitude: Double): Boolean =
        latitude.isFinite() && longitude.isFinite()

    fun clampLatitude(latitude: Double): Double =
        if (latitude.isFinite()) latitude.coerceIn(-90.0, 90.0) else 0.0

    fun clampLongitude(longitude: Double): Double =
        if (longitude.isFinite()) longitude.coerceIn(-180.0, 180.0) else 0.0

    fun formatShareCoordinates(latitude: Double, longitude: Double): String {
        require(isValidCoordinate(latitude, longitude)) { "Invalid GPS coordinates" }
        val lat = clampLatitude(latitude)
        val lon = clampLongitude(longitude)
        return String.format(Locale.US, "%.5f, %.5f", lat, lon)
    }

    fun buildGeoUri(latitude: Double, longitude: Double, label: String = "Location Pin"): String {
        require(isValidCoordinate(latitude, longitude)) { "Invalid GPS coordinates" }
        val latStr = String.format(Locale.US, "%.6f", clampLatitude(latitude))
        val lonStr = String.format(Locale.US, "%.6f", clampLongitude(longitude))
        val cleanLabel = label
            .replace(Regex("[\\u0000-\\u001F\\u007F]"), " ")
            .trim()
            .replace(Regex("\\s+"), " ")
            .ifBlank { "Location Pin" }
            .take(64)
        val encodedLabel = URLEncoder.encode(cleanLabel, StandardCharsets.UTF_8.name())
            .replace("+", "%20")
        return "geo:$latStr,$lonStr?q=$latStr,$lonStr($encodedLabel)"
    }

    fun buildGeoUriOrNull(latitude: Double, longitude: Double, label: String = "Location Pin"): String? =
        if (isValidCoordinate(latitude, longitude)) buildGeoUri(latitude, longitude, label) else null
}
