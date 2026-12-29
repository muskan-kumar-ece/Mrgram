package com.mrgram

import android.content.Intent
import android.net.Uri
import com.mrgram.core.protocol.LocationPinUtils
import com.mrgram.core.protocol.StructuredMediaCodec
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@RunWith(RobolectricTestRunner::class)
class Step10ProductionHardeningTest {

    @Test
    fun `LocationPinUtils validates and clamps coordinates deterministically`() {
        assertTrue(LocationPinUtils.isValidCoordinate(28.6139, 77.2090))
        assertFalse(LocationPinUtils.isValidCoordinate(Double.NaN, 77.2090))
        assertFalse(LocationPinUtils.isValidCoordinate(28.6139, Double.POSITIVE_INFINITY))
        assertFalse(LocationPinUtils.isValidCoordinate(Double.NEGATIVE_INFINITY, 0.0))

        assertEquals(90.0, LocationPinUtils.clampLatitude(142.5), 1e-9)
        assertEquals(-90.0, LocationPinUtils.clampLatitude(-110.25), 1e-9)
        assertEquals(180.0, LocationPinUtils.clampLongitude(240.0), 1e-9)
        assertEquals(-180.0, LocationPinUtils.clampLongitude(-240.0), 1e-9)
        assertEquals(0.0, LocationPinUtils.clampLatitude(Double.NaN), 1e-9)

        assertEquals(
            "28.61390, 77.20900",
            LocationPinUtils.formatShareCoordinates(28.613901, 77.209004),
        )
    }

    @Test
    fun `LocationPinUtils builds safe geo URI and round-trips through StructuredMediaCodec and Android Intent`() {
        val raw = StructuredMediaCodec.encodeLocationWireJson(
            latitude = 37.774929,
            longitude = -122.419416,
            accuracyMeters = 12,
            label = "Basecamp\n\t#1",
        )
        val decoded = StructuredMediaCodec.decodeLocationOrNull(raw)
        assertNotNull(decoded)

        val geoUriStr = LocationPinUtils.buildGeoUri(
            latitude = decoded!!.latitude,
            longitude = decoded.longitude,
            label = decoded.label,
        )
        assertEquals(
            "geo:37.774929,-122.419416?q=37.774929,-122.419416(Basecamp%231)",
            geoUriStr,
        )
        assertEquals(
            "geo:37.774929,-122.419416?q=37.774929,-122.419416(North%20Ridge%20%231)",
            LocationPinUtils.buildGeoUri(37.774929, -122.419416, "North\u0000Ridge #1"),
        )

        val parsedUri = Uri.parse(geoUriStr)
        assertEquals("geo", parsedUri.scheme)
        val viewIntent = Intent(Intent.ACTION_VIEW, parsedUri)
        assertEquals(Intent.ACTION_VIEW, viewIntent.action)
        assertEquals(geoUriStr, viewIntent.dataString)
    }

    @Test
    fun `LocationPinUtils falls back to default label when blank`() {
        val uri = LocationPinUtils.buildGeoUri(0.0, 0.0, "   \u0007\n  ")
        assertEquals("geo:0.000000,0.000000?q=0.000000,0.000000(Location%20Pin)", uri)
    }

    @Test
    fun `LocationPinUtils rejects non-finite coordinates instead of clamping to zero`() {
        assertEquals(null, LocationPinUtils.buildGeoUriOrNull(Double.NaN, 12.0))
        assertEquals(null, LocationPinUtils.buildGeoUriOrNull(12.0, Double.POSITIVE_INFINITY))
        val thrownGeo = runCatching { LocationPinUtils.buildGeoUri(Double.NaN, 0.0) }.exceptionOrNull()
        assertTrue(thrownGeo is IllegalArgumentException)
        val thrownFmt = runCatching { LocationPinUtils.formatShareCoordinates(0.0, Double.NEGATIVE_INFINITY) }.exceptionOrNull()
        assertTrue(thrownFmt is IllegalArgumentException)
    }
}
