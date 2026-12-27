package com.mrgram.core.protocol

/**
 * Sanitizes untrusted peer strings (display names, channel sender names, SOS conditions)
 * and validates GPS bounds so control/bidi-override/NaN values never enter Room or UI.
 */
object InputSanitizer {
    private val ALLOWED_SOS_CONDITIONS = setOf("Medical", "Trapped", "Lost", "Safe")

    fun sanitizeLabel(raw: String, maxLen: Int = 32): String =
        raw.filter { ch ->
            val type = Character.getType(ch)
            type != Character.CONTROL.toInt() &&
                type != Character.FORMAT.toInt() &&
                type != Character.LINE_SEPARATOR.toInt() &&
                type != Character.PARAGRAPH_SEPARATOR.toInt()
        }.trim().replace(Regex("\\s+"), " ").take(maxLen)

    fun sanitizeSosCondition(raw: String): String {
        val clean = sanitizeLabel(raw, 24)
        return ALLOWED_SOS_CONDITIONS.firstOrNull { it.equals(clean, ignoreCase = true) } ?: "Emergency"
    }

    fun validCoordinatesOrNull(lat: Double?, lon: Double?): Pair<Double, Double>? {
        if (lat == null || lon == null) return null
        if (!lat.isFinite() || !lon.isFinite()) return null
        if (lat !in -90.0..90.0 || lon !in -180.0..180.0) return null
        return lat to lon
    }

    fun sanitizeFileName(raw: String, maxLen: Int = 80): String {
        val base = raw.substringAfterLast('/').substringAfterLast('\\')
        val clean = sanitizeLabel(base, maxLen)
            .replace("..", "_")
            .replace(Regex("[^A-Za-z0-9._ -]"), "_")
            .trim('.', '_', '-', ' ')
        return clean.ifBlank { "file.bin" }
    }
}
