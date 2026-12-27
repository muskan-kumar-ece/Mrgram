package com.mrgram.core.protocol

import org.json.JSONObject
import java.util.Base64

enum class MediaKind {
    TEXT,
    IMAGE,
    FILE,
    VOICE,
    LOCATION;

    companion object {
        fun fromString(raw: String?): MediaKind =
            entries.firstOrNull { it.name.equals(raw, ignoreCase = true) } ?: TEXT
    }
}

data class VoiceMediaContent(
    val mimeType: String,
    val durationMs: Int,
    val audioBytes: ByteArray,
    val localFilePath: String = "",
)

data class LocationMediaContent(
    val latitude: Double,
    val longitude: Double,
    val accuracyMeters: Int = 0,
    val label: String = "",
)

data class FileMediaSummary(
    val transferId: String,
    val fileName: String,
    val mimeType: String,
    val totalSize: Long,
    val totalChunks: Int,
    val thumbnailPath: String = "",
    val fullFilePath: String = "",
)

/**
 * Compact E2EE media payload helpers + deterministic bitfield helpers for Step 7
 * (VOICE < 15 KB, LOCATION ~120 B, IMAGE/FILE thumbnail summary, SHA-256 chunk bitmaps).
 */
object StructuredMediaCodec {
    private const val WIRE_PREFIX = "mrgram-media:v1:"

    fun encodeVoiceWireJson(mimeType: String, durationMs: Int, audioBytes: ByteArray): String {
        val cleanMime = InputSanitizer.sanitizeLabel(mimeType, 32).ifBlank { "audio/opus" }
        val clampedDur = durationMs.coerceIn(100, 5_000)
        val b64 = Base64.getUrlEncoder().withoutPadding().encodeToString(audioBytes)
        return WIRE_PREFIX + JSONObject()
            .put("kind", MediaKind.VOICE.name)
            .put("mime", cleanMime)
            .put("durMs", clampedDur)
            .put("b64", b64)
            .toString()
    }

    fun encodeLocationWireJson(latitude: Double, longitude: Double, accuracyMeters: Int, label: String): String {
        val valid = InputSanitizer.validCoordinatesOrNull(latitude, longitude)
            ?: throw IllegalArgumentException("Invalid GPS coordinates")
        val cleanLabel = InputSanitizer.sanitizeLabel(label, 64)
        return WIRE_PREFIX + JSONObject()
            .put("kind", MediaKind.LOCATION.name)
            .put("lat", valid.first)
            .put("lon", valid.second)
            .put("accM", accuracyMeters.coerceIn(0, 50_000))
            .put("label", cleanLabel)
            .toString()
    }

    fun encodeVoiceLocalRef(mimeType: String, durationMs: Int, localPath: String): String =
        JSONObject()
            .put("kind", MediaKind.VOICE.name)
            .put("mime", InputSanitizer.sanitizeLabel(mimeType, 32).ifBlank { "audio/opus" })
            .put("durMs", durationMs.coerceIn(100, 5_000))
            .put("path", localPath)
            .toString()

    fun encodeFileLocalRef(summary: FileMediaSummary): String =
        JSONObject()
            .put("kind", if (summary.mimeType.startsWith("image/", ignoreCase = true)) MediaKind.IMAGE.name else MediaKind.FILE.name)
            .put("transferId", summary.transferId)
            .put("name", InputSanitizer.sanitizeFileName(summary.fileName))
            .put("mime", InputSanitizer.sanitizeLabel(summary.mimeType, 64).ifBlank { "application/octet-stream" })
            .put("size", summary.totalSize)
            .put("chunks", summary.totalChunks)
            .put("thumbPath", summary.thumbnailPath)
            .put("fullPath", summary.fullFilePath)
            .toString()

    fun decodeWireVoiceOrNull(raw: String): VoiceMediaContent? {
        if (!raw.startsWith(WIRE_PREFIX)) return null
        val json = runCatching { JSONObject(raw.removePrefix(WIRE_PREFIX)) }.getOrNull() ?: return null
        if (json.optString("kind") != MediaKind.VOICE.name) return null
        val b64 = json.optString("b64", "")
        val bytes = runCatching { Base64.getUrlDecoder().decode(b64) }.getOrNull() ?: return null
        if (bytes.isEmpty() || bytes.size > 24 * 1024) return null
        return VoiceMediaContent(
            mimeType = InputSanitizer.sanitizeLabel(json.optString("mime", "audio/opus"), 32).ifBlank { "audio/opus" },
            durationMs = json.optInt("durMs", 1000).coerceIn(100, 5_000),
            audioBytes = bytes,
        )
    }

    fun decodeLocationOrNull(raw: String): LocationMediaContent? {
        val body = if (raw.startsWith(WIRE_PREFIX)) raw.removePrefix(WIRE_PREFIX) else raw
        if (!body.startsWith("{")) return null
        val json = runCatching { JSONObject(body) }.getOrNull() ?: return null
        if (json.optString("kind") != MediaKind.LOCATION.name) return null
        val lat = json.optDouble("lat", Double.NaN)
        val lon = json.optDouble("lon", Double.NaN)
        val valid = InputSanitizer.validCoordinatesOrNull(lat, lon) ?: return null
        return LocationMediaContent(
            latitude = valid.first,
            longitude = valid.second,
            accuracyMeters = json.optInt("accM", 0).coerceIn(0, 50_000),
            label = InputSanitizer.sanitizeLabel(json.optString("label", ""), 64),
        )
    }

    fun decodeLocalVoiceOrNull(raw: String): VoiceMediaContent? {
        if (!raw.startsWith("{")) return null
        val json = runCatching { JSONObject(raw) }.getOrNull() ?: return null
        if (json.optString("kind") != MediaKind.VOICE.name) return null
        return VoiceMediaContent(
            mimeType = InputSanitizer.sanitizeLabel(json.optString("mime", "audio/opus"), 32).ifBlank { "audio/opus" },
            durationMs = json.optInt("durMs", 1000).coerceIn(100, 5_000),
            audioBytes = ByteArray(0),
            localFilePath = json.optString("path", ""),
        )
    }

    fun decodeLocalFileOrNull(raw: String): FileMediaSummary? {
        if (!raw.startsWith("{")) return null
        val json = runCatching { JSONObject(raw) }.getOrNull() ?: return null
        val kind = json.optString("kind", "")
        if (kind != MediaKind.IMAGE.name && kind != MediaKind.FILE.name) return null
        return FileMediaSummary(
            transferId = json.optString("transferId", ""),
            fileName = InputSanitizer.sanitizeFileName(json.optString("name", "file.bin")),
            mimeType = InputSanitizer.sanitizeLabel(json.optString("mime", "application/octet-stream"), 64),
            totalSize = json.optLong("size", 0L),
            totalChunks = json.optInt("chunks", 0),
            thumbnailPath = json.optString("thumbPath", ""),
            fullFilePath = json.optString("fullPath", ""),
        )
    }
}

object ChunkBitmap {
    fun empty(totalChunks: Int): String = "0".repeat(totalChunks.coerceIn(1, FileOfferPayload.MAX_CHUNKS))

    fun allSet(totalChunks: Int): String = "1".repeat(totalChunks.coerceIn(1, FileOfferPayload.MAX_CHUNKS))

    fun isComplete(bitmap: String, totalChunks: Int): Boolean =
        bitmap.length >= totalChunks && (0 until totalChunks).all { bitmap[it] == '1' }

    fun receivedCount(bitmap: String, totalChunks: Int = bitmap.length): Int {
        val n = minOf(bitmap.length, totalChunks)
        var count = 0
        for (i in 0 until n) if (bitmap[i] == '1') count++
        return count
    }

    fun withBitSet(bitmap: String, index: Int, totalChunks: Int): String {
        val chars = CharArray(totalChunks) { idx ->
            when {
                idx == index -> '1'
                idx < bitmap.length -> if (bitmap[idx] == '1') '1' else '0'
                else -> '0'
            }
        }
        return String(chars)
    }

    fun missingIndices(bitmap: String, totalChunks: Int): List<Int> = buildList {
        for (i in 0 until totalChunks) {
            if (i >= bitmap.length || bitmap[i] != '1') add(i)
        }
    }

    fun toPackedBytes(bitmap: String, totalChunks: Int = bitmap.length): ByteArray {
        val out = ByteArray((totalChunks + 7) / 8)
        for (i in 0 until minOf(bitmap.length, totalChunks)) {
            if (bitmap[i] == '1') {
                val byteIdx = i ushr 3
                val bitIdx = i and 7
                out[byteIdx] = (out[byteIdx].toInt() or (1 shl bitIdx)).toByte()
            }
        }
        return out
    }

    fun fromPackedBytes(bytes: ByteArray, totalChunks: Int): String {
        val chars = CharArray(totalChunks) { '0' }
        for (i in 0 until totalChunks) {
            val byteIdx = i ushr 3
            if (byteIdx >= bytes.size) break
            val bitIdx = i and 7
            if (((bytes[byteIdx].toInt() ushr bitIdx) and 1) == 1) {
                chars[i] = '1'
            }
        }
        return String(chars)
    }
}
