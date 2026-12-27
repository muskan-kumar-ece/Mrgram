package com.mrgram.daemon.media

import android.content.Context
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.os.Build
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.protocol.ChunkBitmap
import com.mrgram.core.protocol.FileChunkPayload
import com.mrgram.core.protocol.FileOfferPayload
import com.mrgram.core.protocol.InputSanitizer
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.RandomAccessFile
import java.security.MessageDigest
import javax.inject.Inject
import javax.inject.Singleton

enum class ChunkWriteOutcome {
    CHUNK_STORED,
    CHUNK_INVALID_HASH,
    COMPLETED_VERIFIED,
    FAILED_FINAL_HASH,
}

data class ChunkApplyResult(
    val outcome: ChunkWriteOutcome,
    val updatedBitmap: String,
    val finalFilePath: String? = null,
)

/**
 * Pure IO/Crypto media & chunk file helper (`S7-H2`, `S7-H3`):
 * - Streaming SHA-256 verification (64 KB buffer; zero OOM on large files)
 * - RandomAccessFile chunk read/write into private `filesDir/transfers/<id>.part`
 * - Iterative WebP thumbnail downscaling <= 14 KB
 * - Path-traversal sanitization & 250 MB storage quota enforcement
 */
@Singleton
class MediaProcessor @Inject constructor(
    @ApplicationContext private val context: Context,
) {
    private val mediaDir: File by lazy { File(context.filesDir, "mrgram_media").apply { mkdirs() } }
    private val transfersDir: File by lazy { File(context.filesDir, "mrgram_transfers").apply { mkdirs() } }

    fun mediaDirectory(): File = mediaDir.apply { mkdirs() }
    fun transfersDirectory(): File = transfersDir.apply { mkdirs() }

    fun partFileForTransfer(transferIdHex: String): File {
        val safeId = transferIdHex.lowercase().filter { it in '0'..'9' || it in 'a'..'f' }.ifBlank { "unknown" }
        return File(transfersDirectory(), "$safeId.part")
    }

    fun finalFileForTransfer(transferIdHex: String, rawFileName: String): File {
        val safeId = transferIdHex.lowercase().filter { it in '0'..'9' || it in 'a'..'f' }.take(16).ifBlank { "file" }
        val safeName = InputSanitizer.sanitizeFileName(rawFileName)
        return File(mediaDirectory(), "${safeId}_$safeName")
    }

    fun thumbnailFileForTransfer(transferIdHex: String): File {
        val safeId = transferIdHex.lowercase().filter { it in '0'..'9' || it in 'a'..'f' }.take(32).ifBlank { "thumb" }
        return File(mediaDirectory(), "thumb_$safeId.webp")
    }

    fun voiceFileForMessage(msgIdHex: String, mimeType: String): File {
        val safeId = msgIdHex.lowercase().filter { it in '0'..'9' || it in 'a'..'f' }.take(32).ifBlank { "voice" }
        val ext = if (mimeType.contains("mp4", ignoreCase = true) || mimeType.contains("aac", ignoreCase = true)) "m4a" else "ogg"
        return File(mediaDirectory(), "voice_$safeId.$ext")
    }

    fun currentMediaCacheBytes(): Long {
        val mBytes = mediaDirectory().listFiles()?.sumOf { it.length() } ?: 0L
        val tBytes = transfersDirectory().listFiles()?.sumOf { it.length() } ?: 0L
        return mBytes + tBytes
    }

    fun canStoreIncomingSize(totalSize: Long): Boolean {
        if (totalSize !in 1L..FileOfferPayload.MAX_FILE_BYTES) return false
        return (currentMediaCacheBytes() + totalSize) <= MAX_TOTAL_CACHE_BYTES
    }

    /**
     * Prunes orphaned temp voice recordings, orphaned `.part` transfer fragments,
     * and LRU completed/failed media files to keep total cache under [MAX_TOTAL_CACHE_BYTES]
     * (and free at least [neededHeadroomBytes] when a new incoming file arrives).
     */
    suspend fun pruneMediaCacheIfNeeded(
        activeFilePaths: Set<String> = emptySet(),
        evictableMediaPathsLru: List<String> = emptyList(),
        neededHeadroomBytes: Long = 0L,
        nowMs: Long = System.currentTimeMillis(),
    ): List<String> = withContext(Dispatchers.IO) {
        val deletedPaths = ArrayList<String>()

        // 1) Clean stale temporary voice recordings older than 1 hour
        context.cacheDir.listFiles()?.forEach { f ->
            if (f.name.startsWith("voice_tmp_") && (nowMs - f.lastModified()) > TEMP_VOICE_STALE_MS) {
                if (f.delete()) deletedPaths.add(f.absolutePath)
            }
        }

        // 2) Clean .part transfer files not backed by an active transfer (or older than 48h if orphaned)
        transfersDirectory().listFiles()?.forEach { part ->
            if (part.absolutePath !in activeFilePaths) {
                if (part.delete()) deletedPaths.add(part.absolutePath)
            }
        }

        val targetCap = (MAX_TOTAL_CACHE_BYTES - neededHeadroomBytes.coerceAtLeast(0L)).coerceAtLeast(0L)
        if (currentMediaCacheBytes() <= targetCap) return@withContext deletedPaths

        // 3) Evict explicitly passed completed/failed transfer files in LRU order first
        for (path in evictableMediaPathsLru) {
            if (currentMediaCacheBytes() <= targetCap) break
            if (path.isBlank() || path in activeFilePaths) continue
            val f = File(path)
            if (f.exists() && f.delete()) {
                deletedPaths.add(path)
            }
        }

        // 4) Fallback LRU sweep across mediaDirectory() (excluding active paths and thumbnails while space still needed)
        if (currentMediaCacheBytes() > targetCap) {
            val candidates = mediaDirectory().listFiles()
                ?.filter { it.isFile && it.absolutePath !in activeFilePaths }
                ?.sortedWith(compareBy<File>({ it.name.startsWith("thumb_") }, { it.lastModified() }))
                .orEmpty()
            for (file in candidates) {
                if (currentMediaCacheBytes() <= targetCap) break
                if (file.delete()) deletedPaths.add(file.absolutePath)
            }
        }

        deletedPaths
    }

    suspend fun saveThumbnailBytes(transferIdHex: String, thumbBytes: ByteArray): String = withContext(Dispatchers.IO) {
        if (thumbBytes.isEmpty() || thumbBytes.size > FileOfferPayload.MAX_THUMB_BYTES) return@withContext ""
        val f = thumbnailFileForTransfer(transferIdHex)
        f.writeBytes(thumbBytes)
        f.absolutePath
    }

    suspend fun saveVoiceBytes(msgIdHex: String, mimeType: String, bytes: ByteArray): String = withContext(Dispatchers.IO) {
        val f = voiceFileForMessage(msgIdHex, mimeType)
        f.writeBytes(bytes)
        f.absolutePath
    }

    suspend fun copySourceIntoPrivateMedia(
        transferIdHex: String,
        rawFileName: String,
        sourceBytes: ByteArray,
    ): File = withContext(Dispatchers.IO) {
        require(sourceBytes.size.toLong() in 1L..FileOfferPayload.MAX_FILE_BYTES) { "File size out of bounds" }
        val outFile = finalFileForTransfer(transferIdHex, rawFileName)
        outFile.writeBytes(sourceBytes)
        outFile
    }

    suspend fun copyStreamIntoPrivateMedia(
        transferIdHex: String,
        rawFileName: String,
        inputStream: java.io.InputStream,
    ): File = withContext(Dispatchers.IO) {
        val outFile = finalFileForTransfer(transferIdHex, rawFileName)
        val buf = ByteArray(64 * 1024)
        var total = 0L
        try {
            outFile.outputStream().use { fos ->
                while (true) {
                    val read = inputStream.read(buf)
                    if (read <= 0) break
                    total += read
                    if (total > FileOfferPayload.MAX_FILE_BYTES) {
                        throw IllegalArgumentException("File exceeds 50 MB size limit")
                    }
                    fos.write(buf, 0, read)
                }
            }
            require(total in 1L..FileOfferPayload.MAX_FILE_BYTES) { "File size out of bounds" }
            outFile
        } catch (t: Throwable) {
            runCatching { outFile.delete() }
            throw t
        }
    }

    suspend fun copyStreamIntoPrivateMedia(
        transferIdHex: String,
        rawFileName: String,
        copyAction: (File) -> Unit,
    ): File = withContext(Dispatchers.IO) {
        val outFile = finalFileForTransfer(transferIdHex, rawFileName)
        copyAction(outFile)
        require(outFile.exists() && outFile.length() in 1L..FileOfferPayload.MAX_FILE_BYTES) {
            "File size out of bounds"
        }
        outFile
    }

    suspend fun createWebpThumbnailFromFile(
        sourceFile: File,
        maxBytes: Int = FileOfferPayload.MAX_THUMB_BYTES,
    ): ByteArray = withContext(Dispatchers.Default) {
        if (!sourceFile.exists() || sourceFile.length() <= 0L) return@withContext ByteArray(0)
        if (sourceFile.length() <= maxBytes && sourceFile.length() >= 12) {
            val head = ByteArray(12)
            val ok = runCatching {
                FileInputStream(sourceFile).use { it.read(head) == 12 }
            }.getOrDefault(false)
            if (ok &&
                String(head, 0, 4, Charsets.US_ASCII) == "RIFF" &&
                String(head, 8, 4, Charsets.US_ASCII) == "WEBP"
            ) {
                return@withContext sourceFile.readBytes()
            }
        }

        val bounds = BitmapFactory.Options().apply { inJustDecodeBounds = true }
        BitmapFactory.decodeFile(sourceFile.absolutePath, bounds)
        if (bounds.outWidth <= 0 || bounds.outHeight <= 0) return@withContext ByteArray(0)

        val maxDim = maxOf(bounds.outWidth, bounds.outHeight)
        var sample = 1
        while (maxDim / sample > 640) sample *= 2

        val decodeOpts = BitmapFactory.Options().apply { inSampleSize = sample }
        val decoded = BitmapFactory.decodeFile(sourceFile.absolutePath, decodeOpts)
            ?: return@withContext ByteArray(0)
        encodeBitmapToWebpThumb(decoded, maxBytes)
    }

    suspend fun createWebpThumbnail(
        rawImageBytes: ByteArray,
        maxBytes: Int = FileOfferPayload.MAX_THUMB_BYTES,
    ): ByteArray = withContext(Dispatchers.Default) {
        if (rawImageBytes.isEmpty()) return@withContext ByteArray(0)
        if (rawImageBytes.size <= maxBytes && rawImageBytes.size >= 12) {
            // Check RIFF....WEBP header
            val header = String(rawImageBytes, 0, 4, Charsets.US_ASCII)
            val webp = String(rawImageBytes, 8, 4, Charsets.US_ASCII)
            if (header == "RIFF" && webp == "WEBP") return@withContext rawImageBytes
        }

        val bounds = BitmapFactory.Options().apply { inJustDecodeBounds = true }
        BitmapFactory.decodeByteArray(rawImageBytes, 0, rawImageBytes.size, bounds)
        if (bounds.outWidth <= 0 || bounds.outHeight <= 0) return@withContext ByteArray(0)

        val maxDim = maxOf(bounds.outWidth, bounds.outHeight)
        var sample = 1
        while (maxDim / sample > 640) sample *= 2

        val decodeOpts = BitmapFactory.Options().apply { inSampleSize = sample }
        val decoded = BitmapFactory.decodeByteArray(rawImageBytes, 0, rawImageBytes.size, decodeOpts)
            ?: return@withContext ByteArray(0)
        encodeBitmapToWebpThumb(decoded, maxBytes)
    }

    private fun encodeBitmapToWebpThumb(decoded: Bitmap, maxBytes: Int): ByteArray {
        val scaled = scaleDownBitmap(decoded, MAX_THUMB_DIM_PX)
        if (scaled !== decoded) decoded.recycle()

        return try {
            @Suppress("DEPRECATION")
            val format = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                Bitmap.CompressFormat.WEBP_LOSSY
            } else {
                Bitmap.CompressFormat.WEBP
            }
            for (quality in intArrayOf(75, 55, 35, 20, 10)) {
                val baos = ByteArrayOutputStream()
                if (scaled.compress(format, quality, baos)) {
                    val out = baos.toByteArray()
                    if (out.isNotEmpty() && out.size <= maxBytes) {
                        return out
                    }
                }
            }
            val tiny = scaleDownBitmap(scaled, 128)
            val baos = ByteArrayOutputStream()
            tiny.compress(format, 20, baos)
            if (tiny !== scaled) tiny.recycle()
            val out = baos.toByteArray()
            if (out.size <= maxBytes) out else out.copyOf(0)
        } finally {
            scaled.recycle()
        }
    }

    private fun scaleDownBitmap(src: Bitmap, maxEdge: Int): Bitmap {
        val w = src.width
        val h = src.height
        if (w <= maxEdge && h <= maxEdge) return src
        val ratio = maxEdge.toFloat() / maxOf(w, h).toFloat()
        val targetW = (w * ratio).toInt().coerceAtLeast(1)
        val targetH = (h * ratio).toInt().coerceAtLeast(1)
        return Bitmap.createScaledBitmap(src, targetW, targetH, true)
    }

    suspend fun computeSha256Root(file: File): ByteArray = withContext(Dispatchers.IO) {
        val digest = MessageDigest.getInstance("SHA-256")
        val buf = ByteArray(64 * 1024)
        FileInputStream(file).use { fis ->
            while (true) {
                val read = fis.read(buf)
                if (read <= 0) break
                digest.update(buf, 0, read)
            }
        }
        digest.digest()
    }

    fun sha256(bytes: ByteArray): ByteArray =
        MessageDigest.getInstance("SHA-256").digest(bytes)

    suspend fun readVerifiedChunk(
        file: File,
        transferIdBytes: ByteArray,
        chunkIndex: Int,
        chunkSize: Int,
        totalChunks: Int,
    ): FileChunkPayload = withContext(Dispatchers.IO) {
        require(file.exists()) { "Source file missing: ${file.name}" }
        val fileLen = file.length()
        val offset = chunkIndex.toLong() * chunkSize.toLong()
        require(offset in 0L until fileLen) { "Chunk offset out of range: $chunkIndex" }
        val toRead = minOf(chunkSize.toLong(), fileLen - offset).toInt()
        val data = ByteArray(toRead)
        RandomAccessFile(file, "r").use { raf ->
            raf.seek(offset)
            raf.readFully(data)
        }
        FileChunkPayload(
            transferId = transferIdBytes,
            chunkIndex = chunkIndex,
            chunkSha256 = sha256(data),
            chunkData = data,
            isLast = (chunkIndex == totalChunks - 1),
        )
    }

    suspend fun writeVerifiedChunk(
        transferIdHex: String,
        rawFileName: String,
        chunkPayload: FileChunkPayload,
        expectedTotalSize: Long,
        chunkSize: Int,
        totalChunks: Int,
        expectedSha256RootHex: String,
        currentBitmap: String,
    ): ChunkApplyResult = withContext(Dispatchers.IO) {
        if (chunkPayload.chunkIndex !in 0 until totalChunks) {
            return@withContext ChunkApplyResult(ChunkWriteOutcome.CHUNK_INVALID_HASH, currentBitmap)
        }
        val actualChunkHash = sha256(chunkPayload.chunkData)
        if (!actualChunkHash.contentEquals(chunkPayload.chunkSha256)) {
            return@withContext ChunkApplyResult(ChunkWriteOutcome.CHUNK_INVALID_HASH, currentBitmap)
        }

        val expectedMaxChunk = if (chunkPayload.chunkIndex == totalChunks - 1) {
            (expectedTotalSize - chunkPayload.chunkIndex.toLong() * chunkSize.toLong()).toInt().coerceAtLeast(1)
        } else {
            chunkSize
        }
        if (chunkPayload.chunkData.size != expectedMaxChunk) {
            return@withContext ChunkApplyResult(ChunkWriteOutcome.CHUNK_INVALID_HASH, currentBitmap)
        }

        val partFile = partFileForTransfer(transferIdHex)
        partFile.parentFile?.mkdirs()
        RandomAccessFile(partFile, "rw").use { raf ->
            if (raf.length() != expectedTotalSize) {
                raf.setLength(expectedTotalSize)
            }
            raf.seek(chunkPayload.chunkIndex.toLong() * chunkSize.toLong())
            raf.write(chunkPayload.chunkData)
        }

        val nextBitmap = ChunkBitmap.withBitSet(currentBitmap, chunkPayload.chunkIndex, totalChunks)
        if (!ChunkBitmap.isComplete(nextBitmap, totalChunks)) {
            return@withContext ChunkApplyResult(ChunkWriteOutcome.CHUNK_STORED, nextBitmap)
        }

        val actualRootHex = HexUtils.toHex(computeSha256Root(partFile))
        if (!actualRootHex.equals(expectedSha256RootHex, ignoreCase = true)) {
            partFile.delete()
            return@withContext ChunkApplyResult(
                outcome = ChunkWriteOutcome.FAILED_FINAL_HASH,
                updatedBitmap = ChunkBitmap.empty(totalChunks),
            )
        }

        val finalFile = finalFileForTransfer(transferIdHex, rawFileName)
        finalFile.parentFile?.mkdirs()
        if (finalFile.exists()) finalFile.delete()
        val moved = partFile.renameTo(finalFile)
        if (!moved) {
            partFile.copyTo(finalFile, overwrite = true)
            partFile.delete()
        }
        ChunkApplyResult(
            outcome = ChunkWriteOutcome.COMPLETED_VERIFIED,
            updatedBitmap = ChunkBitmap.allSet(totalChunks),
            finalFilePath = finalFile.absolutePath,
        )
    }

    companion object {
        const val MAX_TOTAL_CACHE_BYTES = 250L * 1024L * 1024L
        private const val MAX_THUMB_DIM_PX = 320
        private const val TEMP_VOICE_STALE_MS = 3_600_000L
    }
}
