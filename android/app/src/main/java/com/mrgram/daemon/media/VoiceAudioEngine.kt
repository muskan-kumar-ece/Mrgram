package com.mrgram.daemon.media

import android.content.Context
import android.media.MediaPlayer
import android.media.MediaRecorder
import android.os.Build
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import java.io.File
import javax.inject.Inject
import javax.inject.Singleton

data class VoiceClipData(
    val bytes: ByteArray,
    val mimeType: String,
    val durationMs: Int,
)

interface VoiceAudioController {
    val isRecording: StateFlow<Boolean>
    val recordingElapsedMs: StateFlow<Int>
    val playingMsgId: StateFlow<String?>

    fun startRecording(onMaxDurationReached: (VoiceClipData?) -> Unit): Boolean
    fun stopRecording(): VoiceClipData?
    fun cancelRecording()
    fun togglePlayback(msgId: String, filePath: String)
    fun stopPlayback()
}

/**
 * 5-second `16 kbps` Opus (API 29+ OGG/OPUS, API 26-28 M4A/AAC fallback) voice recorder & player (`S7-H5`).
 * A 5-second clip is ~8-11 KB, well under the 32 KB BLE GATT frame cap.
 */
@Singleton
class AndroidVoiceAudioEngine @Inject constructor(
    @ApplicationContext private val context: Context,
) : VoiceAudioController {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)

    private val _isRecording = MutableStateFlow(false)
    override val isRecording: StateFlow<Boolean> = _isRecording.asStateFlow()

    private val _recordingElapsedMs = MutableStateFlow(0)
    override val recordingElapsedMs: StateFlow<Int> = _recordingElapsedMs.asStateFlow()

    private val _playingMsgId = MutableStateFlow<String?>(null)
    override val playingMsgId: StateFlow<String?> = _playingMsgId.asStateFlow()

    private var recorder: MediaRecorder? = null
    private var recordingFile: File? = null
    private var recordingMime: String = "audio/opus"
    private var startedAtMs: Long = 0L
    private var timerJob: Job? = null
    private var player: MediaPlayer? = null

    @Synchronized
    override fun startRecording(onMaxDurationReached: (VoiceClipData?) -> Unit): Boolean {
        if (_isRecording.value) return false
        stopPlayback()
        val useOpus = Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q
        recordingMime = if (useOpus) "audio/opus" else "audio/mp4"
        val ext = if (useOpus) "ogg" else "m4a"
        val outFile = File(context.cacheDir, "voice_tmp_${System.currentTimeMillis()}.$ext")
        recordingFile = outFile

        val rec = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            MediaRecorder(context)
        } else {
            @Suppress("DEPRECATION")
            MediaRecorder()
        }

        val ok = runCatching {
            rec.setAudioSource(MediaRecorder.AudioSource.MIC)
            if (useOpus) {
                rec.setOutputFormat(MediaRecorder.OutputFormat.OGG)
                rec.setAudioEncoder(MediaRecorder.AudioEncoder.OPUS)
            } else {
                rec.setOutputFormat(MediaRecorder.OutputFormat.MPEG_4)
                rec.setAudioEncoder(MediaRecorder.AudioEncoder.AAC)
            }
            rec.setAudioChannels(1)
            rec.setAudioSamplingRate(16_000)
            rec.setAudioEncodingBitRate(VOICE_BITRATE_BPS)
            rec.setMaxDuration(MAX_DURATION_MS)
            rec.setOutputFile(outFile.absolutePath)
            rec.prepare()
            rec.start()
            true
        }.getOrElse {
            runCatching { rec.release() }
            outFile.delete()
            false
        }

        if (!ok) {
            recorder = null
            recordingFile = null
            return false
        }

        recorder = rec
        startedAtMs = System.currentTimeMillis()
        _recordingElapsedMs.value = 0
        _isRecording.value = true

        timerJob?.cancel()
        timerJob = scope.launch {
            while (isActive && _isRecording.value) {
                val elapsed = (System.currentTimeMillis() - startedAtMs).toInt()
                _recordingElapsedMs.value = elapsed.coerceIn(0, MAX_DURATION_MS)
                if (elapsed >= MAX_DURATION_MS) {
                    val clip = stopRecording()
                    onMaxDurationReached(clip)
                    break
                }
                delay(100L)
            }
        }
        return true
    }

    @Synchronized
    override fun stopRecording(): VoiceClipData? {
        timerJob?.cancel()
        timerJob = null
        val rec = recorder ?: return null
        recorder = null
        val file = recordingFile
        recordingFile = null
        val elapsed = (System.currentTimeMillis() - startedAtMs).toInt().coerceIn(200, MAX_DURATION_MS)
        _isRecording.value = false
        _recordingElapsedMs.value = 0

        val stoppedOk = runCatching {
            rec.stop()
            true
        }.getOrDefault(false)
        runCatching { rec.release() }

        if (!stoppedOk || file == null || !file.exists()) {
            file?.delete()
            return null
        }
        val bytes = runCatching { file.readBytes() }.getOrNull() ?: ByteArray(0)
        file.delete()
        if (bytes.isEmpty() || bytes.size > MAX_VOICE_BYTES) return null
        return VoiceClipData(bytes = bytes, mimeType = recordingMime, durationMs = elapsed)
    }

    @Synchronized
    override fun cancelRecording() {
        timerJob?.cancel()
        timerJob = null
        val rec = recorder
        recorder = null
        val file = recordingFile
        recordingFile = null
        _isRecording.value = false
        _recordingElapsedMs.value = 0
        runCatching { rec?.stop() }
        runCatching { rec?.release() }
        file?.delete()
    }

    @Synchronized
    override fun togglePlayback(msgId: String, filePath: String) {
        if (_playingMsgId.value == msgId) {
            stopPlayback()
            return
        }
        stopPlayback()
        val f = File(filePath)
        if (!f.exists() || f.length() <= 0L) return
        val mp = MediaPlayer()
        val started = runCatching {
            mp.setDataSource(f.absolutePath)
            mp.setOnCompletionListener { stopPlayback() }
            mp.setOnErrorListener { _, _, _ ->
                stopPlayback()
                true
            }
            mp.prepare()
            mp.start()
            true
        }.getOrDefault(false)
        if (started) {
            player = mp
            _playingMsgId.value = msgId
        } else {
            runCatching { mp.release() }
        }
    }

    @Synchronized
    override fun stopPlayback() {
        val mp = player
        player = null
        _playingMsgId.value = null
        if (mp != null) {
            runCatching { if (mp.isPlaying) mp.stop() }
            runCatching { mp.release() }
        }
    }

    companion object {
        const val VOICE_BITRATE_BPS = 16_000
        const val MAX_DURATION_MS = 5_000
        const val MAX_VOICE_BYTES = 20 * 1024
    }
}
