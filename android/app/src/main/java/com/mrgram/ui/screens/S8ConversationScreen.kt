package com.mrgram.ui.screens

import android.Manifest
import android.content.ActivityNotFoundException
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.net.Uri
import android.provider.OpenableColumns
import androidx.core.content.FileProvider
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Image
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material.icons.automirrored.filled.OpenInNew
import androidx.compose.material.icons.automirrored.filled.Send
import androidx.compose.material.icons.filled.AttachFile
import androidx.compose.material.icons.filled.ContentCopy
import androidx.compose.material.icons.filled.Forum
import androidx.compose.material.icons.filled.Image
import androidx.compose.material.icons.filled.InsertDriveFile
import androidx.compose.material.icons.filled.LocationOn
import androidx.compose.material.icons.filled.Lock
import androidx.compose.material.icons.filled.Mic
import androidx.compose.material.icons.filled.PlayArrow
import androidx.compose.material.icons.filled.Share
import androidx.compose.material.icons.filled.Stop
import androidx.compose.material3.DropdownMenu
import androidx.compose.material3.DropdownMenuItem
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.FilledIconButton
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.produceState
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.core.content.ContextCompat
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.core.protocol.ChunkBitmap
import com.mrgram.core.protocol.LocationPinUtils
import com.mrgram.core.protocol.MediaKind
import com.mrgram.core.protocol.StructuredMediaCodec
import com.mrgram.daemon.DeviceTelemetryProvider
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.daemon.media.VoiceAudioController
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.local.entities.FileTransferEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.components.DeliveryStatusBadge
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.File
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import javax.inject.Inject

@HiltViewModel
class S8ViewModel @Inject constructor(
    savedStateHandle: SavedStateHandle,
    private val chatRepository: ChatRepository,
    private val channelRepository: ChannelRepository,
    identityRepository: IdentityRepository,
    meshRepository: MeshRepository,
    private val voiceAudioController: VoiceAudioController? = null,
    private val telemetryProvider: DeviceTelemetryProvider? = null,
) : ViewModel() {
    constructor(
        savedStateHandle: SavedStateHandle,
        chatRepository: ChatRepository,
        channelRepository: ChannelRepository,
        identityRepository: IdentityRepository,
        meshRepository: MeshRepository,
    ) : this(savedStateHandle, chatRepository, channelRepository, identityRepository, meshRepository, null, null)

    val chatId: String = checkNotNull(savedStateHandle["chatId"])
    val isChannelMode: Boolean = DirectMessageEngine.isChannelChatId(chatId)
    val channelTopic: String = DirectMessageEngine.topicFromChatId(chatId)

    val contact: StateFlow<ContactEntity?> = if (isChannelMode) {
        MutableStateFlow<ContactEntity?>(null).asStateFlow()
    } else {
        chatRepository.observeContact(chatId)
            .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)
    }

    val messages: StateFlow<List<MessageEntity>> = (if (isChannelMode) {
        channelRepository.observeMessages(channelTopic)
    } else {
        chatRepository.observeMessages(chatId)
    }).stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyList())

    val fileTransfersByMsgId: StateFlow<Map<String, FileTransferEntity>> =
        chatRepository.observeFileTransfersByMsgId()
            .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyMap())

    val myUid: StateFlow<String?> = identityRepository.observeIdentity()
        .map { it?.uid }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)

    val isRecordingVoice: StateFlow<Boolean> =
        voiceAudioController?.isRecording ?: MutableStateFlow(false).asStateFlow()

    val recordingElapsedMs: StateFlow<Int> =
        voiceAudioController?.recordingElapsedMs ?: MutableStateFlow(0).asStateFlow()

    val playingMsgId: StateFlow<String?> =
        voiceAudioController?.playingMsgId ?: MutableStateFlow<String?>(null).asStateFlow()

    private val _channelHopRadius = MutableStateFlow(2)

    val routeSubtitle: StateFlow<String> = kotlinx.coroutines.flow.combine(
        meshRepository.nearbyPeers,
        _channelHopRadius,
        meshRepository.cloudConnected,
        meshRepository.observeGateways(),
        meshRepository.observeDtnCount(),
    ) { peers, hops, cloud, gateways, dtnCount ->
        val nowSec = System.currentTimeMillis() / 1000L
        val bestGw = gateways.firstOrNull { it.expiresAt > nowSec }
        if (isChannelMode) {
            val hopText = if (hops == 1) "1 hop" else "$hops hops"
            if (peers.isNotEmpty()) "$hopText · ${peers.size} peers nearby" else "$hopText · Offline"
        } else {
            when {
                cloud -> "Online WSS"
                bestGw != null && peers.isNotEmpty() -> "Via Bridge ${bestGw.gwId} (${bestGw.hopCount}h)"
                peers.isNotEmpty() -> "BT Mesh (${peers.size} nearby)"
                dtnCount > 0 -> "Blackout DTN · Carrying $dtnCount"
                else -> "Queued Offline (DTN)"
            }
        }
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), "Queued Offline (DTN)")

    private val _draft = MutableStateFlow("")
    val draft: StateFlow<String> = _draft.asStateFlow()

    private val _sendError = MutableStateFlow<String?>(null)
    val sendError: StateFlow<String?> = _sendError.asStateFlow()

    init {
        markRead()
        if (isChannelMode) {
            viewModelScope.launch {
                channelRepository.getChannel(channelTopic)?.let { _channelHopRadius.value = it.hopRadius }
            }
        }
    }

    fun markRead() {
        viewModelScope.launch { chatRepository.markChatRead(chatId) }
    }

    fun onDraftChange(value: String) {
        _draft.value = value
        _sendError.value = null
    }

    fun sendMessage() {
        val text = _draft.value.trim()
        if (text.isEmpty()) return
        _draft.value = ""
        viewModelScope.launch {
            runCatching {
                if (isChannelMode) {
                    channelRepository.sendChannelMessage(channelTopic, text)
                } else {
                    chatRepository.sendDirectText(chatId, text)
                }
            }.onFailure { err ->
                _draft.value = text
                _sendError.value = err.message ?: "Failed to queue message"
            }
        }
    }

    fun sendLocationPin(fallbackLat: Double = 28.6139, fallbackLon: Double = 77.2090) {
        if (isChannelMode) {
            _sendError.value = "Attachments and location pins are 1-on-1 E2EE only"
            return
        }
        viewModelScope.launch {
            runCatching {
                val snap = telemetryProvider?.readSnapshot()
                val lat = snap?.latitude ?: fallbackLat
                val lon = snap?.longitude ?: fallbackLon
                val label = if (snap?.latitude != null) "GPS Location Pin" else "Last Known Pin"
                chatRepository.sendLocationPin(chatId, lat, lon, accuracyMeters = 12, label = label)
            }.onFailure { err ->
                _sendError.value = err.message ?: "Failed to send location pin"
            }
        }
    }

    fun sendAttachmentBytes(fileName: String, mimeType: String, rawBytes: ByteArray) {
        if (isChannelMode) {
            _sendError.value = "Attachments are 1-on-1 E2EE only"
            return
        }
        viewModelScope.launch {
            runCatching {
                chatRepository.sendAttachmentBytes(chatId, fileName, mimeType, rawBytes)
            }.onFailure { err ->
                _sendError.value = err.message ?: "Failed to attach file"
            }
        }
    }

    fun sendAttachmentUri(context: Context, uri: Uri, fallbackMime: String) {
        if (isChannelMode) {
            _sendError.value = "Attachments are 1-on-1 E2EE only"
            return
        }
        viewModelScope.launch {
            runCatching {
                val meta = withContext(Dispatchers.IO) {
                    val mime = context.contentResolver.getType(uri) ?: fallbackMime
                    var displayName = "attachment.bin"
                    context.contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { c ->
                        if (c.moveToFirst()) {
                            val idx = c.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                            if (idx >= 0) displayName = c.getString(idx) ?: displayName
                        }
                    }
                    displayName to mime
                }
                chatRepository.sendAttachmentStream(
                    contactId = chatId,
                    fileName = meta.first,
                    mimeType = meta.second,
                    openStream = { context.contentResolver.openInputStream(uri) },
                )
            }.onFailure { err ->
                _sendError.value = err.message ?: "Unable to read attachment"
            }
        }
    }

    fun toggleVoiceRecording() {
        val controller = voiceAudioController ?: return
        if (controller.isRecording.value) {
            viewModelScope.launch {
                val clip = controller.stopRecordingAsync() ?: return@launch
                runCatching {
                    chatRepository.sendVoiceNote(chatId, clip.mimeType, clip.durationMs, clip.bytes)
                }.onFailure { err ->
                    _sendError.value = err.message ?: "Failed to send voice note"
                }
            }
        } else {
            val started = controller.startRecording { maxClip ->
                if (maxClip != null) {
                    viewModelScope.launch {
                        runCatching {
                            chatRepository.sendVoiceNote(chatId, maxClip.mimeType, maxClip.durationMs, maxClip.bytes)
                        }
                    }
                }
            }
            if (!started) {
                _sendError.value = "Microphone unavailable or busy"
            }
        }
    }

    fun sendVoiceClipBytes(mimeType: String, durationMs: Int, audioBytes: ByteArray) {
        if (isChannelMode) return
        viewModelScope.launch {
            runCatching {
                chatRepository.sendVoiceNote(chatId, mimeType, durationMs, audioBytes)
            }.onFailure { err ->
                _sendError.value = err.message ?: "Failed to queue voice clip"
            }
        }
    }

    fun toggleVoicePlayback(msgId: String, filePath: String) {
        voiceAudioController?.togglePlayback(msgId, filePath)
    }

    fun resumeFileTransfer(msgId: String) {
        chatRepository.requestFileResume(msgId)
    }

    override fun onCleared() {
        super.onCleared()
        voiceAudioController?.cancelRecording()
        voiceAudioController?.stopPlayback()
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun S8ConversationScreen(
    onBack: () -> Unit,
    onOpenTrace: (String) -> Unit,
    viewModel: S8ViewModel = hiltViewModel(),
) {
    val context = LocalContext.current
    val contact by viewModel.contact.collectAsState()
    val messages by viewModel.messages.collectAsState()
    val transfersByMsg by viewModel.fileTransfersByMsgId.collectAsState()
    val myUid by viewModel.myUid.collectAsState()
    val routeSubtitle by viewModel.routeSubtitle.collectAsState()
    val draft by viewModel.draft.collectAsState()
    val sendError by viewModel.sendError.collectAsState()
    val isRecording by viewModel.isRecordingVoice.collectAsState()
    val elapsedMs by viewModel.recordingElapsedMs.collectAsState()
    val playingMsgId by viewModel.playingMsgId.collectAsState()
    val ext = MrGramTheme.colors
    val listState = rememberLazyListState()
    var showAttachMenu by remember { mutableStateOf(false) }

    val imagePicker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        if (uri != null) viewModel.sendAttachmentUri(context, uri, "image/jpeg")
    }
    val filePicker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        if (uri != null) viewModel.sendAttachmentUri(context, uri, "application/octet-stream")
    }
    val micPermLauncher = rememberLauncherForActivityResult(ActivityResultContracts.RequestPermission()) { granted ->
        if (granted) viewModel.toggleVoiceRecording()
    }

    LaunchedEffect(messages.size) {
        if (messages.isNotEmpty()) {
            listState.animateScrollToItem(messages.lastIndex)
            viewModel.markRead()
        }
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = {
                    Column {
                        Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                            Text(
                                text = if (viewModel.isChannelMode) "#${viewModel.channelTopic}" else (contact?.displayName ?: "Encrypted Chat"),
                                style = MaterialTheme.typography.titleMedium,
                                fontWeight = FontWeight.Bold,
                            )
                            Surface(
                                color = if (viewModel.isChannelMode) ext.primarySoft else ext.successSoft,
                                shape = RoundedCornerShape(999.dp),
                            ) {
                                Row(modifier = Modifier.padding(horizontal = 6.dp, vertical = 2.dp), verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(3.dp)) {
                                    Icon(
                                        if (viewModel.isChannelMode) Icons.Default.Forum else Icons.Default.Lock,
                                        contentDescription = null,
                                        modifier = Modifier.size(11.dp),
                                        tint = if (viewModel.isChannelMode) MaterialTheme.colorScheme.primary else ext.success,
                                    )
                                    Text(
                                        if (viewModel.isChannelMode) "PoW" else "E2EE",
                                        style = MaterialTheme.typography.labelSmall,
                                        color = if (viewModel.isChannelMode) MaterialTheme.colorScheme.primary else ext.success,
                                        fontWeight = FontWeight.Bold,
                                    )
                                }
                            }
                        }
                        Text(routeSubtitle, style = MaterialTheme.typography.labelSmall, color = ext.muted)
                    }
                },
                navigationIcon = {
                    IconButton(onClick = onBack) {
                        Icon(Icons.AutoMirrored.Filled.ArrowBack, contentDescription = "Back")
                    }
                },
            )
        }
    ) { padding ->
        Column(modifier = Modifier.fillMaxSize().padding(padding)) {
            LazyColumn(
                state = listState,
                modifier = Modifier.weight(1f).fillMaxWidth().padding(horizontal = 12.dp, vertical = 8.dp),
                verticalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                if (messages.isEmpty()) {
                    item {
                        Surface(color = ext.primarySoft, shape = RoundedCornerShape(12.dp), modifier = Modifier.fillMaxWidth().padding(vertical = 8.dp)) {
                            Text(
                                text = if (viewModel.isChannelMode) {
                                    "Serverless Crowd Channel #${viewModel.channelTopic}. Messages carry a Hashcash PoW stamp and hop locally."
                                } else {
                                    "Messages, photos, files, 5s Opus voice notes, and pins are sealed with XChaCha20-Poly1305 before routing. Tap any bubble for S11 Trace."
                                },
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.primary,
                                modifier = Modifier.padding(12.dp),
                            )
                        }
                    }
                }
                items(messages, key = { it.msgId }) { msg ->
                    val isOutbound = myUid != null && msg.senderId == myUid
                    MessageBubble(
                        message = msg,
                        transfer = transfersByMsg[msg.msgId],
                        isPlayingVoice = playingMsgId == msg.msgId,
                        isOutbound = isOutbound,
                        showSenderLabel = viewModel.isChannelMode && !isOutbound,
                        onToggleVoice = { path -> viewModel.toggleVoicePlayback(msg.msgId, path) },
                        onFetchOrResume = { viewModel.resumeFileTransfer(msg.msgId) },
                        onClick = { onOpenTrace(msg.msgId) },
                    )
                }
            }

            if (isRecording) {
                Surface(color = ext.dangerSoft, modifier = Modifier.fillMaxWidth()) {
                    Row(
                        modifier = Modifier.fillMaxWidth().padding(horizontal = 14.dp, vertical = 6.dp),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Text(
                            text = String.format(Locale.US, "Recording 16 kbps Opus… %.1fs / 5.0s", elapsedMs / 1000f),
                            color = ext.danger,
                            style = MaterialTheme.typography.labelMedium,
                            fontWeight = FontWeight.Bold,
                        )
                        Text("Tap Stop to send", color = ext.danger, style = MaterialTheme.typography.labelSmall)
                    }
                }
            }

            sendError?.let {
                Text(it, color = ext.danger, style = MaterialTheme.typography.bodySmall, modifier = Modifier.padding(horizontal = 12.dp))
            }

            Surface(
                tonalElevation = 2.dp,
                border = BorderStroke(1.dp, ext.cardBorder),
                modifier = Modifier.fillMaxWidth(),
            ) {
                Row(
                    modifier = Modifier.fillMaxWidth().padding(horizontal = 8.dp, vertical = 8.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                ) {
                    if (!viewModel.isChannelMode) {
                        Box {
                            IconButton(onClick = { showAttachMenu = true }) {
                                Icon(Icons.Default.AttachFile, contentDescription = "Attach Photo, File, or Location")
                            }
                            DropdownMenu(expanded = showAttachMenu, onDismissRequest = { showAttachMenu = false }) {
                                DropdownMenuItem(
                                    text = { Text("Photo (WebP Preview + Wi-Fi Direct)") },
                                    leadingIcon = { Icon(Icons.Default.Image, contentDescription = null) },
                                    onClick = {
                                        showAttachMenu = false
                                        imagePicker.launch(arrayOf("image/*"))
                                    },
                                )
                                DropdownMenuItem(
                                    text = { Text("File / Document (SHA-256 Chunks)") },
                                    leadingIcon = { Icon(Icons.Default.InsertDriveFile, contentDescription = null) },
                                    onClick = {
                                        showAttachMenu = false
                                        filePicker.launch(arrayOf("*/*"))
                                    },
                                )
                                DropdownMenuItem(
                                    text = { Text("GPS Location Pin (~100 B)") },
                                    leadingIcon = { Icon(Icons.Default.LocationOn, contentDescription = null) },
                                    onClick = {
                                        showAttachMenu = false
                                        viewModel.sendLocationPin()
                                    },
                                )
                            }
                        }
                    }

                    OutlinedTextField(
                        value = draft,
                        onValueChange = viewModel::onDraftChange,
                        placeholder = { Text(if (viewModel.isChannelMode) "Post to #${viewModel.channelTopic}…" else "Encrypted message…") },
                        modifier = Modifier.weight(1f),
                        maxLines = 4,
                        shape = RoundedCornerShape(20.dp),
                    )

                    if (!viewModel.isChannelMode && draft.trim().isEmpty()) {
                        FilledIconButton(
                            onClick = {
                                val granted = ContextCompat.checkSelfPermission(context, Manifest.permission.RECORD_AUDIO) == PackageManager.PERMISSION_GRANTED
                                if (granted) {
                                    viewModel.toggleVoiceRecording()
                                } else {
                                    micPermLauncher.launch(Manifest.permission.RECORD_AUDIO)
                                }
                            },
                        ) {
                            Icon(
                                if (isRecording) Icons.Default.Stop else Icons.Default.Mic,
                                contentDescription = if (isRecording) "Stop & Send Voice" else "Record 5s Voice Note",
                            )
                        }
                    } else {
                        FilledIconButton(
                            onClick = viewModel::sendMessage,
                            enabled = draft.trim().isNotEmpty(),
                        ) {
                            Icon(Icons.AutoMirrored.Filled.Send, contentDescription = "Send")
                        }
                    }
                }
            }
        }
    }
}

@Composable
private fun MessageBubble(
    message: MessageEntity,
    transfer: FileTransferEntity?,
    isPlayingVoice: Boolean,
    isOutbound: Boolean,
    showSenderLabel: Boolean,
    onToggleVoice: (String) -> Unit,
    onFetchOrResume: () -> Unit,
    onClick: () -> Unit,
) {
    val ext = MrGramTheme.colors
    val kind = MediaKind.fromString(message.mediaType)
    val fgColor = if (isOutbound) MaterialTheme.colorScheme.onPrimary else MaterialTheme.colorScheme.onSurface
    val subColor = if (isOutbound) MaterialTheme.colorScheme.onPrimary.copy(alpha = 0.8f) else ext.muted

    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = if (isOutbound) Arrangement.End else Arrangement.Start,
    ) {
        Surface(
            color = if (isOutbound) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.surfaceVariant,
            shape = RoundedCornerShape(14.dp),
            modifier = Modifier.widthIn(max = 290.dp).clickable(onClick = onClick),
        ) {
            Column(modifier = Modifier.padding(horizontal = 12.dp, vertical = 8.dp), verticalArrangement = Arrangement.spacedBy(6.dp)) {
                if (showSenderLabel) {
                    Text(
                        text = message.senderId,
                        color = MaterialTheme.colorScheme.primary,
                        style = MaterialTheme.typography.labelSmall,
                        fontWeight = FontWeight.Bold,
                    )
                }

                when (kind) {
                    MediaKind.IMAGE, MediaKind.FILE -> {
                        val fileMeta = remember(message.bodyOrMediaRef) {
                            StructuredMediaCodec.decodeLocalFileOrNull(message.bodyOrMediaRef)
                        }
                        if (fileMeta != null && fileMeta.thumbnailPath.isNotBlank()) {
                            val bmp by produceState<Bitmap?>(initialValue = null, key1 = fileMeta.thumbnailPath) {
                                value = withContext(Dispatchers.IO) {
                                    runCatching { BitmapFactory.decodeFile(fileMeta.thumbnailPath) }.getOrNull()
                                }
                            }
                            bmp?.let { bitmap ->
                                Image(
                                    bitmap = bitmap.asImageBitmap(),
                                    contentDescription = fileMeta.fileName,
                                    contentScale = ContentScale.Crop,
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .height(140.dp)
                                        .clip(RoundedCornerShape(10.dp)),
                                )
                            }
                        }
                        Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                            Icon(
                                if (kind == MediaKind.IMAGE) Icons.Default.Image else Icons.Default.InsertDriveFile,
                                contentDescription = null,
                                tint = fgColor,
                                modifier = Modifier.size(18.dp),
                            )
                            Text(
                                text = fileMeta?.fileName ?: "Encrypted File",
                                color = fgColor,
                                style = MaterialTheme.typography.bodyMedium,
                                fontWeight = FontWeight.SemiBold,
                            )
                        }
                        if (transfer != null) {
                            val total = transfer.totalChunks.coerceAtLeast(1)
                            val received = ChunkBitmap.receivedCount(transfer.receivedBitmap, total)
                            val pct = ((received * 100f) / total).toInt().coerceIn(0, 100)
                            LinearProgressIndicator(
                                progress = { (received.toFloat() / total.toFloat()).coerceIn(0f, 1f) },
                                modifier = Modifier.fillMaxWidth().height(5.dp),
                            )
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween,
                                verticalAlignment = Alignment.CenterVertically,
                            ) {
                                Text(
                                    text = if (transfer.state == "COMPLETED") {
                                        "100% SHA-256 Verified"
                                    } else {
                                        "$received/$total chunks ($pct%) · ${transfer.state}"
                                    },
                                    color = subColor,
                                    style = MaterialTheme.typography.labelSmall,
                                )
                                if (transfer.state != "COMPLETED" && !isOutbound) {
                                    Text(
                                        text = "Fetch Wi-Fi Direct",
                                        color = if (isOutbound) fgColor else MaterialTheme.colorScheme.primary,
                                        style = MaterialTheme.typography.labelSmall,
                                        fontWeight = FontWeight.Bold,
                                        modifier = Modifier.clickable(onClick = onFetchOrResume),
                                    )
                                }
                            }
                        }
                        val context = LocalContext.current
                        val localPath = fileMeta?.fullFilePath?.takeIf { it.isNotBlank() }
                            ?: transfer?.takeIf { it.state == "COMPLETED" }?.filePath?.takeIf { it.isNotBlank() }
                        val localFile = remember(localPath) { localPath?.let { File(it) }?.takeIf { it.exists() && it.isFile } }
                        var fileHint by remember(message.msgId) { mutableStateOf<String?>(null) }
                        if (localFile != null && (transfer == null || transfer.state == "COMPLETED")) {
                            val chipBg = if (isOutbound) {
                                MaterialTheme.colorScheme.onPrimary.copy(alpha = 0.16f)
                            } else {
                                MaterialTheme.colorScheme.surface.copy(alpha = 0.72f)
                            }
                            Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                                Surface(
                                    color = chipBg,
                                    shape = RoundedCornerShape(8.dp),
                                    modifier = Modifier.clickable {
                                        runCatching {
                                            val uri = FileProvider.getUriForFile(
                                                context,
                                                "${context.packageName}.fileprovider",
                                                localFile,
                                            )
                                            val viewIntent = Intent(Intent.ACTION_VIEW).apply {
                                                setDataAndType(uri, fileMeta?.mimeType ?: "*/*")
                                                addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                                                if (context !is android.app.Activity) {
                                                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                                                }
                                            }
                                            context.startActivity(viewIntent)
                                        }.onFailure {
                                            fileHint = "No app installed to open this file"
                                        }
                                    },
                                ) {
                                    Row(
                                        modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                                        verticalAlignment = Alignment.CenterVertically,
                                        horizontalArrangement = Arrangement.spacedBy(4.dp),
                                    ) {
                                        Icon(Icons.AutoMirrored.Filled.OpenInNew, contentDescription = null, tint = fgColor, modifier = Modifier.size(13.dp))
                                        Text("Open", color = fgColor, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.SemiBold)
                                    }
                                }
                                Surface(
                                    color = chipBg,
                                    shape = RoundedCornerShape(8.dp),
                                    modifier = Modifier.clickable {
                                        runCatching {
                                            val uri = FileProvider.getUriForFile(
                                                context,
                                                "${context.packageName}.fileprovider",
                                                localFile,
                                            )
                                            val shareIntent = Intent(Intent.ACTION_SEND).apply {
                                                type = fileMeta?.mimeType ?: "*/*"
                                                putExtra(Intent.EXTRA_STREAM, uri)
                                                addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                                            }
                                            val chooser = Intent.createChooser(shareIntent, fileMeta?.fileName ?: "Share file").apply {
                                                if (context !is android.app.Activity) {
                                                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                                                }
                                            }
                                            context.startActivity(chooser)
                                        }.onFailure {
                                            fileHint = "Unable to share file"
                                        }
                                    },
                                ) {
                                    Row(
                                        modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                                        verticalAlignment = Alignment.CenterVertically,
                                        horizontalArrangement = Arrangement.spacedBy(4.dp),
                                    ) {
                                        Icon(Icons.Default.Share, contentDescription = null, tint = fgColor, modifier = Modifier.size(13.dp))
                                        Text("Share", color = fgColor, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.SemiBold)
                                    }
                                }
                            }
                            fileHint?.let { hint ->
                                Text(hint, color = subColor, style = MaterialTheme.typography.labelSmall)
                            }
                        }
                    }

                    MediaKind.VOICE -> {
                        val voiceMeta = remember(message.bodyOrMediaRef) {
                            StructuredMediaCodec.decodeLocalVoiceOrNull(message.bodyOrMediaRef)
                        }
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(8.dp),
                        ) {
                            Surface(
                                onClick = { voiceMeta?.localFilePath?.let { onToggleVoice(it) } },
                                color = if (isOutbound) MaterialTheme.colorScheme.onPrimary.copy(alpha = 0.2f) else ext.primarySoft,
                                shape = RoundedCornerShape(999.dp),
                            ) {
                                Icon(
                                    if (isPlayingVoice) Icons.Default.Stop else Icons.Default.PlayArrow,
                                    contentDescription = "Play Voice Note",
                                    tint = fgColor,
                                    modifier = Modifier.padding(6.dp).size(18.dp),
                                )
                            }
                            Column {
                                Text(
                                    text = String.format(Locale.US, "Voice Note (%.1fs)", (voiceMeta?.durationMs ?: 1000) / 1000f),
                                    color = fgColor,
                                    style = MaterialTheme.typography.bodyMedium,
                                    fontWeight = FontWeight.SemiBold,
                                )
                                Text(
                                    text = if (isPlayingVoice) "Playing…" else "${voiceMeta?.mimeType ?: "audio/opus"} · 16 kbps",
                                    color = subColor,
                                    style = MaterialTheme.typography.labelSmall,
                                )
                            }
                        }
                    }

                    MediaKind.LOCATION -> {
                        val context = LocalContext.current
                        val loc = remember(message.bodyOrMediaRef) {
                            StructuredMediaCodec.decodeLocationOrNull(message.bodyOrMediaRef)
                        }
                        var actionHint by remember(message.msgId) { mutableStateOf<String?>(null) }
                        LaunchedEffect(actionHint) {
                            if (actionHint != null) {
                                delay(2_500L)
                                actionHint = null
                            }
                        }
                        Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                            Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                                Icon(Icons.Default.LocationOn, contentDescription = null, tint = fgColor, modifier = Modifier.size(18.dp))
                                Column {
                                    Text(
                                        text = loc?.label?.ifBlank { "Location Pin" } ?: "Location Pin",
                                        color = fgColor,
                                        style = MaterialTheme.typography.bodyMedium,
                                        fontWeight = FontWeight.SemiBold,
                                    )
                                    if (loc != null) {
                                        Text(
                                            text = String.format(Locale.US, "%.5f, %.5f (±%dm)", loc.latitude, loc.longitude, loc.accuracyMeters),
                                            color = subColor,
                                            style = MaterialTheme.typography.labelSmall,
                                            fontFamily = FontFamily.Monospace,
                                        )
                                    }
                                }
                            }
                            if (loc != null && LocationPinUtils.isValidCoordinate(loc.latitude, loc.longitude)) {
                                val chipBg = if (isOutbound) {
                                    MaterialTheme.colorScheme.onPrimary.copy(alpha = 0.16f)
                                } else {
                                    MaterialTheme.colorScheme.surface.copy(alpha = 0.72f)
                                }
                                Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                                    Surface(
                                        color = chipBg,
                                        shape = RoundedCornerShape(8.dp),
                                        modifier = Modifier.clickable {
                                            val uriString = LocationPinUtils.buildGeoUriOrNull(
                                                latitude = loc.latitude,
                                                longitude = loc.longitude,
                                                label = loc.label,
                                            )
                                            if (uriString == null) {
                                                actionHint = "Invalid coordinates"
                                                return@clickable
                                            }
                                            val mapIntent = Intent(Intent.ACTION_VIEW, Uri.parse(uriString)).apply {
                                                if (context !is android.app.Activity) {
                                                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                                                }
                                            }
                                            try {
                                                context.startActivity(mapIntent)
                                                actionHint = null
                                            } catch (_: ActivityNotFoundException) {
                                                actionHint = "No offline map app installed"
                                            }
                                        },
                                    ) {
                                        Row(
                                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                                            verticalAlignment = Alignment.CenterVertically,
                                            horizontalArrangement = Arrangement.spacedBy(4.dp),
                                        ) {
                                            Icon(Icons.AutoMirrored.Filled.OpenInNew, contentDescription = null, tint = fgColor, modifier = Modifier.size(13.dp))
                                            Text("Open Map", color = fgColor, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.SemiBold)
                                        }
                                    }
                                    Surface(
                                        color = chipBg,
                                        shape = RoundedCornerShape(8.dp),
                                        modifier = Modifier.clickable {
                                            val coords = LocationPinUtils.formatShareCoordinates(loc.latitude, loc.longitude)
                                            val cb = context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager
                                            if (cb != null) {
                                                cb.setPrimaryClip(ClipData.newPlainText("MrGram Location", coords))
                                                actionHint = "Copied $coords"
                                            } else {
                                                actionHint = "Clipboard unavailable"
                                            }
                                        },
                                    ) {
                                        Row(
                                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                                            verticalAlignment = Alignment.CenterVertically,
                                            horizontalArrangement = Arrangement.spacedBy(4.dp),
                                        ) {
                                            Icon(Icons.Default.ContentCopy, contentDescription = null, tint = fgColor, modifier = Modifier.size(13.dp))
                                            Text("Copy", color = fgColor, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.SemiBold)
                                        }
                                    }
                                }
                                actionHint?.let { hint ->
                                    Text(hint, color = subColor, style = MaterialTheme.typography.labelSmall)
                                }
                            }
                        }
                    }

                    MediaKind.TEXT -> {
                        Text(
                            text = message.bodyOrMediaRef,
                            color = fgColor,
                            style = MaterialTheme.typography.bodyMedium,
                        )
                    }
                }

                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Text(
                        text = SimpleDateFormat("HH:mm", Locale.getDefault()).format(Date(message.timestamp * 1000L)),
                        color = subColor,
                        style = MaterialTheme.typography.labelSmall,
                    )
                    if (isOutbound) {
                        Surface(color = MaterialTheme.colorScheme.surface.copy(alpha = 0.92f), shape = RoundedCornerShape(6.dp)) {
                            DeliveryStatusBadge(
                                statusName = message.status,
                                isOutbound = true,
                                modifier = Modifier.padding(horizontal = 5.dp, vertical = 1.dp),
                            )
                        }
                    }
                }
            }
        }
    }
}
