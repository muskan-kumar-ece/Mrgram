package com.mrgram.ui.screens

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material.icons.filled.Check
import androidx.compose.material.icons.filled.Refresh
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.core.protocol.InputSanitizer
import com.mrgram.data.local.dao.FileTransferDao
import com.mrgram.data.local.entities.FileTransferEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.ui.components.DeliveryStatusBadge
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import org.json.JSONArray
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import javax.inject.Inject

data class RouteTraceStep(
    val stage: DeliveryStatus,
    val atSec: Long,
    val note: String,
)

sealed interface S11UiState {
    data object Loading : S11UiState
    data object NotFound : S11UiState
    data class Ready(val message: MessageEntity) : S11UiState
}

@HiltViewModel
class S11ViewModel @Inject constructor(
    savedStateHandle: SavedStateHandle,
    private val chatRepository: ChatRepository,
    fileTransferDao: FileTransferDao,
    identityRepository: IdentityRepository,
    meshRepository: com.mrgram.data.repo.MeshRepository?,
) : ViewModel() {
    constructor(
        savedStateHandle: SavedStateHandle,
        chatRepository: ChatRepository,
        fileTransferDao: FileTransferDao,
        identityRepository: IdentityRepository,
    ) : this(savedStateHandle, chatRepository, fileTransferDao, identityRepository, null)

    val msgId: String = checkNotNull(savedStateHandle["msgId"])

    private val observedMessage = chatRepository.observeMessage(msgId)

    val uiState: StateFlow<S11UiState> = observedMessage
        .map { if (it == null) S11UiState.NotFound else S11UiState.Ready(it) }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), S11UiState.Loading)

    val message: StateFlow<MessageEntity?> = observedMessage
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)

    val fileTransfer: StateFlow<FileTransferEntity?> = fileTransferDao.observeByMsgId(msgId)
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)

    val dtnCopiesLeft: StateFlow<Int?> = (meshRepository?.observeDtnCopiesLeft(msgId) ?: kotlinx.coroutines.flow.flowOf(null))
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)

    private val myUidFlow = identityRepository.observeIdentity().map { it?.uid }

    val isOutbound: StateFlow<Boolean> = combine(message, myUidFlow) { msg, myUid ->
        msg != null && !msg.isChannel && myUid != null && msg.senderId == myUid
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), false)

    val timeline: StateFlow<List<RouteTraceStep>> = message.map { msg ->
        if (msg == null) emptyList() else parseTrace(msg.routeTrace, msg.status, msg.timestamp)
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyList())

    val canRetry: StateFlow<Boolean> = combine(message, isOutbound) { msg, outbound ->
        outbound && msg != null && !msg.isChannel &&
            DeliveryStatus.fromNameOrDefault(msg.status) != DeliveryStatus.DELIVERED
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), false)

    private val _retrying = MutableStateFlow(false)
    val retrying: StateFlow<Boolean> = _retrying.asStateFlow()

    private val _retryNotice = MutableStateFlow<String?>(null)
    val retryNotice: StateFlow<String?> = _retryNotice.asStateFlow()

    private val _airGapQrUri = MutableStateFlow<String?>(null)
    val airGapQrUri: StateFlow<String?> = _airGapQrUri.asStateFlow()

    private val _airGapQrError = MutableStateFlow<String?>(null)
    val airGapQrError: StateFlow<String?> = _airGapQrError.asStateFlow()

    fun generateAirGapQr() {
        _airGapQrError.value = null
        viewModelScope.launch {
            chatRepository.exportAirGapQrUri(msgId)
                .onSuccess { uri -> _airGapQrUri.value = uri }
                .onFailure { err -> _airGapQrError.value = err.message ?: "Unable to export Air-Gap QR" }
        }
    }

    fun dismissAirGapQr() {
        _airGapQrUri.value = null
    }

    fun retryDelivery() {
        if (_retrying.value) return
        _retrying.value = true
        _retryNotice.value = null
        viewModelScope.launch {
            val res = chatRepository.retryMessage(msgId)
            _retryNotice.value = if (res.isSuccess) {
                "Re-queued outbound packet for mesh/cloud delivery"
            } else {
                res.exceptionOrNull()?.message ?: "Unable to retry message"
            }
            _retrying.value = false
        }
    }

    fun resumeTransfer() {
        _retryNotice.value = null
        chatRepository.requestFileResume(msgId)
        _retryNotice.value = "Requested Wi-Fi Direct / BLE chunk resume for missing bitmap ranges"
    }

    companion object {
        fun parseTrace(rawJson: String, fallbackStatusName: String, fallbackTsSec: Long): List<RouteTraceStep> {
            val parsed = runCatching {
                val arr = JSONArray(rawJson)
                buildList {
                    for (i in 0 until arr.length()) {
                        val obj = arr.optJSONObject(i) ?: continue
                        val st = DeliveryStatus.fromNameOrDefault(obj.optString("stage", fallbackStatusName))
                        val at = obj.optLong("at", fallbackTsSec)
                        val note = InputSanitizer.sanitizeLabel(obj.optString("note", ""), 80)
                            .ifBlank { st.name }
                        add(RouteTraceStep(stage = st, atSec = at, note = note))
                    }
                }.sortedBy { it.atSec }
            }.getOrNull().orEmpty()

            if (parsed.isNotEmpty()) return parsed
            val fallbackStage = DeliveryStatus.fromNameOrDefault(fallbackStatusName)
            return listOf(RouteTraceStep(fallbackStage, fallbackTsSec, fallbackStage.name))
        }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun S11RouteTraceSheet(
    onBack: () -> Unit,
    viewModel: S11ViewModel = hiltViewModel(),
) {
    val uiState by viewModel.uiState.collectAsState()
    val transfer by viewModel.fileTransfer.collectAsState()
    val dtnCopiesLeft by viewModel.dtnCopiesLeft.collectAsState()
    val isOutbound by viewModel.isOutbound.collectAsState()
    val timeline by viewModel.timeline.collectAsState()
    val canRetry by viewModel.canRetry.collectAsState()
    val retrying by viewModel.retrying.collectAsState()
    val retryNotice by viewModel.retryNotice.collectAsState()
    val airGapQrUri by viewModel.airGapQrUri.collectAsState()
    val airGapQrError by viewModel.airGapQrError.collectAsState()
    val ext = MrGramTheme.colors

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("Route Trace & Transfer (S11)", fontWeight = FontWeight.Bold) },
                navigationIcon = {
                    IconButton(onClick = onBack) {
                        Icon(Icons.AutoMirrored.Filled.ArrowBack, contentDescription = "Back")
                    }
                },
            )
        }
    ) { padding ->
        val currentMsg = when (val state = uiState) {
            is S11UiState.Loading -> {
                Column(
                    modifier = Modifier.fillMaxSize().padding(padding).padding(16.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp),
                ) {
                    LinearProgressIndicator(modifier = Modifier.fillMaxWidth())
                    Text("Loading route trace…", style = MaterialTheme.typography.bodyMedium, color = ext.muted)
                }
                return@Scaffold
            }
            is S11UiState.NotFound -> {
                Column(
                    modifier = Modifier.fillMaxSize().padding(padding).padding(16.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Text("Message not found", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold)
                    Text("ID: ${viewModel.msgId}", style = MaterialTheme.typography.bodySmall, fontFamily = FontFamily.Monospace)
                }
                return@Scaffold
            }
            is S11UiState.Ready -> state.message
        }

        val currentStatus = DeliveryStatus.fromNameOrDefault(currentMsg.status)
        LazyColumn(
            modifier = Modifier.fillMaxSize().padding(padding).padding(horizontal = 16.dp, vertical = 12.dp),
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            item {
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    border = BorderStroke(1.dp, ext.cardBorder),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                ) {
                    Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            Text(
                                text = "Msg #${currentMsg.msgId.take(12)}…",
                                style = MaterialTheme.typography.labelLarge,
                                fontFamily = FontFamily.Monospace,
                                fontWeight = FontWeight.Bold,
                            )
                            DeliveryStatusBadge(statusName = currentMsg.status, isOutbound = isOutbound)
                        }
                        Text(
                            text = currentMsg.bodyOrMediaRef,
                            style = MaterialTheme.typography.bodyMedium,
                        )
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                        ) {
                            Text(
                                text = if (currentMsg.isChannel) "Channel Broadcast (PoW)" else if (isOutbound) "Outbound E2EE" else "Inbound E2EE",
                                style = MaterialTheme.typography.labelSmall,
                                color = ext.muted,
                            )
                            Surface(color = ext.primarySoft, shape = RoundedCornerShape(999.dp)) {
                                val copiesLabel = when {
                                    currentMsg.isChannel -> "copies_left: flood"
                                    dtnCopiesLeft != null -> "DTN copies_left: $dtnCopiesLeft"
                                    else -> "DTN budget: 3"
                                }
                                Text(
                                    text = copiesLabel,
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.primary,
                                    modifier = Modifier.padding(horizontal = 8.dp, vertical = 2.dp),
                                )
                            }
                        }
                    }
                }
            }

            item {
                FiveStageProgressCard(currentStatus = currentStatus)
            }

            item {
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    border = BorderStroke(1.dp, ext.cardBorder),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                ) {
                    Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                        Text("Chronological Hop Timeline", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                        if (timeline.isEmpty()) {
                            Text("No route trace entries logged yet.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
                        }
                    }
                }
            }

            itemsIndexed(timeline) { index, step ->
                val stepFmt = SimpleDateFormat("HH:mm:ss", Locale.getDefault()).format(Date(step.atSec * 1000L))
                Row(
                    modifier = Modifier.fillMaxWidth().padding(horizontal = 4.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                ) {
                    Box(
                        modifier = Modifier
                            .size(22.dp)
                            .background(
                                color = if (step.stage == DeliveryStatus.DELIVERED) ext.success else MaterialTheme.colorScheme.primary,
                                shape = CircleShape,
                            ),
                        contentAlignment = Alignment.Center,
                    ) {
                        Text(
                            text = "${index + 1}",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onPrimary,
                            fontWeight = FontWeight.Bold,
                        )
                    }
                    Column(modifier = Modifier.weight(1f)) {
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp), verticalAlignment = Alignment.CenterVertically) {
                            Text(step.stage.name, style = MaterialTheme.typography.labelMedium, fontWeight = FontWeight.Bold)
                            Text(stepFmt, style = MaterialTheme.typography.labelSmall, color = ext.muted, fontFamily = FontFamily.Monospace)
                        }
                        Text(step.note, style = MaterialTheme.typography.bodySmall)
                    }
                }
            }

            item {
                val ft = transfer
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    border = BorderStroke(1.dp, ext.cardBorder),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                ) {
                    Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            Text("File & Chunk Transfer", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                            if (ft != null) {
                                val (chipBg, chipFg, chipText) = when (ft.state) {
                                    "COMPLETED" -> Triple(ext.successSoft, ext.success, "SHA-256 Verified ✓")
                                    "FAILED_HASH" -> Triple(ext.dangerSoft, ext.danger, "Hash Mismatch")
                                    else -> Triple(ext.primarySoft, MaterialTheme.colorScheme.primary, ft.state)
                                }
                                Surface(color = chipBg, shape = RoundedCornerShape(999.dp)) {
                                    Text(
                                        chipText,
                                        color = chipFg,
                                        style = MaterialTheme.typography.labelSmall,
                                        fontWeight = FontWeight.Bold,
                                        modifier = Modifier.padding(horizontal = 8.dp, vertical = 2.dp),
                                    )
                                }
                            }
                        }
                        if (ft == null) {
                            Text(
                                text = "Compact CBOR packet (< 32 KB) — sent directly without Wi-Fi Direct chunking.",
                                style = MaterialTheme.typography.bodySmall,
                                color = ext.muted,
                            )
                        } else {
                            val receivedCount = com.mrgram.core.protocol.ChunkBitmap.receivedCount(ft.receivedBitmap, ft.totalChunks)
                            val total = ft.totalChunks.coerceAtLeast(1)
                            val frac = (receivedCount.toFloat() / total.toFloat()).coerceIn(0f, 1f)
                            val pct = (frac * 100f).toInt().coerceIn(0, 100)
                            Text(
                                "$receivedCount / $total chunks ($pct%) via Wi-Fi Direct · ${ft.chunkSize / 1024} KB/chunk",
                                style = MaterialTheme.typography.bodySmall,
                            )
                            LinearProgressIndicator(progress = { frac }, modifier = Modifier.fillMaxWidth().height(6.dp))
                            Text(
                                "SHA-256: ${ft.sha256Root.take(24)}…",
                                style = MaterialTheme.typography.labelSmall,
                                fontFamily = FontFamily.Monospace,
                                color = ext.muted,
                            )
                            if (ft.state != "COMPLETED") {
                                Button(
                                    onClick = viewModel::resumeTransfer,
                                    modifier = Modifier.fillMaxWidth(),
                                ) {
                                    Icon(Icons.Default.Refresh, contentDescription = null, modifier = Modifier.size(18.dp))
                                    Text("  Resume Transfer (${total - receivedCount} left)", fontWeight = FontWeight.Bold)
                                }
                            }
                        }
                    }
                }
            }

            if (canRetry) {
                item {
                    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        Button(
                            onClick = viewModel::retryDelivery,
                            enabled = !retrying,
                            modifier = Modifier.fillMaxWidth(),
                        ) {
                            Icon(Icons.Default.Refresh, contentDescription = null, modifier = Modifier.size(18.dp))
                            Text("  Retry Delivery Now", fontWeight = FontWeight.Bold)
                        }
                        val supportsAirGapQr = currentMsg.mediaType != com.mrgram.core.protocol.MediaKind.IMAGE.name &&
                            currentMsg.mediaType != com.mrgram.core.protocol.MediaKind.FILE.name
                        if (supportsAirGapQr) {
                            androidx.compose.material3.OutlinedButton(
                                onClick = viewModel::generateAirGapQr,
                                modifier = Modifier.fillMaxWidth(),
                            ) {
                                Text("Show Zero-RF Air-Gap QR Bundle", fontWeight = FontWeight.Bold)
                            }
                        }
                        retryNotice?.let {
                            Text(it, style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.primary)
                        }
                        airGapQrError?.let {
                            Text(it, style = MaterialTheme.typography.bodySmall, color = ext.danger)
                        }
                    }
                }
            }
        }
    }

    airGapQrUri?.let { uri ->
        val qrBitmap = androidx.compose.runtime.remember(uri) {
            runCatching { generateQrBitmap(uri, 560) }.getOrNull()
        }
        androidx.compose.material3.AlertDialog(
            onDismissRequest = viewModel::dismissAirGapQr,
            title = { Text("Zero-RF Air-Gap QR Bundle", fontWeight = FontWeight.Bold) },
            text = {
                Column(verticalArrangement = Arrangement.spacedBy(8.dp), horizontalAlignment = Alignment.CenterHorizontally) {
                    if (qrBitmap != null) {
                        androidx.compose.foundation.Image(
                            bitmap = qrBitmap.asImageBitmap(),
                            contentDescription = "Air-Gap Encrypted Packet QR",
                            modifier = Modifier.size(240.dp),
                        )
                    }
                    Text(
                        "Any MrGram phone can scan this on S9 (Scan QR) to carry this E2EE bundle out of a total RF blackout.",
                        style = MaterialTheme.typography.bodySmall,
                        color = ext.muted,
                    )
                }
            },
            confirmButton = {
                androidx.compose.material3.TextButton(onClick = viewModel::dismissAirGapQr) {
                    Text("Close")
                }
            },
        )
    }
}

@Composable
private fun FiveStageProgressCard(currentStatus: DeliveryStatus) {
    val ext = MrGramTheme.colors
    val stages = listOf(
        DeliveryStatus.QUEUED to "Queued",
        DeliveryStatus.RELAYED to "Relayed",
        DeliveryStatus.AT_BRIDGE to "Bridge",
        DeliveryStatus.AT_SERVER to "Server",
        DeliveryStatus.DELIVERED to "Delivered",
    )
    Card(
        modifier = Modifier.fillMaxWidth(),
        border = BorderStroke(1.dp, ext.cardBorder),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
    ) {
        Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
            Text("5-Stage Delivery Pipeline", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                stages.forEach { (stage, label) ->
                    val reached = currentStatus.stage >= stage.stage
                    Column(horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.spacedBy(4.dp)) {
                        Box(
                            modifier = Modifier
                                .size(24.dp)
                                .background(
                                    color = if (reached) {
                                        if (currentStatus == DeliveryStatus.DELIVERED) ext.success else MaterialTheme.colorScheme.primary
                                    } else {
                                        MaterialTheme.colorScheme.surfaceVariant
                                    },
                                    shape = CircleShape,
                                ),
                            contentAlignment = Alignment.Center,
                        ) {
                            if (reached) {
                                Icon(
                                    Icons.Default.Check,
                                    contentDescription = label,
                                    modifier = Modifier.size(14.dp),
                                    tint = MaterialTheme.colorScheme.onPrimary,
                                )
                            } else {
                                Text("${stage.stage + 1}", style = MaterialTheme.typography.labelSmall, color = ext.muted)
                            }
                        }
                        Text(
                            text = label,
                            style = MaterialTheme.typography.labelSmall,
                            color = if (reached) MaterialTheme.colorScheme.onSurface else ext.muted,
                            fontWeight = if (reached) FontWeight.Bold else FontWeight.Normal,
                        )
                    }
                }
            }
        }
    }
}
