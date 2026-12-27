package com.mrgram.ui.screens

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material.icons.automirrored.filled.Send
import androidx.compose.material.icons.filled.Forum
import androidx.compose.material.icons.filled.Lock
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.FilledIconButton
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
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
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.local.entities.MessageEntity
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.components.DeliveryStatusBadge
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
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
) : ViewModel() {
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

    val myUid: StateFlow<String?> = identityRepository.observeIdentity()
        .map { it?.uid }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)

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
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun S8ConversationScreen(
    onBack: () -> Unit,
    onOpenTrace: (String) -> Unit,
    viewModel: S8ViewModel = hiltViewModel(),
) {
    val contact by viewModel.contact.collectAsState()
    val messages by viewModel.messages.collectAsState()
    val myUid by viewModel.myUid.collectAsState()
    val routeSubtitle by viewModel.routeSubtitle.collectAsState()
    val draft by viewModel.draft.collectAsState()
    val sendError by viewModel.sendError.collectAsState()
    val ext = MrGramTheme.colors
    val listState = rememberLazyListState()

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
                                    "Messages are sealed with XChaCha20-Poly1305 before entering BLE transport. Tap any bubble to inspect its route trace (S11)."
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
                        isOutbound = isOutbound,
                        showSenderLabel = viewModel.isChannelMode && !isOutbound,
                        onClick = { onOpenTrace(msg.msgId) },
                    )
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
                    modifier = Modifier.fillMaxWidth().padding(horizontal = 12.dp, vertical = 8.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    OutlinedTextField(
                        value = draft,
                        onValueChange = viewModel::onDraftChange,
                        placeholder = { Text(if (viewModel.isChannelMode) "Post to #${viewModel.channelTopic}…" else "Encrypted message…") },
                        modifier = Modifier.weight(1f),
                        maxLines = 4,
                        shape = RoundedCornerShape(20.dp),
                    )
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

@Composable
private fun MessageBubble(
    message: MessageEntity,
    isOutbound: Boolean,
    showSenderLabel: Boolean,
    onClick: () -> Unit,
) {
    val ext = MrGramTheme.colors
    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = if (isOutbound) Arrangement.End else Arrangement.Start,
    ) {
        Surface(
            color = if (isOutbound) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.surfaceVariant,
            shape = RoundedCornerShape(14.dp),
            modifier = Modifier.widthIn(max = 280.dp).clickable(onClick = onClick),
        ) {
            Column(modifier = Modifier.padding(horizontal = 12.dp, vertical = 8.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                if (showSenderLabel) {
                    Text(
                        text = message.senderId,
                        color = MaterialTheme.colorScheme.primary,
                        style = MaterialTheme.typography.labelSmall,
                        fontWeight = FontWeight.Bold,
                    )
                }
                Text(
                    text = message.bodyOrMediaRef,
                    color = if (isOutbound) MaterialTheme.colorScheme.onPrimary else MaterialTheme.colorScheme.onSurface,
                    style = MaterialTheme.typography.bodyMedium,
                )
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Text(
                        text = SimpleDateFormat("HH:mm", Locale.getDefault()).format(Date(message.timestamp * 1000L)),
                        color = if (isOutbound) MaterialTheme.colorScheme.onPrimary.copy(alpha = 0.78f) else ext.muted,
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
