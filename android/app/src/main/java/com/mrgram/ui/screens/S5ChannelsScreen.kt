package com.mrgram.ui.screens

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Close
import androidx.compose.material.icons.filled.Tag
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.FilterChip
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.daemon.DirectMessageEngine
import com.mrgram.data.repo.ChannelListItem
import com.mrgram.data.repo.ChannelRepository
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import javax.inject.Inject

@HiltViewModel
class S5ViewModel @Inject constructor(
    private val channelRepository: ChannelRepository,
) : ViewModel() {
    val channels: StateFlow<List<ChannelListItem>> = channelRepository.observeChannelsWithStats()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyList())

    private val _topicInput = MutableStateFlow("")
    val topicInput: StateFlow<String> = _topicInput.asStateFlow()

    private val _hopRadius = MutableStateFlow(2)
    val hopRadius: StateFlow<Int> = _hopRadius.asStateFlow()

    private val _error = MutableStateFlow<String?>(null)
    val error: StateFlow<String?> = _error.asStateFlow()

    fun onTopicChange(value: String) {
        _topicInput.value = value.take(36)
        _error.value = null
    }

    fun onHopRadiusSelected(hops: Int) {
        _hopRadius.value = hops.coerceIn(1, DirectMessageEngine.MAX_CHANNEL_HOPS)
    }

    fun joinOrCreate(onOpened: (String) -> Unit) {
        val raw = _topicInput.value
        val normalized = DirectMessageEngine.normalizeTopic(raw)
        if (normalized.isEmpty()) {
            _error.value = "Enter a valid channel name (e.g. main-stage)"
            return
        }
        val radius = _hopRadius.value
        viewModelScope.launch {
            runCatching {
                channelRepository.joinOrCreateChannel(normalized, radius)
            }.onSuccess { entity ->
                _topicInput.value = ""
                onOpened(DirectMessageEngine.channelChatId(entity.topic))
            }.onFailure { err ->
                _error.value = err.message ?: "Unable to join channel"
            }
        }
    }

    fun leaveChannel(topic: String) {
        viewModelScope.launch { channelRepository.leaveChannel(topic) }
    }
}

@Composable
fun S5ChannelsScreen(
    onOpenChannel: (String) -> Unit,
    viewModel: S5ViewModel = hiltViewModel(),
) {
    val channels by viewModel.channels.collectAsState()
    val topicInput by viewModel.topicInput.collectAsState()
    val hopRadius by viewModel.hopRadius.collectAsState()
    val error by viewModel.error.collectAsState()
    val ext = MrGramTheme.colors

    Column(
        modifier = Modifier.fillMaxSize().padding(horizontal = 16.dp, vertical = 8.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        Text("Crowd Channels", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)
        Text(
            "Serverless local #topic rooms scoped by hop radius. No QR scan or internet required.",
            style = MaterialTheme.typography.bodySmall,
            color = ext.muted,
        )

        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(14.dp),
        ) {
            Column(modifier = Modifier.padding(12.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    OutlinedTextField(
                        value = topicInput,
                        onValueChange = viewModel::onTopicChange,
                        leadingIcon = { Icon(Icons.Default.Tag, contentDescription = null) },
                        placeholder = { Text("main-stage") },
                        singleLine = true,
                        modifier = Modifier.weight(1f),
                    )
                    Button(
                        onClick = { viewModel.joinOrCreate(onOpenChannel) },
                        enabled = topicInput.trim().isNotEmpty(),
                    ) {
                        Text("Join")
                    }
                }

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                ) {
                    Text("Hop Radius:", style = MaterialTheme.typography.labelMedium, color = ext.muted)
                    (1..4).forEach { hops ->
                        FilterChip(
                            selected = hopRadius == hops,
                            onClick = { viewModel.onHopRadiusSelected(hops) },
                            label = { Text("$hops") },
                        )
                    }
                }

                error?.let {
                    Text(it, color = ext.danger, style = MaterialTheme.typography.bodySmall)
                }
            }
        }

        if (channels.isEmpty()) {
            Surface(color = ext.primarySoft, shape = RoundedCornerShape(12.dp), modifier = Modifier.fillMaxWidth()) {
                Text(
                    "Join a topic like #main-stage or #medical-tent above. Messages attach a Hashcash PoW stamp automatically.",
                    color = MaterialTheme.colorScheme.primary,
                    style = MaterialTheme.typography.bodySmall,
                    modifier = Modifier.padding(14.dp),
                )
            }
        } else {
            LazyColumn(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                items(channels, key = { it.topic }) { ch ->
                    Card(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clickable { onOpenChannel(DirectMessageEngine.channelChatId(ch.topic)) },
                        colors = CardDefaults.cardColors(containerColor = ext.card),
                        border = BorderStroke(1.dp, ext.cardBorder),
                        shape = RoundedCornerShape(12.dp),
                    ) {
                        Row(
                            modifier = Modifier.padding(12.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(10.dp),
                        ) {
                            Column(modifier = Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(3.dp)) {
                                Row(
                                    verticalAlignment = Alignment.CenterVertically,
                                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                                ) {
                                    Text("#${ch.topic}", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                                    Surface(color = ext.primarySoft, shape = RoundedCornerShape(6.dp)) {
                                        Text(
                                            "${ch.hopRadius} ${if (ch.hopRadius == 1) "hop" else "hops"}",
                                            color = MaterialTheme.colorScheme.primary,
                                            style = MaterialTheme.typography.labelSmall,
                                            modifier = Modifier.padding(horizontal = 6.dp, vertical = 2.dp),
                                        )
                                    }
                                    Text("${ch.messageCount} msgs", style = MaterialTheme.typography.labelSmall, color = ext.muted)
                                }
                                Text(
                                    text = ch.lastPreview ?: "Tap to post in #${ch.topic}",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = ext.muted,
                                    maxLines = 1,
                                    overflow = TextOverflow.Ellipsis,
                                )
                            }
                            IconButton(onClick = { viewModel.leaveChannel(ch.topic) }) {
                                Icon(Icons.Default.Close, contentDescription = "Leave #${ch.topic}")
                            }
                        }
                    }
                }
            }
        }
    }
}
