package com.mrgram.ui.screens

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Search
import androidx.compose.material.icons.filled.VerifiedUser
import androidx.compose.material.icons.filled.Warning
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.data.repo.ChatListItem
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.SosRepository
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.stateIn
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import javax.inject.Inject

@HiltViewModel
class S4ViewModel @Inject constructor(
    chatRepository: ChatRepository,
    sosRepository: SosRepository,
) : ViewModel() {
    private val _query = MutableStateFlow("")
    val query: StateFlow<String> = _query.asStateFlow()

    val unreadSosCount: StateFlow<Int> = sosRepository.observeUnreadIncomingCount()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), 0)

    val chats: StateFlow<List<ChatListItem>> = combine(
        chatRepository.observeChatListItems(),
        _query,
    ) { items, q ->
        val trimmed = q.trim().lowercase()
        if (trimmed.isEmpty()) items
        else items.filter {
            it.displayName.lowercase().contains(trimmed) ||
                it.lastMessagePreview.lowercase().contains(trimmed)
        }
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyList())

    fun onQueryChange(value: String) {
        _query.value = value
    }
}

@Composable
fun S4ChatsScreen(
    onOpenChat: (String) -> Unit,
    onOpenSos: () -> Unit = {},
    viewModel: S4ViewModel = hiltViewModel(),
) {
    val chats by viewModel.chats.collectAsState()
    val unreadSos by viewModel.unreadSosCount.collectAsState()
    val query by viewModel.query.collectAsState()
    val ext = MrGramTheme.colors

    Column(
        modifier = Modifier.fillMaxSize().padding(horizontal = 16.dp, vertical = 8.dp),
        verticalArrangement = Arrangement.spacedBy(10.dp),
    ) {
        Text("Chats", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)

        if (unreadSos > 0) {
            Surface(
                color = ext.dangerSoft,
                border = BorderStroke(1.dp, ext.danger.copy(alpha = 0.5f)),
                shape = RoundedCornerShape(12.dp),
                modifier = Modifier.fillMaxWidth().clickable(onClick = onOpenSos),
            ) {
                Row(
                    modifier = Modifier.padding(12.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                ) {
                    Icon(Icons.Default.Warning, contentDescription = null, tint = ext.danger)
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            "$unreadSos Nearby SOS ${if (unreadSos == 1) "Flare" else "Flares"} Active",
                            color = ext.danger,
                            style = MaterialTheme.typography.titleSmall,
                            fontWeight = FontWeight.Bold,
                        )
                        Text("Tap to view location, battery & hops in S10", style = MaterialTheme.typography.bodySmall, color = ext.danger)
                    }
                }
            }
        }

        OutlinedTextField(
            value = query,
            onValueChange = viewModel::onQueryChange,
            leadingIcon = { Icon(Icons.Default.Search, contentDescription = null) },
            placeholder = { Text("Search contacts or messages") },
            singleLine = true,
            shape = RoundedCornerShape(12.dp),
            modifier = Modifier.fillMaxWidth(),
        )

        if (chats.isEmpty()) {
            Surface(
                color = ext.primarySoft,
                shape = RoundedCornerShape(12.dp),
                modifier = Modifier.fillMaxWidth(),
            ) {
                Text(
                    text = if (query.isBlank()) {
                        "No contacts yet. Tap + to scan a friend's offline QR code (S9)."
                    } else {
                        "No chats matching \"$query\"."
                    },
                    color = MaterialTheme.colorScheme.primary,
                    style = MaterialTheme.typography.bodySmall,
                    modifier = Modifier.padding(14.dp),
                )
            }
        } else {
            LazyColumn(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                items(chats, key = { it.userId }) { item ->
                    ChatRowCard(item = item, onClick = { onOpenChat(item.userId) })
                }
            }
        }
    }
}

@Composable
private fun ChatRowCard(item: ChatListItem, onClick: () -> Unit) {
    val ext = MrGramTheme.colors
    Card(
        modifier = Modifier.fillMaxWidth().clickable(onClick = onClick),
        colors = CardDefaults.cardColors(containerColor = ext.card),
        border = BorderStroke(1.dp, ext.cardBorder),
        shape = RoundedCornerShape(14.dp),
    ) {
        Row(
            modifier = Modifier.padding(12.dp),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            Box(
                modifier = Modifier
                    .size(44.dp)
                    .clip(CircleShape)
                    .background(ext.primarySoft),
                contentAlignment = Alignment.Center,
            ) {
                Text(
                    text = item.displayName.take(1).uppercase(),
                    color = MaterialTheme.colorScheme.primary,
                    fontWeight = FontWeight.Bold,
                    style = MaterialTheme.typography.titleMedium,
                )
            }

            Column(modifier = Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(3.dp)) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                ) {
                    Text(
                        text = item.displayName,
                        style = MaterialTheme.typography.titleSmall,
                        fontWeight = FontWeight.Bold,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                    if (item.verifiedViaQr) {
                        Icon(
                            Icons.Default.VerifiedUser,
                            contentDescription = "QR Verified",
                            modifier = Modifier.size(15.dp),
                            tint = ext.success,
                        )
                    }
                }
                Text(
                    text = item.lastMessagePreview,
                    style = MaterialTheme.typography.bodySmall,
                    color = ext.muted,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                )
                Surface(
                    color = ext.primarySoft,
                    border = BorderStroke(1.dp, ext.cardBorder),
                    shape = RoundedCornerShape(6.dp),
                ) {
                    Text(
                        text = item.reachabilityLabel,
                        color = if (item.isDirectlyReachable) MaterialTheme.colorScheme.onSurface else ext.muted,
                        style = MaterialTheme.typography.labelSmall,
                        fontWeight = FontWeight.Medium,
                        modifier = Modifier.padding(horizontal = 6.dp, vertical = 2.dp),
                    )
                }
            }

            Column(
                horizontalAlignment = Alignment.End,
                verticalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                item.lastTimestampSec?.let { ts ->
                    Text(
                        text = formatShortTime(ts),
                        style = MaterialTheme.typography.labelSmall,
                        color = ext.muted,
                    )
                }
                if (item.unreadCount > 0) {
                    Surface(color = MaterialTheme.colorScheme.primary, shape = CircleShape) {
                        Text(
                            text = item.unreadCount.toString(),
                            color = MaterialTheme.colorScheme.onPrimary,
                            style = MaterialTheme.typography.labelSmall,
                            fontWeight = FontWeight.Bold,
                            modifier = Modifier.padding(horizontal = 7.dp, vertical = 2.dp),
                        )
                    }
                }
            }
        }
    }
}

private fun formatShortTime(epochSec: Long): String =
    SimpleDateFormat("HH:mm", Locale.getDefault()).format(Date(epochSec * 1000L))
