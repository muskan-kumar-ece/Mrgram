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
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material.icons.filled.Add
import androidx.compose.material.icons.filled.ChatBubble
import androidx.compose.material.icons.filled.Forum
import androidx.compose.material.icons.filled.Radar
import androidx.compose.material.icons.filled.Settings
import androidx.compose.material.icons.filled.VerifiedUser
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.FloatingActionButton
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.NavigationBar
import androidx.compose.material3.NavigationBarItem
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.data.local.entities.ContactEntity
import com.mrgram.data.repo.ChatRepository
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.stateIn
import javax.inject.Inject

@HiltViewModel
class ShellContactsViewModel @Inject constructor(
    private val chatRepository: ChatRepository,
) : ViewModel() {
    val contacts: StateFlow<List<ContactEntity>> = chatRepository.observeContacts()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyList())

    suspend fun getContact(userId: String): ContactEntity? = chatRepository.getContact(userId)
}

/**
 * Step 1 Main 4-Tab Shell hosting real S7 (Settings & Backup) and verified contact
 * listing on S4 so the S1 -> S2 -> S3 -> S9 -> S8 flow works cleanly end-to-end.
 * Full BLE/Mesh features arrive in Steps 2-6.
 */
@Composable
fun MainShellScreen(
    onOpenQrScan: () -> Unit,
    onOpenMyQr: () -> Unit,
    onOpenChat: (String) -> Unit,
    onOpenLoraSetup: () -> Unit,
    shellVm: ShellContactsViewModel = hiltViewModel(),
) {
    var activeTab by rememberSaveable { mutableIntStateOf(0) }
    val contacts by shellVm.contacts.collectAsState()
    val ext = MrGramTheme.colors

    Scaffold(
        floatingActionButton = {
            if (activeTab == 0) {
                FloatingActionButton(onClick = onOpenQrScan) {
                    Icon(Icons.Default.Add, contentDescription = "Add Contact via QR")
                }
            }
        },
        bottomBar = {
            NavigationBar {
                NavigationBarItem(selected = activeTab == 0, onClick = { activeTab = 0 }, icon = { Icon(Icons.Default.ChatBubble, null) }, label = { Text("Chats") })
                NavigationBarItem(selected = activeTab == 1, onClick = { activeTab = 1 }, icon = { Icon(Icons.Default.Forum, null) }, label = { Text("Channels") })
                NavigationBarItem(selected = activeTab == 2, onClick = { activeTab = 2 }, icon = { Icon(Icons.Default.Radar, null) }, label = { Text("Radar") })
                NavigationBarItem(selected = activeTab == 3, onClick = { activeTab = 3 }, icon = { Icon(Icons.Default.Settings, null) }, label = { Text("Settings") })
            }
        },
    ) { padding ->
        Column(modifier = Modifier.fillMaxSize().padding(padding)) {
            when (activeTab) {
                0 -> {
                    Column(modifier = Modifier.fillMaxSize().padding(16.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
                        Text("Chats", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)
                        if (contacts.isEmpty()) {
                            Surface(color = ext.primarySoft, shape = RoundedCornerShape(12.dp), modifier = Modifier.fillMaxWidth()) {
                                Text(
                                    "No contacts yet. Tap + to scan a friend's offline QR code (S9). Live BLE messaging starts in Step 2.",
                                    color = MaterialTheme.colorScheme.primary,
                                    style = MaterialTheme.typography.bodySmall,
                                    modifier = Modifier.padding(14.dp),
                                )
                            }
                        } else {
                            LazyColumn(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                                items(contacts, key = { it.userId }) { contact ->
                                    Card(
                                        modifier = Modifier.fillMaxWidth().clickable { onOpenChat(contact.userId) },
                                        colors = CardDefaults.cardColors(containerColor = ext.card),
                                        border = BorderStroke(1.dp, ext.cardBorder),
                                        shape = RoundedCornerShape(12.dp),
                                    ) {
                                        Row(modifier = Modifier.padding(14.dp), verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                                            Icon(Icons.Default.VerifiedUser, contentDescription = null, tint = if (contact.verifiedViaQr) ext.success else ext.muted)
                                            Column(modifier = Modifier.weight(1f)) {
                                                Text(contact.displayName, style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                                                Text(
                                                    if (contact.verifiedViaQr) "QR-Verified E2EE Key Saved" else "Unverified",
                                                    style = MaterialTheme.typography.bodySmall,
                                                    color = ext.success,
                                                )
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                1 -> StepPlaceholderScreen("Crowd Channels (S5)", "Serverless #topic rooms arrive in Step 3.")
                2 -> StepPlaceholderScreen("Mesh Radar & Bridge (S6)", "Live BLE peer radar arrives in Step 2; Bridge sliders in Step 4.")
                3 -> S7SettingsScreen(onOpenMyQr = onOpenMyQr, onOpenLoraSetup = onOpenLoraSetup)
            }
        }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun S8PlaceholderScreen(
    chatId: String,
    onBack: () -> Unit,
    shellVm: ShellContactsViewModel = hiltViewModel(),
) {
    val ext = MrGramTheme.colors
    var contact by remember(chatId) { mutableStateOf<ContactEntity?>(null) }
    LaunchedEffect(chatId) { contact = shellVm.getContact(chatId) }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text(contact?.displayName ?: "Encrypted Chat") },
                navigationIcon = {
                    IconButton(onClick = onBack) { Icon(Icons.AutoMirrored.Filled.ArrowBack, contentDescription = "Back") }
                },
            )
        }
    ) { padding ->
        Column(modifier = Modifier.fillMaxSize().padding(padding).padding(20.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
            contact?.let { c ->
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    colors = CardDefaults.cardColors(containerColor = ext.successSoft),
                    shape = RoundedCornerShape(14.dp),
                ) {
                    Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                        Text("QR-Verified Contact (verified_via_qr = ${c.verifiedViaQr})", color = ext.success, fontWeight = FontWeight.Bold)
                        Text("UID: ${c.userId.take(16)}…", fontFamily = FontFamily.Monospace, style = MaterialTheme.typography.bodySmall)
                        Text("Shared E2EE Secret Derived & Stored in Room.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
                    }
                }
            }
            Text("Live 1-hop BLE chat composer & delivery badges are implemented in Step 2.", color = ext.muted, style = MaterialTheme.typography.bodyMedium)
        }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun StepPlaceholderScreen(
    title: String,
    subtitle: String,
    onBack: (() -> Unit)? = null,
) {
    val ext = MrGramTheme.colors
    val content: @Composable () -> Unit = {
        Column(modifier = Modifier.fillMaxSize().padding(20.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
            Text(title, style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)
            Text(subtitle, style = MaterialTheme.typography.bodyMedium, color = ext.muted)
        }
    }
    if (onBack != null) {
        Scaffold(topBar = {
            TopAppBar(
                title = { Text(title) },
                navigationIcon = { IconButton(onClick = onBack) { Icon(Icons.AutoMirrored.Filled.ArrowBack, contentDescription = "Back") } },
            )
        }) { padding ->
            Column(modifier = Modifier.padding(padding)) { content() }
        }
    } else {
        content()
    }
}
