package com.mrgram.ui.screens

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.padding
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material.icons.filled.Add
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.FloatingActionButton
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.data.repo.BannerTone
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.NetworkBannerState
import com.mrgram.ui.components.BottomNavBar
import com.mrgram.ui.components.GlobalStatusStrip
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.stateIn
import javax.inject.Inject

@HiltViewModel
class MainShellViewModel @Inject constructor(
    meshRepository: MeshRepository,
) : ViewModel() {
    val bannerState: StateFlow<NetworkBannerState> = meshRepository.networkBannerState
        .stateIn(
            viewModelScope,
            SharingStarted.WhileSubscribed(5000),
            NetworkBannerState("Mesh Starting…", BannerTone.AMBER, 0),
        )
}

/**
 * Main 4-tab shell hosting GlobalStatusStrip (1.5s Hold-to-SOS), BottomNavBar,
 * S4 (Chats), S5 (Step 3 placeholder), S6 (Live BLE Radar), and S7 (Settings & Keys).
 */
@Composable
fun MainShellScreen(
    onOpenQrScan: () -> Unit,
    onOpenMyQr: () -> Unit,
    onOpenChat: (String) -> Unit,
    onOpenSos: () -> Unit,
    onOpenLoraSetup: () -> Unit,
    shellVm: MainShellViewModel = hiltViewModel(),
) {
    var activeTab by rememberSaveable { mutableIntStateOf(0) }
    val banner by shellVm.bannerState.collectAsState()

    Scaffold(
        topBar = {
            GlobalStatusStrip(
                bannerState = banner,
                onSosTriggered = onOpenSos,
            )
        },
        floatingActionButton = {
            if (activeTab == 0) {
                FloatingActionButton(onClick = onOpenQrScan) {
                    Icon(Icons.Default.Add, contentDescription = "Add Contact via QR")
                }
            }
        },
        bottomBar = {
            BottomNavBar(
                activeTab = activeTab,
                onTabSelected = { activeTab = it },
            )
        },
    ) { padding ->
        Column(modifier = Modifier.fillMaxSize().padding(padding)) {
            when (activeTab) {
                0 -> S4ChatsScreen(onOpenChat = onOpenChat)
                1 -> StepPlaceholderScreen("Crowd Channels (S5)", "Serverless #topic rooms arrive in Step 3.")
                2 -> S6RadarBridgeScreen()
                3 -> S7SettingsScreen(onOpenMyQr = onOpenMyQr, onOpenLoraSetup = onOpenLoraSetup)
            }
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
