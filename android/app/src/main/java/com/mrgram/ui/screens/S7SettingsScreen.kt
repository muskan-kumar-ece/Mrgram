package com.mrgram.ui.screens

import android.app.Activity
import android.bluetooth.BluetoothManager
import android.content.Context
import android.view.WindowManager
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.Checkbox
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.data.local.entities.BridgeConfigEntity
import com.mrgram.data.local.entities.IdentityEntity
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.DirectoryRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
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
class S7ViewModel @Inject constructor(
    private val identityRepository: IdentityRepository,
    private val bridgeRepository: BridgeRepository,
    private val meshRepository: MeshRepository,
    private val directoryRepository: DirectoryRepository,
) : ViewModel() {
    val identity: StateFlow<IdentityEntity?> = identityRepository.observeIdentity()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)

    val config: StateFlow<BridgeConfigEntity> = bridgeRepository.observeConfig()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), BridgeConfigEntity())

    val cloudConnected: StateFlow<Boolean> = meshRepository.cloudConnected

    private val _backupMnemonic = MutableStateFlow<String?>(null)
    val backupMnemonic: StateFlow<String?> = _backupMnemonic.asStateFlow()

    private val _directoryNotice = MutableStateFlow<String?>(null)
    val directoryNotice: StateFlow<String?> = _directoryNotice.asStateFlow()

    private val _preTripSyncNotice = MutableStateFlow<String?>(null)
    val preTripSyncNotice: StateFlow<String?> = _preTripSyncNotice.asStateFlow()

    private val _isPreTripSyncing = MutableStateFlow(false)
    val isPreTripSyncing: StateFlow<Boolean> = _isPreTripSyncing.asStateFlow()

    private val _serverUrlNotice = MutableStateFlow<String?>(null)
    val serverUrlNotice: StateFlow<String?> = _serverUrlNotice.asStateFlow()

    val activeBlePhyMode: StateFlow<com.mrgram.daemon.ble.BlePhyMode> = meshRepository.activeBlePhyMode
    val cachedContactsCount: StateFlow<Int> = directoryRepository.observeContactCount()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), 0)

    fun revealBackupPhrase() {
        viewModelScope.launch {
            _backupMnemonic.value = identityRepository.getBackupMnemonic()
        }
    }

    fun dismissBackupPhrase() {
        _backupMnemonic.value = null
    }

    fun confirmBackupSaved() {
        viewModelScope.launch {
            identityRepository.confirmBackup()
            _backupMnemonic.value = null
        }
    }

    fun setCodedPhy(enabled: Boolean) {
        viewModelScope.launch { bridgeRepository.updateBridgeSettings(codedPhyEnabled = enabled) }
    }

    fun setWifiDirectAuto(enabled: Boolean) {
        viewModelScope.launch { bridgeRepository.updateBridgeSettings(wifiDirectAuto = enabled) }
    }

    fun updateServerUrl(url: String) {
        viewModelScope.launch {
            bridgeRepository.saveServerUrl(url)
                .onSuccess { clean -> _serverUrlNotice.value = "Relay URL saved: $clean" }
                .onFailure { err -> _serverUrlNotice.value = err.message ?: "Invalid Relay URL" }
        }
    }

    fun registerHandleOnline(handle: String) {
        viewModelScope.launch {
            _directoryNotice.value = "Registering @$handle…"
            directoryRepository.registerMyHandle(handle)
                .onSuccess { profile ->
                    _directoryNotice.value = "Registered @${profile.handle} on Cloud Relay"
                }
                .onFailure { err ->
                    _directoryNotice.value = err.message ?: "Handle registration failed"
                }
        }
    }

    fun triggerPreTripOfflineSync(forceFullSync: Boolean = false) {
        if (_isPreTripSyncing.value) return
        viewModelScope.launch {
            _isPreTripSyncing.value = true
            _preTripSyncNotice.value = "Syncing directory keys…"
            directoryRepository.preTripOfflineSync(forceFullSync = forceFullSync)
                .onSuccess { summary ->
                    _preTripSyncNotice.value = if (summary.totalSynced == 0) {
                        "Directory up to date (0 new keys)"
                    } else {
                        "Synced ${summary.totalSynced} contact keys (${summary.newlyAdded} new) for offline E2EE"
                    }
                }
                .onFailure { err ->
                    _preTripSyncNotice.value = err.message ?: "Pre-Trip Sync requires Cloud Relay connectivity"
                }
            _isPreTripSyncing.value = false
        }
    }

    fun clearDtnCache() {
        viewModelScope.launch { meshRepository.clearDtnCache() }
    }
}

@Composable
fun S7SettingsScreen(
    onOpenMyQr: () -> Unit,
    onOpenLoraSetup: () -> Unit,
    viewModel: S7ViewModel = hiltViewModel(),
) {
    val identity by viewModel.identity.collectAsState()
    val config by viewModel.config.collectAsState()
    val cloudOn by viewModel.cloudConnected.collectAsState()
    val mnemonic by viewModel.backupMnemonic.collectAsState()
    val dirNotice by viewModel.directoryNotice.collectAsState()
    val syncNotice by viewModel.preTripSyncNotice.collectAsState()
    val isSyncing by viewModel.isPreTripSyncing.collectAsState()
    val activePhy by viewModel.activeBlePhyMode.collectAsState()
    val cachedContacts by viewModel.cachedContactsCount.collectAsState()
    val urlNotice by viewModel.serverUrlNotice.collectAsState()
    val ext = MrGramTheme.colors
    val context = LocalContext.current
    val codedPhySupported = remember(context) {
        runCatching {
            val bt = context.getSystemService(Context.BLUETOOTH_SERVICE) as? BluetoothManager
            bt?.adapter?.isLeCodedPhySupported ?: false
        }.getOrDefault(false)
    }
    var clearedNotice by remember { mutableStateOf(false) }
    var serverUrlDraft by remember(config.serverUrl) { mutableStateOf(config.serverUrl) }
    var handleDraft by remember(identity?.handle) { mutableStateOf(identity?.handle.orEmpty()) }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        Text("Settings & Keys", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)

        // Profile + QR shortcut
        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(14.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Text(identity?.displayName ?: "No Identity", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold)
                identity?.handle?.let { Text("@$it", style = MaterialTheme.typography.bodySmall, color = ext.muted) }
                Text(
                    text = identity?.fingerprint ?: "—",
                    fontFamily = FontFamily.Monospace,
                    style = MaterialTheme.typography.bodySmall,
                    fontWeight = FontWeight.SemiBold,
                )
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    Button(onClick = onOpenMyQr) { Text("Show My QR") }
                    OutlinedButton(onClick = viewModel::revealBackupPhrase) {
                        Text(if (identity?.backupConfirmed == true) "View Backup" else "Backup 12 Words")
                    }
                }
                Surface(
                    color = ext.primarySoft,
                    border = BorderStroke(1.dp, ext.cardBorder),
                    shape = RoundedCornerShape(8.dp),
                ) {
                    Text(
                        text = if (identity?.backupConfirmed == true) "12-word recovery backup confirmed" else "Backup not confirmed yet — save your 12 words",
                        color = if (identity?.backupConfirmed == true) MaterialTheme.colorScheme.onSurface else ext.muted,
                        style = MaterialTheme.typography.labelSmall,
                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                    )
                }
            }
        }

        // Cloud Relay & Handle Directory (Step 4)
        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(14.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
                    Text("Cloud Relay Server", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    Surface(
                        color = ext.primarySoft,
                        border = BorderStroke(1.dp, ext.cardBorder),
                        shape = RoundedCornerShape(999.dp),
                    ) {
                        Text(
                            if (cloudOn) "WSS Connected" else "Offline",
                            color = if (cloudOn) MaterialTheme.colorScheme.onSurface else ext.muted,
                            style = MaterialTheme.typography.labelSmall,
                            fontWeight = FontWeight.Medium,
                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp),
                        )
                    }
                }
                androidx.compose.material3.OutlinedTextField(
                    value = serverUrlDraft,
                    onValueChange = { serverUrlDraft = it },
                    label = { Text("Relay URL (LAN IP or HTTPS)") },
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth(),
                )
                OutlinedButton(
                    onClick = { viewModel.updateServerUrl(serverUrlDraft) },
                    enabled = serverUrlDraft.trim() != config.serverUrl,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Text("Save Relay URL")
                }
                urlNotice?.let { msg ->
                    val isErr = msg.startsWith("Invalid")
                    Text(msg, style = MaterialTheme.typography.bodySmall, color = if (isErr) ext.danger else ext.success)
                }
                androidx.compose.material3.OutlinedTextField(
                    value = handleDraft,
                    onValueChange = { handleDraft = it },
                    label = { Text("Public @handle (optional)") },
                    placeholder = { Text("alice_trek") },
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth(),
                )
                OutlinedButton(
                    onClick = { viewModel.registerHandleOnline(handleDraft) },
                    enabled = handleDraft.trim().isNotEmpty(),
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Text("Register @handle on Relay Directory")
                }
                dirNotice?.let { Text(it, style = MaterialTheme.typography.bodySmall, color = ext.muted) }
            }
        }

        // Radio & Sync Settings
        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(14.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Text("Radio & Privacy", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                Row(modifier = Modifier.fillMaxWidth(), verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.SpaceBetween) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("BLE 5.0 Coded PHY (Long Range)", style = MaterialTheme.typography.bodyMedium)
                        Text(
                            if (codedPhySupported) "Active: ${activePhy.label}" else "Hardware unsupported — using standard 1M PHY",
                            style = MaterialTheme.typography.bodySmall,
                            color = ext.muted,
                        )
                    }
                    Switch(checked = config.codedPhyEnabled && codedPhySupported, onCheckedChange = viewModel::setCodedPhy, enabled = codedPhySupported)
                }
                Row(modifier = Modifier.fillMaxWidth(), verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.SpaceBetween) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("Auto Wi-Fi Direct for Files", style = MaterialTheme.typography.bodyMedium)
                        Text("Upgrades > 32 KB payloads offline", style = MaterialTheme.typography.bodySmall, color = ext.muted)
                    }
                    Switch(checked = config.wifiDirectAuto, onCheckedChange = viewModel::setWifiDirectAuto)
                }
                Text(
                    "Rotating Tag Window: ${config.tagWindowSec / 3600}h (Sealed Sender)",
                    style = MaterialTheme.typography.bodySmall,
                    color = ext.muted,
                )
            }
        }

        // Utilities (Step 8 Pre-Trip Sync & LoRa S12)
        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(14.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Text(
                    "Pre-Trip Offline Sync ($cachedContacts cached contacts)",
                    style = MaterialTheme.typography.titleSmall,
                    fontWeight = FontWeight.Bold,
                )
                if (config.lastDirSyncSec > 0L) {
                    val lastSyncFmt = remember(config.lastDirSyncSec) {
                        java.text.SimpleDateFormat("yyyy-MM-dd HH:mm", java.util.Locale.getDefault())
                            .format(java.util.Date(config.lastDirSyncSec * 1000L))
                    }
                    Text(
                        "Incremental cursor: $lastSyncFmt",
                        style = MaterialTheme.typography.labelSmall,
                        color = ext.muted,
                    )
                }
                Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    Button(
                        onClick = { viewModel.triggerPreTripOfflineSync(forceFullSync = false) },
                        enabled = !isSyncing,
                        modifier = Modifier.weight(1f),
                    ) {
                        Text(if (isSyncing) "Syncing…" else if (config.lastDirSyncSec > 0L) "Sync New Keys" else "Pre-Trip Offline Sync")
                    }
                    if (config.lastDirSyncSec > 0L) {
                        OutlinedButton(
                            onClick = { viewModel.triggerPreTripOfflineSync(forceFullSync = true) },
                            enabled = !isSyncing,
                        ) {
                            Text("Full")
                        }
                    }
                }
                syncNotice?.let { msg ->
                    val isErr = msg.contains("failed", ignoreCase = true) ||
                        msg.contains("requires", ignoreCase = true) ||
                        msg.contains("unable", ignoreCase = true)
                    Text(msg, style = MaterialTheme.typography.bodySmall, color = if (isErr) ext.warning else ext.success)
                }
                OutlinedButton(onClick = onOpenLoraSetup, modifier = Modifier.fillMaxWidth()) {
                    Text("External LoRa Transceiver (S12)")
                }
                OutlinedButton(
                    onClick = {
                        viewModel.clearDtnCache()
                        clearedNotice = true
                    },
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Text("Clear DTN Cache")
                }
                if (clearedNotice) {
                    Text("DTN outbox cleared.", style = MaterialTheme.typography.bodySmall, color = ext.success)
                }
            }
        }
        Spacer(modifier = Modifier.padding(bottom = 16.dp))
    }

    mnemonic?.let { phrase ->
        val activity = context as? Activity
        var ackChecked by remember(phrase) { mutableStateOf(false) }

        DisposableEffect(activity) {
            val window = activity?.window
            window?.addFlags(WindowManager.LayoutParams.FLAG_SECURE)
            onDispose { window?.clearFlags(WindowManager.LayoutParams.FLAG_SECURE) }
        }

        AlertDialog(
            onDismissRequest = viewModel::dismissBackupPhrase,
            title = { Text("12-Word Recovery Phrase") },
            text = {
                Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
                    Text(
                        "Write these 12 words down offline in order. Screenshots are blocked while this phrase is visible.",
                        style = MaterialTheme.typography.bodySmall,
                        color = ext.warning,
                    )
                    Surface(
                        color = MaterialTheme.colorScheme.surfaceVariant,
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Text(
                            text = phrase.split(" ").mapIndexed { idx, w -> "${idx + 1}. $w" }.joinToString("   "),
                            fontFamily = FontFamily.Monospace,
                            style = MaterialTheme.typography.bodyMedium,
                            modifier = Modifier.padding(12.dp),
                        )
                    }
                    Row(verticalAlignment = Alignment.CenterVertically) {
                        Checkbox(checked = ackChecked, onCheckedChange = { ackChecked = it })
                        Text(
                            "I understand MrGram cannot recover lost phrases.",
                            style = MaterialTheme.typography.bodySmall,
                        )
                    }
                }
            },
            confirmButton = {
                Button(onClick = viewModel::confirmBackupSaved, enabled = ackChecked) {
                    Text("I Saved It Offline")
                }
            },
            dismissButton = {
                TextButton(onClick = viewModel::dismissBackupPhrase) { Text("Close") }
            },
        )
    }
}
