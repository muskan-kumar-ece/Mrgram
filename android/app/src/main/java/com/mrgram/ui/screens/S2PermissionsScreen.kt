package com.mrgram.ui.screens

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.content.Intent
import android.net.Uri
import android.provider.Settings
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.ViewModel
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.mrgram.ui.navigation.PermissionChecker
import com.mrgram.ui.navigation.PermissionSnapshot
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import javax.inject.Inject

@HiltViewModel
class S2ViewModel @Inject constructor(
    val permissionChecker: PermissionChecker,
) : ViewModel() {
    private val _snapshot = MutableStateFlow(permissionChecker.snapshot())
    val snapshot: StateFlow<PermissionSnapshot> = _snapshot.asStateFlow()

    fun refresh() {
        _snapshot.value = permissionChecker.snapshot()
    }
}

@SuppressLint("BatteryLife")
@Composable
fun S2PermissionsScreen(
    returning: Boolean,
    onContinue: () -> Unit,
    viewModel: S2ViewModel = hiltViewModel(),
) {
    val snap by viewModel.snapshot.collectAsState()
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current
    val ext = MrGramTheme.colors

    // Re-check permissions immediately when returning from Android Settings.
    DisposableEffect(lifecycleOwner) {
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                viewModel.refresh()
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose { lifecycleOwner.lifecycle.removeObserver(observer) }
    }

    val multiLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.RequestMultiplePermissions()
    ) { viewModel.refresh() }

    val enableBtLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.StartActivityForResult()
    ) { viewModel.refresh() }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(20.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        Spacer(modifier = Modifier.height(8.dp))
        Text(
            text = if (returning) "Bluetooth Permission Needed" else "Permissions & Background Mesh",
            style = MaterialTheme.typography.headlineSmall,
            fontWeight = FontWeight.Bold,
        )
        Text(
            text = "MrGram needs local radio access so your phone can discover peers and relay encrypted packets reliably.",
            style = MaterialTheme.typography.bodyMedium,
            color = ext.muted,
        )

        val btReady = snap.bluetoothGranted && snap.bluetoothEnabled
        PermissionCard(
            title = "Nearby Bluetooth Devices",
            description = if (snap.bluetoothGranted && !snap.bluetoothEnabled) {
                "Bluetooth permission is granted, but your phone's Bluetooth radio is currently turned off."
            } else {
                "Discover nearby peers, send texts, and relay multi-hop packets."
            },
            statusLabel = when {
                btReady -> "Granted"
                snap.bluetoothGranted -> "Bluetooth Off"
                else -> "Required"
            },
            granted = btReady,
            isRequired = !snap.bluetoothGranted,
            actionLabel = if (snap.bluetoothGranted && !snap.bluetoothEnabled) "Turn On Bluetooth" else "Allow",
            onRequest = {
                if (!snap.bluetoothGranted) {
                    multiLauncher.launch(viewModel.permissionChecker.requiredBluetoothPermissions())
                } else {
                    val enableIntent = Intent(BluetoothAdapter.ACTION_REQUEST_ENABLE)
                    runCatching { enableBtLauncher.launch(enableIntent) }
                        .onFailure {
                            runCatching { context.startActivity(Intent(Settings.ACTION_BLUETOOTH_SETTINGS)) }
                        }
                }
            },
        )

        PermissionCard(
            title = "Nearby Wi-Fi / Location (P2P Discovery)",
            description = "Required by Android for Wi-Fi Direct high-speed offline files. Never used for online tracking.",
            statusLabel = if (snap.wifiLocationGranted) "Granted" else "Recommended",
            granted = snap.wifiLocationGranted,
            isRequired = false,
            onRequest = { multiLauncher.launch(viewModel.permissionChecker.wifiLocationPermissions()) },
        )

        PermissionCard(
            title = "Notifications",
            description = "Shows the persistent 'MrGram Mesh Active' service status and incoming messages/SOS.",
            statusLabel = if (snap.notificationsGranted) "Granted" else "Recommended",
            granted = snap.notificationsGranted,
            isRequired = false,
            onRequest = {
                val perms = viewModel.permissionChecker.notificationPermissions()
                if (perms.isNotEmpty()) multiLauncher.launch(perms) else viewModel.refresh()
            },
        )

        PermissionCard(
            title = "Battery Optimization Exemption",
            description = "Prevents Android from pausing Bluetooth mesh when your screen is locked.",
            statusLabel = if (snap.batteryUnrestricted) "Granted" else "Recommended",
            granted = snap.batteryUnrestricted,
            isRequired = false,
            onRequest = {
                val primary = Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS).apply {
                    data = Uri.parse("package:${context.packageName}")
                }
                val fallbackList = Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)
                val fallbackApp = Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS).apply {
                    data = Uri.fromParts("package", context.packageName, null)
                }
                runCatching { context.startActivity(primary) }
                    .onFailure {
                        runCatching { context.startActivity(fallbackList) }
                            .onFailure { runCatching { context.startActivity(fallbackApp) } }
                    }
            },
        )

        if (snap.canEnterMesh && !snap.batteryUnrestricted) {
            Surface(
                color = ext.warningSoft,
                shape = RoundedCornerShape(10.dp),
                modifier = Modifier.fillMaxWidth(),
            ) {
                Text(
                    text = "Battery exemption skipped — mesh may pause after long screen-off periods. You can enable it later.",
                    style = MaterialTheme.typography.bodySmall,
                    color = ext.warning,
                    modifier = Modifier.padding(12.dp),
                )
            }
        }

        Spacer(modifier = Modifier.weight(1f))

        Button(
            onClick = onContinue,
            enabled = snap.canEnterMesh,
            modifier = Modifier.fillMaxWidth().height(52.dp),
            shape = RoundedCornerShape(12.dp),
        ) {
            Text(if (returning) "Return to MrGram" else "Continue", fontWeight = FontWeight.SemiBold)
        }
    }
}

@Composable
private fun PermissionCard(
    title: String,
    description: String,
    statusLabel: String,
    granted: Boolean,
    isRequired: Boolean,
    actionLabel: String = "Allow",
    onRequest: () -> Unit,
) {
    val ext = MrGramTheme.colors
    val pillBg = if (!granted && isRequired) ext.dangerSoft else ext.primarySoft
    val pillBorder = if (!granted && isRequired) ext.danger.copy(alpha = 0.4f) else ext.cardBorder
    val pillFg = when {
        granted -> MaterialTheme.colorScheme.onSurface
        isRequired -> ext.danger
        else -> ext.muted
    }

    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = ext.card),
        border = BorderStroke(1.dp, ext.cardBorder),
        shape = RoundedCornerShape(14.dp),
    ) {
        Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Text(title, style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold, modifier = Modifier.weight(1f))
                Surface(color = pillBg, border = BorderStroke(1.dp, pillBorder), shape = RoundedCornerShape(999.dp)) {
                    Text(
                        statusLabel,
                        color = pillFg,
                        style = MaterialTheme.typography.labelSmall,
                        fontWeight = FontWeight.Medium,
                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                    )
                }
            }
            Text(description, style = MaterialTheme.typography.bodySmall, color = ext.muted)
            if (!granted) {
                OutlinedButton(onClick = onRequest, shape = RoundedCornerShape(10.dp)) {
                    Text(actionLabel)
                }
            }
        }
    }
}
