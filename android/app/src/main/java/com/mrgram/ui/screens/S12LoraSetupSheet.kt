package com.mrgram.ui.screens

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
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.FilterChip
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.daemon.LoraBand
import com.mrgram.daemon.LoraBridgeAdapter
import com.mrgram.daemon.LoraDeviceDescriptor
import com.mrgram.daemon.LoraStatusSnapshot
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import javax.inject.Inject

@HiltViewModel
class S12ViewModel @Inject constructor(
    private val loraBridgeAdapter: LoraBridgeAdapter,
) : ViewModel() {
    val status: StateFlow<LoraStatusSnapshot> = loraBridgeAdapter.status
    val discoveredDevices: StateFlow<List<LoraDeviceDescriptor>> = loraBridgeAdapter.discoveredDevices

    fun scanTransceivers() {
        viewModelScope.launch { loraBridgeAdapter.scanTransceivers() }
    }

    fun connectDevice(device: LoraDeviceDescriptor) {
        viewModelScope.launch { loraBridgeAdapter.connect(device) }
    }

    fun disconnectDevice() {
        viewModelScope.launch { loraBridgeAdapter.disconnect() }
    }

    fun selectBand(band: LoraBand) {
        viewModelScope.launch { loraBridgeAdapter.selectBand(band) }
    }

    fun sendRangeTestPing() {
        viewModelScope.launch { loraBridgeAdapter.sendRangeTestPing() }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun S12LoraSetupSheet(
    onBack: () -> Unit,
    viewModel: S12ViewModel = hiltViewModel(),
) {
    val status by viewModel.status.collectAsState()
    val devices by viewModel.discoveredDevices.collectAsState()
    val ext = MrGramTheme.colors

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("LoRa Hardware Setup") },
                navigationIcon = {
                    TextButton(onClick = onBack) { Text("Back") }
                },
                actions = {
                    Surface(
                        color = ext.primarySoft,
                        border = BorderStroke(1.dp, ext.cardBorder),
                        shape = RoundedCornerShape(999.dp),
                        modifier = Modifier.padding(end = 12.dp),
                    ) {
                        Text(
                            text = if (status.connected) "Connected" else "Standby",
                            color = if (status.connected) MaterialTheme.colorScheme.onSurface else ext.muted,
                            style = MaterialTheme.typography.labelSmall,
                            fontWeight = FontWeight.Medium,
                            modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                        )
                    }
                },
            )
        },
    ) { padding ->
        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(padding)
                .verticalScroll(rememberScrollState())
                .padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            Card(
                modifier = Modifier.fillMaxWidth(),
                colors = CardDefaults.cardColors(containerColor = ext.card),
                border = BorderStroke(1.dp, ext.cardBorder),
                shape = RoundedCornerShape(14.dp),
            ) {
                Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text("Transceiver Connection", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    Text(
                        "Pair an optional USB-OTG or BLE SX1262 LoRa radio for 5+ km emergency SOS/text backup (<= ${LoraBridgeAdapter.MAX_LORA_PAYLOAD_BYTES} B MTU) when 2.4 GHz is jammed.",
                        style = MaterialTheme.typography.bodySmall,
                        color = ext.muted,
                    )
                    Surface(
                        color = MaterialTheme.colorScheme.surfaceVariant,
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Column(modifier = Modifier.padding(10.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                            Text(
                                text = status.activeDevice?.name ?: "No External Transceiver Connected",
                                style = MaterialTheme.typography.bodyMedium,
                                fontWeight = FontWeight.SemiBold,
                            )
                            Text(
                                text = status.statusNotice,
                                style = MaterialTheme.typography.bodySmall,
                                color = if (status.connected) ext.success else ext.muted,
                            )
                            Text(
                                text = "Frames TX: ${status.txCount} · RX: ${status.rxCount}",
                                fontFamily = FontFamily.Monospace,
                                style = MaterialTheme.typography.labelSmall,
                                color = ext.muted,
                            )
                        }
                    }

                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        OutlinedButton(
                            onClick = viewModel::scanTransceivers,
                            modifier = Modifier.weight(1f),
                        ) {
                            Text("Scan USB / BLE")
                        }
                        if (status.connected) {
                            OutlinedButton(
                                onClick = viewModel::disconnectDevice,
                                modifier = Modifier.weight(1f),
                            ) {
                                Text("Disconnect")
                            }
                        }
                    }

                    devices.forEach { dev ->
                        val isActive = status.activeDevice?.id == dev.id && status.connected
                        Surface(
                            color = MaterialTheme.colorScheme.surfaceVariant,
                            shape = RoundedCornerShape(10.dp),
                            modifier = Modifier.fillMaxWidth(),
                        ) {
                            Row(
                                modifier = Modifier.padding(horizontal = 10.dp, vertical = 8.dp),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.SpaceBetween,
                            ) {
                                Column(modifier = Modifier.weight(1f)) {
                                    Text(dev.name, style = MaterialTheme.typography.bodyMedium, fontWeight = FontWeight.Medium)
                                    Text(dev.mode.name, style = MaterialTheme.typography.labelSmall, color = ext.muted)
                                }
                                if (isActive) {
                                    Text("Active", color = ext.success, style = MaterialTheme.typography.labelMedium, fontWeight = FontWeight.Bold)
                                } else {
                                    Button(onClick = { viewModel.connectDevice(dev) }) {
                                        Text("Connect")
                                    }
                                }
                            }
                        }
                    }
                }
            }

            Card(
                modifier = Modifier.fillMaxWidth(),
                colors = CardDefaults.cardColors(containerColor = ext.card),
                border = BorderStroke(1.dp, ext.cardBorder),
                shape = RoundedCornerShape(14.dp),
            ) {
                Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                    Text("Regional Band", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        LoraBand.entries.forEach { band ->
                            FilterChip(
                                selected = status.band == band,
                                onClick = { viewModel.selectBand(band) },
                                label = { Text(band.code) },
                            )
                        }
                    }
                    Text(
                        "Active frequency: ${status.band.label}",
                        style = MaterialTheme.typography.bodySmall,
                        color = ext.muted,
                    )
                    Button(
                        onClick = viewModel::sendRangeTestPing,
                        enabled = status.connected,
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Text("Send Range Test Ping")
                    }
                    status.lastPing?.let { ping ->
                        val metrics = if (ping.rssiDbm != null && ping.snrDb != null) {
                            "RSSI ${ping.rssiDbm} dBm · SNR ${ping.snrDb} dB"
                        } else {
                            "TX OK (no board PONG telemetry)"
                        }
                        Text(
                            "Last Ping (${ping.band.code}): $metrics · ${ping.latencyMs} ms",
                            fontFamily = FontFamily.Monospace,
                            style = MaterialTheme.typography.bodySmall,
                            color = ext.success,
                        )
                    }
                }
            }
            Spacer(modifier = Modifier.padding(bottom = 12.dp))
        }
    }
}
