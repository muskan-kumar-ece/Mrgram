package com.mrgram.ui.screens

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.FilterChip
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Slider
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.core.protocol.BridgeMode
import com.mrgram.daemon.BridgePauseReason
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.local.entities.BridgeConfigEntity
import com.mrgram.data.local.entities.GatewayEntity
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import javax.inject.Inject
import kotlin.math.cos
import kotlin.math.roundToInt
import kotlin.math.sin

@HiltViewModel
class S6ViewModel @Inject constructor(
    private val meshRepository: MeshRepository,
    private val bridgeRepository: BridgeRepository,
) : ViewModel() {
    val nearbyPeers: StateFlow<List<NearbyPeer>> = meshRepository.nearbyPeers
    val meshRunning: StateFlow<Boolean> = meshRepository.meshRunning
    val bluetoothEnabled: StateFlow<Boolean> = meshRepository.bluetoothEnabled
    val cloudConnected: StateFlow<Boolean> = meshRepository.cloudConnected
    val isMeteredCellular: StateFlow<Boolean> = meshRepository.isMeteredCellular
    val bridgePauseReason: StateFlow<BridgePauseReason> = meshRepository.bridgePauseReason
    val batteryPct: StateFlow<Int> = meshRepository.batteryPct

    val gateways: StateFlow<List<GatewayEntity>> = meshRepository.observeGateways()
        .map { list ->
            val nowSec = System.currentTimeMillis() / 1000L
            list.filter { it.expiresAt > nowSec }
        }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyList())

    val dtnCount: StateFlow<Int> = meshRepository.observeDtnCount()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), 0)

    val dtnSummary: StateFlow<com.mrgram.daemon.DtnSummarySnapshot> = meshRepository.observeDtnSummary()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), com.mrgram.daemon.DtnSummarySnapshot())

    val bridgeConfig: StateFlow<BridgeConfigEntity> = bridgeRepository.observeConfig()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), BridgeConfigEntity())

    fun clearDtnCache() {
        viewModelScope.launch { meshRepository.clearDtnCache() }
    }

    fun setBridgeMode(mode: BridgeMode) {
        viewModelScope.launch { bridgeRepository.updateBridgeSettings(mode = mode) }
    }

    fun setDailyCapMb(mb: Int) {
        val stepped = ((mb + 2) / 5 * 5).coerceIn(10, 200)
        viewModelScope.launch { bridgeRepository.updateBridgeSettings(dailyCapMb = stepped) }
    }

    fun setUnlimitedOnWifi(unlimited: Boolean) {
        viewModelScope.launch { bridgeRepository.updateBridgeSettings(unlimitedOnWifi = unlimited) }
    }

    fun setBatteryFloor(pct: Int) {
        val stepped = ((pct + 2) / 5 * 5).coerceIn(10, 50)
        viewModelScope.launch { bridgeRepository.updateBridgeSettings(batteryFloorPct = stepped) }
    }
}

/**
 * S6: Mesh Radar & Volunteer Bridge Dashboard (no direct radio/WS calls in UI).
 */
@Composable
fun S6RadarBridgeScreen(
    viewModel: S6ViewModel = hiltViewModel(),
) {
    val peers by viewModel.nearbyPeers.collectAsState()
    val running by viewModel.meshRunning.collectAsState()
    val btOn by viewModel.bluetoothEnabled.collectAsState()
    val cloudOn by viewModel.cloudConnected.collectAsState()
    val meteredCell by viewModel.isMeteredCellular.collectAsState()
    val pauseReason by viewModel.bridgePauseReason.collectAsState()
    val batteryPct by viewModel.batteryPct.collectAsState()
    val gateways by viewModel.gateways.collectAsState()
    val dtnCount by viewModel.dtnCount.collectAsState()
    val dtnSummary by viewModel.dtnSummary.collectAsState()
    val config by viewModel.bridgeConfig.collectAsState()
    val ext = MrGramTheme.colors
    val primary = MaterialTheme.colorScheme.primary

    val mode = BridgeMode.fromNameOrDefault(config.bridgeMode)
    val usedMb = config.cellularBytesToday / (1024f * 1024f)
    val capMb = config.dailyCapMb.toFloat().coerceAtLeast(1f)
    val usageFraction = (usedMb / capMb).coerceIn(0f, 1f)
    val bestGw = gateways.firstOrNull()

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        Text("Mesh Radar & Bridge", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)

        // 1. Live Radar Card
        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(16.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Text("Live BLE Radar", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    val label = when {
                        !btOn -> "Bluetooth Off"
                        cloudOn -> "Cloud + ${peers.size} peers"
                        running -> "Mesh · ${peers.size} peers"
                        else -> "Starting…"
                    }
                    Surface(
                        color = if (!btOn) ext.dangerSoft else ext.primarySoft,
                        border = BorderStroke(1.dp, if (!btOn) ext.danger.copy(alpha = 0.4f) else ext.cardBorder),
                        shape = RoundedCornerShape(999.dp),
                    ) {
                        Text(
                            label,
                            color = if (!btOn) ext.danger else MaterialTheme.colorScheme.onSurface,
                            style = MaterialTheme.typography.labelSmall,
                            fontWeight = FontWeight.Medium,
                            modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                        )
                    }
                }

                Canvas(modifier = Modifier.fillMaxWidth().height(170.dp)) {
                    val center = Offset(size.width / 2f, size.height / 2f)
                    val maxR = minOf(size.width, size.height) * 0.44f
                    listOf(0.35f, 0.68f, 1.0f).forEach { factor ->
                        drawCircle(
                            color = ext.cardBorder,
                            radius = maxR * factor,
                            center = center,
                            style = Stroke(width = 2f),
                        )
                    }
                    drawCircle(color = primary, radius = 12f, center = center)

                    peers.forEachIndexed { idx, peer ->
                        val angle = (idx * 137.5) * Math.PI / 180.0
                        val normDist = ((-peer.rssi).coerceIn(45, 95) - 45) / 50f
                        val r = maxR * (0.28f + normDist * 0.68f)
                        val px = center.x + (r * cos(angle)).toFloat()
                        val py = center.y + (r * sin(angle)).toFloat()
                        drawCircle(
                            color = if (peer.isBridge) ext.warning else ext.success,
                            radius = 10f,
                            center = Offset(px, py),
                        )
                    }
                }

                val bridgeSummary = when {
                    cloudOn && mode != BridgeMode.OFF && pauseReason == BridgePauseReason.ACTIVE ->
                        "You are an active Bridge (0 hops · Cloud Relay Online)"
                    bestGw != null ->
                        "Nearest Bridge ${bestGw.gwId} · ${bestGw.hopCount} ${if (bestGw.hopCount == 1) "hop" else "hops"} away"
                    cloudOn ->
                        "Cloud Relay Online (Bridge sharing ${if (mode == BridgeMode.OFF) "Off" else "Paused"})"
                    else -> "No Bridges in range"
                }
                Text(bridgeSummary, style = MaterialTheme.typography.labelMedium, color = MaterialTheme.colorScheme.primary, fontWeight = FontWeight.SemiBold)

                if (peers.isEmpty()) {
                    Text(
                        text = if (btOn) "Scanning with hardware UUID filter (stale peers pruned after 45s)…" else "Turn Bluetooth on to discover nearby MrGram phones.",
                        style = MaterialTheme.typography.bodySmall,
                        color = ext.muted,
                    )
                } else {
                    peers.forEach { peer ->
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            Column {
                                Text("Node #${peer.ephemeralNodeId.take(6)}", fontFamily = FontFamily.Monospace, style = MaterialTheme.typography.bodySmall, fontWeight = FontWeight.Bold)
                                Text(if (peer.isBridge) "Bridge (Internet gateway)" else "Direct 1-hop BLE", style = MaterialTheme.typography.labelSmall, color = ext.muted)
                            }
                            Surface(color = ext.primarySoft, border = BorderStroke(1.dp, ext.cardBorder), shape = RoundedCornerShape(6.dp)) {
                                Text("${peer.rssi} dBm", color = MaterialTheme.colorScheme.onSurface, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Medium, modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp))
                            }
                        }
                    }
                }
            }
        }

        // 2. Volunteer Bridge Controls (Step 4)
        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(16.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Text("Volunteer Bridge Mode", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    val (statusText, isBatDanger) = when (pauseReason) {
                        BridgePauseReason.ACTIVE -> "Bridging Active" to false
                        BridgePauseReason.LOW_BATTERY -> "Paused · Bat ${batteryPct}% < ${config.batteryFloorPct}%" to true
                        BridgePauseReason.CELLULAR_CAP_REACHED -> "Paused · Cellular Cap Hit" to false
                        BridgePauseReason.MODE_OFF -> "Off" to false
                        BridgePauseReason.OFFLINE -> "Waiting for Internet" to false
                    }
                    Surface(
                        color = if (isBatDanger) ext.dangerSoft else ext.primarySoft,
                        border = BorderStroke(1.dp, if (isBatDanger) ext.danger.copy(alpha = 0.4f) else ext.cardBorder),
                        shape = RoundedCornerShape(999.dp),
                    ) {
                        Text(
                            statusText,
                            color = if (isBatDanger) ext.danger else MaterialTheme.colorScheme.onSurface,
                            style = MaterialTheme.typography.labelSmall,
                            fontWeight = FontWeight.Medium,
                            modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                        )
                    }
                }

                Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(
                        BridgeMode.OFF to "Off",
                        BridgeMode.SOS_TEXT to "SOS + Text",
                        BridgeMode.FULL to "Full",
                    ).forEach { (itemMode, label) ->
                        FilterChip(
                            selected = mode == itemMode,
                            onClick = { viewModel.setBridgeMode(itemMode) },
                            label = { Text(label) },
                            modifier = Modifier.weight(1f),
                        )
                    }
                }

                var capDraft by androidx.compose.runtime.remember(config.dailyCapMb) {
                    androidx.compose.runtime.mutableFloatStateOf(config.dailyCapMb.toFloat())
                }
                Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                    val snappedCap = ((capDraft.roundToInt() + 2) / 5 * 5).coerceIn(10, 200)
                    Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                        Text("Daily Cellular Cap", style = MaterialTheme.typography.bodySmall)
                        Text("$snappedCap MB/day", style = MaterialTheme.typography.bodySmall, fontWeight = FontWeight.Bold)
                    }
                    Slider(
                        value = capDraft,
                        onValueChange = { capDraft = ((it.roundToInt() + 2) / 5 * 5).coerceIn(10, 200).toFloat() },
                        onValueChangeFinished = { viewModel.setDailyCapMb(capDraft.roundToInt()) },
                        valueRange = 10f..200f,
                    )
                    LinearProgressIndicator(
                        progress = { usageFraction },
                        modifier = Modifier.fillMaxWidth().height(6.dp),
                    )
                    Text(
                        text = String.format(
                            java.util.Locale.US,
                            "Cellular used today: %.2f / %d MB (%s)",
                            usedMb,
                            config.dailyCapMb,
                            if (meteredCell) "Metered Cellular" else "Wi-Fi / Unmetered",
                        ),
                        style = MaterialTheme.typography.labelSmall,
                        color = ext.muted,
                    )
                }

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("Unlimited on Wi-Fi", style = MaterialTheme.typography.bodySmall, fontWeight = FontWeight.Medium)
                        Text("Continue bridging on Wi-Fi even if cellular cap is hit", style = MaterialTheme.typography.labelSmall, color = ext.muted)
                    }
                    Switch(checked = config.unlimitedOnWifi, onCheckedChange = viewModel::setUnlimitedOnWifi)
                }

                var batDraft by androidx.compose.runtime.remember(config.batteryFloorPct) {
                    androidx.compose.runtime.mutableFloatStateOf(config.batteryFloorPct.toFloat())
                }
                Column(verticalArrangement = Arrangement.spacedBy(2.dp)) {
                    val snappedBat = ((batDraft.roundToInt() + 2) / 5 * 5).coerceIn(10, 50)
                    Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                        Text("Pause Below Battery", style = MaterialTheme.typography.bodySmall)
                        Text("$snappedBat%", style = MaterialTheme.typography.bodySmall, fontWeight = FontWeight.Bold)
                    }
                    Slider(
                        value = batDraft,
                        onValueChange = { batDraft = it },
                        onValueChangeFinished = { viewModel.setBatteryFloor(batDraft.roundToInt()) },
                        valueRange = 10f..50f,
                        steps = 7,
                    )
                }
            }
        }

        // 3. Bridge & DTN Carrier Queue Card (Step 6)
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
                    Text("DTN Carrier Queue & Impact", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    if (dtnSummary.sosCount > 0) {
                        Surface(color = ext.dangerSoft, shape = RoundedCornerShape(999.dp)) {
                            Text(
                                "${dtnSummary.sosCount} SOS",
                                color = ext.danger,
                                style = MaterialTheme.typography.labelSmall,
                                fontWeight = FontWeight.Bold,
                                modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp),
                            )
                        }
                    }
                }
                val activeCount = maxOf(dtnCount, dtnSummary.count)
                val usedKb = dtnSummary.totalBytes / 1024f
                val dtnCapFraction = (dtnSummary.totalBytes.toFloat() / com.mrgram.daemon.DtnSyncLoop.DEFAULT_MAX_OUTBOX_BYTES.toFloat()).coerceIn(0f, 1f)
                Text(
                    text = "Carrying $activeCount DTN ${if (activeCount == 1) "bundle" else "bundles"} · Helped deliver ${config.helpedDeliverCount} messages",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurface,
                )
                LinearProgressIndicator(
                    progress = { dtnCapFraction },
                    modifier = Modifier.fillMaxWidth().height(6.dp),
                )
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Text(
                        text = String.format(java.util.Locale.US, "%.1f KB / 8.0 MB buffered (Bloom 60s sync)", usedKb),
                        style = MaterialTheme.typography.labelSmall,
                        color = ext.muted,
                    )
                    if (activeCount > 0) {
                        Surface(
                            onClick = viewModel::clearDtnCache,
                            color = ext.dangerSoft,
                            shape = RoundedCornerShape(8.dp),
                        ) {
                            Text(
                                "Clear Cache",
                                color = ext.danger,
                                style = MaterialTheme.typography.labelSmall,
                                fontWeight = FontWeight.Bold,
                                modifier = Modifier.padding(horizontal = 10.dp, vertical = 5.dp),
                            )
                        }
                    }
                }
            }
        }
    }
}
