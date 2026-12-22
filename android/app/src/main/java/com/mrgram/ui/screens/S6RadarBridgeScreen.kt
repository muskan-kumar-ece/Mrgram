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
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.StateFlow
import javax.inject.Inject
import kotlin.math.cos
import kotlin.math.sin

@HiltViewModel
class S6ViewModel @Inject constructor(
    meshRepository: MeshRepository,
) : ViewModel() {
    val nearbyPeers: StateFlow<List<NearbyPeer>> = meshRepository.nearbyPeers
    val meshRunning: StateFlow<Boolean> = meshRepository.meshRunning
    val bluetoothEnabled: StateFlow<Boolean> = meshRepository.bluetoothEnabled
}

/**
 * Step 2 Mesh Radar showing live BLE peers discovered by MeshDaemonService (no direct radio calls in UI).
 * Bridge sliders arrive in Step 4; DTN carrier stats arrive in Step 6.
 */
@Composable
fun S6RadarBridgeScreen(
    viewModel: S6ViewModel = hiltViewModel(),
) {
    val peers by viewModel.nearbyPeers.collectAsState()
    val running by viewModel.meshRunning.collectAsState()
    val btOn by viewModel.bluetoothEnabled.collectAsState()
    val ext = MrGramTheme.colors
    val primary = MaterialTheme.colorScheme.primary

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        Text("Mesh Radar & Bridge", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)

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
                    val (label, bg, fg) = when {
                        !btOn -> Triple("Bluetooth Off", ext.dangerSoft, ext.danger)
                        running -> Triple("Active · ${peers.size} peers", ext.successSoft, ext.success)
                        else -> Triple("Starting…", ext.warningSoft, ext.warning)
                    }
                    Surface(color = bg, shape = RoundedCornerShape(999.dp)) {
                        Text(label, color = fg, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Bold, modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp))
                    }
                }

                Canvas(modifier = Modifier.fillMaxWidth().height(180.dp)) {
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
                    // Self node
                    drawCircle(color = primary, radius = 12f, center = center)

                    // Nearby peers plotted by RSSI strength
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
                                Text(if (peer.isBridge) "Bridge (${peer.bridgeHopCount} hops)" else "Direct 1-hop BLE", style = MaterialTheme.typography.labelSmall, color = ext.muted)
                            }
                            Surface(color = ext.successSoft, shape = RoundedCornerShape(6.dp)) {
                                Text("${peer.rssi} dBm", color = ext.success, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Bold, modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp))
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
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                Text("Volunteer Bridge Controls", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                Text("Mode toggle, daily cellular MB cap, and battery floor controls activate with the Cloud Relay Server in Step 4.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
            }
        }

        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(14.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                Text("DTN Carrier Queue", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                Text("Store-carry-forward Bloom sync bundles and delivery stats activate in Step 6.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
            }
        }
    }
}
