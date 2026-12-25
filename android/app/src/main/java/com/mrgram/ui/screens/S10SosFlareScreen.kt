package com.mrgram.ui.screens

import androidx.compose.animation.core.Animatable
import androidx.compose.animation.core.LinearEasing
import androidx.compose.animation.core.tween
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.gestures.detectTapGestures
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material.icons.filled.BatteryStd
import androidx.compose.material.icons.filled.LocationOn
import androidx.compose.material.icons.filled.Warning
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.FilterChip
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.daemon.DeviceTelemetry
import com.mrgram.data.local.entities.SosFlareEntity
import com.mrgram.data.repo.SosRepository
import com.mrgram.ui.components.SosGestureConfig
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import javax.inject.Inject

@HiltViewModel
class S10ViewModel @Inject constructor(
    private val sosRepository: SosRepository,
) : ViewModel() {
    val activeFlares: StateFlow<List<SosFlareEntity>> = sosRepository.observeActiveFlares()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), emptyList())

    private val _selectedCondition = MutableStateFlow("Medical")
    val selectedCondition: StateFlow<String> = _selectedCondition.asStateFlow()

    private val _telemetry = MutableStateFlow(sosRepository.readTelemetry())
    val telemetry: StateFlow<DeviceTelemetry> = _telemetry.asStateFlow()

    private val _broadcastNotice = MutableStateFlow<String?>(null)
    val broadcastNotice: StateFlow<String?> = _broadcastNotice.asStateFlow()

    fun refreshTelemetry() {
        _telemetry.value = sosRepository.readTelemetry()
    }

    fun selectCondition(condition: String) {
        _selectedCondition.value = condition
    }

    fun broadcastFlare() {
        viewModelScope.launch {
            runCatching {
                sosRepository.broadcastSosFlare(_selectedCondition.value)
            }.onSuccess { flare ->
                _telemetry.value = DeviceTelemetry(flare.latitude, flare.longitude, flare.batteryPct)
                _broadcastNotice.value = "Priority-0 SOS Flare (${flare.condition}) broadcast to mesh + DTN!"
            }.onFailure { err ->
                _broadcastNotice.value = err.message ?: "Unable to broadcast SOS"
            }
        }
    }

    fun acknowledgeAll() {
        viewModelScope.launch { sosRepository.acknowledgeAll() }
    }
}

@OptIn(ExperimentalMaterial3Api::class, ExperimentalLayoutApi::class)
@Composable
fun S10SosFlareScreen(
    onBack: () -> Unit,
    viewModel: S10ViewModel = hiltViewModel(),
) {
    val flares by viewModel.activeFlares.collectAsState()
    val condition by viewModel.selectedCondition.collectAsState()
    val telemetry by viewModel.telemetry.collectAsState()
    val notice by viewModel.broadcastNotice.collectAsState()
    val ext = MrGramTheme.colors
    val scope = rememberCoroutineScope()
    val holdProgress = remember { Animatable(0f) }
    var holdHint by remember { mutableStateOf(false) }

    LaunchedEffect(Unit) {
        viewModel.refreshTelemetry()
    }

    LaunchedEffect(holdHint) {
        if (holdHint) {
            delay(1800L)
            holdHint = false
        }
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("SOS Emergency Flare", fontWeight = FontWeight.Bold) },
                navigationIcon = {
                    IconButton(onClick = onBack) {
                        Icon(Icons.AutoMirrored.Filled.ArrowBack, contentDescription = "Back")
                    }
                },
                actions = {
                    if (flares.any { it.unread && !it.isMine }) {
                        TextButton(onClick = viewModel::acknowledgeAll) { Text("Acknowledge") }
                    }
                },
            )
        }
    ) { padding ->
        LazyColumn(
            modifier = Modifier.fillMaxSize().padding(padding).padding(horizontal = 16.dp),
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            item {
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    colors = CardDefaults.cardColors(containerColor = ext.dangerSoft),
                    border = BorderStroke(1.dp, ext.danger.copy(alpha = 0.4f)),
                    shape = RoundedCornerShape(16.dp),
                ) {
                    Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                        Text("Broadcast Priority-0 Flare", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold, color = ext.danger)
                        Text(
                            "Overtakes all queued chats/files, bypasses rate limits, and spreads across all nearby peers, Bridges, and DTN.",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurface,
                        )

                        FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            listOf("Medical", "Trapped", "Lost", "Safe").forEach { chip ->
                                FilterChip(
                                    selected = condition == chip,
                                    onClick = { viewModel.selectCondition(chip) },
                                    label = { Text(chip) },
                                )
                            }
                        }

                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(12.dp),
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                                Icon(Icons.Default.LocationOn, contentDescription = null, modifier = Modifier.size(16.dp), tint = ext.danger)
                                Text(telemetry.locationLabel, style = MaterialTheme.typography.labelMedium)
                            }
                            Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                                Icon(Icons.Default.BatteryStd, contentDescription = null, modifier = Modifier.size(16.dp), tint = ext.danger)
                                Text("Battery: ${telemetry.batteryLabel}", style = MaterialTheme.typography.labelMedium)
                            }
                        }

                        Surface(
                            color = ext.danger,
                            shape = RoundedCornerShape(12.dp),
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(52.dp)
                                .pointerInput(condition) {
                                    detectTapGestures(
                                        onPress = {
                                            holdHint = false
                                            val startedAt = System.currentTimeMillis()
                                            var triggered = false
                                            val job = scope.launch {
                                                holdProgress.snapTo(0f)
                                                holdProgress.animateTo(
                                                    1f,
                                                    tween(SosGestureConfig.HOLD_DURATION_MS.toInt(), easing = LinearEasing),
                                                )
                                                triggered = true
                                                viewModel.broadcastFlare()
                                            }
                                            val released = tryAwaitRelease()
                                            job.cancel()
                                            val held = System.currentTimeMillis() - startedAt
                                            scope.launch { holdProgress.snapTo(0f) }
                                            if (released && !triggered && !SosGestureConfig.shouldTriggerSos(held)) {
                                                holdHint = true
                                            }
                                        }
                                    )
                                },
                        ) {
                            Box(contentAlignment = Alignment.Center) {
                                Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                                    if (holdProgress.value > 0f) {
                                        CircularProgressIndicator(
                                            progress = { holdProgress.value },
                                            modifier = Modifier.size(18.dp),
                                            strokeWidth = 2.5.dp,
                                            color = MaterialTheme.colorScheme.onError,
                                        )
                                    } else {
                                        Icon(Icons.Default.Warning, contentDescription = null, tint = MaterialTheme.colorScheme.onError)
                                    }
                                    Text(
                                        "Hold 1.5s to Broadcast SOS ($condition)",
                                        color = MaterialTheme.colorScheme.onError,
                                        fontWeight = FontWeight.Bold,
                                    )
                                }
                            }
                        }

                        if (holdHint) {
                            Text("Keep holding for 1.5 seconds to send SOS Flare.", color = ext.danger, style = MaterialTheme.typography.labelSmall)
                        }
                        notice?.let {
                            Surface(color = ext.card, shape = RoundedCornerShape(8.dp), modifier = Modifier.fillMaxWidth()) {
                                Text(it, style = MaterialTheme.typography.bodySmall, fontWeight = FontWeight.SemiBold, modifier = Modifier.padding(10.dp))
                            }
                        }
                    }
                }
            }

            item {
                Text("Received Nearby Flares", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold)
            }

            if (flares.isEmpty()) {
                item {
                    Surface(color = ext.card, shape = RoundedCornerShape(12.dp), modifier = Modifier.fillMaxWidth()) {
                        Text(
                            "No active SOS flares within TTL.",
                            style = MaterialTheme.typography.bodySmall,
                            color = ext.muted,
                            modifier = Modifier.padding(14.dp),
                        )
                    }
                }
            } else {
                items(flares, key = { it.msgId }) { flare ->
                    FlareRowCard(flare)
                }
            }

            item { Spacer(modifier = Modifier.height(16.dp)) }
        }
    }
}

@Composable
private fun FlareRowCard(flare: SosFlareEntity) {
    val ext = MrGramTheme.colors
    val gpsText = if (flare.latitude != null && flare.longitude != null) {
        String.format(Locale.US, "%.5f, %.5f", flare.latitude, flare.longitude)
    } else {
        "GPS Unavailable"
    }
    val hopLabel = when {
        flare.isMine -> "My Broadcast"
        flare.minHops <= 1 -> "Direct (1 hop)"
        else -> "${flare.minHops} BT hops"
    }
    val timeLabel = SimpleDateFormat("HH:mm", Locale.getDefault()).format(Date(flare.timestamp * 1000L))

    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = ext.card),
        border = BorderStroke(1.dp, if (flare.unread) ext.danger else ext.cardBorder),
        shape = RoundedCornerShape(12.dp),
    ) {
        Column(modifier = Modifier.padding(12.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp), verticalAlignment = Alignment.CenterVertically) {
                    Surface(color = ext.dangerSoft, shape = RoundedCornerShape(6.dp)) {
                        Text(flare.condition, color = ext.danger, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Bold, modifier = Modifier.padding(horizontal = 8.dp, vertical = 2.dp))
                    }
                    Text(flare.senderName, style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                }
                Text("$hopLabel · $timeLabel", style = MaterialTheme.typography.labelSmall, color = ext.muted)
            }
            Text(
                "$gpsText · Battery ${if (flare.batteryPct in 0..100) "${flare.batteryPct}%" else "Unknown"}",
                style = MaterialTheme.typography.bodySmall,
                color = ext.muted,
            )
        }
    }
}
