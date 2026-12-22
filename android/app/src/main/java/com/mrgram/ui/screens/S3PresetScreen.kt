package com.mrgram.ui.screens

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.RadioButton
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.daemon.DaemonController
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import javax.inject.Inject

enum class OnboardingPreset { STANDARD_BRIDGE, STRICT_OFFLINE }

@HiltViewModel
class S3ViewModel @Inject constructor(
    private val bridgeRepository: BridgeRepository,
    private val daemonController: DaemonController,
) : ViewModel() {
    private val _selected = MutableStateFlow(OnboardingPreset.STANDARD_BRIDGE)
    val selected: StateFlow<OnboardingPreset> = _selected.asStateFlow()

    fun selectPreset(preset: OnboardingPreset) {
        _selected.value = preset
    }

    fun confirmAndEnter(onDone: () -> Unit) {
        viewModelScope.launch {
            when (_selected.value) {
                OnboardingPreset.STANDARD_BRIDGE -> bridgeRepository.applyStandardPreset()
                OnboardingPreset.STRICT_OFFLINE -> bridgeRepository.applyStrictOfflinePreset()
            }
            daemonController.ensureMeshRunning()
            onDone()
        }
    }
}

@Composable
fun S3PresetScreen(
    onEnterMrGram: () -> Unit,
    viewModel: S3ViewModel = hiltViewModel(),
) {
    val selected by viewModel.selected.collectAsState()
    val ext = MrGramTheme.colors

    Column(
        modifier = Modifier.fillMaxSize().padding(20.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp),
    ) {
        Spacer(modifier = Modifier.height(8.dp))
        Text("Choose Your Mesh Mode", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)
        Text(
            "You can change bridge sharing, cellular limits, and battery floors anytime in Radar or Settings.",
            style = MaterialTheme.typography.bodyMedium,
            color = ext.muted,
        )

        PresetOptionCard(
            title = "Standard Mesh + Bridge",
            badge = "Recommended",
            description = "Relay E2EE text & SOS packets for nearby offline users when you have internet. Capped at 25 MB/day cellular; auto-pauses below 25% battery.",
            selected = selected == OnboardingPreset.STANDARD_BRIDGE,
            onClick = { viewModel.selectPreset(OnboardingPreset.STANDARD_BRIDGE) },
        )

        PresetOptionCard(
            title = "Strict Offline / Privacy Only",
            badge = null,
            description = "Never bridge strangers' traffic to the internet (bridgeMode = OFF). Only relays your own chats and emergency SOS flares.",
            selected = selected == OnboardingPreset.STRICT_OFFLINE,
            onClick = { viewModel.selectPreset(OnboardingPreset.STRICT_OFFLINE) },
        )

        Spacer(modifier = Modifier.weight(1f))

        Button(
            onClick = { viewModel.confirmAndEnter(onEnterMrGram) },
            modifier = Modifier.fillMaxWidth().height(52.dp),
            shape = RoundedCornerShape(12.dp),
        ) {
            Text("Enter MrGram", fontWeight = FontWeight.SemiBold)
        }
    }
}

@Composable
private fun PresetOptionCard(
    title: String,
    badge: String?,
    description: String,
    selected: Boolean,
    onClick: () -> Unit,
) {
    val ext = MrGramTheme.colors
    Card(
        modifier = Modifier.fillMaxWidth().clickable(onClick = onClick),
        colors = CardDefaults.cardColors(containerColor = if (selected) ext.primarySoft else ext.card),
        border = BorderStroke(
            width = if (selected) 2.dp else 1.dp,
            color = if (selected) MaterialTheme.colorScheme.primary else ext.cardBorder,
        ),
        shape = RoundedCornerShape(14.dp),
    ) {
        Row(
            modifier = Modifier.padding(14.dp),
            verticalAlignment = Alignment.Top,
            horizontalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            RadioButton(selected = selected, onClick = onClick)
            Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text(title, style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    badge?.let {
                        Surface(color = ext.successSoft, shape = RoundedCornerShape(999.dp)) {
                            Text(it, color = ext.success, style = MaterialTheme.typography.labelSmall, fontWeight = FontWeight.Bold, modifier = Modifier.padding(horizontal = 8.dp, vertical = 2.dp))
                        }
                    }
                }
                Text(description, style = MaterialTheme.typography.bodySmall, color = ext.muted)
            }
        }
    }
}
