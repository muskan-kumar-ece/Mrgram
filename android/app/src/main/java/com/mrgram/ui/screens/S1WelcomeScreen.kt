package com.mrgram.ui.screens

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Key
import androidx.compose.material.icons.filled.Security
import androidx.compose.material.icons.filled.WifiOff
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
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
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import javax.inject.Inject

data class S1UiState(
    val displayName: String = "",
    val handle: String = "",
    val previewFingerprint: String = "Generating…",
    val draftMnemonic: String? = null,
    val isSubmitting: Boolean = false,
    val error: String? = null,
    val showRestoreDialog: Boolean = false,
    val restoreWords: String = "",
    val restoreError: String? = null,
) {
    val canSubmit: Boolean get() = displayName.trim().length in 2..32 && draftMnemonic != null && !isSubmitting
}

@HiltViewModel
class S1ViewModel @Inject constructor(
    private val identityRepository: IdentityRepository,
) : ViewModel() {
    private val _state = MutableStateFlow(S1UiState())
    val state: StateFlow<S1UiState> = _state.asStateFlow()

    init {
        generateDraftIdentity()
    }

    private fun generateDraftIdentity() {
        viewModelScope.launch {
            val (mnemonic, fp) = withContext(Dispatchers.Default) {
                val m = MnemonicHelper.generate12WordMnemonic()
                val d = CryptoManager.deriveIdentityFromMnemonic(m)
                m to d.fingerprint
            }
            _state.update { it.copy(draftMnemonic = mnemonic, previewFingerprint = fp) }
        }
    }

    fun onNameChange(value: String) {
        _state.update { it.copy(displayName = value.take(32), error = null) }
    }

    fun onHandleChange(value: String) {
        _state.update { it.copy(handle = value.take(32), error = null) }
    }

    fun createIdentity(onSuccess: () -> Unit) {
        val current = _state.value
        val mnemonic = current.draftMnemonic ?: return
        if (current.displayName.trim().length !in 2..32) {
            _state.update { it.copy(error = "Enter a nickname between 2 and 32 characters.") }
            return
        }
        viewModelScope.launch {
            _state.update { it.copy(isSubmitting = true, error = null) }
            try {
                identityRepository.createIdentity(
                    displayName = current.displayName,
                    handle = current.handle,
                    mnemonic = mnemonic,
                )
                onSuccess()
            } catch (e: Exception) {
                _state.update { it.copy(isSubmitting = false, error = e.message ?: "Failed to create identity") }
            }
        }
    }

    fun setRestoreDialogVisible(visible: Boolean) {
        _state.update { it.copy(showRestoreDialog = visible, restoreError = null) }
    }

    fun onRestoreWordsChange(value: String) {
        _state.update { it.copy(restoreWords = value, restoreError = null) }
    }

    fun restoreFromBackup(onSuccess: () -> Unit) {
        val current = _state.value
        val normalized = MnemonicHelper.normalize(current.restoreWords)
        val invalidWords = MnemonicHelper.findInvalidWords(normalized)
        if (invalidWords.isNotEmpty()) {
            _state.update { it.copy(restoreError = "Unknown word(s): ${invalidWords.joinToString(", ")}") }
            return
        }
        if (!MnemonicHelper.validate(normalized)) {
            _state.update { it.copy(restoreError = "Enter a valid 12-word BIP-39 recovery phrase.") }
            return
        }
        val trimmedName = current.displayName.trim()
        if (trimmedName.length == 1) {
            _state.update { it.copy(restoreError = "Nickname must be at least 2 characters (or leave blank).") }
            return
        }
        val effectiveName = trimmedName.ifEmpty { "MrGram User" }
        viewModelScope.launch {
            _state.update { it.copy(isSubmitting = true, restoreError = null) }
            try {
                identityRepository.restoreIdentity(
                    mnemonic = normalized,
                    displayName = effectiveName,
                    handle = current.handle,
                )
                _state.update { it.copy(showRestoreDialog = false, isSubmitting = false) }
                onSuccess()
            } catch (e: Exception) {
                _state.update { it.copy(isSubmitting = false, restoreError = e.message ?: "Restore failed") }
            }
        }
    }
}

@Composable
fun S1WelcomeScreen(
    onIdentityReady: () -> Unit,
    viewModel: S1ViewModel = hiltViewModel(),
) {
    val state by viewModel.state.collectAsState()
    val ext = MrGramTheme.colors

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(20.dp),
        verticalArrangement = Arrangement.spacedBy(16.dp),
    ) {
        Spacer(modifier = Modifier.height(8.dp))

        Surface(
            color = ext.primarySoft,
            shape = RoundedCornerShape(999.dp),
        ) {
            Row(
                modifier = Modifier.padding(horizontal = 12.dp, vertical = 6.dp),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                Icon(Icons.Default.WifiOff, contentDescription = null, modifier = Modifier.size(16.dp), tint = MaterialTheme.colorScheme.primary)
                Text("100% Offline Setup · Zero Internet Required", style = MaterialTheme.typography.labelMedium, color = MaterialTheme.colorScheme.primary)
            }
        }

        Text(
            text = "Welcome to MrGram",
            style = MaterialTheme.typography.headlineMedium,
            fontWeight = FontWeight.Bold,
        )
        Text(
            text = "Generate your encrypted offline mesh identity in seconds. Private keys never leave your device.",
            style = MaterialTheme.typography.bodyMedium,
            color = ext.muted,
        )

        OutlinedTextField(
            value = state.displayName,
            onValueChange = viewModel::onNameChange,
            label = { Text("Nickname (required)") },
            placeholder = { Text("e.g. Aarav") },
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
            supportingText = { Text("${state.displayName.trim().length}/32 characters (min 2)") },
        )

        OutlinedTextField(
            value = state.handle,
            onValueChange = viewModel::onHandleChange,
            label = { Text("@handle (optional, a–z / 0–9 / _)") },
            placeholder = { Text("For online discovery later") },
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )

        Card(
            modifier = Modifier.fillMaxWidth(),
            colors = CardDefaults.cardColors(containerColor = ext.card),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(14.dp),
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(6.dp)) {
                Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    Icon(Icons.Default.Security, contentDescription = null, tint = MaterialTheme.colorScheme.primary, modifier = Modifier.size(18.dp))
                    Text("Live Ed25519 + X25519 Fingerprint", style = MaterialTheme.typography.labelLarge, fontWeight = FontWeight.SemiBold)
                }
                Text(
                    text = state.previewFingerprint,
                    fontFamily = FontFamily.Monospace,
                    fontWeight = FontWeight.Bold,
                    style = MaterialTheme.typography.titleSmall,
                    color = MaterialTheme.colorScheme.onSurface,
                )
                Text(
                    text = "Stored inside Android Keystore. Used for offline QR verification and E2EE chats.",
                    style = MaterialTheme.typography.bodySmall,
                    color = ext.muted,
                )
            }
        }

        state.error?.let {
            Text(it, color = ext.danger, style = MaterialTheme.typography.bodySmall)
        }

        Spacer(modifier = Modifier.weight(1f))

        Button(
            onClick = { viewModel.createIdentity(onIdentityReady) },
            enabled = state.canSubmit,
            modifier = Modifier.fillMaxWidth().height(52.dp),
            shape = RoundedCornerShape(12.dp),
        ) {
            if (state.isSubmitting) {
                CircularProgressIndicator(modifier = Modifier.size(20.dp), strokeWidth = 2.dp, color = MaterialTheme.colorScheme.onPrimary)
            } else {
                Icon(Icons.Default.Key, contentDescription = null, modifier = Modifier.size(18.dp))
                Spacer(modifier = Modifier.size(8.dp))
                Text("Create Offline Identity", fontWeight = FontWeight.SemiBold)
            }
        }

        OutlinedButton(
            onClick = { viewModel.setRestoreDialogVisible(true) },
            modifier = Modifier.fillMaxWidth().height(48.dp),
            shape = RoundedCornerShape(12.dp),
        ) {
            Text("Restore 12-Word Backup")
        }
    }

    if (state.showRestoreDialog) {
        AlertDialog(
            onDismissRequest = { viewModel.setRestoreDialogVisible(false) },
            title = { Text("Restore Recovery Phrase") },
            text = {
                Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text(
                        "Enter your 12 BIP-39 words separated by spaces to regenerate the exact same keys.",
                        style = MaterialTheme.typography.bodySmall,
                        color = ext.muted,
                    )
                    OutlinedTextField(
                        value = state.restoreWords,
                        onValueChange = viewModel::onRestoreWordsChange,
                        placeholder = { Text("word1 word2 ... word12") },
                        minLines = 3,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    state.restoreError?.let {
                        Text(it, color = ext.danger, style = MaterialTheme.typography.bodySmall)
                    }
                }
            },
            confirmButton = {
                Button(onClick = { viewModel.restoreFromBackup(onIdentityReady) }) {
                    Text("Restore Keys")
                }
            },
            dismissButton = {
                TextButton(onClick = { viewModel.setRestoreDialogVisible(false) }) {
                    Text("Cancel")
                }
            },
        )
    }
}
