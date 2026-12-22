package com.mrgram.ui.screens

import android.Manifest
import android.graphics.Bitmap
import android.graphics.Color
import android.util.Size
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.camera.core.CameraSelector
import androidx.camera.core.ImageAnalysis
import androidx.camera.core.Preview
import androidx.camera.lifecycle.ProcessCameraProvider
import androidx.camera.view.PreviewView
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Image
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.aspectRatio
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Tab
import androidx.compose.material3.TabRow
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.core.content.ContextCompat
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.viewModelScope
import com.google.zxing.BarcodeFormat
import com.google.zxing.BinaryBitmap
import com.google.zxing.MultiFormatReader
import com.google.zxing.PlanarYUVLuminanceSource
import com.google.zxing.common.HybridBinarizer
import com.google.zxing.qrcode.QRCodeWriter
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.ui.navigation.PermissionChecker
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.util.concurrent.Executors
import javax.inject.Inject

data class S9UiState(
    val myQrUri: String? = null,
    val myFingerprint: String = "",
    val myName: String = "",
    val pairError: String? = null,
    val isPairing: Boolean = false,
)

@HiltViewModel
class S9ViewModel @Inject constructor(
    private val identityRepository: IdentityRepository,
    private val chatRepository: ChatRepository,
    val permissionChecker: PermissionChecker,
) : ViewModel() {
    private val _state = MutableStateFlow(S9UiState())
    val state: StateFlow<S9UiState> = _state.asStateFlow()

    init {
        viewModelScope.launch {
            val id = identityRepository.getIdentity() ?: return@launch
            val uri = identityRepository.buildSignedQrUri()
            _state.update {
                it.copy(
                    myQrUri = uri,
                    myFingerprint = id.fingerprint,
                    myName = id.displayName,
                )
            }
        }
    }

    fun submitScannedQr(rawText: String, onPaired: (String) -> Unit) {
        if (_state.value.isPairing) return
        viewModelScope.launch {
            _state.update { it.copy(isPairing = true, pairError = null) }
            when (val res = chatRepository.pairFromQrUri(rawText)) {
                is QrPairResult.Success -> {
                    _state.update { it.copy(isPairing = false, pairError = null) }
                    onPaired(res.contact.userId)
                }
                is QrPairResult.Failure -> {
                    _state.update { it.copy(isPairing = false, pairError = res.reason) }
                }
            }
        }
    }

    fun clearError() {
        _state.update { it.copy(pairError = null) }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun S9QrContactScreen(
    initialTab: String,
    onBack: () -> Unit,
    onPaired: (String) -> Unit,
    viewModel: S9ViewModel = hiltViewModel(),
) {
    val state by viewModel.state.collectAsState()
    val ext = MrGramTheme.colors
    var selectedTab by remember(initialTab) {
        mutableIntStateOf(
            when (initialTab.lowercase()) {
                "myqr" -> 1
                "online" -> 2
                else -> 0
            }
        )
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("Add Contact / Offline QR") },
                navigationIcon = {
                    IconButton(onClick = onBack) {
                        Icon(Icons.AutoMirrored.Filled.ArrowBack, contentDescription = "Back")
                    }
                },
            )
        }
    ) { padding ->
        Column(modifier = Modifier.fillMaxSize().padding(padding)) {
            TabRow(selectedTabIndex = selectedTab) {
                Tab(selected = selectedTab == 0, onClick = { selectedTab = 0 }, text = { Text("Scan QR") })
                Tab(selected = selectedTab == 1, onClick = { selectedTab = 1 }, text = { Text("My QR") })
                Tab(selected = selectedTab == 2, onClick = { selectedTab = 2 }, text = { Text("Find Online") })
            }

            when (selectedTab) {
                0 -> ScanQrTab(
                    hasCameraPermissionInitially = viewModel.permissionChecker.snapshot().cameraGranted,
                    pairError = state.pairError,
                    onQrDetected = { viewModel.submitScannedQr(it, onPaired) },
                    onClearError = viewModel::clearError,
                )

                1 -> MyQrTab(
                    displayName = state.myName,
                    fingerprint = state.myFingerprint,
                    qrUri = state.myQrUri,
                )

                2 -> Column(
                    modifier = Modifier.fillMaxSize().padding(20.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp),
                ) {
                    Text("Online Handle Directory", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold)
                    Surface(color = ext.warningSoft, shape = RoundedCornerShape(12.dp), modifier = Modifier.fillMaxWidth()) {
                        Text(
                            "Offline Directory Lookup is wired to the Cloud Relay Server in Step 4 / Step 8. Use Scan QR or My QR to pair instantly with zero internet.",
                            color = ext.warning,
                            style = MaterialTheme.typography.bodySmall,
                            modifier = Modifier.padding(14.dp),
                        )
                    }
                }
            }
        }
    }
}

@Composable
private fun ScanQrTab(
    hasCameraPermissionInitially: Boolean,
    pairError: String?,
    onQrDetected: (String) -> Unit,
    onClearError: () -> Unit,
) {
    val ext = MrGramTheme.colors
    var hasCamera by remember { mutableStateOf(hasCameraPermissionInitially) }
    var manualUri by remember { mutableStateOf("") }
    var scanLocked by remember { mutableStateOf(false) }

    val launcher = rememberLauncherForActivityResult(ActivityResultContracts.RequestPermission()) { granted ->
        hasCamera = granted
    }

    LaunchedEffect(pairError) {
        if (pairError != null) scanLocked = false
    }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        if (hasCamera) {
            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .aspectRatio(1f),
            ) {
                OfflineQrCameraPreview(
                    onDecoded = { text ->
                        if (!scanLocked && text.startsWith("mrgram://v1/")) {
                            scanLocked = true
                            onQrDetected(text)
                        }
                    }
                )
            }
            Text("Point at another MrGram phone's QR code (works 100% offline in Airplane Mode).", style = MaterialTheme.typography.bodySmall, color = ext.muted)
        } else {
            Card(
                modifier = Modifier.fillMaxWidth(),
                colors = CardDefaults.cardColors(containerColor = ext.card),
                border = BorderStroke(1.dp, ext.cardBorder),
                shape = RoundedCornerShape(14.dp),
            ) {
                Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text("Camera Permission Needed", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    Text("Allow camera access to scan a peer's offline QR code, or paste their signed mrgram://v1/ URI below.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
                    Button(onClick = { launcher.launch(Manifest.permission.CAMERA) }) { Text("Enable Camera") }
                }
            }
        }

        pairError?.let {
            Surface(color = ext.dangerSoft, shape = RoundedCornerShape(10.dp), modifier = Modifier.fillMaxWidth()) {
                Text(it, color = ext.danger, style = MaterialTheme.typography.bodySmall, modifier = Modifier.padding(12.dp))
            }
        }

        OutlinedTextField(
            value = manualUri,
            onValueChange = {
                manualUri = it
                onClearError()
            },
            label = { Text("Paste mrgram://v1/... URI (optional)") },
            modifier = Modifier.fillMaxWidth(),
            maxLines = 3,
        )
        OutlinedButton(
            onClick = { onQrDetected(manualUri) },
            enabled = manualUri.trim().isNotEmpty(),
            modifier = Modifier.fillMaxWidth(),
        ) {
            Text("Verify & Pair Contact")
        }
    }
}

@Composable
private fun MyQrTab(
    displayName: String,
    fingerprint: String,
    qrUri: String?,
) {
    val ext = MrGramTheme.colors
    val clipboard = LocalClipboardManager.current
    var copied by remember { mutableStateOf(false) }
    var qrBitmap by remember { mutableStateOf<Bitmap?>(null) }

    LaunchedEffect(qrUri) {
        if (qrUri != null) {
            qrBitmap = withContext(Dispatchers.Default) { generateQrBitmap(qrUri, 640) }
        }
    }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(20.dp),
        horizontalAlignment = Alignment.CenterHorizontally,
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        Text(displayName.ifEmpty { "My Identity" }, style = MaterialTheme.typography.titleLarge, fontWeight = FontWeight.Bold)
        Card(
            colors = CardDefaults.cardColors(containerColor = androidx.compose.ui.graphics.Color.White),
            border = BorderStroke(1.dp, ext.cardBorder),
            shape = RoundedCornerShape(16.dp),
        ) {
            Box(modifier = Modifier.padding(16.dp), contentAlignment = Alignment.Center) {
                qrBitmap?.let { bmp ->
                    Image(bitmap = bmp.asImageBitmap(), contentDescription = "My MrGram QR Code", modifier = Modifier.fillMaxWidth(0.75f).aspectRatio(1f))
                } ?: Text("Generating signed QR…", color = ext.muted, modifier = Modifier.padding(48.dp))
            }
        }
        Text("Safety Fingerprint", style = MaterialTheme.typography.labelMedium, color = ext.muted)
        Text(fingerprint, fontFamily = FontFamily.Monospace, fontWeight = FontWeight.Bold, style = MaterialTheme.typography.titleSmall)
        Text("Signed with your Ed25519 key. Tampered QR codes are rejected automatically.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
        Spacer(modifier = Modifier.height(4.dp))
        OutlinedButton(
            onClick = {
                qrUri?.let {
                    clipboard.setText(AnnotatedString(it))
                    copied = true
                }
            },
            enabled = qrUri != null,
        ) {
            Text(if (copied) "Copied Signed URI" else "Copy Signed URI")
        }
    }
}

@Suppress("DEPRECATION")
@Composable
private fun OfflineQrCameraPreview(onDecoded: (String) -> Unit) {
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current
    val analyzerExecutor = remember { Executors.newSingleThreadExecutor() }
    val reader = remember { MultiFormatReader() }

    DisposableEffect(Unit) {
        onDispose { analyzerExecutor.shutdown() }
    }

    AndroidView(
        modifier = Modifier.fillMaxSize(),
        factory = { ctx ->
            val previewView = PreviewView(ctx)
            val cameraProviderFuture = ProcessCameraProvider.getInstance(ctx)
            cameraProviderFuture.addListener({
                val provider = cameraProviderFuture.get()
                val preview = Preview.Builder().build().also {
                    it.surfaceProvider = previewView.surfaceProvider
                }
                val analysis = ImageAnalysis.Builder()
                    .setTargetResolution(Size(640, 480))
                    .setBackpressureStrategy(ImageAnalysis.STRATEGY_KEEP_ONLY_LATEST)
                    .build()
                analysis.setAnalyzer(analyzerExecutor) { image ->
                    try {
                        val buffer = image.planes[0].buffer
                        val bytes = ByteArray(buffer.remaining())
                        buffer.get(bytes)
                        val source = PlanarYUVLuminanceSource(
                            bytes, image.width, image.height, 0, 0, image.width, image.height, false
                        )
                        val bitmap = BinaryBitmap(HybridBinarizer(source))
                        val result = reader.decodeWithState(bitmap)
                        onDecoded(result.text)
                    } catch (_: Exception) {
                        // No QR in frame yet
                    } finally {
                        reader.reset()
                        image.close()
                    }
                }
                try {
                    provider.unbindAll()
                    provider.bindToLifecycle(lifecycleOwner, CameraSelector.DEFAULT_BACK_CAMERA, preview, analysis)
                } catch (_: Exception) {
                    // Camera unavailable on device/emulator
                }
            }, ContextCompat.getMainExecutor(ctx))
            previewView
        },
    )
}

private fun generateQrBitmap(content: String, sizePx: Int): Bitmap {
    val matrix = QRCodeWriter().encode(content, BarcodeFormat.QR_CODE, sizePx, sizePx)
    val bitmap = Bitmap.createBitmap(sizePx, sizePx, Bitmap.Config.ARGB_8888)
    for (x in 0 until sizePx) {
        for (y in 0 until sizePx) {
            bitmap.setPixel(x, y, if (matrix[x, y]) Color.BLACK else Color.WHITE)
        }
    }
    return bitmap
}
