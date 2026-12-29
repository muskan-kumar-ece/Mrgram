package com.mrgram.ui.screens

import android.Manifest
import android.content.Intent
import android.graphics.Bitmap
import android.graphics.Color
import android.net.Uri
import android.provider.Settings
import android.util.Size
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.camera.core.CameraSelector
import androidx.camera.core.ImageAnalysis
import androidx.camera.core.Preview
import androidx.camera.core.resolutionselector.ResolutionSelector
import androidx.camera.core.resolutionselector.ResolutionStrategy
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
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.ViewModel
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.viewModelScope
import com.google.zxing.BarcodeFormat
import com.google.zxing.BinaryBitmap
import com.google.zxing.DecodeHintType
import com.google.zxing.EncodeHintType
import com.google.zxing.MultiFormatReader
import com.google.zxing.PlanarYUVLuminanceSource
import com.google.zxing.common.HybridBinarizer
import com.google.zxing.qrcode.QRCodeWriter
import com.google.zxing.qrcode.decoder.ErrorCorrectionLevel
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.DirectoryRepository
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
    val myQrError: String? = null,
    val myFingerprint: String = "",
    val myName: String = "",
    val pairError: String? = null,
    val airGapNotice: String? = null,
    val isPairing: Boolean = false,
    val onlineSearchError: String? = null,
    val isSearchingOnline: Boolean = false,
)

@HiltViewModel
class S9ViewModel @Inject constructor(
    private val identityRepository: IdentityRepository,
    private val chatRepository: ChatRepository,
    val permissionChecker: PermissionChecker,
    private val directoryRepository: DirectoryRepository,
) : ViewModel() {
    private val _state = MutableStateFlow(S9UiState())
    val state: StateFlow<S9UiState> = _state.asStateFlow()

    init {
        loadMyQr()
    }

    fun loadMyQr() {
        viewModelScope.launch {
            try {
                val id = identityRepository.getIdentity()
                if (id == null) {
                    _state.update { it.copy(myQrError = "Create your offline identity first on the Welcome screen.") }
                    return@launch
                }
                val uri = identityRepository.buildSignedQrUri()
                _state.update {
                    it.copy(
                        myQrUri = uri,
                        myQrError = null,
                        myFingerprint = id.fingerprint,
                        myName = id.displayName,
                    )
                }
            } catch (e: Exception) {
                _state.update {
                    it.copy(
                        myQrUri = null,
                        myQrError = e.message ?: "Unable to unlock private keys from Android Keystore.",
                    )
                }
            }
        }
    }

    fun submitScannedQr(rawText: String, onPaired: (String) -> Unit) {
        if (_state.value.isPairing) return
        viewModelScope.launch {
            _state.update { it.copy(isPairing = true, pairError = null, airGapNotice = null) }
            if (com.mrgram.core.protocol.AirGapQrCodec.isPacketQrUri(rawText)) {
                when (val res = chatRepository.ingestAirGapPacketUri(rawText)) {
                    is com.mrgram.data.repo.AirGapIngestResult.DeliveredToMe -> {
                        _state.update { it.copy(isPairing = false, airGapNotice = "Decrypted Air-Gap message from ${res.senderName}") }
                        onPaired(res.chatId)
                    }
                    is com.mrgram.data.repo.AirGapIngestResult.ChannelDelivered -> {
                        _state.update { it.copy(isPairing = false, airGapNotice = "Decrypted Air-Gap post for #${res.topic}") }
                    }
                    is com.mrgram.data.repo.AirGapIngestResult.ParkedForRelay -> {
                        _state.update {
                            it.copy(
                                isPairing = false,
                                airGapNotice = if (res.newlyParked) {
                                    "Air-Gap QR bundle (${res.msgId.take(8)}…) parked in DTN courier queue."
                                } else {
                                    "Air-Gap QR bundle (${res.msgId.take(8)}…) already queued for relay."
                                },
                            )
                        }
                    }
                    is com.mrgram.data.repo.AirGapIngestResult.AlreadyCarried -> {
                        _state.update {
                            it.copy(
                                isPairing = false,
                                airGapNotice = "Air-Gap QR bundle (${res.msgId.take(8)}…) already processed/queued for relay.",
                            )
                        }
                    }
                    is com.mrgram.data.repo.AirGapIngestResult.Rejected -> {
                        _state.update { it.copy(isPairing = false, pairError = res.reason) }
                    }
                }
                return@launch
            }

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

    fun findOnlineByHandle(handle: String, onPaired: (String) -> Unit) {
        if (_state.value.isSearchingOnline) return
        viewModelScope.launch {
            _state.update { it.copy(isSearchingOnline = true, onlineSearchError = null) }
            directoryRepository.lookupAndAddContact(handle)
                .onSuccess { contact ->
                    _state.update { it.copy(isSearchingOnline = false, onlineSearchError = null) }
                    onPaired(contact.userId)
                }
                .onFailure { err ->
                    _state.update {
                        it.copy(
                            isSearchingOnline = false,
                            onlineSearchError = err.message ?: "Unable to find @$handle",
                        )
                    }
                }
        }
    }

    fun clearError() {
        _state.update { it.copy(pairError = null, airGapNotice = null, onlineSearchError = null) }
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
                    permissionChecker = viewModel.permissionChecker,
                    pairError = state.pairError,
                    airGapNotice = state.airGapNotice,
                    onQrDetected = { viewModel.submitScannedQr(it, onPaired) },
                    onClearError = viewModel::clearError,
                )

                1 -> MyQrTab(
                    displayName = state.myName,
                    fingerprint = state.myFingerprint,
                    qrUri = state.myQrUri,
                    qrError = state.myQrError,
                    onRetry = viewModel::loadMyQr,
                )

                2 -> OnlineDirectoryTab(
                    isSearching = state.isSearchingOnline,
                    searchError = state.onlineSearchError,
                    onSearch = { handle -> viewModel.findOnlineByHandle(handle, onPaired) },
                    onClearError = viewModel::clearError,
                )
            }
        }
    }
}

@Composable
private fun OnlineDirectoryTab(
    isSearching: Boolean,
    searchError: String?,
    onSearch: (String) -> Unit,
    onClearError: () -> Unit,
) {
    val ext = MrGramTheme.colors
    var handleInput by remember { mutableStateOf("") }

    Column(
        modifier = Modifier.fillMaxSize().padding(20.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        Text("Online Handle Directory", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold)
        Text(
            "Look up a contact's @handle on your Cloud Relay Server to cache their Ed25519/X25519 keys for both online and offline chats.",
            style = MaterialTheme.typography.bodySmall,
            color = ext.muted,
        )
        OutlinedTextField(
            value = handleInput,
            onValueChange = {
                handleInput = it
                onClearError()
            },
            label = { Text("@handle") },
            placeholder = { Text("alice_camp") },
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )
        Button(
            onClick = { onSearch(handleInput) },
            enabled = handleInput.trim().isNotEmpty() && !isSearching,
            modifier = Modifier.fillMaxWidth(),
        ) {
            Text(if (isSearching) "Looking up…" else "Lookup & Add E2EE Contact")
        }
        searchError?.let { err ->
            Surface(color = ext.dangerSoft, shape = RoundedCornerShape(10.dp), modifier = Modifier.fillMaxWidth()) {
                Text(err, color = ext.danger, style = MaterialTheme.typography.bodySmall, modifier = Modifier.padding(12.dp))
            }
        }
    }
}

@Composable
private fun ScanQrTab(
    permissionChecker: PermissionChecker,
    pairError: String?,
    airGapNotice: String?,
    onQrDetected: (String) -> Unit,
    onClearError: () -> Unit,
) {
    val ext = MrGramTheme.colors
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current
    var hasCamera by remember { mutableStateOf(permissionChecker.snapshot().cameraGranted) }
    var deniedOnce by remember { mutableStateOf(false) }
    var manualUri by remember { mutableStateOf("") }
    var scanLocked by remember { mutableStateOf(false) }
    var lastHandledUri by remember { mutableStateOf("") }
    var lastHandledAtMs by remember { mutableStateOf(0L) }

    DisposableEffect(lifecycleOwner) {
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                hasCamera = permissionChecker.snapshot().cameraGranted
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose { lifecycleOwner.lifecycle.removeObserver(observer) }
    }

    val launcher = rememberLauncherForActivityResult(ActivityResultContracts.RequestPermission()) { granted ->
        hasCamera = granted
        if (!granted) deniedOnce = true
    }

    LaunchedEffect(pairError, airGapNotice) {
        if (pairError != null || airGapNotice != null) scanLocked = false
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
                        val nowMs = System.currentTimeMillis()
                        val debounced = text == lastHandledUri && (nowMs - lastHandledAtMs) < 3_000L
                        val supported = text.startsWith("mrgram://v1/") || com.mrgram.core.protocol.AirGapQrCodec.isPacketQrUri(text)
                        if (!scanLocked && !debounced && supported) {
                            scanLocked = true
                            lastHandledUri = text
                            lastHandledAtMs = nowMs
                            onQrDetected(text)
                        }
                    }
                )
            }
            Text("Point at a MrGram Contact QR (mrgram://v1/) or Air-Gap Bundle QR (mrgram://pkt/). Works 100% offline.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
        } else {
            Card(
                modifier = Modifier.fillMaxWidth(),
                colors = CardDefaults.cardColors(containerColor = ext.card),
                border = BorderStroke(1.dp, ext.cardBorder),
                shape = RoundedCornerShape(14.dp),
            ) {
                Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text("Camera Permission Needed", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.Bold)
                    Text("Allow camera access to scan a peer's offline QR code or Air-Gap packet QR, or paste its mrgram:// URI below.", style = MaterialTheme.typography.bodySmall, color = ext.muted)
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        Button(onClick = { launcher.launch(Manifest.permission.CAMERA) }) { Text("Enable Camera") }
                        if (deniedOnce) {
                            OutlinedButton(onClick = {
                                val intent = Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS).apply {
                                    data = Uri.fromParts("package", context.packageName, null)
                                }
                                runCatching { context.startActivity(intent) }
                            }) { Text("Open Settings") }
                        }
                    }
                }
            }
        }

        airGapNotice?.let {
            Surface(color = ext.successSoft, shape = RoundedCornerShape(10.dp), modifier = Modifier.fillMaxWidth()) {
                Text(it, color = ext.success, style = MaterialTheme.typography.bodySmall, modifier = Modifier.padding(12.dp))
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
            label = { Text("Paste mrgram://v1/... or mrgram://pkt/... URI") },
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
    qrError: String?,
    onRetry: () -> Unit,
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
        if (qrError != null) {
            Surface(color = ext.dangerSoft, shape = RoundedCornerShape(12.dp), modifier = Modifier.fillMaxWidth()) {
                Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text("Unable to Generate QR", color = ext.danger, fontWeight = FontWeight.Bold)
                    Text(qrError, color = ext.danger, style = MaterialTheme.typography.bodySmall)
                    OutlinedButton(onClick = onRetry) { Text("Retry") }
                }
            }
            return@Column
        }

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

@Composable
private fun OfflineQrCameraPreview(onDecoded: (String) -> Unit) {
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current
    val mainExecutor = remember(context) { ContextCompat.getMainExecutor(context) }
    val analyzerExecutor = remember { Executors.newSingleThreadExecutor() }
    val reader = remember {
        MultiFormatReader().apply {
            setHints(mapOf(DecodeHintType.POSSIBLE_FORMATS to listOf(BarcodeFormat.QR_CODE)))
        }
    }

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
                val resolutionSelector = ResolutionSelector.Builder()
                    .setResolutionStrategy(
                        ResolutionStrategy(Size(640, 480), ResolutionStrategy.FALLBACK_RULE_CLOSEST_HIGHER_THEN_LOWER)
                    )
                    .build()
                val analysis = ImageAnalysis.Builder()
                    .setResolutionSelector(resolutionSelector)
                    .setBackpressureStrategy(ImageAnalysis.STRATEGY_KEEP_ONLY_LATEST)
                    .build()
                analysis.setAnalyzer(analyzerExecutor) { image ->
                    try {
                        val plane = image.planes[0]
                        val width = image.width
                        val height = image.height
                        val rowStride = plane.rowStride
                        val pixelStride = plane.pixelStride
                        val yBytes = extractTightYPlane(plane.buffer, width, height, rowStride, pixelStride)
                        val source = PlanarYUVLuminanceSource(
                            yBytes, width, height, 0, 0, width, height, false
                        )
                        val bitmap = BinaryBitmap(HybridBinarizer(source))
                        val result = reader.decodeWithState(bitmap)
                        val decodedText = result.text
                        if (decodedText != null) {
                            mainExecutor.execute { onDecoded(decodedText) }
                        }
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
            }, mainExecutor)
            previewView
        },
    )
}

/**
 * Normalizes Android YUV_420_888 plane 0 (respecting rowStride/pixelStride padding)
 * into a tightly packed width * height luminance byte array for ZXing.
 */
private fun extractTightYPlane(
    buffer: java.nio.ByteBuffer,
    width: Int,
    height: Int,
    rowStride: Int,
    pixelStride: Int,
): ByteArray {
    buffer.rewind()
    if (rowStride == width && pixelStride == 1 && buffer.remaining() >= width * height) {
        return ByteArray(width * height).also { buffer.get(it) }
    }
    val out = ByteArray(width * height)
    val rowBuffer = ByteArray(rowStride)
    for (row in 0 until height) {
        val toRead = minOf(rowStride, buffer.remaining())
        buffer.get(rowBuffer, 0, toRead)
        val outOffset = row * width
        if (pixelStride == 1) {
            System.arraycopy(rowBuffer, 0, out, outOffset, minOf(width, toRead))
        } else {
            for (col in 0 until width) {
                val srcIdx = col * pixelStride
                out[outOffset + col] = if (srcIdx < toRead) rowBuffer[srcIdx] else 0
            }
        }
    }
    return out
}

internal fun generateQrBitmap(content: String, sizePx: Int): Bitmap {
    val hints = mapOf(
        EncodeHintType.ERROR_CORRECTION to ErrorCorrectionLevel.M,
        EncodeHintType.MARGIN to 2,
    )
    val matrix = QRCodeWriter().encode(content, BarcodeFormat.QR_CODE, sizePx, sizePx, hints)
    val bitmap = Bitmap.createBitmap(sizePx, sizePx, Bitmap.Config.ARGB_8888)
    for (x in 0 until sizePx) {
        for (y in 0 until sizePx) {
            bitmap.setPixel(x, y, if (matrix[x, y]) Color.BLACK else Color.WHITE)
        }
    }
    return bitmap
}
