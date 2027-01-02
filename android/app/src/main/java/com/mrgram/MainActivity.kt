package com.mrgram

import android.content.Intent
import android.graphics.Color as AndroidColor
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.SystemBarStyle
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.foundation.background
import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.systemBarsPadding
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.mrgram.daemon.DaemonController
import com.mrgram.ui.navigation.DeepLinkTarget
import com.mrgram.ui.navigation.LaunchDestination
import com.mrgram.ui.navigation.LaunchViewModel
import com.mrgram.ui.navigation.MrGramNavGraph
import com.mrgram.ui.navigation.Routes
import com.mrgram.ui.theme.MrGramTheme
import dagger.hilt.android.AndroidEntryPoint
import javax.inject.Inject

@AndroidEntryPoint
class MainActivity : ComponentActivity() {
    @Inject lateinit var daemonController: DaemonController

    private val pendingDeepLink = mutableStateOf<DeepLinkTarget?>(null)

    override fun onCreate(savedInstanceState: Bundle?) {
        enableEdgeToEdge()
        super.onCreate(savedInstanceState)
        pendingDeepLink.value = DeepLinkTarget.fromIntentExtras(
            chatId = intent?.getStringExtra("chat_id"),
            openSos = intent?.getBooleanExtra("open_sos", false) ?: false,
        )

        setContent {
            val isDark = isSystemInDarkTheme()
            DisposableEffect(isDark) {
                enableEdgeToEdge(
                    statusBarStyle = if (isDark) {
                        SystemBarStyle.dark(AndroidColor.TRANSPARENT)
                    } else {
                        SystemBarStyle.light(AndroidColor.TRANSPARENT, AndroidColor.TRANSPARENT)
                    },
                    navigationBarStyle = if (isDark) {
                        SystemBarStyle.dark(AndroidColor.TRANSPARENT)
                    } else {
                        SystemBarStyle.light(AndroidColor.TRANSPARENT, AndroidColor.TRANSPARENT)
                    },
                )
                onDispose {}
            }

            MrGramTheme(darkTheme = isDark) {
                Box(
                    modifier = Modifier
                        .fillMaxSize()
                        .background(MaterialTheme.colorScheme.background),
                ) {
                    Surface(
                        modifier = Modifier
                            .fillMaxSize()
                            .systemBarsPadding(),
                        color = MaterialTheme.colorScheme.background,
                    ) {
                    val launchVm: LaunchViewModel = hiltViewModel()
                    val dest by launchVm.destination.collectAsState()
                    val lifecycleOwner = LocalLifecycleOwner.current
                    val deepLink by pendingDeepLink
                    var initialStartRoute by remember { mutableStateOf<String?>(null) }

                    DisposableEffect(lifecycleOwner) {
                        val observer = LifecycleEventObserver { _, event ->
                            if (event == Lifecycle.Event.ON_RESUME) {
                                launchVm.resolveStartDestination()
                            }
                        }
                        lifecycleOwner.lifecycle.addObserver(observer)
                        onDispose { lifecycleOwner.lifecycle.removeObserver(observer) }
                    }

                    LaunchedEffect(dest) {
                        val current = dest
                        if (current is LaunchDestination.Resolved) {
                            if (initialStartRoute == null) {
                                initialStartRoute = current.route
                            }
                            if (current.route == Routes.MAIN_SHELL) {
                                daemonController.ensureMeshRunning()
                            }
                        }
                    }

                    val startRoute = initialStartRoute
                    if (startRoute == null) {
                        Box(
                            modifier = Modifier.fillMaxSize(),
                            contentAlignment = Alignment.Center,
                        ) { CircularProgressIndicator() }
                    } else {
                        val revokedBleRedirect = (dest as? LaunchDestination.Resolved)?.route == Routes.s2(returning = true)
                        MrGramNavGraph(
                            startDestination = startRoute,
                            revokedBleRedirect = revokedBleRedirect,
                            pendingDeepLink = deepLink,
                            onDeepLinkConsumed = { pendingDeepLink.value = null },
                        )
                    }
                    }
                }
            }
        }
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        pendingDeepLink.value = DeepLinkTarget.fromIntentExtras(
            chatId = intent.getStringExtra("chat_id"),
            openSos = intent.getBooleanExtra("open_sos", false),
        )
    }
}
