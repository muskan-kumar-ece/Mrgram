package com.mrgram

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.hilt.navigation.compose.hiltViewModel
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.mrgram.daemon.DaemonController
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

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent {
            MrGramTheme {
                Surface(
                    modifier = Modifier.fillMaxSize(),
                    color = MaterialTheme.colorScheme.background,
                ) {
                    val launchVm: LaunchViewModel = hiltViewModel()
                    val dest by launchVm.destination.collectAsState()
                    val lifecycleOwner = LocalLifecycleOwner.current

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
                        if (current is LaunchDestination.Resolved && current.route == Routes.MAIN_SHELL) {
                            daemonController.ensureMeshRunning()
                        }
                    }

                    when (val current = dest) {
                        LaunchDestination.Loading -> Box(
                            modifier = Modifier.fillMaxSize(),
                            contentAlignment = Alignment.Center,
                        ) { CircularProgressIndicator() }

                        is LaunchDestination.Resolved -> MrGramNavGraph(
                            startDestination = current.route,
                        )
                    }
                }
            }
        }
    }
}
