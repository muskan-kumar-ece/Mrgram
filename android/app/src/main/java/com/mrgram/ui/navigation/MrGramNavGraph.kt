package com.mrgram.ui.navigation

import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.navigation.NavType
import androidx.navigation.compose.NavHost
import androidx.navigation.compose.composable
import androidx.navigation.compose.rememberNavController
import androidx.navigation.navArgument
import com.mrgram.ui.screens.MainShellScreen
import com.mrgram.ui.screens.S10SosFlareScreen
import com.mrgram.ui.screens.S1WelcomeScreen
import com.mrgram.ui.screens.S2PermissionsScreen
import com.mrgram.ui.screens.S3PresetScreen
import com.mrgram.ui.screens.S8ConversationScreen
import com.mrgram.ui.screens.S9QrContactScreen
import com.mrgram.ui.screens.StepPlaceholderScreen

sealed class DeepLinkTarget {
    data object Sos : DeepLinkTarget()
    data class Chat(val chatId: String) : DeepLinkTarget()

    companion object {
        fun fromIntentExtras(chatId: String?, openSos: Boolean): DeepLinkTarget? = when {
            openSos -> Sos
            !chatId.isNullOrBlank() -> Chat(chatId.trim())
            else -> null
        }

        fun toRoute(target: DeepLinkTarget): String = when (target) {
            Sos -> Routes.S10_SOS
            is Chat -> Routes.s8(target.chatId)
        }
    }
}

@Composable
fun MrGramNavGraph(
    startDestination: String,
    pendingDeepLink: DeepLinkTarget? = null,
    onDeepLinkConsumed: () -> Unit = {},
) {
    val navController = rememberNavController()

    // If BLE permission is revoked while app is backgrounded, warm resume redirects straight to S2.
    LaunchedEffect(startDestination) {
        val currentRoute = navController.currentBackStackEntry?.destination?.route
        if (startDestination == Routes.s2(returning = true) && currentRoute != Routes.S2_PERMISSIONS) {
            navController.navigate(Routes.s2(returning = true)) {
                popUpTo(0) { inclusive = true }
            }
        }
    }

    // Consume incoming notification deep-links once the user is cleared into MAIN_SHELL.
    LaunchedEffect(startDestination, pendingDeepLink) {
        if (startDestination == Routes.MAIN_SHELL && pendingDeepLink != null) {
            navController.navigate(DeepLinkTarget.toRoute(pendingDeepLink)) {
                launchSingleTop = true
            }
            onDeepLinkConsumed()
        }
    }

    NavHost(navController = navController, startDestination = startDestination) {
        composable(Routes.S1_WELCOME) {
            S1WelcomeScreen(
                onIdentityReady = {
                    navController.navigate(Routes.s2(returning = false)) {
                        popUpTo(Routes.S1_WELCOME) { inclusive = true }
                    }
                }
            )
        }

        composable(
            route = Routes.S2_PERMISSIONS,
            arguments = listOf(navArgument("returning") { type = NavType.BoolType; defaultValue = false }),
        ) { backStack ->
            val returning = backStack.arguments?.getBoolean("returning") ?: false
            S2PermissionsScreen(
                returning = returning,
                onContinue = {
                    val target = if (returning) Routes.MAIN_SHELL else Routes.S3_PRESET
                    navController.navigate(target) {
                        popUpTo(0) { inclusive = true }
                    }
                },
            )
        }

        composable(Routes.S3_PRESET) {
            S3PresetScreen(
                onEnterMrGram = {
                    navController.navigate(Routes.MAIN_SHELL) {
                        popUpTo(0) { inclusive = true }
                    }
                }
            )
        }

        composable(Routes.MAIN_SHELL) {
            MainShellScreen(
                onOpenQrScan = { navController.navigate(Routes.s9("scan")) },
                onOpenMyQr = { navController.navigate(Routes.s9("myqr")) },
                onOpenChat = { chatId -> navController.navigate(Routes.s8(chatId)) },
                onOpenSos = { navController.navigate(Routes.S10_SOS) },
                onOpenLoraSetup = { navController.navigate(Routes.S12_LORA) },
            )
        }

        composable(
            route = Routes.S9_QR_CONTACT,
            arguments = listOf(navArgument("tab") { type = NavType.StringType; defaultValue = "scan" }),
        ) { backStack ->
            val tab = backStack.arguments?.getString("tab") ?: "scan"
            S9QrContactScreen(
                initialTab = tab,
                onBack = { navController.popBackStack() },
                onPaired = { contactId ->
                    navController.navigate(Routes.s8(contactId)) {
                        popUpTo(Routes.S9_QR_CONTACT) { inclusive = true }
                    }
                },
            )
        }

        composable(
            route = Routes.S8_CONVERSATION,
            arguments = listOf(navArgument("chatId") { type = NavType.StringType }),
        ) {
            S8ConversationScreen(
                onBack = { navController.popBackStack() },
                onOpenTrace = { msgId -> navController.navigate(Routes.s11(msgId)) },
            )
        }

        composable(Routes.S10_SOS) {
            S10SosFlareScreen(
                onBack = { navController.popBackStack() },
            )
        }

        composable(
            route = Routes.S11_ROUTE_TRACE,
            arguments = listOf(navArgument("msgId") { type = NavType.StringType }),
        ) { backStack ->
            val msgId = backStack.arguments?.getString("msgId").orEmpty()
            StepPlaceholderScreen(
                title = "Route Trace (S11)",
                subtitle = "Message ID: ${msgId.take(12)}… — Full chronological hop timeline & file chunk resume sheet arrive in Step 5 / Step 7.",
                onBack = { navController.popBackStack() },
            )
        }

        composable(Routes.S12_LORA) {
            StepPlaceholderScreen(
                title = "LoRa Hardware Setup (S12)",
                subtitle = "Optional USB-OTG / BLE SX1262 LoRa transceiver setup is implemented in Step 8.",
                onBack = { navController.popBackStack() },
            )
        }
    }
}
