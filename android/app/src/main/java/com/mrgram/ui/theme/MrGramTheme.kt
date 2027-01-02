package com.mrgram.ui.theme

import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.darkColorScheme
import androidx.compose.material3.lightColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.runtime.CompositionLocalProvider
import androidx.compose.runtime.staticCompositionLocalOf
import androidx.compose.ui.graphics.Color

data class MrGramExtendedColors(
    val success: Color,
    val successSoft: Color,
    val warning: Color,
    val warningSoft: Color,
    val danger: Color,
    val dangerSoft: Color,
    val primarySoft: Color,
    val card: Color,
    val cardBorder: Color,
    val muted: Color,
)

private val LightExtended = MrGramExtendedColors(
    success = Color(0xFF3E6E52),
    successSoft = Color(0xFFEEEEEC),
    warning = Color(0xFF8C6223),
    warningSoft = Color(0xFFEEEEEC),
    danger = Color(0xFFB33636),
    dangerSoft = Color(0x14B33636),
    primarySoft = Color(0xFFECECE8),
    card = Color(0xFFFCFCFA),
    cardBorder = Color(0xFFDEDEDA),
    muted = Color(0xFF5C5C58),
)

private val DarkExtended = MrGramExtendedColors(
    success = Color(0xFF6B9E7B),
    successSoft = Color(0xFF202022),
    warning = Color(0xFFC29B61),
    warningSoft = Color(0xFF202022),
    danger = Color(0xFFC94444),
    dangerSoft = Color(0x1CC94444),
    primarySoft = Color(0xFF232326),
    card = Color(0xFF18181A),
    cardBorder = Color(0xFF2A2A2D),
    muted = Color(0xFF9E9E98),
)

val LocalMrGramColors = staticCompositionLocalOf { LightExtended }

private val LightColorScheme = lightColorScheme(
    primary = Color(0xFF1C1D1B),
    onPrimary = Color.White,
    primaryContainer = Color(0xFFE6E6E2),
    onPrimaryContainer = Color(0xFF181816),
    secondary = Color(0xFF4F4F4B),
    onSecondary = Color.White,
    secondaryContainer = Color(0xFFE4E4DF),
    onSecondaryContainer = Color(0xFF181816),
    tertiary = Color(0xFF5C5C58),
    onTertiary = Color.White,
    tertiaryContainer = Color(0xFFEAEAE6),
    onTertiaryContainer = Color(0xFF181816),
    background = Color(0xFFF6F6F3),
    onBackground = Color(0xFF181816),
    surface = Color.White,
    onSurface = Color(0xFF181816),
    surfaceVariant = Color(0xFFECECE8),
    onSurfaceVariant = Color(0xFF5C5C58),
    surfaceContainerLowest = Color.White,
    surfaceContainerLow = Color(0xFFF9F9F7),
    surfaceContainer = Color(0xFFF2F2EE),
    surfaceContainerHigh = Color(0xFFEBEBE6),
    surfaceContainerHighest = Color(0xFFE4E4DF),
    outline = Color(0xFFCFCFC9),
    outlineVariant = Color(0xFFE2E2DC),
    error = Color(0xFFB33636),
    onError = Color.White,
)

private val DarkColorScheme = darkColorScheme(
    primary = Color(0xFFEDEDEA),
    onPrimary = Color(0xFF121213),
    primaryContainer = Color(0xFF2D2D30),
    onPrimaryContainer = Color(0xFFF2F2EE),
    secondary = Color(0xFFB8B8B2),
    onSecondary = Color(0xFF18181A),
    secondaryContainer = Color(0xFF2A2A2D),
    onSecondaryContainer = Color(0xFFF2F2EE),
    tertiary = Color(0xFFA0A09A),
    onTertiary = Color(0xFF18181A),
    tertiaryContainer = Color(0xFF262629),
    onTertiaryContainer = Color(0xFFEAEAE6),
    background = Color(0xFF0E0E0F),
    onBackground = Color(0xFFF2F2EE),
    surface = Color(0xFF161618),
    onSurface = Color(0xFFF2F2EE),
    surfaceVariant = Color(0xFF242426),
    onSurfaceVariant = Color(0xFF9E9E98),
    surfaceContainerLowest = Color(0xFF0B0B0C),
    surfaceContainerLow = Color(0xFF151517),
    surfaceContainer = Color(0xFF1B1B1D),
    surfaceContainerHigh = Color(0xFF222225),
    surfaceContainerHighest = Color(0xFF2A2A2D),
    outline = Color(0xFF3A3A3E),
    outlineVariant = Color(0xFF2A2A2D),
    error = Color(0xFFC94444),
    onError = Color.White,
)

object MrGramTheme {
    val colors: MrGramExtendedColors
        @Composable get() = LocalMrGramColors.current
}

@Composable
fun MrGramTheme(
    darkTheme: Boolean = isSystemInDarkTheme(),
    content: @Composable () -> Unit,
) {
    val extended = if (darkTheme) DarkExtended else LightExtended
    val scheme = if (darkTheme) DarkColorScheme else LightColorScheme
    CompositionLocalProvider(LocalMrGramColors provides extended) {
        MaterialTheme(
            colorScheme = scheme,
            content = content,
        )
    }
}
