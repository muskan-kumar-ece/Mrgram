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
    success = Color(0xFF15803D),
    successSoft = Color(0x1A15803D),
    warning = Color(0xFFB45309),
    warningSoft = Color(0x1AB45309),
    danger = Color(0xFFB91C1C),
    dangerSoft = Color(0x1AB91C1C),
    primarySoft = Color(0x141F2421),
    card = Color(0xFFFCFCFA),
    cardBorder = Color(0xFFE0E0DC),
    muted = Color(0xFF5C5C58),
)

private val DarkExtended = MrGramExtendedColors(
    success = Color(0xFF22C55E),
    successSoft = Color(0x2422C55E),
    warning = Color(0xFFF59E0B),
    warningSoft = Color(0x24F59E0B),
    danger = Color(0xFFEF4444),
    dangerSoft = Color(0x24EF4444),
    primarySoft = Color(0x1CE8E8E4),
    card = Color(0xFF1F1F1D),
    cardBorder = Color(0xFF2E2E2B),
    muted = Color(0xFFA1A19B),
)

val LocalMrGramColors = staticCompositionLocalOf { LightExtended }

private val LightColorScheme = lightColorScheme(
    primary = Color(0xFF1F2421),
    onPrimary = Color.White,
    background = Color(0xFFF7F7F5),
    onBackground = Color(0xFF181816),
    surface = Color.White,
    onSurface = Color(0xFF181816),
    surfaceVariant = Color(0xFFEDEDEA),
    onSurfaceVariant = Color(0xFF5C5C58),
    outline = Color(0xFFD0D0CA),
    error = Color(0xFFB91C1C),
    onError = Color.White,
)

private val DarkColorScheme = darkColorScheme(
    primary = Color(0xFFE8E8E4),
    onPrimary = Color(0xFF141413),
    background = Color(0xFF121212),
    onBackground = Color(0xFFF2F2EE),
    surface = Color(0xFF191918),
    onSurface = Color(0xFFF2F2EE),
    surfaceVariant = Color(0xFF262624),
    onSurfaceVariant = Color(0xFFA1A19B),
    outline = Color(0xFF3A3A36),
    error = Color(0xFFEF4444),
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
