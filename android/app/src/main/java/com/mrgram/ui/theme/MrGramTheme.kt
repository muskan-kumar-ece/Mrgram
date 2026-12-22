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
    val cyan: Color,
)

private val LightExtended = MrGramExtendedColors(
    success = Color(0xFF059669),
    successSoft = Color(0x1F059669),
    warning = Color(0xFFD97706),
    warningSoft = Color(0x21D97706),
    danger = Color(0xFFDC2626),
    dangerSoft = Color(0x1FDC2626),
    primarySoft = Color(0x1F2563EB),
    card = Color(0xFFF8FAFC),
    cardBorder = Color(0xFFE2E8F0),
    muted = Color(0xFF475569),
    cyan = Color(0xFF0891B2),
)

private val DarkExtended = MrGramExtendedColors(
    success = Color(0xFF10B981),
    successSoft = Color(0x2910B981),
    warning = Color(0xFFF59E0B),
    warningSoft = Color(0x29F59E0B),
    danger = Color(0xFFEF4444),
    dangerSoft = Color(0x2EEF4444),
    primarySoft = Color(0x293B82F6),
    card = Color(0xFF1A2333),
    cardBorder = Color(0xFF273449),
    muted = Color(0xFF94A3B8),
    cyan = Color(0xFF22D3EE),
)

val LocalMrGramColors = staticCompositionLocalOf { LightExtended }

private val LightColorScheme = lightColorScheme(
    primary = Color(0xFF2563EB),
    onPrimary = Color.White,
    background = Color(0xFFF1F5F9),
    onBackground = Color(0xFF0F172A),
    surface = Color.White,
    onSurface = Color(0xFF0F172A),
    surfaceVariant = Color(0xFFEEF2F7),
    onSurfaceVariant = Color(0xFF475569),
    outline = Color(0xFFCBD5E1),
    error = Color(0xFFDC2626),
    onError = Color.White,
)

private val DarkColorScheme = darkColorScheme(
    primary = Color(0xFF3B82F6),
    onPrimary = Color.White,
    background = Color(0xFF090E1A),
    onBackground = Color(0xFFF1F5F9),
    surface = Color(0xFF111827),
    onSurface = Color(0xFFF1F5F9),
    surfaceVariant = Color(0xFF222D42),
    onSurfaceVariant = Color(0xFF94A3B8),
    outline = Color(0xFF334155),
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
