package com.mrgram.ui.components

import androidx.compose.foundation.BorderStroke
import androidx.compose.animation.core.Animatable
import androidx.compose.animation.core.LinearEasing
import androidx.compose.animation.core.tween
import androidx.compose.foundation.background
import androidx.compose.foundation.gestures.detectTapGestures
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.mrgram.data.repo.BannerTone
import com.mrgram.data.repo.NetworkBannerState
import com.mrgram.ui.theme.MrGramTheme
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch

object SosGestureConfig {
    const val HOLD_DURATION_MS = 1500L

    fun shouldTriggerSos(holdDurationMs: Long): Boolean = holdDurationMs >= HOLD_DURATION_MS
}

/**
 * Persistent top status strip visible on S4-S12.
 * Top-right red SOS pill requires a continuous 1.5s hold to prevent pocket triggers;
 * shorter taps display a "Hold 1.5s for SOS" hint and do not navigate to S10.
 */
@Composable
fun GlobalStatusStrip(
    bannerState: NetworkBannerState,
    onSosTriggered: () -> Unit,
    modifier: Modifier = Modifier,
) {
    val ext = MrGramTheme.colors
    val scope = rememberCoroutineScope()
    val holdProgress = remember { Animatable(0f) }
    var showHint by remember { mutableStateOf(false) }

    val dotColor = when (bannerState.tone) {
        BannerTone.GREEN -> ext.success
        BannerTone.AMBER -> ext.warning
        BannerTone.RED -> ext.danger
    }

    LaunchedEffect(showHint) {
        if (showHint) {
            delay(1800L)
            showHint = false
        }
    }

    Column(modifier = modifier.fillMaxWidth().padding(horizontal = 12.dp, vertical = 8.dp)) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Surface(
                color = ext.card,
                border = BorderStroke(1.dp, ext.cardBorder),
                shape = RoundedCornerShape(999.dp),
                modifier = Modifier.weight(1f),
            ) {
                Row(
                    modifier = Modifier.padding(horizontal = 12.dp, vertical = 8.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Box(modifier = Modifier.size(6.dp).clip(CircleShape).background(dotColor))
                    Text(
                        text = bannerState.text,
                        color = MaterialTheme.colorScheme.onSurface,
                        style = MaterialTheme.typography.labelMedium,
                        fontWeight = FontWeight.Medium,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                }
            }

            Surface(
                color = ext.danger,
                shape = RoundedCornerShape(999.dp),
                modifier = Modifier.pointerInput(Unit) {
                    detectTapGestures(
                        onPress = {
                            showHint = false
                            val startedAt = System.currentTimeMillis()
                            var triggered = false
                            val animJob = scope.launch {
                                holdProgress.snapTo(0f)
                                holdProgress.animateTo(
                                    targetValue = 1f,
                                    animationSpec = tween(
                                        durationMillis = SosGestureConfig.HOLD_DURATION_MS.toInt(),
                                        easing = LinearEasing,
                                    ),
                                )
                                triggered = true
                                onSosTriggered()
                            }
                            val released = tryAwaitRelease()
                            animJob.cancel()
                            val heldMs = System.currentTimeMillis() - startedAt
                            scope.launch { holdProgress.snapTo(0f) }
                            if (released && !triggered && !SosGestureConfig.shouldTriggerSos(heldMs)) {
                                showHint = true
                            }
                        }
                    )
                },
            ) {
                Row(
                    modifier = Modifier.padding(horizontal = 12.dp, vertical = 7.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                ) {
                    if (holdProgress.value > 0f) {
                        CircularProgressIndicator(
                            progress = { holdProgress.value },
                            modifier = Modifier.size(14.dp),
                            strokeWidth = 2.dp,
                            color = MaterialTheme.colorScheme.onError,
                        )
                    }
                    Text(
                        text = "SOS",
                        color = MaterialTheme.colorScheme.onError,
                        style = MaterialTheme.typography.labelMedium,
                        fontWeight = FontWeight.ExtraBold,
                    )
                }
            }
        }

        if (showHint) {
            Text(
                text = "Hold 1.5s for SOS",
                color = ext.danger,
                style = MaterialTheme.typography.labelSmall,
                modifier = Modifier.align(Alignment.End).padding(top = 4.dp, end = 4.dp),
            )
        }
    }
}
