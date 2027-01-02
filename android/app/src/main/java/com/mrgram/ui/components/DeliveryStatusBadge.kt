package com.mrgram.ui.components

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.size
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.CloudDone
import androidx.compose.material.icons.filled.Done
import androidx.compose.material.icons.filled.DoneAll
import androidx.compose.material.icons.filled.Router
import androidx.compose.material.icons.filled.Schedule
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.ui.theme.MrGramTheme

@Composable
fun DeliveryStatusBadge(
    statusName: String,
    isOutbound: Boolean,
    modifier: Modifier = Modifier,
) {
    if (!isOutbound) return
    val ext = MrGramTheme.colors
    val status = DeliveryStatus.fromNameOrDefault(statusName)
    val (icon, label, tint) = when (status) {
        DeliveryStatus.QUEUED -> Triple(Icons.Default.Schedule, "Queued", ext.muted)
        DeliveryStatus.RELAYED -> Triple(Icons.Default.Done, "Relayed", ext.muted)
        DeliveryStatus.AT_BRIDGE -> Triple(Icons.Default.Router, "At Bridge", ext.muted)
        DeliveryStatus.AT_SERVER -> Triple(Icons.Default.CloudDone, "At Server", MaterialTheme.colorScheme.onSurface)
        DeliveryStatus.DELIVERED -> Triple(Icons.Default.DoneAll, "Delivered", MaterialTheme.colorScheme.primary)
    }
    Row(
        modifier = modifier,
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(3.dp),
    ) {
        Icon(icon, contentDescription = label, modifier = Modifier.size(13.dp), tint = tint)
        Text(label, style = MaterialTheme.typography.labelSmall, color = tint)
    }
}
