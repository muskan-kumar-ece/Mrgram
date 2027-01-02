package com.mrgram.ui.components

import androidx.compose.animation.animateColorAsState
import androidx.compose.animation.core.animateFloatAsState
import androidx.compose.animation.core.tween
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.interaction.MutableInteractionSource
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxHeight
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.ChatBubble
import androidx.compose.material.icons.filled.Forum
import androidx.compose.material.icons.filled.Radar
import androidx.compose.material.icons.filled.Settings
import androidx.compose.material.icons.outlined.ChatBubbleOutline
import androidx.compose.material.icons.outlined.Forum
import androidx.compose.material.icons.outlined.Radar
import androidx.compose.material.icons.outlined.Settings
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.remember
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.luminance
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.selected
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.unit.dp
import com.mrgram.ui.theme.MrGramTheme

private data class NavTabItem(
    val index: Int,
    val label: String,
    val filledIcon: ImageVector,
    val outlinedIcon: ImageVector,
)

private val navTabs = listOf(
    NavTabItem(0, "Chats", Icons.Filled.ChatBubble, Icons.Outlined.ChatBubbleOutline),
    NavTabItem(1, "Channels", Icons.Filled.Forum, Icons.Outlined.Forum),
    NavTabItem(2, "Radar", Icons.Filled.Radar, Icons.Outlined.Radar),
    NavTabItem(3, "Settings", Icons.Filled.Settings, Icons.Outlined.Settings),
)

@Composable
fun BottomNavBar(
    activeTab: Int,
    onTabSelected: (Int) -> Unit,
) {
    val ext = MrGramTheme.colors
    val isDark = MaterialTheme.colorScheme.background.luminance() < 0.5f

    val dockBg = if (isDark) Color(0xFF1A1A1C) else ext.card
    val dockBorder = if (isDark) Color(0xFF2B2B2E) else ext.cardBorder
    val activePillBg = if (isDark) Color(0xFF2E2E31) else Color(0xFFE7E7E2)
    val activeIconTint = if (isDark) Color.White else MaterialTheme.colorScheme.primary
    val inactiveIconTint = if (isDark) Color(0xFFD4D4D0) else ext.muted

    Box(
        modifier = Modifier
            .fillMaxWidth()
            .padding(horizontal = 28.dp, vertical = 10.dp),
        contentAlignment = Alignment.Center,
    ) {
        Surface(
            color = dockBg,
            shape = CircleShape,
            border = BorderStroke(1.dp, dockBorder),
            shadowElevation = 6.dp,
            tonalElevation = 0.dp,
            modifier = Modifier
                .fillMaxWidth()
                .height(60.dp),
        ) {
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(5.dp),
                horizontalArrangement = Arrangement.spacedBy(4.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                navTabs.forEach { tab ->
                    val isSelected = activeTab == tab.index
                    val itemWeight by animateFloatAsState(
                        targetValue = if (isSelected) 1.38f else 0.88f,
                        animationSpec = tween(durationMillis = 200),
                        label = "navWeight",
                    )
                    val pillColor by animateColorAsState(
                        targetValue = if (isSelected) activePillBg else Color.Transparent,
                        animationSpec = tween(durationMillis = 200),
                        label = "navPillBg",
                    )
                    val iconTint by animateColorAsState(
                        targetValue = if (isSelected) activeIconTint else inactiveIconTint,
                        animationSpec = tween(durationMillis = 200),
                        label = "navIconTint",
                    )

                    Box(
                        modifier = Modifier
                            .weight(itemWeight)
                            .fillMaxHeight()
                            .clip(CircleShape)
                            .background(pillColor)
                            .semantics {
                                contentDescription = tab.label
                                selected = isSelected
                            }
                            .clickable(
                                interactionSource = remember { MutableInteractionSource() },
                                indication = null,
                                role = Role.Tab,
                                onClick = { onTabSelected(tab.index) },
                            ),
                        contentAlignment = Alignment.Center,
                    ) {
                        Icon(
                            imageVector = if (isSelected) tab.filledIcon else tab.outlinedIcon,
                            contentDescription = tab.label,
                            tint = iconTint,
                            modifier = Modifier.size(24.dp),
                        )
                    }
                }
            }
        }
    }
}
