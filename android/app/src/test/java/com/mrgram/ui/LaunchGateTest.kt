package com.mrgram.ui

import com.mrgram.ui.navigation.LaunchViewModel
import com.mrgram.ui.navigation.Routes
import org.junit.Assert.assertEquals
import org.junit.Test

class LaunchGateTest {
    @Test
    fun `missing identity always routes to S1`() {
        assertEquals(
            Routes.S1_WELCOME,
            LaunchViewModel.decideStartRoute(hasIdentity = false, onboardingDone = false, criticalBleGranted = false),
        )
        assertEquals(
            Routes.S1_WELCOME,
            LaunchViewModel.decideStartRoute(hasIdentity = false, onboardingDone = true, criticalBleGranted = true),
        )
    }

    @Test
    fun `returning user with revoked BLE permission routes back to S2 returning=true`() {
        assertEquals(
            Routes.s2(returning = true),
            LaunchViewModel.decideStartRoute(hasIdentity = true, onboardingDone = true, criticalBleGranted = false),
        )
    }

    @Test
    fun `identity created with BLE missing before onboarding routes to S2 returning=false`() {
        assertEquals(
            Routes.s2(returning = false),
            LaunchViewModel.decideStartRoute(hasIdentity = true, onboardingDone = false, criticalBleGranted = false),
        )
    }

    @Test
    fun `identity created with BLE granted before preset routes to S3`() {
        assertEquals(
            Routes.S3_PRESET,
            LaunchViewModel.decideStartRoute(hasIdentity = true, onboardingDone = false, criticalBleGranted = true),
        )
    }

    @Test
    fun `completed user with BLE granted routes directly to MAIN_SHELL`() {
        assertEquals(
            Routes.MAIN_SHELL,
            LaunchViewModel.decideStartRoute(hasIdentity = true, onboardingDone = true, criticalBleGranted = true),
        )
    }
}
