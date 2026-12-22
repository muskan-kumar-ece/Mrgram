package com.mrgram.ui.navigation

import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.IdentityRepository
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import javax.inject.Inject

sealed class LaunchDestination {
    data object Loading : LaunchDestination()
    data class Resolved(val route: String) : LaunchDestination()
}

@HiltViewModel
class LaunchViewModel @Inject constructor(
    private val identityRepository: IdentityRepository,
    private val bridgeRepository: BridgeRepository,
    private val permissionChecker: PermissionChecker,
) : ViewModel() {

    private val _destination = MutableStateFlow<LaunchDestination>(LaunchDestination.Loading)
    val destination: StateFlow<LaunchDestination> = _destination.asStateFlow()

    init {
        resolveStartDestination()
    }

    fun resolveStartDestination() {
        viewModelScope.launch {
            val identity = identityRepository.getIdentity()
            val config = bridgeRepository.getConfig()
            val perms = permissionChecker.snapshot()
            val targetRoute = decideStartRoute(
                hasIdentity = identity != null,
                onboardingDone = config.onboardingDone,
                criticalBleGranted = perms.canEnterMesh,
            )
            _destination.value = LaunchDestination.Resolved(targetRoute)
        }
    }

    companion object {
        /**
         * Pure Launch Gate rule per MRGRAM_BUILD_BLUEPRINT.md §4:
         * - No identity -> S1 (Welcome & Offline Identity)
         * - Identity exists, BLE revoked -> S2 (returning=true)
         * - Identity exists, BLE OK, onboarding unfinished -> S3 (Mode Preset)
         * - Otherwise -> Main Shell
         */
        fun decideStartRoute(
            hasIdentity: Boolean,
            onboardingDone: Boolean,
            criticalBleGranted: Boolean,
        ): String = when {
            !hasIdentity -> Routes.S1_WELCOME
            !criticalBleGranted -> Routes.s2(returning = onboardingDone)
            !onboardingDone -> Routes.S3_PRESET
            else -> Routes.MAIN_SHELL
        }
    }
}
