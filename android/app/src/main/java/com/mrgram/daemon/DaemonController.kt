package com.mrgram.daemon

import javax.inject.Inject
import javax.inject.Singleton

/**
 * Abstraction between UI/onboarding (S3) and MeshDaemonService.
 * Step 1 provides a no-op stub; Step 2 binds the real Android Foreground Service.
 */
interface DaemonController {
    fun ensureMeshRunning()
    fun isRunning(): Boolean
}

@Singleton
class StubDaemonController @Inject constructor() : DaemonController {
    @Volatile
    private var started = false

    override fun ensureMeshRunning() {
        started = true
    }

    override fun isRunning(): Boolean = started
}
