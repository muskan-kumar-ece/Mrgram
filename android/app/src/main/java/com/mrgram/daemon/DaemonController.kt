package com.mrgram.daemon

import android.content.Context
import android.content.Intent
import android.util.Log
import androidx.core.content.ContextCompat
import com.mrgram.data.repo.MeshRepository
import com.mrgram.ui.navigation.PermissionChecker
import dagger.hilt.android.qualifiers.ApplicationContext
import javax.inject.Inject
import javax.inject.Singleton

/**
 * Abstraction between UI/onboarding/repositories and MeshDaemonService.
 */
interface DaemonController {
    fun ensureMeshRunning()
    fun notifyOutboundQueued(msgId: String) {}
    fun enqueueRoutedFrame(frame: OutboundFrame) {
        notifyOutboundQueued(frame.msgId)
    }
    fun requestFileResume(msgIdOrTransferId: String) {}
    fun isRunning(): Boolean
}

@Singleton
class AndroidDaemonController @Inject constructor(
    @ApplicationContext private val context: Context,
    private val permissionChecker: PermissionChecker,
    private val meshRepository: MeshRepository,
    private val outboundRouterLoop: OutboundRouterLoop,
) : DaemonController {

    override fun ensureMeshRunning() {
        if (!permissionChecker.snapshot().canEnterMesh) return
        val intent = Intent(context, MeshDaemonService::class.java)
        runCatching {
            ContextCompat.startForegroundService(context, intent)
        }.onFailure { err ->
            Log.w(TAG, "Unable to start MeshDaemonService", err)
        }
    }

    override fun notifyOutboundQueued(msgId: String) {
        if (!permissionChecker.snapshot().canEnterMesh) return
        val intent = Intent(context, MeshDaemonService::class.java).apply {
            action = MeshDaemonService.ACTION_FLUSH_OUTBOUND
        }
        runCatching {
            ContextCompat.startForegroundService(context, intent)
        }.onFailure { err ->
            Log.w(TAG, "Unable to wake MeshDaemonService for $msgId", err)
        }
    }

    override fun enqueueRoutedFrame(frame: OutboundFrame) {
        outboundRouterLoop.enqueue(
            RoutedOutboundItem(
                msgId = frame.msgId,
                destTagHex = frame.destTagHex,
                packetType = frame.packetType,
                priority = frame.priority,
                createdAtSec = frame.createdAtSec,
                wireBytes = frame.wireBytes,
                forceFlood = frame.forceFlood,
            )
        )
        notifyOutboundQueued(frame.msgId)
    }

    override fun requestFileResume(msgIdOrTransferId: String) {
        if (!permissionChecker.snapshot().canEnterMesh) return
        val intent = Intent(context, MeshDaemonService::class.java).apply {
            action = MeshDaemonService.ACTION_RESUME_FILE
            putExtra(MeshDaemonService.EXTRA_TRANSFER_OR_MSG_ID, msgIdOrTransferId)
        }
        runCatching {
            ContextCompat.startForegroundService(context, intent)
        }.onFailure { err ->
            Log.w(TAG, "Unable to trigger file resume for $msgIdOrTransferId", err)
        }
    }

    override fun isRunning(): Boolean = meshRepository.meshRunning.value

    companion object {
        private const val TAG = "AndroidDaemonController"
    }
}
