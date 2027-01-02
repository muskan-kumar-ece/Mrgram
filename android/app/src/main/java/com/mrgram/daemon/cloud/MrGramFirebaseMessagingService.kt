package com.mrgram.daemon.cloud

import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.os.Build
import android.os.PowerManager
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.google.firebase.messaging.FirebaseMessaging
import com.google.firebase.messaging.FirebaseMessagingService
import com.google.firebase.messaging.RemoteMessage
import com.mrgram.MainActivity
import com.mrgram.daemon.MeshDaemonService
import com.mrgram.ui.navigation.AndroidPermissionChecker

object FcmTokenHolder {
    private const val PREFS_NAME = "mrgram_fcm"
    private const val KEY_TOKEN = "fcm_token"

    @Volatile
    var currentToken: String? = null
        private set

    @Volatile
    private var tokenListener: ((String) -> Unit)? = null

    fun setOnTokenChangedListener(listener: ((String) -> Unit)?) {
        tokenListener = listener
        currentToken?.let { tok -> listener?.invoke(tok) }
    }

    fun init(context: Context) {
        if (currentToken == null) {
            currentToken = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
                .getString(KEY_TOKEN, null)
                ?.trim()
                ?.takeIf { it.isNotEmpty() }
        }
        runCatching {
            FirebaseMessaging.getInstance().token.addOnSuccessListener { token ->
                val clean = token?.trim().orEmpty()
                if (clean.isNotEmpty()) {
                    saveToken(context, clean)
                }
            }
        }
    }

    fun saveToken(context: Context, token: String) {
        val clean = token.trim()
        if (clean.isEmpty()) return
        currentToken = clean
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit()
            .putString(KEY_TOKEN, clean)
            .apply()
        tokenListener?.invoke(clean)
    }
}

class MrGramFirebaseMessagingService : FirebaseMessagingService() {
    override fun onNewToken(token: String) {
        super.onNewToken(token)
        FcmTokenHolder.saveToken(applicationContext, token)
    }

    override fun onMessageReceived(message: RemoteMessage) {
        super.onMessageReceived(message)
        if (message.data["type"] != "MRGRAM_WAKEUP") return

        val snap = AndroidPermissionChecker(applicationContext).snapshot()
        val pm = applicationContext.getSystemService(Context.POWER_SERVICE) as? PowerManager
        val ignoringBattery = pm?.isIgnoringBatteryOptimizations(applicationContext.packageName) ?: false
        val canStartConnectedFgs = snap.canEnterMesh &&
            (Build.VERSION.SDK_INT < Build.VERSION_CODES.UPSIDE_DOWN_CAKE || ignoringBattery)

        if (canStartConnectedFgs) {
            val started = runCatching {
                val intent = Intent(applicationContext, MeshDaemonService::class.java)
                ContextCompat.startForegroundService(applicationContext, intent)
                true
            }.getOrDefault(false)
            if (started) return
        }

        // Safe fallback when BLE permission or Android 14+ background FGS exemption is unavailable.
        postWakeupNotification()
    }

    private fun postWakeupNotification() {
        val nm = applicationContext.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        val channel = NotificationChannel(
            "mrgram_messages",
            "MrGram Messages",
            NotificationManager.IMPORTANCE_HIGH,
        ).apply {
            description = "Incoming encrypted mesh and channel messages."
        }
        nm.createNotificationChannel(channel)

        val launchIntent = PendingIntent.getActivity(
            applicationContext,
            WAKEUP_NOTIF_ID,
            Intent(applicationContext, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
        val notification = NotificationCompat.Builder(applicationContext, "mrgram_messages")
            .setSmallIcon(android.R.drawable.stat_notify_chat)
            .setContentTitle("New Encrypted Message Waiting")
            .setContentText("Tap to sync from MrGram Cloud Relay.")
            .setContentIntent(launchIntent)
            .setAutoCancel(true)
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .build()
        runCatching { nm.notify(WAKEUP_NOTIF_ID, notification) }
    }

    companion object {
        private const val WAKEUP_NOTIF_ID = 2999
    }
}
