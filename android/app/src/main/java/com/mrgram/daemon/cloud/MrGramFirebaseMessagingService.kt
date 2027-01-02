package com.mrgram.daemon.cloud

import android.content.Context
import android.content.Intent
import androidx.core.content.ContextCompat
import com.google.firebase.messaging.FirebaseMessaging
import com.google.firebase.messaging.FirebaseMessagingService
import com.google.firebase.messaging.RemoteMessage
import com.mrgram.daemon.MeshDaemonService

object FcmTokenHolder {
    private const val PREFS_NAME = "mrgram_fcm"
    private const val KEY_TOKEN = "fcm_token"

    @Volatile
    var currentToken: String? = null
        private set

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
    }
}

class MrGramFirebaseMessagingService : FirebaseMessagingService() {
    override fun onNewToken(token: String) {
        super.onNewToken(token)
        FcmTokenHolder.saveToken(applicationContext, token)
    }

    override fun onMessageReceived(message: RemoteMessage) {
        super.onMessageReceived(message)
        if (message.data["type"] == "MRGRAM_WAKEUP") {
            runCatching {
                val intent = Intent(applicationContext, MeshDaemonService::class.java)
                ContextCompat.startForegroundService(applicationContext, intent)
            }
        }
    }
}
