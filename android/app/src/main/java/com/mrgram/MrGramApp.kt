package com.mrgram

import android.app.Application
import com.mrgram.daemon.cloud.FcmTokenHolder
import dagger.hilt.android.HiltAndroidApp

@HiltAndroidApp
class MrGramApp : Application() {
    override fun onCreate() {
        super.onCreate()
        FcmTokenHolder.init(this)
    }
}
