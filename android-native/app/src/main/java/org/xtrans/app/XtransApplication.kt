package org.xtrans.app

import android.app.Application
import android.app.NotificationChannel
import android.app.NotificationManager

class XtransApplication : Application() {
    override fun onCreate() {
        super.onCreate()
        val manager = getSystemService(NotificationManager::class.java)
        manager.createNotificationChannel(NotificationChannel(CHANNEL, "Synchronization", NotificationManager.IMPORTANCE_LOW))
    }

    companion object { const val CHANNEL = "sync" }
}
