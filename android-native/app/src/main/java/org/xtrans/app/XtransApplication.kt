package org.xtrans.app

import android.app.Application
import android.app.NotificationChannel
import android.app.NotificationManager
import org.xtrans.core.XtransRuntime

class XtransApplication : Application() {
    lateinit var runtime: XtransRuntime
        private set

    override fun onCreate() {
        super.onCreate()
        runtime = XtransRuntime(this)
        val manager = getSystemService(NotificationManager::class.java)
        manager.createNotificationChannel(NotificationChannel(XtransService.CHANNEL_ID, "Synchronization", NotificationManager.IMPORTANCE_LOW))
    }
}
