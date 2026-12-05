package org.xtrans.app

import android.app.Notification
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import androidx.core.app.NotificationCompat
import androidx.core.app.ServiceCompat
import androidx.core.content.ContextCompat

class XtransService : Service() {
    private val runtime by lazy { (application as XtransApplication).runtime }
    private val mainHandler = Handler(Looper.getMainLooper())
    @Volatile private var latestStartId = 0
    @Volatile private var destroyed = false

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) {
            runtime.stop()
            ServiceCompat.stopForeground(this, ServiceCompat.STOP_FOREGROUND_REMOVE)
            stopSelf()
            return START_NOT_STICKY
        }
        latestStartId = startId
        val pending = PendingIntent.getActivity(this, 0, Intent(this, MainActivity::class.java), PendingIntent.FLAG_IMMUTABLE)
        val stop = PendingIntent.getService(this, 1, Intent(this, XtransService::class.java).setAction(ACTION_STOP), PendingIntent.FLAG_IMMUTABLE)
        val notification: Notification = NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_sync)
            .setContentTitle("xtrans")
            .setContentText("Nearby sync is running")
            .setOngoing(true)
            .setContentIntent(pending)
            .addAction(0, "Stop", stop)
            .build()
        ServiceCompat.startForeground(this, 1, notification, if (Build.VERSION.SDK_INT >= 29) ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC or ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE else 0)
        runtime.start { _ ->
            mainHandler.post {
                if (destroyed || latestStartId != startId) return@post
                ServiceCompat.stopForeground(this, ServiceCompat.STOP_FOREGROUND_REMOVE)
                val failed = NotificationCompat.Builder(this, CHANNEL_ID)
                    .setSmallIcon(R.drawable.ic_sync)
                    .setContentTitle("xtrans")
                    .setContentText("Nearby sync could not start")
                    .setContentIntent(pending)
                    .setAutoCancel(true)
                    .build()
                getSystemService(NotificationManager::class.java).notify(FAILED_NOTIFICATION_ID, failed)
                stopSelf(startId)
            }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        destroyed = true
        runtime.stop()
        ServiceCompat.stopForeground(this, ServiceCompat.STOP_FOREGROUND_REMOVE)
        super.onDestroy()
    }

    companion object {
        const val CHANNEL_ID = "xtrans.sync"
        private const val ACTION_STOP = "org.xtrans.STOP"
        private const val FAILED_NOTIFICATION_ID = 2
        fun start(service: android.content.Context) {
            ContextCompat.startForegroundService(service, Intent(service, XtransService::class.java))
        }
    }
}
