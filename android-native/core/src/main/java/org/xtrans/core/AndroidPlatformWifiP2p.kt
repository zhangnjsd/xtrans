package org.xtrans.core

import android.annotation.SuppressLint
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.net.wifi.p2p.WifiP2pManager
import androidx.core.content.ContextCompat
import uniffi.xtrans.PlatformWifiP2p

@SuppressLint("MissingPermission")
class AndroidPlatformWifiP2p(context: Context) : PlatformWifiP2p {
    private val appContext = context.applicationContext
    private val manager = appContext.getSystemService(WifiP2pManager::class.java)
    private var channel: WifiP2pManager.Channel? = null
    private val receiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context, intent: Intent) {
            if (intent.action == WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION) Unit
        }
    }

    override fun start() {
        if (channel != null) return
        val newChannel = manager.initialize(appContext, appContext.mainLooper, null)
        channel = newChannel
        ContextCompat.registerReceiver(appContext, receiver, IntentFilter(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION), ContextCompat.RECEIVER_NOT_EXPORTED)
        manager.discoverPeers(newChannel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() = Unit
            override fun onFailure(reason: Int) = Unit
        })
    }

    override fun stop() {
        runCatching { appContext.unregisterReceiver(receiver) }
        channel?.let { runCatching { manager.removeGroup(it, null) } }
        channel = null
    }

    fun close() = stop()
}
