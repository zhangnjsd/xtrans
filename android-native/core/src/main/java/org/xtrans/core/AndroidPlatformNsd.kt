package org.xtrans.core

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.net.wifi.WifiManager
import android.util.Log
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import uniffi.xtrans.MobileException
import uniffi.xtrans.PeerAddr
import uniffi.xtrans.PlatformNsd
import java.nio.charset.StandardCharsets

private const val TAG = "XtransNsd"

class AndroidPlatformNsd(context: Context) : PlatformNsd {
    private val manager = context.getSystemService(NsdManager::class.java)
    private val wifi = context.applicationContext.getSystemService(WifiManager::class.java)
    private var multicast: WifiManager.MulticastLock? = null
    private var registration: NsdManager.RegistrationListener? = null
    private var discovery: NsdManager.DiscoveryListener? = null
    private val _peers = MutableSharedFlow<PeerAddr>(extraBufferCapacity = 8)
    val peers: SharedFlow<PeerAddr> = _peers.asSharedFlow()

    override fun advertise(port: UShort, txt: Map<String, String>) {
        val service = NsdServiceInfo().apply {
            serviceName = txt["name"] ?: "xtrans"
            serviceType = "_xtrans._udp."
            setPort(port.toInt())
            txt.forEach { (key, value) -> setAttribute(key, value) }
        }
        val listener = object : NsdManager.RegistrationListener {
            override fun onServiceRegistered(info: NsdServiceInfo) = Unit
            override fun onRegistrationFailed(info: NsdServiceInfo, code: Int) { Log.w(TAG, "registration failed: $code") }
            override fun onServiceUnregistered(info: NsdServiceInfo) = Unit
            override fun onUnregistrationFailed(info: NsdServiceInfo, code: Int) = Unit
        }
        registration = listener
        manager.registerService(service, NsdManager.PROTOCOL_DNS_SD, listener)
        Log.i(TAG, "registered ${service.serviceName} port $port")
    }

    override fun browse() {
        multicast = wifi.createMulticastLock("xtrans-nsd").apply {
            setReferenceCounted(false)
            acquire()
        }
        val listener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(type: String) = Unit
            override fun onStartDiscoveryFailed(type: String, code: Int) { Log.w(TAG, "discovery failed: $code") }
            override fun onDiscoveryStopped(type: String) = Unit
            override fun onStopDiscoveryFailed(type: String, code: Int) = Unit
            override fun onServiceLost(info: NsdServiceInfo) = Unit
            override fun onServiceFound(info: NsdServiceInfo) {
                manager.resolveService(info, object : NsdManager.ResolveListener {
                    override fun onResolveFailed(info: NsdServiceInfo, code: Int) { Log.w(TAG, "resolve failed for ${info.serviceName}: $code") }
                    override fun onServiceResolved(info: NsdServiceInfo) {
                        Log.i(TAG, "resolved ${info.serviceName} host=${info.host?.hostAddress} port=${info.port} txt=${info.attributes.keys}")
                        // A daemon answers on IPv4 and on a link-local IPv6
                        // address; only the IPv4 one dials, and a record that
                        // arrives for the same device twice is skipped.
                        val address = info.host?.hostAddress ?: return
                        if (address.contains(':')) return
                        val attributes = info.attributes.mapValues { (_, bytes) -> String(bytes ?: ByteArray(0), StandardCharsets.UTF_8) }
                        val id = attributes["id"] ?: return
                        val name = attributes["name"] ?: info.serviceName
                        val caps = attributes["caps"]?.toUIntOrNull() ?: return
                        if (attributes["v"] != "1" || attributes["plat"] == null || attributes["port"] == null) return
                        _peers.tryEmit(PeerAddr(id, name, address, info.port.toUShort(), caps))
                    }
                })
            }
        }
        discovery = listener
        manager.discoverServices("_xtrans._udp.", NsdManager.PROTOCOL_DNS_SD, listener)
    }

    override fun stop() {
        registration?.let { runCatching { manager.unregisterService(it) } }
        discovery?.let { runCatching { manager.stopServiceDiscovery(it) } }
        registration = null
        discovery = null
        multicast?.let { if (it.isHeld) it.release() }
        multicast = null
    }

    fun close() = stop()
}
