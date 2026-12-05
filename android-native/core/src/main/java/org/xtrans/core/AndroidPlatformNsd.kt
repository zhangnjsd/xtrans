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
    @Volatile private var registrationGeneration = 0L
    @Volatile private var discoveryGeneration = 0L
    private val _peers = MutableSharedFlow<PeerAddr>(extraBufferCapacity = 8)
    val peers: SharedFlow<PeerAddr> = _peers.asSharedFlow()
    var onError: (String) -> Unit = {}

    override fun advertise(port: UShort, txt: Map<String, String>) {
        val manager = manager ?: throw MobileException.Io("NSD is unavailable")
        val generation = ++registrationGeneration
        val service = NsdServiceInfo().apply {
            serviceName = txt["name"] ?: "xtrans"
            serviceType = "_xtrans._udp."
            setPort(port.toInt())
            txt.forEach { (key, value) -> setAttribute(key, value) }
        }
        val listener = object : NsdManager.RegistrationListener {
            override fun onServiceRegistered(info: NsdServiceInfo) {
                if (generation == registrationGeneration) Log.i(TAG, "NSD registration active")
            }
            override fun onRegistrationFailed(info: NsdServiceInfo, code: Int) {
                if (generation != registrationGeneration) return
                registration = null
                Log.w(TAG, "registration failed: $code")
                onError("NSD registration failed: $code")
            }
            override fun onServiceUnregistered(info: NsdServiceInfo) = Unit
            override fun onUnregistrationFailed(info: NsdServiceInfo, code: Int) = Unit
        }
        registration = listener
        try {
            manager.registerService(service, NsdManager.PROTOCOL_DNS_SD, listener)
        } catch (error: Throwable) {
            if (generation == registrationGeneration) registration = null
            throw MobileException.Io("could not register NSD service: ${error.message ?: error::class.simpleName}")
        }
    }

    override fun browse() {
        val manager = manager ?: return
        val generation = ++discoveryGeneration
        multicast = wifi?.createMulticastLock("xtrans-nsd")?.apply {
            setReferenceCounted(false)
            runCatching { acquire() }
        }
        val listener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(type: String) = Unit
            override fun onStartDiscoveryFailed(type: String, code: Int) {
                if (generation != discoveryGeneration) return
                discovery = null
                Log.w(TAG, "discovery failed: $code")
                onError("NSD discovery failed: $code")
            }
            override fun onDiscoveryStopped(type: String) = Unit
            override fun onStopDiscoveryFailed(type: String, code: Int) = Unit
            override fun onServiceLost(info: NsdServiceInfo) = Unit
            override fun onServiceFound(info: NsdServiceInfo) {
                if (generation != discoveryGeneration) return
                runCatching {
                    manager.resolveService(info, object : NsdManager.ResolveListener {
                        override fun onResolveFailed(info: NsdServiceInfo, code: Int) {
                            if (generation == discoveryGeneration) Log.w(TAG, "resolve failed: $code")
                        }
                        override fun onServiceResolved(info: NsdServiceInfo) {
                            if (generation != discoveryGeneration) return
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
                            Log.i(TAG, "resolved peer id=${id.length} port=${info.port}")
                            _peers.tryEmit(PeerAddr(id, name, address, info.port.toUShort(), caps))
                        }
                    })
                }.onFailure {
                    if (generation == discoveryGeneration) onError("NSD resolve could not start: ${it.message ?: it::class.simpleName}")
                }
            }
        }
        discovery = listener
        try {
            manager.discoverServices("_xtrans._udp.", NsdManager.PROTOCOL_DNS_SD, listener)
        } catch (error: Throwable) {
            if (generation == discoveryGeneration) discovery = null
            throw MobileException.Io("could not start NSD discovery: ${error.message ?: error::class.simpleName}")
        }
    }

    override fun stop() {
        registrationGeneration += 1
        discoveryGeneration += 1
        registration?.let { runCatching { manager?.unregisterService(it) } }
        discovery?.let { runCatching { manager?.stopServiceDiscovery(it) } }
        registration = null
        discovery = null
        multicast?.let { if (it.isHeld) it.release() }
        multicast = null
    }

    fun close() = stop()
}
