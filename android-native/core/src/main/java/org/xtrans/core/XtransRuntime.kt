package org.xtrans.core

import android.content.Context
import android.os.Build
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import uniffi.xtrans.*

class XtransRuntime(context: Context) {
    init { NativeLoader }
    private val appContext = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val _events = MutableStateFlow<List<MobileEvent>>(emptyList())
    val events: StateFlow<List<MobileEvent>> = _events.asStateFlow()
    private val listener = object : MobileEventListener {
        override fun onEvent(event: MobileEvent) {
            _events.value = (_events.value + event).takeLast(100)
        }
    }
    val clipboard = AndroidPlatformClipboard(appContext, scope)
    val nsd = AndroidPlatformNsd(appContext)
    val gatt = AndroidPlatformGattServer(appContext)
    val p2p = AndroidPlatformWifiP2p(appContext)
    val files = AndroidPlatformFileStore(appContext)
    private val engine = MobileEngine(
        MobileConfig(
            dataDir = appContext.filesDir.resolve("engine").absolutePath,
            deviceName = Build.MODEL.take(64),
            lanPort = 47820u,
            clipboardEnabled = false,
            autoReceive = true,
        ), listener, clipboard, nsd, gatt, p2p, files,
    )
    val deviceId: String get() = engine.deviceId()
    @Volatile var sharedOffer: FileOffer? = null

    init {
        gatt.onFrame = { peer, frame -> engine.receiveFrame(peer, frame) }
        scope.launch {
            nsd.peers.collect { peer ->
                // The flow resets to null when discovery restarts; only a resolved peer is reported.
                if (peer != null && _events.value.any { it is MobileEvent.StateChanged && it.state == ConnectionState.RUNNING }) {
                    engine.discovered(peer)
                }
            }
        }
        scope.launch {
            clipboard.snapshots.collect { clip ->
                if (_events.value.any { it is MobileEvent.StateChanged && it.state == ConnectionState.RUNNING }) {
                    engine.pollClipboard()
                }
            }
        }
    }

    fun start() = engine.start()
    fun stop() = engine.stop()
    fun setClipboardEnabled(value: Boolean) = engine.setClipboardEnabled(value)
    fun setAutoReceive(value: Boolean) = engine.setAutoReceive(value)
    fun confirmPairing(peerId: String, accepted: Boolean) = engine.confirmPairing(peerId, accepted)
    fun sendFile(peerId: String, offer: FileOffer) = engine.sendFile(peerId, offer)
    fun acceptFile(transferId: ULong, accepted: Boolean) = engine.acceptFile(transferId, accepted)
    fun close() {
        runCatching { stop() }
        scope.cancel()
        nsd.close()
        gatt.close()
        p2p.close()
        engine.close()
    }
}
