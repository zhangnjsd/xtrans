package org.xtrans.core

import android.content.Context
import android.util.Log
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
            when (event) {
                is MobileEvent.Error -> Log.w(TAG, "engine: ${event.detail}")
                is MobileEvent.PairingRequired -> Log.i(TAG, "pairing required peer=${event.peerId} sas=${event.sas} name=${event.peerName}")
                is MobileEvent.ClipboardReceived -> Log.i(TAG, "clipboard received preview=${event.preview}")
                is MobileEvent.PeerConnected -> Log.i(TAG, "peer connected ${event.name} ${event.deviceId}")
                is MobileEvent.StateChanged -> Log.i(TAG, "state=${event.state} ${event.detail ?: ""}".trim())
                else -> Unit
            }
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
        // GATT callbacks arrive on binder threads; the engine only queues the
        // fragment for its runtime, so no dispatch is needed here.
        gatt.onPacket = { peer, channel, fragment, mtu -> engine.blePacket(peer, channel.toUByte(), fragment, mtu.toUShort()) }
        gatt.onDisconnect = { peer -> engine.bleDisconnected(peer) }
        scope.launch {
            nsd.peers.collect { peer ->
                if (_events.value.any { it is MobileEvent.StateChanged && it.state == ConnectionState.RUNNING }) {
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

    // Every engine call leaves the main thread: the native engine may block
    // on storage or a socket, and a slow call is an input-dispatch ANR.
    private fun launch(block: suspend () -> Unit) = scope.launch {
        runCatching { block() }.onFailure { error ->
            // The UI polls events; a swallowed exception here would be invisible.
            Log.w(TAG, "call failed: ${error.message}")
        }
    }
    fun start() = launch { engine.start() }
    fun stop() = launch { engine.stop() }
    fun setClipboardEnabled(value: Boolean) = launch { engine.setClipboardEnabled(value) }
    fun setAutoReceive(value: Boolean) = launch { engine.setAutoReceive(value) }
    fun confirmPairing(peerId: String, accepted: Boolean) = launch { engine.confirmPairing(peerId, accepted) }
    fun sendFile(peerId: String, offer: FileOffer) = launch { engine.sendFile(peerId, offer) }
    fun acceptFile(transferId: ULong, accepted: Boolean) = launch { engine.acceptFile(transferId, accepted) }
    fun close() {
        runCatching { engine.stop() }
        scope.cancel()
        nsd.close()
        gatt.close()
        p2p.close()
        engine.close()
    }

    private companion object {
        const val TAG = "XtransRuntime"
    }
}
