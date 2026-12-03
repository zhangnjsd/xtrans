package org.xtrans.core

import android.content.Context
import android.util.Log
import android.os.Build
import android.widget.Toast
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.withContext
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import rikka.shizuku.Shizuku
import uniffi.xtrans.*

class XtransRuntime(context: Context) {
    init { NativeLoader }
    private val appContext = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val _events = MutableStateFlow<List<MobileEvent>>(emptyList())
    val events: StateFlow<List<MobileEvent>> = _events.asStateFlow()
    private val listener = object : MobileEventListener {
        override fun onEvent(event: MobileEvent) {
            // The list is updated first so helpers judge the state by this event.
            _events.value = (_events.value + event).takeLast(100)
            when (event) {
                is MobileEvent.Error -> Log.w(TAG, "engine: ${event.detail}")
                is MobileEvent.PairingRequired -> Log.i(TAG, "pairing required peer=${event.peerId} sas=${event.sas} name=${event.peerName}")
                is MobileEvent.ClipboardReceived -> Log.i(TAG, "clipboard received preview=${event.preview}")
                is MobileEvent.PeerConnected -> {
                    Log.i(TAG, "peer connected ${event.name} ${event.deviceId}")
                    flushPendingShare()
                }
                is MobileEvent.StateChanged -> {
                    Log.i(TAG, "state=${event.state} ${event.detail ?: ""}".trim())
                    flushPendingShare()
                }
                else -> Unit
            }
        }
    }
    val clipboard = AndroidPlatformClipboard(appContext, scope)
    val nsd = AndroidPlatformNsd(appContext)
    val gatt = AndroidPlatformGattServer(appContext)
    val p2p = AndroidPlatformWifiP2p(appContext)
    val files = AndroidPlatformFileStore(appContext)
    // Both switches persist, so the engine starts with the user's last choice.
    private val prefs = appContext.getSharedPreferences("xtrans", Context.MODE_PRIVATE)
    val clipboardEnabled: Boolean get() = prefs.getBoolean("clipboard_enabled", true)
    val autoReceive: Boolean get() = prefs.getBoolean("auto_receive", true)
    private val engine = MobileEngine(
        MobileConfig(
            dataDir = appContext.filesDir.resolve("engine").absolutePath,
            deviceName = Build.MODEL.take(64),
            lanPort = 47820u,
            clipboardEnabled = clipboardEnabled,
            autoReceive = autoReceive,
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
                if (running()) {
                    engine.discovered(peer)
                }
            }
        }
        scope.launch {
            clipboard.snapshots.collect { clip ->
                if (running()) {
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
            Log.w(TAG, "call failed: ${error.message?.takeIf { it.isNotBlank() } ?: error::class.simpleName}")
        }
    }
    fun start() = launch { engine.start() }
    fun stop() = launch { engine.stop() }
    fun setClipboardEnabled(value: Boolean) {
        prefs.edit().putBoolean("clipboard_enabled", value).apply()
        launch { engine.setClipboardEnabled(value) }
    }
    fun setAutoReceive(value: Boolean) {
        prefs.edit().putBoolean("auto_receive", value).apply()
        launch { engine.setAutoReceive(value) }
    }
    fun confirmPairing(peerId: String, accepted: Boolean) = launch { engine.confirmPairing(peerId, accepted) }
    fun sendFile(peerId: String, offer: FileOffer) = launch { engine.sendFile(peerId, offer) }
    // Text shared from another app waits for the engine when sync is off, and
    // starts the foreground service so the share does not depend on the toggle.
    @Volatile private var pendingShare: String? = null
    // Returns false when the engine is off; the caller starts the service and
    // the text waits for the engine and a connected peer.
    fun shareText(text: String): Boolean {
        if (!running()) {
            pendingShare = text
            return false
        }
        launch { reportShare(engine.shareText(text)) }
        Log.i(TAG, "shared ${text.length} chars from another app")
        return true
    }
    private fun flushPendingShare() {
        val text = pendingShare ?: return
        val connected = _events.value.any { it is MobileEvent.PeerConnected }
        if (running() && connected) {
            pendingShare = null
            shareText(text)
        }
    }
    /** Whether the clipboard can be read in the background through Shizuku. */
    private val _backgroundClipboard = MutableStateFlow(ShellClipboard.ready())
    val backgroundClipboard: StateFlow<Boolean> = _backgroundClipboard
    private val _shizukuInstalled = MutableStateFlow(ShellClipboard.installed())
    val shizukuInstalled: StateFlow<Boolean> = _shizukuInstalled

    fun refreshBackgroundClipboard() {
        _shizukuInstalled.value = ShellClipboard.installed()
        _backgroundClipboard.value = ShellClipboard.ready()
    }

    init {
        Shizuku.addBinderReceivedListener { refreshBackgroundClipboard() }
        Shizuku.addBinderDeadListener { refreshBackgroundClipboard() }
        // Background apps get no clipboard-change notification; the shell identity polls instead.
        scope.launch {
            while (true) {
                delay(POLL_INTERVAL_MS)
                if (running() && clipboardEnabled && _backgroundClipboard.value) runCatching { engine.pollClipboard() }
            }
        }
    }

    fun pollClipboard() {
        if (running()) launch { engine.pollClipboard() }
    }
    private fun running() = (_events.value.lastOrNull { it is MobileEvent.StateChanged } as? MobileEvent.StateChanged)?.state == ConnectionState.RUNNING
    private suspend fun reportShare(sent: UInt) {
        val message = if (sent == 0u) "xtrans: no connected device yet" else "xtrans: sent to $sent device(s)"
        withContext(Dispatchers.Main) { Toast.makeText(appContext, message, Toast.LENGTH_SHORT).show() }
    }
    fun acceptFile(transferId: ULong, accepted: Boolean) = launch { engine.acceptFile(transferId, accepted) }
    fun toast(message: String) = scope.launch(Dispatchers.Main) { Toast.makeText(appContext, message, Toast.LENGTH_SHORT).show() }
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
        const val POLL_INTERVAL_MS = 1_000L
    }
}
