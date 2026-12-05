package org.xtrans.core

import android.content.Context
import android.net.Uri
import android.os.Build
import android.util.Log
import android.widget.Toast
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import rikka.shizuku.Shizuku
import uniffi.xtrans.*

class XtransRuntime(context: Context) {
    init { NativeLoader }
    private val appContext = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val lifecycleMutex = Mutex()
    private val shareMutex = Mutex()
    private val _events = MutableStateFlow<List<MobileEvent>>(emptyList())
    val events: StateFlow<List<MobileEvent>> = _events.asStateFlow()
    private val _connection = MutableStateFlow(ConnectionState.STOPPED)
    val connection: StateFlow<ConnectionState> = _connection.asStateFlow()
    private val _peers = MutableStateFlow<Map<String, String>>(emptyMap())
    val peers: StateFlow<Map<String, String>> = _peers.asStateFlow()
    private val _receiveDirectoryAvailable = MutableStateFlow(false)
    val receiveDirectoryAvailable: StateFlow<Boolean> = _receiveDirectoryAvailable.asStateFlow()
    private val _receiveDirectoryLabel = MutableStateFlow("Download/xtrans")
    val receiveDirectoryLabel: StateFlow<String> = _receiveDirectoryLabel.asStateFlow()
    private val _sharedOffer = MutableStateFlow<FileOffer?>(null)
    val sharedOffer: StateFlow<FileOffer?> = _sharedOffer.asStateFlow()
    private val listener = object : MobileEventListener {
        override fun onEvent(event: MobileEvent) {
            _events.update { (it + event).takeLast(100) }
            when (event) {
                is MobileEvent.Error -> Log.w(TAG, "engine error: ${event.detail}")
                is MobileEvent.PairingRequired -> Log.i(TAG, "pairing required peer=${event.peerId}")
                is MobileEvent.ClipboardReceived -> Log.i(TAG, "clipboard received length=${event.preview.length}")
                is MobileEvent.PeerConnected -> {
                    Log.i(TAG, "peer connected id=${event.deviceId}")
                    _peers.update { it + (event.deviceId to event.name) }
                    flushPendingShare()
                }
                is MobileEvent.StateChanged -> {
                    Log.i(TAG, "state=${event.state}")
                    _connection.value = event.state
                    if (event.state != ConnectionState.RUNNING) _peers.value = emptyMap()
                    if (event.state == ConnectionState.RUNNING) flushPendingShare()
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
    private val prefs = appContext.getSharedPreferences("xtrans", Context.MODE_PRIVATE)
    @Volatile private var desiredClipboardEnabled = prefs.getBoolean("clipboard_enabled", true)
    @Volatile private var desiredAutoReceive = prefs.getBoolean("auto_receive", true)
    val clipboardEnabled: Boolean get() = desiredClipboardEnabled
    val autoReceive: Boolean get() = desiredAutoReceive
    private val engine = MobileEngine(
        MobileConfig(
            dataDir = appContext.filesDir.resolve("engine").absolutePath,
            deviceName = Build.MODEL.take(64),
            lanPort = 47820u,
            clipboardEnabled = desiredClipboardEnabled,
            autoReceive = desiredAutoReceive && files.hasReceiveDirectory(),
        ), listener, clipboard, nsd, gatt, p2p, files,
    )
    val deviceId: String get() = engine.deviceId()

    @Volatile private var pendingText: String? = null
    @Volatile private var pendingTextVersion = 0L
    @Volatile private var closed = false

    init {
        gatt.onPacket = { peer, channel, fragment, mtu -> engine.blePacket(peer, channel.toUByte(), fragment, mtu.toUShort()) }
        gatt.onDisconnect = { peer -> engine.bleDisconnected(peer) }
        gatt.onError = { emitError(MobileException.Io(it)) }
        nsd.onError = { emitError(MobileException.Io(it)) }
        launchSafe {
            lifecycleMutex.withLock { refreshReceiveDirectory() }
        }
        scope.launch {
            nsd.peers.collect { peer ->
                if (running()) {
                    try {
                        engine.discovered(peer)
                    } catch (error: CancellationException) {
                        throw error
                    } catch (error: Throwable) {
                        emitError(error)
                    }
                }
            }
        }
        scope.launch {
            clipboard.snapshots.collect {
                if (running()) {
                    try {
                        engine.pollClipboard()
                    } catch (error: CancellationException) {
                        throw error
                    } catch (error: Throwable) {
                        emitError(error)
                    }
                }
            }
        }
    }

    private fun launchSafe(onFailure: ((Throwable) -> Unit)? = null, block: suspend () -> Unit): Job = scope.launch {
        try {
            block()
        } catch (error: CancellationException) {
            throw error
        } catch (error: Throwable) {
            emitError(error)
            val callback = onFailure
            if (callback != null) runCatching { withContext(Dispatchers.Main) { callback(error) } }
        }
    }

    private fun emitError(error: Throwable) {
        val detail = error.message?.takeIf { it.isNotBlank() } ?: error::class.simpleName ?: "unknown error"
        Log.w(TAG, "call failed: $detail")
        _events.update { (it + MobileEvent.Error(detail)).takeLast(100) }
    }

    fun start(onFailure: ((Throwable) -> Unit)? = null): Job = launchSafe(onFailure) {
        lifecycleMutex.withLock {
            if (_connection.value == ConnectionState.RUNNING) return@withLock
            try {
                refreshReceiveDirectory()
                engine.start()
                applySettingsLocked()
            } catch (error: CancellationException) {
                throw error
            } catch (error: Throwable) {
                if (_connection.value != ConnectionState.FAILED) runCatching { engine.stop() }
                _connection.value = ConnectionState.FAILED
                _peers.value = emptyMap()
                throw error
            }
        }
    }

    fun stop() = launchSafe {
        lifecycleMutex.withLock {
            if (_connection.value == ConnectionState.RUNNING || _connection.value == ConnectionState.STARTING) {
                try {
                    engine.stop()
                } finally {
                    _connection.value = ConnectionState.STOPPED
                    _peers.value = emptyMap()
                }
            } else {
                _connection.value = ConnectionState.STOPPED
                _peers.value = emptyMap()
            }
        }
    }

    fun setClipboardEnabled(value: Boolean) {
        desiredClipboardEnabled = value
        prefs.edit().putBoolean("clipboard_enabled", value).apply()
        launchSafe { lifecycleMutex.withLock { applySettingsLocked() } }
    }

    fun setAutoReceive(value: Boolean) {
        desiredAutoReceive = value
        prefs.edit().putBoolean("auto_receive", value).apply()
        launchSafe { lifecycleMutex.withLock { applySettingsLocked() } }
    }

    private suspend fun applySettingsLocked() {
        if (_connection.value == ConnectionState.RUNNING) {
            engine.setClipboardEnabled(desiredClipboardEnabled)
            engine.setAutoReceive(desiredAutoReceive && files.hasReceiveDirectory())
        }
    }

    private suspend fun refreshReceiveDirectory() {
        files.refreshReceiveDirectory()
        _receiveDirectoryAvailable.value = files.hasReceiveDirectory()
        _receiveDirectoryLabel.value = files.receiveDirectoryLabel()
    }

    fun selectReceiveDirectory(
        tree: Uri,
        grantFlags: Int,
        onResult: () -> Unit = {},
        onError: (Throwable) -> Unit = {},
    ) = launchSafe(onError) {
        lifecycleMutex.withLock {
            files.selectReceiveDirectory(tree, grantFlags)
            _receiveDirectoryAvailable.value = files.hasReceiveDirectory()
            _receiveDirectoryLabel.value = files.receiveDirectoryLabel()
            applySettingsLocked()
        }
        withContext(Dispatchers.Main) { onResult() }
    }

    fun useDefaultReceiveDirectory(onResult: () -> Unit = {}, onError: (Throwable) -> Unit = {}) = launchSafe(onError) {
        lifecycleMutex.withLock {
            files.useDefaultReceiveDirectory()
            _receiveDirectoryAvailable.value = files.hasReceiveDirectory()
            _receiveDirectoryLabel.value = files.receiveDirectoryLabel()
            applySettingsLocked()
        }
        withContext(Dispatchers.Main) { onResult() }
    }

    fun offerFile(
        uri: Uri,
        grantFlags: Int,
        onOffer: (FileOffer) -> Unit,
        onError: (Throwable) -> Unit = {},
    ) = launchSafe(onError) {
        val offer = withContext(Dispatchers.IO) { files.offer(uri, grantFlags) }
        withContext(Dispatchers.Main) { onOffer(offer) }
    }

    fun confirmPairing(peerId: String, accepted: Boolean, onError: (Throwable) -> Unit = {}) =
        launchSafe(onError) { engine.confirmPairing(peerId, accepted) }

    fun sendFile(
        peerId: String,
        offer: FileOffer,
        onSent: () -> Unit = {},
        onError: (Throwable) -> Unit = {},
    ) = launchSafe(onError) {
        shareMutex.withLock {
            engine.sendFile(peerId, offer)
            if (_sharedOffer.value == offer) _sharedOffer.value = null
        }
        withContext(Dispatchers.Main) { onSent() }
    }

    fun shareText(text: String): Boolean {
        pendingText = text
        pendingTextVersion += 1
        if (!running()) return false
        flushPendingShare()
        Log.i(TAG, "shared ${text.length} chars from another app")
        return true
    }

    fun queueFileOffer(offer: FileOffer, flush: Boolean = true) {
        _sharedOffer.value = offer
        if (flush) flushPendingShare()
    }

    private fun flushPendingShare() {
        launchSafe {
            shareMutex.withLock {
                lifecycleMutex.withLock {
                    if (!running()) return@withLock
                    val peer = _peers.value.keys.firstOrNull() ?: return@withLock
                    val offer = _sharedOffer.value
                    if (offer != null) {
                        engine.sendFile(peer, offer)
                        if (_sharedOffer.value == offer) _sharedOffer.value = null
                    }
                    val text = pendingText
                    val version = pendingTextVersion
                    if (text != null) {
                        val sent = engine.shareText(text)
                        if (sent > 0u && pendingTextVersion == version) pendingText = null
                        reportShare(sent)
                    }
                }
            }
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
        scope.launch {
            while (true) {
                delay(POLL_INTERVAL_MS)
                if (running() && desiredClipboardEnabled && _backgroundClipboard.value) {
                    try {
                        engine.pollClipboard()
                    } catch (error: CancellationException) {
                        throw error
                    } catch (error: Throwable) {
                        emitError(error)
                    }
                }
            }
        }
    }

    fun pollClipboard() {
        if (running()) launchSafe { engine.pollClipboard() }
    }

    private fun running() = _connection.value == ConnectionState.RUNNING

    private suspend fun reportShare(sent: UInt) {
        val message = if (sent == 0u) "xtrans: no connected device yet" else "xtrans: sent to $sent device(s)"
        withContext(Dispatchers.Main) { Toast.makeText(appContext, message, Toast.LENGTH_SHORT).show() }
    }

    fun acceptFile(
        transferId: ULong,
        accepted: Boolean,
        onResult: () -> Unit = {},
        onError: (Throwable) -> Unit = {},
    ) = launchSafe(onError) {
        engine.acceptFile(transferId, accepted)
        withContext(Dispatchers.Main) { onResult() }
    }

    fun toast(message: String) = scope.launch(Dispatchers.Main) { Toast.makeText(appContext, message, Toast.LENGTH_SHORT).show() }

    fun close() {
        if (closed) return
        closed = true
        scope.launch {
            lifecycleMutex.withLock { runCatching { engine.stop() } }
            nsd.close()
            gatt.close()
            p2p.close()
            engine.close()
            scope.cancel()
        }
    }

    private companion object {
        const val TAG = "XtransRuntime"
        const val POLL_INTERVAL_MS = 1_000L
    }
}
