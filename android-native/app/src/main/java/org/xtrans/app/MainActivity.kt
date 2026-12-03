package org.xtrans.app

import android.content.ActivityNotFoundException
import android.content.Intent
import android.net.Uri
import android.os.Bundle
import android.provider.Settings
import androidx.activity.ComponentActivity
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import org.xtrans.core.ShellClipboard
import org.xtrans.core.XtransRuntime
import rikka.shizuku.Shizuku
import uniffi.xtrans.ConnectionState
import uniffi.xtrans.MobileEvent

private const val REQUEST_SHIZUKU = 7101

class MainActivity : ComponentActivity() {
    private val runtime by lazy { (application as XtransApplication).runtime }
    private val shizukuResult = Shizuku.OnRequestPermissionResultListener { requestCode, _ ->
        if (requestCode == REQUEST_SHIZUKU) runtime.refreshBackgroundClipboard()
    }
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        Shizuku.addRequestPermissionResultListener(shizukuResult)
        val deliveredText = handleShare(intent)
        setContent { MaterialTheme { XtransScreen(runtime, ::startSync, ::openBatterySettings, ::requestShizuku) } }
        if (deliveredText) finish()
    }

    override fun onDestroy() {
        Shizuku.removeRequestPermissionResultListener(shizukuResult)
        super.onDestroy()
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        // A share or text-selection launch only delivers text, so the screen closes again.
        if (handleShare(intent)) finish()
    }

    override fun onWindowFocusChanged(hasFocus: Boolean) {
        super.onWindowFocusChanged(hasFocus)
        // Clipboard reads are only allowed while the app has focus.
        if (hasFocus) runtime.pollClipboard()
    }

    /** Returns true when the intent carried text, which is sent without showing the screen. */
    private fun handleShare(intent: Intent?): Boolean {
        val text = when (intent?.action) {
            Intent.ACTION_PROCESS_TEXT -> intent.getCharSequenceExtra(Intent.EXTRA_PROCESS_TEXT)?.toString()
            Intent.ACTION_SEND -> intent.getCharSequenceExtra(Intent.EXTRA_TEXT)?.toString()
            else -> null
        }
        if (!text.isNullOrEmpty()) {
            if (!runtime.shareText(text)) startSync()
            return true
        }
        val uri = if (android.os.Build.VERSION.SDK_INT >= 33) intent?.getParcelableExtra(Intent.EXTRA_STREAM, Uri::class.java)
        else @Suppress("DEPRECATION") intent?.getParcelableExtra(Intent.EXTRA_STREAM)
        if (intent?.action == Intent.ACTION_SEND && uri != null) runCatching { runtime.sharedOffer = runtime.files.offer(uri) }
        return false
    }

    private fun startSync() = XtransService.start(this)
    private fun requestShizuku() {
        if (ShellClipboard.installed()) runCatching { Shizuku.requestPermission(REQUEST_SHIZUKU) }.onFailure { runtime.toast("Shizuku could not be reached") }
    }
    private fun openBatterySettings() {
        try { startActivity(Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS, Uri.parse("package:$packageName"))) }
        catch (_: ActivityNotFoundException) { startActivity(Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)) }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun XtransScreen(runtime: XtransRuntime, startSync: () -> Unit, batterySettings: () -> Unit, requestShizuku: () -> Unit) {
    val events by runtime.events.collectAsStateWithLifecycle()
    val context = androidx.compose.ui.platform.LocalContext.current
    var permissionsGranted by remember { mutableStateOf(PermissionSupport.hasRequiredPermissions(context)) }
    val permissions = rememberLauncherForActivityResult(ActivityResultContracts.RequestMultiplePermissions()) { permissionsGranted = PermissionSupport.hasRequiredPermissions(context) }
    var clipboardEnabled by remember { mutableStateOf(runtime.clipboardEnabled) }
    val backgroundClipboard by runtime.backgroundClipboard.collectAsStateWithLifecycle()
    val shizukuInstalled by runtime.shizukuInstalled.collectAsStateWithLifecycle()
    var autoReceive by remember { mutableStateOf(runtime.autoReceive) }
    // The peer chosen for the next picked file; null keeps the offer until a target is chosen.
    var selectedPeer by remember { mutableStateOf<String?>(null) }
    var acceptedOffers by remember { mutableStateOf(setOf<ULong>()) }
    val directory = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { if (it != null) runtime.files.selectReceiveDirectory(it) }
    val picker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        if (uri != null) {
            val offer = runtime.files.offer(uri)
            val peer = selectedPeer
            if (peer != null) runtime.sendFile(peer, offer) else runtime.sharedOffer = offer
        }
    }
    val peers = events.mapNotNull { (it as? MobileEvent.PeerConnected)?.let { peer -> peer.deviceId to peer.name } }.distinctBy { it.first }
    // Offers whose transfer already started or finished are no longer waiting for the user.
    val settled = events.filterIsInstance<MobileEvent.TransferProgress>().map { it.transferId }.toSet()
    val offers = events.mapNotNull { (it as? MobileEvent.FileOfferReceived)?.offer }.filter { it.transferId !in settled }
    var handledPairings by remember { mutableStateOf(setOf<String>()) }
    val pairing = events.lastOrNull { it is MobileEvent.PairingRequired && it.peerId !in handledPairings } as? MobileEvent.PairingRequired
    val shared = runtime.sharedOffer
    val connection = events.lastOrNull { it is MobileEvent.StateChanged } as? MobileEvent.StateChanged
    val running = connection?.state == ConnectionState.RUNNING
    // Only the newest event may report a problem, so a recovered session clears its error.
    var dismissedError by remember { mutableStateOf<String?>(null) }
    val lastError = (events.lastOrNull() as? MobileEvent.Error)?.detail
    val problem = (lastError ?: connection?.detail?.takeIf { connection.state == ConnectionState.FAILED && events.lastOrNull() == connection })
        ?.takeUnless { it == dismissedError }

    pairing?.let { request ->
        val answer: (Boolean) -> Unit = { accepted ->
            handledPairings = handledPairings + request.peerId
            // The request may already be gone; the engine treats that as a no-op.
            runCatching { runtime.confirmPairing(request.peerId, accepted) }
        }
        AlertDialog(onDismissRequest = {}, title = { Text("Verify device") }, text = { Text("Confirm that ${request.peerName} shows ${request.sas}.") }, confirmButton = { TextButton(onClick = { answer(true) }) { Text("Match") } }, dismissButton = { TextButton(onClick = { answer(false) }) { Text("Cancel") } })
    }
    Scaffold(topBar = { TopAppBar(title = { Text("xtrans") }) }) { padding ->
        LazyColumn(Modifier.padding(padding).padding(16.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
            item {
                Text(if (permissionsGranted) "Device ${runtime.deviceId}" else "Allow nearby devices and notifications to sync.")
                if (!permissionsGranted) Button(onClick = { permissions.launch(PermissionSupport.requiredPermissions()) }) { Text("Grant permissions") }
                Button(onClick = { if (running) context.stopService(Intent(context, XtransService::class.java)) else startSync() }, enabled = permissionsGranted) {
                    Text(if (running) "Stop nearby sync" else "Start nearby sync")
                }
                if (problem != null) Row(verticalAlignment = Alignment.CenterVertically) {
                    Text("Error: $problem", Modifier.weight(1f), color = MaterialTheme.colorScheme.error)
                    TextButton(onClick = { dismissedError = problem }) { Text("Dismiss") }
                }
                TextButton(onClick = batterySettings) { Text("Allow background activity") }
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Text("Clipboard sync", Modifier.weight(1f))
                    Switch(checked = clipboardEnabled, onCheckedChange = { clipboardEnabled = it; runtime.setClipboardEnabled(it) })
                }
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Text("Background clipboard", Modifier.weight(1f))
                    Text(when { backgroundClipboard -> "through Shizuku"; shizukuInstalled -> "foreground only"; else -> "needs Shizuku" })
                }
                if (shizukuInstalled && !backgroundClipboard) Button(onClick = requestShizuku) { Text("Allow background clipboard") }
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Text("Accept incoming files", Modifier.weight(1f))
                    Switch(checked = autoReceive, onCheckedChange = { autoReceive = it; runtime.setAutoReceive(it) })
                }
                Button(onClick = { directory.launch(null) }) { Text("Choose receive folder") }
            }
            if (shared != null) item {
                Text("Ready to share ${shared.name} (${shared.size} bytes)")
                peers.forEach { (id, _) -> TextButton(onClick = { runtime.sendFile(id, shared); runtime.sharedOffer = null }) { Text("Send to $id") } }
            }
            item { Text("Nearby devices", style = MaterialTheme.typography.titleMedium) }
            items(peers) { (id, name) ->
                Row(Modifier.fillMaxWidth(), verticalAlignment = Alignment.CenterVertically) {
                    Text(name, Modifier.weight(1f)); Text(id.take(12)); TextButton(onClick = { selectedPeer = id; picker.launch(arrayOf("*/*")) }) { Text("Send file") }
                }
            }
            items(offers) { offer ->
                Card { Column(Modifier.padding(12.dp)) {
                    Text("${offer.name} · ${offer.size} bytes")
                    if (offer.transferId !in acceptedOffers) Row {
                        TextButton(onClick = { runtime.acceptFile(offer.transferId, true); acceptedOffers = acceptedOffers + offer.transferId }) { Text("Accept") }
                        TextButton(onClick = { runtime.acceptFile(offer.transferId, false); acceptedOffers = acceptedOffers + offer.transferId }) { Text("Reject") }
                    }
                } }
            }
            item { Text("Activity", style = MaterialTheme.typography.titleMedium) }
            // One row per transfer; associateBy keeps the latest state of each.
            items(events.filterIsInstance<MobileEvent.TransferProgress>().associateBy { it.transferId }.values.toList()) { progress ->
                Text(progress.name.ifBlank { "Transfer ${progress.transferId}" })
                LinearProgressIndicator(progress = { if (progress.totalBytes == 0uL) 0f else (progress.bytesDone.toFloat() / progress.totalBytes.toFloat()).coerceIn(0f, 1f) }, modifier = Modifier.fillMaxWidth())
                Text("${progress.bytesDone} / ${progress.totalBytes} bytes · ${progress.status}")
            }
            items(events.filterIsInstance<MobileEvent.ClipboardReceived>().takeLast(5)) { clip -> Text("Clipboard: ${clip.preview}") }
        }
    }
}
