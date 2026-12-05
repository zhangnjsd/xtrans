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
        if (intent?.action == Intent.ACTION_SEND && uri != null) {
            runtime.offerFile(
                uri,
                intent.flags,
                onOffer = { runtime.queueFileOffer(it) },
                onError = { runtime.toast("Could not share file: ${it.message ?: "unknown error"}") },
            )
        }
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
    val connection by runtime.connection.collectAsStateWithLifecycle()
    val peers by runtime.peers.collectAsStateWithLifecycle()
    val hasReceiveDirectory by runtime.receiveDirectoryAvailable.collectAsStateWithLifecycle()
    val shared by runtime.sharedOffer.collectAsStateWithLifecycle()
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
    val directory = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { tree ->
        if (tree != null) runtime.selectReceiveDirectory(
            tree,
            Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION or Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION,
            onResult = { runtime.toast("Receive folder selected") },
            onError = { runtime.toast("Could not select receive folder: ${it.message ?: "unknown error"}") },
        )
    }
    val picker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        if (uri != null) runtime.offerFile(
            uri,
            Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION,
            onOffer = { offer ->
                val peer = selectedPeer
                if (peer != null) runtime.sendFile(
                    peer,
                    offer,
                    onSent = { selectedPeer = null },
                    onError = {
                        selectedPeer = null
                        runtime.queueFileOffer(offer, flush = false)
                        runtime.toast("Could not send file: ${it.message ?: "unknown error"}")
                    },
                ) else runtime.queueFileOffer(offer)
            },
            onError = { runtime.toast("Could not open file: ${it.message ?: "unknown error"}") },
        )
    }
    // Offers whose transfer already started or finished are no longer waiting for the user.
    val settled = events.filterIsInstance<MobileEvent.TransferProgress>().map { it.transferId }.toSet()
    val offers = events.mapNotNull { (it as? MobileEvent.FileOfferReceived)?.offer }.filter { it.transferId !in settled }
    var handledPairings by remember { mutableStateOf(listOf<MobileEvent.PairingRequired>()) }
    val pairing = events.lastOrNull { event -> event is MobileEvent.PairingRequired && handledPairings.none { it === event } } as? MobileEvent.PairingRequired
    var previousPeerIds by remember { mutableStateOf(peers.keys) }
    LaunchedEffect(connection) {
        if (connection != ConnectionState.RUNNING) handledPairings = emptyList()
    }
    LaunchedEffect(peers.keys) {
        if (previousPeerIds.isNotEmpty() && peers.isEmpty()) handledPairings = emptyList()
        previousPeerIds = peers.keys
    }
    val running = connection == ConnectionState.RUNNING
    val lastError = events.lastOrNull { it is MobileEvent.Error } as? MobileEvent.Error
    val failure = if (connection == ConnectionState.FAILED) events.lastOrNull { it is MobileEvent.StateChanged && it.state == ConnectionState.FAILED } as? MobileEvent.StateChanged else null
    var dismissedProblems by remember { mutableStateOf(listOf<MobileEvent>()) }
    val problemEvent = (lastError ?: failure)?.takeUnless { event -> dismissedProblems.any { it === event } }
    val problem = when (problemEvent) {
        is MobileEvent.Error -> problemEvent.detail
        is MobileEvent.StateChanged -> problemEvent.detail
        else -> null
    }

    pairing?.let { request ->
        val answer: (Boolean) -> Unit = { accepted ->
            handledPairings = handledPairings + request
            runtime.confirmPairing(
                request.peerId,
                accepted,
                onError = { handledPairings = handledPairings.filterNot { it === request } },
            )
        }
        AlertDialog(onDismissRequest = {}, title = { Text("Verify device") }, text = { Text("Confirm that ${request.peerName} shows ${request.sas}.") }, confirmButton = { TextButton(onClick = { answer(true) }) { Text("Match") } }, dismissButton = { TextButton(onClick = { answer(false) }) { Text("Cancel") } })
    }
    Scaffold(topBar = { TopAppBar(title = { Text("xtrans") }) }) { padding ->
        LazyColumn(Modifier.padding(padding).padding(16.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
            item {
                Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text(if (permissionsGranted) "Device ${runtime.deviceId}" else "Allow nearby devices and notifications to sync.")
                    if (!permissionsGranted) Button(onClick = { permissions.launch(PermissionSupport.requiredPermissions(context)) }) { Text("Grant permissions") }
                    Button(onClick = { if (running) context.stopService(Intent(context, XtransService::class.java)) else startSync() }, enabled = permissionsGranted) {
                        Text(if (running) "Stop nearby sync" else "Start nearby sync")
                    }
                    if (problem != null) Row(verticalAlignment = Alignment.CenterVertically) {
                        Text("Error: $problem", Modifier.weight(1f), color = MaterialTheme.colorScheme.error)
                        TextButton(onClick = { problemEvent?.let { dismissedProblems = dismissedProblems + it } }) { Text("Dismiss") }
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
                    Text(when {
                        !hasReceiveDirectory -> "Choose a receive folder before accepting files."
                        autoReceive -> "Incoming files are accepted automatically."
                        else -> "Incoming files wait for approval."
                    })
                    Button(onClick = { directory.launch(null) }) { Text("Choose receive folder") }
                }
            }
            shared?.let { offer -> item {
                Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text("Ready to share ${offer.name} (${offer.size} bytes)")
                    if (peers.isEmpty()) Text("Waiting for a nearby device.")
                    peers.keys.forEach { id -> TextButton(onClick = { runtime.sendFile(id, offer, onError = { runtime.toast("Could not send file: ${it.message ?: "unknown error"}") }) }) { Text("Send to $id") } }
                }
            } }
            item { Text("Nearby devices", style = MaterialTheme.typography.titleMedium) }
            items(peers.keys.toList()) { id ->
                Row(Modifier.fillMaxWidth(), verticalAlignment = Alignment.CenterVertically) {
                    Text(peers[id].orEmpty(), Modifier.weight(1f)); Text(id.take(12)); TextButton(onClick = { selectedPeer = id; picker.launch(arrayOf("*/*")) }) { Text("Send file") }
                }
            }
            items(offers) { offer ->
                Card { Column(Modifier.padding(12.dp)) {
                    Text("${offer.name} · ${offer.size} bytes")
                    if (!hasReceiveDirectory) Text("Choose a receive folder before accepting this file.")
                    if (offer.transferId !in acceptedOffers) Row {
                        TextButton(
                            onClick = {
                                runtime.acceptFile(
                                    offer.transferId,
                                    true,
                                    onResult = { acceptedOffers = acceptedOffers + offer.transferId },
                                    onError = { runtime.toast("Could not accept file: ${it.message ?: "unknown error"}") },
                                )
                            },
                            enabled = hasReceiveDirectory,
                        ) { Text("Accept") }
                        TextButton(onClick = {
                            runtime.acceptFile(
                                offer.transferId,
                                false,
                                onResult = { acceptedOffers = acceptedOffers + offer.transferId },
                                onError = { runtime.toast("Could not reject file: ${it.message ?: "unknown error"}") },
                            )
                        }) { Text("Reject") }
                    }
                } }
            }
            item { Text("Activity", style = MaterialTheme.typography.titleMedium) }
            // One row per transfer; associateBy keeps the latest state of each.
            items(events.filterIsInstance<MobileEvent.TransferProgress>().associateBy { it.transferId }.values.toList()) { progress ->
                Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                    Text(progress.name.ifBlank { "Transfer ${progress.transferId}" })
                    LinearProgressIndicator(progress = { if (progress.totalBytes == 0uL) 0f else (progress.bytesDone.toFloat() / progress.totalBytes.toFloat()).coerceIn(0f, 1f) }, modifier = Modifier.fillMaxWidth())
                    Text("${progress.bytesDone} / ${progress.totalBytes} bytes · ${progress.status}")
                }
            }
            items(events.filterIsInstance<MobileEvent.ClipboardReceived>().takeLast(5)) { clip -> Text("Clipboard: ${clip.preview}") }
        }
    }
}
