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
import org.xtrans.core.XtransRuntime
import uniffi.xtrans.MobileEvent

class MainActivity : ComponentActivity() {
    private val runtime by lazy { (application as XtransApplication).runtime }
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        handleShare(intent)
        setContent { MaterialTheme { XtransScreen(runtime, ::startSync, ::openBatterySettings) } }
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        handleShare(intent)
    }

    private fun handleShare(intent: Intent?) {
        val uri = if (android.os.Build.VERSION.SDK_INT >= 33) intent?.getParcelableExtra(Intent.EXTRA_STREAM, Uri::class.java)
        else @Suppress("DEPRECATION") intent?.getParcelableExtra(Intent.EXTRA_STREAM)
        if (intent?.action == Intent.ACTION_SEND && uri != null) runCatching { runtime.sharedOffer = runtime.files.offer(uri) }
    }

    private fun startSync() = XtransService.start(this)
    private fun openBatterySettings() {
        try { startActivity(Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS, Uri.parse("package:$packageName"))) }
        catch (_: ActivityNotFoundException) { startActivity(Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)) }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun XtransScreen(runtime: XtransRuntime, startSync: () -> Unit, batterySettings: () -> Unit) {
    val events by runtime.events.collectAsStateWithLifecycle()
    val context = androidx.compose.ui.platform.LocalContext.current
    var permissionsGranted by remember { mutableStateOf(PermissionSupport.hasRequiredPermissions(context)) }
    val permissions = rememberLauncherForActivityResult(ActivityResultContracts.RequestMultiplePermissions()) { permissionsGranted = PermissionSupport.hasRequiredPermissions(context) }
    val directory = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { if (it != null) runtime.files.selectReceiveDirectory(it) }
    val picker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocument()) {
        if (it != null) {
            val offer = runtime.files.offer(it)
            selectedPeer?.let { peer -> runtime.sendFile(peer, offer) } ?: run { runtime.sharedOffer = offer }
        }
    }
    val peers = events.mapNotNull { (it as? MobileEvent.PeerConnected)?.let { peer -> peer.deviceId to peer.name } }.distinctBy { it.first }
    val offers = events.mapNotNull { (it as? MobileEvent.FileOfferReceived)?.offer }
    val pairing = events.lastOrNull { it is MobileEvent.PairingRequired } as? MobileEvent.PairingRequired
    val shared = runtime.sharedOffer
    var clipboardEnabled by remember { mutableStateOf(false) }
    var selectedPeer by remember { mutableStateOf<String?>(null) }
    var acceptedOffers by remember { mutableStateOf(setOf<ULong>()) }

    pairing?.let { request ->
        AlertDialog(onDismissRequest = {}, title = { Text("Verify device") }, text = { Text("Confirm that both devices show ${request.sas}.") }, confirmButton = { TextButton(onClick = { runtime.confirmPairing(request.peerId, true) }) { Text("Match") } }, dismissButton = { TextButton(onClick = { runtime.confirmPairing(request.peerId, false) }) { Text("Cancel") } })
    }
    Scaffold(topBar = { TopAppBar(title = { Text("xtrans") }) }) { padding ->
        LazyColumn(Modifier.padding(padding).padding(16.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
            item {
                Text(if (permissionsGranted) "Device ${runtime.deviceId}" else "Allow nearby devices and notifications to sync.")
                if (!permissionsGranted) Button(onClick = { permissions.launch(PermissionSupport.requiredPermissions()) }) { Text("Grant permissions") }
                Button(onClick = startSync, enabled = permissionsGranted) { Text("Start nearby sync") }
                TextButton(onClick = batterySettings) { Text("Allow background activity") }
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Text("Clipboard sync", Modifier.weight(1f))
                    Switch(checked = clipboardEnabled, onCheckedChange = { clipboardEnabled = it; runtime.setClipboardEnabled(it) })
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
            items(events.filterIsInstance<MobileEvent.TransferProgress>()) { progress ->
                Text(progress.name.ifBlank { "Transfer ${progress.transferId}" })
                LinearProgressIndicator(progress = { if (progress.totalBytes == 0uL) 0f else (progress.bytesDone.toFloat() / progress.totalBytes.toFloat()).coerceIn(0f, 1f) }, modifier = Modifier.fillMaxWidth())
                Text("${progress.bytesDone} / ${progress.totalBytes} bytes · ${progress.status}")
            }
            items(events.filterIsInstance<MobileEvent.ClipboardReceived>()) { clip -> Text("Clipboard: ${clip.preview}") }
        }
    }
}
