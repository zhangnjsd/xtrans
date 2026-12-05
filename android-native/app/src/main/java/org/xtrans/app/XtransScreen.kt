package org.xtrans.app

import android.content.Intent
import android.net.Uri
import android.provider.Settings
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedCard
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.compose.LifecycleEventEffect
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import org.xtrans.core.XtransRuntime
import uniffi.xtrans.ConnectionState
import uniffi.xtrans.MobileEvent
import java.util.Locale

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun XtransScreen(
    runtime: XtransRuntime,
    startSync: () -> Unit,
    batterySettings: () -> Unit,
    requestShizuku: () -> Unit,
) {
    val events by runtime.events.collectAsStateWithLifecycle()
    val connection by runtime.connection.collectAsStateWithLifecycle()
    val peers by runtime.peers.collectAsStateWithLifecycle()
    val hasReceiveDirectory by runtime.receiveDirectoryAvailable.collectAsStateWithLifecycle()
    val receiveDirectoryLabel by runtime.receiveDirectoryLabel.collectAsStateWithLifecycle()
    val shared by runtime.sharedOffer.collectAsStateWithLifecycle()
    val context = LocalContext.current

    var permissionsGranted by remember { mutableStateOf(PermissionSupport.hasRequiredPermissions(context)) }
    var permissionRequestAttempted by rememberSaveable { mutableStateOf(false) }
    val permissions = rememberLauncherForActivityResult(ActivityResultContracts.RequestMultiplePermissions()) {
        permissionsGranted = PermissionSupport.hasRequiredPermissions(context)
    }
    LifecycleEventEffect(Lifecycle.Event.ON_RESUME) {
        permissionsGranted = PermissionSupport.hasRequiredPermissions(context)
    }
    LaunchedEffect(Unit) {
        if (!permissionsGranted && !permissionRequestAttempted) {
            permissionRequestAttempted = true
            permissions.launch(PermissionSupport.requiredPermissions(context))
        }
    }

    var clipboardEnabled by remember { mutableStateOf(runtime.clipboardEnabled) }
    val backgroundClipboard by runtime.backgroundClipboard.collectAsStateWithLifecycle()
    val shizukuInstalled by runtime.shizukuInstalled.collectAsStateWithLifecycle()
    var shizukuRequestAttempted by rememberSaveable { mutableStateOf(false) }
    LaunchedEffect(shizukuInstalled, backgroundClipboard) {
        if (shizukuInstalled && !backgroundClipboard && !shizukuRequestAttempted) {
            shizukuRequestAttempted = true
            requestShizuku()
        }
    }

    var autoReceive by remember { mutableStateOf(runtime.autoReceive) }
    var selectedPeer by remember { mutableStateOf<String?>(null) }
    var acceptedOffers by remember { mutableStateOf(setOf<ULong>()) }
    val directory = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { tree ->
        if (tree != null) {
            runtime.selectReceiveDirectory(
                tree,
                Intent.FLAG_GRANT_READ_URI_PERMISSION or
                    Intent.FLAG_GRANT_WRITE_URI_PERMISSION or
                    Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION,
                onResult = { runtime.toast("Receive folder selected") },
                onError = { runtime.toast("Could not select receive folder: ${it.message ?: "unknown error"}") },
            )
        }
    }
    val picker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        if (uri != null) {
            runtime.offerFile(
                uri,
                Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION,
                onOffer = { offer ->
                    val peer = selectedPeer
                    if (peer != null) {
                        runtime.sendFile(
                            peer,
                            offer,
                            onSent = { selectedPeer = null },
                            onError = {
                                selectedPeer = null
                                runtime.queueFileOffer(offer, flush = false)
                                runtime.toast("Could not send file: ${it.message ?: "unknown error"}")
                            },
                        )
                    } else {
                        runtime.queueFileOffer(offer)
                    }
                },
                onError = { runtime.toast("Could not open file: ${it.message ?: "unknown error"}") },
            )
        }
    }

    val settled = events.filterIsInstance<MobileEvent.TransferProgress>().map { it.transferId }.toSet()
    val offers = events.mapNotNull { (it as? MobileEvent.FileOfferReceived)?.offer }
        .filter { it.transferId !in settled }
    var handledPairings by remember { mutableStateOf(listOf<MobileEvent.PairingRequired>()) }
    val pairing = events.lastOrNull { event ->
        event is MobileEvent.PairingRequired && handledPairings.none { it === event }
    } as? MobileEvent.PairingRequired
    var previousPeerIds by remember { mutableStateOf(peers.keys) }
    LaunchedEffect(connection) {
        if (connection != ConnectionState.RUNNING) handledPairings = emptyList()
    }
    LaunchedEffect(peers.keys) {
        if (previousPeerIds.isNotEmpty() && peers.isEmpty()) handledPairings = emptyList()
        previousPeerIds = peers.keys
    }

    val running = connection == ConnectionState.RUNNING
    val failed = connection == ConnectionState.FAILED
    val lastError = events.lastOrNull { it is MobileEvent.Error } as? MobileEvent.Error
    val failure = if (failed) {
        events.lastOrNull { it is MobileEvent.StateChanged && it.state == ConnectionState.FAILED } as? MobileEvent.StateChanged
    } else {
        null
    }
    var dismissedProblems by remember { mutableStateOf(listOf<MobileEvent>()) }
    val problemEvent = (lastError ?: failure)?.takeUnless { event -> dismissedProblems.any { it === event } }
    val problem = when (problemEvent) {
        is MobileEvent.Error -> problemEvent.detail
        is MobileEvent.StateChanged -> problemEvent.detail
        else -> null
    }
    val activity = events.filterIsInstance<MobileEvent.TransferProgress>()
        .associateBy { it.transferId }
        .values
        .toList()
    val clips = events.filterIsInstance<MobileEvent.ClipboardReceived>().takeLast(5).reversed()
    val sortedPeers = peers.entries.sortedBy { it.value.lowercase(Locale.getDefault()) }

    pairing?.let { request ->
        val answer: (Boolean) -> Unit = { accepted ->
            handledPairings = handledPairings + request
            runtime.confirmPairing(
                request.peerId,
                accepted,
                onError = { handledPairings = handledPairings.filterNot { it === request } },
            )
        }
        AlertDialog(
            onDismissRequest = {},
            title = { Text("Verify device") },
            text = { Text("Confirm that ${request.peerName} shows ${request.sas}.") },
            confirmButton = { TextButton(onClick = { answer(true) }) { Text("Match") } },
            dismissButton = { TextButton(onClick = { answer(false) }) { Text("Cancel") } },
        )
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = {
                    Column {
                        Text("xtrans", style = MaterialTheme.typography.titleLarge, fontWeight = FontWeight.SemiBold)
                        Text(
                            "Nearby transfer",
                            style = MaterialTheme.typography.labelMedium,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                },
                actions = {
                    StatusBadge(
                        running = running,
                        failed = failed,
                        modifier = Modifier.padding(end = 16.dp),
                    )
                },
                colors = TopAppBarDefaults.topAppBarColors(
                    containerColor = MaterialTheme.colorScheme.surface,
                ),
            )
        },
    ) { padding ->
        LazyColumn(
            modifier = Modifier
                .fillMaxWidth()
                .padding(padding),
            contentPadding = PaddingValues(16.dp),
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            item {
                DeviceCard(
                    deviceId = runtime.deviceId,
                    receiveDirectoryLabel = receiveDirectoryLabel,
                    running = running,
                    permissionsGranted = permissionsGranted,
                    onToggleSync = {
                        if (running) {
                            context.stopService(Intent(context, XtransService::class.java))
                        } else {
                            startSync()
                        }
                    },
                )
            }

            if (!permissionsGranted) {
                item {
                    PermissionCard(
                        onGrant = {
                            permissionRequestAttempted = true
                            permissions.launch(PermissionSupport.requiredPermissions(context))
                        },
                        onOpenSettings = {
                            context.startActivity(
                                Intent(
                                    Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
                                    Uri.parse("package:${context.packageName}"),
                                ),
                            )
                        },
                    )
                }
            }

            if (problem != null) {
                item {
                    ProblemCard(
                        problem = problem,
                        onDismiss = { problemEvent?.let { dismissedProblems = dismissedProblems + it } },
                    )
                }
            }

            item {
                PreferencesCard(
                    clipboardEnabled = clipboardEnabled,
                    onClipboardChange = {
                        clipboardEnabled = it
                        runtime.setClipboardEnabled(it)
                    },
                    backgroundClipboard = backgroundClipboard,
                    shizukuInstalled = shizukuInstalled,
                    requestShizuku = requestShizuku,
                    autoReceive = autoReceive,
                    onAutoReceiveChange = {
                        autoReceive = it
                        runtime.setAutoReceive(it)
                    },
                    hasReceiveDirectory = hasReceiveDirectory,
                    receiveDirectoryLabel = receiveDirectoryLabel,
                    onChangeFolder = { directory.launch(null) },
                    onResetFolder = {
                        runtime.useDefaultReceiveDirectory(
                            onResult = { runtime.toast("Receive folder reset to Download/xtrans") },
                            onError = { runtime.toast("Could not reset receive folder: ${it.message ?: "unknown error"}") },
                        )
                    },
                    batterySettings = batterySettings,
                )
            }

            shared?.let { offer ->
                item {
                    SharedFileCard(
                        offer = offer,
                        peers = sortedPeers,
                        onSend = { peerId ->
                            runtime.sendFile(
                                peerId,
                                offer,
                                onError = { runtime.toast("Could not send file: ${it.message ?: "unknown error"}") },
                            )
                        },
                    )
                }
            }

            item { SectionHeader("Nearby devices", sortedPeers.size) }
            if (sortedPeers.isEmpty()) {
                item { EmptyCard("Paired devices will appear here when they are nearby.") }
            } else {
                items(sortedPeers, key = { it.key }) { (id, name) ->
                    PeerCard(
                        peerId = id,
                        peerName = name,
                        onSendFile = {
                            selectedPeer = id
                            picker.launch(arrayOf("*/*"))
                        },
                    )
                }
            }

            if (offers.isNotEmpty()) {
                item { SectionHeader("Incoming files", offers.size) }
                items(offers, key = { it.transferId }) { offer ->
                    IncomingOfferCard(
                        offer = offer,
                        hasReceiveDirectory = hasReceiveDirectory,
                        answered = offer.transferId in acceptedOffers,
                        onAccept = {
                            runtime.acceptFile(
                                offer.transferId,
                                true,
                                onResult = { acceptedOffers = acceptedOffers + offer.transferId },
                                onError = { runtime.toast("Could not accept file: ${it.message ?: "unknown error"}") },
                            )
                        },
                        onReject = {
                            runtime.acceptFile(
                                offer.transferId,
                                false,
                                onResult = { acceptedOffers = acceptedOffers + offer.transferId },
                                onError = { runtime.toast("Could not reject file: ${it.message ?: "unknown error"}") },
                            )
                        },
                    )
                }
            }

            item { SectionHeader("Activity", activity.size + clips.size) }
            if (activity.isEmpty() && clips.isEmpty()) {
                item { EmptyCard("Transfers and clipboard activity will appear here.") }
            } else {
                items(activity.reversed(), key = { "transfer-${it.transferId}" }) { progress ->
                    ActivityCard(progress)
                }
                items(clips) { clip ->
                    ClipboardCard(clip)
                }
            }
        }
    }
}

@Composable
private fun DeviceCard(
    deviceId: String,
    receiveDirectoryLabel: String,
    running: Boolean,
    permissionsGranted: Boolean,
    onToggleSync: () -> Unit,
) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.primaryContainer,
            contentColor = MaterialTheme.colorScheme.onPrimaryContainer,
        ),
    ) {
        Column(
            modifier = Modifier.padding(20.dp),
            verticalArrangement = Arrangement.spacedBy(14.dp),
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(14.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                DeviceAvatar()
                Column(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(3.dp)) {
                    Text("This device", style = MaterialTheme.typography.labelMedium)
                    Text(
                        deviceId,
                        style = MaterialTheme.typography.headlineSmall,
                        fontWeight = FontWeight.SemiBold,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                    Text(
                        "Save to $receiveDirectoryLabel",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onPrimaryContainer.copy(alpha = 0.78f),
                    )
                }
            }
            Button(
                onClick = onToggleSync,
                enabled = permissionsGranted,
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(min = 52.dp),
            ) {
                Text(if (running) "Stop nearby sync" else "Start nearby sync")
            }
            if (!permissionsGranted) {
                Text(
                    "Grant permissions before starting sync.",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onPrimaryContainer.copy(alpha = 0.78f),
                )
            }
        }
    }
}

@Composable
private fun DeviceAvatar() {
    Surface(
        modifier = Modifier.size(52.dp),
        shape = CircleShape,
        color = MaterialTheme.colorScheme.primary,
        contentColor = MaterialTheme.colorScheme.onPrimary,
    ) {
        Box(contentAlignment = Alignment.Center) {
            Text("XT", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.Bold)
        }
    }
}

@Composable
private fun PermissionCard(onGrant: () -> Unit, onOpenSettings: () -> Unit) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.secondaryContainer),
    ) {
        Column(
            modifier = Modifier.padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            Text("Permissions required", style = MaterialTheme.typography.titleMedium)
            Text(
                "Allow nearby devices and notifications so xtrans can discover peers and keep sync running.",
                style = MaterialTheme.typography.bodyMedium,
            )
            Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                Button(onClick = onGrant, modifier = Modifier.weight(1f)) { Text("Grant") }
                OutlinedButton(onClick = onOpenSettings, modifier = Modifier.weight(1f)) { Text("Settings") }
            }
        }
    }
}

@Composable
private fun ProblemCard(problem: String, onDismiss: () -> Unit) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.errorContainer,
            contentColor = MaterialTheme.colorScheme.onErrorContainer,
        ),
    ) {
        Row(
            modifier = Modifier.padding(start = 16.dp, top = 12.dp, bottom = 12.dp, end = 4.dp),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Text(problem, modifier = Modifier.weight(1f), style = MaterialTheme.typography.bodyMedium)
            TextButton(onClick = onDismiss) { Text("Dismiss") }
        }
    }
}

@Composable
private fun PreferencesCard(
    clipboardEnabled: Boolean,
    onClipboardChange: (Boolean) -> Unit,
    backgroundClipboard: Boolean,
    shizukuInstalled: Boolean,
    requestShizuku: () -> Unit,
    autoReceive: Boolean,
    onAutoReceiveChange: (Boolean) -> Unit,
    hasReceiveDirectory: Boolean,
    receiveDirectoryLabel: String,
    onChangeFolder: () -> Unit,
    onResetFolder: () -> Unit,
    batterySettings: () -> Unit,
) {
    Card(modifier = Modifier.fillMaxWidth()) {
        Column(
            modifier = Modifier.padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            Text("Preferences", style = MaterialTheme.typography.titleMedium)
            SettingSwitchRow(
                title = "Clipboard sync",
                supporting = "Share clipboard text and images with paired devices.",
                checked = clipboardEnabled,
                onCheckedChange = onClipboardChange,
            )
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(12.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Column(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(2.dp)) {
                    Text("Background clipboard", style = MaterialTheme.typography.bodyLarge)
                    Text(
                        when {
                            backgroundClipboard -> "Active through Shizuku"
                            shizukuInstalled -> "Foreground only"
                            else -> "Requires Shizuku"
                        },
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
                if (shizukuInstalled && !backgroundClipboard) {
                    TextButton(onClick = requestShizuku) { Text("Allow") }
                }
            }
            HorizontalDivider()
            SettingSwitchRow(
                title = "Accept incoming files",
                supporting = if (hasReceiveDirectory) {
                    "Save incoming files to $receiveDirectoryLabel."
                } else {
                    "Choose a writable receive folder first."
                },
                checked = autoReceive,
                onCheckedChange = onAutoReceiveChange,
            )
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                OutlinedButton(onClick = onChangeFolder, modifier = Modifier.weight(1f)) {
                    Text("Change folder")
                }
                if (receiveDirectoryLabel != "Download/xtrans") {
                    TextButton(onClick = onResetFolder, modifier = Modifier.weight(1f)) {
                        Text("Use default")
                    }
                }
            }
            TextButton(onClick = batterySettings, modifier = Modifier.fillMaxWidth()) {
                Text("Battery settings")
            }
        }
    }
}

@Composable
private fun SettingSwitchRow(
    title: String,
    supporting: String,
    checked: Boolean,
    onCheckedChange: (Boolean) -> Unit,
) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = Arrangement.spacedBy(16.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Column(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(2.dp)) {
            Text(title, style = MaterialTheme.typography.bodyLarge)
            Text(
                supporting,
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }
        Switch(checked = checked, onCheckedChange = onCheckedChange)
    }
}

@Composable
private fun SharedFileCard(
    offer: uniffi.xtrans.FileOffer,
    peers: List<Map.Entry<String, String>>,
    onSend: (String) -> Unit,
) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.tertiaryContainer),
    ) {
        Column(
            modifier = Modifier.padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            Text("Ready to share", style = MaterialTheme.typography.titleMedium)
            Text(offer.name, style = MaterialTheme.typography.bodyLarge, fontWeight = FontWeight.Medium)
            Text(formatBytes(offer.size), style = MaterialTheme.typography.bodySmall)
            if (peers.isEmpty()) {
                Text("Waiting for a nearby device.", style = MaterialTheme.typography.bodyMedium)
            } else {
                peers.forEach { (id, name) ->
                    OutlinedButton(onClick = { onSend(id) }, modifier = Modifier.fillMaxWidth()) {
                        Text("Send to $name", maxLines = 1, overflow = TextOverflow.Ellipsis)
                    }
                }
            }
        }
    }
}

@Composable
private fun PeerCard(peerId: String, peerName: String, onSendFile: () -> Unit) {
    OutlinedCard(modifier = Modifier.fillMaxWidth()) {
        Row(
            modifier = Modifier.padding(14.dp),
            horizontalArrangement = Arrangement.spacedBy(12.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            PeerAvatar(peerName)
            Column(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(2.dp)) {
                Text(
                    peerName,
                    style = MaterialTheme.typography.bodyLarge,
                    fontWeight = FontWeight.Medium,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                )
                Text(
                    peerId.take(12),
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                )
            }
            OutlinedButton(onClick = onSendFile) { Text("Send file") }
        }
    }
}

@Composable
private fun PeerAvatar(name: String) {
    Surface(
        modifier = Modifier.size(42.dp),
        shape = CircleShape,
        color = MaterialTheme.colorScheme.secondaryContainer,
        contentColor = MaterialTheme.colorScheme.onSecondaryContainer,
    ) {
        Box(contentAlignment = Alignment.Center) {
            Text(
                name.trim().firstOrNull()?.uppercase() ?: "?",
                style = MaterialTheme.typography.titleMedium,
                fontWeight = FontWeight.SemiBold,
            )
        }
    }
}

@Composable
private fun IncomingOfferCard(
    offer: uniffi.xtrans.IncomingFile,
    hasReceiveDirectory: Boolean,
    answered: Boolean,
    onAccept: () -> Unit,
    onReject: () -> Unit,
) {
    Card(modifier = Modifier.fillMaxWidth()) {
        Column(
            modifier = Modifier.padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            Text("Incoming file", style = MaterialTheme.typography.labelMedium, color = MaterialTheme.colorScheme.primary)
            Text(offer.name, style = MaterialTheme.typography.titleMedium, maxLines = 2, overflow = TextOverflow.Ellipsis)
            Text(formatBytes(offer.size), style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
            if (!hasReceiveDirectory) {
                Text(
                    "Choose a receive folder before accepting this file.",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.error,
                )
            }
            if (!answered) {
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    Button(onClick = onAccept, enabled = hasReceiveDirectory, modifier = Modifier.weight(1f)) {
                        Text("Accept")
                    }
                    OutlinedButton(onClick = onReject, modifier = Modifier.weight(1f)) {
                        Text("Reject")
                    }
                }
            }
        }
    }
}

@Composable
private fun ActivityCard(progress: MobileEvent.TransferProgress) {
    Card(modifier = Modifier.fillMaxWidth()) {
        Column(
            modifier = Modifier.padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Text(
                progress.name.ifBlank { "Transfer ${progress.transferId}" },
                style = MaterialTheme.typography.bodyLarge,
                fontWeight = FontWeight.Medium,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis,
            )
            LinearProgressIndicator(
                progress = {
                    if (progress.totalBytes == 0uL) {
                        0f
                    } else {
                        (progress.bytesDone.toFloat() / progress.totalBytes.toFloat()).coerceIn(0f, 1f)
                    }
                },
                modifier = Modifier.fillMaxWidth(),
            )
            Text(
                "${formatBytes(progress.bytesDone)} / ${formatBytes(progress.totalBytes)} · ${progress.status}",
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }
    }
}

@Composable
private fun ClipboardCard(clip: MobileEvent.ClipboardReceived) {
    Card(modifier = Modifier.fillMaxWidth()) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(4.dp),
        ) {
            Text(
                "Clipboard",
                style = MaterialTheme.typography.labelMedium,
                color = MaterialTheme.colorScheme.primary,
            )
            Text(clip.preview, style = MaterialTheme.typography.bodyMedium, maxLines = 2, overflow = TextOverflow.Ellipsis)
        }
    }
}

@Composable
private fun SectionHeader(title: String, count: Int) {
    Row(
        modifier = Modifier.fillMaxWidth().padding(top = 8.dp),
        horizontalArrangement = Arrangement.spacedBy(8.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Text(title, style = MaterialTheme.typography.titleMedium, modifier = Modifier.weight(1f))
        if (count > 0) {
            Surface(
                shape = RoundedCornerShape(50),
                color = MaterialTheme.colorScheme.surfaceVariant,
            ) {
                Text(
                    count.toString(),
                    modifier = Modifier.padding(horizontal = 9.dp, vertical = 3.dp),
                    style = MaterialTheme.typography.labelMedium,
                )
            }
        }
    }
}

@Composable
private fun EmptyCard(message: String) {
    OutlinedCard(modifier = Modifier.fillMaxWidth()) {
        Box(
            modifier = Modifier.fillMaxWidth().padding(24.dp),
            contentAlignment = Alignment.Center,
        ) {
            Text(
                message,
                style = MaterialTheme.typography.bodyMedium,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }
    }
}

@Composable
private fun StatusBadge(running: Boolean, failed: Boolean, modifier: Modifier = Modifier) {
    val container = when {
        running -> MaterialTheme.colorScheme.primaryContainer
        failed -> MaterialTheme.colorScheme.errorContainer
        else -> MaterialTheme.colorScheme.surfaceVariant
    }
    val content = when {
        running -> MaterialTheme.colorScheme.onPrimaryContainer
        failed -> MaterialTheme.colorScheme.onErrorContainer
        else -> MaterialTheme.colorScheme.onSurfaceVariant
    }
    Surface(
        modifier = modifier,
        shape = RoundedCornerShape(50),
        color = container,
        contentColor = content,
    ) {
        Text(
            when {
                running -> "Live"
                failed -> "Error"
                else -> "Stopped"
            },
            modifier = Modifier.padding(horizontal = 12.dp, vertical = 6.dp),
            style = MaterialTheme.typography.labelMedium,
            fontWeight = FontWeight.SemiBold,
        )
    }
}

private fun formatBytes(bytes: ULong): String {
    if (bytes < 1024uL) return "$bytes B"
    val units = arrayOf("KB", "MB", "GB", "TB")
    var value = bytes.toDouble() / 1024.0
    var unit = 0
    while (value >= 1024.0 && unit < units.lastIndex) {
        value /= 1024.0
        unit += 1
    }
    return String.format(Locale.US, "%.1f %s", value, units[unit])
}
