package org.xtrans.core

import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.net.Uri
import android.util.Log
import androidx.core.content.FileProvider
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.launch
import uniffi.xtrans.ClipSnapshot
import uniffi.xtrans.MobileException
import uniffi.xtrans.PlatformClipboard
import java.io.ByteArrayOutputStream
import java.io.File

class AndroidPlatformClipboard(
    private val context: Context,
    private val scope: CoroutineScope,
) : PlatformClipboard {
    private val manager = context.getSystemService(ClipboardManager::class.java)
    private val contentResolver = context.contentResolver
    private val _snapshots = MutableSharedFlow<Unit>(extraBufferCapacity = 1)
    val snapshots: SharedFlow<Unit> = _snapshots
    @Volatile private var lastUri: String? = null

    init {
        scope.launch {
            callbackFlow {
                val listener = ClipboardManager.OnPrimaryClipChangedListener { trySend(Unit) }
                manager.addPrimaryClipChangedListener(listener)
                awaitClose { manager.removePrimaryClipChangedListener(listener) }
            }.collect { _snapshots.tryEmit(Unit) }
        }
    }

    @Synchronized
    override fun read(): ClipSnapshot? {
        // With Shizuku the shell identity reads the clip, which also works in the background.
        val clip = if (ShellClipboard.ready()) ShellClipboard.read() ?: manager.primaryClip else manager.primaryClip
        val item = clip?.takeIf { it.itemCount > 0 }?.getItemAt(0) ?: return null
        val text = item.text?.toString()
        val content = if (text != null) {
            lastUri = null
            text.toByteArray()
        } else {
            val uri = item.uri ?: return null
            val key = uri.toString()
            if (key == lastUri) return null
            val content = contentResolver.openInputStream(uri)?.use { input ->
                val output = ByteArrayOutputStream()
                val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
                var total = 0
                while (true) {
                    val count = input.read(buffer)
                    if (count < 0) break
                    total += count
                    if (total > MAX_CLIP_BYTES) throw MobileException.InvalidInput("clipboard URI exceeds $MAX_CLIP_BYTES bytes")
                    output.write(buffer, 0, count)
                }
                output.toByteArray()
            } ?: return null
            lastUri = key
            content
        }
        val mime = if (text != null) "text/plain" else clip.description?.getMimeType(0) ?: "application/octet-stream"
        return ClipSnapshot(content, mime, System.currentTimeMillis().toULong())
    }

    @Synchronized
    override fun write(clip: ClipSnapshot) {
        if (clip.content.size > MAX_CLIP_BYTES) throw MobileException.InvalidInput("clipboard payload is too large for the Android adapter")
        val text = clip.mime.startsWith("image/").let { if (it) null else String(clip.content, Charsets.UTF_8) }
        var expectedUri: Uri? = null
        val data = if (text != null) {
            ClipData.newPlainText("xtrans", text)
        } else {
            // Images are shared through a content URI so apps that paste images find one.
            val file = File(File(context.cacheDir, "clipboard").apply { mkdirs() }, "clipboard.${if (clip.mime == "image/png") "png" else "img"}")
            file.writeBytes(clip.content)
            val uri = FileProvider.getUriForFile(context, "${context.packageName}.files", file)
            expectedUri = uri
            ClipData.newUri(contentResolver, "xtrans", uri)
        }
        // The shell identity cannot reference our FileProvider URI, so images stay in-process.
        val shell = text != null && ShellClipboard.ready() && ShellClipboard.write(data)
        if (!shell) manager.setPrimaryClip(data)
        lastUri = null
        // Some Android builds drop clipboard writes from background apps without
        // an error. Read the clip back when the system allows it; a clip we did
        // not write means the write was refused.
        val readBack = if (text != null && ShellClipboard.ready()) ShellClipboard.read() ?: manager.primaryClip else manager.primaryClip
        val written = readBack?.takeIf { it.itemCount > 0 }?.getItemAt(0)
        val matches = when {
            written == null -> null
            text != null -> written.text?.toString() == text
            expectedUri != null -> written.uri == expectedUri
            else -> null
        }
        Log.i("XtransClip", "clipboard write ${if (matches == false) "REFUSED" else if (matches == true) "verified" else "unreadable"} (${clip.mime}, ${clip.content.size} bytes)")
        if (matches == false) {
            val shellHint = " or allow xtrans in Shizuku"
            throw MobileException.Io("the system refused the clipboard write; allow clipboard access for xtrans in Settings, run: adb shell appops set ${context.packageName} WRITE_CLIPBOARD allow,$shellHint")
        }
    }

    companion object { const val MAX_CLIP_BYTES = 4 * 1024 * 1024 }
}
