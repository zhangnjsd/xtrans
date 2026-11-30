package org.xtrans.core

import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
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

class AndroidPlatformClipboard(
    context: Context,
    private val scope: CoroutineScope,
) : PlatformClipboard {
    private val manager = context.getSystemService(ClipboardManager::class.java)
    private val contentResolver = context.contentResolver
    private val _snapshots = MutableSharedFlow<Unit>(extraBufferCapacity = 1)
    val snapshots: SharedFlow<Unit> = _snapshots

    init {
        scope.launch {
            callbackFlow {
                val listener = ClipboardManager.OnPrimaryClipChangedListener { trySend(Unit) }
                manager.addPrimaryClipChangedListener(listener)
                awaitClose { manager.removePrimaryClipChangedListener(listener) }
            }.collect { _snapshots.tryEmit(Unit) }
        }
    }

    override fun read(): ClipSnapshot? {
        val item = manager.primaryClip?.takeIf { it.itemCount > 0 }?.getItemAt(0) ?: return null
        val text = item.text?.toString()
        val content = if (text != null) {
            text.toByteArray()
        } else {
            val uri = item.uri ?: return null
            contentResolver.openInputStream(uri)?.use { input ->
                ByteArrayOutputStream().use { output -> input.copyTo(output); output.toByteArray() }
            } ?: return null
        }
        val mime = if (text != null) "text/plain" else manager.primaryClipDescription?.getMimeType(0) ?: "application/octet-stream"
        return ClipSnapshot(content, mime, System.currentTimeMillis().toULong())
    }

    override fun write(clip: ClipSnapshot) {
        if (clip.content.size > MAX_CLIP_BYTES) throw MobileException.InvalidInput("clipboard payload is too large for the Android adapter")
        val value = String(clip.content, Charsets.UTF_8)
        manager.setPrimaryClip(ClipData.newPlainText("xtrans", value))
    }

    companion object { const val MAX_CLIP_BYTES = 4 * 1024 * 1024 }
}
