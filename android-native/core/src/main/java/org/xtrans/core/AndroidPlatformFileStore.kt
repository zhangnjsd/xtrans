package org.xtrans.core

import android.content.Context
import android.content.Intent
import android.net.Uri
import android.provider.DocumentsContract
import android.provider.OpenableColumns
import android.util.Log
import uniffi.xtrans.FileOffer
import uniffi.xtrans.MobileException
import uniffi.xtrans.PlatformFileStore
import java.io.File

class AndroidPlatformFileStore(private val context: Context) : PlatformFileStore {
    @Volatile private var receiveTree: Uri? = null
    // Partial files are written here by the engine and moved once verified.
    private val incomingDirectory by lazy { context.filesDir.resolve("incoming").apply { mkdirs() } }

    fun offer(uri: Uri, grantFlags: Int): FileOffer {
        persistIfAllowed(uri, grantFlags)
        var name = "file"
        var size = -1L
        context.contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME, OpenableColumns.SIZE), null, null, null)?.use { cursor ->
            if (cursor.moveToFirst()) {
                name = cursor.getString(0)?.substringAfterLast('/')?.substringAfterLast('\\') ?: name
                if (!cursor.isNull(1)) size = cursor.getLong(1)
            }
        }
        if (size < 0) {
            size = context.contentResolver.openAssetFileDescriptor(uri, "r")?.use { it.length } ?: -1
        }
        if (size < 0) throw MobileException.InvalidInput("selected document does not report a size")
        return FileOffer(uri.toString(), name.take(255), size.toULong(), context.contentResolver.getType(uri) ?: "application/octet-stream", 0uL)
    }

    fun refreshReceiveDirectory(): Uri? {
        val tree = context.contentResolver.persistedUriPermissions
            .firstOrNull { it.isWritePermission && DocumentsContract.isTreeUri(it.uri) }?.uri
        receiveTree = tree
        return tree
    }

    fun hasReceiveDirectory(): Boolean = receiveTree != null

    override fun readChunk(path: String, offset: ULong, length: UInt): ByteArray {
        val uri = Uri.parse(path)
        val size = length.toInt()
        if (size <= 0 || size > MAX_READ) throw MobileException.InvalidInput("file chunk has an invalid size")
        return context.contentResolver.openFileDescriptor(uri, "r")?.use { descriptor ->
            val bytes = ByteArray(size)
            var done = 0
            java.io.FileInputStream(descriptor.fileDescriptor).use { input ->
                input.channel.position(offset.toLong())
                while (done < size) {
                    val count = input.read(bytes, done, size - done)
                    if (count < 0) break
                    done += count
                }
            }
            if (done != size) throw MobileException.Io("document ended before requested chunk")
            bytes
        } ?: throw MobileException.Io("cannot open selected document")
    }

    override fun receiveDir(): String = incomingDirectory.absolutePath

    override fun commit(path: String, name: String) {
        val part = File(path)
        val tree = receiveTree ?: throw MobileException.Io("no receive folder selected; completed file remains at ${part.absolutePath}")
        try {
            val documentTree = DocumentsContract.buildDocumentUriUsingTree(tree, DocumentsContract.getTreeDocumentId(tree))
            val destination = DocumentsContract.createDocument(context.contentResolver, documentTree, "application/octet-stream", name)
                ?: throw MobileException.Io("cannot create received document; completed file remains at ${part.absolutePath}")
            context.contentResolver.openOutputStream(destination, "wt")?.use { output ->
                part.inputStream().use { it.copyTo(output) }
            } ?: throw MobileException.Io("cannot write received document; completed file remains at ${part.absolutePath}")
            if (!part.delete()) Log.w(TAG, "received file remains in incoming storage: ${part.absolutePath}")
        } catch (error: MobileException) {
            throw error
        } catch (error: Throwable) {
            throw MobileException.Io("could not store received file; completed file remains at ${part.absolutePath}: ${error.message ?: error::class.simpleName}")
        }
    }

    fun selectReceiveDirectory(tree: Uri, grantFlags: Int) {
        persistIfAllowed(tree, grantFlags)
        receiveTree = tree
    }

    private fun persistIfAllowed(uri: Uri, grantFlags: Int) {
        if (grantFlags and Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION == 0) return
        val flags = grantFlags and (Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION)
        if (flags == 0) return
        runCatching { context.contentResolver.takePersistableUriPermission(uri, flags) }
            .onFailure { Log.w(TAG, "using transient URI grant", it) }
    }

    companion object {
        private const val TAG = "XtransFiles"
        const val MAX_READ = 1024 * 1024
    }
}
