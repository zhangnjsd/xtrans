package org.xtrans.core

import android.content.ContentResolver
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.provider.DocumentsContract
import android.provider.OpenableColumns
import uniffi.xtrans.FileOffer
import uniffi.xtrans.IncomingFile
import uniffi.xtrans.MobileException
import uniffi.xtrans.PlatformFileStore
import java.io.File
import java.io.RandomAccessFile
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap

class AndroidPlatformFileStore(private val context: Context) : PlatformFileStore {
    private data class Incoming(val file: File, val random: RandomAccessFile, val name: String)

    private val incoming = ConcurrentHashMap<ULong, Incoming>()
    @Volatile private var receiveTree: Uri? = receiveDirectory()
    private val root = context.filesDir.resolve("incoming").apply { mkdirs() }

    fun offer(uri: Uri): FileOffer {
        context.contentResolver.takePersistableUriPermission(uri, Intent.FLAG_GRANT_READ_URI_PERMISSION)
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

    fun receiveDirectory(): Uri? = context.contentResolver.persistedUriPermissions
        .firstOrNull { it.isWritePermission && DocumentsContract.isTreeUri(it.uri) }?.uri

    override fun readChunk(path: String, offset: ULong, length: UInt): ByteArray {
        val uri = Uri.parse(path)
        val size = length.toInt()
        if (size > CHUNK_SIZE) throw MobileException.InvalidInput("file chunk exceeds 4 MiB")
        return context.contentResolver.openFileDescriptor(uri, "r")?.use { descriptor ->
            val bytes = ByteArray(size)
            var done = 0
            descriptor.fileDescriptor
            val input = java.io.FileInputStream(descriptor.fileDescriptor)
            input.channel.position(offset.toLong())
            while (done < size) {
                val count = input.read(bytes, done, size - done)
                if (count < 0) break
                done += count
            }
            input.close()
            if (done != size) throw MobileException.Io("document ended before requested chunk")
            bytes
        } ?: throw MobileException.Io("cannot open selected document")
    }

    fun selectReceiveDirectory(tree: Uri) {
        context.contentResolver.takePersistableUriPermission(tree, Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION)
        receiveTree = tree
    }

    override fun begin(offer: IncomingFile) {
        val safeName = offer.name.substringAfterLast('/').substringAfterLast('\\').ifBlank { "file" }
        val target = uniqueFile(root, safeName)
        val part = File(target.path + ".part")
        val random = RandomAccessFile(part, "rw")
        random.setLength(offer.size.toLong())
        incoming[offer.transferId] = Incoming(target, random, safeName)
        File(target.path + ".xtmeta").writeText("${offer.transferId}\n${offer.size}\n${offer.chunkSize}\n${offer.chunkCount}")
    }

    override fun writeChunk(transferId: ULong, index: UInt, data: ByteArray) {
        val item = incoming[transferId] ?: throw MobileException.InvalidInput("unknown incoming transfer")
        item.random.seek(index.toLong() * CHUNK_SIZE)
        item.random.write(data)
    }

    override fun finish(transferId: ULong, success: Boolean) {
        val item = incoming.remove(transferId) ?: return
        item.random.close()
        val part = File(item.file.path + ".part")
        val metadata = File(item.file.path + ".xtmeta")
        if (success) {
            val tree = receiveTree
            if (tree != null) {
                val documentTree = DocumentsContract.buildDocumentUriUsingTree(tree, DocumentsContract.getTreeDocumentId(tree))
                val destination = DocumentsContract.createDocument(context.contentResolver, documentTree, "application/octet-stream", item.name)
                    ?: throw MobileException.Io("cannot create received document")
                context.contentResolver.openOutputStream(destination, "wt")?.use { output ->
                    part.inputStream().use { it.copyTo(output) }
                } ?: throw MobileException.Io("cannot write received document")
                part.delete()
            } else if (!part.renameTo(item.file)) throw MobileException.Io("cannot commit received document")
            metadata.delete()
        } else {
            part.delete()
            metadata.delete()
        }
    }

    private fun uniqueFile(directory: File, name: String): File {
        val original = File(directory, name)
        if (!original.exists() && !File(original.path + ".part").exists()) return original
        val dot = name.lastIndexOf('.').takeIf { it > 0 } ?: name.length
        val base = name.substring(0, dot)
        val extension = name.substring(dot)
        var index = 1
        while (true) {
            val candidate = File(directory, "$base ($index)$extension")
            if (!candidate.exists() && !File(candidate.path + ".part").exists()) return candidate
            index++
        }
    }

    companion object { const val CHUNK_SIZE = 4 * 1024 * 1024 }
}
