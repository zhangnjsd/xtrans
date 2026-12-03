package org.xtrans.core

import android.content.ClipData
import android.content.pm.PackageManager
import android.os.IBinder
import android.util.Log
import org.lsposed.hiddenapibypass.HiddenApiBypass
import rikka.shizuku.Shizuku
import rikka.shizuku.ShizukuBinderWrapper
import java.lang.reflect.Method

/**
 * Clipboard access through Shizuku.
 *
 * Android 10+ lets only the focused app read the clipboard. The clipboard
 * binder is wrapped so every transaction runs as the shell user instead, and
 * the system service exempts that identity from the focus check.
 */
object ShellClipboard {
    private const val SHELL_PACKAGE = "com.android.shell"
    private val getService: Method? by lazy {
        runCatching {
            HiddenApiBypass.addHiddenApiExemptions("L")
            Class.forName("android.os.ServiceManager").getMethod("getService", String::class.java)
        }.onFailure { Log.w("XtransClip", "ServiceManager lookup failed: $it") }.getOrNull()
    }

    /** True when the Shizuku server is running and this app may use it. */
    fun ready(): Boolean = runCatching {
        Shizuku.pingBinder() && Shizuku.checkSelfPermission() == PackageManager.PERMISSION_GRANTED
    }.getOrDefault(false)

    /** True when the Shizuku server is running, whether or not permission was granted. */
    fun installed(): Boolean = runCatching { Shizuku.pingBinder() }.getOrDefault(false)

    private fun proxy(): Any? {
        val binder = getService?.invoke(null, "clipboard") as? IBinder ?: return null
        val stub = Class.forName("android.content.IClipboard\$Stub")
        return stub.getMethod("asInterface", IBinder::class.java).invoke(null, ShizukuBinderWrapper(binder))
    }

    /** Builds the shell identity for Android 13-15, which takes an AttributionSource. */
    private fun attributionSource(): Any? = runCatching {
        val builder = Class.forName("android.content.AttributionSource\$Builder").getConstructor(Int::class.javaPrimitiveType).newInstance(2000)
        builder.javaClass.getMethod("setPackageName", String::class.java).invoke(builder, SHELL_PACKAGE)
        builder.javaClass.getMethod("build").invoke(builder)
    }.getOrNull()

    /** Fills a call's arguments: the package, the current user and device, and a source on newer releases. */
    private fun arguments(method: Method, payload: Any?): Array<Any?>? {
        val types = method.parameterTypes
        val args = arrayOfNulls<Any?>(types.size)
        if (payload != null) {
            val index = types.indexOfFirst { it.isInstance(payload) }
            if (index < 0) return null
            args[index] = payload
        }
        var packageSeen = false
        types.forEachIndexed { index, type ->
            when {
                args[index] != null -> {}
                type == String::class.java -> { args[index] = if (packageSeen) null else SHELL_PACKAGE; packageSeen = true }
                type == Int::class.javaPrimitiveType -> args[index] = 0
                type.name.endsWith("AttributionSource") -> args[index] = attributionSource() ?: return null
                else -> return null
            }
        }
        return args
    }

    private inline fun <T> call(name: String, payload: Any?, convert: (Any?) -> T): T? {
        val proxy = proxy() ?: return null
        val method = proxy.javaClass.methods.firstOrNull { it.name == name } ?: return null
        val args = arguments(method, payload) ?: return null
        return try {
            convert(method.invoke(proxy, *args))
        } catch (error: Exception) {
            Log.w("XtransClip", "clipboard call $name failed through Shizuku: ${error.cause ?: error}")
            null
        }
    }

    /** The current clip as seen by the shell identity, or null when the clipboard is empty. */
    fun read(): ClipData? = call("getPrimaryClip", null) { it as? ClipData }

    /** Replaces the clipboard as the shell identity. Returns false when the call did not go through. */
    fun write(data: ClipData): Boolean = call("setPrimaryClip", data) { true } ?: false
}
