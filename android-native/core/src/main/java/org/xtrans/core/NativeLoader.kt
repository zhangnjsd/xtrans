package org.xtrans.core

import com.sun.jna.Native
import org.xtrans.core.BuildConfig

internal object NativeLoader {
    init {
        val path = "${BuildConfig.RUST_LIB_DIR}/libxtrans_mobile.so"
        runCatching { Native.register(NativeLoader::class.java, path) }
        System.loadLibrary("xtrans_mobile")
    }
}
