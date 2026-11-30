package org.xtrans.core

internal object NativeLoader {
    init {
        System.loadLibrary("xtrans_mobile")
    }
}
