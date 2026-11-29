package org.xtrans.app

import org.xtrans.core.XtransRuntime

fun XtransRuntime.stopSafely() = runCatching { stop() }
