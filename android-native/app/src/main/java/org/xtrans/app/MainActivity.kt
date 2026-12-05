package org.xtrans.app

import android.content.ActivityNotFoundException
import android.content.Intent
import android.net.Uri
import android.os.Bundle
import android.provider.Settings
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.material3.MaterialTheme
import org.xtrans.core.ShellClipboard
import rikka.shizuku.Shizuku

private const val REQUEST_SHIZUKU = 7101

class MainActivity : ComponentActivity() {
    private val runtime by lazy { (application as XtransApplication).runtime }
    private val shizukuResult = Shizuku.OnRequestPermissionResultListener { requestCode, _ ->
        if (requestCode == REQUEST_SHIZUKU) runtime.refreshBackgroundClipboard()
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        Shizuku.addRequestPermissionResultListener(shizukuResult)
        val deliveredText = handleShare(intent)
        setContent {
            MaterialTheme {
                XtransScreen(runtime, ::startSync, ::openBatterySettings, ::requestShizuku)
            }
        }
        if (deliveredText) finish()
    }

    override fun onDestroy() {
        Shizuku.removeRequestPermissionResultListener(shizukuResult)
        super.onDestroy()
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        // A share or text-selection launch only delivers text, so the screen closes again.
        if (handleShare(intent)) finish()
    }

    override fun onWindowFocusChanged(hasFocus: Boolean) {
        super.onWindowFocusChanged(hasFocus)
        // Clipboard reads are only allowed while the app has focus.
        if (hasFocus) runtime.pollClipboard()
    }

    /** Returns true when the intent carried text, which is sent without showing the screen. */
    private fun handleShare(intent: Intent?): Boolean {
        val text = when (intent?.action) {
            Intent.ACTION_PROCESS_TEXT -> intent.getCharSequenceExtra(Intent.EXTRA_PROCESS_TEXT)?.toString()
            Intent.ACTION_SEND -> intent.getCharSequenceExtra(Intent.EXTRA_TEXT)?.toString()
            else -> null
        }
        if (!text.isNullOrEmpty()) {
            if (!runtime.shareText(text)) startSync()
            return true
        }
        val uri = if (android.os.Build.VERSION.SDK_INT >= 33) {
            intent?.getParcelableExtra(Intent.EXTRA_STREAM, Uri::class.java)
        } else {
            @Suppress("DEPRECATION")
            intent?.getParcelableExtra(Intent.EXTRA_STREAM)
        }
        if (intent?.action == Intent.ACTION_SEND && uri != null) {
            runtime.offerFile(
                uri,
                intent.flags,
                onOffer = { runtime.queueFileOffer(it) },
                onError = { runtime.toast("Could not share file: ${it.message ?: "unknown error"}") },
            )
        }
        return false
    }

    private fun startSync() = XtransService.start(this)

    private fun requestShizuku() {
        if (ShellClipboard.installed()) {
            runCatching { Shizuku.requestPermission(REQUEST_SHIZUKU) }
                .onFailure { runtime.toast("Shizuku could not be reached") }
        }
    }

    private fun openBatterySettings() {
        try {
            startActivity(
                Intent(
                    Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS,
                    Uri.parse("package:$packageName"),
                ),
            )
        } catch (_: ActivityNotFoundException) {
            startActivity(Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS))
        }
    }
}
