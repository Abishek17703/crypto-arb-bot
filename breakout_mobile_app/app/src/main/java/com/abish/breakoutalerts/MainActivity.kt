package com.abish.breakoutalerts

import android.Manifest
import android.annotation.SuppressLint
import android.app.NotificationManager
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Color
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.PowerManager
import android.provider.Settings
import android.webkit.JavascriptInterface
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.Toast
import androidx.appcompat.app.AppCompatActivity
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat

class MainActivity : AppCompatActivity() {

    companion object {
        private const val DASHBOARD_URL =
            "https://crypto-arb-bot-tokyo-bin-767579108352.s3.ap-northeast-1.amazonaws.com/breakout-scanner.html"
    }

    private lateinit var webView: WebView

    inner class AndroidBridge {
        @JavascriptInterface
        fun copyText(value: String, label: String) {
            runOnUiThread {
                val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                cm.setPrimaryClip(ClipData.newPlainText(label, value))
            }
        }

        @JavascriptInterface
        fun setCallerName(name: String) {
            val clean = if (name in listOf("Appa", "Amma", "Akka")) name else "Appa"
            getSharedPreferences(AlertForegroundService.PREFS, Context.MODE_PRIVATE)
                .edit().putString(AlertForegroundService.KEY_CALLER, clean).apply()
            runOnUiThread {
                Toast.makeText(this@MainActivity, "Caller set to $clean", Toast.LENGTH_SHORT).show()
            }
        }

        @JavascriptInterface
        fun getCallerName(): String {
            return getSharedPreferences(AlertForegroundService.PREFS, Context.MODE_PRIVATE)
                .getString(AlertForegroundService.KEY_CALLER, "Appa") ?: "Appa"
        }

        @JavascriptInterface
        fun testAlert() {
            val i = Intent(this@MainActivity, AlertForegroundService::class.java).apply {
                action = AlertForegroundService.ACTION_TEST_CALL
            }
            ContextCompat.startForegroundService(this@MainActivity, i)
        }
    }

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.statusBarColor = Color.parseColor("#111315")
        window.navigationBarColor = Color.parseColor("#111315")

        if (Build.VERSION.SDK_INT >= 33 &&
            ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            ActivityCompat.requestPermissions(this, arrayOf(Manifest.permission.POST_NOTIFICATIONS), 1001)
        }

        if (Build.VERSION.SDK_INT >= 34) {
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            if (!nm.canUseFullScreenIntent()) {
                try {
                    startActivity(Intent(Settings.ACTION_MANAGE_APP_USE_FULL_SCREEN_INTENT).apply {
                        data = Uri.parse("package:$packageName")
                    })
                } catch (_: Exception) {}
            }
        }

        // Required on Vivo / iQOO Funtouch OS so locked screen wakes & shows Incoming Call full-screen
        if (!Settings.canDrawOverlays(this)) {
            try {
                startActivity(Intent(Settings.ACTION_MANAGE_OVERLAY_PERMISSION, Uri.parse("package:$packageName")))
            } catch (_: Exception) {}
        }

        try {
            val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
            if (!pm.isIgnoringBatteryOptimizations(packageName)) {
                startActivity(Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS, Uri.parse("package:$packageName")))
            }
        } catch (_: Exception) {}

        ContextCompat.startForegroundService(this, Intent(this, AlertForegroundService::class.java))

        webView = WebView(this).apply {
            setBackgroundColor(Color.parseColor("#111315"))
            settings.javaScriptEnabled = true
            settings.domStorageEnabled = true
            settings.cacheMode = WebSettings.LOAD_NO_CACHE
            settings.mixedContentMode = WebSettings.MIXED_CONTENT_ALWAYS_ALLOW
            addJavascriptInterface(AndroidBridge(), "AndroidBridge")
            webViewClient = WebViewClient()
            loadUrl("$DASHBOARD_URL?v=${System.currentTimeMillis()}")
        }
        setContentView(webView)
    }

    override fun onResume() {
        super.onResume()
        if (::webView.isInitialized) {
            webView.evaluateJavascript("if(window.poll) poll();", null)
        }
    }
}
