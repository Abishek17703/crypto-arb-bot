package com.abish.breakoutalerts

import android.Manifest
import android.annotation.SuppressLint
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Color
import android.os.Build
import android.os.Bundle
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
                Toast.makeText(this@MainActivity, "Copied $label: $value", Toast.LENGTH_SHORT).show()
            }
        }

        @JavascriptInterface
        fun testAlert() {
            val i = Intent(this@MainActivity, AlertForegroundService::class.java).apply {
                action = AlertForegroundService.ACTION_TEST_ALERT
            }
            ContextCompat.startForegroundService(this@MainActivity, i)
        }
    }

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.statusBarColor = Color.parseColor("#05080f")
        window.navigationBarColor = Color.parseColor("#05080f")

        if (Build.VERSION.SDK_INT >= 33 &&
            ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            ActivityCompat.requestPermissions(this, arrayOf(Manifest.permission.POST_NOTIFICATIONS), 1001)
        }

        ContextCompat.startForegroundService(this, Intent(this, AlertForegroundService::class.java))

        webView = WebView(this).apply {
            setBackgroundColor(Color.parseColor("#05080f"))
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
