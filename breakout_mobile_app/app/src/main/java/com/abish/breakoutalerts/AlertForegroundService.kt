package com.abish.breakoutalerts

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.media.AudioAttributes
import android.media.MediaPlayer
import android.net.Uri
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit

class AlertForegroundService : Service() {

    companion object {
        const val CH_STATUS = "breakout_status_ch"
        const val CH_ALERTS = "breakout_trade_alerts_v1"
        const val ACTION_TEST_ALERT = "com.abish.breakoutalerts.TEST_ALERT"
        const val FEED_URL = "https://crypto-arb-bot-tokyo-bin-767579108352.s3.ap-northeast-1.amazonaws.com/breakout-scanner-live.json"
        private const val PREFS = "bk_alert_prefs"
        private const val KEY_LAST_ID = "last_alert_id"
    }

    private val scheduler = Executors.newSingleThreadScheduledExecutor()
    private var pollTask: ScheduledFuture<*>? = null

    override fun onCreate() {
        super.onCreate()
        ensureChannels()
        startForeground(101, buildStatusNotif("Watching 42 coins · 24/7 Cloud"))
        pollTask = scheduler.scheduleWithFixedDelay({ pollFeed() }, 2, 15, TimeUnit.SECONDS)
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_TEST_ALERT) {
            fireTradeAlert(
                "TEST ALERT: Breakout Scanner Active",
                "Push alerts + custom chime working 24/7!",
                999
            )
        }
        return START_STICKY
    }

    override fun onDestroy() {
        pollTask?.cancel(true)
        scheduler.shutdownNow()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun soundUri(): Uri =
        Uri.parse("android.resource://$packageName/${R.raw.trade_alert}")

    private fun ensureChannels() {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        val statusCh = NotificationChannel(
            CH_STATUS,
            "24/7 Scanner Status",
            NotificationManager.IMPORTANCE_LOW
        ).apply {
            setShowBadge(false)
            description = "Keeps 24/7 Breakout signal watcher active"
        }
        nm.createNotificationChannel(statusCh)

        val audioAttr = AudioAttributes.Builder()
            .setUsage(AudioAttributes.USAGE_NOTIFICATION_EVENT)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build()
        val alertCh = NotificationChannel(
            CH_ALERTS,
            "Breakout Trade Signals",
            NotificationManager.IMPORTANCE_HIGH
        ).apply {
            description = "Loud trade alerts at :28:45 pre-close and :30:06 confirmed close"
            enableVibration(true)
            vibrationPattern = longArrayOf(0, 300, 150, 300, 150, 500)
            setSound(soundUri(), audioAttr)
            lockscreenVisibility = Notification.VISIBILITY_PUBLIC
        }
        nm.createNotificationChannel(alertCh)
    }

    private fun openAppIntent(): PendingIntent {
        val i = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        val flags = PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        return PendingIntent.getActivity(this, 0, i, flags)
    }

    private fun buildStatusNotif(sub: String): Notification {
        return NotificationCompat.Builder(this, CH_STATUS)
            .setSmallIcon(android.R.drawable.ic_popup_reminder)
            .setContentTitle("Breakout Alerts · Live")
            .setContentText(sub)
            .setOngoing(true)
            .setContentIntent(openAppIntent())
            .build()
    }

    private fun playBackupChime() {
        try {
            val mp = MediaPlayer.create(this, R.raw.trade_alert)
            mp?.setOnCompletionListener { it.release() }
            mp?.start()
        } catch (_: Exception) {}
    }

    private fun fireTradeAlert(title: String, body: String, notifId: Int) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        val notif = NotificationCompat.Builder(this, CH_ALERTS)
            .setSmallIcon(android.R.drawable.ic_dialog_alert)
            .setContentTitle(title)
            .setContentText(body)
            .setStyle(NotificationCompat.BigTextStyle().bigText(body))
            .setPriority(NotificationCompat.PRIORITY_MAX)
            .setCategory(NotificationCompat.CATEGORY_ALARM)
            .setSound(soundUri())
            .setVibrate(longArrayOf(0, 300, 150, 300, 150, 500))
            .setAutoCancel(true)
            .setContentIntent(openAppIntent())
            .build()
        nm.notify(notifId, notif)
        playBackupChime()
    }

    private fun pollFeed() {
        try {
            val conn = (URL("$FEED_URL?t=${System.currentTimeMillis()}").openConnection() as HttpURLConnection).apply {
                connectTimeout = 6000
                readTimeout = 6000
                useCaches = false
                setRequestProperty("Cache-Control", "no-cache")
            }
            if (conn.responseCode != 200) {
                conn.disconnect()
                return
            }
            val txt = conn.inputStream.bufferedReader().use { it.readText() }
            conn.disconnect()
            val obj = JSONObject(txt)
            if (!obj.optBoolean("ok", false)) return

            val dv = obj.optJSONObject("developing")
            val reg = dv?.optString("regime", "--") ?: "--"
            val btc = dv?.optDouble("btc_px", 0.0) ?: 0.0
            val upd = obj.optString("updated_ist", "")
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.notify(101, buildStatusNotif("$reg · BTC ${btc.toInt()} · $upd"))

            val ev = obj.optJSONObject("alert_event") ?: return
            val evId = ev.optString("id", "")
            if (evId.isEmpty()) return

            val prefs = getSharedPreferences(PREFS, Context.MODE_PRIVATE)
            val prevId = prefs.getString(KEY_LAST_ID, "")
            if (evId != prevId) {
                prefs.edit().putString(KEY_LAST_ID, evId).apply()
                val title = ev.optString("title", "Breakout Setup Ready")
                val body = ev.optString("body", "Open Breakout Alerts to copy values")
                fireTradeAlert(title, body, (System.currentTimeMillis() % 100000).toInt() + 200)
            }
        } catch (_: Exception) {}
    }
}
