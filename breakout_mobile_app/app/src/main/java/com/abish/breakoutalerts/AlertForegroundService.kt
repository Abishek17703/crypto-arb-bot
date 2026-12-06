package com.abish.breakoutalerts

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.media.AudioAttributes
import android.media.RingtoneManager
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
        const val CH_CALL_ALERTS = "breakout_caller_alerts_v2"
        const val ACTION_TEST_CALL = "com.abish.breakoutalerts.TEST_CALL"
        const val ACTION_DECLINE_REDIAL = "com.abish.breakoutalerts.DECLINE_REDIAL"
        const val FEED_URL = "https://crypto-arb-bot-tokyo-bin-767579108352.s3.ap-northeast-1.amazonaws.com/breakout-scanner-live.json"
        const val PREFS = "bk_alert_prefs"
        const val KEY_LAST_ID = "last_alert_id"
        const val KEY_CALLER = "caller_name"
        private const val REDIAL_DELAY_SEC = 10L
        private const val MAX_REDIALS = 3
    }

    private val scheduler = Executors.newSingleThreadScheduledExecutor()
    private var pollTask: ScheduledFuture<*>? = null
    private var redialTask: ScheduledFuture<*>? = null

    override fun onCreate() {
        super.onCreate()
        ensureChannels()
        startForeground(101, buildStatusNotif("Watching 42 coins · 24/7 Cloud"))
        pollTask = scheduler.scheduleWithFixedDelay({ pollFeed() }, 2, 15, TimeUnit.SECONDS)
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_TEST_CALL -> {
                val caller = getSavedCaller()
                launchIncomingCall(caller, 999, 0)
            }
            ACTION_DECLINE_REDIAL -> {
                val caller = intent.getStringExtra(IncomingCallActivity.EXTRA_CALLER) ?: getSavedCaller()
                val count = intent.getIntExtra(IncomingCallActivity.EXTRA_REDIAL_COUNT, 1)
                if (count <= MAX_REDIALS) {
                    redialTask?.cancel(false)
                    redialTask = scheduler.schedule({
                        launchIncomingCall(caller, 950 + count, count)
                    }, REDIAL_DELAY_SEC, TimeUnit.SECONDS)
                }
            }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        pollTask?.cancel(true)
        redialTask?.cancel(true)
        scheduler.shutdownNow()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun getSavedCaller(): String {
        val prefs = getSharedPreferences(PREFS, Context.MODE_PRIVATE)
        return prefs.getString(KEY_CALLER, "Appa") ?: "Appa"
    }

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

        val ringUri = RingtoneManager.getDefaultUri(RingtoneManager.TYPE_RINGTONE)
        val audioAttr = AudioAttributes.Builder()
            .setUsage(AudioAttributes.USAGE_NOTIFICATION_RINGTONE)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build()
        val callCh = NotificationChannel(
            CH_CALL_ALERTS,
            "Incoming Call Alerts",
            NotificationManager.IMPORTANCE_HIGH
        ).apply {
            description = "Incoming call style alerts using your default caller ringtone"
            enableVibration(true)
            vibrationPattern = longArrayOf(0, 900, 900)
            setSound(ringUri, audioAttr)
            lockscreenVisibility = Notification.VISIBILITY_PUBLIC
        }
        nm.createNotificationChannel(callCh)
    }

    private fun openAppIntent(): PendingIntent {
        val i = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        return PendingIntent.getActivity(this, 0, i, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)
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

    private fun launchIncomingCall(caller: String, notifId: Int, redialCount: Int) {
        val callIntent = Intent(this, IncomingCallActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            putExtra(IncomingCallActivity.EXTRA_CALLER, caller)
            putExtra(IncomingCallActivity.EXTRA_NOTIF_ID, notifId)
            putExtra(IncomingCallActivity.EXTRA_REDIAL_COUNT, redialCount)
        }
        val fullScreenPi = PendingIntent.getActivity(
            this,
            notifId,
            callIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        val ringUri = RingtoneManager.getDefaultUri(RingtoneManager.TYPE_RINGTONE)
        val notif = NotificationCompat.Builder(this, CH_CALL_ALERTS)
            .setSmallIcon(android.R.drawable.sym_call_incoming)
            .setContentTitle(caller)
            .setContentText("Incoming call")
            .setPriority(NotificationCompat.PRIORITY_MAX)
            .setCategory(NotificationCompat.CATEGORY_CALL)
            .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
            .setSound(ringUri)
            .setAutoCancel(true)
            .setOngoing(false)
            .setTimeoutAfter(35_000L)
            .setFullScreenIntent(fullScreenPi, true)
            .setContentIntent(fullScreenPi)
            .build()
        nm.notify(notifId, notif)
        try {
            startActivity(callIntent)
        } catch (_: Exception) {}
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
                launchIncomingCall(getSavedCaller(), (System.currentTimeMillis() % 100000).toInt() + 200, 0)
            }
        } catch (_: Exception) {}
    }
}
