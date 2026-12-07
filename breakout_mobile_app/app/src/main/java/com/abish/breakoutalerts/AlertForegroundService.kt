package com.abish.breakoutalerts

import android.app.KeyguardManager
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
import android.os.PowerManager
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
        const val CH_CALL_ALERTS = "breakout_caller_alerts_v4"
        const val ACTION_TEST_CALL = "com.abish.breakoutalerts.TEST_CALL"
        const val ACTION_DECLINE_REDIAL = "com.abish.breakoutalerts.DECLINE_REDIAL"
        const val ACTION_CANCEL_REDIAL = "com.abish.breakoutalerts.CANCEL_REDIAL"
        const val FEED_URL = "https://crypto-arb-bot-tokyo-bin-767579108352.s3.ap-northeast-1.amazonaws.com/breakout-scanner-live.json"
        const val PREFS = "bk_alert_prefs"
        const val KEY_LAST_ID = "last_alert_id"
        const val KEY_CALLER = "caller_name"
        private val CALLERS = listOf("Appa", "Amma", "Akka")
        private const val REDIAL_DELAY_SEC = 10L
    }

    private val scheduler = Executors.newSingleThreadScheduledExecutor()
    private var pollTask: ScheduledFuture<*>? = null
    private var redialTask: ScheduledFuture<*>? = null
    private var cpuWakeLock: PowerManager.WakeLock? = null

    override fun onCreate() {
        super.onCreate()
        ensureChannels()
        startForeground(101, buildStatusNotif("Watching 42 pairs · 24/7 Cloud"))
        try {
            val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
            cpuWakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "Breakout::PollLock").apply {
                setReferenceCounted(false)
                acquire()
            }
        } catch (_: Exception) {}
        pollTask = scheduler.scheduleWithFixedDelay({ pollFeed() }, 2, 12, TimeUnit.SECONDS)
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_TEST_CALL -> {
                redialTask?.cancel(false)
                val caller = getSavedCaller()
                launchIncomingCall(caller, 999, 0)
            }
            ACTION_DECLINE_REDIAL -> {
                val prev = intent.getStringExtra(IncomingCallActivity.EXTRA_CALLER) ?: getSavedCaller()
                val nextCaller = nextRotatedCaller(prev)
                val count = intent.getIntExtra(IncomingCallActivity.EXTRA_REDIAL_COUNT, 1)
                redialTask?.cancel(false)
                redialTask = scheduler.schedule({
                    launchIncomingCall(nextCaller, 950 + (count % 40), count)
                }, REDIAL_DELAY_SEC, TimeUnit.SECONDS)
            }
            ACTION_CANCEL_REDIAL -> {
                redialTask?.cancel(false)
            }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        pollTask?.cancel(true)
        redialTask?.cancel(true)
        try {
            if (cpuWakeLock?.isHeld == true) cpuWakeLock?.release()
        } catch (_: Exception) {}
        scheduler.shutdownNow()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun getSavedCaller(): String {
        val prefs = getSharedPreferences(PREFS, Context.MODE_PRIVATE)
        return prefs.getString(KEY_CALLER, "Appa") ?: "Appa"
    }

    private fun nextRotatedCaller(current: String): String {
        val idx = CALLERS.indexOf(current)
        val next = CALLERS[(if (idx >= 0) idx + 1 else 0) % CALLERS.size]
        getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit().putString(KEY_CALLER, next).apply()
        return next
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

        // MUST be non-silent IMPORTANCE_HIGH with real ringtone so Android 12-15 fires FullScreenIntent on lockscreen!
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
            description = "Full-screen incoming call wake alerts on lockscreen"
            setSound(ringUri, audioAttr)
            enableVibration(true)
            vibrationPattern = longArrayOf(0, 900, 900)
            lockscreenVisibility = Notification.VISIBILITY_PUBLIC
            setBypassDnd(true)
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
            .setSmallIcon(R.drawable.ic_bell_notif)
            .setContentTitle("Breakout")
            .setContentText(sub)
            .setOngoing(true)
            .setContentIntent(openAppIntent())
            .build()
    }

    @Suppress("DEPRECATION")
    private fun wakeScreenBriefly() {
        try {
            val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
            val wl = pm.newWakeLock(
                PowerManager.SCREEN_BRIGHT_WAKE_LOCK or PowerManager.ACQUIRE_CAUSES_WAKEUP or PowerManager.ON_AFTER_RELEASE,
                "Breakout::ScreenWake"
            )
            wl.acquire(6_000L)
        } catch (_: Exception) {}
    }

    private fun launchIncomingCall(caller: String, notifId: Int, redialCount: Int) {
        wakeScreenBriefly()

        val callIntent = Intent(this, IncomingCallActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            putExtra(IncomingCallActivity.EXTRA_CALLER, caller)
            putExtra(IncomingCallActivity.EXTRA_NOTIF_ID, notifId)
            putExtra(IncomingCallActivity.EXTRA_REDIAL_COUNT, redialCount)
        }
        val km = getSystemService(Context.KEYGUARD_SERVICE) as KeyguardManager
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        val screenAwakeAndUnlocked = pm.isInteractive && !km.isKeyguardLocked

        if (screenAwakeAndUnlocked) {
            try {
                startActivity(callIntent)
                return
            } catch (_: Exception) {}
        }

        // Locked / screen-off: fire official high-priority CATEGORY_CALL FullScreenIntent + direct startActivity backup
        val fullScreenPi = PendingIntent.getActivity(
            this,
            notifId,
            callIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        val ringUri = RingtoneManager.getDefaultUri(RingtoneManager.TYPE_RINGTONE)
        val notif = NotificationCompat.Builder(this, CH_CALL_ALERTS)
            .setSmallIcon(R.drawable.ic_bell_notif)
            .setContentTitle(caller)
            .setContentText("Incoming call")
            .setPriority(NotificationCompat.PRIORITY_MAX)
            .setCategory(NotificationCompat.CATEGORY_CALL)
            .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
            .setSound(ringUri)
            .setVibrate(longArrayOf(0, 900, 900))
            .setAutoCancel(true)
            .setOngoing(true)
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
                redialTask?.cancel(false)
                val caller = nextRotatedCaller(getSavedCaller())
                launchIncomingCall(caller, (System.currentTimeMillis() % 100000).toInt() + 200, 0)
            }
        } catch (_: Exception) {}
    }
}
