package com.abish.breakoutalerts

import android.app.KeyguardManager
import android.app.NotificationManager
import android.content.Context
import android.content.Intent
import android.graphics.Color
import android.graphics.Typeface
import android.graphics.drawable.GradientDrawable
import android.media.AudioAttributes
import android.media.Ringtone
import android.media.RingtoneManager
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.os.VibrationEffect
import android.os.Vibrator
import android.os.VibratorManager
import android.view.Gravity
import android.view.WindowManager
import android.widget.FrameLayout
import android.widget.LinearLayout
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat

class IncomingCallActivity : AppCompatActivity() {

    companion object {
        const val EXTRA_CALLER = "extra_caller"
        const val EXTRA_NOTIF_ID = "extra_notif_id"
        const val EXTRA_REDIAL_COUNT = "extra_redial_count"
        private const val RING_TIMEOUT_MS = 35_000L
    }

    private var ringtone: Ringtone? = null
    private var vibrator: Vibrator? = null
    private val handler = Handler(Looper.getMainLooper())
    private var finishedByUser = false
    private var notifId = 900
    private var callerName = "Appa"
    private var redialCount = 0

    private val timeoutRunnable = Runnable {
        if (!finishedByUser) {
            // No response: stop ringing and leave quietly (no redial)
            stopRinging()
            finish()
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O_MR1) {
            setShowWhenLocked(true)
            setTurnScreenOn(true)
            val km = getSystemService(Context.KEYGUARD_SERVICE) as KeyguardManager
            km.requestDismissKeyguard(this, null)
        } else {
            @Suppress("DEPRECATION")
            window.addFlags(
                WindowManager.LayoutParams.FLAG_SHOW_WHEN_LOCKED or
                    WindowManager.LayoutParams.FLAG_TURN_SCREEN_ON or
                    WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON
            )
        }
        window.statusBarColor = Color.parseColor("#0b1220")
        window.navigationBarColor = Color.parseColor("#0b1220")

        callerName = intent.getStringExtra(EXTRA_CALLER) ?: "Appa"
        notifId = intent.getIntExtra(EXTRA_NOTIF_ID, 900)
        redialCount = intent.getIntExtra(EXTRA_REDIAL_COUNT, 0)

        setContentView(buildCallerScreen(callerName))
        startRinging()
        handler.postDelayed(timeoutRunnable, RING_TIMEOUT_MS)
    }

    private fun dp(v: Int): Int = (v * resources.displayMetrics.density).toInt()

    private fun buildCallerScreen(name: String): LinearLayout {
        val bg = GradientDrawable(
            GradientDrawable.Orientation.TOP_BOTTOM,
            intArrayOf(Color.parseColor("#132033"), Color.parseColor("#0b1220"), Color.parseColor("#070b14"))
        )
        val root = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            background = bg
            gravity = Gravity.CENTER_HORIZONTAL
            setPadding(dp(28), dp(72), dp(28), dp(64))
        }

        val topLabel = TextView(this).apply {
            text = "Incoming call"
            setTextColor(Color.parseColor("#cbd5e1"))
            textSize = 15f
            gravity = Gravity.CENTER
        }
        root.addView(topLabel)

        // Contact Avatar Circle (native dialer look)
        val avatarCircle = FrameLayout(this).apply {
            val circleBg = GradientDrawable().apply {
                shape = GradientDrawable.OVAL
                setColor(Color.parseColor("#2563eb"))
            }
            background = circleBg
            layoutParams = LinearLayout.LayoutParams(dp(108), dp(108)).apply {
                topMargin = dp(36)
                bottomMargin = dp(22)
            }
        }
        val initialTv = TextView(this).apply {
            text = name.take(1).uppercase()
            setTextColor(Color.WHITE)
            textSize = 44f
            typeface = Typeface.DEFAULT_BOLD
            gravity = Gravity.CENTER
        }
        avatarCircle.addView(initialTv)
        root.addView(avatarCircle)

        val nameTv = TextView(this).apply {
            text = name
            setTextColor(Color.WHITE)
            textSize = 36f
            typeface = Typeface.create("sans-serif-medium", Typeface.NORMAL)
            gravity = Gravity.CENTER
        }
        root.addView(nameTv)

        val subTv = TextView(this).apply {
            text = "Mobile  ·  India"
            setTextColor(Color.parseColor("#94a3b8"))
            textSize = 15f
            gravity = Gravity.CENTER
            setPadding(0, dp(8), 0, 0)
        }
        root.addView(subTv)

        // Spacer pushing buttons cleanly to bottom like default Android Phone app
        val spacer = LinearLayout(this).apply {
            layoutParams = LinearLayout.LayoutParams(LinearLayout.LayoutParams.MATCH_PARENT, 0, 1f)
        }
        root.addView(spacer)

        val btnRow = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.CENTER
            layoutParams = LinearLayout.LayoutParams(LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT)
        }

        fun makeCallBtn(label: String, iconTxt: String, colorHex: String, onClick: () -> Unit): LinearLayout {
            val col = LinearLayout(this).apply {
                orientation = LinearLayout.VERTICAL
                gravity = Gravity.CENTER_HORIZONTAL
                layoutParams = LinearLayout.LayoutParams(0, LinearLayout.LayoutParams.WRAP_CONTENT, 1f)
            }
            val btn = TextView(this).apply {
                text = iconTxt
                setTextColor(Color.WHITE)
                textSize = 26f
                gravity = Gravity.CENTER
                background = GradientDrawable().apply {
                    shape = GradientDrawable.OVAL
                    setColor(Color.parseColor(colorHex))
                }
                layoutParams = LinearLayout.LayoutParams(dp(76), dp(76))
                setOnClickListener { onClick() }
            }
            val cap = TextView(this).apply {
                text = label
                setTextColor(Color.parseColor("#e2e8f0"))
                textSize = 14f
                gravity = Gravity.CENTER
                setPadding(0, dp(10), 0, 0)
            }
            col.addView(btn)
            col.addView(cap)
            return col
        }

        // Red Decline -> Stops ring & schedules callback redial!
        btnRow.addView(makeCallBtn("Decline", "✕", "#dc2626") {
            finishedByUser = true
            handler.removeCallbacks(timeoutRunnable)
            stopRinging()
            cancelNotif()
            val redialIntent = Intent(this, AlertForegroundService::class.java).apply {
                action = AlertForegroundService.ACTION_DECLINE_REDIAL
                putExtra(EXTRA_CALLER, callerName)
                putExtra(EXTRA_REDIAL_COUNT, redialCount + 1)
            }
            ContextCompat.startForegroundService(this, redialIntent)
            finish()
        })

        // Green Accept -> Stops ring & opens Breakout Alerts straight to copiable trades!
        btnRow.addView(makeCallBtn("Accept", "✓", "#16a34a") {
            finishedByUser = true
            handler.removeCallbacks(timeoutRunnable)
            stopRinging()
            cancelNotif()
            val openApp = Intent(this, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_CLEAR_TOP or Intent.FLAG_ACTIVITY_SINGLE_TOP
            }
            startActivity(openApp)
            finish()
        })

        root.addView(btnRow)
        return root
    }

    private fun startRinging() {
        try {
            val uri = RingtoneManager.getDefaultUri(RingtoneManager.TYPE_RINGTONE)
            ringtone = RingtoneManager.getRingtone(applicationContext, uri)?.apply {
                audioAttributes = AudioAttributes.Builder()
                    .setUsage(AudioAttributes.USAGE_NOTIFICATION_RINGTONE)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
                    .build()
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                    isLooping = true
                }
                play()
            }
        } catch (_: Exception) {}

        try {
            vibrator = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                (getSystemService(Context.VIBRATOR_MANAGER_SERVICE) as VibratorManager).defaultVibrator
            } else {
                @Suppress("DEPRECATION")
                getSystemService(Context.VIBRATOR_SERVICE) as Vibrator
            }
            val pattern = longArrayOf(0, 900, 900)
            vibrator?.vibrate(VibrationEffect.createWaveform(pattern, 0))
        } catch (_: Exception) {}
    }

    private fun stopRinging() {
        try { ringtone?.stop() } catch (_: Exception) {}
        ringtone = null
        try { vibrator?.cancel() } catch (_: Exception) {}
        vibrator = null
    }

    private fun cancelNotif() {
        try {
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.cancel(notifId)
        } catch (_: Exception) {}
    }

    override fun onDestroy() {
        handler.removeCallbacks(timeoutRunnable)
        stopRinging()
        super.onDestroy()
    }
}
