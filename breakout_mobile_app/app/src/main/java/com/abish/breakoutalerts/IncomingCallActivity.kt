package com.abish.breakoutalerts

import android.annotation.SuppressLint
import android.app.KeyguardManager
import android.app.NotificationManager
import android.content.Context
import android.content.Intent
import android.graphics.Canvas
import android.graphics.Color
import android.graphics.Paint
import android.graphics.RadialGradient
import android.graphics.RectF
import android.graphics.Shader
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
import android.view.MotionEvent
import android.view.View
import android.view.WindowManager
import android.widget.FrameLayout
import android.widget.ImageView
import android.widget.LinearLayout
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.core.view.WindowCompat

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
            stopRinging()
            finish()
        }
    }

    private fun callerNumber(name: String): String = when (name) {
        "Amma" -> "98401 67214"
        "Akka" -> "98401 81905"
        else -> "98401 42819"
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        WindowCompat.setDecorFitsSystemWindows(window, false)
        window.statusBarColor = Color.TRANSPARENT
        window.navigationBarColor = Color.TRANSPARENT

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

        callerName = intent.getStringExtra(EXTRA_CALLER) ?: "Appa"
        notifId = intent.getIntExtra(EXTRA_NOTIF_ID, 900)
        redialCount = intent.getIntExtra(EXTRA_REDIAL_COUNT, 0)
        cancelNotif()

        setContentView(buildVivoIncomingCallScreen(callerName))
        startRinging()
        handler.postDelayed(timeoutRunnable, RING_TIMEOUT_MS)
    }

    private fun dp(v: Float): Int = (v * resources.displayMetrics.density).toInt()
    private fun dpf(v: Float): Float = v * resources.displayMetrics.density

    private inner class VivoGradientBackground(ctx: Context) : View(ctx) {
        private val paint = Paint(Paint.ANTI_ALIAS_FLAG)
        override fun onSizeChanged(w: Int, h: Int, oldw: Int, oldh: Int) {
            super.onSizeChanged(w, h, oldw, oldh)
            if (w <= 0 || h <= 0) return
            paint.shader = RadialGradient(
                w * 0.08f, h * 0.02f, h * 1.05f,
                intArrayOf(
                    Color.parseColor("#008CA8"),
                    Color.parseColor("#164E7E"),
                    Color.parseColor("#24357A"),
                    Color.parseColor("#171E4B"),
                    Color.parseColor("#0B0D24")
                ),
                floatArrayOf(0.0f, 0.28f, 0.56f, 0.80f, 1.0f),
                Shader.TileMode.CLAMP
            )
        }

        override fun onDraw(canvas: Canvas) {
            canvas.drawRect(0f, 0f, width.toFloat(), height.toFloat(), paint)
        }
    }

    private inner class CurvedArcView(ctx: Context, private val isTop: Boolean) : View(ctx) {
        private val paint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
            color = Color.argb(110, 255, 255, 255)
            style = Paint.Style.STROKE
            strokeWidth = dpf(2.2f)
            strokeCap = Paint.Cap.ROUND
        }
        private val rect = RectF()
        override fun onDraw(canvas: Canvas) {
            val w = width.toFloat()
            val h = height.toFloat()
            if (isTop) {
                rect.set(w * 0.14f, h * 0.25f, w * 0.86f, h * 2.1f)
                canvas.drawArc(rect, 225f, 90f, false, paint)
            } else {
                rect.set(w * 0.14f, -h * 1.1f, w * 0.86f, h * 0.75f)
                canvas.drawArc(rect, 45f, 90f, false, paint)
            }
        }
    }

    @SuppressLint("ClickableViewAccessibility")
    private fun buildVivoIncomingCallScreen(name: String): FrameLayout {
        val root = FrameLayout(this)
        root.addView(
            VivoGradientBackground(this),
            FrameLayout.LayoutParams(FrameLayout.LayoutParams.MATCH_PARENT, FrameLayout.LayoutParams.MATCH_PARENT)
        )

        // 1. Exact Top Header (~15% from top matching Funtouch OS)
        val header = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER_HORIZONTAL
            setPadding(dp(24f), dp(128f), dp(24f), 0)
        }

        val nameTv = TextView(this).apply {
            text = name
            setTextColor(Color.WHITE)
            textSize = 36f
            typeface = Typeface.create("sans-serif-medium", Typeface.BOLD)
            gravity = Gravity.CENTER
        }
        header.addView(nameTv)

        val subTv = TextView(this).apply {
            text = "${callerNumber(name)}   Tamil Nadu Mobile Telephony"
            setTextColor(Color.argb(225, 255, 255, 255))
            textSize = 14f
            gravity = Gravity.CENTER
            setPadding(0, dp(8f), 0, 0)
        }
        header.addView(subTv)

        val volteRow = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.CENTER
            setPadding(0, dp(7f), 0, 0)
        }
        val volteBadge = TextView(this).apply {
            text = "VoLTE"
            setTextColor(Color.parseColor("#163664"))
            textSize = 9.5f
            typeface = Typeface.DEFAULT_BOLD
            setPadding(dp(5f), dp(1f), dp(5f), dp(1f))
            background = GradientDrawable().apply {
                setColor(Color.argb(235, 255, 255, 255))
                cornerRadius = dpf(3f)
            }
        }
        val simTv = TextView(this).apply {
            text = "  SIM 1 Incoming call"
            setTextColor(Color.argb(230, 255, 255, 255))
            textSize = 13f
        }
        volteRow.addView(volteBadge)
        volteRow.addView(simTv)
        header.addView(volteRow)

        root.addView(
            header,
            FrameLayout.LayoutParams(FrameLayout.LayoutParams.MATCH_PARENT, FrameLayout.LayoutParams.WRAP_CONTENT, Gravity.TOP)
        )

        // 2. Exact Lower Vertical Stack: Red Handset -> Top Arc -> Draggable White Hollow Ring -> Bottom Arc -> Green Handset
        val centerStack = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER_HORIZONTAL
            setPadding(0, 0, 0, dp(96f))
        }

        // Red Decline Handset + underline bar
        val declineBox = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER_HORIZONTAL
            setPadding(dp(24f), dp(12f), dp(24f), dp(10f))
            setOnClickListener { triggerDecline() }
        }
        declineBox.addView(
            ImageView(this).apply { setImageResource(R.drawable.ic_vivo_decline) },
            LinearLayout.LayoutParams(dp(50f), dp(25f))
        )
        declineBox.addView(
            View(this).apply {
                background = GradientDrawable().apply {
                    setColor(Color.parseColor("#FF3B30"))
                    cornerRadius = dpf(2f)
                }
            },
            LinearLayout.LayoutParams(dp(18f), dp(3f)).apply { topMargin = dp(2f) }
        )
        centerStack.addView(declineBox)

        // Top subtle curved arc
        centerStack.addView(
            CurvedArcView(this, true),
            LinearLayout.LayoutParams(dp(34f), dp(11f)).apply { topMargin = dp(18f); bottomMargin = dp(8f) }
        )

        // Draggable Crisp White Hollow Ring
        val ringView = View(this).apply {
            background = GradientDrawable().apply {
                shape = GradientDrawable.OVAL
                setColor(Color.TRANSPARENT)
                setStroke(dp(5.5f), Color.WHITE)
            }
        }
        val maxSlide = dpf(76f)
        val triggerThreshold = dpf(46f)
        var downRawY = 0f
        ringView.setOnTouchListener { v, ev ->
            when (ev.actionMasked) {
                MotionEvent.ACTION_DOWN -> {
                    downRawY = ev.rawY
                    true
                }
                MotionEvent.ACTION_MOVE -> {
                    val dy = (ev.rawY - downRawY).coerceIn(-maxSlide, maxSlide)
                    v.translationY = dy
                    true
                }
                MotionEvent.ACTION_UP, MotionEvent.ACTION_CANCEL -> {
                    val dy = v.translationY
                    if (dy <= -triggerThreshold) {
                        triggerDecline()
                    } else if (dy >= triggerThreshold) {
                        triggerAccept()
                    } else {
                        v.animate().translationY(0f).setDuration(150).start()
                    }
                    true
                }
                else -> false
            }
        }
        centerStack.addView(ringView, LinearLayout.LayoutParams(dp(48f), dp(48f)))

        // Bottom subtle curved arc
        centerStack.addView(
            CurvedArcView(this, false),
            LinearLayout.LayoutParams(dp(34f), dp(12f)).apply { topMargin = dp(8f); bottomMargin = dp(18f) }
        )

        // Green Answer Handset + underline bar
        val answerBox = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER_HORIZONTAL
            setPadding(dp(24f), dp(10f), dp(24f), dp(12f))
            setOnClickListener { triggerAccept() }
        }
        answerBox.addView(
            ImageView(this).apply { setImageResource(R.drawable.ic_vivo_answer) },
            LinearLayout.LayoutParams(dp(44f), dp(40f))
        )
        answerBox.addView(
            View(this).apply {
                background = GradientDrawable().apply {
                    setColor(Color.parseColor("#26C259"))
                    cornerRadius = dpf(2f)
                }
            },
            LinearLayout.LayoutParams(dp(18f), dp(3f)).apply { topMargin = dp(1f) }
        )
        centerStack.addView(answerBox)

        root.addView(
            centerStack,
            FrameLayout.LayoutParams(FrameLayout.LayoutParams.MATCH_PARENT, FrameLayout.LayoutParams.WRAP_CONTENT, Gravity.BOTTOM)
        )

        // 3. Bottom Corners: Reminder (left) & Reply (right) — fixed explicit width so labels NEVER clip!
        val bottomCorners = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            setPadding(dp(22f), 0, dp(22f), dp(46f))
        }
        fun makeCornerItem(iconRes: Int, label: String): LinearLayout = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER_HORIZONTAL
            layoutParams = LinearLayout.LayoutParams(dp(96f), LinearLayout.LayoutParams.WRAP_CONTENT)
            addView(ImageView(this@IncomingCallActivity).apply { setImageResource(iconRes) }, LinearLayout.LayoutParams(dp(26f), dp(26f)))
            addView(TextView(this@IncomingCallActivity).apply {
                text = label
                maxLines = 1
                gravity = Gravity.CENTER
                setTextColor(Color.argb(175, 255, 255, 255))
                textSize = 12.5f
                setPadding(0, dp(5f), 0, 0)
            })
        }
        bottomCorners.addView(makeCornerItem(R.drawable.ic_vivo_reminder, "Reminder"))
        bottomCorners.addView(View(this), LinearLayout.LayoutParams(0, 1, 1f))
        bottomCorners.addView(makeCornerItem(R.drawable.ic_vivo_reply, "Reply"))

        root.addView(
            bottomCorners,
            FrameLayout.LayoutParams(FrameLayout.LayoutParams.MATCH_PARENT, FrameLayout.LayoutParams.WRAP_CONTENT, Gravity.BOTTOM)
        )

        return root
    }

    private fun triggerDecline() {
        if (finishedByUser) return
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
    }

    private fun triggerAccept() {
        if (finishedByUser) return
        finishedByUser = true
        handler.removeCallbacks(timeoutRunnable)
        stopRinging()
        cancelNotif()
        val cancelIntent = Intent(this, AlertForegroundService::class.java).apply {
            action = AlertForegroundService.ACTION_CANCEL_REDIAL
        }
        ContextCompat.startForegroundService(this, cancelIntent)
        val openApp = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_CLEAR_TOP or Intent.FLAG_ACTIVITY_SINGLE_TOP
        }
        startActivity(openApp)
        finish()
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
            vibrator?.vibrate(VibrationEffect.createWaveform(longArrayOf(0, 900, 900), 0))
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
