package com.example.sync

import android.Manifest
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import androidx.core.app.NotificationCompat
import androidx.core.app.ServiceCompat
import androidx.core.content.ContextCompat
import com.example.MainActivity
import com.example.R

/**
 * Android Foreground Service (`foregroundServiceType="dataSync"`) that protects active ZIP
 * compression, FileJump uploads/downloads, and extraction from being killed or paused when the
 * tablet/phone screen turns off or the app moves to the background.
 *
 * Holds a `PARTIAL_WAKE_LOCK` (keeps CPU alive) and a `WifiManager.WifiLock` (keeps Wi-Fi at full
 * throughput) for the exact duration of an active sync, displays a live progress notification with
 * a Cancel Sync button, and releases all locks immediately when sync finishes, fails, or is canceled.
 */
class SyncKeepAwakeService : Service() {

    private var cpuWakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        ensureNotificationChannel(this)
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        ensureNotificationChannel(this)
        when (intent?.action) {
            ACTION_CANCEL_SYNC -> {
                onCancelCallback?.invoke()
                stopSelfCleanly()
                return START_NOT_STICKY
            }

            ACTION_STOP_SYNC -> {
                stopSelfCleanly()
                return START_NOT_STICKY
            }

            else -> {
                val title = intent?.getStringExtra(EXTRA_TITLE)
                    ?.takeIf { it.isNotBlank() }
                    ?: getString(R.string.sync_notification_title_default)
                val message = intent?.getStringExtra(EXTRA_MESSAGE)
                    ?.takeIf { it.isNotBlank() }
                    ?: getString(R.string.sync_notification_text_preparing)
                val progress = intent?.getIntExtra(EXTRA_PROGRESS, 0) ?: 0
                val indeterminate = intent?.getBooleanExtra(EXTRA_INDETERMINATE, true) ?: true

                val notification = buildOngoingNotification(
                    context = this,
                    title = title,
                    message = message,
                    progressPercent = progress,
                    indeterminate = indeterminate
                )

                try {
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                        ServiceCompat.startForeground(
                            this,
                            NOTIFICATION_ID_PROGRESS,
                            notification,
                            ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC
                        )
                    } else {
                        startForeground(NOTIFICATION_ID_PROGRESS, notification)
                    }
                    isServiceRunning = true
                } catch (_: Throwable) {
                    // Never crash the active sync if an OEM blocks foreground promotion
                }

                acquireWakeAndWifiLocks()
                return START_NOT_STICKY
            }
        }
    }

    override fun onTimeout(startId: Int, fgsType: Int) {
        // Android 15+ enforces a 6-hour dataSync foreground service limit; exit gracefully if hit
        onCancelCallback?.invoke()
        stopSelfCleanly()
    }

    override fun onDestroy() {
        isServiceRunning = false
        releaseWakeAndWifiLocks()
        super.onDestroy()
    }

    private fun stopSelfCleanly() {
        isServiceRunning = false
        releaseWakeAndWifiLocks()
        try {
            ServiceCompat.stopForeground(this, ServiceCompat.STOP_FOREGROUND_REMOVE)
        } catch (_: Throwable) {
        }
        stopSelf()
    }

    private fun acquireWakeAndWifiLocks() {
        try {
            if (cpuWakeLock == null) {
                val pm = applicationContext.getSystemService(Context.POWER_SERVICE) as? PowerManager
                cpuWakeLock = pm?.newWakeLock(
                    PowerManager.PARTIAL_WAKE_LOCK,
                    WAKELOCK_TAG
                )?.apply {
                    setReferenceCounted(false)
                }
            }
            if (cpuWakeLock?.isHeld == false) {
                cpuWakeLock?.acquire(MAX_LOCK_DURATION_MS)
            }
        } catch (_: Throwable) {
        }

        try {
            if (wifiLock == null) {
                val wm = applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
                val lockMode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                } else {
                    @Suppress("DEPRECATION")
                    WifiManager.WIFI_MODE_FULL_HIGH_PERF
                }
                wifiLock = wm?.createWifiLock(lockMode, WIFILOCK_TAG)?.apply {
                    setReferenceCounted(false)
                }
            }
            if (wifiLock?.isHeld == false) {
                wifiLock?.acquire()
            }
        } catch (_: Throwable) {
        }
    }

    private fun releaseWakeAndWifiLocks() {
        try {
            if (cpuWakeLock?.isHeld == true) {
                cpuWakeLock?.release()
            }
        } catch (_: Throwable) {
        } finally {
            cpuWakeLock = null
        }

        try {
            if (wifiLock?.isHeld == true) {
                wifiLock?.release()
            }
        } catch (_: Throwable) {
        } finally {
            wifiLock = null
        }
    }

    companion object {
        const val CHANNEL_ID_SYNC = "sagesavesync_active_sync"
        const val NOTIFICATION_ID_PROGRESS = 4101
        const val NOTIFICATION_ID_RESULT = 4102

        const val ACTION_START_SYNC = "com.example.sync.ACTION_START_SYNC"
        const val ACTION_STOP_SYNC = "com.example.sync.ACTION_STOP_SYNC"
        const val ACTION_CANCEL_SYNC = "com.example.sync.ACTION_CANCEL_SYNC"

        private const val EXTRA_TITLE = "extra_title"
        private const val EXTRA_MESSAGE = "extra_message"
        private const val EXTRA_PROGRESS = "extra_progress"
        private const val EXTRA_INDETERMINATE = "extra_indeterminate"

        private const val WAKELOCK_TAG = "SageSaveSync:ActiveTransferWakeLock"
        private const val FALLBACK_WAKELOCK_TAG = "SageSaveSync:FallbackTransferWakeLock"
        private const val WIFILOCK_TAG = "SageSaveSync:ActiveTransferWifiLock"
        private const val MAX_LOCK_DURATION_MS = 4L * 60L * 60L * 1000L // 4-hour safety ceiling
        private const val NOTIFY_THROTTLE_MS = 450L

        @Volatile
        var isServiceRunning: Boolean = false
            private set

        @Volatile
        private var isSessionActive: Boolean = false

        @Volatile
        private var onCancelCallback: (() -> Unit)? = null

        @Volatile
        private var lastNotifyMs: Long = 0L

        @Volatile
        private var lastNotifiedStage: String = ""

        @Volatile
        private var fallbackWakeLock: PowerManager.WakeLock? = null

        fun isKeepAwakeSessionActive(): Boolean = isSessionActive

        fun startKeepAwake(
            context: Context,
            title: String,
            message: String,
            onCancel: () -> Unit
        ) {
            val appCtx = context.applicationContext
            ensureNotificationChannel(appCtx)
            onCancelCallback = onCancel
            isSessionActive = true
            lastNotifyMs = 0L
            lastNotifiedStage = ""

            // Acquire a fallback partial wake lock immediately in case the service takes a moment to start
            acquireFallbackWakeLock(appCtx)

            val intent = Intent(appCtx, SyncKeepAwakeService::class.java).apply {
                action = ACTION_START_SYNC
                putExtra(EXTRA_TITLE, title)
                putExtra(EXTRA_MESSAGE, message)
                putExtra(EXTRA_PROGRESS, 0)
                putExtra(EXTRA_INDETERMINATE, true)
            }
            try {
                ContextCompat.startForegroundService(appCtx, intent)
            } catch (_: Throwable) {
                // Fallback wake lock remains held even if foreground service start is restricted
            }
        }

        fun updateProgress(
            context: Context,
            stageLabel: String,
            pairName: String,
            statusMessage: String,
            progressPercent: Int,
            indeterminate: Boolean
        ) {
            if (!isSessionActive) return
            val now = System.currentTimeMillis()
            val stageChanged = stageLabel != lastNotifiedStage
            if (!stageChanged && progressPercent < 100 && (now - lastNotifyMs) < NOTIFY_THROTTLE_MS) {
                return
            }
            lastNotifyMs = now
            lastNotifiedStage = stageLabel

            val appCtx = context.applicationContext
            val title = buildString {
                if (stageLabel.isNotBlank()) {
                    append(stageLabel)
                    if (pairName.isNotBlank()) {
                        append(" • ")
                        append(pairName)
                    }
                } else if (pairName.isNotBlank()) {
                    append("Syncing ")
                    append(pairName)
                } else {
                    append(appCtx.getString(R.string.sync_notification_title_default))
                }
            }

            try {
                val nm = appCtx.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager
                if (nm != null && canPostNotifications(appCtx)) {
                    ensureNotificationChannel(appCtx)
                    val notification = buildOngoingNotification(
                        context = appCtx,
                        title = title,
                        message = statusMessage.ifBlank { appCtx.getString(R.string.sync_notification_text_preparing) },
                        progressPercent = progressPercent.coerceIn(0, 100),
                        indeterminate = indeterminate
                    )
                    nm.notify(NOTIFICATION_ID_PROGRESS, notification)
                }
            } catch (_: Throwable) {
            }
        }

        fun stopKeepAwake(
            context: Context,
            finalSummary: String? = null,
            isError: Boolean = false
        ) {
            val appCtx = context.applicationContext
            isSessionActive = false
            onCancelCallback = null
            lastNotifiedStage = ""
            releaseFallbackWakeLock()

            try {
                appCtx.stopService(Intent(appCtx, SyncKeepAwakeService::class.java))
            } catch (_: Throwable) {
            }

            try {
                val nm = appCtx.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager
                nm?.cancel(NOTIFICATION_ID_PROGRESS)
                if (!finalSummary.isNullOrBlank() && nm != null && canPostNotifications(appCtx)) {
                    ensureNotificationChannel(appCtx)
                    val openAppIntent = createOpenAppPendingIntent(appCtx)
                    val summaryNotification = NotificationCompat.Builder(appCtx, CHANNEL_ID_SYNC)
                        .setSmallIcon(
                            if (isError) android.R.drawable.stat_notify_error
                            else android.R.drawable.stat_sys_download_done
                        )
                        .setContentTitle(
                            appCtx.getString(
                                if (isError) R.string.sync_notification_failed_title
                                else R.string.sync_notification_complete_title
                            )
                        )
                        .setContentText(finalSummary)
                        .setStyle(NotificationCompat.BigTextStyle().bigText(finalSummary))
                        .setAutoCancel(true)
                        .setOngoing(false)
                        .setSilent(true)
                        .setContentIntent(openAppIntent)
                        .setPriority(NotificationCompat.PRIORITY_LOW)
                        .build()
                    nm.notify(NOTIFICATION_ID_RESULT, summaryNotification)
                }
            } catch (_: Throwable) {
            }
        }

        private fun ensureNotificationChannel(context: Context) {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                val nm = context.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
                if (nm.getNotificationChannel(CHANNEL_ID_SYNC) == null) {
                    val channel = NotificationChannel(
                        CHANNEL_ID_SYNC,
                        context.getString(R.string.sync_notification_channel_name),
                        NotificationManager.IMPORTANCE_LOW
                    ).apply {
                        description = context.getString(R.string.sync_notification_channel_desc)
                        setShowBadge(false)
                        enableVibration(false)
                        setSound(null, null)
                        lockscreenVisibility = Notification.VISIBILITY_PUBLIC
                    }
                    nm.createNotificationChannel(channel)
                }
            }
        }

        private fun buildOngoingNotification(
            context: Context,
            title: String,
            message: String,
            progressPercent: Int,
            indeterminate: Boolean
        ): Notification {
            val openAppPendingIntent = createOpenAppPendingIntent(context)
            val cancelIntent = Intent(context, SyncKeepAwakeService::class.java).apply {
                action = ACTION_CANCEL_SYNC
            }
            val cancelPendingIntent = PendingIntent.getService(
                context,
                4103,
                cancelIntent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
            )

            return NotificationCompat.Builder(context, CHANNEL_ID_SYNC)
                .setSmallIcon(android.R.drawable.stat_notify_sync)
                .setContentTitle(title)
                .setContentText(message)
                .setStyle(NotificationCompat.BigTextStyle().bigText(message))
                .setOngoing(true)
                .setOnlyAlertOnce(true)
                .setSilent(true)
                .setCategory(NotificationCompat.CATEGORY_PROGRESS)
                .setPriority(NotificationCompat.PRIORITY_LOW)
                .setForegroundServiceBehavior(NotificationCompat.FOREGROUND_SERVICE_IMMEDIATE)
                .setProgress(100, progressPercent.coerceIn(0, 100), indeterminate)
                .setContentIntent(openAppPendingIntent)
                .addAction(
                    android.R.drawable.ic_menu_close_clear_cancel,
                    context.getString(R.string.sync_notification_cancel_action),
                    cancelPendingIntent
                )
                .build()
        }

        private fun createOpenAppPendingIntent(context: Context): PendingIntent {
            val openIntent = Intent(context, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            }
            return PendingIntent.getActivity(
                context,
                4104,
                openIntent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
            )
        }

        private fun canPostNotifications(context: Context): Boolean {
            return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                ContextCompat.checkSelfPermission(
                    context,
                    Manifest.permission.POST_NOTIFICATIONS
                ) == PackageManager.PERMISSION_GRANTED
            } else {
                true
            }
        }

        private fun acquireFallbackWakeLock(context: Context) {
            try {
                if (fallbackWakeLock == null) {
                    val pm = context.getSystemService(Context.POWER_SERVICE) as? PowerManager
                    fallbackWakeLock = pm?.newWakeLock(
                        PowerManager.PARTIAL_WAKE_LOCK,
                        FALLBACK_WAKELOCK_TAG
                    )?.apply {
                        setReferenceCounted(false)
                    }
                }
                if (fallbackWakeLock?.isHeld == false) {
                    fallbackWakeLock?.acquire(MAX_LOCK_DURATION_MS)
                }
            } catch (_: Throwable) {
            }
        }

        private fun releaseFallbackWakeLock() {
            try {
                if (fallbackWakeLock?.isHeld == true) {
                    fallbackWakeLock?.release()
                }
            } catch (_: Throwable) {
            } finally {
                fallbackWakeLock = null
            }
        }
    }
}
