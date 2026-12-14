package com.sinhsac.p2psync

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.sinhsac.p2psync.native.DaemonState
import com.sinhsac.p2psync.native.P2pSyncNative
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

class SyncForegroundService : Service() {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var pollJob: Job? = null
    private var multicastLock: WifiManager.MulticastLock? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        ensureChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                stopDaemonAndService()
                return START_NOT_STICKY
            }
            ACTION_SYNC_NOW -> {
                scope.launch {
                    runCatching { P2pSyncNative.triggerDaemonSync() }
                }
                return START_STICKY
            }
        }

        val notif = buildNotification(_daemonState.value)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            startForeground(NOTIF_ID, notif)
        }

        startDaemonIfNeeded()
        return START_STICKY
    }

    private fun startDaemonIfNeeded() {
        val mdns = Prefs.isMdnsEnabled(this)
        if (mdns && multicastLock == null) {
            runCatching {
                val wifi = applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
                multicastLock = wifi.createMulticastLock("p2psync-mdns").apply {
                    setReferenceCounted(false)
                    acquire()
                }
            }
        }

        scope.launch {
            runCatching {
                val initial = P2pSyncNative.startDaemon(
                    dataDir = Prefs.dataDir(this@SyncForegroundService),
                    deviceName = Prefs.deviceName(this@SyncForegroundService),
                    intervalSecs = Prefs.intervalSecs(this@SyncForegroundService),
                    autoTrust = Prefs.isAutoTrust(this@SyncForegroundService),
                    enableMdns = mdns,
                )
                _daemonState.value = initial
                updateNotification(initial)
            }.onFailure { err ->
                val failed = DaemonState(running = false, phase = "Error", lastError = err.message)
                _daemonState.value = failed
                updateNotification(failed)
            }
        }

        if (pollJob?.isActive != true) {
            pollJob = scope.launch {
                while (isActive) {
                    delay(2_500L)
                    runCatching {
                        val st = P2pSyncNative.getDaemonState()
                        _daemonState.value = st
                        updateNotification(st)
                    }
                }
            }
        }
    }

    private fun stopDaemonAndService() {
        pollJob?.cancel()
        scope.launch {
            runCatching {
                val stopped = P2pSyncNative.stopDaemon()
                _daemonState.value = stopped
            }
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
        }
    }

    override fun onDestroy() {
        pollJob?.cancel()
        runCatching { P2pSyncNative.stopDaemon() }
        runCatching {
            if (multicastLock?.isHeld == true) {
                multicastLock?.release()
            }
        }
        multicastLock = null
        _daemonState.value = DaemonState(running = false, phase = "Stopped")
        scope.cancel()
        super.onDestroy()
    }

    private fun ensureChannel() {
        val mgr = getSystemService(NotificationManager::class.java) ?: return
        val channel = NotificationChannel(
            CHANNEL_ID,
            getString(R.string.notif_channel_name),
            NotificationManager.IMPORTANCE_LOW,
        ).apply {
            description = getString(R.string.notif_channel_desc)
        }
        mgr.createNotificationChannel(channel)
    }

    private fun updateNotification(state: DaemonState) {
        val mgr = getSystemService(NotificationManager::class.java) ?: return
        mgr.notify(NOTIF_ID, buildNotification(state))
    }

    private fun buildNotification(state: DaemonState): Notification {
        val openIntent = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val syncIntent = PendingIntent.getService(
            this,
            1,
            Intent(this, SyncForegroundService::class.java).apply { action = ACTION_SYNC_NOW },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val stopIntent = PendingIntent.getService(
            this,
            2,
            Intent(this, SyncForegroundService::class.java).apply { action = ACTION_STOP },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )

        val summary = state.lastSyncSummary ?: "waiting for peers"
        val body = "${state.phase} · ${state.connectedPeers} peers · ${state.folderCount} folders · $summary"

        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_sync_notification)
            .setContentTitle("P2PSync")
            .setContentText(body)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setContentIntent(openIntent)
            .addAction(0, "Sync Now", syncIntent)
            .addAction(0, "Stop", stopIntent)
            .build()
    }

    companion object {
        private const val CHANNEL_ID = "p2psync_sync_channel"
        private const val NOTIF_ID = 4001
        const val ACTION_START = "com.sinhsac.p2psync.ACTION_START"
        const val ACTION_STOP = "com.sinhsac.p2psync.ACTION_STOP"
        const val ACTION_SYNC_NOW = "com.sinhsac.p2psync.ACTION_SYNC_NOW"

        private val _daemonState = MutableStateFlow(DaemonState())
        val daemonState: StateFlow<DaemonState> = _daemonState.asStateFlow()

        fun start(context: Context) {
            val intent = Intent(context, SyncForegroundService::class.java).apply {
                action = ACTION_START
            }
            ContextCompat.startForegroundService(context, intent)
        }

        fun stop(context: Context) {
            val intent = Intent(context, SyncForegroundService::class.java).apply {
                action = ACTION_STOP
            }
            context.startService(intent)
        }
    }
}
