package com.sinhsac.p2psync

import android.content.Context
import android.os.Build
import java.io.File

object Prefs {
    private const val PREFS_NAME = "p2psync_prefs"
    private const val KEY_DEVICE_NAME = "device_name"
    private const val KEY_BOOT_AUTOSTART = "boot_autostart"
    private const val KEY_AUTO_TRUST = "auto_trust"
    private const val KEY_ENABLE_MDNS = "enable_mdns"
    private const val KEY_INTERVAL_SECS = "interval_secs"

    private fun prefs(ctx: Context) = ctx.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)

    fun dataDir(ctx: Context): String {
        val dir = File(ctx.filesDir, "p2psync")
        if (!dir.exists()) {
            dir.mkdirs()
        }
        return dir.absolutePath
    }

    fun defaultSyncRoot(ctx: Context): File {
        val ext = ctx.getExternalFilesDir("sync") ?: File(ctx.filesDir, "sync")
        if (!ext.exists()) {
            ext.mkdirs()
        }
        return ext
    }

    fun deviceName(ctx: Context): String {
        val saved = prefs(ctx).getString(KEY_DEVICE_NAME, null)
        if (!saved.isNullOrBlank()) return saved
        val fallback = (Build.MODEL ?: "android-device").replace(" ", "-").lowercase()
        prefs(ctx).edit().putString(KEY_DEVICE_NAME, fallback).apply()
        return fallback
    }

    fun isBootAutostartEnabled(ctx: Context): Boolean =
        prefs(ctx).getBoolean(KEY_BOOT_AUTOSTART, false)

    fun setBootAutostartEnabled(ctx: Context, enabled: Boolean) {
        prefs(ctx).edit().putBoolean(KEY_BOOT_AUTOSTART, enabled).apply()
    }

    fun isAutoTrust(ctx: Context): Boolean =
        prefs(ctx).getBoolean(KEY_AUTO_TRUST, true)

    fun setAutoTrust(ctx: Context, enabled: Boolean) {
        prefs(ctx).edit().putBoolean(KEY_AUTO_TRUST, enabled).apply()
    }

    fun isMdnsEnabled(ctx: Context): Boolean =
        prefs(ctx).getBoolean(KEY_ENABLE_MDNS, true)

    fun setMdnsEnabled(ctx: Context, enabled: Boolean) {
        prefs(ctx).edit().putBoolean(KEY_ENABLE_MDNS, enabled).apply()
    }

    fun intervalSecs(ctx: Context): Int =
        prefs(ctx).getInt(KEY_INTERVAL_SECS, 15)
}
