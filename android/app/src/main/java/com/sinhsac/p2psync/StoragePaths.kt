package com.sinhsac.p2psync

import android.Manifest
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.DocumentsContract
import android.provider.Settings
import androidx.core.content.ContextCompat
import java.io.File

/**
 * Helpers for Android shared storage permissions, quick directory shortcuts,
 * and resolving SAF `ACTION_OPEN_DOCUMENT_TREE` URIs into real POSIX paths
 * required by the Rust `p2psync-core` engine.
 */
object StoragePaths {

    fun hasFullStorageAccess(ctx: Context): Boolean {
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            Environment.isExternalStorageManager()
        } else {
            ContextCompat.checkSelfPermission(
                ctx,
                Manifest.permission.WRITE_EXTERNAL_STORAGE,
            ) == PackageManager.PERMISSION_GRANTED
        }
    }

    fun buildAllFilesAccessIntent(ctx: Context): Intent {
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            Intent(Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION).apply {
                data = Uri.parse("package:${ctx.packageName}")
            }
        } else {
            Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS).apply {
                data = Uri.parse("package:${ctx.packageName}")
            }
        }
    }

    fun primarySharedRoot(): File = Environment.getExternalStorageDirectory()

    /**
     * Default base directory where newly named sync folders are placed when the user
     * hasn't explicitly browsed to another location yet.
     */
    fun defaultBaseSyncDir(ctx: Context): File {
        if (hasFullStorageAccess(ctx)) {
            val shared = File(primarySharedRoot(), "P2PSync")
            if (shared.exists() || shared.mkdirs() || primarySharedRoot().canWrite()) {
                return shared
            }
        }
        return Prefs.defaultSyncRoot(ctx)
    }

    /**
     * Initial directory shown when opening the in-app visual folder browser.
     */
    fun initialBrowserDir(ctx: Context, currentSelection: File?): File {
        if (currentSelection != null) {
            if (currentSelection.exists() && currentSelection.isDirectory && currentSelection.canRead()) {
                return currentSelection
            }
            val parent = currentSelection.parentFile
            if (parent != null && parent.exists() && parent.isDirectory && parent.canRead()) {
                return parent
            }
        }
        if (hasFullStorageAccess(ctx) && primarySharedRoot().canRead()) {
            return primarySharedRoot()
        }
        return Prefs.defaultSyncRoot(ctx)
    }

    /**
     * Returns true if [file] lies inside the app's private external/internal sandbox
     * (which never requires `MANAGE_EXTERNAL_STORAGE`).
     */
    fun isAppSandboxPath(ctx: Context, file: File): Boolean {
        val target = runCatching { file.canonicalPath }.getOrElse { file.absolutePath }
        val candidates = listOfNotNull(
            ctx.filesDir,
            ctx.getExternalFilesDir(null),
        )
        return candidates.any { base ->
            val basePath = runCatching { base.canonicalPath }.getOrElse { base.absolutePath }
            target == basePath || target.startsWith("$basePath/")
        }
    }

    /**
     * Quick-jump folder chips shown at the top of the visual folder picker.
     */
    fun quickShortcuts(ctx: Context): List<Pair<String, File>> {
        val list = mutableListOf<Pair<String, File>>()
        if (hasFullStorageAccess(ctx)) {
            val root = primarySharedRoot()
            list.add("Internal" to root)
            list.add("P2PSync" to File(root, "P2PSync"))
            list.add("Documents" to Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOCUMENTS))
            list.add("Download" to Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS))
            list.add("DCIM" to Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DCIM))
            list.add("Pictures" to Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_PICTURES))
        }
        list.add("App Sandbox" to Prefs.defaultSyncRoot(ctx))
        return list
    }

    /**
     * Resolves a SAF document tree URI (from `ActivityResultContracts.OpenDocumentTree`)
     * into an actual POSIX filesystem [File] path on Android internal storage or removable SD card.
     */
    fun resolveTreeUriToFile(ctx: Context, treeUri: Uri): File? {
        if (treeUri.scheme.equals("file", ignoreCase = true)) {
            return treeUri.path?.let(::File)
        }
        val docId = runCatching { DocumentsContract.getTreeDocumentId(treeUri) }.getOrNull()
            ?: return null

        if (docId.startsWith("raw:")) {
            return File(docId.removePrefix("raw:"))
        }
        if (docId == "downloads") {
            return Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS)
        }

        val parts = docId.split(":", limit = 2)
        val volume = parts[0]
        val rel = parts.getOrNull(1)?.trim('/') ?: ""

        fun joinRel(base: File, sub: String): File =
            if (sub.isEmpty()) base else File(base, sub)

        return when {
            volume.equals("primary", ignoreCase = true) -> {
                joinRel(primarySharedRoot(), rel)
            }
            volume.equals("home", ignoreCase = true) -> {
                val docs = Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOCUMENTS)
                joinRel(docs, rel)
            }
            else -> {
                // Removable SD card / USB OTG volume (e.g. "1A2B-3C4D:MyFolder")
                val candidates = mutableListOf(File("/storage/$volume"))
                ctx.getExternalFilesDirs(null).filterNotNull().forEach { appDir ->
                    val path = appDir.absolutePath
                    val markerIdx = path.indexOf("/Android/")
                    if (markerIdx > 0) {
                        val volRoot = File(path.substring(0, markerIdx))
                        if (volRoot.name.equals(volume, ignoreCase = true)) {
                            candidates.add(0, volRoot)
                        }
                    }
                }
                val matchedRoot = candidates.firstOrNull { it.exists() } ?: File("/storage/$volume")
                joinRel(matchedRoot, rel)
            }
        }
    }
}
