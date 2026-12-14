package com.sinhsac.p2psync.native

import org.json.JSONArray
import org.json.JSONObject

data class FolderItem(
    val folderId: String,
    val folderName: String,
    val localPath: String,
    val fileCount: Long,
    val enabled: Boolean,
)

data class AppStatus(
    val deviceId: String,
    val deviceName: String,
    val peerId: String,
    val servers: List<String>,
    val autoTrust: Boolean,
    val trustedPeers: Int,
    val openConflicts: Int,
    val folders: List<FolderItem>,
)

data class DaemonState(
    val running: Boolean = false,
    val phase: String = "Stopped",
    val connectedPeers: Int = 0,
    val folderCount: Int = 0,
    val openConflicts: Int = 0,
    val lastSyncSummary: String? = null,
    val lastError: String? = null,
)

data class PeerItem(
    val deviceId: String,
    val deviceName: String,
    val peerId: String,
    val trusted: Boolean,
)

data class ConflictItem(
    val conflictId: String,
    val folderId: String,
    val relativePath: String,
    val status: String,
)

object P2pSyncNative {
    init {
        System.loadLibrary("p2psync_android")
    }

    @JvmStatic
    external fun nativeStatus(dataDir: String, deviceName: String): String

    @JvmStatic
    external fun nativeSetServer(dataDir: String, server: String): String

    @JvmStatic
    external fun nativeClearServer(dataDir: String): String

    @JvmStatic
    external fun nativeTestServer(dataDir: String, deviceName: String, server: String): String

    @JvmStatic
    external fun nativeAddFolder(dataDir: String, deviceName: String, name: String, path: String): String

    @JvmStatic
    external fun nativeJoinFolder(
        dataDir: String,
        deviceName: String,
        folderId: String,
        name: String,
        path: String,
    ): String

    @JvmStatic
    external fun nativeRemoveFolder(dataDir: String, deviceName: String, folderId: String): String

    @JvmStatic
    external fun nativeScanFolder(dataDir: String, deviceName: String, folderId: String): String

    @JvmStatic
    external fun nativeSyncNow(dataDir: String, deviceName: String, autoTrust: Boolean): String

    @JvmStatic
    external fun nativeListConflicts(dataDir: String, deviceName: String): String

    @JvmStatic
    external fun nativeResolveConflict(dataDir: String, deviceName: String, conflictId: String): String

    @JvmStatic
    external fun nativeListPeers(dataDir: String, deviceName: String): String

    @JvmStatic
    external fun nativeSetPeerTrusted(
        dataDir: String,
        deviceName: String,
        targetDeviceId: String,
        trusted: Boolean,
    ): String

    @JvmStatic
    external fun nativeStartDaemon(
        dataDir: String,
        deviceName: String,
        intervalSecs: Int,
        autoTrust: Boolean,
        enableMdns: Boolean,
    ): String

    @JvmStatic
    external fun nativeTriggerDaemonSync(): String

    @JvmStatic
    external fun nativeDaemonState(): String

    @JvmStatic
    external fun nativeStopDaemon(): String

    private fun unwrapObject(raw: String): JSONObject {
        val root = JSONObject(raw)
        if (!root.optBoolean("ok", false)) {
            throw IllegalStateException(root.optString("error", "Unknown P2PSync native error"))
        }
        return root.optJSONObject("data") ?: JSONObject()
    }

    private fun unwrapArray(raw: String): JSONArray {
        val root = JSONObject(raw)
        if (!root.optBoolean("ok", false)) {
            throw IllegalStateException(root.optString("error", "Unknown P2PSync native error"))
        }
        return root.optJSONArray("data") ?: JSONArray()
    }

    fun getStatus(dataDir: String, deviceName: String): AppStatus {
        val data = unwrapObject(nativeStatus(dataDir, deviceName))
        val serversArr = data.optJSONArray("servers") ?: JSONArray()
        val servers = (0 until serversArr.length()).map { serversArr.getString(it) }
        val foldersArr = data.optJSONArray("folders") ?: JSONArray()
        val folders = (0 until foldersArr.length()).map { idx ->
            val f = foldersArr.getJSONObject(idx)
            FolderItem(
                folderId = f.getString("folderId"),
                folderName = f.getString("folderName"),
                localPath = f.getString("localPath"),
                fileCount = f.optLong("fileCount", 0L),
                enabled = f.optBoolean("enabled", true),
            )
        }
        return AppStatus(
            deviceId = data.getString("deviceId"),
            deviceName = data.getString("deviceName"),
            peerId = data.optString("peerId", ""),
            servers = servers,
            autoTrust = data.optBoolean("autoTrust", false),
            trustedPeers = data.optInt("trustedPeers", 0),
            openConflicts = data.optInt("openConflicts", 0),
            folders = folders,
        )
    }

    fun setServer(dataDir: String, server: String): String {
        val data = unwrapObject(nativeSetServer(dataDir, server))
        return data.optString("server", server)
    }

    fun clearServer(dataDir: String) {
        unwrapObject(nativeClearServer(dataDir))
    }

    fun testServer(dataDir: String, deviceName: String, server: String): String {
        val data = unwrapObject(nativeTestServer(dataDir, deviceName, server))
        return "v${data.optString("version")} · ${data.optInt("onlinePeers")} peers online"
    }

    fun addFolder(dataDir: String, deviceName: String, name: String, path: String): String {
        val data = unwrapObject(nativeAddFolder(dataDir, deviceName, name, path))
        return data.getString("folderId")
    }

    fun joinFolder(
        dataDir: String,
        deviceName: String,
        folderId: String,
        name: String,
        path: String,
    ): String {
        val data = unwrapObject(nativeJoinFolder(dataDir, deviceName, folderId, name, path))
        return data.getString("folderId")
    }

    fun removeFolder(dataDir: String, deviceName: String, folderId: String) {
        unwrapObject(nativeRemoveFolder(dataDir, deviceName, folderId))
    }

    fun scanFolder(dataDir: String, deviceName: String, folderId: String): Long {
        val data = unwrapObject(nativeScanFolder(dataDir, deviceName, folderId))
        return data.optLong("files", 0L)
    }

    fun syncNow(dataDir: String, deviceName: String, autoTrust: Boolean): String {
        val data = unwrapObject(nativeSyncNow(dataDir, deviceName, autoTrust))
        return "Peers: ${data.optInt("peersSynced")} · ↓${data.optInt("filesPulled")} ↑${data.optInt("filesPushed")}"
    }

    fun listPeers(dataDir: String, deviceName: String): List<PeerItem> {
        val arr = unwrapArray(nativeListPeers(dataDir, deviceName))
        return (0 until arr.length()).map { idx ->
            val p = arr.getJSONObject(idx)
            PeerItem(
                deviceId = p.getString("deviceId"),
                deviceName = p.getString("deviceName"),
                peerId = p.optString("peerId", ""),
                trusted = p.optBoolean("trusted", false),
            )
        }
    }

    fun setPeerTrusted(dataDir: String, deviceName: String, targetId: String, trusted: Boolean) {
        unwrapObject(nativeSetPeerTrusted(dataDir, deviceName, targetId, trusted))
    }

    fun listConflicts(dataDir: String, deviceName: String): List<ConflictItem> {
        val arr = unwrapArray(nativeListConflicts(dataDir, deviceName))
        return (0 until arr.length()).map { idx ->
            val c = arr.getJSONObject(idx)
            ConflictItem(
                conflictId = c.getString("conflictId"),
                folderId = c.getString("folderId"),
                relativePath = c.getString("relativePath"),
                status = c.getString("status"),
            )
        }
    }

    fun resolveConflict(dataDir: String, deviceName: String, conflictId: String) {
        unwrapObject(nativeResolveConflict(dataDir, deviceName, conflictId))
    }

    fun parseDaemonState(raw: String): DaemonState {
        val data = unwrapObject(raw)
        val summary = if (data.isNull("lastSyncSummary")) null else data.optString("lastSyncSummary")
        val error = if (data.isNull("lastError")) null else data.optString("lastError")
        return DaemonState(
            running = data.optBoolean("running", false),
            phase = data.optString("phase", "Stopped"),
            connectedPeers = data.optInt("connectedPeers", 0),
            folderCount = data.optInt("folderCount", 0),
            openConflicts = data.optInt("openConflicts", 0),
            lastSyncSummary = summary,
            lastError = error,
        )
    }

    fun startDaemon(
        dataDir: String,
        deviceName: String,
        intervalSecs: Int,
        autoTrust: Boolean,
        enableMdns: Boolean,
    ): DaemonState = parseDaemonState(
        nativeStartDaemon(dataDir, deviceName, intervalSecs, autoTrust, enableMdns),
    )

    fun getDaemonState(): DaemonState = parseDaemonState(nativeDaemonState())

    fun triggerDaemonSync() {
        unwrapObject(nativeTriggerDaemonSync())
    }

    fun stopDaemon(): DaemonState = parseDaemonState(nativeStopDaemon())
}
