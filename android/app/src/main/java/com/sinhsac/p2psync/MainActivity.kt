package com.sinhsac.p2psync

import android.Manifest
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.Environment
import android.provider.Settings
import android.view.LayoutInflater
import android.view.View
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.TextView
import android.widget.Toast
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AlertDialog
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.lifecycle.lifecycleScope
import com.sinhsac.p2psync.databinding.ActivityMainBinding
import com.sinhsac.p2psync.native.AppStatus
import com.sinhsac.p2psync.native.DaemonState
import com.sinhsac.p2psync.native.P2pSyncNative
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.File

class MainActivity : AppCompatActivity() {

    private lateinit var binding: ActivityMainBinding

    private val notifPermLauncher =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) { _ -> }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        binding = ActivityMainBinding.inflate(layoutInflater)
        setContentView(binding.root)

        setupControls()
        requestNotificationPermIfNeeded()
        observeDaemonState()
        refreshStatus()
    }

    override fun onResume() {
        super.onResume()
        updateStoragePermissionButton()
        refreshStatus()
    }

    private fun setupControls() {
        binding.swBootAutostart.isChecked = Prefs.isBootAutostartEnabled(this)
        binding.swAutoTrust.isChecked = Prefs.isAutoTrust(this)
        binding.swMdns.isChecked = Prefs.isMdnsEnabled(this)

        binding.swBootAutostart.setOnCheckedChangeListener { _, isChecked ->
            Prefs.setBootAutostartEnabled(this, isChecked)
            toast(if (isChecked) "Will auto-start on boot" else "Boot auto-start disabled")
        }

        binding.swAutoTrust.setOnCheckedChangeListener { _, isChecked ->
            Prefs.setAutoTrust(this, isChecked)
        }

        binding.swMdns.setOnCheckedChangeListener { _, isChecked ->
            Prefs.setMdnsEnabled(this, isChecked)
        }

        binding.btnToggleService.setOnClickListener {
            val running = SyncForegroundService.daemonState.value.running
            if (running) {
                SyncForegroundService.stop(this)
            } else {
                SyncForegroundService.start(this)
            }
        }

        binding.btnSyncNow.setOnClickListener {
            if (SyncForegroundService.daemonState.value.running) {
                startService(
                    Intent(this, SyncForegroundService::class.java).apply {
                        action = SyncForegroundService.ACTION_SYNC_NOW
                    },
                )
                toast("Triggered background sync")
            } else {
                runBg("Syncing...") {
                    P2pSyncNative.syncNow(
                        Prefs.dataDir(this),
                        Prefs.deviceName(this),
                        Prefs.isAutoTrust(this),
                    )
                }
            }
        }

        binding.btnSaveServer.setOnClickListener {
            val srv = binding.etServer.text?.toString()?.trim().orEmpty()
            runBg("Updating server...") {
                if (srv.isEmpty()) {
                    P2pSyncNative.clearServer(Prefs.dataDir(this))
                    "Reverted to built-in default WAN server"
                } else {
                    val saved = P2pSyncNative.setServer(Prefs.dataDir(this), srv)
                    "Saved WAN server: $saved"
                }
            }
        }

        binding.btnTestServer.setOnClickListener {
            val srv = binding.etServer.text?.toString()?.trim().orEmpty()
            runBg("Testing WAN server...") {
                P2pSyncNative.testServer(Prefs.dataDir(this), Prefs.deviceName(this), srv)
            }
        }

        binding.btnAddFolder.setOnClickListener { showAddFolderDialog() }
        binding.btnJoinFolder.setOnClickListener { showJoinFolderDialog() }
        binding.btnViewPeers.setOnClickListener { showPeersDialog() }
        binding.btnViewConflicts.setOnClickListener { showConflictsDialog() }

        binding.btnStoragePerm.setOnClickListener {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                val intent = Intent(Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION).apply {
                    data = Uri.parse("package:$packageName")
                }
                startActivity(intent)
            }
        }
    }

    private fun observeDaemonState() {
        lifecycleScope.launch {
            SyncForegroundService.daemonState.collect { st ->
                renderDaemonState(st)
            }
        }
    }

    private fun renderDaemonState(st: DaemonState) {
        binding.tvDaemonBadge.text = st.phase
        val colorRes = when (st.phase) {
            "Idle" -> R.color.brand_primary
            "Syncing" -> R.color.brand_accent
            "Error" -> R.color.brand_error
            else -> R.color.brand_dark
        }
        binding.tvDaemonBadge.setBackgroundColor(ContextCompat.getColor(this, colorRes))
        binding.btnToggleService.text = if (st.running) "Stop Service" else "Start Service"

        val summary = st.lastSyncSummary ?: "idle"
        val errPart = st.lastError?.let { "\nLast error: $it" } ?: ""
        binding.tvSyncStatusLine.text =
            "Service: ${st.phase} · ${st.connectedPeers} peers · ${st.folderCount} folders · $summary$errPart"
    }

    private fun refreshStatus() {
        lifecycleScope.launch {
            val result = withContext(Dispatchers.IO) {
                runCatching { P2pSyncNative.getStatus(Prefs.dataDir(this@MainActivity), Prefs.deviceName(this@MainActivity)) }
            }
            result.onSuccess { st ->
                renderAppStatus(st)
            }.onFailure { err ->
                binding.tvDeviceInfo.text = "Error initializing P2PSync: ${err.message}"
            }
        }
    }

    private fun renderAppStatus(st: AppStatus) {
        val srv = st.servers.joinToString(", ").ifEmpty { "LAN / direct only" }
        binding.tvDeviceInfo.text = buildString {
            appendLine("Device: ${st.deviceName}")
            appendLine("Device ID: ${st.deviceId}")
            appendLine("Peer ID: ${st.peerId}")
            append("WAN Server: $srv")
        }
        if (binding.etServer.text.isNullOrBlank() && st.servers.isNotEmpty()) {
            binding.etServer.setText(st.servers.first())
        }
        binding.tvConflictsSummary.text =
            "Open conflicts: ${st.openConflicts} · Trusted peers: ${st.trustedPeers}"

        binding.foldersContainer.removeAllViews()
        if (st.folders.isEmpty()) {
            val empty = TextView(this).apply {
                text = "No folders configured yet. Tap + New or Join ID."
                setTextColor(ContextCompat.getColor(this@MainActivity, R.color.text_secondary))
                setPadding(4, 8, 4, 8)
            }
            binding.foldersContainer.addView(empty)
            return
        }

        val inflater = LayoutInflater.from(this)
        for (f in st.folders) {
            val card = inflater.inflate(R.layout.item_folder, binding.foldersContainer, false)
            card.findViewById<TextView>(R.id.tvFolderTitle).text =
                "${f.folderName} (${f.fileCount} files)"
            card.findViewById<TextView>(R.id.tvFolderId).text = "ID: ${f.folderId}"
            card.findViewById<TextView>(R.id.tvFolderPath).text = f.localPath

            card.findViewById<View>(R.id.btnCopyFolderId).setOnClickListener {
                val cm = getSystemService(ClipboardManager::class.java)
                cm?.setPrimaryClip(ClipData.newPlainText("Folder ID", f.folderId))
                toast("Copied Folder ID")
            }
            card.findViewById<View>(R.id.btnScanFolder).setOnClickListener {
                runBg("Scanning ${f.folderName}...") {
                    val count = P2pSyncNative.scanFolder(
                        Prefs.dataDir(this),
                        Prefs.deviceName(this),
                        f.folderId,
                    )
                    "Scanned ${f.folderName}: $count active file(s)"
                }
            }
            card.findViewById<View>(R.id.btnRemoveFolder).setOnClickListener {
                runBg("Removing ${f.folderName}...") {
                    P2pSyncNative.removeFolder(
                        Prefs.dataDir(this),
                        Prefs.deviceName(this),
                        f.folderId,
                    )
                    "Removed ${f.folderName} from P2PSync"
                }
            }
            binding.foldersContainer.addView(card)
        }
    }

    private fun showAddFolderDialog() {
        val layout = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(48, 24, 48, 0)
        }
        val etName = EditText(this).apply { hint = "Folder name (e.g. docs)" }
        val defaultPath = File(Prefs.defaultSyncRoot(this), "docs").absolutePath
        val etPath = EditText(this).apply {
            hint = "Local path"
            setText(defaultPath)
        }
        layout.addView(etName)
        layout.addView(etPath)

        AlertDialog.Builder(this)
            .setTitle("Create Shared Folder")
            .setView(layout)
            .setPositiveButton("Create") { _, _ ->
                val name = etName.text.toString().trim().ifEmpty { "shared" }
                val path = etPath.text.toString().trim()
                runBg("Creating folder...") {
                    val id = P2pSyncNative.addFolder(
                        Prefs.dataDir(this),
                        Prefs.deviceName(this),
                        name,
                        path,
                    )
                    "Created '$name' ($id)"
                }
            }
            .setNegativeButton("Cancel", null)
            .show()
    }

    private fun showJoinFolderDialog() {
        val layout = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(48, 24, 48, 0)
        }
        val etId = EditText(this).apply { hint = "Shared Folder ID (UUID)" }
        val etName = EditText(this).apply { hint = "Local folder name (e.g. docs)" }
        val defaultPath = File(Prefs.defaultSyncRoot(this), "shared").absolutePath
        val etPath = EditText(this).apply {
            hint = "Local path"
            setText(defaultPath)
        }
        layout.addView(etId)
        layout.addView(etName)
        layout.addView(etPath)

        AlertDialog.Builder(this)
            .setTitle("Join Shared Folder")
            .setView(layout)
            .setPositiveButton("Join") { _, _ ->
                val fid = etId.text.toString().trim()
                val name = etName.text.toString().trim().ifEmpty { "shared" }
                val path = etPath.text.toString().trim()
                runBg("Joining folder...") {
                    val joinedId = P2pSyncNative.joinFolder(
                        Prefs.dataDir(this),
                        Prefs.deviceName(this),
                        fid,
                        name,
                        path,
                    )
                    "Joined folder $joinedId"
                }
            }
            .setNegativeButton("Cancel", null)
            .show()
    }

    private fun showPeersDialog() {
        lifecycleScope.launch {
            val res = withContext(Dispatchers.IO) {
                runCatching { P2pSyncNative.listPeers(Prefs.dataDir(this@MainActivity), Prefs.deviceName(this@MainActivity)) }
            }
            res.onSuccess { peers ->
                if (peers.isEmpty()) {
                    toast("No peers discovered yet")
                    return@onSuccess
                }
                val labels = peers.map {
                    "${it.deviceName} (${if (it.trusted) "trusted" else "untrusted"})\n${it.deviceId}"
                }.toTypedArray()
                AlertDialog.Builder(this@MainActivity)
                    .setTitle("Tap a peer to toggle trust")
                    .setItems(labels) { _, idx ->
                        val p = peers[idx]
                        runBg("Updating peer trust...") {
                            P2pSyncNative.setPeerTrusted(
                                Prefs.dataDir(this@MainActivity),
                                Prefs.deviceName(this@MainActivity),
                                p.deviceId,
                                !p.trusted,
                            )
                            "${p.deviceName}: trusted=${!p.trusted}"
                        }
                    }
                    .setNegativeButton("Close", null)
                    .show()
            }.onFailure { toast("Failed to list peers: ${it.message}") }
        }
    }

    private fun showConflictsDialog() {
        lifecycleScope.launch {
            val res = withContext(Dispatchers.IO) {
                runCatching { P2pSyncNative.listConflicts(Prefs.dataDir(this@MainActivity), Prefs.deviceName(this@MainActivity)) }
            }
            res.onSuccess { conflicts ->
                val open = conflicts.filter { it.status == "open" }
                if (open.isEmpty()) {
                    toast("No open conflicts")
                    return@onSuccess
                }
                val labels = open.map { "${it.relativePath}\n(${it.conflictId})" }.toTypedArray()
                AlertDialog.Builder(this@MainActivity)
                    .setTitle("Tap conflict to mark resolved")
                    .setItems(labels) { _, idx ->
                        val c = open[idx]
                        runBg("Resolving conflict...") {
                            P2pSyncNative.resolveConflict(
                                Prefs.dataDir(this@MainActivity),
                                Prefs.deviceName(this@MainActivity),
                                c.conflictId,
                            )
                            "Resolved ${c.relativePath}"
                        }
                    }
                    .setNegativeButton("Close", null)
                    .show()
            }.onFailure { toast("Failed to list conflicts: ${it.message}") }
        }
    }

    private fun runBg(loadingMsg: String, block: () -> String) {
        toast(loadingMsg)
        lifecycleScope.launch {
            val res = withContext(Dispatchers.IO) { runCatching(block) }
            res.onSuccess { msg ->
                toast(msg)
                refreshStatus()
            }.onFailure { err ->
                toast("Error: ${err.message}")
            }
        }
    }

    private fun requestNotificationPermIfNeeded() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val granted = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.POST_NOTIFICATIONS,
            ) == PackageManager.PERMISSION_GRANTED
            if (!granted) {
                notifPermLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }
    }

    private fun updateStoragePermissionButton() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R && !Environment.isExternalStorageManager()) {
            binding.btnStoragePerm.visibility = View.VISIBLE
        } else {
            binding.btnStoragePerm.visibility = View.GONE
        }
    }

    private fun toast(msg: String) {
        Toast.makeText(this, msg, Toast.LENGTH_SHORT).show()
    }
}
