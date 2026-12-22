package com.sinhsac.p2psync

import android.Manifest
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.text.Editable
import android.text.TextWatcher
import android.view.LayoutInflater
import android.view.View
import android.widget.TextView
import android.widget.Toast
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AlertDialog
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.lifecycle.lifecycleScope
import com.sinhsac.p2psync.databinding.ActivityMainBinding
import com.sinhsac.p2psync.databinding.DialogFolderSetupBinding
import com.sinhsac.p2psync.native.AppStatus
import com.sinhsac.p2psync.native.DaemonState
import com.sinhsac.p2psync.native.P2pSyncNative
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.File

class MainActivity : AppCompatActivity() {

    private lateinit var binding: ActivityMainBinding

    private var activePickerDialog: FolderPickerDialog? = null
    private var onStoragePermChangedCallback: (() -> Unit)? = null
    private var onSystemFolderPickedCallback: ((File) -> Unit)? = null

    private val notifPermLauncher =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) { _ -> }

    private val legacyStoragePermLauncher =
        registerForActivityResult(ActivityResultContracts.RequestMultiplePermissions()) {
            handleStoragePermissionUpdated()
        }

    private val systemTreePickerLauncher =
        registerForActivityResult(ActivityResultContracts.OpenDocumentTree()) { uri: Uri? ->
            if (uri == null) return@registerForActivityResult
            runCatching {
                val flags = Intent.FLAG_GRANT_READ_URI_PERMISSION or
                    Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                contentResolver.takePersistableUriPermission(uri, flags)
            }
            val resolved = StoragePaths.resolveTreeUriToFile(this, uri)
            if (resolved != null) {
                onSystemFolderPickedCallback?.invoke(resolved)
            } else {
                toast("Selected provider is not a local folder — please use 'Choose / New…'")
            }
        }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        binding = ActivityMainBinding.inflate(layoutInflater)
        setContentView(binding.root)

        renderVersionHeader()
        setupControls()
        requestNotificationPermIfNeeded()
        observeDaemonState()
        refreshStatus()
    }

    override fun onResume() {
        super.onResume()
        handleStoragePermissionUpdated()
        refreshStatus()
    }

    private fun renderVersionHeader() {
        val ver = runCatching {
            packageManager.getPackageInfo(packageName, 0).versionName
        }.getOrNull()
        if (!ver.isNullOrBlank()) {
            binding.tvSubtitle.text = "v$ver · Encrypted P2P Folder Sync"
        }
    }

    private fun handleStoragePermissionUpdated() {
        updateStoragePermissionButton()
        activePickerDialog?.onPermissionStateChanged()
        onStoragePermChangedCallback?.invoke()
    }

    private fun requestFullStoragePermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            runCatching {
                startActivity(StoragePaths.buildAllFilesAccessIntent(this))
            }.onFailure {
                startActivity(Intent(android.provider.Settings.ACTION_MANAGE_ALL_FILES_ACCESS_PERMISSION))
            }
        } else {
            legacyStoragePermLauncher.launch(
                arrayOf(
                    Manifest.permission.READ_EXTERNAL_STORAGE,
                    Manifest.permission.WRITE_EXTERNAL_STORAGE,
                ),
            )
        }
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

        binding.btnAddFolder.setOnClickListener { showFolderSetupDialog(isJoin = false) }
        binding.btnJoinFolder.setOnClickListener { showFolderSetupDialog(isJoin = true) }
        binding.btnViewPeers.setOnClickListener { showPeersDialog() }
        binding.btnViewConflicts.setOnClickListener { showConflictsDialog() }

        binding.btnStoragePerm.setOnClickListener {
            requestFullStoragePermission()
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
                runCatching {
                    P2pSyncNative.getStatus(
                        Prefs.dataDir(this@MainActivity),
                        Prefs.deviceName(this@MainActivity),
                    )
                }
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
        val ver = runCatching {
            packageManager.getPackageInfo(packageName, 0).versionName
        }.getOrNull().orEmpty()
        binding.tvDeviceInfo.text = buildString {
            if (ver.isNotBlank()) {
                appendLine("App Version: v$ver")
            }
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
                copyFolderIdToClipboard(f.folderId)
            }
            card.findViewById<View>(R.id.btnShareFolderId).setOnClickListener {
                shareFolderId(f.folderName, f.folderId)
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

    private fun copyFolderIdToClipboard(folderId: String) {
        val cm = getSystemService(ClipboardManager::class.java)
        cm?.setPrimaryClip(ClipData.newPlainText("Folder ID", folderId))
        toast("Copied Folder ID: $folderId")
    }

    private fun shareFolderId(folderName: String, folderId: String) {
        val shareText = buildString {
            appendLine("P2PSync Shared Folder: $folderName")
            appendLine("Folder ID: $folderId")
            append("Join command (PC): p2psync folder join $folderId $folderName ./$folderName")
        }
        val sendIntent = Intent(Intent.ACTION_SEND).apply {
            type = "text/plain"
            putExtra(Intent.EXTRA_SUBJECT, "P2PSync Folder ID ($folderName)")
            putExtra(Intent.EXTRA_TEXT, shareText)
        }
        startActivity(Intent.createChooser(sendIntent, "Share Folder ID"))
    }

    private fun showCreatedFolderIdDialog(folderName: String, folderId: String, localPath: String) {
        copyFolderIdToClipboard(folderId)
        AlertDialog.Builder(this)
            .setTitle("Folder Created")
            .setMessage(
                "Folder: $folderName\n" +
                    "Path: $localPath\n\n" +
                    "Shared Folder ID (copied to clipboard):\n$folderId",
            )
            .setPositiveButton("Share ID") { _, _ ->
                shareFolderId(folderName, folderId)
            }
            .setNeutralButton("Copy Again") { _, _ ->
                copyFolderIdToClipboard(folderId)
            }
            .setNegativeButton("Done", null)
            .show()
    }

    private fun showFolderSetupDialog(isJoin: Boolean) {
        val dbinding = DialogFolderSetupBinding.inflate(layoutInflater)
        val defaultSubName = if (isJoin) "shared" else "docs"
        var selectedDir = File(StoragePaths.defaultBaseSyncDir(this), defaultSubName)
        var explicitlyPickedFolder = false
        var suppressWatchers = false

        fun syncSelectedDirUi(autoUpdateLabel: Boolean) {
            suppressWatchers = true
            val displayFolder = selectedDir.name.ifEmpty { selectedDir.absolutePath }
            dbinding.tvChosenFolderName.text = "📁  $displayFolder"
            dbinding.tvChosenFolderPath.text = selectedDir.absolutePath
            dbinding.etManualPath.setText(selectedDir.absolutePath)

            if (autoUpdateLabel) {
                val curLabel = dbinding.etFolderLabel.text?.toString()?.trim().orEmpty()
                if (curLabel.isEmpty() || curLabel == defaultSubName) {
                    val suggested = selectedDir.name.ifEmpty { defaultSubName }
                    dbinding.etFolderLabel.setText(suggested)
                }
            }
            suppressWatchers = false
        }

        fun refreshPermissionBanner() {
            val hasFull = StoragePaths.hasFullStorageAccess(this)
            dbinding.cardStorageNotice.visibility = if (hasFull) View.GONE else View.VISIBLE
            if (!explicitlyPickedFolder) {
                val typedName = dbinding.etFolderLabel.text?.toString()?.trim()
                    ?.takeIf { it.isNotEmpty() && !it.contains('/') && !it.contains('\\') }
                    ?: defaultSubName
                selectedDir = File(StoragePaths.defaultBaseSyncDir(this), typedName)
                syncSelectedDirUi(autoUpdateLabel = false)
            }
        }

        fun applyPickedDirectory(dir: File) {
            explicitlyPickedFolder = true
            selectedDir = dir
            syncSelectedDirUi(autoUpdateLabel = true)
        }

        if (isJoin) {
            dbinding.rowJoinFolderId.visibility = View.VISIBLE
            dbinding.btnPasteFolderId.setOnClickListener {
                val cm = getSystemService(ClipboardManager::class.java)
                val clipText = cm?.primaryClip
                    ?.takeIf { it.itemCount > 0 }
                    ?.getItemAt(0)
                    ?.coerceToText(this)
                    ?.toString()
                    ?.trim()
                    .orEmpty()
                if (clipText.isEmpty()) {
                    toast("Clipboard is empty")
                } else {
                    val uuidRegex = Regex("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
                    val extracted = uuidRegex.find(clipText)?.value ?: clipText
                    dbinding.etFolderId.setText(extracted)
                }
            }
        }

        dbinding.etFolderLabel.setText(defaultSubName)
        syncSelectedDirUi(autoUpdateLabel = false)
        refreshPermissionBanner()

        dbinding.btnGrantStorageSetup.setOnClickListener {
            requestFullStoragePermission()
        }

        dbinding.etFolderLabel.addTextChangedListener(object : TextWatcher {
            override fun beforeTextChanged(s: CharSequence?, start: Int, count: Int, after: Int) {}
            override fun onTextChanged(s: CharSequence?, start: Int, before: Int, count: Int) {}
            override fun afterTextChanged(s: Editable?) {
                if (suppressWatchers || explicitlyPickedFolder) return
                val clean = s?.toString()?.trim()
                    ?.replace('/', '_')
                    ?.replace('\\', '_')
                    ?.ifEmpty { defaultSubName }
                    ?: defaultSubName
                selectedDir = File(StoragePaths.defaultBaseSyncDir(this@MainActivity), clean)
                syncSelectedDirUi(autoUpdateLabel = false)
            }
        })

        dbinding.btnToggleManualPath.setOnClickListener {
            val showing = dbinding.tilManualPath.visibility == View.VISIBLE
            dbinding.tilManualPath.visibility = if (showing) View.GONE else View.VISIBLE
        }

        dbinding.etManualPath.addTextChangedListener(object : TextWatcher {
            override fun beforeTextChanged(s: CharSequence?, start: Int, count: Int, after: Int) {}
            override fun onTextChanged(s: CharSequence?, start: Int, before: Int, count: Int) {}
            override fun afterTextChanged(s: Editable?) {
                if (suppressWatchers) return
                val raw = s?.toString()?.trim().orEmpty()
                if (raw.isNotEmpty()) {
                    explicitlyPickedFolder = true
                    selectedDir = File(raw)
                    dbinding.tvChosenFolderName.text = "📁  ${selectedDir.name.ifEmpty { raw }}"
                    dbinding.tvChosenFolderPath.text = selectedDir.absolutePath
                }
            }
        })

        onSystemFolderPickedCallback = { picked ->
            applyPickedDirectory(picked)
        }
        onStoragePermChangedCallback = {
            refreshPermissionBanner()
        }

        dbinding.btnOpenVisualPicker.setOnClickListener {
            val picker = FolderPickerDialog(
                context = this,
                initialSelection = selectedDir,
                onRequestStoragePermission = { requestFullStoragePermission() },
                onOpenSystemPicker = { systemTreePickerLauncher.launch(null) },
                onFolderSelected = { chosen -> applyPickedDirectory(chosen) },
            )
            activePickerDialog = picker
            picker.show()
        }

        dbinding.btnOpenSystemPicker.setOnClickListener {
            systemTreePickerLauncher.launch(null)
        }

        val dlg = AlertDialog.Builder(this)
            .setTitle(if (isJoin) "Join Shared Folder" else "Create Shared Folder")
            .setView(dbinding.root)
            .setPositiveButton(if (isJoin) "Join" else "Create", null)
            .setNegativeButton("Cancel", null)
            .create()

        dlg.setOnDismissListener {
            activePickerDialog?.dismiss()
            activePickerDialog = null
            onStoragePermChangedCallback = null
            onSystemFolderPickedCallback = null
        }

        dlg.show()

        dlg.getButton(AlertDialog.BUTTON_POSITIVE).setOnClickListener {
            val fid = dbinding.etFolderId.text?.toString()?.trim().orEmpty()
            if (isJoin && fid.isEmpty()) {
                dbinding.etFolderId.error = "Paste or enter the Shared Folder ID"
                toast("Shared Folder ID is required")
                return@setOnClickListener
            }

            val pathStr = selectedDir.absolutePath.trim()
            if (pathStr.isEmpty()) {
                toast("Please select a folder first")
                return@setOnClickListener
            }

            val targetFile = File(pathStr)
            if (!StoragePaths.isAppSandboxPath(this, targetFile) &&
                !StoragePaths.hasFullStorageAccess(this)
            ) {
                toast("Please grant All-Files Storage Access first to sync '${targetFile.name}'")
                requestFullStoragePermission()
                return@setOnClickListener
            }

            val label = dbinding.etFolderLabel.text?.toString()?.trim()
                ?.ifEmpty { targetFile.name.ifEmpty { defaultSubName } }
                ?: defaultSubName

            dlg.dismiss()

            if (isJoin) {
                runBg("Joining '$label'...") {
                    targetFile.mkdirs()
                    val joinedId = P2pSyncNative.joinFolder(
                        Prefs.dataDir(this),
                        Prefs.deviceName(this),
                        fid,
                        label,
                        targetFile.absolutePath,
                    )
                    "Joined '$label' ($joinedId)"
                }
            } else {
                toast("Creating '$label'...")
                lifecycleScope.launch {
                    val res = withContext(Dispatchers.IO) {
                        runCatching {
                            targetFile.mkdirs()
                            P2pSyncNative.addFolder(
                                Prefs.dataDir(this@MainActivity),
                                Prefs.deviceName(this@MainActivity),
                                label,
                                targetFile.absolutePath,
                            )
                        }
                    }
                    res.onSuccess { createdId ->
                        refreshStatus()
                        showCreatedFolderIdDialog(label, createdId, targetFile.absolutePath)
                    }.onFailure { err ->
                        toast("Error: ${err.message}")
                    }
                }
            }
        }
    }

    private fun showPeersDialog() {
        lifecycleScope.launch {
            val res = withContext(Dispatchers.IO) {
                runCatching {
                    P2pSyncNative.listPeers(
                        Prefs.dataDir(this@MainActivity),
                        Prefs.deviceName(this@MainActivity),
                    )
                }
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
                runCatching {
                    P2pSyncNative.listConflicts(
                        Prefs.dataDir(this@MainActivity),
                        Prefs.deviceName(this@MainActivity),
                    )
                }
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
        if (!StoragePaths.hasFullStorageAccess(this)) {
            binding.btnStoragePerm.visibility = View.VISIBLE
        } else {
            binding.btnStoragePerm.visibility = View.GONE
        }
    }

    private fun toast(msg: String) {
        Toast.makeText(this, msg, Toast.LENGTH_SHORT).show()
    }
}
