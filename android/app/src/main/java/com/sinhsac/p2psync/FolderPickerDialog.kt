package com.sinhsac.p2psync

import android.content.Context
import android.text.InputType
import android.view.Gravity
import android.view.LayoutInflater
import android.view.View
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.Toast
import androidx.appcompat.app.AlertDialog
import androidx.core.content.ContextCompat
import com.google.android.material.button.MaterialButton
import com.sinhsac.p2psync.databinding.DialogFolderPickerBinding
import java.io.File

/**
 * In-app visual Folder Browser & New-Folder Creator dialog.
 *
 * Lets the user browse storage folders, jump via quick-access chips
 * (`Internal`, `Documents`, `Download`, `DCIM`, `Pictures`, `App Sandbox`),
 * create a brand-new subfolder on the spot, or switch to Android's native
 * SAF `OpenDocumentTree` system picker.
 */
class FolderPickerDialog(
    private val context: Context,
    initialSelection: File?,
    private val onRequestStoragePermission: () -> Unit,
    private val onOpenSystemPicker: () -> Unit,
    private val onFolderSelected: (File) -> Unit,
) {
    private val binding = DialogFolderPickerBinding.inflate(LayoutInflater.from(context))
    private var currentDir: File = StoragePaths.initialBrowserDir(context, initialSelection)
    private var dialog: AlertDialog? = null

    fun show() {
        setupActions()
        refreshView()

        val dlg = AlertDialog.Builder(context)
            .setTitle("Select or Create Folder")
            .setView(binding.root)
            .setPositiveButton("Select This Folder") { _, _ ->
                onFolderSelected(currentDir)
            }
            .setNegativeButton("Cancel", null)
            .create()
        dialog = dlg
        dlg.show()
        updatePositiveButtonLabel()
    }

    fun onPermissionStateChanged() {
        if (dialog?.isShowing == true) {
            if (StoragePaths.hasFullStorageAccess(context) &&
                StoragePaths.isAppSandboxPath(context, currentDir) &&
                StoragePaths.primarySharedRoot().canRead()
            ) {
                currentDir = StoragePaths.primarySharedRoot()
            }
            refreshView()
        }
    }

    fun dismiss() {
        dialog?.dismiss()
    }

    private fun setupActions() {
        binding.btnGrantPermInPicker.setOnClickListener {
            onRequestStoragePermission()
        }

        binding.btnUpDir.setOnClickListener {
            val parent = currentDir.parentFile
            if (parent != null && parent.canRead()) {
                currentDir = parent
                refreshView()
            } else {
                Toast.makeText(context, "Already at top accessible folder", Toast.LENGTH_SHORT).show()
            }
        }

        binding.btnNewSubfolder.setOnClickListener {
            showCreateSubfolderPrompt()
        }

        binding.btnUseSystemPicker.setOnClickListener {
            dialog?.dismiss()
            onOpenSystemPicker()
        }
    }

    private fun refreshView() {
        val hasPerm = StoragePaths.hasFullStorageAccess(context)
        binding.cardPickerPermBanner.visibility = if (hasPerm) View.GONE else View.VISIBLE

        // Rebuild quick shortcuts
        binding.shortcutsContainer.removeAllViews()
        for ((label, targetDir) in StoragePaths.quickShortcuts(context)) {
            val chip = MaterialButton(
                context,
                null,
                com.google.android.material.R.attr.materialButtonOutlinedStyle,
            ).apply {
                text = label
                textSize = 12f
                minHeight = 0
                minimumHeight = 0
                setPadding(24, 10, 24, 10)
                val lp = LinearLayout.LayoutParams(
                    LinearLayout.LayoutParams.WRAP_CONTENT,
                    LinearLayout.LayoutParams.WRAP_CONTENT,
                ).apply {
                    marginEnd = 12
                }
                layoutParams = lp
                setOnClickListener {
                    if (!targetDir.exists()) {
                        targetDir.mkdirs()
                    }
                    if (targetDir.exists() && targetDir.canRead()) {
                        currentDir = targetDir
                        refreshView()
                    } else {
                        Toast.makeText(
                            context,
                            "Cannot open ${targetDir.absolutePath} — grant storage access first",
                            Toast.LENGTH_SHORT,
                        ).show()
                    }
                }
            }
            binding.shortcutsContainer.addView(chip)
        }

        binding.tvCurrentPath.text = currentDir.absolutePath
        val parent = currentDir.parentFile
        binding.btnUpDir.isEnabled = parent != null && parent.canRead()

        // List child directories sorted alphabetically (excluding hidden dot-directories)
        binding.dirsContainer.removeAllViews()
        val subdirs = currentDir.listFiles()
            ?.filter { it.isDirectory && !it.name.startsWith(".") }
            ?.sortedBy { it.name.lowercase() }
            .orEmpty()

        if (subdirs.isEmpty()) {
            binding.tvEmptyDirHint.visibility = View.VISIBLE
        } else {
            binding.tvEmptyDirHint.visibility = View.GONE
            for (dir in subdirs) {
                val row = MaterialButton(
                    context,
                    null,
                    android.R.attr.borderlessButtonStyle,
                ).apply {
                    text = "📁  ${dir.name}"
                    isAllCaps = false
                    gravity = Gravity.START or Gravity.CENTER_VERTICAL
                    setTextColor(ContextCompat.getColor(context, R.color.text_primary))
                    textSize = 14f
                    layoutParams = LinearLayout.LayoutParams(
                        LinearLayout.LayoutParams.MATCH_PARENT,
                        LinearLayout.LayoutParams.WRAP_CONTENT,
                    )
                    setOnClickListener {
                        if (dir.canRead()) {
                            currentDir = dir
                            refreshView()
                        } else {
                            Toast.makeText(
                                context,
                                "Cannot read '${dir.name}' — grant All-Files Access first",
                                Toast.LENGTH_SHORT,
                            ).show()
                        }
                    }
                }
                binding.dirsContainer.addView(row)
            }
        }

        updatePositiveButtonLabel()
    }

    private fun updatePositiveButtonLabel() {
        val folderLabel = currentDir.name.ifEmpty { "/" }
        dialog?.getButton(AlertDialog.BUTTON_POSITIVE)?.text = "Select '$folderLabel'"
    }

    private fun showCreateSubfolderPrompt() {
        val container = LinearLayout(context).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(54, 24, 54, 8)
        }
        val input = EditText(context).apply {
            hint = "New folder name (e.g. Projects)"
            inputType = InputType.TYPE_CLASS_TEXT
            isSingleLine = true
        }
        container.addView(input)

        AlertDialog.Builder(context)
            .setTitle("Create New Folder")
            .setMessage("Inside: ${currentDir.absolutePath}")
            .setView(container)
            .setPositiveButton("Create & Open") { _, _ ->
                val rawName = input.text?.toString()?.trim().orEmpty()
                if (rawName.isEmpty() || rawName == "." || rawName == ".." ||
                    rawName.contains('/') || rawName.contains('\\')
                ) {
                    Toast.makeText(context, "Invalid folder name", Toast.LENGTH_SHORT).show()
                    return@setPositiveButton
                }
                val newDir = File(currentDir, rawName)
                if (newDir.exists() || newDir.mkdirs()) {
                    currentDir = newDir
                    refreshView()
                } else {
                    Toast.makeText(
                        context,
                        "Could not create folder here — check All-Files Storage Access",
                        Toast.LENGTH_LONG,
                    ).show()
                }
            }
            .setNegativeButton("Cancel", null)
            .show()
    }
}
