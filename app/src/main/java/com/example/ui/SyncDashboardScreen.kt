package com.example.ui

import android.content.Intent
import android.net.Uri
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Add
import androidx.compose.material.icons.filled.CheckCircle
import androidx.compose.material.icons.filled.CloudDone
import androidx.compose.material.icons.filled.CloudQueue
import androidx.compose.material.icons.filled.CreateNewFolder
import androidx.compose.material.icons.filled.DeleteOutline
import androidx.compose.material.icons.filled.Description
import androidx.compose.material.icons.filled.EditNote
import androidx.compose.material.icons.filled.Folder
import androidx.compose.material.icons.filled.FolderOpen
import androidx.compose.material.icons.filled.History
import androidx.compose.material.icons.filled.Key
import androidx.compose.material.icons.filled.LockOpen
import androidx.compose.material.icons.filled.Settings
import androidx.compose.material.icons.filled.Sync
import androidx.compose.material.icons.filled.Verified
import androidx.compose.material.icons.filled.Visibility
import androidx.compose.material.icons.filled.VisibilityOff
import androidx.compose.material.icons.filled.WifiTethering
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.AssistChip
import androidx.compose.material3.AssistChipDefaults
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.FilterChip
import androidx.compose.material3.FilterChipDefaults
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.data.CloudSyncFile
import com.example.data.ConflictPolicy
import com.example.data.FileJumpStatus
import com.example.data.LocalWatchedFileEntity
import com.example.data.SyncDevice
import com.example.data.SyncDirection
import com.example.data.SyncPair
import com.example.data.SyncTargetType
import com.example.data.UiState
import com.example.data.WifiDirectAndFileEngine
import com.example.ui.theme.AmberConflict
import com.example.ui.theme.EmeraldSync
import java.io.File

@Composable
fun SyncPairsDashboardTab(
    syncPairsState: UiState<List<SyncPair>>,
    devicesState: UiState<List<SyncDevice>>,
    transferProgress: ActiveTransferProgress,
    fileJumpStatus: FileJumpStatus,
    hasAllFilesAccess: Boolean,
    fileEngine: WifiDirectAndFileEngine,
    currentDeviceName: String,
    onRequestAllFilesAccess: () -> Unit,
    onOpenSettings: () -> Unit,
    onSyncAllNow: () -> Unit,
    onCancelSync: () -> Unit = {},
    onSyncSinglePair: (SyncPair) -> Unit,
    onCreateSyncPair: (
        name: String,
        localUri: String,
        targetType: SyncTargetType,
        conflictPolicy: ConflictPolicy,
        syncDirection: SyncDirection,
        autoSync: Boolean,
        includeSubfolders: Boolean
    ) -> Unit,
    onUpdateConflictPolicy: (SyncPair, ConflictPolicy) -> Unit,
    onToggleAutoSync: (SyncPair) -> Unit,
    onDeletePair: (SyncPair) -> Unit,
    onOpenPairInExplorer: (SyncPair) -> Unit
) {
    var showAddPairDialog by remember { mutableStateOf(false) }

    val pairs = (syncPairsState as? UiState.Success)?.data.orEmpty()
    val devices = (devicesState as? UiState.Success)?.data.orEmpty()
    val totalFiles = pairs.sumOf { it.fileCount }
    val totalBytes = pairs.sumOf { it.totalBytes }

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .testTag("sync_pairs_dashboard_list"),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 12.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp)
    ) {
        // 1. Permission Warning Banner if Manage All Files is not granted yet on this device
        if (!hasAllFilesAccess) {
            item {
                Card(
                    shape = RoundedCornerShape(12.dp),
                    colors = CardDefaults.cardColors(
                        containerColor = MaterialTheme.colorScheme.errorContainer
                    ),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Column(
                        modifier = Modifier.padding(16.dp),
                        verticalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(10.dp)
                        ) {
                            Icon(
                                imageVector = Icons.Default.LockOpen,
                                contentDescription = "Permission required",
                                tint = MaterialTheme.colorScheme.onErrorContainer
                            )
                            Text(
                                text = "Permission Needed: 'Manage All Files'",
                                style = MaterialTheme.typography.titleMedium,
                                color = MaterialTheme.colorScheme.onErrorContainer
                            )
                        }
                        Text(
                            text = "Grant 'Allow management of all files' so SageSaveSync can automatically create and sync identical folder paths (such as /storage/emulated/0/spice) on this device.",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onErrorContainer
                        )
                        Button(
                            onClick = onRequestAllFilesAccess,
                            shape = RoundedCornerShape(8.dp),
                            modifier = Modifier
                                .fillMaxWidth()
                                .testTag("dashboard_grant_all_files_button")
                        ) {
                            Text("Grant 'Manage All Files' Permission")
                        }
                    }
                }
            }
        }

        // 2. Classic Google Drive Dark Theme Summary & Action Bar
        item {
            Card(
                shape = RoundedCornerShape(12.dp),
                colors = CardDefaults.cardColors(
                    containerColor = MaterialTheme.colorScheme.surface
                ),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        width = 1.dp,
                        color = MaterialTheme.colorScheme.outline,
                        shape = RoundedCornerShape(12.dp)
                    )
            ) {
                Column(
                    modifier = Modifier.padding(16.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp)
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(10.dp),
                            modifier = Modifier.weight(1f)
                        ) {
                            Icon(
                                imageVector = if (fileJumpStatus.hasToken) Icons.Default.CloudDone else Icons.Default.CloudQueue,
                                contentDescription = "FileJump Cloud Storage Status",
                                tint = if (fileJumpStatus.hasToken) EmeraldSync else AmberConflict,
                                modifier = Modifier.size(24.dp)
                            )
                            Column(modifier = Modifier.weight(1f)) {
                                Text(
                                    text = "FileJump Cloud Storage (/SageSaveSync)",
                                    style = MaterialTheme.typography.titleMedium,
                                    color = MaterialTheme.colorScheme.onSurface
                                )
                                Text(
                                    text = fileJumpStatus.statusText,
                                    style = MaterialTheme.typography.bodySmall,
                                    color = if (fileJumpStatus.hasToken) {
                                        MaterialTheme.colorScheme.onSurfaceVariant
                                    } else {
                                        AmberConflict
                                    }
                                )
                            }
                        }

                        OutlinedButton(
                            onClick = onOpenSettings,
                            shape = RoundedCornerShape(8.dp),
                            modifier = Modifier.testTag("dashboard_filejump_settings_button")
                        ) {
                            Icon(
                                imageVector = Icons.Default.Settings,
                                contentDescription = "FileJump Settings",
                                modifier = Modifier.size(16.dp)
                            )
                            Spacer(modifier = Modifier.width(6.dp))
                            Text(if (fileJumpStatus.hasToken) "Settings" else "Set API Key")
                        }
                    }

                    HorizontalDivider(color = MaterialTheme.colorScheme.outline.copy(alpha = 0.5f))

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Column {
                            Text(
                                text = "Device",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                            Text(
                                text = currentDeviceName,
                                style = MaterialTheme.typography.titleSmall,
                                color = MaterialTheme.colorScheme.onSurface
                            )
                        }
                        Column {
                            Text(
                                text = "Folders / Items",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                            Text(
                                text = "${pairs.size} folders • $totalFiles items (${SyncViewModel.formatBytes(totalBytes)})",
                                style = MaterialTheme.typography.titleSmall,
                                color = MaterialTheme.colorScheme.onSurface
                            )
                        }
                        Column(horizontalAlignment = Alignment.End) {
                            Text(
                                text = "Fleet",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                            Text(
                                text = "${devices.size.coerceAtLeast(1)} device(s)",
                                style = MaterialTheme.typography.titleSmall,
                                color = MaterialTheme.colorScheme.secondary
                            )
                        }
                    }

                    // Active Sync Progress Bar with Live MB Counter & Cancel Sync Button
                    AnimatedVisibility(visible = transferProgress.isSyncing) {
                        val percent = (transferProgress.progressFraction * 100f).toInt().coerceIn(0, 100)
                        Column(
                            modifier = Modifier
                                .fillMaxWidth()
                                .background(
                                    MaterialTheme.colorScheme.surfaceVariant,
                                    RoundedCornerShape(8.dp)
                                )
                                .padding(12.dp),
                            verticalArrangement = Arrangement.spacedBy(8.dp)
                        ) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween,
                                verticalAlignment = Alignment.CenterVertically
                            ) {
                                Column(modifier = Modifier.weight(1f)) {
                                    val stagePrefix = transferProgress.stageLabel.takeIf { it.isNotBlank() }
                                    val pairTitle = transferProgress.currentPairName.ifBlank { "Syncing /SageSaveSync" }
                                    Text(
                                        text = if (stagePrefix != null) "$stagePrefix • $pairTitle" else pairTitle,
                                        style = MaterialTheme.typography.labelLarge,
                                        fontWeight = FontWeight.SemiBold,
                                        color = MaterialTheme.colorScheme.onSurface
                                    )
                                    Text(
                                        text = transferProgress.currentFileName.ifBlank { transferProgress.statusMessage },
                                        style = MaterialTheme.typography.bodySmall,
                                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                                        maxLines = 1,
                                        overflow = TextOverflow.Ellipsis
                                    )
                                }
                                Spacer(modifier = Modifier.width(8.dp))
                                OutlinedButton(
                                    onClick = onCancelSync,
                                    shape = RoundedCornerShape(8.dp),
                                    contentPadding = PaddingValues(horizontal = 12.dp, vertical = 6.dp),
                                    modifier = Modifier.testTag("cancel_active_sync_button")
                                ) {
                                    Text(
                                        text = "Cancel Sync",
                                        color = MaterialTheme.colorScheme.error,
                                        style = MaterialTheme.typography.labelMedium
                                    )
                                }
                            }

                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween,
                                verticalAlignment = Alignment.CenterVertically
                            ) {
                                Text(
                                    text = if (transferProgress.totalBytes > 0L) {
                                        "${SyncViewModel.formatBytes(transferProgress.transferredBytes)} / ${SyncViewModel.formatBytes(transferProgress.totalBytes)} ($percent%)"
                                    } else {
                                        "$percent% complete"
                                    },
                                    style = MaterialTheme.typography.labelMedium,
                                    color = MaterialTheme.colorScheme.primary
                                )
                                Text(
                                    text = "${transferProgress.processedFiles} / ${transferProgress.totalFiles} items",
                                    style = MaterialTheme.typography.labelMedium,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                            }

                            LinearProgressIndicator(
                                progress = { transferProgress.progressFraction },
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .height(6.dp)
                                    .clip(RoundedCornerShape(4.dp))
                            )
                        }
                    }

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        Button(
                            onClick = onSyncAllNow,
                            enabled = !transferProgress.isSyncing,
                            shape = RoundedCornerShape(8.dp),
                            modifier = Modifier
                                .weight(1f)
                                .height(44.dp)
                                .testTag("sync_all_now_button")
                        ) {
                            Icon(
                                imageVector = Icons.Default.Sync,
                                contentDescription = "Sync All",
                                modifier = Modifier.size(18.dp)
                            )
                            Spacer(modifier = Modifier.width(8.dp))
                            Text("Sync All Folders")
                        }

                        OutlinedButton(
                            onClick = { showAddPairDialog = true },
                            shape = RoundedCornerShape(8.dp),
                            modifier = Modifier
                                .weight(1f)
                                .height(44.dp)
                                .testTag("new_sync_pair_button")
                        ) {
                            Icon(
                                imageVector = Icons.Default.Add,
                                contentDescription = "Add Folder",
                                modifier = Modifier.size(18.dp)
                            )
                            Spacer(modifier = Modifier.width(6.dp))
                            Text("Add Folder")
                        }
                    }
                }
            }
        }

        // 3. Synced Folders List
        when (syncPairsState) {
            is UiState.Loading -> {
                item {
                    Box(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(32.dp),
                        contentAlignment = Alignment.Center
                    ) {
                        CircularProgressIndicator()
                    }
                }
            }

            is UiState.Error -> {
                item {
                    Card(
                        colors = CardDefaults.cardColors(
                            containerColor = MaterialTheme.colorScheme.errorContainer
                        ),
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.fillMaxWidth()
                    ) {
                        Text(
                            text = syncPairsState.message,
                            style = MaterialTheme.typography.bodyMedium,
                            color = MaterialTheme.colorScheme.onErrorContainer,
                            modifier = Modifier.padding(16.dp)
                        )
                    }
                }
            }

            is UiState.Success -> {
                if (pairs.isEmpty()) {
                    item {
                        Card(
                            shape = RoundedCornerShape(12.dp),
                            colors = CardDefaults.cardColors(
                                containerColor = MaterialTheme.colorScheme.surface
                            ),
                            modifier = Modifier
                                .fillMaxWidth()
                                .border(
                                    1.dp,
                                    MaterialTheme.colorScheme.outline,
                                    RoundedCornerShape(12.dp)
                                )
                        ) {
                            Column(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .padding(20.dp),
                                verticalArrangement = Arrangement.spacedBy(10.dp)
                            ) {
                                Text(
                                    text = "No Sync Folders Added Yet",
                                    style = MaterialTheme.typography.titleMedium,
                                    color = MaterialTheme.colorScheme.onSurface
                                )
                                Text(
                                    text = "Each folder is fast-zipped locally (preserving all subfolders) and stored as a single versioned .zip inside your FileJump '/SageSaveSync' folder, then auto-extracted to the exact same Internal Storage path (/storage/emulated/0/...) on your other devices.\n\n• On your 1st device: Tap 'Select Folder to Sync' to add a folder.\n• On your 2nd device: Enter your FileJump API Key in Settings and tap 'Sync All Folders' above to download and auto-extract!",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                                Row(
                                    modifier = Modifier.fillMaxWidth(),
                                    horizontalArrangement = Arrangement.spacedBy(8.dp)
                                ) {
                                    Button(
                                        onClick = { showAddPairDialog = true },
                                        shape = RoundedCornerShape(8.dp),
                                        modifier = Modifier
                                            .weight(1f)
                                            .testTag("empty_choose_folder_button")
                                    ) {
                                        Icon(
                                            imageVector = Icons.Default.CreateNewFolder,
                                            contentDescription = null,
                                            modifier = Modifier.size(18.dp)
                                        )
                                        Spacer(modifier = Modifier.width(8.dp))
                                        Text("Select Folder to Sync")
                                    }

                                    if (fileJumpStatus.hasToken) {
                                        OutlinedButton(
                                            onClick = onSyncAllNow,
                                            shape = RoundedCornerShape(8.dp),
                                            modifier = Modifier.weight(1f)
                                        ) {
                                            Icon(
                                                imageVector = Icons.Default.CloudDone,
                                                contentDescription = null,
                                                modifier = Modifier.size(18.dp)
                                            )
                                            Spacer(modifier = Modifier.width(6.dp))
                                            Text("Pull from FileJump")
                                        }
                                    }
                                }
                            }
                        }
                    }
                } else {
                    item {
                        Text(
                            text = "Synced Folders (${pairs.size})",
                            style = MaterialTheme.typography.titleSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            modifier = Modifier.padding(top = 4.dp)
                        )
                    }

                    items(pairs, key = { it.id }) { pair ->
                        val canonicalPath = fileEngine.resolveToCanonicalStoragePath(pair.localUri)
                        val existsLocally = remember(canonicalPath, pair.updatedEpochMs) {
                            File(canonicalPath).exists()
                        }
                        SyncPairCard(
                            pair = pair,
                            canonicalPath = canonicalPath,
                            existsLocally = existsLocally,
                            onSyncNow = { onSyncSinglePair(pair) },
                            onPolicyChanged = { newPolicy -> onUpdateConflictPolicy(pair, newPolicy) },
                            onToggleAutoSync = { onToggleAutoSync(pair) },
                            onDelete = { onDeletePair(pair) },
                            onInspectFiles = { onOpenPairInExplorer(pair) }
                        )
                    }
                }
            }
        }
    }

    if (showAddPairDialog) {
        AddSyncPairDialog(
            fileEngine = fileEngine,
            onDismiss = { showAddPairDialog = false },
            onConfirm = { name, path, targetType, conflictPolicy, direction, autoSync, subfolders ->
                showAddPairDialog = false
                onCreateSyncPair(name, path, targetType, conflictPolicy, direction, autoSync, subfolders)
            }
        )
    }
}

@Composable
private fun SyncPairCard(
    pair: SyncPair,
    canonicalPath: String,
    existsLocally: Boolean,
    onSyncNow: () -> Unit,
    onPolicyChanged: (ConflictPolicy) -> Unit,
    onToggleAutoSync: () -> Unit,
    onDelete: () -> Unit,
    onInspectFiles: () -> Unit
) {
    val policy = ConflictPolicy.fromRaw(pair.conflictPolicy)
    val targetType = SyncTargetType.fromRaw(pair.targetType)
    var showPolicySelector by remember { mutableStateOf(false) }

    Card(
        shape = RoundedCornerShape(12.dp),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surface
        ),
        modifier = Modifier
            .fillMaxWidth()
            .border(
                width = 1.dp,
                color = MaterialTheme.colorScheme.outline,
                shape = RoundedCornerShape(12.dp)
            )
            .testTag("sync_pair_card_${pair.id}")
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp)
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.Top
            ) {
                Row(
                    modifier = Modifier.weight(1f),
                    horizontalArrangement = Arrangement.spacedBy(12.dp),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Icon(
                        imageVector = Icons.Default.Folder,
                        contentDescription = pair.name,
                        tint = MaterialTheme.colorScheme.primary,
                        modifier = Modifier.size(28.dp)
                    )
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = pair.name,
                            style = MaterialTheme.typography.titleMedium,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                        Text(
                            text = "Device Path: $canonicalPath",
                            style = MaterialTheme.typography.labelMedium,
                            color = MaterialTheme.colorScheme.primary
                        )
                        val archiveSummary = if (pair.archiveVersion > 0L) {
                            val zipSizeText = if (pair.archiveZipSizeBytes > 0L) {
                                " (${SyncViewModel.formatBytes(pair.archiveZipSizeBytes)} ZIP)"
                            } else {
                                ""
                            }
                            "FileJump: /SageSaveSync • v${pair.archiveVersion}$zipSizeText • ${if (existsLocally) "Present on Disk" else "Will Auto-Extract"}"
                        } else {
                            "FileJump: /SageSaveSync (ZIP Pending) • ${if (existsLocally) "Present on Disk" else "Will Create on Sync"}"
                        }
                        Text(
                            text = archiveSummary,
                            style = MaterialTheme.typography.labelSmall,
                            color = if (existsLocally) EmeraldSync else AmberConflict
                        )
                    }
                }

                IconButton(
                    onClick = onDelete,
                    modifier = Modifier.testTag("delete_pair_${pair.id}")
                ) {
                    Icon(
                        imageVector = Icons.Default.DeleteOutline,
                        contentDescription = "Remove folder",
                        tint = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            }

            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .horizontalScroll(rememberScrollState()),
                horizontalArrangement = Arrangement.spacedBy(8.dp),
                verticalAlignment = Alignment.CenterVertically
            ) {
                AssistChip(
                    onClick = { showPolicySelector = !showPolicySelector },
                    label = {
                        Text(
                            text = policy.badgeText,
                            style = MaterialTheme.typography.labelSmall
                        )
                    },
                    leadingIcon = {
                        Icon(
                            imageVector = Icons.Default.History,
                            contentDescription = null,
                            modifier = Modifier.size(15.dp)
                        )
                    },
                    colors = AssistChipDefaults.assistChipColors(
                        containerColor = MaterialTheme.colorScheme.surfaceVariant,
                        labelColor = MaterialTheme.colorScheme.onSurface
                    ),
                    modifier = Modifier.testTag("policy_chip_${pair.id}")
                )

                if (pair.archiveVersion > 0L) {
                    AssistChip(
                        onClick = onInspectFiles,
                        label = {
                            Text(
                                text = "v${pair.archiveVersion} ZIP",
                                style = MaterialTheme.typography.labelSmall
                            )
                        },
                        leadingIcon = {
                            Icon(
                                imageVector = Icons.Default.Verified,
                                contentDescription = null,
                                tint = EmeraldSync,
                                modifier = Modifier.size(15.dp)
                            )
                        },
                        colors = AssistChipDefaults.assistChipColors(
                            containerColor = MaterialTheme.colorScheme.surfaceVariant,
                            labelColor = MaterialTheme.colorScheme.onSurface
                        ),
                        modifier = Modifier.testTag("version_chip_${pair.id}")
                    )
                }

                AssistChip(
                    onClick = onInspectFiles,
                    label = {
                        Text(
                            text = "${pair.fileCount} items • ${SyncViewModel.formatBytes(pair.totalBytes)}",
                            style = MaterialTheme.typography.labelSmall
                        )
                    }
                )

                AssistChip(
                    onClick = onInspectFiles,
                    label = {
                        Text(
                            text = targetType.label,
                            style = MaterialTheme.typography.labelSmall
                        )
                    },
                    leadingIcon = {
                        Icon(
                            imageVector = if (targetType == SyncTargetType.WIFI_DIRECT) {
                                Icons.Default.WifiTethering
                            } else {
                                Icons.Default.CloudDone
                            },
                            contentDescription = null,
                            modifier = Modifier.size(15.dp)
                        )
                    }
                )
            }

            AnimatedVisibility(visible = showPolicySelector) {
                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .background(
                            MaterialTheme.colorScheme.surfaceVariant,
                            RoundedCornerShape(8.dp)
                        )
                        .padding(10.dp),
                    verticalArrangement = Arrangement.spacedBy(4.dp)
                ) {
                    Text(
                        text = "Conflict Rule:",
                        style = MaterialTheme.typography.labelLarge,
                        color = MaterialTheme.colorScheme.onSurface
                    )
                    ConflictPolicy.entries.forEach { option ->
                        Row(
                            modifier = Modifier
                                .fillMaxWidth()
                                .clip(RoundedCornerShape(6.dp))
                                .clickable {
                                    onPolicyChanged(option)
                                    showPolicySelector = false
                                }
                                .padding(6.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(8.dp)
                        ) {
                            Icon(
                                imageVector = if (option == policy) Icons.Default.CheckCircle else Icons.Default.History,
                                contentDescription = option.label,
                                tint = if (option == policy) EmeraldSync else MaterialTheme.colorScheme.onSurfaceVariant,
                                modifier = Modifier.size(16.dp)
                            )
                            Column(modifier = Modifier.weight(1f)) {
                                Text(
                                    text = option.label,
                                    style = MaterialTheme.typography.titleSmall
                                )
                                Text(
                                    text = option.description,
                                    style = MaterialTheme.typography.bodySmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                            }
                        }
                    }
                }
            }

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = pair.lastSyncStatus,
                        style = MaterialTheme.typography.labelLarge,
                        color = MaterialTheme.colorScheme.onSurface
                    )
                    Text(
                        text = pair.lastSyncedDeviceName.ifBlank { "Ready" },
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }

                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    OutlinedButton(
                        onClick = onInspectFiles,
                        shape = RoundedCornerShape(8.dp),
                        contentPadding = PaddingValues(horizontal = 12.dp, vertical = 6.dp),
                        modifier = Modifier.testTag("inspect_files_button_${pair.id}")
                    ) {
                        Text("View Files")
                    }

                    Button(
                        onClick = onSyncNow,
                        shape = RoundedCornerShape(8.dp),
                        contentPadding = PaddingValues(horizontal = 14.dp, vertical = 6.dp),
                        modifier = Modifier.testTag("sync_now_button_${pair.id}")
                    ) {
                        Text("Sync Now")
                    }
                }
            }
        }
    }
}

@Composable
fun AddSyncPairDialog(
    fileEngine: WifiDirectAndFileEngine,
    onDismiss: () -> Unit,
    onConfirm: (
        name: String,
        localUri: String,
        targetType: SyncTargetType,
        conflictPolicy: ConflictPolicy,
        syncDirection: SyncDirection,
        autoSync: Boolean,
        includeSubfolders: Boolean
    ) -> Unit
) {
    val context = LocalContext.current
    val baseStorage = remember { fileEngine.getPrimaryExternalStoragePath() }
    var relativeFolderInput by remember { mutableStateOf("DOS Games") }
    var targetPath by remember { mutableStateOf("$baseStorage/DOS Games") }
    var selectedTargetType by remember { mutableStateOf(SyncTargetType.HYBRID) }
    var selectedPolicy by remember { mutableStateOf(ConflictPolicy.KEEP_MOST_RECENT) }
    var selectedDirection by remember { mutableStateOf(SyncDirection.TWO_WAY) }
    var autoSync by remember { mutableStateOf(false) }
    var includeSubfolders by remember { mutableStateOf(true) }
    var storageDirs by remember { mutableStateOf<List<File>>(emptyList()) }
    var androidDataDirs by remember { mutableStateOf<List<File>>(emptyList()) }

    LaunchedEffect(baseStorage) {
        storageDirs = fileEngine.listStorageDirectories(baseStorage)
        androidDataDirs = fileEngine.listStorageDirectories("$baseStorage/Android/data")
    }

    val folderPickerLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenDocumentTree()
    ) { uri: Uri? ->
        if (uri != null) {
            try {
                val flags = Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                context.contentResolver.takePersistableUriPermission(uri, flags)
            } catch (_: Exception) {
            }
            val canonical = fileEngine.resolveToCanonicalStoragePath(uri.toString())
            fileEngine.rememberSafTreeUriForPath(canonical, uri)
            targetPath = canonical
            relativeFolderInput = fileEngine.extractRelativeStoragePath(canonical)
        }
    }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = {
            Text(
                text = "Add Folder to Mirror in /SageSaveSync",
                style = MaterialTheme.typography.titleLarge
            )
        },
        text = {
            Column(
                modifier = Modifier.fillMaxWidth(),
                verticalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                OutlinedTextField(
                    value = relativeFolderInput,
                    onValueChange = { newRel ->
                        val cleaned = newRel.trimStart('/')
                        relativeFolderInput = cleaned
                        targetPath = "$baseStorage/$cleaned"
                    },
                    label = { Text("Relative Path in SageSaveSync (e.g. DOS Games or Android/data/com.app)") },
                    singleLine = true,
                    modifier = Modifier
                        .fillMaxWidth()
                        .testTag("input_sync_pair_name")
                )

                OutlinedTextField(
                    value = targetPath,
                    onValueChange = {
                        targetPath = it
                        relativeFolderInput = fileEngine.extractRelativeStoragePath(it)
                    },
                    label = { Text("Internal Storage Path (Mirrored on All Devices)") },
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth()
                )

                Text(
                    text = "FileJump Path: /SageSaveSync/${relativeFolderInput.trim('/')}",
                    style = MaterialTheme.typography.labelSmall,
                    color = EmeraldSync
                )

                OutlinedButton(
                    onClick = { folderPickerLauncher.launch(null) },
                    shape = RoundedCornerShape(8.dp),
                    modifier = Modifier
                        .fillMaxWidth()
                        .testTag("pick_saf_folder_button")
                ) {
                    Icon(
                        imageVector = Icons.Default.FolderOpen,
                        contentDescription = "Browse Device Folder",
                        modifier = Modifier.size(18.dp)
                    )
                    Spacer(modifier = Modifier.width(8.dp))
                    Text("Browse Folder via System Picker")
                }

                // Quick presets for standard folders & Android/data/<package>
                Text(
                    text = "Quick Path Presets or Existing Internal Storage Folders:",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .horizontalScroll(rememberScrollState()),
                    horizontalArrangement = Arrangement.spacedBy(6.dp)
                ) {
                    FilterChip(
                        selected = relativeFolderInput.equals("DOS Games", ignoreCase = true),
                        onClick = {
                            relativeFolderInput = "DOS Games"
                            targetPath = "$baseStorage/DOS Games"
                        },
                        label = { Text("DOS Games") }
                    )
                    FilterChip(
                        selected = relativeFolderInput.startsWith("Android/data/", ignoreCase = true),
                        onClick = {
                            if (!relativeFolderInput.startsWith("Android/data/", ignoreCase = true)) {
                                relativeFolderInput = "Android/data/com.something.something"
                                targetPath = "$baseStorage/Android/data/com.something.something"
                            }
                        },
                        label = { Text("Android/data/...") }
                    )
                    storageDirs.take(20).forEach { dir ->
                        val rel = fileEngine.extractRelativeStoragePath(dir.absolutePath)
                        FilterChip(
                            selected = targetPath == dir.absolutePath,
                            onClick = {
                                targetPath = dir.absolutePath
                                relativeFolderInput = rel
                            },
                            label = { Text(dir.name) }
                        )
                    }
                    androidDataDirs.take(15).forEach { pkgDir ->
                        val rel = "Android/data/${pkgDir.name}"
                        FilterChip(
                            selected = relativeFolderInput.equals(rel, ignoreCase = true),
                            onClick = {
                                relativeFolderInput = rel
                                targetPath = "$baseStorage/$rel"
                            },
                            label = { Text(rel) }
                        )
                    }
                }

                Text(
                    text = "Conflict Rule:",
                    style = MaterialTheme.typography.labelLarge
                )

                ConflictPolicy.entries.forEach { policy ->
                    FilterChip(
                        selected = selectedPolicy == policy,
                        onClick = { selectedPolicy = policy },
                        label = { Text(policy.label) },
                        leadingIcon = if (selectedPolicy == policy) {
                            {
                                Icon(
                                    imageVector = Icons.Default.Verified,
                                    contentDescription = null,
                                    modifier = Modifier.size(16.dp)
                                )
                            }
                        } else null,
                        colors = FilterChipDefaults.filterChipColors(
                            selectedContainerColor = MaterialTheme.colorScheme.secondaryContainer,
                            selectedLabelColor = MaterialTheme.colorScheme.onSecondaryContainer
                        ),
                        modifier = Modifier.fillMaxWidth()
                    )
                }
            }
        },
        confirmButton = {
            Button(
                onClick = {
                    val cleanRel = fileEngine.extractRelativeStoragePath(
                        if (targetPath.isNotBlank()) targetPath else relativeFolderInput
                    )
                    val cleanPath = fileEngine.resolveRelativePathToLocalStorage(cleanRel)
                    onConfirm(
                        cleanRel,
                        cleanPath,
                        selectedTargetType,
                        selectedPolicy,
                        selectedDirection,
                        autoSync,
                        includeSubfolders
                    )
                },
                shape = RoundedCornerShape(8.dp),
                modifier = Modifier.testTag("confirm_create_pair_button")
            ) {
                Text("Add Folder")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("Cancel")
            }
        }
    )
}

// ============================================================================
// TAB 2: FILES & SUBFOLDERS IN SYNCED PATH
// ============================================================================

@Composable
fun FileExplorerAndConflictLabTab(
    syncPairsState: UiState<List<SyncPair>>,
    cloudFilesState: UiState<List<CloudSyncFile>>,
    localWatchedFiles: List<LocalWatchedFileEntity>,
    fileEngine: WifiDirectAndFileEngine,
    selectedPairId: String?,
    onSelectPairId: (String?) -> Unit,
    onSaveOrSimulateFileRevision: (
        pair: SyncPair,
        relativePath: String,
        fileName: String,
        newContent: String,
        simulateOrigin: String
    ) -> Unit,
    onSyncPairNow: (SyncPair) -> Unit
) {
    val pairs = (syncPairsState as? UiState.Success)?.data.orEmpty()
    val activePair = pairs.firstOrNull { it.id == selectedPairId } ?: pairs.firstOrNull()
    val canonicalPairPath = remember(activePair?.localUri) {
        activePair?.let { fileEngine.resolveToCanonicalStoragePath(it.localUri) } ?: ""
    }
    val cloudFiles = (cloudFilesState as? UiState.Success)?.data.orEmpty()
        .filter { activePair == null || it.pairId == activePair.id }

    var editingFile by remember { mutableStateOf<CloudSyncFile?>(null) }
    var showCreateFileModal by remember { mutableStateOf(false) }

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .testTag("file_explorer_list"),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 12.dp),
        verticalArrangement = Arrangement.spacedBy(10.dp)
    ) {
        item {
            Card(
                shape = RoundedCornerShape(12.dp),
                colors = CardDefaults.cardColors(
                    containerColor = MaterialTheme.colorScheme.surface
                ),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        1.dp,
                        MaterialTheme.colorScheme.outline,
                        RoundedCornerShape(12.dp)
                    )
            ) {
                Column(
                    modifier = Modifier.padding(14.dp),
                    verticalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    Text(
                        text = "Synced Files & Subfolders",
                        style = MaterialTheme.typography.titleMedium,
                        color = MaterialTheme.colorScheme.onSurface
                    )

                    if (pairs.isNotEmpty()) {
                        Row(
                            modifier = Modifier
                                .fillMaxWidth()
                                .horizontalScroll(rememberScrollState()),
                            horizontalArrangement = Arrangement.spacedBy(8.dp)
                        ) {
                            pairs.forEach { pair ->
                                FilterChip(
                                    selected = activePair?.id == pair.id,
                                    onClick = { onSelectPairId(pair.id) },
                                    label = { Text(pair.name) }
                                )
                            }
                        }

                        if (activePair != null) {
                            Text(
                                text = "Local Path on Both Devices: $canonicalPairPath",
                                style = MaterialTheme.typography.labelMedium,
                                color = MaterialTheme.colorScheme.primary
                            )

                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.spacedBy(10.dp)
                            ) {
                                Button(
                                    onClick = { onSyncPairNow(activePair) },
                                    shape = RoundedCornerShape(8.dp),
                                    modifier = Modifier.weight(1f)
                                ) {
                                    Icon(
                                        imageVector = Icons.Default.Sync,
                                        contentDescription = "Sync & Download",
                                        modifier = Modifier.size(18.dp)
                                    )
                                    Spacer(modifier = Modifier.width(6.dp))
                                    Text("Sync & Download Now")
                                }

                                OutlinedButton(
                                    onClick = { showCreateFileModal = true },
                                    shape = RoundedCornerShape(8.dp),
                                    modifier = Modifier
                                        .weight(1f)
                                        .testTag("new_synced_file_button")
                                ) {
                                    Icon(
                                        imageVector = Icons.Default.Add,
                                        contentDescription = "New File",
                                        modifier = Modifier.size(18.dp)
                                    )
                                    Spacer(modifier = Modifier.width(6.dp))
                                    Text("New / Edit File")
                                }
                            }
                        }
                    }
                }
            }
        }

        if (activePair == null) {
            item {
                Text(
                    text = "Add a folder in the 'Folders' tab first to view its synced subfolders and files.",
                    style = MaterialTheme.typography.bodyMedium,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    modifier = Modifier.padding(16.dp)
                )
            }
        } else if (cloudFiles.isEmpty()) {
            item {
                Card(
                    shape = RoundedCornerShape(12.dp),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Column(
                        modifier = Modifier.padding(20.dp),
                        horizontalAlignment = Alignment.CenterHorizontally,
                        verticalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        Text(
                            text = "No files indexed yet in '$canonicalPairPath'",
                            style = MaterialTheme.typography.titleSmall
                        )
                        Button(
                            onClick = { onSyncPairNow(activePair) },
                            shape = RoundedCornerShape(8.dp)
                        ) {
                            Text("Scan & Sync Folder Now")
                        }
                    }
                }
            }
        } else {
            items(cloudFiles, key = { it.id }) { file ->
                val localMatch = localWatchedFiles.firstOrNull {
                    it.pairId == file.pairId && it.relativePath == file.relativePath
                }
                val physicalFile = File(canonicalPairPath, file.relativePath)
                val existsOnThisDevice = physicalFile.exists()
                val readablePreview = remember(file.contentPreview, file.mimeType) {
                    fileEngine.formatReadablePreview(file.fileName, file.mimeType, file.contentPreview)
                }

                SyncedFileItemCard(
                    file = file,
                    canonicalFullPath = physicalFile.absolutePath,
                    existsOnThisDevice = existsOnThisDevice,
                    readablePreview = readablePreview,
                    localMatch = localMatch,
                    onEditOrTestConflict = {
                        if (file.mimeType != WifiDirectAndFileEngine.FOLDER_MIME_TYPE) {
                            editingFile = file
                        }
                    }
                )
            }
        }
    }

    if (editingFile != null && activePair != null) {
        val target = editingFile!!
        val decodedText = remember(target.contentPreview) {
            val bytes = fileEngine.decodeRawBytesFromEnvelope(target.contentPreview)
            String(bytes, Charsets.UTF_8)
        }
        FileRevisionAndConflictDialog(
            pair = activePair,
            initialFileName = target.fileName,
            initialRelativePath = target.relativePath,
            initialContent = decodedText,
            currentTimestampMs = target.lastModifiedEpochMs,
            currentWinnerDevice = target.sourceDeviceName,
            onDismiss = { editingFile = null },
            onSubmit = { relPath, fName, content, originMode ->
                editingFile = null
                onSaveOrSimulateFileRevision(activePair, relPath, fName, content, originMode)
            }
        )
    }

    if (showCreateFileModal && activePair != null) {
        FileRevisionAndConflictDialog(
            pair = activePair,
            initialFileName = "save_slot_1.txt",
            initialRelativePath = "save_slot_1.txt",
            initialContent = "Save data updated at ${SyncViewModel.formatEpochMs(System.currentTimeMillis())}",
            currentTimestampMs = System.currentTimeMillis(),
            currentWinnerDevice = "New File",
            onDismiss = { showCreateFileModal = false },
            onSubmit = { relPath, fName, content, originMode ->
                showCreateFileModal = false
                onSaveOrSimulateFileRevision(activePair, relPath, fName, content, originMode)
            }
        )
    }
}

@Composable
private fun SyncedFileItemCard(
    file: CloudSyncFile,
    canonicalFullPath: String,
    existsOnThisDevice: Boolean,
    readablePreview: String,
    localMatch: LocalWatchedFileEntity?,
    onEditOrTestConflict: () -> Unit
) {
    val isDir = file.mimeType == WifiDirectAndFileEngine.FOLDER_MIME_TYPE
    Card(
        shape = RoundedCornerShape(10.dp),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surface
        ),
        modifier = Modifier
            .fillMaxWidth()
            .border(
                1.dp,
                MaterialTheme.colorScheme.outline,
                RoundedCornerShape(10.dp)
            )
            .clickable(enabled = !isDir) { onEditOrTestConflict() }
            .testTag("synced_file_card_${file.fileName}")
    ) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                    modifier = Modifier.weight(1f)
                ) {
                    Icon(
                        imageVector = if (isDir) Icons.Default.Folder else Icons.Default.Description,
                        contentDescription = file.fileName,
                        tint = if (isDir) AmberConflict else MaterialTheme.colorScheme.primary,
                        modifier = Modifier.size(22.dp)
                    )
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = file.relativePath,
                            style = MaterialTheme.typography.titleSmall,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                        Text(
                            text = if (isDir) {
                                "Subfolder • Source: ${file.sourceDeviceName}"
                            } else {
                                "${SyncViewModel.formatBytes(file.sizeBytes)} • Rev v${file.version} • Newest from: ${file.sourceDeviceName}"
                            },
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }

                if (!isDir) {
                    IconButton(onClick = onEditOrTestConflict) {
                        Icon(
                            imageVector = Icons.Default.EditNote,
                            contentDescription = "Edit or test conflict",
                            tint = MaterialTheme.colorScheme.primary
                        )
                    }
                }
            }

            Surface(
                shape = RoundedCornerShape(6.dp),
                color = MaterialTheme.colorScheme.surfaceVariant,
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.padding(8.dp)) {
                    Text(
                        text = "LOCAL PATH : $canonicalFullPath (${if (existsOnThisDevice) "ON DISK" else "PENDING SYNC"})",
                        style = MaterialTheme.typography.labelMedium,
                        color = if (existsOnThisDevice) EmeraldSync else AmberConflict
                    )
                    Text(
                        text = "MODIFIED   : ${SyncViewModel.formatEpochMs(file.lastModifiedEpochMs)}",
                        style = MaterialTheme.typography.labelMedium,
                        color = MaterialTheme.colorScheme.onSurface
                    )
                    if (!isDir) {
                        Text(
                            text = "SHA-256    : ${file.sha256Hash.take(28)}…",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }
            }

            if (readablePreview.isNotBlank()) {
                Text(
                    text = readablePreview.take(180),
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis
                )
            }
        }
    }
}

@Composable
private fun FileRevisionAndConflictDialog(
    pair: SyncPair,
    initialFileName: String,
    initialRelativePath: String,
    initialContent: String,
    currentTimestampMs: Long,
    currentWinnerDevice: String,
    onDismiss: () -> Unit,
    onSubmit: (relativePath: String, fileName: String, content: String, originMode: String) -> Unit
) {
    var fileName by remember { mutableStateOf(initialFileName) }
    var content by remember { mutableStateOf(initialContent) }
    var originMode by remember { mutableStateOf("LOCAL_NOW") }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = {
            Text(
                text = "Edit File / Test Keep-Most-Recent",
                style = MaterialTheme.typography.titleLarge
            )
        },
        text = {
            Column(
                modifier = Modifier.fillMaxWidth(),
                verticalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Text(
                    text = "Folder: ${pair.name} (${ConflictPolicy.fromRaw(pair.conflictPolicy).label})",
                    style = MaterialTheme.typography.labelMedium,
                    color = MaterialTheme.colorScheme.primary
                )
                Text(
                    text = "Current Winner: $currentWinnerDevice @ ${SyncViewModel.formatEpochMs(currentTimestampMs)}",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )

                OutlinedTextField(
                    value = fileName,
                    onValueChange = { fileName = it },
                    label = { Text("File Name") },
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth()
                )

                OutlinedTextField(
                    value = content,
                    onValueChange = { content = it },
                    label = { Text("File Content") },
                    minLines = 4,
                    maxLines = 7,
                    modifier = Modifier
                        .fillMaxWidth()
                        .testTag("file_content_editor_input")
                )

                Text(
                    text = "Timestamp & Device Origin:",
                    style = MaterialTheme.typography.labelLarge
                )

                FilterChip(
                    selected = originMode == "LOCAL_NOW",
                    onClick = { originMode = "LOCAL_NOW" },
                    label = { Text("Save on This Device (Timestamp = Now)") },
                    modifier = Modifier.fillMaxWidth()
                )
                FilterChip(
                    selected = originMode == "REMOTE_NEWER",
                    onClick = { originMode = "REMOTE_NEWER" },
                    label = { Text("Simulate Newer Peer Edit (+45s Newer -> Peer Wins)") },
                    modifier = Modifier.fillMaxWidth()
                )
                FilterChip(
                    selected = originMode == "REMOTE_OLDER",
                    onClick = { originMode = "REMOTE_OLDER" },
                    label = { Text("Simulate Older Peer Edit (-120s Older -> Local Wins)") },
                    modifier = Modifier.fillMaxWidth()
                )
            }
        },
        confirmButton = {
            Button(
                onClick = {
                    val cleanName = fileName.trim().ifBlank { "save.dat" }
                    val rel = if (initialRelativePath.contains("/")) {
                        initialRelativePath.substringBeforeLast("/") + "/" + cleanName
                    } else {
                        cleanName
                    }
                    onSubmit(rel, cleanName, content, originMode)
                },
                shape = RoundedCornerShape(8.dp),
                modifier = Modifier.testTag("apply_file_revision_button")
            ) {
                Text("Save & Sync")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("Cancel")
            }
        }
    )
}

@Composable
fun SageSaveSyncSettingsDialog(
    fileJumpStatus: FileJumpStatus,
    initialApiToken: String,
    hasAllFilesAccess: Boolean,
    onSaveFileJumpSettings: (apiToken: String, syncAcrossDevices: Boolean) -> Unit,
    onRequestAllFilesAccess: () -> Unit,
    onDismiss: () -> Unit
) {
    var apiTokenInput by remember(initialApiToken) { mutableStateOf(initialApiToken) }
    var syncAcrossDevices by remember(fileJumpStatus.syncTokenAcrossDevices) {
        mutableStateOf(fileJumpStatus.syncTokenAcrossDevices)
    }
    var showTokenPlaintext by remember { mutableStateOf(false) }

    AlertDialog(
        onDismissRequest = onDismiss,
        icon = {
            Icon(
                imageVector = Icons.Default.Settings,
                contentDescription = "Settings",
                tint = MaterialTheme.colorScheme.primary
            )
        },
        title = {
            Text(
                text = "SageSaveSync Settings",
                style = MaterialTheme.typography.titleLarge
            )
        },
        text = {
            Column(
                verticalArrangement = Arrangement.spacedBy(12.dp),
                modifier = Modifier.fillMaxWidth()
            ) {
                // 1. FileJump API Configuration Section
                Surface(
                    shape = RoundedCornerShape(8.dp),
                    color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.6f),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Column(
                        modifier = Modifier.padding(12.dp),
                        verticalArrangement = Arrangement.spacedBy(6.dp)
                    ) {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(8.dp)
                        ) {
                            Icon(
                                imageVector = Icons.Default.Key,
                                contentDescription = null,
                                tint = if (fileJumpStatus.hasToken) EmeraldSync else AmberConflict,
                                modifier = Modifier.size(18.dp)
                            )
                            Text(
                                text = "FileJump Cloud Storage (/SageSaveSync)",
                                style = MaterialTheme.typography.titleSmall,
                                color = MaterialTheme.colorScheme.onSurface
                            )
                        }
                        Text(
                            text = fileJumpStatus.statusText,
                            style = MaterialTheme.typography.labelSmall,
                            color = if (fileJumpStatus.isConnected) EmeraldSync else MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        Text(
                            text = "Generate your API Bearer Token in your FileJump account under Settings → API. All synced folders and files are stored under /SageSaveSync on your FileJump drive. Your token is saved locally in app settings (never compiled into the APK).",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }

                OutlinedTextField(
                    value = apiTokenInput,
                    onValueChange = { apiTokenInput = it },
                    label = { Text("FileJump API Token (Bearer)") },
                    placeholder = { Text("Paste your FileJump API token...") },
                    singleLine = true,
                    visualTransformation = if (showTokenPlaintext) {
                        VisualTransformation.None
                    } else {
                        PasswordVisualTransformation()
                    },
                    trailingIcon = {
                        IconButton(onClick = { showTokenPlaintext = !showTokenPlaintext }) {
                            Icon(
                                imageVector = if (showTokenPlaintext) {
                                    Icons.Default.VisibilityOff
                                } else {
                                    Icons.Default.Visibility
                                },
                                contentDescription = if (showTokenPlaintext) "Hide token" else "Show token"
                            )
                        }
                    },
                    modifier = Modifier
                        .fillMaxWidth()
                        .testTag("settings_filejump_token_input")
                )

                Text(
                    text = "Enter the same FileJump API Token in Settings on each of your Android devices. They will automatically share and sync all folders inside /SageSaveSync on your FileJump drive.",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )

                if (apiTokenInput.isNotBlank()) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.End
                    ) {
                        TextButton(
                            onClick = {
                                apiTokenInput = ""
                                onSaveFileJumpSettings("", syncAcrossDevices)
                            }
                        ) {
                            Text("Clear Token", color = MaterialTheme.colorScheme.error)
                        }
                    }
                }

                HorizontalDivider(color = MaterialTheme.colorScheme.outline.copy(alpha = 0.5f))

                // 2. All Files Access Permission Section
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = "Device Storage ('Manage All Files')",
                            style = MaterialTheme.typography.titleSmall
                        )
                        Text(
                            text = if (hasAllFilesAccess) {
                                "Granted • Exact /storage/emulated/0/... folder sync enabled"
                            } else {
                                "Not Granted • Required to create synced folders on this device"
                            },
                            style = MaterialTheme.typography.labelSmall,
                            color = if (hasAllFilesAccess) EmeraldSync else AmberConflict
                        )
                    }
                    OutlinedButton(
                        onClick = onRequestAllFilesAccess,
                        shape = RoundedCornerShape(8.dp)
                    ) {
                        Text(if (hasAllFilesAccess) "Settings" else "Grant")
                    }
                }
            }
        },
        confirmButton = {
            Button(
                onClick = {
                    onSaveFileJumpSettings(apiTokenInput.trim(), syncAcrossDevices)
                    onDismiss()
                },
                shape = RoundedCornerShape(8.dp),
                modifier = Modifier.testTag("settings_save_filejump_button")
            ) {
                Text("Save & Connect FileJump")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("Close")
            }
        }
    )
}

