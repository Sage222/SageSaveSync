package com.example.ui

import android.content.Intent
import android.net.Uri
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.Image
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
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Add
import androidx.compose.material.icons.filled.CheckCircle
import androidx.compose.material.icons.filled.CloudDone
import androidx.compose.material.icons.filled.CreateNewFolder
import androidx.compose.material.icons.filled.DeleteOutline
import androidx.compose.material.icons.filled.Description
import androidx.compose.material.icons.filled.EditNote
import androidx.compose.material.icons.filled.FileOpen
import androidx.compose.material.icons.filled.FolderOpen
import androidx.compose.material.icons.filled.History
import androidx.compose.material.icons.filled.PlayArrow
import androidx.compose.material.icons.filled.Sync
import androidx.compose.material.icons.filled.Verified
import androidx.compose.material.icons.filled.WifiTethering
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.AssistChip
import androidx.compose.material3.AssistChipDefaults
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.FilterChip
import androidx.compose.material3.FilterChipDefaults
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
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.R
import com.example.data.CloudSyncFile
import com.example.data.ConflictPolicy
import com.example.data.LocalWatchedFileEntity
import com.example.data.SyncDevice
import com.example.data.SyncDirection
import com.example.data.SyncPair
import com.example.data.SyncTargetType
import com.example.data.UiState
import com.example.ui.theme.AmberConflict
import com.example.ui.theme.CyanPulse
import com.example.ui.theme.EmeraldSync

@Composable
fun SyncPairsDashboardTab(
    syncPairsState: UiState<List<SyncPair>>,
    devicesState: UiState<List<SyncDevice>>,
    transferProgress: ActiveTransferProgress,
    currentDeviceName: String,
    onSyncAllNow: () -> Unit,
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
    onCreateSamplePairs: () -> Unit,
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
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(16.dp)
    ) {
        // 1. Hero Telemetry Card
        item {
            Card(
                shape = RoundedCornerShape(24.dp),
                colors = CardDefaults.cardColors(
                    containerColor = MaterialTheme.colorScheme.surface
                ),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        width = 1.dp,
                        color = MaterialTheme.colorScheme.outline.copy(alpha = 0.55f),
                        shape = RoundedCornerShape(24.dp)
                    )
            ) {
                Column(modifier = Modifier.fillMaxWidth()) {
                    Box(
                        modifier = Modifier
                            .fillMaxWidth()
                            .height(145.dp)
                    ) {
                        Image(
                            painter = painterResource(id = R.drawable.img_sync_hero_1795933687518),
                            contentDescription = "SyncPulse Multi-Device Telemetry",
                            contentScale = ContentScale.Crop,
                            modifier = Modifier.fillMaxSize()
                        )
                        Box(
                            modifier = Modifier
                                .fillMaxSize()
                                .background(
                                    Brush.verticalGradient(
                                        colors = listOf(
                                            MaterialTheme.colorScheme.background.copy(alpha = 0.25f),
                                            MaterialTheme.colorScheme.surface.copy(alpha = 0.95f)
                                        )
                                    )
                                )
                        )
                        Column(
                            modifier = Modifier
                                .align(Alignment.BottomStart)
                                .padding(16.dp)
                        ) {
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(8.dp)
                            ) {
                                Surface(
                                    shape = RoundedCornerShape(50),
                                    color = EmeraldSync.copy(alpha = 0.2f),
                                    modifier = Modifier.border(
                                        1.dp,
                                        EmeraldSync.copy(alpha = 0.6f),
                                        RoundedCornerShape(50)
                                    )
                                ) {
                                    Row(
                                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                                        verticalAlignment = Alignment.CenterVertically,
                                        horizontalArrangement = Arrangement.spacedBy(6.dp)
                                    ) {
                                        Icon(
                                            imageVector = Icons.Default.History,
                                            contentDescription = "Keep Most Recent Active",
                                            tint = EmeraldSync,
                                            modifier = Modifier.size(14.dp)
                                        )
                                        Text(
                                            text = "KEEP MOST RECENT FILE ACTIVE",
                                            style = MaterialTheme.typography.labelSmall,
                                            color = EmeraldSync,
                                            fontWeight = FontWeight.Bold
                                        )
                                    }
                                }
                            }
                            Spacer(modifier = Modifier.height(6.dp))
                            Text(
                                text = "Device: $currentDeviceName",
                                style = MaterialTheme.typography.titleLarge,
                                color = MaterialTheme.colorScheme.onSurface
                            )
                        }
                    }

                    Column(
                        modifier = Modifier.padding(16.dp),
                        verticalArrangement = Arrangement.spacedBy(14.dp)
                    ) {
                        // Telemetry Pill Row
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(10.dp)
                        ) {
                            TelemetryMetricTile(
                                label = "SYNC PAIRS",
                                value = "${pairs.size}",
                                subtext = "${devices.size.coerceAtLeast(1)} device(s)",
                                modifier = Modifier.weight(1f)
                            )
                            TelemetryMetricTile(
                                label = "TRACKED FILES",
                                value = "$totalFiles",
                                subtext = SyncViewModel.formatBytes(totalBytes),
                                modifier = Modifier.weight(1f)
                            )
                            TelemetryMetricTile(
                                label = "CONFLICT MODE",
                                value = "Newest",
                                subtext = "SHA-256 + Epoch",
                                modifier = Modifier.weight(1f)
                            )
                        }

                        // Live Sync Progress Banner
                        AnimatedVisibility(visible = transferProgress.isSyncing) {
                            Column(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .background(
                                        MaterialTheme.colorScheme.primaryContainer.copy(alpha = 0.45f),
                                        RoundedCornerShape(14.dp)
                                    )
                                    .padding(12.dp),
                                verticalArrangement = Arrangement.spacedBy(6.dp)
                            ) {
                                Row(
                                    modifier = Modifier.fillMaxWidth(),
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                    verticalAlignment = Alignment.CenterVertically
                                ) {
                                    Text(
                                        text = transferProgress.statusMessage,
                                        style = MaterialTheme.typography.labelLarge,
                                        color = MaterialTheme.colorScheme.onPrimaryContainer
                                    )
                                    Text(
                                        text = "${transferProgress.processedFiles}/${transferProgress.totalFiles}",
                                        style = MaterialTheme.typography.labelMedium,
                                        color = MaterialTheme.colorScheme.primary
                                    )
                                }
                                LinearProgressIndicator(
                                    progress = {
                                        if (transferProgress.totalFiles > 0) {
                                            transferProgress.processedFiles.toFloat() / transferProgress.totalFiles.toFloat()
                                        } else 0.5f
                                    },
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .height(6.dp)
                                        .clip(RoundedCornerShape(50))
                                )
                            }
                        }

                        // Primary Action Buttons
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(10.dp)
                        ) {
                            Button(
                                onClick = onSyncAllNow,
                                enabled = !transferProgress.isSyncing,
                                shape = RoundedCornerShape(14.dp),
                                modifier = Modifier
                                    .weight(1f)
                                    .height(48.dp)
                                    .testTag("sync_all_now_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Default.Sync,
                                    contentDescription = "Sync All Now",
                                    modifier = Modifier.size(18.dp)
                                )
                                Spacer(modifier = Modifier.width(8.dp))
                                Text(
                                    text = "Sync All Now",
                                    style = MaterialTheme.typography.labelLarge
                                )
                            }

                            OutlinedButton(
                                onClick = { showAddPairDialog = true },
                                shape = RoundedCornerShape(14.dp),
                                modifier = Modifier
                                    .weight(1f)
                                    .height(48.dp)
                                    .testTag("new_sync_pair_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Default.Add,
                                    contentDescription = "Add Sync Pair",
                                    modifier = Modifier.size(18.dp)
                                )
                                Spacer(modifier = Modifier.width(6.dp))
                                Text(
                                    text = "Choose Folder / File",
                                    style = MaterialTheme.typography.labelLarge
                                )
                            }
                        }
                    }
                }
            }
        }

        // 2. Loading / Error / Empty states for Sync Pairs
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
                        shape = RoundedCornerShape(16.dp),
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
                        EmptySyncPairsCard(
                            onChooseFolderOrFile = { showAddPairDialog = true },
                            onLoadStarterWorkspaces = onCreateSamplePairs
                        )
                    }
                } else {
                    item {
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically
                        ) {
                            Text(
                                text = "Configured Sync Folders & Files (${pairs.size})",
                                style = MaterialTheme.typography.titleMedium,
                                color = MaterialTheme.colorScheme.onBackground
                            )
                            TextButton(
                                onClick = { showAddPairDialog = true },
                                modifier = Modifier.testTag("header_add_pair_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Default.CreateNewFolder,
                                    contentDescription = "Add Pair",
                                    modifier = Modifier.size(18.dp)
                                )
                                Spacer(modifier = Modifier.width(6.dp))
                                Text("Add Folder/File")
                            }
                        }
                    }

                    items(pairs, key = { it.id }) { pair ->
                        SyncPairCard(
                            pair = pair,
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
            onDismiss = { showAddPairDialog = false },
            onConfirm = { name, uri, targetType, conflictPolicy, direction, autoSync, subfolders ->
                showAddPairDialog = false
                onCreateSyncPair(name, uri, targetType, conflictPolicy, direction, autoSync, subfolders)
            }
        )
    }
}

@Composable
private fun TelemetryMetricTile(
    label: String,
    value: String,
    subtext: String,
    modifier: Modifier = Modifier
) {
    Column(
        modifier = modifier
            .background(
                color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.45f),
                shape = RoundedCornerShape(14.dp)
            )
            .padding(horizontal = 12.dp, vertical = 10.dp)
    ) {
        Text(
            text = label,
            style = MaterialTheme.typography.labelSmall,
            color = MaterialTheme.colorScheme.onSurfaceVariant
        )
        Spacer(modifier = Modifier.height(2.dp))
        Text(
            text = value,
            style = MaterialTheme.typography.titleLarge,
            color = MaterialTheme.colorScheme.primary
        )
        Text(
            text = subtext,
            style = MaterialTheme.typography.bodySmall,
            color = MaterialTheme.colorScheme.onSurfaceVariant,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis
        )
    }
}

@Composable
private fun EmptySyncPairsCard(
    onChooseFolderOrFile: () -> Unit,
    onLoadStarterWorkspaces: () -> Unit
) {
    Card(
        shape = RoundedCornerShape(22.dp),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surface
        ),
        modifier = Modifier
            .fillMaxWidth()
            .border(
                1.dp,
                MaterialTheme.colorScheme.outline.copy(alpha = 0.5f),
                RoundedCornerShape(22.dp)
            )
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .padding(24.dp),
            horizontalAlignment = Alignment.CenterHorizontally,
            verticalArrangement = Arrangement.spacedBy(12.dp)
        ) {
            Box(
                modifier = Modifier
                    .size(56.dp)
                    .clip(CircleShape)
                    .background(MaterialTheme.colorScheme.primaryContainer),
                contentAlignment = Alignment.Center
            ) {
                Icon(
                    imageVector = Icons.Default.FolderOpen,
                    contentDescription = "Choose sync folders",
                    tint = MaterialTheme.colorScheme.onPrimaryContainer,
                    modifier = Modifier.size(28.dp)
                )
            }
            Text(
                text = "Choose Files or Folders to Keep in Sync",
                style = MaterialTheme.typography.titleLarge,
                color = MaterialTheme.colorScheme.onSurface
            )
            Text(
                text = "Select any folder or file from your device storage using Android Storage Access Framework, or initialize two ready-to-sync workspace folders with Keep-Most-Recent conflict resolution enabled.",
                style = MaterialTheme.typography.bodyMedium,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Button(
                    onClick = onChooseFolderOrFile,
                    shape = RoundedCornerShape(14.dp),
                    modifier = Modifier
                        .weight(1f)
                        .height(48.dp)
                        .testTag("empty_choose_folder_button")
                ) {
                    Icon(
                        imageVector = Icons.Default.FolderOpen,
                        contentDescription = null,
                        modifier = Modifier.size(18.dp)
                    )
                    Spacer(modifier = Modifier.width(6.dp))
                    Text("Pick Folder / File")
                }

                OutlinedButton(
                    onClick = onLoadStarterWorkspaces,
                    shape = RoundedCornerShape(14.dp),
                    modifier = Modifier
                        .weight(1f)
                        .height(48.dp)
                        .testTag("empty_seed_workspaces_button")
                ) {
                    Icon(
                        imageVector = Icons.Default.PlayArrow,
                        contentDescription = null,
                        modifier = Modifier.size(18.dp)
                    )
                    Spacer(modifier = Modifier.width(6.dp))
                    Text("Load Demo Folders")
                }
            }
        }
    }
}

@Composable
private fun SyncPairCard(
    pair: SyncPair,
    onSyncNow: () -> Unit,
    onPolicyChanged: (ConflictPolicy) -> Unit,
    onToggleAutoSync: () -> Unit,
    onDelete: () -> Unit,
    onInspectFiles: () -> Unit
) {
    val policy = ConflictPolicy.fromRaw(pair.conflictPolicy)
    val targetType = SyncTargetType.fromRaw(pair.targetType)
    val direction = SyncDirection.fromRaw(pair.syncDirection)
    var showPolicySelector by remember { mutableStateOf(false) }

    Card(
        shape = RoundedCornerShape(20.dp),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surface
        ),
        modifier = Modifier
            .fillMaxWidth()
            .border(
                width = 1.dp,
                color = if (policy == ConflictPolicy.KEEP_MOST_RECENT) {
                    CyanPulse.copy(alpha = 0.45f)
                } else {
                    MaterialTheme.colorScheme.outline.copy(alpha = 0.45f)
                },
                shape = RoundedCornerShape(20.dp)
            )
            .testTag("sync_pair_card_${pair.id}")
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(12.dp)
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
                    Box(
                        modifier = Modifier
                            .size(44.dp)
                            .clip(RoundedCornerShape(12.dp))
                            .background(MaterialTheme.colorScheme.primaryContainer),
                        contentAlignment = Alignment.Center
                    ) {
                        Icon(
                            imageVector = Icons.Default.FolderOpen,
                            contentDescription = pair.name,
                            tint = MaterialTheme.colorScheme.onPrimaryContainer,
                            modifier = Modifier.size(22.dp)
                        )
                    }
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = pair.name,
                            style = MaterialTheme.typography.titleMedium,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                        Text(
                            text = pair.localUri,
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis
                        )
                    }
                }

                IconButton(
                    onClick = onDelete,
                    modifier = Modifier.testTag("delete_pair_${pair.id}")
                ) {
                    Icon(
                        imageVector = Icons.Default.DeleteOutline,
                        contentDescription = "Delete sync pair",
                        tint = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            }

            // Badges Row: Keep Most Recent + Transport + File Stats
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
                            style = MaterialTheme.typography.labelMedium
                        )
                    },
                    leadingIcon = {
                        Icon(
                            imageVector = Icons.Default.History,
                            contentDescription = null,
                            modifier = Modifier.size(16.dp)
                        )
                    },
                    colors = AssistChipDefaults.assistChipColors(
                        containerColor = if (policy == ConflictPolicy.KEEP_MOST_RECENT) {
                            MaterialTheme.colorScheme.secondaryContainer
                        } else {
                            MaterialTheme.colorScheme.surfaceVariant
                        },
                        labelColor = if (policy == ConflictPolicy.KEEP_MOST_RECENT) {
                            MaterialTheme.colorScheme.onSecondaryContainer
                        } else {
                            MaterialTheme.colorScheme.onSurfaceVariant
                        }
                    ),
                    modifier = Modifier.testTag("policy_chip_${pair.id}")
                )

                AssistChip(
                    onClick = onInspectFiles,
                    label = {
                        Text(
                            text = "${targetType.label} • ${direction.label}",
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

                AssistChip(
                    onClick = onInspectFiles,
                    label = {
                        Text(
                            text = "${pair.fileCount} files • ${SyncViewModel.formatBytes(pair.totalBytes)}",
                            style = MaterialTheme.typography.labelSmall
                        )
                    }
                )
            }

            // Expandable Conflict Policy Picker on Card
            AnimatedVisibility(visible = showPolicySelector) {
                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .background(
                            MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.45f),
                            RoundedCornerShape(12.dp)
                        )
                        .padding(12.dp),
                    verticalArrangement = Arrangement.spacedBy(6.dp)
                ) {
                    Text(
                        text = "Conflict Resolution Rule (Tap to change):",
                        style = MaterialTheme.typography.labelLarge,
                        color = MaterialTheme.colorScheme.onSurface
                    )
                    ConflictPolicy.entries.forEach { option ->
                        Row(
                            modifier = Modifier
                                .fillMaxWidth()
                                .clip(RoundedCornerShape(10.dp))
                                .clickable {
                                    onPolicyChanged(option)
                                    showPolicySelector = false
                                }
                                .padding(8.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(10.dp)
                        ) {
                            Icon(
                                imageVector = if (option == policy) {
                                    Icons.Default.CheckCircle
                                } else {
                                    Icons.Default.History
                                },
                                contentDescription = option.label,
                                tint = if (option == policy) EmeraldSync else MaterialTheme.colorScheme.onSurfaceVariant,
                                modifier = Modifier.size(18.dp)
                            )
                            Column(modifier = Modifier.weight(1f)) {
                                Text(
                                    text = option.label,
                                    style = MaterialTheme.typography.titleSmall,
                                    color = MaterialTheme.colorScheme.onSurface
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

            // Bottom Action Bar
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    Switch(
                        checked = pair.autoSync,
                        onCheckedChange = { onToggleAutoSync() },
                        modifier = Modifier.testTag("autosync_switch_${pair.id}")
                    )
                    Column {
                        Text(
                            text = if (pair.autoSync) "Auto-Sync On" else "Manual Sync",
                            style = MaterialTheme.typography.labelLarge,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                        Text(
                            text = "Status: ${pair.lastSyncStatus} (${pair.lastSyncedDeviceName.ifBlank { "Ready" }})",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }

                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    OutlinedButton(
                        onClick = onInspectFiles,
                        shape = RoundedCornerShape(12.dp),
                        contentPadding = PaddingValues(horizontal = 12.dp, vertical = 8.dp),
                        modifier = Modifier.testTag("inspect_files_button_${pair.id}")
                    ) {
                        Icon(
                            imageVector = Icons.Default.Description,
                            contentDescription = "Files",
                            modifier = Modifier.size(16.dp)
                        )
                        Spacer(modifier = Modifier.width(6.dp))
                        Text("Files")
                    }

                    Button(
                        onClick = onSyncNow,
                        shape = RoundedCornerShape(12.dp),
                        contentPadding = PaddingValues(horizontal = 14.dp, vertical = 8.dp),
                        modifier = Modifier.testTag("sync_now_button_${pair.id}")
                    ) {
                        Icon(
                            imageVector = Icons.Default.Sync,
                            contentDescription = "Sync pair now",
                            modifier = Modifier.size(16.dp)
                        )
                        Spacer(modifier = Modifier.width(6.dp))
                        Text("Sync")
                    }
                }
            }
        }
    }
}

@Composable
fun AddSyncPairDialog(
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
    var pairName by remember { mutableStateOf("Shared Documents") }
    var localUri by remember { mutableStateOf("internal://workspace/project_docs") }
    var selectedTargetType by remember { mutableStateOf(SyncTargetType.HYBRID) }
    var selectedPolicy by remember { mutableStateOf(ConflictPolicy.KEEP_MOST_RECENT) }
    var selectedDirection by remember { mutableStateOf(SyncDirection.TWO_WAY) }
    var autoSync by remember { mutableStateOf(true) }
    var includeSubfolders by remember { mutableStateOf(true) }

    // Android Storage Access Framework Folder Picker (Zero storage permissions required)
    val folderPickerLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenDocumentTree()
    ) { uri: Uri? ->
        if (uri != null) {
            try {
                val flags = Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                context.contentResolver.takePersistableUriPermission(uri, flags)
            } catch (_: Exception) {
            }
            localUri = uri.toString()
            val guessedName = uri.lastPathSegment?.substringAfterLast(':')?.substringAfterLast('/')
            if (!guessedName.isNullOrBlank()) {
                pairName = guessedName
            }
        }
    }

    // Android Storage Access Framework Single File Picker
    val filePickerLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenDocument()
    ) { uri: Uri? ->
        if (uri != null) {
            try {
                val flags = Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                context.contentResolver.takePersistableUriPermission(uri, flags)
            } catch (_: Exception) {
            }
            localUri = uri.toString()
            val guessedName = uri.lastPathSegment?.substringAfterLast(':')?.substringAfterLast('/')
            if (!guessedName.isNullOrBlank()) {
                pairName = guessedName
            }
        }
    }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = {
            Text(
                text = "Configure New Sync Folder or File",
                style = MaterialTheme.typography.titleLarge
            )
        },
        text = {
            Column(
                modifier = Modifier.fillMaxWidth(),
                verticalArrangement = Arrangement.spacedBy(12.dp)
            ) {
                OutlinedTextField(
                    value = pairName,
                    onValueChange = { pairName = it },
                    label = { Text("Sync Pair Name") },
                    singleLine = true,
                    modifier = Modifier
                        .fillMaxWidth()
                        .testTag("input_sync_pair_name")
                )

                Text(
                    text = "Select Source Folder or File:",
                    style = MaterialTheme.typography.labelLarge
                )

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    OutlinedButton(
                        onClick = { folderPickerLauncher.launch(null) },
                        modifier = Modifier
                            .weight(1f)
                            .testTag("pick_saf_folder_button")
                    ) {
                        Icon(
                            imageVector = Icons.Default.FolderOpen,
                            contentDescription = "Pick Device Folder",
                            modifier = Modifier.size(16.dp)
                        )
                        Spacer(modifier = Modifier.width(6.dp))
                        Text("Pick Folder")
                    }

                    OutlinedButton(
                        onClick = { filePickerLauncher.launch(arrayOf("*/*")) },
                        modifier = Modifier
                            .weight(1f)
                            .testTag("pick_saf_file_button")
                    ) {
                        Icon(
                            imageVector = Icons.Default.FileOpen,
                            contentDescription = "Pick Device File",
                            modifier = Modifier.size(16.dp)
                        )
                        Spacer(modifier = Modifier.width(6.dp))
                        Text("Pick File")
                    }
                }

                // Quick Workspace Presets
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .horizontalScroll(rememberScrollState()),
                    horizontalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    FilterChip(
                        selected = localUri == "internal://workspace/project_docs",
                        onClick = {
                            localUri = "internal://workspace/project_docs"
                            pairName = "Project Docs Vault"
                        },
                        label = { Text("Workspace: Project Docs") }
                    )
                    FilterChip(
                        selected = localUri == "internal://workspace/field_captures",
                        onClick = {
                            localUri = "internal://workspace/field_captures"
                            pairName = "Field Telemetry Folder"
                        },
                        label = { Text("Workspace: Field Captures") }
                    )
                }

                Text(
                    text = "Path/URI: $localUri",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.primary,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis
                )

                Text(
                    text = "Conflict Resolution Policy:",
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

                Text(
                    text = "Transfer Transport Mode:",
                    style = MaterialTheme.typography.labelLarge
                )

                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .horizontalScroll(rememberScrollState()),
                    horizontalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    SyncTargetType.entries.forEach { target ->
                        FilterChip(
                            selected = selectedTargetType == target,
                            onClick = { selectedTargetType = target },
                            label = { Text(target.label) }
                        )
                    }
                }
            }
        },
        confirmButton = {
            Button(
                onClick = {
                    onConfirm(
                        pairName.ifBlank { "Synced Folder" },
                        localUri,
                        selectedTargetType,
                        selectedPolicy,
                        selectedDirection,
                        autoSync,
                        includeSubfolders
                    )
                },
                modifier = Modifier.testTag("confirm_create_pair_button")
            ) {
                Text("Create & Sync")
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
// TAB 2: FILE EXPLORER & "KEEP MOST RECENT FILE" CONFLICT TEST LAB
// ============================================================================

@Composable
fun FileExplorerAndConflictLabTab(
    syncPairsState: UiState<List<SyncPair>>,
    cloudFilesState: UiState<List<CloudSyncFile>>,
    localWatchedFiles: List<LocalWatchedFileEntity>,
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
    val cloudFiles = (cloudFilesState as? UiState.Success)?.data.orEmpty()
        .filter { activePair == null || it.pairId == activePair.id }

    var editingFile by remember { mutableStateOf<CloudSyncFile?>(null) }
    var showCreateFileModal by remember { mutableStateOf(false) }

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .testTag("file_explorer_list"),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp)
    ) {
        item {
            Card(
                shape = RoundedCornerShape(20.dp),
                colors = CardDefaults.cardColors(
                    containerColor = MaterialTheme.colorScheme.surface
                ),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        1.dp,
                        MaterialTheme.colorScheme.outline.copy(alpha = 0.5f),
                        RoundedCornerShape(20.dp)
                    )
            ) {
                Column(
                    modifier = Modifier.padding(16.dp),
                    verticalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    Text(
                        text = "Synced File Explorer & Keep-Most-Recent Lab",
                        style = MaterialTheme.typography.titleLarge,
                        color = MaterialTheme.colorScheme.onSurface
                    )
                    Text(
                        text = "Inspect real-time file checksums, modification timestamps, and content across your synced folders. Tap any file to edit its content or simulate an older/newer edit from another device to verify Keep-Most-Recent conflict resolution.",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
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
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.spacedBy(10.dp)
                            ) {
                                Button(
                                    onClick = { showCreateFileModal = true },
                                    shape = RoundedCornerShape(12.dp),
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
                                    Text("Create / Edit File")
                                }

                                OutlinedButton(
                                    onClick = { onSyncPairNow(activePair) },
                                    shape = RoundedCornerShape(12.dp),
                                    modifier = Modifier.weight(1f)
                                ) {
                                    Icon(
                                        imageVector = Icons.Default.Sync,
                                        contentDescription = "Verify Hashes",
                                        modifier = Modifier.size(18.dp)
                                    )
                                    Spacer(modifier = Modifier.width(6.dp))
                                    Text("Re-Verify Folder")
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
                    text = "Create or load a Sync Pair in the 'Sync Pairs' tab first to inspect and edit synchronized files.",
                    style = MaterialTheme.typography.bodyMedium,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    modifier = Modifier.padding(16.dp)
                )
            }
        } else if (cloudFiles.isEmpty()) {
            item {
                Card(
                    shape = RoundedCornerShape(16.dp),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Column(
                        modifier = Modifier.padding(20.dp),
                        horizontalAlignment = Alignment.CenterHorizontally,
                        verticalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        Text(
                            text = "No files indexed yet for '${activePair.name}'",
                            style = MaterialTheme.typography.titleMedium
                        )
                        Button(onClick = { onSyncPairNow(activePair) }) {
                            Text("Scan & Index Files Now")
                        }
                    }
                }
            }
        } else {
            items(cloudFiles, key = { it.id }) { file ->
                val localMatch = localWatchedFiles.firstOrNull {
                    it.pairId == file.pairId && it.relativePath == file.relativePath
                }
                SyncedFileItemCard(
                    file = file,
                    localMatch = localMatch,
                    onEditOrTestConflict = { editingFile = file }
                )
            }
        }
    }

    if (editingFile != null && activePair != null) {
        val target = editingFile!!
        FileRevisionAndConflictDialog(
            pair = activePair,
            initialFileName = target.fileName,
            initialRelativePath = target.relativePath,
            initialContent = target.contentPreview,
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
            initialFileName = "notes_${System.currentTimeMillis() % 1000}.md",
            initialRelativePath = "notes_${System.currentTimeMillis() % 1000}.md",
            initialContent = "# Synced Note\nEdited at ${SyncViewModel.formatEpochMs(System.currentTimeMillis())}",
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
    localMatch: LocalWatchedFileEntity?,
    onEditOrTestConflict: () -> Unit
) {
    val inSync = localMatch == null || localMatch.sha256Hash == file.sha256Hash
    Card(
        shape = RoundedCornerShape(18.dp),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surface
        ),
        modifier = Modifier
            .fillMaxWidth()
            .border(
                1.dp,
                if (inSync) MaterialTheme.colorScheme.outline.copy(alpha = 0.4f) else AmberConflict,
                RoundedCornerShape(18.dp)
            )
            .clickable { onEditOrTestConflict() }
            .testTag("synced_file_card_${file.fileName}")
    ) {
        Column(
            modifier = Modifier.padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)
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
                        imageVector = Icons.Default.Description,
                        contentDescription = file.fileName,
                        tint = MaterialTheme.colorScheme.primary,
                        modifier = Modifier.size(22.dp)
                    )
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = file.relativePath,
                            style = MaterialTheme.typography.titleSmall,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                        Text(
                            text = "${SyncViewModel.formatBytes(file.sizeBytes)} • Rev v${file.version} • Most Recent Winner: ${file.sourceDeviceName}",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }

                IconButton(onClick = onEditOrTestConflict) {
                    Icon(
                        imageVector = Icons.Default.EditNote,
                        contentDescription = "Edit or test conflict",
                        tint = MaterialTheme.colorScheme.primary
                    )
                }
            }

            // Monospace Timestamp + SHA-256 Digest Strip
            Surface(
                shape = RoundedCornerShape(10.dp),
                color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.55f),
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.padding(10.dp)) {
                    Text(
                        text = "MODIFIED: ${SyncViewModel.formatEpochMs(file.lastModifiedEpochMs)} (${file.lastModifiedEpochMs} ms)",
                        style = MaterialTheme.typography.labelMedium,
                        color = EmeraldSync
                    )
                    Text(
                        text = "SHA-256 : ${file.sha256Hash.take(32)}…",
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            }

            if (file.contentPreview.isNotBlank()) {
                Text(
                    text = file.contentPreview.take(180),
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    maxLines = 3,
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
                    text = "Sync Pair: ${pair.name} (${ConflictPolicy.fromRaw(pair.conflictPolicy).label})",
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
                    text = "Timestamp & Device Origin Mode:",
                    style = MaterialTheme.typography.labelLarge
                )

                FilterChip(
                    selected = originMode == "LOCAL_NOW",
                    onClick = { originMode = "LOCAL_NOW" },
                    label = { Text("Edit Locally on This Device (Timestamp = Now)") },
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
                    val cleanName = fileName.trim().ifBlank { "note.txt" }
                    val rel = if (initialRelativePath.contains("/")) {
                        initialRelativePath.substringBeforeLast("/") + "/" + cleanName
                    } else {
                        cleanName
                    }
                    onSubmit(rel, cleanName, content, originMode)
                },
                modifier = Modifier.testTag("apply_file_revision_button")
            ) {
                Text("Save & Run Keep-Most-Recent")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("Cancel")
            }
        }
    )
}
