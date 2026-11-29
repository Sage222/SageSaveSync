package com.example.ui

import android.Manifest
import android.content.Intent
import android.net.Uri
import android.os.Build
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
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.Send
import androidx.compose.material.icons.filled.CheckCircle
import androidx.compose.material.icons.filled.Clear
import androidx.compose.material.icons.filled.CloudQueue
import androidx.compose.material.icons.filled.DeleteSweep
import androidx.compose.material.icons.filled.Devices
import androidx.compose.material.icons.filled.Download
import androidx.compose.material.icons.filled.ErrorOutline
import androidx.compose.material.icons.filled.History
import androidx.compose.material.icons.filled.Info
import androidx.compose.material.icons.filled.PhoneAndroid
import androidx.compose.material.icons.filled.Radar
import androidx.compose.material.icons.filled.Router
import androidx.compose.material.icons.filled.Search
import androidx.compose.material.icons.filled.Share
import androidx.compose.material.icons.filled.WarningAmber
import androidx.compose.material.icons.filled.WifiTethering
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.FilterChip
import androidx.compose.material3.FilterChipDefaults
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.data.CloudSyncLog
import com.example.data.LocalSyncLogEntity
import com.example.data.SyncDevice
import com.example.data.SyncPair
import com.example.data.UiState
import com.example.data.WifiDirectPeerUi
import com.example.data.WifiDirectState
import com.example.ui.theme.AmberConflict
import com.example.ui.theme.CoralError
import com.example.ui.theme.CyanPulse
import com.example.ui.theme.EmeraldSync
import com.example.ui.theme.VioletDirect

// ============================================================================
// TAB 3: WI-FI DIRECT P2P & MULTI-DEVICE FLEET
// ============================================================================

@Composable
fun WifiDirectAndPeersTab(
    wifiState: WifiDirectState,
    devicesState: UiState<List<SyncDevice>>,
    syncPairsState: UiState<List<SyncPair>>,
    currentDeviceId: String,
    currentDeviceName: String,
    onScanWifiDirectPeers: () -> Unit,
    onConnectWifiDirectPeer: (WifiDirectPeerUi) -> Unit,
    onStartSocketServer: () -> Unit,
    onPushPairOverSocket: (SyncPair, String) -> Unit
) {
    val pairs = (syncPairsState as? UiState.Success)?.data.orEmpty()
    val cloudDevices = (devicesState as? UiState.Success)?.data.orEmpty()
    var targetIpInput by remember(wifiState.groupOwnerIp, wifiState.localIpAddress) {
        mutableStateOf(wifiState.groupOwnerIp ?: wifiState.localIpAddress)
    }
    var selectedPairForPush by remember(pairs) {
        mutableStateOf(pairs.firstOrNull())
    }

    val p2pPermissionsLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.RequestMultiplePermissions()
    ) { _ ->
        onScanWifiDirectPeers()
    }

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .testTag("wifi_direct_list"),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(16.dp)
    ) {
        // 1. Wi-Fi Direct Radio & TCP Socket Control Center
        item {
            Card(
                shape = RoundedCornerShape(22.dp),
                colors = CardDefaults.cardColors(
                    containerColor = MaterialTheme.colorScheme.surface
                ),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        1.dp,
                        VioletDirect.copy(alpha = 0.5f),
                        RoundedCornerShape(22.dp)
                    )
            ) {
                Column(
                    modifier = Modifier.padding(18.dp),
                    verticalArrangement = Arrangement.spacedBy(14.dp)
                ) {
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(12.dp)
                    ) {
                        Box(
                            modifier = Modifier
                                .size(46.dp)
                                .clip(CircleShape)
                                .background(MaterialTheme.colorScheme.tertiaryContainer),
                            contentAlignment = Alignment.Center
                        ) {
                            Icon(
                                imageVector = Icons.Default.WifiTethering,
                                contentDescription = "Wi-Fi Direct",
                                tint = MaterialTheme.colorScheme.onTertiaryContainer,
                                modifier = Modifier.size(24.dp)
                            )
                        }
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = "Wi-Fi Direct & Local TCP P2P",
                                style = MaterialTheme.typography.titleLarge,
                                color = MaterialTheme.colorScheme.onSurface
                            )
                            Text(
                                text = wifiState.connectionStatus,
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                        }
                    }

                    // Local Endpoint Telemetry Pill
                    Surface(
                        shape = RoundedCornerShape(14.dp),
                        color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.55f),
                        modifier = Modifier.fillMaxWidth()
                    ) {
                        Row(
                            modifier = Modifier.padding(12.dp),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically
                        ) {
                            Column {
                                Text(
                                    text = "THIS DEVICE P2P ENDPOINT",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                                Text(
                                    text = "${wifiState.localIpAddress}:${wifiState.socketPort}",
                                    style = MaterialTheme.typography.titleMedium,
                                    color = CyanPulse
                                )
                            }
                            Surface(
                                shape = RoundedCornerShape(50),
                                color = if (wifiState.isSocketServerRunning) {
                                    EmeraldSync.copy(alpha = 0.2f)
                                } else {
                                    MaterialTheme.colorScheme.surface
                                }
                            ) {
                                Text(
                                    text = if (wifiState.isSocketServerRunning) "LISTENING :8988" else "SERVER STANDBY",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = if (wifiState.isSocketServerRunning) EmeraldSync else MaterialTheme.colorScheme.onSurfaceVariant,
                                    modifier = Modifier.padding(horizontal = 10.dp, vertical = 5.dp)
                                )
                            }
                        }
                    }

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        Button(
                            onClick = {
                                val perms = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                                    arrayOf(Manifest.permission.NEARBY_WIFI_DEVICES)
                                } else {
                                    arrayOf(
                                        Manifest.permission.ACCESS_FINE_LOCATION,
                                        Manifest.permission.ACCESS_COARSE_LOCATION
                                    )
                                }
                                p2pPermissionsLauncher.launch(perms)
                            },
                            shape = RoundedCornerShape(14.dp),
                            modifier = Modifier
                                .weight(1f)
                                .height(48.dp)
                                .testTag("scan_wifi_direct_button")
                        ) {
                            Icon(
                                imageVector = Icons.Default.Radar,
                                contentDescription = "Scan Peers",
                                modifier = Modifier.size(18.dp)
                            )
                            Spacer(modifier = Modifier.width(6.dp))
                            Text("Scan P2P Peers")
                        }

                        OutlinedButton(
                            onClick = onStartSocketServer,
                            enabled = !wifiState.isSocketServerRunning,
                            shape = RoundedCornerShape(14.dp),
                            modifier = Modifier
                                .weight(1f)
                                .height(48.dp)
                                .testTag("host_p2p_socket_button")
                        ) {
                            Icon(
                                imageVector = Icons.Default.Router,
                                contentDescription = "Host Socket",
                                modifier = Modifier.size(18.dp)
                            )
                            Spacer(modifier = Modifier.width(6.dp))
                            Text(if (wifiState.isSocketServerRunning) "Socket Active" else "Host P2P Socket")
                        }
                    }
                }
            }
        }

        // 2. Direct Socket Folder Push Card
        item {
            Card(
                shape = RoundedCornerShape(20.dp),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        1.dp,
                        MaterialTheme.colorScheme.outline.copy(alpha = 0.45f),
                        RoundedCornerShape(20.dp)
                    )
            ) {
                Column(
                    modifier = Modifier.padding(16.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp)
                ) {
                    Text(
                        text = "Direct Peer-to-Peer Folder Transfer (TCP :8988)",
                        style = MaterialTheme.typography.titleMedium,
                        color = MaterialTheme.colorScheme.onSurface
                    )
                    Text(
                        text = "Enter the Wi-Fi Direct Group Owner IP (192.168.49.1) or local LAN IP of another device running SageSaveSync with 'Host P2P Socket' active. The receiver automatically applies Keep-Most-Recent conflict resolution.",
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
                                    selected = selectedPairForPush?.id == pair.id,
                                    onClick = { selectedPairForPush = pair },
                                    label = { Text(pair.name) }
                                )
                            }
                        }
                    }

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(10.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        OutlinedTextField(
                            value = targetIpInput,
                            onValueChange = { targetIpInput = it },
                            label = { Text("Peer IPv4 Address") },
                            singleLine = true,
                            modifier = Modifier
                                .weight(1f)
                                .testTag("p2p_target_ip_input")
                        )

                        Button(
                            onClick = {
                                val targetPair = selectedPairForPush ?: pairs.firstOrNull()
                                if (targetPair != null && targetIpInput.isNotBlank()) {
                                    onPushPairOverSocket(targetPair, targetIpInput)
                                }
                            },
                            enabled = pairs.isNotEmpty() && targetIpInput.isNotBlank(),
                            shape = RoundedCornerShape(14.dp),
                            modifier = Modifier
                                .height(54.dp)
                                .testTag("p2p_send_folder_button")
                        ) {
                            Icon(
                                imageVector = Icons.AutoMirrored.Filled.Send,
                                contentDescription = "Send over P2P Socket",
                                modifier = Modifier.size(18.dp)
                            )
                            Spacer(modifier = Modifier.width(6.dp))
                            Text("Push P2P")
                        }
                    }
                }
            }
        }

        // 3. Discovered Wi-Fi Direct Radio Peers
        if (wifiState.peers.isNotEmpty()) {
            item {
                Text(
                    text = "Nearby Wi-Fi Direct Peers (${wifiState.peers.size})",
                    style = MaterialTheme.typography.titleMedium,
                    color = MaterialTheme.colorScheme.onBackground
                )
            }
            items(wifiState.peers, key = { it.deviceAddress }) { peer ->
                Card(
                    shape = RoundedCornerShape(16.dp),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(14.dp),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = peer.deviceName,
                                style = MaterialTheme.typography.titleSmall
                            )
                            Text(
                                text = "${peer.deviceAddress} • ${peer.statusText}",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                        }
                        Button(onClick = { onConnectWifiDirectPeer(peer) }) {
                            Text("Connect")
                        }
                    }
                }
            }
        }

        // 4. Registered Cloud + P2P Multi-Device Fleet
        item {
            Text(
                text = "Synchronized Device Fleet (${cloudDevices.size.coerceAtLeast(1)})",
                style = MaterialTheme.typography.titleMedium,
                color = MaterialTheme.colorScheme.onBackground
            )
        }

        items(cloudDevices, key = { it.id }) { device ->
            val isThisDevice = device.id == currentDeviceId || device.deviceName == currentDeviceName
            Card(
                shape = RoundedCornerShape(18.dp),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        1.dp,
                        if (isThisDevice) CyanPulse.copy(alpha = 0.5f) else MaterialTheme.colorScheme.outline.copy(alpha = 0.35f),
                        RoundedCornerShape(18.dp)
                    )
            ) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(16.dp),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(12.dp),
                        modifier = Modifier.weight(1f)
                    ) {
                        Box(
                            modifier = Modifier
                                .size(42.dp)
                                .clip(CircleShape)
                                .background(MaterialTheme.colorScheme.primaryContainer),
                            contentAlignment = Alignment.Center
                        ) {
                            Icon(
                                imageVector = if (isThisDevice) Icons.Default.PhoneAndroid else Icons.Default.Devices,
                                contentDescription = device.deviceName,
                                tint = MaterialTheme.colorScheme.onPrimaryContainer,
                                modifier = Modifier.size(22.dp)
                            )
                        }
                        Column(modifier = Modifier.weight(1f)) {
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(8.dp)
                            ) {
                                Text(
                                    text = device.deviceName,
                                    style = MaterialTheme.typography.titleSmall,
                                    color = MaterialTheme.colorScheme.onSurface
                                )
                                if (isThisDevice) {
                                    Surface(
                                        shape = RoundedCornerShape(50),
                                        color = MaterialTheme.colorScheme.primaryContainer
                                    ) {
                                        Text(
                                            text = "THIS APK",
                                            style = MaterialTheme.typography.labelSmall,
                                            color = MaterialTheme.colorScheme.onPrimaryContainer,
                                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 2.dp)
                                        )
                                    }
                                }
                            }
                            Text(
                                text = "IP: ${device.ipAddress.ifBlank { "Dynamic" }} • ${device.syncedFilesCount} synced files • ${device.transportMode}",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                        }
                    }

                    if (!isThisDevice && device.ipAddress.isNotBlank()) {
                        OutlinedButton(
                            onClick = { targetIpInput = device.ipAddress },
                            shape = RoundedCornerShape(10.dp)
                        ) {
                            Text("Use IP")
                        }
                    }
                }
            }
        }
    }
}

// ============================================================================
// TAB 4: FULL SEARCHABLE & EXPORTABLE AUDIT LOGGING CONSOLE
// ============================================================================

private data class UnifiedAuditLogItem(
    val key: String,
    val pairName: String,
    val level: String,
    val transport: String,
    val action: String,
    val fileName: String,
    val details: String,
    val deviceName: String,
    val bytesTransferred: Long,
    val timestampText: String,
    val sortEpochMs: Long
)

@Composable
fun FullAuditLogsTab(
    localLogs: List<LocalSyncLogEntity>,
    cloudLogsState: UiState<List<CloudSyncLog>>,
    selectedLevelFilter: String,
    selectedTransportFilter: String,
    searchQuery: String,
    onSelectLevelFilter: (String) -> Unit,
    onSelectTransportFilter: (String) -> Unit,
    onSearchQueryChange: (String) -> Unit,
    onClearLocalLogs: () -> Unit,
    onBuildExportReport: () -> String
) {
    val context = LocalContext.current
    var showCloudStream by remember { mutableStateOf(true) }

    // SAF CreateDocument launcher for zero-permission log file export
    val exportFileLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.CreateDocument("text/plain")
    ) { uri: Uri? ->
        if (uri != null) {
            try {
                val report = onBuildExportReport()
                context.contentResolver.openOutputStream(uri, "wt")?.use { out ->
                    out.write(report.toByteArray(Charsets.UTF_8))
                }
            } catch (_: Exception) {
            }
        }
    }

    val cloudLogs = (cloudLogsState as? UiState.Success)?.data.orEmpty()

    val unifiedLogs = remember(localLogs, cloudLogs, showCloudStream, selectedLevelFilter, selectedTransportFilter, searchQuery) {
        val rawItems = if (showCloudStream && cloudLogs.isNotEmpty()) {
            cloudLogs.map { c ->
                val epochMs = (c.createdAt?.seconds ?: 0L) * 1000L + (c.createdAt?.nanoseconds ?: 0) / 1_000_000L
                UnifiedAuditLogItem(
                    key = "cloud_${c.id}",
                    pairName = c.pairName,
                    level = c.level,
                    transport = c.transport,
                    action = c.action,
                    fileName = c.fileName,
                    details = c.details,
                    deviceName = c.deviceName,
                    bytesTransferred = c.bytesTransferred,
                    timestampText = SyncViewModel.formatEpochMs(if (epochMs > 0L) epochMs else System.currentTimeMillis()),
                    sortEpochMs = if (epochMs > 0L) epochMs else System.currentTimeMillis()
                )
            }
        } else {
            localLogs.map { l ->
                UnifiedAuditLogItem(
                    key = "local_${l.localId}",
                    pairName = l.pairName,
                    level = l.level,
                    transport = l.transport,
                    action = l.action,
                    fileName = l.fileName,
                    details = l.details,
                    deviceName = l.deviceName,
                    bytesTransferred = l.bytesTransferred,
                    timestampText = SyncViewModel.formatEpochMs(l.timestampEpochMs),
                    sortEpochMs = l.timestampEpochMs
                )
            }
        }

        rawItems
            .filter { item ->
                (selectedLevelFilter == "ALL" || item.level == selectedLevelFilter) &&
                    (selectedTransportFilter == "ALL" || item.transport == selectedTransportFilter) &&
                    (searchQuery.isBlank() ||
                        item.fileName.contains(searchQuery, ignoreCase = true) ||
                        item.details.contains(searchQuery, ignoreCase = true) ||
                        item.action.contains(searchQuery, ignoreCase = true) ||
                        item.pairName.contains(searchQuery, ignoreCase = true) ||
                        item.deviceName.contains(searchQuery, ignoreCase = true))
            }
            .sortedByDescending { it.sortEpochMs }
    }

    val conflictCount = unifiedLogs.count { it.level == "CONFLICT" }
    val totalBytesLogged = unifiedLogs.sumOf { it.bytesTransferred }

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .testTag("audit_logs_list"),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp)
    ) {
        // 1. Audit Log Telemetry Header & Export Bar
        item {
            Card(
                shape = RoundedCornerShape(22.dp),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                modifier = Modifier
                    .fillMaxWidth()
                    .border(
                        1.dp,
                        MaterialTheme.colorScheme.outline.copy(alpha = 0.5f),
                        RoundedCornerShape(22.dp)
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
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = "Full Synchronization Audit Logs",
                                style = MaterialTheme.typography.titleLarge,
                                color = MaterialTheme.colorScheme.onSurface
                            )
                            Text(
                                text = "${unifiedLogs.size} events • $conflictCount Keep-Most-Recent decisions • ${SyncViewModel.formatBytes(totalBytesLogged)} logged",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.primary
                            )
                        }

                        Row(horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                            IconButton(
                                onClick = {
                                    exportFileLauncher.launch("sagesavesync_audit_log_${System.currentTimeMillis() / 1000}.txt")
                                },
                                modifier = Modifier.testTag("export_audit_logs_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Default.Download,
                                    contentDescription = "Export log file",
                                    tint = MaterialTheme.colorScheme.primary
                                )
                            }

                            IconButton(
                                onClick = {
                                    val report = onBuildExportReport()
                                    val shareIntent = Intent(Intent.ACTION_SEND).apply {
                                        type = "text/plain"
                                        putExtra(Intent.EXTRA_SUBJECT, "SageSaveSync Audit Log Export")
                                        putExtra(Intent.EXTRA_TEXT, report)
                                    }
                                    context.startActivity(Intent.createChooser(shareIntent, "Share SageSaveSync Logs"))
                                },
                                modifier = Modifier.testTag("share_audit_logs_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Default.Share,
                                    contentDescription = "Share logs",
                                    tint = MaterialTheme.colorScheme.primary
                                )
                            }

                            IconButton(
                                onClick = onClearLocalLogs,
                                modifier = Modifier.testTag("clear_local_logs_button")
                            ) {
                                Icon(
                                    imageVector = Icons.Default.DeleteSweep,
                                    contentDescription = "Clear local logs",
                                    tint = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                            }
                        }
                    }

                    // Search Bar
                    OutlinedTextField(
                        value = searchQuery,
                        onValueChange = onSearchQueryChange,
                        label = { Text("Search filename, SHA-256 hash, device, or action...") },
                        leadingIcon = {
                            Icon(
                                imageVector = Icons.Default.Search,
                                contentDescription = "Search logs"
                            )
                        },
                        trailingIcon = if (searchQuery.isNotBlank()) {
                            {
                                IconButton(onClick = { onSearchQueryChange("") }) {
                                    Icon(
                                        imageVector = Icons.Default.Clear,
                                        contentDescription = "Clear search"
                                    )
                                }
                            }
                        } else null,
                        singleLine = true,
                        shape = RoundedCornerShape(14.dp),
                        modifier = Modifier
                            .fillMaxWidth()
                            .testTag("log_search_input")
                    )

                    // Source Toggle (Multi-Device Cloud Stream vs Local Room DB)
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .horizontalScroll(rememberScrollState()),
                        horizontalArrangement = Arrangement.spacedBy(8.dp)
                    ) {
                        FilterChip(
                            selected = showCloudStream,
                            onClick = { showCloudStream = true },
                            label = { Text("Multi-Device Cloud Log (${cloudLogs.size})") },
                            leadingIcon = {
                                Icon(
                                    imageVector = Icons.Default.CloudQueue,
                                    contentDescription = null,
                                    modifier = Modifier.size(16.dp)
                                )
                            }
                        )
                        FilterChip(
                            selected = !showCloudStream,
                            onClick = { showCloudStream = false },
                            label = { Text("On-Device Room Log (${localLogs.size})") },
                            leadingIcon = {
                                Icon(
                                    imageVector = Icons.Default.PhoneAndroid,
                                    contentDescription = null,
                                    modifier = Modifier.size(16.dp)
                                )
                            }
                        )
                    }

                    // Severity Filter Chips
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .horizontalScroll(rememberScrollState()),
                        horizontalArrangement = Arrangement.spacedBy(8.dp)
                    ) {
                        listOf("ALL", "CONFLICT", "SUCCESS", "INFO", "WARN", "ERROR").forEach { lvl ->
                            FilterChip(
                                selected = selectedLevelFilter == lvl,
                                onClick = { onSelectLevelFilter(lvl) },
                                label = {
                                    Text(
                                        text = if (lvl == "CONFLICT") "CONFLICT (Keep Recent)" else lvl,
                                        style = MaterialTheme.typography.labelSmall
                                    )
                                },
                                colors = FilterChipDefaults.filterChipColors(
                                    selectedContainerColor = when (lvl) {
                                        "CONFLICT" -> AmberConflict.copy(alpha = 0.25f)
                                        "SUCCESS" -> EmeraldSync.copy(alpha = 0.25f)
                                        "ERROR" -> CoralError.copy(alpha = 0.25f)
                                        else -> MaterialTheme.colorScheme.primaryContainer
                                    }
                                ),
                                modifier = Modifier.testTag("log_filter_level_$lvl")
                            )
                        }
                    }

                    // Transport Filter Chips
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .horizontalScroll(rememberScrollState()),
                        horizontalArrangement = Arrangement.spacedBy(8.dp)
                    ) {
                        listOf("ALL", "CLOUD", "WIFI_DIRECT", "LOCAL_ENGINE").forEach { tr ->
                            FilterChip(
                                selected = selectedTransportFilter == tr,
                                onClick = { onSelectTransportFilter(tr) },
                                label = {
                                    Text(
                                        text = when (tr) {
                                            "ALL" -> "All Transports"
                                            "CLOUD" -> "Cloud Sync"
                                            "WIFI_DIRECT" -> "Wi-Fi Direct P2P"
                                            else -> "Local Engine"
                                        },
                                        style = MaterialTheme.typography.labelSmall
                                    )
                                }
                            )
                        }
                    }
                }
            }
        }

        if (unifiedLogs.isEmpty()) {
            item {
                Card(
                    shape = RoundedCornerShape(18.dp),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(24.dp),
                        horizontalAlignment = Alignment.CenterHorizontally,
                        verticalArrangement = Arrangement.spacedBy(8.dp)
                    ) {
                        Icon(
                            imageVector = Icons.Default.History,
                            contentDescription = "No matching logs",
                            tint = MaterialTheme.colorScheme.onSurfaceVariant,
                            modifier = Modifier.size(32.dp)
                        )
                        Text(
                            text = "No Audit Log Entries Match Filter",
                            style = MaterialTheme.typography.titleMedium
                        )
                        Text(
                            text = "Run a sync operation or adjust the level/transport filters above to inspect detailed transfer & Keep-Most-Recent conflict telemetry.",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }
            }
        } else {
            items(unifiedLogs, key = { it.key }) { logItem ->
                AuditLogEntryCard(item = logItem)
            }
        }
    }
}

@Composable
private fun AuditLogEntryCard(item: UnifiedAuditLogItem) {
    var expanded by remember { mutableStateOf(item.level == "CONFLICT") }

    val badgeColor: Color = when (item.level) {
        "CONFLICT" -> AmberConflict
        "SUCCESS" -> EmeraldSync
        "ERROR" -> CoralError
        "WARN" -> AmberConflict
        else -> CyanPulse
    }

    val levelIcon = when (item.level) {
        "CONFLICT" -> Icons.Default.History
        "SUCCESS" -> Icons.Default.CheckCircle
        "ERROR" -> Icons.Default.ErrorOutline
        "WARN" -> Icons.Default.WarningAmber
        else -> Icons.Default.Info
    }

    Card(
        shape = RoundedCornerShape(16.dp),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.surface
        ),
        modifier = Modifier
            .fillMaxWidth()
            .border(
                width = 1.dp,
                color = badgeColor.copy(alpha = if (item.level == "CONFLICT") 0.65f else 0.3f),
                shape = RoundedCornerShape(16.dp)
            )
            .clickable { expanded = !expanded }
    ) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    modifier = Modifier.weight(1f)
                ) {
                    Icon(
                        imageVector = levelIcon,
                        contentDescription = item.level,
                        tint = badgeColor,
                        modifier = Modifier.size(18.dp)
                    )
                    Surface(
                        shape = RoundedCornerShape(6.dp),
                        color = badgeColor.copy(alpha = 0.18f)
                    ) {
                        Text(
                            text = item.action,
                            style = MaterialTheme.typography.labelSmall,
                            color = badgeColor,
                            fontWeight = FontWeight.Bold,
                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp)
                        )
                    }
                    Surface(
                        shape = RoundedCornerShape(6.dp),
                        color = MaterialTheme.colorScheme.surfaceVariant
                    ) {
                        Text(
                            text = item.transport,
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            modifier = Modifier.padding(horizontal = 6.dp, vertical = 3.dp)
                        )
                    }
                }

                Text(
                    text = item.timestampText.substringAfter(' '),
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )
            }

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Text(
                    text = "${item.pairName} • ${item.fileName.ifBlank { "*" }}",
                    style = MaterialTheme.typography.titleSmall,
                    color = MaterialTheme.colorScheme.onSurface,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                    modifier = Modifier.weight(1f)
                )
                if (item.bytesTransferred > 0L) {
                    Text(
                        text = SyncViewModel.formatBytes(item.bytesTransferred),
                        style = MaterialTheme.typography.labelMedium,
                        color = EmeraldSync
                    )
                }
            }

            Text(
                text = item.details,
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
                maxLines = if (expanded) 12 else 2,
                overflow = TextOverflow.Ellipsis
            )

            AnimatedVisibility(visible = expanded) {
                Surface(
                    shape = RoundedCornerShape(10.dp),
                    color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.55f),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Column(
                        modifier = Modifier.padding(10.dp),
                        verticalArrangement = Arrangement.spacedBy(3.dp)
                    ) {
                        Text(
                            text = "TIMESTAMP : ${item.timestampText}",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                        Text(
                            text = "DEVICE    : ${item.deviceName}",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                        Text(
                            text = "TRANSPORT : ${item.transport} | SEVERITY: ${item.level}",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }
            }
        }
    }
}
