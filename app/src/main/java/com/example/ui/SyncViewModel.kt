package com.example.ui

import android.util.Log
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.example.data.CloudSyncFile
import com.example.data.CloudSyncLog
import com.example.data.ConflictPolicy
import com.example.data.LocalSyncDao
import com.example.data.LocalSyncLogEntity
import com.example.data.LocalWatchedFileEntity
import com.example.data.ScannedFileItem
import com.example.data.SyncCloudRepository
import com.example.data.SyncDevice
import com.example.data.SyncDirection
import com.example.data.SyncPair
import com.example.data.SyncTargetType
import com.example.data.UiState
import com.example.data.WifiDirectAndFileEngine
import com.example.data.WifiDirectPeerUi
import com.example.data.WifiDirectState
import com.google.firebase.firestore.FirebaseFirestoreException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

data class ActiveTransferProgress(
    val isSyncing: Boolean = false,
    val currentPairName: String = "",
    val currentFileName: String = "",
    val processedFiles: Int = 0,
    val totalFiles: Int = 0,
    val conflictsResolvedKeepRecent: Int = 0,
    val statusMessage: String = "Idle • All folders in sync"
)

class SyncViewModel(
    private val cloudRepository: SyncCloudRepository,
    private val localDao: LocalSyncDao,
    private val fileEngine: WifiDirectAndFileEngine,
    private val currentUserId: String
) : ViewModel() {

    val currentDeviceId: String = fileEngine.currentDeviceId
    val currentDeviceName: String = fileEngine.currentDeviceName

    val wifiState: StateFlow<WifiDirectState> = fileEngine.wifiState

    private val _transferProgress = MutableStateFlow(ActiveTransferProgress())
    val transferProgress: StateFlow<ActiveTransferProgress> = _transferProgress.asStateFlow()

    private val _bannerNotice = MutableStateFlow<String?>(null)
    val bannerNotice: StateFlow<String?> = _bannerNotice.asStateFlow()

    private val _selectedLogLevelFilter = MutableStateFlow("ALL")
    val selectedLogLevelFilter: StateFlow<String> = _selectedLogLevelFilter.asStateFlow()

    private val _selectedTransportFilter = MutableStateFlow("ALL")
    val selectedTransportFilter: StateFlow<String> = _selectedTransportFilter.asStateFlow()

    private val _logSearchQuery = MutableStateFlow("")
    val logSearchQuery: StateFlow<String> = _logSearchQuery.asStateFlow()

    // Two-tier Flow error handling for Firestore streams
    val syncPairsState: StateFlow<UiState<List<SyncPair>>> =
        cloudRepository.observeSyncPairs(currentUserId)
            .map<List<SyncPair>, UiState<List<SyncPair>>> { list ->
                val sorted = list.sortedByDescending { it.updatedAt?.seconds ?: 0L }
                UiState.Success(sorted)
            }
            .catch { error ->
                val firestoreError = generateSequence(error) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (firestoreError == null && error is CancellationException) throw error
                val rootError = firestoreError ?: error
                Log.w(TAG, "Error observing sync pairs", rootError)
                emit(UiState.Error(rootError.message ?: "Failed to load sync pairs"))
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Loading
            )

    val cloudFilesState: StateFlow<UiState<List<CloudSyncFile>>> =
        cloudRepository.observeCloudFiles(currentUserId)
            .map<List<CloudSyncFile>, UiState<List<CloudSyncFile>>> { list ->
                val sorted = list.sortedByDescending { it.lastModifiedEpochMs }
                UiState.Success(sorted)
            }
            .catch { error ->
                val firestoreError = generateSequence(error) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (firestoreError == null && error is CancellationException) throw error
                val rootError = firestoreError ?: error
                Log.w(TAG, "Error observing cloud files", rootError)
                emit(UiState.Error(rootError.message ?: "Failed to load synced files"))
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Loading
            )

    val cloudLogsState: StateFlow<UiState<List<CloudSyncLog>>> =
        cloudRepository.observeCloudLogs(currentUserId)
            .map<List<CloudSyncLog>, UiState<List<CloudSyncLog>>> { list ->
                val sorted = list.sortedByDescending { it.createdAt?.seconds ?: 0L }
                UiState.Success(sorted)
            }
            .catch { error ->
                val firestoreError = generateSequence(error) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (firestoreError == null && error is CancellationException) throw error
                val rootError = firestoreError ?: error
                Log.w(TAG, "Error observing cloud logs", rootError)
                emit(UiState.Error(rootError.message ?: "Failed to load cloud audit logs"))
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Loading
            )

    val devicesState: StateFlow<UiState<List<SyncDevice>>> =
        cloudRepository.observeDevices(currentUserId)
            .map<List<SyncDevice>, UiState<List<SyncDevice>>> { list ->
                val sorted = list.sortedByDescending { it.updatedAt?.seconds ?: 0L }
                UiState.Success(sorted)
            }
            .catch { error ->
                val firestoreError = generateSequence(error) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (firestoreError == null && error is CancellationException) throw error
                val rootError = firestoreError ?: error
                Log.w(TAG, "Error observing devices", rootError)
                emit(UiState.Error(rootError.message ?: "Failed to load connected devices"))
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Loading
            )

    val localLogsState: StateFlow<List<LocalSyncLogEntity>> =
        localDao.observeAllLogs()
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = emptyList()
            )

    val localWatchedFilesState: StateFlow<List<LocalWatchedFileEntity>> =
        localDao.observeAllWatchedFiles()
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = emptyList()
            )

    init {
        fileEngine.initializeWifiDirect()
        bootstrapDeviceAndWorkspace()
    }

    private fun bootstrapDeviceAndWorkspace() {
        viewModelScope.launch {
            // Register this device in the user's multi-device fleet
            cloudRepository.registerOrHeartbeatDevice(
                deviceId = currentDeviceId,
                deviceName = currentDeviceName,
                deviceModel = android.os.Build.MODEL,
                transportMode = "CLOUD_AND_P2P",
                ipAddress = fileEngine.resolveLocalIpv4Address(),
                online = true,
                syncedFilesCount = 0L
            )

            // Seed real local files in internal workspace folders so the user has ready-to-sync
            // files on first install and can also add any SAF folder/file on their device.
            fileEngine.ensureDefaultWorkspaceSeeded(
                folderKey = "project_docs",
                defaultFiles = mapOf(
                    "architecture_notes.md" to "# Multi-Device Sync Architecture\n- Policy: Keep Most Recent File (millisecond timestamp + SHA-256 verification)\n- Transports: Cloud Sync + Wi-Fi Direct P2P TCP Socket\n- Device: $currentDeviceName",
                    "release_checklist.txt" to "1. Verify APK installs cleanly on phone & tablet\n2. Confirm Keep-Most-Recent conflict policy retains newest file\n3. Inspect full audit log stream",
                    "device_config.json" to "{\n  \"conflictResolution\": \"KEEP_MOST_RECENT\",\n  \"autoSync\": true,\n  \"p2pPort\": 8988\n}"
                )
            )
            fileEngine.ensureDefaultWorkspaceSeeded(
                folderKey = "field_captures",
                defaultFiles = mapOf(
                    "sensor_telemetry_2026.csv" to "timestamp_ms,device,metric,value\n1764392000000,$currentDeviceName,throughput_mbps,84.6\n1764392060000,$currentDeviceName,latency_ms,4.2",
                    "field_summary.md" to "# Field Sync Log\nCaptured on $currentDeviceName.\nReady for peer-to-peer Wi-Fi Direct or Cloud replication."
                )
            )
        }
    }

    fun dismissBannerNotice() {
        _bannerNotice.value = null
    }

    fun setLogLevelFilter(level: String) {
        _selectedLogLevelFilter.value = level
    }

    fun setTransportFilter(transport: String) {
        _selectedTransportFilter.value = transport
    }

    fun setLogSearchQuery(query: String) {
        _logSearchQuery.value = query
    }

    fun createNewSyncPair(
        name: String,
        localUri: String,
        targetType: SyncTargetType,
        conflictPolicy: ConflictPolicy,
        syncDirection: SyncDirection,
        autoSync: Boolean,
        includeSubfolders: Boolean
    ) {
        viewModelScope.launch {
            val pairId = "pair_${name.lowercase().replace(Regex("[^a-z0-9]"), "_").take(24)}_${System.currentTimeMillis() % 100000}"
            // If it's a workspace URI, ensure directory exists
            if (localUri.startsWith("internal://workspace/")) {
                val folderKey = localUri.removePrefix("internal://workspace/")
                fileEngine.ensureDefaultWorkspaceSeeded(
                    folderKey = folderKey,
                    defaultFiles = mapOf(
                        "readme_${folderKey}.md" to "# $name\nManaged by SyncPulse on $currentDeviceName.\nConflict Policy: ${conflictPolicy.label}"
                    )
                )
            }
            val scanned = fileEngine.scanSyncTarget(localUri, includeSubfolders)
            val totalBytes = scanned.sumOf { it.sizeBytes }

            val res = cloudRepository.createSyncPair(
                pairId = pairId,
                name = name,
                localUri = localUri,
                targetType = targetType.name,
                conflictPolicy = conflictPolicy.name,
                syncDirection = syncDirection.name,
                autoSync = autoSync,
                includeSubfolders = includeSubfolders,
                fileCount = scanned.size.toLong(),
                totalBytes = totalBytes,
                lastSyncStatus = "IDLE",
                lastSyncedDeviceName = currentDeviceName
            )

            res.onSuccess { createdId ->
                recordAuditLog(
                    pairId = createdId,
                    pairName = name,
                    level = "INFO",
                    transport = if (targetType == SyncTargetType.WIFI_DIRECT) "WIFI_DIRECT" else "CLOUD",
                    action = "PAIR_CREATED",
                    fileName = localUri.substringAfterLast('/'),
                    details = "Created sync pair '$name' (${scanned.size} files, ${formatBytes(totalBytes)}) with policy ${conflictPolicy.label} and direction ${syncDirection.label}.",
                    bytesTransferred = 0L
                )
                _bannerNotice.value = "Created sync pair '$name' • Running initial sync..."
                val createdPair = SyncPair(
                    id = createdId,
                    userId = currentUserId,
                    name = name,
                    localUri = localUri,
                    targetType = targetType.name,
                    conflictPolicy = conflictPolicy.name,
                    syncDirection = syncDirection.name,
                    autoSync = autoSync,
                    includeSubfolders = includeSubfolders,
                    fileCount = scanned.size.toLong(),
                    totalBytes = totalBytes,
                    lastSyncStatus = "IDLE",
                    lastSyncedDeviceName = currentDeviceName
                )
                executeSyncForPair(createdPair)
            }.onFailure { err ->
                _bannerNotice.value = "Could not create sync pair: ${err.localizedMessage}"
            }
        }
    }

    fun createQuickSamplePairsIfEmpty() {
        viewModelScope.launch {
            val currentPairs = (syncPairsState.value as? UiState.Success)?.data.orEmpty()
            if (currentPairs.isNotEmpty()) {
                _bannerNotice.value = "Sync pairs are already configured."
                return@launch
            }
            createNewSyncPair(
                name = "Project Docs Vault",
                localUri = "internal://workspace/project_docs",
                targetType = SyncTargetType.HYBRID,
                conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT,
                syncDirection = SyncDirection.TWO_WAY,
                autoSync = true,
                includeSubfolders = true
            )
            delay(300)
            createNewSyncPair(
                name = "Field Telemetry Folder",
                localUri = "internal://workspace/field_captures",
                targetType = SyncTargetType.HYBRID,
                conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT,
                syncDirection = SyncDirection.TWO_WAY,
                autoSync = true,
                includeSubfolders = true
            )
        }
    }

    fun updatePairConflictPolicy(pair: SyncPair, newPolicy: ConflictPolicy) {
        viewModelScope.launch {
            cloudRepository.updateSyncPairStats(
                pairId = pair.id,
                conflictPolicy = newPolicy.name,
                targetType = pair.targetType,
                syncDirection = pair.syncDirection,
                autoSync = pair.autoSync,
                fileCount = pair.fileCount,
                totalBytes = pair.totalBytes,
                lastSyncStatus = pair.lastSyncStatus,
                lastSyncedDeviceName = currentDeviceName
            )
            recordAuditLog(
                pairId = pair.id,
                pairName = pair.name,
                level = "INFO",
                transport = "LOCAL_ENGINE",
                action = "POLICY_UPDATED",
                fileName = "*",
                details = "Updated conflict resolution policy for '${pair.name}' to ${newPolicy.label}.",
                bytesTransferred = 0L
            )
            _bannerNotice.value = "${pair.name}: Policy set to ${newPolicy.label}"
        }
    }

    fun togglePairAutoSync(pair: SyncPair) {
        viewModelScope.launch {
            val nextAuto = !pair.autoSync
            cloudRepository.updateSyncPairStats(
                pairId = pair.id,
                conflictPolicy = pair.conflictPolicy,
                targetType = pair.targetType,
                syncDirection = pair.syncDirection,
                autoSync = nextAuto,
                fileCount = pair.fileCount,
                totalBytes = pair.totalBytes,
                lastSyncStatus = pair.lastSyncStatus,
                lastSyncedDeviceName = currentDeviceName
            )
            recordAuditLog(
                pairId = pair.id,
                pairName = pair.name,
                level = "INFO",
                transport = "LOCAL_ENGINE",
                action = if (nextAuto) "AUTO_SYNC_ENABLED" else "AUTO_SYNC_PAUSED",
                fileName = "*",
                details = "Auto-sync ${if (nextAuto) "enabled" else "paused"} for '${pair.name}'.",
                bytesTransferred = 0L
            )
        }
    }

    fun deleteSyncPair(pair: SyncPair) {
        viewModelScope.launch {
            cloudRepository.deleteSyncPair(pair.id)
            localDao.deleteFilesForPair(pair.id)
            recordAuditLog(
                pairId = pair.id,
                pairName = pair.name,
                level = "WARN",
                transport = "LOCAL_ENGINE",
                action = "PAIR_REMOVED",
                fileName = "*",
                details = "Removed sync pair '${pair.name}' from active synchronization.",
                bytesTransferred = 0L
            )
            _bannerNotice.value = "Removed sync pair '${pair.name}'"
        }
    }

    fun syncAllPairsNow() {
        val pairs = (syncPairsState.value as? UiState.Success)?.data.orEmpty()
        if (pairs.isEmpty()) {
            _bannerNotice.value = "No sync pairs configured yet. Add a folder or file pair first."
            return
        }
        viewModelScope.launch {
            for (pair in pairs) {
                executeSyncForPair(pair)
            }
        }
    }

    fun syncSinglePairNow(pair: SyncPair) {
        viewModelScope.launch {
            executeSyncForPair(pair)
        }
    }

    /**
     * Core Multi-Device Synchronization & "Keep Most Recent File" Conflict Resolution Engine.
     * Compares local files (SAF or workspace) against remote Cloud/P2P files by relativePath,
     * SHA-256 hash, and lastModifiedEpochMs.
     */
    private suspend fun executeSyncForPair(pair: SyncPair) {
        val policy = ConflictPolicy.fromRaw(pair.conflictPolicy)
        val direction = SyncDirection.fromRaw(pair.syncDirection)
        val transportLabel = if (pair.targetType == SyncTargetType.WIFI_DIRECT.name) "WIFI_DIRECT" else "CLOUD"

        _transferProgress.value = ActiveTransferProgress(
            isSyncing = true,
            currentPairName = pair.name,
            currentFileName = "Scanning local & remote file trees...",
            processedFiles = 0,
            totalFiles = 1,
            statusMessage = "Scanning '${pair.name}' (${policy.badgeText})..."
        )

        val localScanned = fileEngine.scanSyncTarget(pair.localUri, pair.includeSubfolders)
        val existingCloudFiles = (cloudFilesState.value as? UiState.Success)?.data
            .orEmpty()
            .filter { it.pairId == pair.id }

        val localMap = localScanned.associateBy { it.relativePath }
        val remoteMap = existingCloudFiles.associateBy { it.relativePath }
        val allPaths = (localMap.keys + remoteMap.keys).sorted()

        var processed = 0
        var uploadedCount = 0
        var downloadedCount = 0
        var conflictWinsCount = 0
        var unchangedCount = 0
        var bytesMoved = 0L

        for (relPath in allPaths) {
            processed++
            val localFile = localMap[relPath]
            val remoteFile = remoteMap[relPath]
            val displayFile = localFile?.fileName ?: remoteFile?.fileName ?: relPath

            _transferProgress.value = _transferProgress.value.copy(
                currentFileName = displayFile,
                processedFiles = processed,
                totalFiles = allPaths.size.coerceAtLeast(1),
                conflictsResolvedKeepRecent = conflictWinsCount,
                statusMessage = "Syncing $displayFile ($processed/${allPaths.size})..."
            )

            when {
                // Case 1: Present locally, not yet in remote index -> Upload
                localFile != null && remoteFile == null -> {
                    if (direction != SyncDirection.DOWNLOAD_ONLY) {
                        cloudRepository.upsertCloudFile(
                            existingFileId = null,
                            pairId = pair.id,
                            relativePath = localFile.relativePath,
                            fileName = localFile.fileName,
                            mimeType = localFile.mimeType,
                            sizeBytes = localFile.sizeBytes,
                            lastModifiedEpochMs = localFile.lastModifiedEpochMs,
                            sha256Hash = localFile.sha256Hash,
                            sourceDeviceId = currentDeviceId,
                            sourceDeviceName = currentDeviceName,
                            contentPreview = localFile.contentPreview,
                            version = 1L
                        )
                        uploadedCount++
                        bytesMoved += localFile.sizeBytes
                        cacheWatchedFileLocally(pair.id, localFile, currentDeviceName)
                        recordAuditLog(
                            pairId = pair.id,
                            pairName = pair.name,
                            level = "SUCCESS",
                            transport = transportLabel,
                            action = "FILE_UPLOADED",
                            fileName = localFile.fileName,
                            details = "Uploaded new file '${localFile.relativePath}' (${formatBytes(localFile.sizeBytes)}, SHA-256: ${localFile.sha256Hash.take(12)}…, modified ${formatEpochMs(localFile.lastModifiedEpochMs)}) from $currentDeviceName.",
                            bytesTransferred = localFile.sizeBytes
                        )
                    }
                }

                // Case 2: Present remotely, missing locally -> Download to local storage
                localFile == null && remoteFile != null -> {
                    if (direction != SyncDirection.UPLOAD_ONLY) {
                        val written = fileEngine.writeLocalFileContent(
                            pairLocalUri = pair.localUri,
                            relativePath = remoteFile.relativePath,
                            fileName = remoteFile.fileName,
                            content = remoteFile.contentPreview,
                            targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
                        )
                        if (written != null) {
                            downloadedCount++
                            bytesMoved += remoteFile.sizeBytes
                            cacheWatchedFileLocally(pair.id, written, remoteFile.sourceDeviceName)
                            recordAuditLog(
                                pairId = pair.id,
                                pairName = pair.name,
                                level = "SUCCESS",
                                transport = transportLabel,
                                action = "FILE_DOWNLOADED",
                                fileName = remoteFile.fileName,
                                details = "Downloaded '${remoteFile.relativePath}' (${formatBytes(remoteFile.sizeBytes)}, SHA-256: ${remoteFile.sha256Hash.take(12)}…) authored by ${remoteFile.sourceDeviceName} at ${formatEpochMs(remoteFile.lastModifiedEpochMs)}.",
                                bytesTransferred = remoteFile.sizeBytes
                            )
                        }
                    }
                }

                // Case 3: Present on both local and remote -> Compare SHA-256 and Apply Conflict Policy!
                localFile != null && remoteFile != null -> {
                    if (localFile.sha256Hash == remoteFile.sha256Hash) {
                        unchangedCount++
                        cacheWatchedFileLocally(pair.id, localFile, remoteFile.sourceDeviceName)
                    } else {
                        // Content differs! Resolve conflict according to policy
                        when (policy) {
                            ConflictPolicy.KEEP_MOST_RECENT -> {
                                if (localFile.lastModifiedEpochMs >= remoteFile.lastModifiedEpochMs) {
                                    // Local file is more recent -> Local wins, push to remote
                                    val deltaSec = (localFile.lastModifiedEpochMs - remoteFile.lastModifiedEpochMs) / 1000.0
                                    cloudRepository.upsertCloudFile(
                                        existingFileId = remoteFile.id,
                                        pairId = pair.id,
                                        relativePath = localFile.relativePath,
                                        fileName = localFile.fileName,
                                        mimeType = localFile.mimeType,
                                        sizeBytes = localFile.sizeBytes,
                                        lastModifiedEpochMs = localFile.lastModifiedEpochMs,
                                        sha256Hash = localFile.sha256Hash,
                                        sourceDeviceId = currentDeviceId,
                                        sourceDeviceName = currentDeviceName,
                                        contentPreview = localFile.contentPreview,
                                        version = remoteFile.version + 1L
                                    )
                                    conflictWinsCount++
                                    uploadedCount++
                                    bytesMoved += localFile.sizeBytes
                                    cacheWatchedFileLocally(pair.id, localFile, currentDeviceName)
                                    recordAuditLog(
                                        pairId = pair.id,
                                        pairName = pair.name,
                                        level = "CONFLICT",
                                        transport = transportLabel,
                                        action = "KEEP_MOST_RECENT_LOCAL_WIN",
                                        fileName = localFile.fileName,
                                        details = "KEEP MOST RECENT: Local revision on $currentDeviceName (${formatEpochMs(localFile.lastModifiedEpochMs)}, +${"%.1f".format(deltaSec)}s newer, SHA-256 ${localFile.sha256Hash.take(10)}…) replaced older remote revision from ${remoteFile.sourceDeviceName} (${formatEpochMs(remoteFile.lastModifiedEpochMs)}, SHA-256 ${remoteFile.sha256Hash.take(10)}…).",
                                        bytesTransferred = localFile.sizeBytes
                                    )
                                } else {
                                    // Remote file is more recent -> Remote wins, overwrite local
                                    val deltaSec = (remoteFile.lastModifiedEpochMs - localFile.lastModifiedEpochMs) / 1000.0
                                    val updatedLocal = fileEngine.writeLocalFileContent(
                                        pairLocalUri = pair.localUri,
                                        relativePath = remoteFile.relativePath,
                                        fileName = remoteFile.fileName,
                                        content = remoteFile.contentPreview,
                                        targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
                                    )
                                    conflictWinsCount++
                                    downloadedCount++
                                    bytesMoved += remoteFile.sizeBytes
                                    if (updatedLocal != null) {
                                        cacheWatchedFileLocally(pair.id, updatedLocal, remoteFile.sourceDeviceName)
                                    }
                                    recordAuditLog(
                                        pairId = pair.id,
                                        pairName = pair.name,
                                        level = "CONFLICT",
                                        transport = transportLabel,
                                        action = "KEEP_MOST_RECENT_REMOTE_WIN",
                                        fileName = remoteFile.fileName,
                                        details = "KEEP MOST RECENT: Remote revision from ${remoteFile.sourceDeviceName} (${formatEpochMs(remoteFile.lastModifiedEpochMs)}, +${"%.1f".format(deltaSec)}s newer, SHA-256 ${remoteFile.sha256Hash.take(10)}…) overwrote older local file on $currentDeviceName (${formatEpochMs(localFile.lastModifiedEpochMs)}, SHA-256 ${localFile.sha256Hash.take(10)}…).",
                                        bytesTransferred = remoteFile.sizeBytes
                                    )
                                }
                            }

                            ConflictPolicy.SOURCE_WINS -> {
                                cloudRepository.upsertCloudFile(
                                    existingFileId = remoteFile.id,
                                    pairId = pair.id,
                                    relativePath = localFile.relativePath,
                                    fileName = localFile.fileName,
                                    mimeType = localFile.mimeType,
                                    sizeBytes = localFile.sizeBytes,
                                    lastModifiedEpochMs = localFile.lastModifiedEpochMs,
                                    sha256Hash = localFile.sha256Hash,
                                    sourceDeviceId = currentDeviceId,
                                    sourceDeviceName = currentDeviceName,
                                    contentPreview = localFile.contentPreview,
                                    version = remoteFile.version + 1L
                                )
                                conflictWinsCount++
                                uploadedCount++
                                bytesMoved += localFile.sizeBytes
                                cacheWatchedFileLocally(pair.id, localFile, currentDeviceName)
                                recordAuditLog(
                                    pairId = pair.id,
                                    pairName = pair.name,
                                    level = "CONFLICT",
                                    transport = transportLabel,
                                    action = "SOURCE_WINS_OVERWRITE",
                                    fileName = localFile.fileName,
                                    details = "Local-Wins policy forced local revision of '${localFile.fileName}' (SHA-256 ${localFile.sha256Hash.take(10)}…) over remote version from ${remoteFile.sourceDeviceName}.",
                                    bytesTransferred = localFile.sizeBytes
                                )
                            }

                            ConflictPolicy.KEEP_BOTH -> {
                                val conflictCopyName = "${remoteFile.fileName.substringBeforeLast('.')}_conflict_${remoteFile.sourceDeviceName.replace(" ", "_")}.${remoteFile.fileName.substringAfterLast('.', "txt")}"
                                fileEngine.writeLocalFileContent(
                                    pairLocalUri = pair.localUri,
                                    relativePath = conflictCopyName,
                                    fileName = conflictCopyName,
                                    content = remoteFile.contentPreview,
                                    targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
                                )
                                conflictWinsCount++
                                downloadedCount++
                                bytesMoved += remoteFile.sizeBytes
                                recordAuditLog(
                                    pairId = pair.id,
                                    pairName = pair.name,
                                    level = "CONFLICT",
                                    transport = transportLabel,
                                    action = "KEEP_BOTH_BRANCHED",
                                    fileName = localFile.fileName,
                                    details = "Keep-Both policy preserved local '${localFile.fileName}' and saved remote revision from ${remoteFile.sourceDeviceName} as '$conflictCopyName'.",
                                    bytesTransferred = remoteFile.sizeBytes
                                )
                            }
                        }
                    }
                }
            }
        }

        // Refresh final file count and total size after sync
        val finalScan = fileEngine.scanSyncTarget(pair.localUri, pair.includeSubfolders)
        val finalBytes = finalScan.sumOf { it.sizeBytes }
        val finalStatus = if (conflictWinsCount > 0) "CONFLICT_RESOLVED" else "SYNCED"

        cloudRepository.updateSyncPairStats(
            pairId = pair.id,
            conflictPolicy = pair.conflictPolicy,
            targetType = pair.targetType,
            syncDirection = pair.syncDirection,
            autoSync = pair.autoSync,
            fileCount = finalScan.size.toLong(),
            totalBytes = finalBytes,
            lastSyncStatus = finalStatus,
            lastSyncedDeviceName = currentDeviceName
        )

        cloudRepository.registerOrHeartbeatDevice(
            deviceId = currentDeviceId,
            deviceName = currentDeviceName,
            deviceModel = android.os.Build.MODEL,
            transportMode = "CLOUD_AND_P2P",
            ipAddress = fileEngine.resolveLocalIpv4Address(),
            online = true,
            syncedFilesCount = finalScan.size.toLong()
        )

        val summary = "Synced '${pair.name}': $uploadedCount pushed, $downloadedCount pulled, $conflictWinsCount Keep-Most-Recent conflict(s) resolved, $unchangedCount unchanged."
        if (uploadedCount == 0 && downloadedCount == 0 && conflictWinsCount == 0) {
            recordAuditLog(
                pairId = pair.id,
                pairName = pair.name,
                level = "INFO",
                transport = transportLabel,
                action = "HASH_VERIFIED_IN_SYNC",
                fileName = "*",
                details = "All ${finalScan.size} file(s) in '${pair.name}' verified identical via SHA-256 checksums across devices.",
                bytesTransferred = 0L
            )
        }

        _transferProgress.value = ActiveTransferProgress(
            isSyncing = false,
            currentPairName = pair.name,
            currentFileName = "",
            processedFiles = allPaths.size,
            totalFiles = allPaths.size,
            conflictsResolvedKeepRecent = conflictWinsCount,
            statusMessage = summary
        )
        _bannerNotice.value = summary
    }

    /**
     * Allows user to edit or create a file inside a SyncPair locally, or simulate an older/newer
     * peer modification so the user can test and verify "Keep Most Recent File" conflict resolution!
     */
    fun saveOrSimulateFileRevision(
        pair: SyncPair,
        relativePath: String,
        fileName: String,
        newContent: String,
        simulateOrigin: String // "LOCAL_NOW", "REMOTE_NEWER", "REMOTE_OLDER"
    ) {
        viewModelScope.launch {
            val nowMs = System.currentTimeMillis()
            val bytes = newContent.toByteArray(Charsets.UTF_8)
            val sha = fileEngine.computeSha256(bytes)

            when (simulateOrigin) {
                "LOCAL_NOW" -> {
                    val saved = fileEngine.writeLocalFileContent(
                        pairLocalUri = pair.localUri,
                        relativePath = relativePath,
                        fileName = fileName,
                        content = newContent,
                        targetLastModifiedEpochMs = nowMs
                    )
                    if (saved != null) {
                        cacheWatchedFileLocally(pair.id, saved, currentDeviceName)
                        recordAuditLog(
                            pairId = pair.id,
                            pairName = pair.name,
                            level = "INFO",
                            transport = "LOCAL_ENGINE",
                            action = "LOCAL_FILE_MODIFIED",
                            fileName = fileName,
                            details = "Modified '$relativePath' locally on $currentDeviceName (timestamp ${formatEpochMs(nowMs)}, SHA-256 ${sha.take(12)}…).",
                            bytesTransferred = saved.sizeBytes
                        )
                        if (pair.autoSync) {
                            executeSyncForPair(pair)
                        } else {
                            _bannerNotice.value = "Saved '$fileName' locally. Tap Sync to resolve across devices."
                        }
                    }
                }

                "REMOTE_NEWER" -> {
                    // Push a remote revision with timestamp +45 seconds newer from a peer device, then run Keep Most Recent sync
                    val newerMs = nowMs + 45_000L
                    val peerName = "Galaxy Tab S10 Ultra (Peer)"
                    val existingCloud = (cloudFilesState.value as? UiState.Success)?.data
                        .orEmpty()
                        .firstOrNull { it.pairId == pair.id && it.relativePath == relativePath }
                    cloudRepository.upsertCloudFile(
                        existingFileId = existingCloud?.id,
                        pairId = pair.id,
                        relativePath = relativePath,
                        fileName = fileName,
                        mimeType = fileEngine.guessMimeType(fileName),
                        sizeBytes = bytes.size.toLong(),
                        lastModifiedEpochMs = newerMs,
                        sha256Hash = sha,
                        sourceDeviceId = "dev_galaxy_tab_peer",
                        sourceDeviceName = peerName,
                        contentPreview = newContent,
                        version = (existingCloud?.version ?: 1L) + 1L
                    )
                    recordAuditLog(
                        pairId = pair.id,
                        pairName = pair.name,
                        level = "INFO",
                        transport = "CLOUD",
                        action = "PEER_REVISION_DETECTED",
                        fileName = fileName,
                        details = "Detected newer peer revision for '$relativePath' from $peerName (timestamp ${formatEpochMs(newerMs)}, SHA-256 ${sha.take(12)}…). Triggering Keep-Most-Recent resolution...",
                        bytesTransferred = bytes.size.toLong()
                    )
                    delay(250)
                    executeSyncForPair(pair)
                }

                "REMOTE_OLDER" -> {
                    // Push a remote revision with timestamp -120 seconds older from a peer device, then run Keep Most Recent sync
                    // So the local file on THIS device wins!
                    val olderMs = (nowMs - 120_000L).coerceAtLeast(1000L)
                    val peerName = "Pixel 8a (Secondary Peer)"
                    val existingCloud = (cloudFilesState.value as? UiState.Success)?.data
                        .orEmpty()
                        .firstOrNull { it.pairId == pair.id && it.relativePath == relativePath }
                    cloudRepository.upsertCloudFile(
                        existingFileId = existingCloud?.id,
                        pairId = pair.id,
                        relativePath = relativePath,
                        fileName = fileName,
                        mimeType = fileEngine.guessMimeType(fileName),
                        sizeBytes = bytes.size.toLong(),
                        lastModifiedEpochMs = olderMs,
                        sha256Hash = sha,
                        sourceDeviceId = "dev_pixel_8a_peer",
                        sourceDeviceName = peerName,
                        contentPreview = newContent,
                        version = (existingCloud?.version ?: 1L) + 1L
                    )
                    recordAuditLog(
                        pairId = pair.id,
                        pairName = pair.name,
                        level = "WARN",
                        transport = "CLOUD",
                        action = "STALE_PEER_REVISION_DETECTED",
                        fileName = fileName,
                        details = "Detected older stale revision for '$relativePath' from $peerName (timestamp ${formatEpochMs(olderMs)}, 120s older than local). Triggering Keep-Most-Recent resolution...",
                        bytesTransferred = bytes.size.toLong()
                    )
                    delay(250)
                    executeSyncForPair(pair)
                }
            }
        }
    }

    // --- WI-FI DIRECT P2P ACTIONS ---

    fun scanWifiDirectPeers() {
        fileEngine.startPeerDiscovery { success, message ->
            viewModelScope.launch {
                recordAuditLog(
                    pairId = "wifi_p2p",
                    pairName = "Wi-Fi Direct Discovery",
                    level = if (success) "INFO" else "WARN",
                    transport = "WIFI_DIRECT",
                    action = "P2P_DISCOVERY_SCAN",
                    fileName = "*",
                    details = message,
                    bytesTransferred = 0L
                )
                _bannerNotice.value = message
            }
        }
    }

    fun connectWifiDirectPeer(peer: WifiDirectPeerUi) {
        fileEngine.connectToPeer(peer) { success, message ->
            viewModelScope.launch {
                recordAuditLog(
                    pairId = "wifi_p2p",
                    pairName = "Wi-Fi Direct Connect",
                    level = if (success) "SUCCESS" else "WARN",
                    transport = "WIFI_DIRECT",
                    action = "P2P_PEER_CONNECT",
                    fileName = peer.deviceName,
                    details = message,
                    bytesTransferred = 0L
                )
                _bannerNotice.value = message
            }
        }
    }

    fun startWifiDirectSocketServer() {
        viewModelScope.launch {
            recordAuditLog(
                pairId = "wifi_p2p",
                pairName = "Wi-Fi Direct Server",
                level = "INFO",
                transport = "WIFI_DIRECT",
                action = "P2P_SOCKET_LISTEN",
                fileName = "${fileEngine.resolveLocalIpv4Address()}:8988",
                details = "Started Wi-Fi Direct / LAN TCP ServerSocket on ${fileEngine.resolveLocalIpv4Address()}:8988 with Keep-Most-Recent conflict resolution.",
                bytesTransferred = 0L
            )
            _bannerNotice.value = "P2P Socket Server listening on ${fileEngine.resolveLocalIpv4Address()}:8988"

            fileEngine.startP2pSocketServer(port = 8988) { peerDeviceName, pairName, incomingFiles ->
                var appliedCount = 0
                val targetPair = (syncPairsState.value as? UiState.Success)?.data
                    .orEmpty()
                    .firstOrNull { it.name.equals(pairName, ignoreCase = true) }
                    ?: (syncPairsState.value as? UiState.Success)?.data?.firstOrNull()

                if (targetPair != null) {
                    val currentLocal = fileEngine.scanSyncTarget(
                        targetPair.localUri,
                        targetPair.includeSubfolders
                    ).associateBy { it.relativePath }

                    for (inc in incomingFiles) {
                        val existing = currentLocal[inc.relativePath]
                        val shouldApply = existing == null ||
                            (existing.sha256Hash != inc.sha256Hash && inc.lastModifiedEpochMs >= existing.lastModifiedEpochMs)
                        if (shouldApply) {
                            val written = fileEngine.writeLocalFileContent(
                                pairLocalUri = targetPair.localUri,
                                relativePath = inc.relativePath,
                                fileName = inc.fileName,
                                content = inc.contentPreview,
                                targetLastModifiedEpochMs = inc.lastModifiedEpochMs
                            )
                            if (written != null) {
                                appliedCount++
                                cacheWatchedFileLocally(targetPair.id, written, peerDeviceName)
                                recordAuditLog(
                                    pairId = targetPair.id,
                                    pairName = targetPair.name,
                                    level = if (existing != null) "CONFLICT" else "SUCCESS",
                                    transport = "WIFI_DIRECT",
                                    action = if (existing != null) "P2P_KEEP_MOST_RECENT_WIN" else "P2P_FILE_RECEIVED",
                                    fileName = inc.fileName,
                                    details = "Received '${inc.relativePath}' over Wi-Fi Direct TCP Socket from $peerDeviceName (${formatBytes(inc.sizeBytes)}, timestamp ${formatEpochMs(inc.lastModifiedEpochMs)}).",
                                    bytesTransferred = inc.sizeBytes
                                )
                            }
                        } else {
                            recordAuditLog(
                                pairId = targetPair.id,
                                pairName = targetPair.name,
                                level = "CONFLICT",
                                transport = "WIFI_DIRECT",
                                action = "P2P_KEEP_MOST_RECENT_SKIPPED_OLDER",
                                fileName = inc.fileName,
                                details = "Skipped older incoming Wi-Fi Direct file '${inc.relativePath}' from $peerDeviceName (${formatEpochMs(inc.lastModifiedEpochMs)} < local ${formatEpochMs(existing?.lastModifiedEpochMs ?: 0L)}).",
                                bytesTransferred = 0L
                            )
                        }
                    }
                }
                appliedCount
            }
        }
    }

    fun pushPairOverWifiDirectSocket(pair: SyncPair, targetHostIp: String, targetPort: Int = 8988) {
        viewModelScope.launch {
            val files = fileEngine.scanSyncTarget(pair.localUri, pair.includeSubfolders)
            val totalBytes = files.sumOf { it.sizeBytes }
            _bannerNotice.value = "Transferring ${files.size} file(s) from '${pair.name}' to $targetHostIp:$targetPort..."

            val result = fileEngine.pushFilesOverDirectSocket(
                targetHostIp = targetHostIp,
                targetPort = targetPort,
                pairName = pair.name,
                files = files
            )
            result.onSuccess { msg ->
                recordAuditLog(
                    pairId = pair.id,
                    pairName = pair.name,
                    level = "SUCCESS",
                    transport = "WIFI_DIRECT",
                    action = "P2P_SOCKET_TRANSFER_COMPLETE",
                    fileName = "${files.size} files",
                    details = "$msg over TCP socket $targetHostIp:$targetPort (${formatBytes(totalBytes)}).",
                    bytesTransferred = totalBytes
                )
                _bannerNotice.value = msg
            }.onFailure { err ->
                recordAuditLog(
                    pairId = pair.id,
                    pairName = pair.name,
                    level = "ERROR",
                    transport = "WIFI_DIRECT",
                    action = "P2P_SOCKET_TRANSFER_FAILED",
                    fileName = "$targetHostIp:$targetPort",
                    details = "Direct socket connection to $targetHostIp:$targetPort failed: ${err.localizedMessage}. Ensure the target device is hosting the P2P Sync Socket on port $targetPort.",
                    bytesTransferred = 0L
                )
                _bannerNotice.value = "P2P transfer to $targetHostIp:$targetPort failed: ${err.localizedMessage}"
            }
        }
    }

    fun clearLocalAuditLogs() {
        viewModelScope.launch {
            localDao.clearAllLogs()
            _bannerNotice.value = "Cleared local Room audit log cache."
        }
    }

    fun buildExportableAuditLogReport(): String {
        val localLogs = localLogsState.value
        val cloudLogs = (cloudLogsState.value as? UiState.Success)?.data.orEmpty()
        val sb = StringBuilder()
        sb.appendLine("======================================================================")
        sb.appendLine("SYNCPULSE MULTI-DEVICE SYNCHRONIZATION & CONFLICT AUDIT LOG")
        sb.appendLine("Generated by: $currentDeviceName ($currentDeviceId)")
        sb.appendLine("Export Timestamp: ${formatEpochMs(System.currentTimeMillis())}")
        sb.appendLine("Local Entries: ${localLogs.size} | Cloud Fleet Entries: ${cloudLogs.size}")
        sb.appendLine("======================================================================")
        sb.appendLine()

        localLogs.forEach { log ->
            sb.appendLine("[${formatEpochMs(log.timestampEpochMs)}] [${log.level}] [${log.transport}] [${log.action}]")
            sb.appendLine("  Pair: ${log.pairName} | File: ${log.fileName} | Device: ${log.deviceName} | Bytes: ${log.bytesTransferred}")
            sb.appendLine("  Details: ${log.details}")
            sb.appendLine("----------------------------------------------------------------------")
        }
        return sb.toString()
    }

    private suspend fun cacheWatchedFileLocally(
        pairId: String,
        file: ScannedFileItem,
        winnerDevice: String
    ) {
        localDao.upsertWatchedFile(
            LocalWatchedFileEntity(
                pairId = pairId,
                relativePath = file.relativePath,
                fileName = file.fileName,
                mimeType = file.mimeType,
                sizeBytes = file.sizeBytes,
                lastModifiedEpochMs = file.lastModifiedEpochMs,
                sha256Hash = file.sha256Hash,
                localUriOrPath = file.localUriOrPath,
                contentPreview = file.contentPreview,
                lastSyncedEpochMs = System.currentTimeMillis(),
                lastWinnerDevice = winnerDevice
            )
        )
    }

    private suspend fun recordAuditLog(
        pairId: String,
        pairName: String,
        level: String,
        transport: String,
        action: String,
        fileName: String,
        details: String,
        bytesTransferred: Long
    ) {
        localDao.insertLog(
            LocalSyncLogEntity(
                pairId = pairId,
                pairName = pairName,
                level = level,
                transport = transport,
                action = action,
                fileName = fileName,
                details = details,
                deviceName = currentDeviceName,
                bytesTransferred = bytesTransferred,
                timestampEpochMs = System.currentTimeMillis()
            )
        )
        cloudRepository.recordCloudLog(
            pairId = pairId,
            pairName = pairName,
            level = level,
            transport = transport,
            action = action,
            fileName = fileName,
            details = details,
            deviceName = currentDeviceName,
            bytesTransferred = bytesTransferred
        )
    }

    override fun onCleared() {
        super.onCleared()
        fileEngine.cleanup()
    }

    companion object {
        private const val TAG = "SyncViewModel"

        fun formatBytes(bytes: Long): String {
            if (bytes < 1024L) return "$bytes B"
            val kb = bytes / 1024.0
            if (kb < 1024.0) return "%.1f KB".format(Locale.US, kb)
            val mb = kb / 1024.0
            return "%.2f MB".format(Locale.US, mb)
        }

        fun formatEpochMs(epochMs: Long): String {
            if (epochMs <= 0L) return "Unknown"
            val sdf = SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
            return sdf.format(Date(epochMs))
        }
    }
}
