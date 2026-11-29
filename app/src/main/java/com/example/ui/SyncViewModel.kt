package com.example.ui

import android.util.Log
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.example.data.CloudSyncFile
import com.example.data.CloudSyncLog
import com.example.data.ConflictPolicy
import com.example.data.FileJumpClient
import com.example.data.FileJumpStatus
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
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.io.File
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
    val fileEngine: WifiDirectAndFileEngine,
    val fileJumpClient: FileJumpClient,
    private val currentUserId: String
) : ViewModel() {

    val currentDeviceId: String = fileEngine.currentDeviceId
    val currentDeviceName: String = fileEngine.currentDeviceName

    val wifiState: StateFlow<WifiDirectState> = fileEngine.wifiState
    val fileJumpStatus: StateFlow<FileJumpStatus> = fileJumpClient.status

    private val _hasAllFilesAccess = MutableStateFlow(fileEngine.hasAllFilesAccessPermission())
    val hasAllFilesAccess: StateFlow<Boolean> = _hasAllFilesAccess.asStateFlow()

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

    private val syncMutex = Mutex()
    private val lastMaterializedHashPerFile = mutableMapOf<String, String>()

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
        bootstrapDeviceAndFileJump()
        observeSyncedFileJumpSettings()
        observeIncomingCloudChangesAndAutoMaterialize()
    }

    fun refreshPermissionState() {
        val granted = fileEngine.hasAllFilesAccessPermission()
        val wasGranted = _hasAllFilesAccess.value
        _hasAllFilesAccess.value = granted
        if (granted && !wasGranted) {
            _bannerNotice.value = "All Files Access granted! Syncing folders to exact device paths..."
            syncAllPairsNow()
        }
    }

    private fun bootstrapDeviceAndFileJump() {
        viewModelScope.launch {
            cloudRepository.registerOrHeartbeatDevice(
                deviceId = currentDeviceId,
                deviceName = currentDeviceName,
                deviceModel = android.os.Build.MODEL,
                transportMode = "CLOUD_AND_P2P",
                ipAddress = fileEngine.resolveLocalIpv4Address(),
                online = true,
                syncedFilesCount = 0L
            )
            if (fileJumpClient.getApiToken().isNotBlank()) {
                fileJumpClient.verifyConnectionAndEnsureRootFolder()
            }
        }
    }

    /**
     * Watches `/users/{userId}/settings/filejump` so when the user enters their FileJump API Token
     * in the Settings menu on Device 1, Device 2 automatically receives it and connects to `/SageSaveSync`!
     */
    private fun observeSyncedFileJumpSettings() {
        viewModelScope.launch {
            cloudRepository.observeFileJumpSettings(currentUserId)
                .catch { e ->
                    Log.w(TAG, "Error observing FileJump settings: ${e.message}")
                }
                .collect { remoteSettings ->
                    if (remoteSettings != null && remoteSettings.syncTokenAcrossDevices && remoteSettings.fileJumpApiToken.isNotBlank()) {
                        val updated = fileJumpClient.applySyncedTokenIfNeeded(
                            remoteToken = remoteSettings.fileJumpApiToken,
                            syncAcrossDevices = remoteSettings.syncTokenAcrossDevices
                        )
                        if (updated) {
                            val res = fileJumpClient.verifyConnectionAndEnsureRootFolder()
                            res.onSuccess { folderId ->
                                _bannerNotice.value = "Synced FileJump API Token from your account • Connected to /SageSaveSync (#$folderId)"
                                syncAllPairsNow()
                            }
                        }
                    }
                }
        }
    }

    /**
     * Saves the FileJump API Token entered in the in-app Settings dialog, optionally syncs it to
     * `/users/{userId}/settings/filejump` for the user's other signed-in devices, verifies the
     * connection against `https://filejump.com/api/v1/folders`, and creates `/SageSaveSync`.
     */
    fun saveAndTestFileJumpSettings(apiToken: String, syncAcrossDevices: Boolean) {
        viewModelScope.launch {
            fileJumpClient.saveApiTokenLocally(apiToken, syncAcrossDevices)
            cloudRepository.upsertFileJumpSettings(
                fileJumpApiToken = apiToken,
                rootFolderName = FileJumpClient.ROOT_FOLDER_NAME,
                syncTokenAcrossDevices = syncAcrossDevices
            )
            if (apiToken.isBlank()) {
                _bannerNotice.value = "Cleared FileJump API Token."
                return@launch
            }
            val verifyRes = fileJumpClient.verifyConnectionAndEnsureRootFolder()
            verifyRes.onSuccess { rootId ->
                recordAuditLog(
                    pairId = "filejump_settings",
                    pairName = "FileJump Storage",
                    level = "SUCCESS",
                    transport = "CLOUD",
                    action = "FILEJUMP_CONNECTED",
                    fileName = "/${FileJumpClient.ROOT_FOLDER_NAME}",
                    details = "Connected to FileJump REST API v1 and verified root folder '/${FileJumpClient.ROOT_FOLDER_NAME}' (Folder ID #$rootId).",
                    bytesTransferred = 0L
                )
                _bannerNotice.value = "Connected to FileJump! Root folder '/SageSaveSync' (ID #$rootId) is ready."
                syncAllPairsNow()
            }.onFailure { err ->
                recordAuditLog(
                    pairId = "filejump_settings",
                    pairName = "FileJump Storage",
                    level = "ERROR",
                    transport = "CLOUD",
                    action = "FILEJUMP_AUTH_ERROR",
                    fileName = "/${FileJumpClient.ROOT_FOLDER_NAME}",
                    details = "FileJump connection failed: ${err.localizedMessage}",
                    bytesTransferred = 0L
                )
                _bannerNotice.value = "FileJump connection failed: ${err.localizedMessage}"
            }
        }
    }

    /**
     * Real-time watcher on Device 2 (and all signed-in devices):
     * Whenever a SyncPair or CloudSyncFile arrives from another device, automatically creates
     * the canonical folder (e.g., /storage/emulated/0/spice) and downloads/materializes
     * every missing or updated subfolder and file from FileJump to local storage!
     */
    private fun observeIncomingCloudChangesAndAutoMaterialize() {
        viewModelScope.launch {
            combine(syncPairsState, cloudFilesState) { pairsUi, filesUi ->
                val pairs = (pairsUi as? UiState.Success)?.data.orEmpty()
                val files = (filesUi as? UiState.Success)?.data.orEmpty()
                pairs to files
            }.collect { (pairs, cloudFiles) ->
                if (pairs.isEmpty()) return@collect

                for (pair in pairs) {
                    val canonicalRoot = File(fileEngine.resolveToCanonicalStoragePath(pair.localUri))
                    if (!canonicalRoot.exists()) {
                        try {
                            canonicalRoot.mkdirs()
                        } catch (_: Exception) {
                        }
                    }

                    val pairRemoteFiles = cloudFiles.filter { it.pairId == pair.id }
                    val needsAutoDownload = pairRemoteFiles.any { remote ->
                        val cacheKey = "${pair.id}:${remote.relativePath}"
                        val targetLocalFile = File(canonicalRoot, remote.relativePath)
                        !targetLocalFile.exists() || lastMaterializedHashPerFile[cacheKey] != remote.sha256Hash
                    }

                    if (needsAutoDownload && (pair.autoSync || !canonicalRoot.exists())) {
                        executeSyncForPair(pair)
                    }
                }
            }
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
        localUriOrPath: String,
        targetType: SyncTargetType,
        conflictPolicy: ConflictPolicy,
        syncDirection: SyncDirection,
        autoSync: Boolean,
        includeSubfolders: Boolean
    ) {
        viewModelScope.launch {
            // Always convert to canonical filesystem path (e.g. /storage/emulated/0/spice)
            // so both Device 1 and Device 2 sync the exact same directory path!
            val canonicalPath = fileEngine.resolveToCanonicalStoragePath(localUriOrPath)
            val targetDir = File(canonicalPath)
            if (!targetDir.exists()) {
                try {
                    targetDir.mkdirs()
                } catch (_: Exception) {
                }
            }

            val pairId = "pair_${name.lowercase().replace(Regex("[^a-z0-9]"), "_").take(24)}_${System.currentTimeMillis() % 100000}"
            val scanned = fileEngine.scanSyncTarget(canonicalPath, includeSubfolders)
            val totalBytes = scanned.sumOf { it.sizeBytes }

            val res = cloudRepository.createSyncPair(
                pairId = pairId,
                name = name,
                localUri = canonicalPath,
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
                val backendLabel = if (fileJumpClient.getApiToken().isNotBlank()) "FileJump (/SageSaveSync/$name)" else "Firebase Cloud"
                recordAuditLog(
                    pairId = createdId,
                    pairName = name,
                    level = "INFO",
                    transport = if (targetType == SyncTargetType.WIFI_DIRECT) "WIFI_DIRECT" else "CLOUD",
                    action = "FOLDER_PAIR_ADDED",
                    fileName = canonicalPath,
                    details = "Configured sync folder '$name' at path '$canonicalPath' (${scanned.size} items, ${formatBytes(totalBytes)}) using $backendLabel & ${conflictPolicy.label}.",
                    bytesTransferred = 0L
                )
                _bannerNotice.value = "Added '$name' ($canonicalPath) • Syncing with $backendLabel..."
                val createdPair = SyncPair(
                    id = createdId,
                    userId = currentUserId,
                    name = name,
                    localUri = canonicalPath,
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
                _bannerNotice.value = "Could not create sync folder: ${err.localizedMessage}"
            }
        }
    }

    fun updatePairConflictPolicy(pair: SyncPair, newPolicy: ConflictPolicy) {
        viewModelScope.launch {
            val canonicalPath = fileEngine.resolveToCanonicalStoragePath(pair.localUri)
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
                fileName = canonicalPath,
                details = "Updated conflict resolution policy for '${pair.name}' to ${newPolicy.label}.",
                bytesTransferred = 0L
            )
            _bannerNotice.value = "${pair.name}: Conflict rule set to ${newPolicy.label}"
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
                action = "FOLDER_PAIR_REMOVED",
                fileName = "*",
                details = "Removed sync pair '${pair.name}' from active synchronization.",
                bytesTransferred = 0L
            )
            _bannerNotice.value = "Removed '${pair.name}'"
        }
    }

    fun syncAllPairsNow() {
        val pairs = (syncPairsState.value as? UiState.Success)?.data.orEmpty()
        if (pairs.isEmpty()) {
            _bannerNotice.value = "No sync folders configured yet. Tap 'Add Folder' to pick a folder."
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
     * Core Multi-Device Synchronization & "Keep Most Recent File" Engine with FileJump Primary
     * Cloud Storage (`/SageSaveSync/<PairName>`) + Firebase Real-Time Sync and Exact Canonical
     * Path Materialization (`/storage/emulated/0/...`).
     */
    private suspend fun executeSyncForPair(pair: SyncPair) = syncMutex.withLock {
        val canonicalPath = fileEngine.resolveToCanonicalStoragePath(pair.localUri)
        val policy = ConflictPolicy.fromRaw(pair.conflictPolicy)
        val direction = SyncDirection.fromRaw(pair.syncDirection)
        val transportLabel = if (pair.targetType == SyncTargetType.WIFI_DIRECT.name) "WIFI_DIRECT" else "CLOUD"
        val isFileJumpActive = fileJumpClient.getApiToken().isNotBlank()
        val backendName = if (isFileJumpActive) "FileJump (/SageSaveSync/${pair.name})" else "Firebase Cloud"

        // Ensure canonical directory exists on this device right away (e.g. /storage/emulated/0/spice)
        val rootDir = File(canonicalPath)
        if (!rootDir.exists()) {
            try {
                rootDir.mkdirs()
            } catch (_: Exception) {
            }
        }

        // Also ensure `/SageSaveSync/<PairName>` exists on FileJump when FileJump token is configured
        if (isFileJumpActive) {
            fileJumpClient.ensureFolderHierarchy(pair.name, "")
        }

        _transferProgress.value = ActiveTransferProgress(
            isSyncing = true,
            currentPairName = pair.name,
            currentFileName = "Scanning $canonicalPath & $backendName...",
            processedFiles = 0,
            totalFiles = 1,
            statusMessage = "Syncing '${pair.name}' with $backendName..."
        )

        val localScanned = fileEngine.scanSyncTarget(canonicalPath, pair.includeSubfolders)
        val existingCloudFiles = (cloudFilesState.value as? UiState.Success)?.data
            .orEmpty()
            .filter { it.pairId == pair.id }

        val localMap = localScanned.associateBy { it.relativePath }
        val remoteMap = existingCloudFiles.associateBy { it.relativePath }
        // Sort so parent directories are processed before files inside them
        val allPaths = (localMap.keys + remoteMap.keys).sortedWith(
            compareBy<String> { it.count { ch -> ch == '/' } }.thenBy { it }
        )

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
                statusMessage = "Syncing $displayFile ($processed/${allPaths.size}) via $backendName..."
            )

            when {
                // Case 1: Present locally on this device, not yet in remote index -> Upload to FileJump + Firebase Notification Index
                localFile != null && remoteFile == null -> {
                    if (direction != SyncDirection.DOWNLOAD_ONLY) {
                        val storageSummary = uploadLocalItemToCloud(
                            pairFolderName = pair.name,
                            pairId = pair.id,
                            existingRemoteFile = null,
                            localItem = localFile,
                            version = 1L
                        )
                        lastMaterializedHashPerFile["${pair.id}:${localFile.relativePath}"] = localFile.sha256Hash
                        uploadedCount++
                        bytesMoved += localFile.sizeBytes
                        cacheWatchedFileLocally(pair.id, localFile, currentDeviceName)
                        recordAuditLog(
                            pairId = pair.id,
                            pairName = pair.name,
                            level = "SUCCESS",
                            transport = transportLabel,
                            action = if (localFile.isDirectory) "SUBFOLDER_CREATED_CLOUD" else "UPLOADED_TO_FILEJUMP",
                            fileName = localFile.relativePath,
                            details = if (localFile.isDirectory) {
                                "Created subfolder '$canonicalPath/${localFile.relativePath}' in $storageSummary."
                            } else {
                                "Uploaded '$canonicalPath/${localFile.relativePath}' (${formatBytes(localFile.sizeBytes)}, SHA-256: ${localFile.sha256Hash.take(12)}…, modified ${formatEpochMs(localFile.lastModifiedEpochMs)}) to $storageSummary."
                            },
                            bytesTransferred = localFile.sizeBytes
                        )
                    }
                }

                // Case 2: Present remotely in FileJump/Cloud, missing locally on THIS device -> Download & create at exact same path!
                localFile == null && remoteFile != null -> {
                    if (direction != SyncDirection.UPLOAD_ONLY) {
                        val rawBytes = downloadRemoteBytesFromCloud(remoteFile)
                        val written = fileEngine.writeLocalFileOrDirectory(
                            pairLocalUriOrPath = canonicalPath,
                            relativePath = remoteFile.relativePath,
                            fileName = remoteFile.fileName,
                            mimeType = remoteFile.mimeType,
                            rawBytes = rawBytes,
                            targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
                        )
                        if (written != null) {
                            lastMaterializedHashPerFile["${pair.id}:${remoteFile.relativePath}"] = remoteFile.sha256Hash
                            downloadedCount++
                            bytesMoved += remoteFile.sizeBytes
                            cacheWatchedFileLocally(pair.id, written, remoteFile.sourceDeviceName)
                            val isDir = remoteFile.mimeType == WifiDirectAndFileEngine.FOLDER_MIME_TYPE
                            val fjId = fileEngine.extractFileJumpId(remoteFile.contentPreview)
                            val sourceStorage = if (fjId.isNotBlank()) "FileJump (/SageSaveSync/${pair.name} • File #$fjId)" else "Firebase Cloud"
                            recordAuditLog(
                                pairId = pair.id,
                                pairName = pair.name,
                                level = "SUCCESS",
                                transport = transportLabel,
                                action = if (isDir) "SUBFOLDER_CREATED_LOCALLY" else "DOWNLOADED_FROM_FILEJUMP",
                                fileName = remoteFile.relativePath,
                                details = if (isDir) {
                                    "Created subfolder '${written.localUriOrPath}' on $currentDeviceName to mirror ${remoteFile.sourceDeviceName}."
                                } else {
                                    "Downloaded '${written.localUriOrPath}' (${formatBytes(rawBytes.size.toLong())}, SHA-256: ${remoteFile.sha256Hash.take(12)}…) from $sourceStorage (authored by ${remoteFile.sourceDeviceName} at ${formatEpochMs(remoteFile.lastModifiedEpochMs)})."
                                },
                                bytesTransferred = rawBytes.size.toLong()
                            )
                        }
                    }
                }

                // Case 3: Exists both locally and remotely -> Compare SHA-256 & Apply Keep-Most-Recent!
                localFile != null && remoteFile != null -> {
                    lastMaterializedHashPerFile["${pair.id}:${remoteFile.relativePath}"] = remoteFile.sha256Hash
                    // If FileJump was just enabled and the remote file wasn't uploaded to FileJump yet, mirror it to FileJump!
                    val remoteHasFileJumpId = fileEngine.extractFileJumpId(remoteFile.contentPreview).isNotBlank()
                    if (!localFile.isDirectory && isFileJumpActive && !remoteHasFileJumpId && localFile.sha256Hash == remoteFile.sha256Hash) {
                        uploadLocalItemToCloud(
                            pairFolderName = pair.name,
                            pairId = pair.id,
                            existingRemoteFile = remoteFile,
                            localItem = localFile,
                            version = remoteFile.version
                        )
                    }

                    if (localFile.isDirectory || localFile.sha256Hash == remoteFile.sha256Hash) {
                        unchangedCount++
                        cacheWatchedFileLocally(pair.id, localFile, remoteFile.sourceDeviceName)
                    } else {
                        when (policy) {
                            ConflictPolicy.KEEP_MOST_RECENT -> {
                                if (localFile.lastModifiedEpochMs >= remoteFile.lastModifiedEpochMs) {
                                    // Local file is more recent -> Local wins, push to FileJump + Firebase Index
                                    val deltaSec = (localFile.lastModifiedEpochMs - remoteFile.lastModifiedEpochMs) / 1000.0
                                    val storageSummary = uploadLocalItemToCloud(
                                        pairFolderName = pair.name,
                                        pairId = pair.id,
                                        existingRemoteFile = remoteFile,
                                        localItem = localFile,
                                        version = remoteFile.version + 1L
                                    )
                                    lastMaterializedHashPerFile["${pair.id}:${localFile.relativePath}"] = localFile.sha256Hash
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
                                        fileName = localFile.relativePath,
                                        details = "KEEP MOST RECENT: Local file '$canonicalPath/${localFile.relativePath}' on $currentDeviceName (${formatEpochMs(localFile.lastModifiedEpochMs)}, +${"%.1f".format(deltaSec)}s newer) replaced older revision in $storageSummary from ${remoteFile.sourceDeviceName} (${formatEpochMs(remoteFile.lastModifiedEpochMs)}).",
                                        bytesTransferred = localFile.sizeBytes
                                    )
                                } else {
                                    // Remote file in FileJump/Cloud is more recent -> Remote wins, overwrite local path
                                    val deltaSec = (remoteFile.lastModifiedEpochMs - localFile.lastModifiedEpochMs) / 1000.0
                                    val rawBytes = downloadRemoteBytesFromCloud(remoteFile)
                                    val updatedLocal = fileEngine.writeLocalFileOrDirectory(
                                        pairLocalUriOrPath = canonicalPath,
                                        relativePath = remoteFile.relativePath,
                                        fileName = remoteFile.fileName,
                                        mimeType = remoteFile.mimeType,
                                        rawBytes = rawBytes,
                                        targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
                                    )
                                    lastMaterializedHashPerFile["${pair.id}:${remoteFile.relativePath}"] = remoteFile.sha256Hash
                                    conflictWinsCount++
                                    downloadedCount++
                                    bytesMoved += rawBytes.size.toLong()
                                    if (updatedLocal != null) {
                                        cacheWatchedFileLocally(pair.id, updatedLocal, remoteFile.sourceDeviceName)
                                    }
                                    recordAuditLog(
                                        pairId = pair.id,
                                        pairName = pair.name,
                                        level = "CONFLICT",
                                        transport = transportLabel,
                                        action = "KEEP_MOST_RECENT_REMOTE_WIN",
                                        fileName = remoteFile.relativePath,
                                        details = "KEEP MOST RECENT: Newer file from ${remoteFile.sourceDeviceName} (${formatEpochMs(remoteFile.lastModifiedEpochMs)}, +${"%.1f".format(deltaSec)}s newer) downloaded from $backendName and overwrote older local file at '$canonicalPath/${remoteFile.relativePath}' on $currentDeviceName.",
                                        bytesTransferred = rawBytes.size.toLong()
                                    )
                                }
                            }

                            ConflictPolicy.SOURCE_WINS -> {
                                val storageSummary = uploadLocalItemToCloud(
                                    pairFolderName = pair.name,
                                    pairId = pair.id,
                                    existingRemoteFile = remoteFile,
                                    localItem = localFile,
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
                                    fileName = localFile.relativePath,
                                    details = "Local-Wins policy pushed '$canonicalPath/${localFile.relativePath}' to $storageSummary over remote version from ${remoteFile.sourceDeviceName}.",
                                    bytesTransferred = localFile.sizeBytes
                                )
                            }

                            ConflictPolicy.KEEP_BOTH -> {
                                val conflictCopyName = "${remoteFile.fileName.substringBeforeLast('.')}_conflict_${remoteFile.sourceDeviceName.replace(" ", "_")}.${remoteFile.fileName.substringAfterLast('.', "bak")}"
                                val rawBytes = downloadRemoteBytesFromCloud(remoteFile)
                                fileEngine.writeLocalFileOrDirectory(
                                    pairLocalUriOrPath = canonicalPath,
                                    relativePath = conflictCopyName,
                                    fileName = conflictCopyName,
                                    mimeType = remoteFile.mimeType,
                                    rawBytes = rawBytes,
                                    targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
                                )
                                conflictWinsCount++
                                downloadedCount++
                                bytesMoved += rawBytes.size.toLong()
                                recordAuditLog(
                                    pairId = pair.id,
                                    pairName = pair.name,
                                    level = "CONFLICT",
                                    transport = transportLabel,
                                    action = "KEEP_BOTH_BRANCHED",
                                    fileName = localFile.relativePath,
                                    details = "Keep-Both policy preserved local '${localFile.relativePath}' and saved remote revision as '$conflictCopyName'.",
                                    bytesTransferred = rawBytes.size.toLong()
                                )
                            }
                        }
                    }
                }
            }
        }

        val finalScan = fileEngine.scanSyncTarget(canonicalPath, pair.includeSubfolders)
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

        val summary = "Synced '$canonicalPath' via $backendName: $uploadedCount uploaded, $downloadedCount downloaded, $conflictWinsCount conflict(s) resolved."
        _transferProgress.value = ActiveTransferProgress(
            isSyncing = false,
            currentPairName = pair.name,
            currentFileName = "",
            processedFiles = allPaths.size,
            totalFiles = allPaths.size,
            conflictsResolvedKeepRecent = conflictWinsCount,
            statusMessage = summary
        )
        if (uploadedCount > 0 || downloadedCount > 0 || conflictWinsCount > 0) {
            _bannerNotice.value = summary
        }
    }

    /**
     * Uploads a local file or directory to FileJump (`/SageSaveSync/<pairFolderName>/<relativePath>`)
     * when the user has entered their FileJump API Token in Settings, and publishes the real-time
     * notification metadata to Firebase Firestore (`cloud_files`).
     * Falls back to Firebase inline/multi-chunk storage if FileJump token is not set.
     */
    private suspend fun uploadLocalItemToCloud(
        pairFolderName: String,
        pairId: String,
        existingRemoteFile: CloudSyncFile?,
        localItem: ScannedFileItem,
        version: Long
    ): String {
        val existingFileId = existingRemoteFile?.id
        val targetDocId = existingFileId ?: "${pairId}_${localItem.relativePath}"
        val hasFileJumpToken = fileJumpClient.getApiToken().isNotBlank()

        var payloadEnvelope: String
        var storageDescription: String

        if (localItem.isDirectory) {
            if (hasFileJumpToken) {
                val fjFolderId = fileJumpClient.ensureFolderHierarchy(pairFolderName, localItem.relativePath).getOrNull()
                storageDescription = if (fjFolderId != null) {
                    "FileJump (/SageSaveSync/$pairFolderName/${localItem.relativePath} • Folder #$fjFolderId)"
                } else {
                    "Firebase Cloud"
                }
            } else {
                storageDescription = "Firebase Cloud"
            }
            payloadEnvelope = "${WifiDirectAndFileEngine.FOLDER_PAYLOAD_PREFIX}${localItem.relativePath}"
        } else {
            val previousFjId = existingRemoteFile?.contentPreview?.let { fileEngine.extractFileJumpId(it) }
            val uploadedFileJumpId = if (hasFileJumpToken) {
                fileJumpClient.uploadBinaryFile(
                    pairFolderName = pairFolderName,
                    relativePath = localItem.relativePath,
                    fileName = localItem.fileName,
                    mimeType = localItem.mimeType,
                    rawBytes = localItem.rawBytes,
                    previousFileJumpId = previousFjId
                ).getOrNull()
            } else {
                null
            }

            if (!uploadedFileJumpId.isNullOrBlank()) {
                payloadEnvelope = fileEngine.encodeFileJumpEnvelope(uploadedFileJumpId, localItem.rawBytes)
                storageDescription = "FileJump (/SageSaveSync/$pairFolderName • File #$uploadedFileJumpId)"
            } else if (localItem.rawBytes.size > WifiDirectAndFileEngine.MAX_INLINE_BINARY_BYTES) {
                val base64Chunks = fileEngine.splitBytesIntoBase64Chunks(localItem.rawBytes)
                cloudRepository.uploadFileChunks(
                    fileDocId = targetDocId,
                    pairId = pairId,
                    sha256Hash = localItem.sha256Hash,
                    base64Chunks = base64Chunks
                )
                payloadEnvelope = fileEngine.encodePayloadEnvelope(localItem.rawBytes)
                storageDescription = "Firebase Multi-Chunk (${base64Chunks.size} chunks)"
            } else {
                payloadEnvelope = fileEngine.encodePayloadEnvelope(localItem.rawBytes)
                storageDescription = "Firebase Cloud"
            }
        }

        cloudRepository.upsertCloudFile(
            existingFileId = existingFileId,
            pairId = pairId,
            relativePath = localItem.relativePath,
            fileName = localItem.fileName,
            mimeType = localItem.mimeType,
            sizeBytes = localItem.sizeBytes,
            lastModifiedEpochMs = localItem.lastModifiedEpochMs,
            sha256Hash = localItem.sha256Hash,
            sourceDeviceId = currentDeviceId,
            sourceDeviceName = currentDeviceName,
            contentPreview = payloadEnvelope,
            version = version
        )
        return storageDescription
    }

    /**
     * Downloads raw binary bytes for a remote file:
     * 1. If the file has a FileJump ID (`FJ_V1:<fileJumpId>|...`) and FileJump token is configured,
     *    downloads directly from FileJump (`GET /api/v1/files/{id}/download`) at full HTTP speed.
     * 2. Otherwise falls back to Firebase multi-chunk or inline Base64 payload.
     */
    private suspend fun downloadRemoteBytesFromCloud(
        remoteFile: CloudSyncFile
    ): ByteArray {
        if (remoteFile.mimeType == WifiDirectAndFileEngine.FOLDER_MIME_TYPE ||
            remoteFile.contentPreview.startsWith(WifiDirectAndFileEngine.FOLDER_PAYLOAD_PREFIX)
        ) {
            return ByteArray(0)
        }
        val fileJumpId = fileEngine.extractFileJumpId(remoteFile.contentPreview)
        if (fileJumpId.isNotBlank() && fileJumpClient.getApiToken().isNotBlank()) {
            val fjBytes = fileJumpClient.downloadBinaryFile(fileJumpId).getOrNull()
            if (fjBytes != null && (fjBytes.isNotEmpty() || remoteFile.sizeBytes == 0L)) {
                return fjBytes
            }
        }
        if (fileEngine.isChunkedEnvelope(remoteFile.contentPreview)) {
            val totalChunks = fileEngine.extractChunkCount(remoteFile.contentPreview)
            if (totalChunks > 0) {
                val downloadedChunks = cloudRepository.downloadFileChunks(
                    fileDocId = remoteFile.id,
                    totalChunks = totalChunks
                ).getOrNull()
                if (!downloadedChunks.isNullOrEmpty()) {
                    return fileEngine.reassembleBase64Chunks(downloadedChunks)
                }
            }
        }
        return fileEngine.decodeRawBytesFromEnvelope(remoteFile.contentPreview)
    }

    fun saveOrSimulateFileRevision(
        pair: SyncPair,
        relativePath: String,
        fileName: String,
        newContent: String,
        simulateOrigin: String
    ) {
        viewModelScope.launch {
            val canonicalPath = fileEngine.resolveToCanonicalStoragePath(pair.localUri)
            val nowMs = System.currentTimeMillis()
            val bytes = newContent.toByteArray(Charsets.UTF_8)
            val sha = fileEngine.computeSha256(bytes)
            val envelope = fileEngine.encodePayloadEnvelope(bytes = bytes)

            when (simulateOrigin) {
                "LOCAL_NOW" -> {
                    val saved = fileEngine.writeLocalFileContent(
                        pairLocalUri = canonicalPath,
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
                            fileName = "$canonicalPath/$relativePath",
                            details = "Saved '$canonicalPath/$relativePath' locally on $currentDeviceName (timestamp ${formatEpochMs(nowMs)}, SHA-256 ${sha.take(12)}…).",
                            bytesTransferred = saved.sizeBytes
                        )
                        executeSyncForPair(pair)
                    }
                }

                "REMOTE_NEWER" -> {
                    val newerMs = nowMs + 45_000L
                    val peerName = "Secondary Android Device (Peer)"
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
                        sourceDeviceId = "dev_secondary_peer",
                        sourceDeviceName = peerName,
                        contentPreview = envelope,
                        version = (existingCloud?.version ?: 1L) + 1L
                    )
                    delay(200)
                    executeSyncForPair(pair)
                }

                "REMOTE_OLDER" -> {
                    val olderMs = (nowMs - 120_000L).coerceAtLeast(1000L)
                    val peerName = "Secondary Android Device (Peer)"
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
                        sourceDeviceId = "dev_secondary_peer",
                        sourceDeviceName = peerName,
                        contentPreview = envelope,
                        version = (existingCloud?.version ?: 1L) + 1L
                    )
                    delay(200)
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
                details = "Started Wi-Fi Direct / LAN TCP ServerSocket on ${fileEngine.resolveLocalIpv4Address()}:8988.",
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
                    val canonicalPath = fileEngine.resolveToCanonicalStoragePath(targetPair.localUri)
                    val currentLocal = fileEngine.scanSyncTarget(
                        canonicalPath,
                        targetPair.includeSubfolders
                    ).associateBy { it.relativePath }

                    for (inc in incomingFiles) {
                        val existing = currentLocal[inc.relativePath]
                        val shouldApply = existing == null ||
                            (existing.sha256Hash != inc.sha256Hash && inc.lastModifiedEpochMs >= existing.lastModifiedEpochMs)
                        if (shouldApply) {
                            val written = fileEngine.writeLocalFileOrDirectory(
                                pairLocalUriOrPath = canonicalPath,
                                relativePath = inc.relativePath,
                                fileName = inc.fileName,
                                mimeType = inc.mimeType,
                                rawBytes = inc.rawBytes,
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
                                    fileName = "$canonicalPath/${inc.relativePath}",
                                    details = "Received '$canonicalPath/${inc.relativePath}' over Wi-Fi Direct TCP Socket from $peerDeviceName (${formatBytes(inc.sizeBytes)}).",
                                    bytesTransferred = inc.sizeBytes
                                )
                            }
                        }
                    }
                }
                appliedCount
            }
        }
    }

    fun pushPairOverWifiDirectSocket(pair: SyncPair, targetHostIp: String, targetPort: Int = 8988) {
        viewModelScope.launch {
            val canonicalPath = fileEngine.resolveToCanonicalStoragePath(pair.localUri)
            val files = fileEngine.scanSyncTarget(canonicalPath, pair.includeSubfolders)
            val totalBytes = files.sumOf { it.sizeBytes }
            _bannerNotice.value = "Sending ${files.size} item(s) from '$canonicalPath' to $targetHostIp:$targetPort..."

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
                    fileName = "${files.size} items",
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
                    details = "Direct socket transfer to $targetHostIp:$targetPort failed: ${err.localizedMessage}.",
                    bytesTransferred = 0L
                )
                _bannerNotice.value = "P2P transfer failed: ${err.localizedMessage}"
            }
        }
    }

    fun clearLocalAuditLogs() {
        viewModelScope.launch {
            localDao.clearAllLogs()
            _bannerNotice.value = "Cleared local activity log."
        }
    }

    fun buildExportableAuditLogReport(): String {
        val localLogs = localLogsState.value
        val cloudLogs = (cloudLogsState.value as? UiState.Success)?.data.orEmpty()
        val sb = StringBuilder()
        sb.appendLine("======================================================================")
        sb.appendLine("SAGESAVESYNC MULTI-DEVICE FILEJUMP & FIREBASE CLOUD AUDIT LOG")
        sb.appendLine("Generated by: $currentDeviceName ($currentDeviceId)")
        sb.appendLine("Export Timestamp: ${formatEpochMs(System.currentTimeMillis())}")
        sb.appendLine("Local Entries: ${localLogs.size} | Cloud Fleet Entries: ${cloudLogs.size}")
        sb.appendLine("======================================================================")
        sb.appendLine()

        localLogs.forEach { log ->
            sb.appendLine("[${formatEpochMs(log.timestampEpochMs)}] [${log.level}] [${log.transport}] [${log.action}]")
            sb.appendLine("  Folder: ${log.pairName} | File: ${log.fileName} | Device: ${log.deviceName} | Bytes: ${log.bytesTransferred}")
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
