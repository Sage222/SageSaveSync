package com.example.ui

import android.os.Build
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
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
import com.example.data.SyncDevice
import com.example.data.SyncDirection
import com.example.data.SyncPair
import com.example.data.SyncTargetType
import com.example.data.UiState
import com.example.data.WifiDirectAndFileEngine
import com.example.data.WifiDirectPeerUi
import com.example.data.WifiDirectState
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
    val transferredBytes: Long = 0L,
    val totalBytes: Long = 0L,
    val conflictsResolvedKeepRecent: Int = 0,
    val statusMessage: String = "Idle • All folders in sync"
) {
    val progressFraction: Float
        get() = when {
            totalBytes > 0L -> (transferredBytes.toFloat() / totalBytes.toFloat()).coerceIn(0f, 1f)
            totalFiles > 0 -> (processedFiles.toFloat() / totalFiles.toFloat()).coerceIn(0f, 1f)
            else -> 0f
        }
}

class SyncViewModel(
    private val localDao: LocalSyncDao,
    val fileEngine: WifiDirectAndFileEngine,
    val fileJumpClient: FileJumpClient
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
    private var activeSyncJob: Job? = null

    @Volatile
    private var cancelRequested: Boolean = false

    val syncPairsState: StateFlow<UiState<List<SyncPair>>> =
        fileJumpClient.manifestState
            .map<_, UiState<List<SyncPair>>> { state ->
                UiState.Success(state.pairs.sortedByDescending { it.updatedEpochMs })
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Success(fileJumpClient.manifestState.value.pairs)
            )

    val cloudFilesState: StateFlow<UiState<List<CloudSyncFile>>> =
        fileJumpClient.manifestState
            .map<_, UiState<List<CloudSyncFile>>> { state ->
                UiState.Success(state.files.sortedByDescending { it.lastModifiedEpochMs })
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Success(fileJumpClient.manifestState.value.files)
            )

    val localLogsState: StateFlow<List<LocalSyncLogEntity>> =
        localDao.observeAllLogs()
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = emptyList()
            )

    val cloudLogsState: StateFlow<UiState<List<CloudSyncLog>>> =
        localLogsState
            .map<List<LocalSyncLogEntity>, UiState<List<CloudSyncLog>>> { list ->
                UiState.Success(
                    list.map { l ->
                        CloudSyncLog(
                            id = l.localId.toString(),
                            pairId = l.pairId,
                            pairName = l.pairName,
                            level = l.level,
                            transport = l.transport,
                            action = l.action,
                            fileName = l.fileName,
                            details = l.details,
                            deviceName = l.deviceName,
                            bytesTransferred = l.bytesTransferred,
                            timestampEpochMs = l.timestampEpochMs
                        )
                    }
                )
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Success(emptyList())
            )

    val devicesState: StateFlow<UiState<List<SyncDevice>>> =
        fileJumpClient.manifestState
            .map<_, UiState<List<SyncDevice>>> { state ->
                val list = state.devices.ifEmpty {
                    listOf(
                        SyncDevice(
                            id = currentDeviceId,
                            deviceName = currentDeviceName,
                            deviceModel = Build.MODEL,
                            transportMode = "FILEJUMP_AND_P2P",
                            ipAddress = fileEngine.resolveLocalIpv4Address(),
                            online = true,
                            syncedFilesCount = state.files.size.toLong()
                        )
                    )
                }
                UiState.Success(list.sortedByDescending { it.updatedEpochMs })
            }
            .stateIn(
                scope = viewModelScope,
                started = SharingStarted.WhileSubscribed(5000L),
                initialValue = UiState.Success(emptyList())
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
    }

    fun refreshPermissionState() {
        val granted = fileEngine.hasAllFilesAccessPermission()
        val wasGranted = _hasAllFilesAccess.value
        _hasAllFilesAccess.value = granted
        if (granted && !wasGranted) {
            _bannerNotice.value = "All Files Access granted. Tap 'Sync All Folders' whenever you are ready to sync."
        }
    }

    private suspend fun registerLocalDeviceInManifest(syncedCount: Long) {
        val now = System.currentTimeMillis()
        val thisDevice = SyncDevice(
            id = currentDeviceId,
            deviceName = currentDeviceName,
            deviceModel = Build.MODEL,
            transportMode = "FILEJUMP_AND_P2P",
            ipAddress = fileEngine.resolveLocalIpv4Address(),
            online = true,
            syncedFilesCount = syncedCount,
            updatedEpochMs = now
        )
        fileJumpClient.updateAndPushManifest { state ->
            val others = state.devices.filterNot { it.id == currentDeviceId }
            state.copy(devices = others + thisDevice)
        }
    }

    /**
     * Saves the FileJump API Token entered in the in-app Settings dialog and verifies the
     * connection against `https://filejump.com/api/v1/folders`. Does not automatically run a sync
     * until the user explicitly presses a Sync button.
     */
    fun saveAndTestFileJumpSettings(apiToken: String, syncAcrossDevices: Boolean = true) {
        viewModelScope.launch {
            fileJumpClient.saveApiTokenLocally(apiToken)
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
                    details = "Connected to FileJump REST API v1 and verified root folder '/${FileJumpClient.ROOT_FOLDER_NAME}' (Folder ID #$rootId). Ready for manual sync.",
                    bytesTransferred = 0L
                )
                _bannerNotice.value = "Connected to FileJump (/SageSaveSync #$rootId). Tap 'Sync All Folders' whenever you are ready to sync."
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
            // Always normalize to the exact relative path from Internal Storage root (/storage/emulated/0/)
            // e.g. "DOS Games" or "Android/data/com.something.something"
            val relativeRootPath = fileEngine.extractRelativeStoragePath(
                if (localUriOrPath.isNotBlank()) localUriOrPath else name
            )
            val canonicalPath = fileEngine.resolveRelativePathToLocalStorage(relativeRootPath)
            val targetDir = File(canonicalPath)
            if (!targetDir.exists()) {
                try {
                    targetDir.mkdirs()
                } catch (_: Exception) {
                }
            }

            val pairId = fileEngine.buildCanonicalPairId(relativeRootPath)
            val scanned = fileEngine.scanSyncTarget(canonicalPath, includeSubfolders)
            val totalBytes = scanned.sumOf { it.sizeBytes }

            val createdPair = SyncPair(
                id = pairId,
                name = relativeRootPath,
                localUri = canonicalPath,
                targetType = targetType.name,
                conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
                syncDirection = syncDirection.name,
                autoSync = false,
                includeSubfolders = includeSubfolders,
                fileCount = scanned.size.toLong(),
                totalBytes = totalBytes,
                lastSyncStatus = "READY_TO_SYNC",
                lastSyncedDeviceName = currentDeviceName,
                updatedEpochMs = System.currentTimeMillis()
            )

            fileJumpClient.updateAndPushManifest { state ->
                val others = state.pairs.filterNot { it.id == pairId }
                state.copy(pairs = others + createdPair)
            }

            recordAuditLog(
                pairId = pairId,
                pairName = relativeRootPath,
                level = "INFO",
                transport = if (targetType == SyncTargetType.WIFI_DIRECT) "WIFI_DIRECT" else "CLOUD",
                action = "FOLDER_PAIR_ADDED",
                fileName = canonicalPath,
                details = "Configured 1:1 mirror between Internal Storage '$canonicalPath' and FileJump '/SageSaveSync/$relativeRootPath' (${scanned.size} local items, ${formatBytes(totalBytes)}). Ready for manual sync.",
                bytesTransferred = 0L
            )
            _bannerNotice.value = "Added '$canonicalPath' ↔ FileJump '/SageSaveSync/$relativeRootPath'. Tap 'Sync Now' when you are ready to sync."
        }
    }

    fun updatePairConflictPolicy(pair: SyncPair, newPolicy: ConflictPolicy) {
        viewModelScope.launch {
            val canonicalPath = fileEngine.resolveToCanonicalStoragePath(pair.localUri)
            val updatedPair = pair.copy(
                conflictPolicy = newPolicy.name,
                lastSyncedDeviceName = currentDeviceName,
                updatedEpochMs = System.currentTimeMillis()
            )
            fileJumpClient.updateAndPushManifest { state ->
                state.copy(pairs = state.pairs.map { if (it.id == pair.id) updatedPair else it })
            }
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
            val updatedPair = pair.copy(
                autoSync = nextAuto,
                lastSyncedDeviceName = currentDeviceName,
                updatedEpochMs = System.currentTimeMillis()
            )
            fileJumpClient.updateAndPushManifest { state ->
                state.copy(pairs = state.pairs.map { if (it.id == pair.id) updatedPair else it })
            }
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
            fileJumpClient.updateAndPushManifest { state ->
                state.copy(
                    pairs = state.pairs.filterNot { it.id == pair.id },
                    files = state.files.filterNot { it.pairId == pair.id }
                )
            }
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

    /**
     * Safely cancels an active synchronization transfer immediately, aborting any in-flight HTTP
     * stream and committing the manifest checkpoint for all files completed so far.
     */
    fun cancelActiveSync() {
        cancelRequested = true
        fileJumpClient.cancelActiveTransferCall()
        activeSyncJob?.cancel()
        _transferProgress.value = _transferProgress.value.copy(
            statusMessage = "Canceling sync & saving manifest checkpoint..."
        )
        _bannerNotice.value = "Canceling active sync and saving checkpoint..."
    }

    fun syncAllPairsNow() {
        if (activeSyncJob?.isActive == true) return
        cancelRequested = false
        fileJumpClient.resetCancellation()
        activeSyncJob = viewModelScope.launch {
            try {
                if (fileJumpClient.getApiToken().isNotBlank()) {
                    _transferProgress.value = ActiveTransferProgress(
                        isSyncing = true,
                        currentPairName = "FileJump /SageSaveSync",
                        currentFileName = "Scanning /SageSaveSync on FileJump...",
                        processedFiles = 0,
                        totalFiles = 1,
                        statusMessage = "Discovering folders & files in FileJump /SageSaveSync..."
                    )
                    val pullRes = fileJumpClient.pullManifestFromFileJump()
                    if (pullRes.isFailure) {
                        val errMsg = pullRes.exceptionOrNull()?.localizedMessage ?: "Could not reach FileJump API"
                        recordAuditLog(
                            pairId = "filejump_sync",
                            pairName = "FileJump /SageSaveSync",
                            level = "ERROR",
                            transport = "CLOUD",
                            action = "FILEJUMP_SCAN_FAILED",
                            fileName = "/SageSaveSync",
                            details = "Failed to scan FileJump /SageSaveSync before sync: $errMsg",
                            bytesTransferred = 0L
                        )
                        _transferProgress.value = ActiveTransferProgress(
                            isSyncing = false,
                            statusMessage = "Sync failed: $errMsg"
                        )
                        _bannerNotice.value = "FileJump scan failed: $errMsg"
                        return@launch
                    }
                }
                val pairs = fileJumpClient.manifestState.value.pairs
                if (pairs.isEmpty()) {
                    _transferProgress.value = ActiveTransferProgress(isSyncing = false)
                    _bannerNotice.value = if (fileJumpClient.getApiToken().isBlank()) {
                        "Enter your FileJump API Token in Settings, or tap 'Add Folder' to select a folder."
                    } else {
                        "No folders found in FileJump '/SageSaveSync' yet. Tap 'Add Folder' on your source device to upload a folder."
                    }
                    return@launch
                }
                for (pair in pairs) {
                    if (cancelRequested || !isActive) break
                    executeSyncForPair(pair)
                }
            } catch (_: CancellationException) {
                _transferProgress.value = _transferProgress.value.copy(
                    isSyncing = false,
                    statusMessage = "Sync canceled • Checkpoint saved"
                )
            }
        }
    }

    fun syncSinglePairNow(pair: SyncPair) {
        if (activeSyncJob?.isActive == true) return
        cancelRequested = false
        fileJumpClient.resetCancellation()
        activeSyncJob = viewModelScope.launch {
            try {
                if (fileJumpClient.getApiToken().isNotBlank()) {
                    _transferProgress.value = ActiveTransferProgress(
                        isSyncing = true,
                        currentPairName = pair.name,
                        currentFileName = "Checking FileJump /SageSaveSync/${pair.name}...",
                        processedFiles = 0,
                        totalFiles = 1,
                        statusMessage = "Checking FileJump /SageSaveSync/${pair.name}..."
                    )
                    val pullRes = fileJumpClient.pullManifestFromFileJump()
                    if (pullRes.isFailure) {
                        val errMsg = pullRes.exceptionOrNull()?.localizedMessage ?: "Could not reach FileJump API"
                        recordAuditLog(
                            pairId = pair.id,
                            pairName = pair.name,
                            level = "ERROR",
                            transport = "CLOUD",
                            action = "FILEJUMP_SCAN_FAILED",
                            fileName = "/SageSaveSync/${pair.name}",
                            details = "Failed to scan FileJump /SageSaveSync before syncing '${pair.name}': $errMsg",
                            bytesTransferred = 0L
                        )
                        _transferProgress.value = ActiveTransferProgress(
                            isSyncing = false,
                            currentPairName = pair.name,
                            statusMessage = "Sync failed: $errMsg"
                        )
                        _bannerNotice.value = "FileJump scan failed: $errMsg"
                        return@launch
                    }
                }
                if (!cancelRequested && isActive) {
                    executeSyncForPair(pair)
                }
            } catch (_: CancellationException) {
                _transferProgress.value = _transferProgress.value.copy(
                    isSyncing = false,
                    statusMessage = "Sync canceled • Checkpoint saved"
                )
            }
        }
    }

    /**
     * Core Multi-Device Synchronization & "Keep Most Recent File" Engine using FileJump Cloud Storage
     * (`/SageSaveSync/<PairName>`) and Exact Canonical Path Materialization (`/storage/emulated/0/...`).
     */
    private suspend fun executeSyncForPair(pair: SyncPair) = syncMutex.withLock {
        val canonicalPath = fileEngine.resolveToCanonicalStoragePath(pair.localUri)
        val policy = ConflictPolicy.fromRaw(pair.conflictPolicy)
        val direction = SyncDirection.fromRaw(pair.syncDirection)
        val transportLabel = if (pair.targetType == SyncTargetType.WIFI_DIRECT.name) "WIFI_DIRECT" else "CLOUD"
        val isFileJumpActive = fileJumpClient.getApiToken().isNotBlank()
        val backendName = "FileJump (/SageSaveSync/${pair.name})"

        val rootDir = File(canonicalPath)
        if (!rootDir.exists()) {
            try {
                rootDir.mkdirs()
            } catch (_: Exception) {
            }
        }

        if (!isFileJumpActive && pair.targetType != SyncTargetType.WIFI_DIRECT.name) {
            _bannerNotice.value = "Please enter your FileJump API Token in Settings (gear icon) to sync '${pair.name}' with /SageSaveSync."
            _transferProgress.value = ActiveTransferProgress(
                isSyncing = false,
                currentPairName = pair.name,
                statusMessage = "Set your FileJump API Token in Settings first"
            )
            return@withLock
        }

        if (isFileJumpActive) {
            val ensureRootRes = fileJumpClient.ensureFolderHierarchy(pair.name, "")
            if (ensureRootRes.isFailure) {
                val errMsg = ensureRootRes.exceptionOrNull()?.localizedMessage
                    ?: "Could not create /SageSaveSync/${pair.name} on FileJump"
                recordAuditLog(
                    pairId = pair.id,
                    pairName = pair.name,
                    level = "ERROR",
                    transport = transportLabel,
                    action = "FOLDER_CREATE_FAILED",
                    fileName = pair.name,
                    details = "Failed to verify/create '$backendName': $errMsg",
                    bytesTransferred = 0L
                )
                _transferProgress.value = ActiveTransferProgress(
                    isSyncing = false,
                    currentPairName = pair.name,
                    statusMessage = "Folder setup failed: $errMsg"
                )
                _bannerNotice.value = "Cannot access $backendName: $errMsg"
                return@withLock
            }
        }

        _transferProgress.value = ActiveTransferProgress(
            isSyncing = true,
            currentPairName = pair.name,
            currentFileName = "Scanning $canonicalPath & $backendName...",
            processedFiles = 0,
            totalFiles = 1,
            transferredBytes = 0L,
            totalBytes = pair.totalBytes.coerceAtLeast(0L),
            statusMessage = "Scanning '${pair.name}' and $backendName..."
        )

        // Collapse any local numbered duplicate files (e.g. "test (1).txt" next to "test.txt") keeping the latest version
        collapseLocalNumberedDuplicateFiles(rootDir, pair.includeSubfolders)

        val localScanned = fileEngine.scanSyncTarget(canonicalPath, pair.includeSubfolders)
        val existingCloudFiles = fileJumpClient.manifestState.value.files
            .filter { it.pairId == pair.id }
        val previousWatchedMap = localDao.getFilesForPair(pair.id)
            .associateBy { it.relativePath.lowercase() }

        // Index by lowercase relativePath so case differences in DOS/Windows files match cleanly
        val localMap = localScanned.associateBy { it.relativePath.lowercase() }
        val remoteMap = existingCloudFiles.associateBy { it.relativePath.lowercase() }
        val allPathKeys = (localMap.keys + remoteMap.keys).sortedWith(
            compareBy<String> { it.count { ch -> ch == '/' } }.thenBy { it }
        )

        val totalBytesToSync = allPathKeys.sumOf { key ->
            maxOf(localMap[key]?.sizeBytes ?: 0L, remoteMap[key]?.sizeBytes ?: 0L)
        }

        var processed = 0
        var uploadedCount = 0
        var downloadedCount = 0
        var conflictWinsCount = 0
        var unchangedCount = 0
        var failedCount = 0
        var consecutiveFailures = 0
        var firstErrorMessage: String? = null
        var abortedDueToRepeatedErrors = false
        var bytesMoved = 0L
        var cumulativeBytesProcessed = 0L
        var dirtySinceLastCloudCheckpoint = 0

        val updatedFilesForPair = remoteMap.toMutableMap()

        fun saveLocalCheckpoint() {
            val nowMs = System.currentTimeMillis()
            val checkpointPair = pair.copy(
                fileCount = maxOf(localScanned.size.toLong(), updatedFilesForPair.size.toLong()),
                totalBytes = maxOf(totalBytesToSync, updatedFilesForPair.values.sumOf { it.sizeBytes }),
                lastSyncStatus = "SYNCING ($processed/${allPathKeys.size})",
                lastSyncedDeviceName = currentDeviceName,
                updatedEpochMs = nowMs
            )
            fileJumpClient.updateLocalCachedManifestOnly { state ->
                val otherPairs = state.pairs.filterNot { it.id == pair.id }
                val otherFiles = state.files.filterNot { it.pairId == pair.id }
                state.copy(
                    pairs = otherPairs + checkpointPair,
                    files = otherFiles + updatedFilesForPair.values
                )
            }
        }

        suspend fun maybePushCloudCheckpoint(force: Boolean = false) {
            if (!isFileJumpActive) return
            if (force || dirtySinceLastCloudCheckpoint >= 10) {
                dirtySinceLastCloudCheckpoint = 0
                val nowMs = System.currentTimeMillis()
                val checkpointPair = pair.copy(
                    fileCount = maxOf(localScanned.size.toLong(), updatedFilesForPair.size.toLong()),
                    totalBytes = maxOf(totalBytesToSync, updatedFilesForPair.values.sumOf { it.sizeBytes }),
                    lastSyncStatus = "SYNCING_CHECKPOINT ($processed/${allPathKeys.size})",
                    lastSyncedDeviceName = currentDeviceName,
                    updatedEpochMs = nowMs
                )
                fileJumpClient.updateAndPushManifest { state ->
                    val otherPairs = state.pairs.filterNot { it.id == pair.id }
                    val otherFiles = state.files.filterNot { it.pairId == pair.id }
                    state.copy(
                        pairs = otherPairs + checkpointPair,
                        files = otherFiles + updatedFilesForPair.values
                    )
                }
            }
        }

        fun updateLiveByteProgress(displayFile: String, currentItemIndex: Int, activeFileBytesSoFar: Long) {
            val currentTotalTransferred = (cumulativeBytesProcessed + activeFileBytesSoFar)
                .coerceIn(0L, totalBytesToSync.coerceAtLeast(1L))
            val pct = if (totalBytesToSync > 0L) {
                ((currentTotalTransferred * 100L) / totalBytesToSync).toInt().coerceIn(0, 100)
            } else if (allPathKeys.isNotEmpty()) {
                ((currentItemIndex * 100) / allPathKeys.size).coerceIn(0, 100)
            } else {
                100
            }
            _transferProgress.value = _transferProgress.value.copy(
                currentFileName = displayFile,
                processedFiles = currentItemIndex,
                totalFiles = allPathKeys.size.coerceAtLeast(1),
                transferredBytes = currentTotalTransferred,
                totalBytes = totalBytesToSync,
                conflictsResolvedKeepRecent = conflictWinsCount,
                statusMessage = "Syncing $displayFile ($currentItemIndex/${allPathKeys.size}) • ${formatBytes(currentTotalTransferred)} / ${formatBytes(totalBytesToSync)} ($pct%)"
            )
        }

        try {
            for (pathKey in allPathKeys) {
                if (cancelRequested) break
                if (consecutiveFailures >= 5 && uploadedCount == 0 && downloadedCount == 0) {
                    abortedDueToRepeatedErrors = true
                    break
                }

                processed++
                val localFile = localMap[pathKey]
                val remoteFile = remoteMap[pathKey]
                val displayFile = localFile?.fileName ?: remoteFile?.fileName ?: pathKey
                val itemTargetBytes = maxOf(localFile?.sizeBytes ?: 0L, remoteFile?.sizeBytes ?: 0L)

                updateLiveByteProgress(displayFile, processed, 0L)

                when {
                    // Case 1: Present locally on this device, not yet in FileJump -> Upload to FileJump
                    localFile != null && remoteFile == null -> {
                        var itemSucceeded = false
                        if (direction != SyncDirection.DOWNLOAD_ONLY) {
                            val uploadRes = uploadLocalItemToFileJump(
                                pairFolderName = pair.name,
                                pairId = pair.id,
                                existingRemoteFile = null,
                                localItem = localFile,
                                version = 1L,
                                onProgressBytes = { fileBytes ->
                                    updateLiveByteProgress(displayFile, processed, fileBytes)
                                }
                            )
                            uploadRes.onSuccess { (uploadedRecord, storageSummary) ->
                                itemSucceeded = true
                                consecutiveFailures = 0
                                updatedFilesForPair[pathKey] = uploadedRecord
                                lastMaterializedHashPerFile["${pair.id}:${localFile.relativePath}".lowercase()] = localFile.sha256Hash
                                uploadedCount++
                                bytesMoved += localFile.sizeBytes
                                dirtySinceLastCloudCheckpoint++
                                cacheWatchedFileLocally(pair.id, localFile, currentDeviceName)
                                saveLocalCheckpoint()
                                maybePushCloudCheckpoint(force = false)
                                recordAuditLog(
                                    pairId = pair.id,
                                    pairName = pair.name,
                                    level = "SUCCESS",
                                    transport = transportLabel,
                                    action = if (localFile.isDirectory) "SUBFOLDER_CREATED_FILEJUMP" else "UPLOADED_TO_FILEJUMP",
                                    fileName = localFile.relativePath,
                                    details = if (localFile.isDirectory) {
                                        "Created subfolder '$canonicalPath/${localFile.relativePath}' in $storageSummary."
                                    } else {
                                        "Uploaded '$canonicalPath/${localFile.relativePath}' (${formatBytes(localFile.sizeBytes)}, SHA-256: ${localFile.sha256Hash.take(12)}…, modified ${formatEpochMs(localFile.lastModifiedEpochMs)}) to $storageSummary."
                                    },
                                    bytesTransferred = localFile.sizeBytes
                                )
                            }.onFailure { err ->
                                if (!cancelRequested) {
                                    failedCount++
                                    consecutiveFailures++
                                    if (firstErrorMessage == null) {
                                        firstErrorMessage = err.localizedMessage ?: err.message ?: "Upload failed"
                                    }
                                    updatedFilesForPair.remove(pathKey)
                                    recordAuditLog(
                                        pairId = pair.id,
                                        pairName = pair.name,
                                        level = "ERROR",
                                        transport = transportLabel,
                                        action = "UPLOAD_FAILED",
                                        fileName = localFile.relativePath,
                                        details = "Failed to upload '$canonicalPath/${localFile.relativePath}' (${formatBytes(localFile.sizeBytes)}) to $backendName: ${err.localizedMessage}. Will retry on next sync.",
                                        bytesTransferred = 0L
                                    )
                                }
                            }
                        } else {
                            itemSucceeded = true
                        }
                        if (itemSucceeded) {
                            cumulativeBytesProcessed += itemTargetBytes
                        }
                        updateLiveByteProgress(displayFile, processed, 0L)
                    }

                    // Case 2: Present remotely in FileJump, missing locally on THIS device -> Download & create at exact same path!
                    localFile == null && remoteFile != null -> {
                        var itemSucceeded = false
                        if (direction != SyncDirection.UPLOAD_ONLY) {
                            val isDir = remoteFile.mimeType == WifiDirectAndFileEngine.FOLDER_MIME_TYPE ||
                                remoteFile.contentPreview.startsWith(WifiDirectAndFileEngine.FOLDER_PAYLOAD_PREFIX)

                            val written: ScannedFileItem? = if (isDir) {
                                fileEngine.writeLocalFileOrDirectory(
                                    pairLocalUriOrPath = canonicalPath,
                                    relativePath = remoteFile.relativePath,
                                    fileName = remoteFile.fileName,
                                    mimeType = WifiDirectAndFileEngine.FOLDER_MIME_TYPE,
                                    rawBytes = ByteArray(0),
                                    targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
                                )
                            } else {
                                streamOrDecodeRemoteFileToLocal(
                                    pairFolderName = pair.name,
                                    canonicalPath = canonicalPath,
                                    remoteFile = remoteFile,
                                    onProgressBytes = { fileBytes ->
                                        updateLiveByteProgress(displayFile, processed, fileBytes)
                                    }
                                )
                            }

                            if (written != null) {
                                itemSucceeded = true
                                consecutiveFailures = 0
                                val resolvedHash = if (remoteFile.sha256Hash.startsWith("FJ_") && !written.isDirectory) {
                                    written.sha256Hash
                                } else {
                                    remoteFile.sha256Hash
                                }
                                val writtenBytes = if (written.sizeBytes > 0L) written.sizeBytes else remoteFile.sizeBytes
                                updatedFilesForPair[pathKey] = remoteFile.copy(
                                    sha256Hash = resolvedHash,
                                    sizeBytes = writtenBytes
                                )
                                lastMaterializedHashPerFile["${pair.id}:${remoteFile.relativePath}".lowercase()] = resolvedHash
                                downloadedCount++
                                bytesMoved += writtenBytes
                                dirtySinceLastCloudCheckpoint++
                                cacheWatchedFileLocally(pair.id, written, remoteFile.sourceDeviceName)
                                saveLocalCheckpoint()
                                maybePushCloudCheckpoint(force = false)
                                val fjId = remoteFile.fileJumpId.ifBlank {
                                    fileEngine.extractFileJumpId(remoteFile.contentPreview)
                                }
                                val sourceStorage = "FileJump (/SageSaveSync/${pair.name}${if (fjId.isNotBlank()) " • File #$fjId" else ""})"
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
                                        "Downloaded '${written.localUriOrPath}' (${formatBytes(writtenBytes)}, SHA-256: ${resolvedHash.take(12)}…) from $sourceStorage (authored by ${remoteFile.sourceDeviceName} at ${formatEpochMs(remoteFile.lastModifiedEpochMs)})."
                                    },
                                    bytesTransferred = writtenBytes
                                )
                            } else if (!cancelRequested) {
                                failedCount++
                                consecutiveFailures++
                                if (firstErrorMessage == null) {
                                    firstErrorMessage = "Failed to download '${remoteFile.relativePath}' from $backendName"
                                }
                                recordAuditLog(
                                    pairId = pair.id,
                                    pairName = pair.name,
                                    level = "ERROR",
                                    transport = transportLabel,
                                    action = "DOWNLOAD_FAILED",
                                    fileName = remoteFile.relativePath,
                                    details = "Failed to download '${remoteFile.relativePath}' from $backendName to '$canonicalPath/${remoteFile.relativePath}'.",
                                    bytesTransferred = 0L
                                )
                            }
                        } else {
                            itemSucceeded = true
                        }
                        if (itemSucceeded) {
                            cumulativeBytesProcessed += itemTargetBytes
                        }
                        updateLiveByteProgress(displayFile, processed, 0L)
                    }

                    // Case 3: Exists both locally and remotely -> Skip if identical, or replace with the latest version in-place!
                    localFile != null && remoteFile != null -> {
                        var itemSucceeded = false
                        val prevWatched = previousWatchedMap[pathKey]
                        val lastSyncedHash = prevWatched?.sha256Hash
                            ?: lastMaterializedHashPerFile["${pair.id}:$pathKey"]

                        val remoteHasFileJumpId = remoteFile.fileJumpId.isNotBlank() ||
                            fileEngine.extractFileJumpId(remoteFile.contentPreview).isNotBlank()

                        if (localFile.isDirectory) {
                            if (isFileJumpActive && !remoteHasFileJumpId) {
                                uploadLocalItemToFileJump(
                                    pairFolderName = pair.name,
                                    pairId = pair.id,
                                    existingRemoteFile = remoteFile,
                                    localItem = localFile,
                                    version = remoteFile.version
                                ).onSuccess { (mirrored, _) ->
                                    itemSucceeded = true
                                    consecutiveFailures = 0
                                    updatedFilesForPair[pathKey] = mirrored
                                    uploadedCount++
                                    dirtySinceLastCloudCheckpoint++
                                    saveLocalCheckpoint()
                                }.onFailure { err ->
                                    if (!cancelRequested) {
                                        failedCount++
                                        consecutiveFailures++
                                        if (firstErrorMessage == null) {
                                            firstErrorMessage = err.localizedMessage ?: err.message ?: "Folder sync failed"
                                        }
                                        updatedFilesForPair.remove(pathKey)
                                    }
                                }
                            } else {
                                itemSucceeded = true
                                unchangedCount++
                            }
                            cacheWatchedFileLocally(pair.id, localFile, remoteFile.sourceDeviceName)
                        } else if (isFileJumpActive && !remoteHasFileJumpId) {
                            // Remote record had no FileJump ID yet -> upload now
                            uploadLocalItemToFileJump(
                                pairFolderName = pair.name,
                                pairId = pair.id,
                                existingRemoteFile = remoteFile,
                                localItem = localFile,
                                version = remoteFile.version + 1L,
                                onProgressBytes = { fileBytes ->
                                    updateLiveByteProgress(displayFile, processed, fileBytes)
                                }
                            ).onSuccess { (mirrored, storageSummary) ->
                                itemSucceeded = true
                                consecutiveFailures = 0
                                updatedFilesForPair[pathKey] = mirrored
                                lastMaterializedHashPerFile["${pair.id}:${localFile.relativePath}".lowercase()] = localFile.sha256Hash
                                uploadedCount++
                                bytesMoved += localFile.sizeBytes
                                dirtySinceLastCloudCheckpoint++
                                cacheWatchedFileLocally(pair.id, localFile, currentDeviceName)
                                saveLocalCheckpoint()
                                maybePushCloudCheckpoint(force = false)
                                recordAuditLog(
                                    pairId = pair.id,
                                    pairName = pair.name,
                                    level = "SUCCESS",
                                    transport = transportLabel,
                                    action = "UPLOADED_TO_FILEJUMP",
                                    fileName = localFile.relativePath,
                                    details = "Uploaded '$canonicalPath/${localFile.relativePath}' (${formatBytes(localFile.sizeBytes)}) to $storageSummary.",
                                    bytesTransferred = localFile.sizeBytes
                                )
                            }.onFailure { err ->
                                if (!cancelRequested) {
                                    failedCount++
                                    consecutiveFailures++
                                    if (firstErrorMessage == null) {
                                        firstErrorMessage = err.localizedMessage ?: err.message ?: "Upload failed"
                                    }
                                    updatedFilesForPair.remove(pathKey)
                                    recordAuditLog(
                                        pairId = pair.id,
                                        pairName = pair.name,
                                        level = "ERROR",
                                        transport = transportLabel,
                                        action = "UPLOAD_FAILED",
                                        fileName = localFile.relativePath,
                                        details = "Failed to upload '$canonicalPath/${localFile.relativePath}' to $backendName: ${err.localizedMessage}.",
                                        bytesTransferred = 0L
                                    )
                                }
                            }
                        } else {
                            // Smart Identical-File Verification:
                            // 1. If remoteFile already has a SHA-256 hash, compare directly.
                            // 2. If remoteFile has an "FJ_..." placeholder hash (e.g. after an interrupted sync before
                            //    the manifest was pushed), skip only if byte size AND local sync hash match!
                            val effectiveRemoteHash = if (remoteFile.sha256Hash.startsWith("FJ_")) {
                                val sameSize = localFile.sizeBytes == remoteFile.sizeBytes
                                val matchesPrevSynced = sameSize && (
                                    (prevWatched != null &&
                                        prevWatched.sizeBytes == localFile.sizeBytes &&
                                        prevWatched.sha256Hash == localFile.sha256Hash) ||
                                        (!lastSyncedHash.isNullOrBlank() && lastSyncedHash == localFile.sha256Hash)
                                    )
                                val matchesUntrackedInitialSizeAndTime = sameSize &&
                                    prevWatched == null &&
                                    remoteFile.sizeBytes > 0L &&
                                    localFile.lastModifiedEpochMs <= remoteFile.lastModifiedEpochMs + 5000L

                                if (matchesPrevSynced || matchesUntrackedInitialSizeAndTime) {
                                    localFile.sha256Hash
                                } else {
                                    remoteFile.sha256Hash
                                }
                            } else {
                                remoteFile.sha256Hash
                            }

                            if (localFile.sha256Hash == effectiveRemoteHash) {
                                // Files are identical -> Skip without replacing!
                                itemSucceeded = true
                                unchangedCount++
                                lastMaterializedHashPerFile["${pair.id}:${remoteFile.relativePath}".lowercase()] = effectiveRemoteHash
                                if (remoteFile.sha256Hash != effectiveRemoteHash) {
                                    updatedFilesForPair[pathKey] = remoteFile.copy(
                                        sha256Hash = effectiveRemoteHash,
                                        lastModifiedEpochMs = localFile.lastModifiedEpochMs
                                    )
                                    dirtySinceLastCloudCheckpoint++
                                    saveLocalCheckpoint()
                                }
                                cacheWatchedFileLocally(pair.id, localFile, remoteFile.sourceDeviceName)
                            } else {
                                // Content differs: determine which version is the latest using last-synced state + timestamps
                                val localUnchangedSinceLastSync = !lastSyncedHash.isNullOrBlank() &&
                                    localFile.sha256Hash == lastSyncedHash &&
                                    effectiveRemoteHash != lastSyncedHash
                                val remoteUnchangedSinceLastSync = !lastSyncedHash.isNullOrBlank() &&
                                    effectiveRemoteHash == lastSyncedHash &&
                                    localFile.sha256Hash != lastSyncedHash

                                val isLocalLatest = when {
                                    localUnchangedSinceLastSync -> false
                                    remoteUnchangedSinceLastSync -> true
                                    policy == ConflictPolicy.SOURCE_WINS -> true
                                    else -> localFile.lastModifiedEpochMs >= remoteFile.lastModifiedEpochMs
                                }

                                if (isLocalLatest) {
                                    val deltaSec = (localFile.lastModifiedEpochMs - remoteFile.lastModifiedEpochMs) / 1000.0
                                    uploadLocalItemToFileJump(
                                        pairFolderName = pair.name,
                                        pairId = pair.id,
                                        existingRemoteFile = remoteFile,
                                        localItem = localFile,
                                        version = remoteFile.version + 1L,
                                        onProgressBytes = { fileBytes ->
                                            updateLiveByteProgress(displayFile, processed, fileBytes)
                                        }
                                    ).onSuccess { (uploadedRecord, storageSummary) ->
                                        itemSucceeded = true
                                        consecutiveFailures = 0
                                        updatedFilesForPair[pathKey] = uploadedRecord
                                        lastMaterializedHashPerFile["${pair.id}:${localFile.relativePath}".lowercase()] = localFile.sha256Hash
                                        conflictWinsCount++
                                        uploadedCount++
                                        bytesMoved += localFile.sizeBytes
                                        dirtySinceLastCloudCheckpoint++
                                        cacheWatchedFileLocally(pair.id, localFile, currentDeviceName)
                                        saveLocalCheckpoint()
                                        maybePushCloudCheckpoint(force = false)
                                        recordAuditLog(
                                            pairId = pair.id,
                                            pairName = pair.name,
                                            level = "CONFLICT",
                                            transport = transportLabel,
                                            action = "KEEP_MOST_RECENT_LOCAL_WIN",
                                            fileName = localFile.relativePath,
                                            details = "KEEP LATEST VERSION: Local file '$canonicalPath/${localFile.relativePath}' on $currentDeviceName (${formatEpochMs(localFile.lastModifiedEpochMs)}, ${"%.1f".format(deltaSec)}s diff) replaced older revision in $storageSummary from ${remoteFile.sourceDeviceName}.",
                                            bytesTransferred = localFile.sizeBytes
                                        )
                                    }.onFailure { err ->
                                        if (!cancelRequested) {
                                            failedCount++
                                            consecutiveFailures++
                                            if (firstErrorMessage == null) {
                                                firstErrorMessage = err.localizedMessage ?: err.message ?: "Replace upload failed"
                                            }
                                            recordAuditLog(
                                                pairId = pair.id,
                                                pairName = pair.name,
                                                level = "ERROR",
                                                transport = transportLabel,
                                                action = "UPLOAD_FAILED",
                                                fileName = localFile.relativePath,
                                                details = "Failed to replace '${localFile.relativePath}' on $backendName: ${err.localizedMessage}.",
                                                bytesTransferred = 0L
                                            )
                                        }
                                    }
                                } else {
                                    val deltaSec = (remoteFile.lastModifiedEpochMs - localFile.lastModifiedEpochMs) / 1000.0
                                    val updatedLocal = streamOrDecodeRemoteFileToLocal(
                                        pairFolderName = pair.name,
                                        canonicalPath = canonicalPath,
                                        remoteFile = remoteFile,
                                        onProgressBytes = { fileBytes ->
                                            updateLiveByteProgress(displayFile, processed, fileBytes)
                                        }
                                    )
                                    if (updatedLocal != null) {
                                        itemSucceeded = true
                                        consecutiveFailures = 0
                                        val resolvedHash = updatedLocal.sha256Hash.ifBlank { effectiveRemoteHash }
                                        val writtenBytes = if (updatedLocal.sizeBytes > 0L) updatedLocal.sizeBytes else remoteFile.sizeBytes
                                        updatedFilesForPair[pathKey] = remoteFile.copy(
                                            sha256Hash = resolvedHash,
                                            sizeBytes = writtenBytes
                                        )
                                        lastMaterializedHashPerFile["${pair.id}:${remoteFile.relativePath}".lowercase()] = resolvedHash
                                        conflictWinsCount++
                                        downloadedCount++
                                        bytesMoved += writtenBytes
                                        dirtySinceLastCloudCheckpoint++
                                        cacheWatchedFileLocally(pair.id, updatedLocal, remoteFile.sourceDeviceName)
                                        saveLocalCheckpoint()
                                        maybePushCloudCheckpoint(force = false)
                                        recordAuditLog(
                                            pairId = pair.id,
                                            pairName = pair.name,
                                            level = "CONFLICT",
                                            transport = transportLabel,
                                            action = "KEEP_MOST_RECENT_REMOTE_WIN",
                                            fileName = remoteFile.relativePath,
                                            details = "KEEP LATEST VERSION: Newer file from ${remoteFile.sourceDeviceName} (${formatEpochMs(remoteFile.lastModifiedEpochMs)}, ${"%.1f".format(deltaSec)}s diff) downloaded from $backendName and overwrote older local file at '$canonicalPath/${remoteFile.relativePath}' on $currentDeviceName.",
                                            bytesTransferred = writtenBytes
                                        )
                                    } else if (!cancelRequested) {
                                        failedCount++
                                        consecutiveFailures++
                                        if (firstErrorMessage == null) {
                                            firstErrorMessage = "Failed to download newer '${remoteFile.relativePath}' from $backendName"
                                        }
                                        recordAuditLog(
                                            pairId = pair.id,
                                            pairName = pair.name,
                                            level = "ERROR",
                                            transport = transportLabel,
                                            action = "DOWNLOAD_FAILED",
                                            fileName = remoteFile.relativePath,
                                            details = "Failed to download newer version of '${remoteFile.relativePath}' from $backendName.",
                                            bytesTransferred = 0L
                                        )
                                    }
                                }
                            }
                        }
                        if (itemSucceeded) {
                            cumulativeBytesProcessed += itemTargetBytes
                        }
                        updateLiveByteProgress(displayFile, processed, 0L)
                    }
                }
            }
        } finally {
            withContext(NonCancellable) {
                val finalScan = fileEngine.scanSyncTarget(canonicalPath, pair.includeSubfolders)
                val finalBytes = finalScan.sumOf { it.sizeBytes }
                val allTransfersFailed = failedCount > 0 && uploadedCount == 0 && downloadedCount == 0
                val finalStatus = when {
                    cancelRequested -> "CANCELED_CHECKPOINT_SAVED"
                    allTransfersFailed -> "SYNC_FAILED"
                    failedCount > 0 -> "PARTIAL_SYNC ($failedCount retry pending)"
                    conflictWinsCount > 0 -> "CONFLICT_RESOLVED"
                    else -> "SYNCED"
                }
                val now = System.currentTimeMillis()

                val updatedPair = pair.copy(
                    fileCount = maxOf(finalScan.size.toLong(), updatedFilesForPair.size.toLong()),
                    totalBytes = maxOf(finalBytes, updatedFilesForPair.values.sumOf { it.sizeBytes }),
                    lastSyncStatus = finalStatus,
                    lastSyncedDeviceName = currentDeviceName,
                    updatedEpochMs = now
                )

                val thisDevice = SyncDevice(
                    id = currentDeviceId,
                    deviceName = currentDeviceName,
                    deviceModel = Build.MODEL,
                    transportMode = "FILEJUMP_AND_P2P",
                    ipAddress = fileEngine.resolveLocalIpv4Address(),
                    online = true,
                    syncedFilesCount = updatedPair.fileCount,
                    updatedEpochMs = now
                )

                // Only push .sagesavesync_manifest.json to FileJump when real work succeeded or everything is clean!
                // Never upload an empty manifest if every file upload failed.
                val shouldPushCloudManifest = uploadedCount > 0 || downloadedCount > 0 || (failedCount == 0 && !cancelRequested)
                if (shouldPushCloudManifest) {
                    fileJumpClient.updateAndPushManifest { state ->
                        val otherPairs = state.pairs.filterNot { it.id == pair.id }
                        val otherFiles = state.files.filterNot { it.pairId == pair.id }
                        val otherDevices = state.devices.filterNot { it.id == currentDeviceId }
                        state.copy(
                            pairs = otherPairs + updatedPair,
                            files = otherFiles + updatedFilesForPair.values,
                            devices = otherDevices + thisDevice
                        )
                    }
                } else {
                    fileJumpClient.updateLocalCachedManifestOnly { state ->
                        val otherPairs = state.pairs.filterNot { it.id == pair.id }
                        val otherFiles = state.files.filterNot { it.pairId == pair.id }
                        val otherDevices = state.devices.filterNot { it.id == currentDeviceId }
                        state.copy(
                            pairs = otherPairs + updatedPair,
                            files = otherFiles + updatedFilesForPair.values,
                            devices = otherDevices + thisDevice
                        )
                    }
                }

                val summary = when {
                    cancelRequested -> "Sync canceled for '$canonicalPath': $uploadedCount uploaded, $downloadedCount downloaded, $unchangedCount identical skipped (checkpoint saved)."
                    allTransfersFailed -> "Sync failed for '${pair.name}' ($failedCount error(s)${if (abortedDueToRepeatedErrors) ", stopped early" else ""}): ${firstErrorMessage ?: "Check Activity Log for details"}."
                    failedCount > 0 -> "Partial sync for '$canonicalPath': $uploadedCount uploaded, $downloadedCount downloaded, $unchangedCount identical skipped, $failedCount failed (${firstErrorMessage ?: "tap Sync to retry"})."
                    else -> "Synced '$canonicalPath' ↔ $backendName: $uploadedCount uploaded, $downloadedCount downloaded, $unchangedCount identical skipped, $conflictWinsCount conflict(s) resolved."
                }
                _transferProgress.value = ActiveTransferProgress(
                    isSyncing = false,
                    currentPairName = pair.name,
                    currentFileName = "",
                    processedFiles = processed,
                    totalFiles = allPathKeys.size,
                    transferredBytes = cumulativeBytesProcessed.coerceAtMost(totalBytesToSync),
                    totalBytes = totalBytesToSync,
                    conflictsResolvedKeepRecent = conflictWinsCount,
                    statusMessage = summary
                )
                _bannerNotice.value = summary
            }
        }
    }

    /**
     * Collapses any local `name (1).ext` numbered duplicate files in `dir` when `name.ext` also exists
     * in the same directory: overwrites `name.ext` with whichever version has the newer timestamp using
     * streaming copy and deletes the `name (1).ext` duplicate.
     */
    private fun collapseLocalNumberedDuplicateFiles(dir: File, includeSubfolders: Boolean) {
        try {
            if (!dir.exists() || !dir.isDirectory) return
            val children = dir.listFiles() ?: return
            val files = children.filter { it.isFile }
            if (files.size > 1) {
                val exactNamesLower = files.map { it.name.lowercase() }.toSet()
                val grouped = mutableMapOf<String, MutableList<File>>()
                val targetBaseNames = mutableMapOf<String, String>()

                for (f in files) {
                    val baseCandidate = fileJumpClient.stripNumberedSuffixIfDuplicate(f.name)
                    val useBase = if (baseCandidate != null && exactNamesLower.contains(baseCandidate.lowercase())) {
                        baseCandidate
                    } else {
                        f.name
                    }
                    val key = useBase.lowercase()
                    if (!targetBaseNames.containsKey(key) || useBase == baseCandidate) {
                        targetBaseNames[key] = useBase
                    }
                    grouped.getOrPut(key) { mutableListOf() }.add(f)
                }

                for ((key, group) in grouped) {
                    if (group.size <= 1) continue
                    val targetName = targetBaseNames[key] ?: continue
                    val newestFile = group.maxByOrNull { it.lastModified() } ?: group.first()
                    val newestTimestamp = newestFile.lastModified()
                    val canonicalBaseFile = File(dir, targetName)
                    if (newestFile.absolutePath != canonicalBaseFile.absolutePath) {
                        try {
                            newestFile.copyTo(canonicalBaseFile, overwrite = true)
                            canonicalBaseFile.setLastModified(newestTimestamp)
                        } catch (_: Exception) {
                        }
                    }
                    for (f in group) {
                        if (!f.name.equals(targetName, ignoreCase = true)) {
                            try {
                                f.delete()
                            } catch (_: Exception) {
                            }
                        }
                    }
                }
            }

            if (includeSubfolders) {
                children.filter { it.isDirectory }.forEach { sub ->
                    collapseLocalNumberedDuplicateFiles(sub, true)
                }
            }
        } catch (_: Exception) {
        }
    }

    /**
     * Uploads a local file or directory directly to FileJump (`/SageSaveSync/<pairFolderName>/<relativePath>`)
     * using streaming I/O and returns `Result<Pair<CloudSyncFile, String>>`.
     * Never swallows errors so failed uploads are never falsely marked as synced.
     */
    private suspend fun uploadLocalItemToFileJump(
        pairFolderName: String,
        pairId: String,
        existingRemoteFile: CloudSyncFile?,
        localItem: ScannedFileItem,
        version: Long,
        onProgressBytes: ((Long) -> Unit)? = null
    ): Result<Pair<CloudSyncFile, String>> {
        val targetDocId = existingRemoteFile?.id ?: "${pairId}_${localItem.relativePath}"
        val hasFileJumpToken = fileJumpClient.getApiToken().isNotBlank()

        val payloadEnvelope: String
        val uploadedFileJumpId: String
        val storageDescription: String

        if (localItem.isDirectory) {
            if (hasFileJumpToken) {
                val folderRes = fileJumpClient.ensureFolderHierarchy(pairFolderName, localItem.relativePath)
                val fjFolderId = folderRes.getOrElse { err ->
                    return Result.failure(err)
                }
                uploadedFileJumpId = fjFolderId
                storageDescription = "FileJump (/SageSaveSync/$pairFolderName/${localItem.relativePath} • Folder #$fjFolderId)"
            } else {
                uploadedFileJumpId = ""
                storageDescription = "Local Manifest (Set FileJump API Token in Settings to push online)"
            }
            payloadEnvelope = "${WifiDirectAndFileEngine.FOLDER_PAYLOAD_PREFIX}${localItem.relativePath}"
        } else {
            val previousFjId = existingRemoteFile?.fileJumpId?.ifBlank {
                fileEngine.extractFileJumpId(existingRemoteFile.contentPreview)
            }
            if (hasFileJumpToken) {
                val uploadRes = fileJumpClient.uploadBinaryFile(
                    pairFolderName = pairFolderName,
                    relativePath = localItem.relativePath,
                    fileName = localItem.fileName,
                    mimeType = localItem.mimeType,
                    rawBytes = localItem.rawBytes,
                    previousFileJumpId = previousFjId,
                    localUriOrPath = localItem.localUriOrPath,
                    fileSizeBytes = localItem.sizeBytes,
                    onProgressBytes = onProgressBytes
                )
                uploadedFileJumpId = uploadRes.getOrElse { err ->
                    return Result.failure(err)
                }
                payloadEnvelope = "${WifiDirectAndFileEngine.FILEJUMP_PAYLOAD_PREFIX}$uploadedFileJumpId|${localItem.contentPreview.take(180)}"
                storageDescription = "FileJump (/SageSaveSync/$pairFolderName • File #$uploadedFileJumpId)"
            } else {
                uploadedFileJumpId = ""
                payloadEnvelope = fileEngine.encodePayloadEnvelope(localItem.rawBytes)
                storageDescription = "Local Manifest (Set FileJump API Token in Settings to push online)"
            }
        }

        val record = CloudSyncFile(
            id = targetDocId,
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
            fileJumpId = uploadedFileJumpId,
            version = version
        )
        return Result.success(record to storageDescription)
    }

    /**
     * Streams a remote file from FileJump directly into `canonicalPath/remoteFile.relativePath`
     * without buffering large files in RAM. Falls back to decoding an inline payload envelope
     * only when no FileJump token is active or for small simulated revisions.
     */
    private suspend fun streamOrDecodeRemoteFileToLocal(
        pairFolderName: String,
        canonicalPath: String,
        remoteFile: CloudSyncFile,
        onProgressBytes: ((Long) -> Unit)? = null
    ): ScannedFileItem? {
        val fileJumpId = remoteFile.fileJumpId.ifBlank {
            fileEngine.extractFileJumpId(remoteFile.contentPreview)
        }
        if (fileJumpClient.getApiToken().isNotBlank()) {
            val streamed = fileJumpClient.downloadFileToLocalTarget(
                fileJumpId = fileJumpId,
                pairFolderName = pairFolderName,
                pairLocalUriOrPath = canonicalPath,
                relativePath = remoteFile.relativePath,
                fileName = remoteFile.fileName,
                mimeType = remoteFile.mimeType,
                targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs,
                onProgressBytes = onProgressBytes
            ).getOrNull()
            if (streamed != null) {
                return streamed
            }
        }
        val fallbackBytes = fileEngine.decodeRawBytesFromEnvelope(remoteFile.contentPreview)
        if (fallbackBytes.isNotEmpty() || remoteFile.sizeBytes == 0L) {
            onProgressBytes?.invoke(fallbackBytes.size.toLong())
            return fileEngine.writeLocalFileOrDirectory(
                pairLocalUriOrPath = canonicalPath,
                relativePath = remoteFile.relativePath,
                fileName = remoteFile.fileName,
                mimeType = remoteFile.mimeType,
                rawBytes = fallbackBytes,
                targetLastModifiedEpochMs = remoteFile.lastModifiedEpochMs
            )
        }
        return null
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

                "REMOTE_NEWER", "REMOTE_OLDER" -> {
                    val simulatedMs = if (simulateOrigin == "REMOTE_NEWER") {
                        nowMs + 45_000L
                    } else {
                        (nowMs - 120_000L).coerceAtLeast(1000L)
                    }
                    val peerName = "Secondary Android Device (FileJump Peer)"
                    val existingCloud = fileJumpClient.manifestState.value.files
                        .firstOrNull { it.pairId == pair.id && it.relativePath == relativePath }

                    val uploadedFjId = if (fileJumpClient.getApiToken().isNotBlank()) {
                        fileJumpClient.uploadBinaryFile(
                            pairFolderName = pair.name,
                            relativePath = relativePath,
                            fileName = fileName,
                            mimeType = fileEngine.guessMimeType(fileName),
                            rawBytes = bytes,
                            previousFileJumpId = existingCloud?.fileJumpId
                        ).getOrNull().orEmpty()
                    } else {
                        ""
                    }

                    val simulatedFile = CloudSyncFile(
                        id = existingCloud?.id ?: "${pair.id}_$relativePath",
                        pairId = pair.id,
                        relativePath = relativePath,
                        fileName = fileName,
                        mimeType = fileEngine.guessMimeType(fileName),
                        sizeBytes = bytes.size.toLong(),
                        lastModifiedEpochMs = simulatedMs,
                        sha256Hash = sha,
                        sourceDeviceId = "dev_filejump_peer",
                        sourceDeviceName = peerName,
                        contentPreview = if (uploadedFjId.isNotBlank()) {
                            fileEngine.encodeFileJumpEnvelope(uploadedFjId, bytes)
                        } else {
                            envelope
                        },
                        fileJumpId = uploadedFjId,
                        version = (existingCloud?.version ?: 1L) + 1L
                    )

                    fileJumpClient.updateAndPushManifest { state ->
                        val others = state.files.filterNot { it.pairId == pair.id && it.relativePath == relativePath }
                        state.copy(files = others + simulatedFile)
                    }
                    delay(150)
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
        val sb = StringBuilder()
        sb.appendLine("======================================================================")
        sb.appendLine("SAGESAVESYNC MULTI-DEVICE FILEJUMP (/SageSaveSync) & P2P AUDIT LOG")
        sb.appendLine("Generated by: $currentDeviceName ($currentDeviceId)")
        sb.appendLine("Export Timestamp: ${formatEpochMs(System.currentTimeMillis())}")
        sb.appendLine("Total Entries: ${localLogs.size}")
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
    }

    override fun onCleared() {
        super.onCleared()
        fileEngine.cleanup()
    }

    companion object {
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
