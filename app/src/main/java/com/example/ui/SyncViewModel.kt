package com.example.ui

import android.os.Build
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.example.data.CloudSyncFile
import com.example.data.CloudSyncLog
import com.example.data.ConflictPolicy
import com.example.data.FileJumpClient
import com.example.data.FileJumpStatus
import com.example.data.LocalSyncBaseline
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
import com.example.data.ZipArchiveEngine
import com.example.sync.SyncKeepAwakeService
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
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
import java.io.File
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

data class ActiveTransferProgress(
    val isSyncing: Boolean = false,
    val stageLabel: String = "",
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
    val fileJumpClient: FileJumpClient,
    val zipEngine: ZipArchiveEngine = ZipArchiveEngine(fileEngine.appContext, fileEngine)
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
        zipEngine.sweepStaleTempZips()
    }

    fun refreshPermissionState() {
        val granted = fileEngine.hasAllFilesAccessPermission()
        val wasGranted = _hasAllFilesAccess.value
        _hasAllFilesAccess.value = granted
        if (granted && !wasGranted) {
            _bannerNotice.value = "All Files Access granted. Tap 'Sync All Folders' whenever you are ready to sync."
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
                    details = "Connected to FileJump REST API v1 and verified flat root folder '/${FileJumpClient.ROOT_FOLDER_NAME}' (Folder ID #$rootId). Ready for manual ZIP sync.",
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
                conflictPolicy = conflictPolicy.name,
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
                details = "Configured versioned ZIP sync between '$canonicalPath' and FileJump '/SageSaveSync' (${scanned.size} local items, ${formatBytes(totalBytes)}). Ready for manual sync.",
                bytesTransferred = 0L
            )
            _bannerNotice.value = "Added '$canonicalPath' ↔ FileJump '/SageSaveSync' (ZIP sync). Tap 'Sync Now' when ready."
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
            zipEngine.clearLocalBaseline(pair.id)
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

    private fun setTransferProgress(next: ActiveTransferProgress) {
        _transferProgress.value = next
        if (next.isSyncing) {
            val pct = (next.progressFraction * 100f).toInt().coerceIn(0, 100)
            val indeterminate = next.totalBytes <= 0L &&
                (next.stageLabel.equals("Scanning", ignoreCase = true) || next.stageLabel.isBlank())
            SyncKeepAwakeService.updateProgress(
                context = fileEngine.appContext,
                stageLabel = next.stageLabel,
                pairName = next.currentPairName,
                statusMessage = next.statusMessage,
                progressPercent = pct,
                indeterminate = indeterminate
            )
        }
    }

    /**
     * Safely cancels an active synchronization transfer immediately, aborting any in-flight ZIP
     * stream or HTTP transfer and cleaning up temporary cache archives without altering cloud state.
     */
    fun cancelActiveSync() {
        cancelRequested = true
        fileJumpClient.cancelActiveTransferCall()
        activeSyncJob?.cancel()
        setTransferProgress(
            _transferProgress.value.copy(
                stageLabel = "Canceling",
                statusMessage = "Canceling sync & cleaning up temporary ZIP..."
            )
        )
        _bannerNotice.value = "Canceling active sync..."
    }

    fun syncAllPairsNow() {
        if (activeSyncJob?.isActive == true) return
        cancelRequested = false
        fileJumpClient.resetCancellation()
        activeSyncJob = viewModelScope.launch {
            var shouldPostCompletionNotice = false
            SyncKeepAwakeService.startKeepAwake(
                context = fileEngine.appContext,
                title = "Syncing All Folders",
                message = "Keeping tablet awake while checking FileJump /SageSaveSync...",
                onCancel = { cancelActiveSync() }
            )
            try {
                if (fileJumpClient.getApiToken().isNotBlank()) {
                    setTransferProgress(
                        ActiveTransferProgress(
                            isSyncing = true,
                            stageLabel = "Scanning",
                            currentPairName = "FileJump /SageSaveSync",
                            currentFileName = "Checking manifest & latest ZIP archives...",
                            processedFiles = 0,
                            totalFiles = 1,
                            statusMessage = "Checking FileJump /SageSaveSync manifest & ZIP archives..."
                        )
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
                            details = "Failed to check FileJump /SageSaveSync before sync: $errMsg",
                            bytesTransferred = 0L
                        )
                        _transferProgress.value = ActiveTransferProgress(
                            isSyncing = false,
                            statusMessage = "Sync failed: $errMsg"
                        )
                        _bannerNotice.value = "FileJump scan failed: $errMsg"
                        shouldPostCompletionNotice = true
                        return@launch
                    }
                }
                val pairs = fileJumpClient.manifestState.value.pairs
                if (pairs.isEmpty()) {
                    _transferProgress.value = ActiveTransferProgress(isSyncing = false)
                    _bannerNotice.value = if (fileJumpClient.getApiToken().isBlank()) {
                        "Enter your FileJump API Token in Settings, or tap 'Add Folder' to select a folder."
                    } else {
                        "No synced folders found in FileJump '/SageSaveSync' yet. Tap 'Add Folder' on your source device first."
                    }
                    return@launch
                }
                shouldPostCompletionNotice = true
                for (pair in pairs) {
                    if (cancelRequested || !isActive) break
                    executeSyncForPair(pair)
                }
            } catch (_: CancellationException) {
                shouldPostCompletionNotice = false
                _transferProgress.value = _transferProgress.value.copy(
                    isSyncing = false,
                    stageLabel = "",
                    statusMessage = "Sync canceled"
                )
            } finally {
                withContext(NonCancellable) {
                    val finalMsg = _transferProgress.value.statusMessage.takeIf {
                        shouldPostCompletionNotice && it.isNotBlank() && !it.startsWith("Idle")
                    }
                    val isErr = finalMsg != null &&
                        (finalMsg.contains("failed", ignoreCase = true) || finalMsg.contains("error", ignoreCase = true))
                    SyncKeepAwakeService.stopKeepAwake(
                        context = fileEngine.appContext,
                        finalSummary = finalMsg,
                        isError = isErr
                    )
                }
            }
        }
    }

    fun syncSinglePairNow(pair: SyncPair) {
        if (activeSyncJob?.isActive == true) return
        cancelRequested = false
        fileJumpClient.resetCancellation()
        activeSyncJob = viewModelScope.launch {
            var shouldPostCompletionNotice = false
            SyncKeepAwakeService.startKeepAwake(
                context = fileEngine.appContext,
                title = "Syncing ${pair.name}",
                message = "Keeping tablet awake while checking FileJump /SageSaveSync...",
                onCancel = { cancelActiveSync() }
            )
            try {
                if (fileJumpClient.getApiToken().isNotBlank()) {
                    setTransferProgress(
                        ActiveTransferProgress(
                            isSyncing = true,
                            stageLabel = "Scanning",
                            currentPairName = pair.name,
                            currentFileName = "Checking FileJump /SageSaveSync for '${pair.name}'...",
                            processedFiles = 0,
                            totalFiles = 1,
                            statusMessage = "Checking FileJump /SageSaveSync manifest for '${pair.name}'..."
                        )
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
                            fileName = "/SageSaveSync",
                            details = "Failed to check FileJump /SageSaveSync before syncing '${pair.name}': $errMsg",
                            bytesTransferred = 0L
                        )
                        _transferProgress.value = ActiveTransferProgress(
                            isSyncing = false,
                            currentPairName = pair.name,
                            statusMessage = "Sync failed: $errMsg"
                        )
                        _bannerNotice.value = "FileJump scan failed: $errMsg"
                        shouldPostCompletionNotice = true
                        return@launch
                    }
                }
                if (!cancelRequested && isActive) {
                    shouldPostCompletionNotice = true
                    executeSyncForPair(pair)
                }
            } catch (_: CancellationException) {
                shouldPostCompletionNotice = false
                _transferProgress.value = _transferProgress.value.copy(
                    isSyncing = false,
                    stageLabel = "",
                    statusMessage = "Sync canceled"
                )
            } finally {
                withContext(NonCancellable) {
                    val finalMsg = _transferProgress.value.statusMessage.takeIf {
                        shouldPostCompletionNotice && it.isNotBlank() && !it.startsWith("Idle")
                    }
                    val isErr = finalMsg != null &&
                        (finalMsg.contains("failed", ignoreCase = true) || finalMsg.contains("error", ignoreCase = true))
                    SyncKeepAwakeService.stopKeepAwake(
                        context = fileEngine.appContext,
                        finalSummary = finalMsg,
                        isError = isErr
                    )
                }
            }
        }
    }

    private enum class ZipSyncDecision {
        SKIP_UP_TO_DATE,
        ZIP_AND_UPLOAD,
        DOWNLOAD_AND_EXTRACT,
        EMPTY_BOTH
    }

    /**
     * Core Multi-Device Versioned ZIP-Bundle Synchronization Engine over flat FileJump `/SageSaveSync`:
     *
     * 1. Scans local folder & computes a deterministic content-based folder fingerprint.
     * 2. Compares against cloud `.sagesavesync_manifest.json` (`archiveVersion`, `archiveFingerprint`,
     *    `archiveFileJumpId`, `archiveUpdatedEpochMs`) and this device's persisted `LocalSyncBaseline`.
     * 3. Either skips (0 MB), zips locally with fast compression (`BEST_SPEED`) and uploads a single
     *    versioned `.zip` directly into `/SageSaveSync` (deleting superseded ZIPs after manifest commit),
     *    or downloads the latest `.zip` and merge-extracts directly to `/storage/emulated/0/<RelativePath>`
     *    while keeping extra local files untouched.
     *
     * Performs ZERO FileJump subfolder creation or move API calls.
     */
    private suspend fun executeSyncForPair(pair: SyncPair) = syncMutex.withLock {
        val latestManifestPair = fileJumpClient.manifestState.value.pairs.firstOrNull { it.id == pair.id }
        val effectivePair = if (latestManifestPair != null) {
            latestManifestPair.copy(
                localUri = pair.localUri.ifBlank { latestManifestPair.localUri },
                conflictPolicy = pair.conflictPolicy.ifBlank { latestManifestPair.conflictPolicy },
                syncDirection = pair.syncDirection.ifBlank { latestManifestPair.syncDirection },
                includeSubfolders = pair.includeSubfolders
            )
        } else {
            pair
        }

        val canonicalPath = fileEngine.resolveToCanonicalStoragePath(effectivePair.localUri)
        val policy = ConflictPolicy.fromRaw(effectivePair.conflictPolicy)
        val direction = SyncDirection.fromRaw(effectivePair.syncDirection)
        val transportLabel = if (effectivePair.targetType == SyncTargetType.WIFI_DIRECT.name) "WIFI_DIRECT" else "CLOUD"
        val isFileJumpActive = fileJumpClient.getApiToken().isNotBlank()
        val backendName = "FileJump (/SageSaveSync)"

        val rootDir = File(canonicalPath)
        if (!rootDir.exists()) {
            try {
                rootDir.mkdirs()
            } catch (_: Exception) {
            }
        }

        if (!isFileJumpActive && effectivePair.targetType != SyncTargetType.WIFI_DIRECT.name) {
            _bannerNotice.value = "Please enter your FileJump API Token in Settings (gear icon) to sync '${effectivePair.name}'."
            _transferProgress.value = ActiveTransferProgress(
                isSyncing = false,
                stageLabel = "",
                currentPairName = effectivePair.name,
                statusMessage = "Set your FileJump API Token in Settings first"
            )
            return@withLock
        }

        if (isFileJumpActive) {
            val ensureRootRes = fileJumpClient.ensureRootSageSaveSyncFolder()
            if (ensureRootRes.isFailure) {
                val errMsg = ensureRootRes.exceptionOrNull()?.localizedMessage
                    ?: "Could not access /SageSaveSync on FileJump"
                recordAuditLog(
                    pairId = effectivePair.id,
                    pairName = effectivePair.name,
                    level = "ERROR",
                    transport = transportLabel,
                    action = "ROOT_FOLDER_FAILED",
                    fileName = "/SageSaveSync",
                    details = "Failed to access '$backendName': $errMsg",
                    bytesTransferred = 0L
                )
                _transferProgress.value = ActiveTransferProgress(
                    isSyncing = false,
                    stageLabel = "",
                    currentPairName = effectivePair.name,
                    statusMessage = "FileJump access failed: $errMsg"
                )
                _bannerNotice.value = "Cannot access $backendName: $errMsg"
                return@withLock
            }
        }

        // Stage 1: Scanning & Fingerprinting
        setTransferProgress(
            ActiveTransferProgress(
                isSyncing = true,
                stageLabel = "Scanning",
                currentPairName = effectivePair.name,
                currentFileName = "Scanning $canonicalPath & checking version...",
                processedFiles = 0,
                totalFiles = 1,
                transferredBytes = 0L,
                totalBytes = effectivePair.totalBytes.coerceAtLeast(0L),
                statusMessage = "Scanning '${effectivePair.name}' and verifying latest ZIP version..."
            )
        )

        collapseLocalNumberedDuplicateFiles(rootDir, effectivePair.includeSubfolders)
        val localScanned = fileEngine.scanSyncTarget(canonicalPath, effectivePair.includeSubfolders)
        val localSnapshot = zipEngine.computeFolderSnapshot(localScanned)
        val localBaseline = zipEngine.loadLocalBaseline(effectivePair.id)

        val cloudVersion = effectivePair.archiveVersion
        val cloudFileJumpId = effectivePair.archiveFileJumpId.trim()
        val cloudFingerprint = effectivePair.archiveFingerprint.trim()
        val cloudUpdatedMs = effectivePair.archiveUpdatedEpochMs
        val hasCloudArchive = cloudVersion > 0L && cloudFileJumpId.isNotBlank()

        val localMatchesCloud = hasCloudArchive &&
            !localSnapshot.isEmpty &&
            cloudFingerprint.isNotBlank() &&
            localSnapshot.fingerprint == cloudFingerprint

        val localUnchangedSinceBaseline = localBaseline.lastSyncedVersion > 0L &&
            localBaseline.lastSyncedLocalFingerprint.isNotBlank() &&
            localSnapshot.fingerprint == localBaseline.lastSyncedLocalFingerprint

        val cloudUnchangedSinceBaseline = hasCloudArchive &&
            localBaseline.lastSyncedVersion > 0L &&
            cloudVersion == localBaseline.lastSyncedVersion &&
            (cloudFingerprint.isBlank() ||
                localBaseline.lastSyncedCloudFingerprint.isBlank() ||
                cloudFingerprint == localBaseline.lastSyncedCloudFingerprint)

        var isConflictResolution = false
        var backupConflictingLocalFiles = false

        val decision: ZipSyncDecision = when {
            localMatchesCloud -> ZipSyncDecision.SKIP_UP_TO_DATE
            localUnchangedSinceBaseline && cloudUnchangedSinceBaseline && !localSnapshot.isEmpty -> ZipSyncDecision.SKIP_UP_TO_DATE
            localSnapshot.isEmpty && !hasCloudArchive -> ZipSyncDecision.EMPTY_BOTH
            localSnapshot.isEmpty && hasCloudArchive -> {
                if (direction == SyncDirection.UPLOAD_ONLY) ZipSyncDecision.EMPTY_BOTH
                else ZipSyncDecision.DOWNLOAD_AND_EXTRACT
            }
            !hasCloudArchive -> {
                if (direction == SyncDirection.DOWNLOAD_ONLY) ZipSyncDecision.EMPTY_BOTH
                else ZipSyncDecision.ZIP_AND_UPLOAD
            }
            // Cloud has advanced AND this device did NOT edit anything locally -> clean fast-forward download!
            cloudVersion > localBaseline.lastSyncedVersion && localUnchangedSinceBaseline -> {
                if (direction == SyncDirection.UPLOAD_ONLY) ZipSyncDecision.SKIP_UP_TO_DATE
                else ZipSyncDecision.DOWNLOAD_AND_EXTRACT
            }
            // Local changed AND cloud did NOT advance -> clean upload!
            !localUnchangedSinceBaseline && cloudUnchangedSinceBaseline -> {
                if (direction == SyncDirection.DOWNLOAD_ONLY) ZipSyncDecision.SKIP_UP_TO_DATE
                else ZipSyncDecision.ZIP_AND_UPLOAD
            }
            // Both sides diverged (or first sync on a device that already had local files while cloud also has a ZIP)
            else -> {
                when (direction) {
                    SyncDirection.UPLOAD_ONLY -> ZipSyncDecision.ZIP_AND_UPLOAD
                    SyncDirection.DOWNLOAD_ONLY -> ZipSyncDecision.DOWNLOAD_AND_EXTRACT
                    SyncDirection.TWO_WAY -> {
                        isConflictResolution = true
                        when (policy) {
                            ConflictPolicy.SOURCE_WINS -> ZipSyncDecision.ZIP_AND_UPLOAD
                            ConflictPolicy.KEEP_BOTH -> {
                                backupConflictingLocalFiles = true
                                ZipSyncDecision.DOWNLOAD_AND_EXTRACT
                            }
                            ConflictPolicy.KEEP_MOST_RECENT -> {
                                // Prefer cloud on tie/first-device merge unless local files are strictly newer (>2s)
                                val localStrictlyNewer = localSnapshot.newestModifiedEpochMs > (cloudUpdatedMs + 2_000L)
                                if (localStrictlyNewer) {
                                    ZipSyncDecision.ZIP_AND_UPLOAD
                                } else {
                                    ZipSyncDecision.DOWNLOAD_AND_EXTRACT
                                }
                            }
                        }
                    }
                }
            }
        }

        var tempZipFile: File? = null
        try {
            when (decision) {
                ZipSyncDecision.EMPTY_BOTH -> {
                    val msg = "Folder '${effectivePair.name}' is empty locally and has no archive in /SageSaveSync yet."
                    _transferProgress.value = ActiveTransferProgress(
                        isSyncing = false,
                        stageLabel = "",
                        currentPairName = effectivePair.name,
                        statusMessage = msg
                    )
                    _bannerNotice.value = msg
                }

                ZipSyncDecision.SKIP_UP_TO_DATE -> {
                    val now = System.currentTimeMillis()
                    zipEngine.saveLocalBaseline(
                        LocalSyncBaseline(
                            pairId = effectivePair.id,
                            lastSyncedVersion = cloudVersion,
                            lastSyncedLocalFingerprint = localSnapshot.fingerprint,
                            lastSyncedCloudFingerprint = cloudFingerprint,
                            lastSyncedEpochMs = now
                        )
                    )
                    val refreshedPair = effectivePair.copy(
                        fileCount = localSnapshot.totalItemCount,
                        totalBytes = localSnapshot.totalBytes,
                        lastSyncStatus = "UP_TO_DATE (v$cloudVersion)",
                        lastSyncedDeviceName = effectivePair.lastSyncedDeviceName.ifBlank { currentDeviceName },
                        updatedEpochMs = now
                    )
                    fileJumpClient.updateLocalCachedManifestOnly { state ->
                        val others = state.pairs.filterNot { it.id == effectivePair.id }
                        state.copy(pairs = others + refreshedPair)
                    }
                    recordAuditLog(
                        pairId = effectivePair.id,
                        pairName = effectivePair.name,
                        level = "INFO",
                        transport = transportLabel,
                        action = "ZIP_UP_TO_DATE_SKIPPED",
                        fileName = effectivePair.archiveFileName.ifBlank { effectivePair.name },
                        details = "Up to date (v$cloudVersion • ${localSnapshot.fileCount} file(s), ${formatBytes(localSnapshot.totalBytes)}). Fingerprints matched — 0 MB transferred.",
                        bytesTransferred = 0L
                    )
                    val summary = "Up to date (v$cloudVersion) for '${effectivePair.name}' — skipped (0 MB transferred)."
                    _transferProgress.value = ActiveTransferProgress(
                        isSyncing = false,
                        stageLabel = "",
                        currentPairName = effectivePair.name,
                        processedFiles = localSnapshot.totalItemCount.toInt(),
                        totalFiles = localSnapshot.totalItemCount.toInt(),
                        transferredBytes = 0L,
                        totalBytes = localSnapshot.totalBytes,
                        statusMessage = summary
                    )
                    _bannerNotice.value = summary
                }

                ZipSyncDecision.ZIP_AND_UPLOAD -> {
                    val nextVersion = maxOf(cloudVersion, localBaseline.lastSyncedVersion) + 1L
                    val archivePrefix = zipEngine.buildArchiveBasePrefix(effectivePair.id, effectivePair.name)
                    val archiveFileName = zipEngine.buildVersionedArchiveFileName(effectivePair.id, effectivePair.name, nextVersion)

                    // Stage 2: Fast ZIP Packaging
                    setTransferProgress(
                        ActiveTransferProgress(
                            isSyncing = true,
                            stageLabel = "Zipping (v$nextVersion)",
                            currentPairName = effectivePair.name,
                            currentFileName = "Creating $archiveFileName...",
                            processedFiles = 0,
                            totalFiles = localScanned.size.coerceAtLeast(1),
                            transferredBytes = 0L,
                            totalBytes = localSnapshot.totalBytes.coerceAtLeast(1L),
                            statusMessage = "Zipping '${effectivePair.name}' (fast compression)..."
                        )
                    )

                    val zipBuild = zipEngine.zipScannedItemsToTempFile(
                        archiveFileName = archiveFileName,
                        scannedItems = localScanned,
                        isCancelled = { cancelRequested },
                        onProgress = { processedBytes, totalBytes, currentItem, processedItems, totalItems ->
                            val pct = if (totalBytes > 0L) ((processedBytes * 100L) / totalBytes).toInt().coerceIn(0, 100) else 100
                            setTransferProgress(
                                _transferProgress.value.copy(
                                    stageLabel = "Zipping (v$nextVersion)",
                                    currentFileName = currentItem,
                                    processedFiles = processedItems,
                                    totalFiles = totalItems,
                                    transferredBytes = processedBytes,
                                    totalBytes = totalBytes.coerceAtLeast(1L),
                                    statusMessage = "Zipping $currentItem • ${formatBytes(processedBytes)} / ${formatBytes(totalBytes)} ($pct%)"
                                )
                            )
                        }
                    ).getOrElse { err ->
                        if (err is CancellationException) throw err
                        handleSyncFailure(
                            pair = effectivePair,
                            transportLabel = transportLabel,
                            action = "ZIP_BUILD_FAILED",
                            fileName = archiveFileName,
                            errorMessage = err.localizedMessage ?: "Failed to create local ZIP archive"
                        )
                        return@withLock
                    }

                    tempZipFile = zipBuild.zipFile
                    if (cancelRequested) {
                        throw CancellationException("Sync canceled after zipping")
                    }

                    // Stage 3: Streaming Upload of Single ZIP directly into /SageSaveSync
                    val zipSize = zipBuild.compressedSizeBytes
                    setTransferProgress(
                        ActiveTransferProgress(
                            isSyncing = true,
                            stageLabel = "Uploading ZIP (v$nextVersion)",
                            currentPairName = effectivePair.name,
                            currentFileName = archiveFileName,
                            processedFiles = 0,
                            totalFiles = 1,
                            transferredBytes = 0L,
                            totalBytes = zipSize.coerceAtLeast(1L),
                            statusMessage = "Uploading $archiveFileName (${formatBytes(zipSize)}) to /SageSaveSync..."
                        )
                    )

                    val uploadedFileJumpId = fileJumpClient.uploadZipArchiveToRoot(
                        archiveFileName = archiveFileName,
                        zipFile = zipBuild.zipFile,
                        onProgressBytes = { sentBytes ->
                            val pct = if (zipSize > 0L) ((sentBytes * 100L) / zipSize).toInt().coerceIn(0, 100) else 100
                            setTransferProgress(
                                _transferProgress.value.copy(
                                    stageLabel = "Uploading ZIP (v$nextVersion)",
                                    currentFileName = archiveFileName,
                                    processedFiles = if (sentBytes >= zipSize) 1 else 0,
                                    totalFiles = 1,
                                    transferredBytes = sentBytes.coerceAtMost(zipSize),
                                    totalBytes = zipSize.coerceAtLeast(1L),
                                    statusMessage = "Uploading $archiveFileName • ${formatBytes(sentBytes)} / ${formatBytes(zipSize)} ($pct%)"
                                )
                            )
                        }
                    ).getOrElse { err ->
                        if (cancelRequested) throw CancellationException("Upload canceled by user")
                        handleSyncFailure(
                            pair = effectivePair,
                            transportLabel = transportLabel,
                            action = "ZIP_UPLOAD_FAILED",
                            fileName = archiveFileName,
                            errorMessage = err.localizedMessage ?: "FileJump ZIP upload failed"
                        )
                        return@withLock
                    }

                    if (cancelRequested) {
                        throw CancellationException("Sync canceled before committing manifest")
                    }

                    // Stage 4: Commit updated manifest FIRST (atomic safety), then delete superseded old ZIPs!
                    val now = System.currentTimeMillis()
                    val archiveTimestamp = localSnapshot.newestModifiedEpochMs.takeIf { it > 0L } ?: now
                    val updatedPair = effectivePair.copy(
                        fileCount = localSnapshot.totalItemCount,
                        totalBytes = localSnapshot.totalBytes,
                        lastSyncStatus = if (isConflictResolution) "CONFLICT_RESOLVED (v$nextVersion)" else "SYNCED (v$nextVersion)",
                        lastSyncedDeviceName = currentDeviceName,
                        updatedEpochMs = now,
                        archiveFileName = archiveFileName,
                        archiveFileJumpId = uploadedFileJumpId,
                        archiveVersion = nextVersion,
                        archiveFingerprint = localSnapshot.fingerprint,
                        archiveZipSizeBytes = zipSize,
                        archiveUpdatedEpochMs = archiveTimestamp
                    )

                    val manifestFilesForPair = localScanned.map { item ->
                        CloudSyncFile(
                            id = "${effectivePair.id}_${item.relativePath}",
                            pairId = effectivePair.id,
                            relativePath = item.relativePath,
                            fileName = item.fileName,
                            mimeType = item.mimeType,
                            sizeBytes = item.sizeBytes,
                            lastModifiedEpochMs = item.lastModifiedEpochMs,
                            sha256Hash = item.sha256Hash,
                            sourceDeviceId = currentDeviceId,
                            sourceDeviceName = currentDeviceName,
                            contentPreview = item.contentPreview.take(180),
                            fileJumpId = uploadedFileJumpId,
                            version = nextVersion
                        )
                    }

                    val thisDevice = SyncDevice(
                        id = currentDeviceId,
                        deviceName = currentDeviceName,
                        deviceModel = Build.MODEL,
                        transportMode = "FILEJUMP_AND_P2P",
                        ipAddress = fileEngine.resolveLocalIpv4Address(),
                        online = true,
                        syncedFilesCount = localSnapshot.fileCount,
                        updatedEpochMs = now
                    )

                    val pushManifestRes = fileJumpClient.updateAndPushManifest { state ->
                        val otherPairs = state.pairs.filterNot { it.id == effectivePair.id }
                        val otherFiles = state.files.filterNot { it.pairId == effectivePair.id }
                        val otherDevices = state.devices.filterNot { it.id == currentDeviceId }
                        state.copy(
                            pairs = otherPairs + updatedPair,
                            files = otherFiles + manifestFilesForPair,
                            devices = otherDevices + thisDevice
                        )
                    }
                    if (pushManifestRes.isFailure) {
                        val errMsg = pushManifestRes.exceptionOrNull()?.localizedMessage ?: "Failed to update .sagesavesync_manifest.json"
                        handleSyncFailure(
                            pair = effectivePair,
                            transportLabel = transportLabel,
                            action = "MANIFEST_COMMIT_FAILED",
                            fileName = ".sagesavesync_manifest.json",
                            errorMessage = errMsg
                        )
                        return@withLock
                    }

                    // Delete older ZIP archive versions & any duplicates so ONLY the latest ZIP remains in /SageSaveSync
                    fileJumpClient.cleanupOldArchivesForPair(
                        archiveBasePrefix = archivePrefix,
                        keepFileJumpId = uploadedFileJumpId,
                        previousFileJumpId = cloudFileJumpId.takeIf { it.isNotBlank() }
                    )

                    // Persist per-device local sync baseline
                    zipEngine.saveLocalBaseline(
                        LocalSyncBaseline(
                            pairId = effectivePair.id,
                            lastSyncedVersion = nextVersion,
                            lastSyncedLocalFingerprint = localSnapshot.fingerprint,
                            lastSyncedCloudFingerprint = localSnapshot.fingerprint,
                            lastSyncedEpochMs = now
                        )
                    )

                    // Refresh local watched files cache for File Explorer tab
                    localDao.deleteFilesForPair(effectivePair.id)
                    localScanned.forEach { cacheWatchedFileLocally(effectivePair.id, it, currentDeviceName) }

                    recordAuditLog(
                        pairId = effectivePair.id,
                        pairName = effectivePair.name,
                        level = if (isConflictResolution) "CONFLICT" else "SUCCESS",
                        transport = transportLabel,
                        action = if (isConflictResolution) "ZIP_CONFLICT_LOCAL_WIN_UPLOADED" else "ZIP_UPLOADED_TO_FILEJUMP",
                        fileName = archiveFileName,
                        details = "Uploaded '$archiveFileName' (v$nextVersion • ${formatBytes(zipSize)} ZIP from ${localSnapshot.fileCount} file(s) & ${localSnapshot.directoryCount} subfolder(s), ${formatBytes(localSnapshot.totalBytes)} raw) to /SageSaveSync (#$uploadedFileJumpId) and cleaned superseded archives.",
                        bytesTransferred = zipSize
                    )

                    val summary = "Uploaded '${effectivePair.name}' v$nextVersion (${formatBytes(zipSize)} ZIP, ${localSnapshot.fileCount} files) to /SageSaveSync."
                    _transferProgress.value = ActiveTransferProgress(
                        isSyncing = false,
                        stageLabel = "",
                        currentPairName = effectivePair.name,
                        currentFileName = archiveFileName,
                        processedFiles = localScanned.size,
                        totalFiles = localScanned.size,
                        transferredBytes = zipSize,
                        totalBytes = zipSize,
                        conflictsResolvedKeepRecent = if (isConflictResolution) 1 else 0,
                        statusMessage = summary
                    )
                    _bannerNotice.value = summary
                }

                ZipSyncDecision.DOWNLOAD_AND_EXTRACT -> {
                    val archiveFileName = effectivePair.archiveFileName.ifBlank {
                        zipEngine.buildVersionedArchiveFileName(effectivePair.id, effectivePair.name, cloudVersion)
                    }
                    val expectedZipSize = effectivePair.archiveZipSizeBytes.coerceAtLeast(1L)

                    // Free-space pre-check before downloading
                    zipEngine.checkSufficientCacheSpace(expectedZipSize).onFailure { err ->
                        handleSyncFailure(
                            pair = effectivePair,
                            transportLabel = transportLabel,
                            action = "INSUFFICIENT_STORAGE",
                            fileName = archiveFileName,
                            errorMessage = err.localizedMessage ?: "Not enough storage space to download ZIP"
                        )
                        return@withLock
                    }

                    val downloadDest = File(
                        zipEngine.getTempZipCacheDir(),
                        "dl_${System.currentTimeMillis()}_${archiveFileName.replace(Regex("[^A-Za-z0-9._-]"), "_")}"
                    )
                    tempZipFile = downloadDest

                    // Stage 2: Streaming Download of Latest ZIP from /SageSaveSync
                    setTransferProgress(
                        ActiveTransferProgress(
                            isSyncing = true,
                            stageLabel = "Downloading ZIP (v$cloudVersion)",
                            currentPairName = effectivePair.name,
                            currentFileName = archiveFileName,
                            processedFiles = 0,
                            totalFiles = 1,
                            transferredBytes = 0L,
                            totalBytes = expectedZipSize,
                            statusMessage = "Downloading $archiveFileName (v$cloudVersion) from /SageSaveSync..."
                        )
                    )

                    val downloadedZip = fileJumpClient.downloadZipArchiveToTempFile(
                        fileJumpId = cloudFileJumpId,
                        archiveFileName = archiveFileName,
                        destinationFile = downloadDest,
                        onProgressBytes = { receivedBytes ->
                            val denom = maxOf(expectedZipSize, receivedBytes, 1L)
                            val pct = ((receivedBytes * 100L) / denom).toInt().coerceIn(0, 100)
                            setTransferProgress(
                                _transferProgress.value.copy(
                                    stageLabel = "Downloading ZIP (v$cloudVersion)",
                                    currentFileName = archiveFileName,
                                    processedFiles = 0,
                                    totalFiles = 1,
                                    transferredBytes = receivedBytes,
                                    totalBytes = denom,
                                    statusMessage = "Downloading $archiveFileName • ${formatBytes(receivedBytes)} / ${formatBytes(denom)} ($pct%)"
                                )
                            )
                        }
                    ).getOrElse { err ->
                        if (cancelRequested) throw CancellationException("Download canceled by user")
                        handleSyncFailure(
                            pair = effectivePair,
                            transportLabel = transportLabel,
                            action = "ZIP_DOWNLOAD_FAILED",
                            fileName = archiveFileName,
                            errorMessage = err.localizedMessage ?: "Failed to download ZIP from FileJump"
                        )
                        return@withLock
                    }

                    if (cancelRequested) {
                        throw CancellationException("Sync canceled before extraction")
                    }

                    // Stage 3: Safe Merge Extraction to Exact Same Storage Path
                    val downloadedSize = downloadedZip.length()
                    setTransferProgress(
                        ActiveTransferProgress(
                            isSyncing = true,
                            stageLabel = "Extracting (v$cloudVersion)",
                            currentPairName = effectivePair.name,
                            currentFileName = "Extracting to $canonicalPath...",
                            processedFiles = 0,
                            totalFiles = effectivePair.fileCount.toInt().coerceAtLeast(1),
                            transferredBytes = 0L,
                            totalBytes = maxOf(effectivePair.totalBytes, downloadedSize, 1L),
                            statusMessage = "Extracting $archiveFileName into '$canonicalPath' (keeping extra local files)..."
                        )
                    )

                    val extractRes = zipEngine.extractZipToLocalFolder(
                        zipFile = downloadedZip,
                        targetRootPath = canonicalPath,
                        backupConflictingLocalFiles = backupConflictingLocalFiles,
                        conflictDeviceSuffix = currentDeviceName,
                        isCancelled = { cancelRequested },
                        onProgress = { extractedBytes, estimatedTotal, currentEntry, extractedCount ->
                            val denom = maxOf(estimatedTotal, extractedBytes, 1L)
                            val pct = ((extractedBytes * 100L) / denom).toInt().coerceIn(0, 100)
                            setTransferProgress(
                                _transferProgress.value.copy(
                                    stageLabel = "Extracting (v$cloudVersion)",
                                    currentFileName = currentEntry,
                                    processedFiles = extractedCount,
                                    totalFiles = maxOf(effectivePair.fileCount.toInt(), extractedCount, 1),
                                    transferredBytes = extractedBytes,
                                    totalBytes = denom,
                                    statusMessage = "Extracting $currentEntry • ${formatBytes(extractedBytes)} / ${formatBytes(denom)} ($pct%)"
                                )
                            )
                        }
                    ).getOrElse { err ->
                        if (err is CancellationException) throw err
                        handleSyncFailure(
                            pair = effectivePair,
                            transportLabel = transportLabel,
                            action = "ZIP_EXTRACT_FAILED",
                            fileName = archiveFileName,
                            errorMessage = err.localizedMessage ?: "Failed to extract downloaded ZIP archive"
                        )
                        return@withLock
                    }

                    // Rescan post-extract local state and save baseline so extra local files don't trigger re-upload
                    val postScan = fileEngine.scanSyncTarget(canonicalPath, effectivePair.includeSubfolders)
                    val postSnapshot = zipEngine.computeFolderSnapshot(postScan)
                    val now = System.currentTimeMillis()

                    zipEngine.saveLocalBaseline(
                        LocalSyncBaseline(
                            pairId = effectivePair.id,
                            lastSyncedVersion = cloudVersion,
                            lastSyncedLocalFingerprint = postSnapshot.fingerprint,
                            lastSyncedCloudFingerprint = cloudFingerprint,
                            lastSyncedEpochMs = now
                        )
                    )

                    val updatedPair = effectivePair.copy(
                        fileCount = postSnapshot.totalItemCount,
                        totalBytes = postSnapshot.totalBytes,
                        lastSyncStatus = if (isConflictResolution) "CONFLICT_RESOLVED (v$cloudVersion)" else "SYNCED (v$cloudVersion)",
                        updatedEpochMs = now
                    )
                    fileJumpClient.updateLocalCachedManifestOnly { state ->
                        val others = state.pairs.filterNot { it.id == effectivePair.id }
                        state.copy(pairs = others + updatedPair)
                    }

                    localDao.deleteFilesForPair(effectivePair.id)
                    postScan.forEach {
                        cacheWatchedFileLocally(
                            effectivePair.id,
                            it,
                            effectivePair.lastSyncedDeviceName.ifBlank { "FileJump Cloud" }
                        )
                    }

                    recordAuditLog(
                        pairId = effectivePair.id,
                        pairName = effectivePair.name,
                        level = if (isConflictResolution) "CONFLICT" else "SUCCESS",
                        transport = transportLabel,
                        action = if (isConflictResolution) "ZIP_CONFLICT_CLOUD_WIN_EXTRACTED" else "ZIP_DOWNLOADED_AND_EXTRACTED",
                        fileName = archiveFileName,
                        details = "Downloaded '$archiveFileName' (v$cloudVersion • ${formatBytes(downloadedSize)} ZIP) from /SageSaveSync and merge-extracted ${extractRes.filesExtracted} file(s) & ${extractRes.directoriesCreated} subfolder(s) into '$canonicalPath' (extra local files preserved${if (extractRes.conflictCopiesCreated > 0) ", ${extractRes.conflictCopiesCreated} conflict backup(s)" else ""}).",
                        bytesTransferred = downloadedSize
                    )

                    val summary = "Downloaded & extracted '${effectivePair.name}' v$cloudVersion (${extractRes.filesExtracted} files into '$canonicalPath')."
                    _transferProgress.value = ActiveTransferProgress(
                        isSyncing = false,
                        stageLabel = "",
                        currentPairName = effectivePair.name,
                        currentFileName = archiveFileName,
                        processedFiles = extractRes.filesExtracted + extractRes.directoriesCreated,
                        totalFiles = extractRes.filesExtracted + extractRes.directoriesCreated,
                        transferredBytes = downloadedSize,
                        totalBytes = downloadedSize,
                        conflictsResolvedKeepRecent = if (isConflictResolution) 1 else 0,
                        statusMessage = summary
                    )
                    _bannerNotice.value = summary
                }
            }
        } catch (ce: CancellationException) {
            withContext(NonCancellable) {
                val msg = "Sync canceled for '${effectivePair.name}'. Cloud archive and local baseline left intact."
                recordAuditLog(
                    pairId = effectivePair.id,
                    pairName = effectivePair.name,
                    level = "WARN",
                    transport = transportLabel,
                    action = "ZIP_SYNC_CANCELED",
                    fileName = effectivePair.name,
                    details = msg,
                    bytesTransferred = 0L
                )
                _transferProgress.value = ActiveTransferProgress(
                    isSyncing = false,
                    stageLabel = "",
                    currentPairName = effectivePair.name,
                    statusMessage = msg
                )
                _bannerNotice.value = msg
            }
            throw ce
        } finally {
            // Guaranteed cleanup of temporary ZIP archive in cache whether sync succeeded, failed, or was canceled
            zipEngine.safeDeleteFile(tempZipFile)
        }
    }

    private suspend fun handleSyncFailure(
        pair: SyncPair,
        transportLabel: String,
        action: String,
        fileName: String,
        errorMessage: String
    ) {
        val now = System.currentTimeMillis()
        fileJumpClient.updateLocalCachedManifestOnly { state ->
            val others = state.pairs.filterNot { it.id == pair.id }
            state.copy(
                pairs = others + pair.copy(
                    lastSyncStatus = "SYNC_FAILED",
                    updatedEpochMs = now
                )
            )
        }
        recordAuditLog(
            pairId = pair.id,
            pairName = pair.name,
            level = "ERROR",
            transport = transportLabel,
            action = action,
            fileName = fileName,
            details = "Sync failed for '${pair.name}': $errorMessage",
            bytesTransferred = 0L
        )
        val summary = "Sync failed for '${pair.name}': $errorMessage"
        _transferProgress.value = ActiveTransferProgress(
            isSyncing = false,
            stageLabel = "",
            currentPairName = pair.name,
            transferredBytes = 0L,
            totalBytes = 0L,
            statusMessage = summary
        )
        _bannerNotice.value = summary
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
                _bannerNotice.value = "Saved '$relativePath' locally. Tap 'Sync Now' to upload a new ZIP revision to /SageSaveSync."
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
        sb.appendLine("SAGESAVESYNC MULTI-DEVICE FILEJUMP (/SageSaveSync ZIP) & P2P AUDIT LOG")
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
        SyncKeepAwakeService.stopKeepAwake(fileEngine.appContext)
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
