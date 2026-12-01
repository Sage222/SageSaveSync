package com.example.data

import android.content.Context
import android.util.Log
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import okhttp3.FormBody
import okhttp3.MediaType
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okio.BufferedSink
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.IOException
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

data class FileJumpStatus(
    val hasToken: Boolean = false,
    val isConnected: Boolean = false,
    val isTesting: Boolean = false,
    val maskedToken: String = "",
    val rootFolderName: String = "SageSaveSync",
    val rootFolderId: String? = null,
    val syncTokenAcrossDevices: Boolean = true,
    val statusText: String = "Tap Settings to enter your FileJump API Token"
)

data class FileJumpManifestState(
    val pairs: List<SyncPair> = emptyList(),
    val files: List<CloudSyncFile> = emptyList(),
    val devices: List<SyncDevice> = emptyList()
)

data class RemoteFileJumpEntry(
    val id: String,
    val name: String,
    val isFolder: Boolean,
    val parentId: String?,
    val sizeBytes: Long,
    val updatedEpochMs: Long,
    val mimeType: String,
    val hash: String = ""
)

private data class PaginatedFetchResult(
    val entries: List<RemoteFileJumpEntry>,
    val succeeded: Boolean,
    val httpCode: Int = 0,
    val errorSummary: String = ""
)

class FileJumpClient(
    context: Context,
    private val baseUrl: String = BASE_URL,
    prefsName: String = PREFS_NAME
) {

    private val appContext = context.applicationContext
    private val prefs = appContext.getSharedPreferences(prefsName, Context.MODE_PRIVATE)
    private val manifestMutex = Mutex()
    private val fileEngine = WifiDirectAndFileEngine(appContext)

    // Generous read/write timeouts to support streaming multi-hundred-MB and GB files
    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(30, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.MINUTES)
        .writeTimeout(30, TimeUnit.MINUTES)
        .followRedirects(true)
        .followSslRedirects(true)
        .retryOnConnectionFailure(true)
        .build()

    // Cache of "parentId/foldername_lower" -> FileJump folder ID
    private val folderIdCache = ConcurrentHashMap<String, String>()

    // Cache of FileJump folder ID -> BeDrive/FileJump folder hash (if returned by server)
    private val folderHashCache = ConcurrentHashMap<String, String>()

    // Cache of "parentId" -> List of child folders & files in that FileJump folder
    private val folderChildrenCache = ConcurrentHashMap<String, MutableList<RemoteFileJumpEntry>>()

    // Tracks whether the server rejected per_page=100 so we avoid repeating 422s
    @Volatile
    private var serverRejectsPerPageParam: Boolean = false

    // Adaptive protocol discovery flags so once a BeDrive/FileJump variant succeeds,
    // all subsequent folders and files succeed on attempt #1 with zero wasted retries.
    // -1 = auto-discover direct nesting mode; >=0 = locked working direct mode
    @Volatile
    private var preferredCreateFolderMode: Int = -1

    // Optional sibling FileJump API host (e.g. drive.filejump.com / app.filejump.com) once verified
    @Volatile
    private var effectiveFolderBaseUrl: String? = null

    // Set to true if POST /folders on this server always creates at root and requires a follow-up move
    @Volatile
    private var createFolderNeedsMove: Boolean = false

    // -1 = auto-discover move endpoint; >=0 = locked working move mode
    @Volatile
    private var preferredMoveFolderMode: Int = -1

    @Volatile
    private var preferredMoveBaseUrl: String? = null

    @Volatile
    private var createFolderViaUploadsMode: Boolean = false

    @Volatile
    private var preferredUploadsFolderHost: String? = null

    @Volatile
    private var preferredUploadMode: Int = 0

    // -1 = auto-discover, 0 = /drive/file-entries?folderId=, 1 = /drive/file-entries?parentIds=,
    // 2 = /file-entries?parentIds=, 3 = split /folders?parent_id + /files, 4 = split /folders?folder_id + /files
    @Volatile
    private var preferredListStyle: Int = -1

    @Volatile
    private var driveFileEntriesUnsupported: Boolean = false

    @Volatile
    private var fileEntriesUnsupported: Boolean = false

    private val _status = MutableStateFlow(buildInitialStatus())
    val status: StateFlow<FileJumpStatus> = _status.asStateFlow()

    private val _manifestState = MutableStateFlow(loadCachedManifest())
    val manifestState: StateFlow<FileJumpManifestState> = _manifestState.asStateFlow()

    @Volatile
    private var activeHttpCall: okhttp3.Call? = null

    @Volatile
    private var transferCancelRequested: Boolean = false

    fun clearFolderCaches() {
        folderIdCache.clear()
        folderHashCache.clear()
        folderChildrenCache.clear()
    }

    fun resetCancellation() {
        transferCancelRequested = false
    }

    /**
     * Immediately cancels any in-flight OkHttp call (e.g. a large upload or download stream)
     * or rate-limit retry wait when the user taps Cancel Sync.
     */
    fun cancelActiveTransferCall() {
        transferCancelRequested = true
        try {
            activeHttpCall?.cancel()
        } catch (_: Exception) {
        }
    }

    /**
     * Updates and persists the local cached manifest immediately without performing a remote
     * FileJump upload. Used for per-file local checkpoints during large multi-file syncs.
     */
    fun updateLocalCachedManifestOnly(
        transform: (FileJumpManifestState) -> FileJumpManifestState
    ): FileJumpManifestState {
        val nextState = normalizeManifestState(transform(_manifestState.value))
        saveCachedManifest(nextState)
        return nextState
    }

    private fun sleepInterruptibly(durationMs: Long) {
        var remaining = durationMs
        while (remaining > 0L && !transferCancelRequested) {
            val step = minOf(remaining, 250L)
            try {
                Thread.sleep(step)
            } catch (_: InterruptedException) {
                return
            }
            remaining -= step
        }
    }

    /**
     * Executes an HTTP request with automatic retry and backoff on HTTP 429 (Too Many Requests),
     * transient 502/503/504 gateway errors, or transient network IOExceptions.
     * Respects `Retry-After` up to 65 seconds for FileJump's 30 req/min free tier window.
     */
    private fun executeWithRetry(
        maxRetries: Int = 5,
        requestBuilder: () -> Request
    ): okhttp3.Response {
        var lastException: IOException? = null
        val rateLimitDelaysMs = longArrayOf(5_000L, 10_000L, 18_000L, 30_000L, 45_000L)

        for (attempt in 0..maxRetries) {
            if (transferCancelRequested) {
                throw IOException("Sync canceled by user")
            }
            val call = httpClient.newCall(requestBuilder())
            activeHttpCall = call
            try {
                val response = call.execute()
                if (response.code == 429 || response.code == 502 || response.code == 503 || response.code == 504) {
                    if (attempt < maxRetries && !call.isCanceled() && !transferCancelRequested) {
                        val retryAfterHeader = response.header("Retry-After")?.trim()?.toLongOrNull()
                        val waitMs = if (retryAfterHeader != null && retryAfterHeader > 0L) {
                            (retryAfterHeader * 1000L).coerceAtMost(65_000L)
                        } else if (response.code == 429) {
                            rateLimitDelaysMs.getOrElse(attempt) { 30_000L }
                        } else {
                            2_000L * (attempt + 1)
                        }
                        Log.w(TAG, "FileJump HTTP ${response.code}; waiting ${waitMs}ms before retry ${attempt + 1}/$maxRetries")
                        response.close()
                        sleepInterruptibly(waitMs)
                        if (transferCancelRequested) {
                            throw IOException("Sync canceled by user")
                        }
                        continue
                    }
                }
                // Respect X-RateLimit-Remaining if FileJump signals we are at the last request in the window
                val remainingHeader = response.header("X-RateLimit-Remaining")?.trim()?.toIntOrNull()
                if (remainingHeader != null && remainingHeader <= 1 && response.isSuccessful) {
                    sleepInterruptibly(2_000L)
                }
                return response
            } catch (e: IOException) {
                lastException = e
                if (call.isCanceled() || transferCancelRequested) {
                    throw e
                }
                if (attempt < maxRetries) {
                    sleepInterruptibly(1_500L * (attempt + 1))
                }
            } finally {
                if (activeHttpCall === call) {
                    activeHttpCall = null
                }
            }
        }
        throw lastException ?: IOException("FileJump request failed after $maxRetries retries")
    }

    private fun buildInitialStatus(): FileJumpStatus {
        val savedToken = prefs.getString(KEY_API_TOKEN, "")?.trim().orEmpty()
        val savedRootId = prefs.getString(KEY_ROOT_FOLDER_ID, null)
        return FileJumpStatus(
            hasToken = savedToken.isNotBlank(),
            isConnected = savedToken.isNotBlank() && !savedRootId.isNullOrBlank(),
            maskedToken = maskToken(savedToken),
            rootFolderName = ROOT_FOLDER_NAME,
            rootFolderId = savedRootId,
            syncTokenAcrossDevices = true,
            statusText = if (savedToken.isNotBlank()) {
                if (!savedRootId.isNullOrBlank()) {
                    "FileJump Connected • /$ROOT_FOLDER_NAME (Folder #$savedRootId)"
                } else {
                    "FileJump API Token configured • Ready to sync /$ROOT_FOLDER_NAME"
                }
            } else {
                "Tap Settings to enter your FileJump API Token"
            }
        )
    }

    fun getApiToken(): String {
        return prefs.getString(KEY_API_TOKEN, "")?.trim().orEmpty()
    }

    fun saveApiTokenLocally(token: String) {
        val cleanToken = token.trim().removePrefix("Bearer ").removePrefix("bearer ").trim()
        val oldToken = getApiToken()
        if (cleanToken != oldToken) {
            clearFolderCaches()
            serverRejectsPerPageParam = false
            preferredCreateFolderMode = -1
            effectiveFolderBaseUrl = null
            createFolderNeedsMove = false
            preferredMoveFolderMode = -1
            preferredMoveBaseUrl = null
            createFolderViaUploadsMode = false
            preferredUploadsFolderHost = null
            preferredUploadMode = 0
            preferredListStyle = -1
            driveFileEntriesUnsupported = false
            fileEntriesUnsupported = false
            prefs.edit()
                .remove(KEY_ROOT_FOLDER_ID)
                .remove(KEY_MANIFEST_FILE_ID)
                .apply()
        }
        prefs.edit()
            .putString(KEY_API_TOKEN, cleanToken)
            .apply()

        _status.value = _status.value.copy(
            hasToken = cleanToken.isNotBlank(),
            isConnected = false,
            maskedToken = maskToken(cleanToken),
            rootFolderId = if (cleanToken == oldToken) _status.value.rootFolderId else null,
            statusText = if (cleanToken.isNotBlank()) {
                "FileJump token saved • Verifying /$ROOT_FOLDER_NAME..."
            } else {
                "Tap Settings to enter your FileJump API Token"
            }
        )
    }

    private fun loadCachedManifest(): FileJumpManifestState {
        val cachedJson = prefs.getString(KEY_CACHED_MANIFEST_JSON, null)
        return if (!cachedJson.isNullOrBlank()) {
            normalizeManifestState(parseManifestJson(cachedJson))
        } else {
            FileJumpManifestState()
        }
    }

    private fun saveCachedManifest(state: FileJumpManifestState) {
        val normalized = normalizeManifestState(state)
        _manifestState.value = normalized
        val jsonStr = serializeManifestJson(normalized)
        prefs.edit().putString(KEY_CACHED_MANIFEST_JSON, jsonStr).apply()
    }

    /**
     * Normalizes all SyncPairs so their `name` is the clean relative path from Internal Storage
     * (e.g., `DOS Games` or `Android/data/com.something.something`), `localUri` is the canonical
     * local path (`/storage/emulated/0/DOS Games`), and `id` is deterministic across all devices.
     */
    private fun normalizeManifestState(state: FileJumpManifestState): FileJumpManifestState {
        val oldIdToCanonicalId = mutableMapOf<String, String>()
        val normalizedPairs = state.pairs.map { p ->
            val relRoot = if (p.name.isNotBlank() && !p.name.startsWith("/") && !p.name.startsWith("content://")) {
                fileEngine.extractRelativeStoragePath(p.name)
            } else {
                fileEngine.extractRelativeStoragePath(
                    if (p.localUri.isNotBlank()) p.localUri else p.name
                )
            }
            val canonicalId = fileEngine.buildCanonicalPairId(relRoot)
            val canonicalLocalPath = fileEngine.resolveRelativePathToLocalStorage(relRoot)
            oldIdToCanonicalId[p.id] = canonicalId
            p.copy(
                id = canonicalId,
                name = relRoot,
                localUri = canonicalLocalPath
            )
        }
            .groupBy { it.id }
            .map { (_, list) ->
                list.sortedWith(
                    compareByDescending<SyncPair> { it.archiveVersion }
                        .thenByDescending { it.archiveFileJumpId.isNotBlank() }
                        .thenByDescending { it.updatedEpochMs }
                ).first()
            }
            .sortedByDescending { it.updatedEpochMs }

        val normalizedFiles = state.files.map { f ->
            val mappedPairId = oldIdToCanonicalId[f.pairId] ?: f.pairId
            f.copy(
                id = "${mappedPairId}_${f.relativePath}",
                pairId = mappedPairId
            )
        }
            .groupBy { "${it.pairId}:${it.relativePath}" }
            .map { (_, list) ->
                list.sortedWith(
                    compareByDescending<CloudSyncFile> { it.fileJumpId.isNotBlank() }
                        .thenByDescending { it.lastModifiedEpochMs }
                ).first()
            }
            .sortedByDescending { it.lastModifiedEpochMs }

        return state.copy(
            pairs = normalizedPairs,
            files = normalizedFiles
        )
    }

    /**
     * Updates the local manifest state immediately and pushes `.sagesavesync_manifest.json`
     * to `/SageSaveSync/.sagesavesync_manifest.json` on FileJump if an API token is configured.
     */
    suspend fun updateAndPushManifest(
        transform: (FileJumpManifestState) -> FileJumpManifestState
    ): Result<FileJumpManifestState> = manifestMutex.withLock {
        val nextState = normalizeManifestState(transform(_manifestState.value))
        saveCachedManifest(nextState)

        val token = getApiToken()
        if (token.isBlank()) {
            return@withLock Result.success(nextState)
        }

        withContext(Dispatchers.IO) {
            try {
                val rootId = _status.value.rootFolderId?.takeIf { it.isNotBlank() }
                    ?: findOrCreateFolder(token, ROOT_FOLDER_NAME, null).also { id ->
                        prefs.edit().putString(KEY_ROOT_FOLDER_ID, id).apply()
                    }

                val jsonBytes = serializeManifestJson(nextState).toByteArray(Charsets.UTF_8)
                val existingManifestIds = findAllFileIdsForNameOrNumbered(token, rootId, MANIFEST_FILE_NAME)
                    .toMutableSet()
                prefs.getString(KEY_MANIFEST_FILE_ID, null)?.takeIf { it.isNotBlank() }?.let {
                    existingManifestIds.add(it)
                }
                if (existingManifestIds.isNotEmpty()) {
                    deleteFileEntriesOnFileJump(token, existingManifestIds, rootId)
                }

                var uploadedManifestName = ""
                val (manifestHttpCode, manifestBodyStr) = postMultipartUploadWithAdaptiveModes(
                    token = token,
                    targetFolderId = rootId,
                    safeFileName = MANIFEST_FILE_NAME,
                    requestBodyProvider = { jsonBytes.toRequestBody("application/json".toMediaType()) }
                )
                if (manifestHttpCode !in 200..299) {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump manifest push HTTP $manifestHttpCode: ${manifestBodyStr.take(140)}")
                    )
                }
                uploadedManifestName = extractFileNameFromUploadJson(manifestBodyStr).orEmpty()
                val newManifestId = extractFileIdFromUploadJson(manifestBodyStr)

                if (!newManifestId.isNullOrBlank()) {
                    if (uploadedManifestName.isNotBlank() &&
                        !uploadedManifestName.equals(MANIFEST_FILE_NAME, ignoreCase = true)
                    ) {
                        renameFileEntryOnFileJump(token, newManifestId, MANIFEST_FILE_NAME)
                    }
                    prefs.edit().putString(KEY_MANIFEST_FILE_ID, newManifestId).apply()
                    val cachedRoot = folderChildrenCache.getOrPut(rootId) { mutableListOf() }
                    synchronized(cachedRoot) {
                        cachedRoot.removeAll { !it.isFolder && it.name.equals(MANIFEST_FILE_NAME, ignoreCase = true) }
                        cachedRoot.add(
                            RemoteFileJumpEntry(
                                id = newManifestId,
                                name = MANIFEST_FILE_NAME,
                                isFolder = false,
                                parentId = rootId,
                                sizeBytes = jsonBytes.size.toLong(),
                                updatedEpochMs = System.currentTimeMillis(),
                                mimeType = "application/json"
                            )
                        )
                    }
                }
                Result.success(nextState)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to push manifest to FileJump: ${e.message}")
                Result.failure(e)
            }
        }
    }

    /**
     * Pulls `/SageSaveSync/.sagesavesync_manifest.json` AND verifies the live flat `.zip` archive
     * entries directly inside `/SageSaveSync` — performing ZERO subfolder API calls.
     */
    suspend fun pullManifestFromFileJump(): Result<FileJumpManifestState> = manifestMutex.withLock {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withLock Result.success(_manifestState.value)
        }

        withContext(Dispatchers.IO) {
            try {
                clearFolderCaches()
                resetCancellation()

                // 1. Resolve live /SageSaveSync root folder ID (root-level only, never creates subfolders)
                val rootId = findOrCreateFolder(token, ROOT_FOLDER_NAME, null).also { id ->
                    prefs.edit().putString(KEY_ROOT_FOLDER_ID, id).apply()
                    _status.value = _status.value.copy(rootFolderId = id)
                }

                // 2. List ONLY direct flat children of /SageSaveSync
                val rootChildren = listChildrenOfFolder(token, rootId, useCache = false)
                val liveRootFiles = rootChildren.filter { !it.isFolder }
                val liveFilesById = liveRootFiles.associateBy { it.id }
                val liveFilesByNameLower = liveRootFiles.associateBy { it.name.lowercase() }

                // 3. Download & parse .sagesavesync_manifest.json if present in /SageSaveSync
                var remoteManifest = FileJumpManifestState()
                val manifestEntry = liveFilesByNameLower[MANIFEST_FILE_NAME.lowercase()]
                    ?: liveRootFiles.firstOrNull {
                        stripNumberedSuffixIfDuplicate(it.name)?.equals(MANIFEST_FILE_NAME, ignoreCase = true) == true
                    }
                val manifestFileId = manifestEntry?.id ?: findFileByNameInFolder(token, rootId, MANIFEST_FILE_NAME)

                if (!manifestFileId.isNullOrBlank()) {
                    prefs.edit().putString(KEY_MANIFEST_FILE_ID, manifestFileId).apply()
                    val rawBytes = downloadBinaryFile(manifestFileId).getOrNull()
                    if (rawBytes != null && rawBytes.isNotEmpty()) {
                        val jsonStr = String(rawBytes, Charsets.UTF_8).trim()
                        if (jsonStr.startsWith("{")) {
                            remoteManifest = normalizeManifestState(parseManifestJson(jsonStr))
                        }
                    }
                }

                // 4. Reconcile remote & local pairs against live .zip files in /SageSaveSync
                val localCached = _manifestState.value
                val remotePairsById = remoteManifest.pairs.associateBy { it.id }
                val localPairsById = localCached.pairs.associateBy { it.id }
                val allPairIds = (remotePairsById.keys + localPairsById.keys).distinct()

                val reconciledPairs = allPairIds.map { pid ->
                    val remotePair = remotePairsById[pid]
                    val localPair = localPairsById[pid]
                    val chosen = when {
                        remotePair != null && localPair == null -> remotePair
                        localPair != null && remotePair == null -> localPair
                        remotePair != null && localPair != null -> {
                            when {
                                remotePair.archiveVersion > localPair.archiveVersion -> remotePair
                                localPair.archiveVersion > remotePair.archiveVersion -> localPair
                                remotePair.updatedEpochMs >= localPair.updatedEpochMs -> remotePair
                                else -> localPair
                            }
                        }
                        else -> remotePair!!
                    }

                    // Verify whether this pair's archive ZIP actually exists live in /SageSaveSync
                    val verifiedEntry = chosen.archiveFileJumpId
                        .takeIf { it.isNotBlank() }
                        ?.let { liveFilesById[it] }
                        ?: chosen.archiveFileName
                            .takeIf { it.isNotBlank() }
                            ?.let { liveFilesByNameLower[it.lowercase()] }

                    if (verifiedEntry != null) {
                        chosen.copy(
                            archiveFileJumpId = verifiedEntry.id,
                            archiveFileName = verifiedEntry.name,
                            archiveZipSizeBytes = if (verifiedEntry.sizeBytes > 0L) verifiedEntry.sizeBytes else chosen.archiveZipSizeBytes,
                            archiveVersion = chosen.archiveVersion.coerceAtLeast(1L)
                        )
                    } else if (chosen.archiveVersion > 0L || chosen.archiveFileJumpId.isNotBlank()) {
                        // The ZIP was removed on FileJump (or never finished uploading) — clear stale pointer
                        // so the next sync uploads a clean fresh ZIP instead of failing on a missing ID.
                        chosen.copy(
                            archiveFileJumpId = "",
                            archiveVersion = 0L,
                            archiveFingerprint = "",
                            archiveZipSizeBytes = 0L
                        )
                    } else {
                        chosen
                    }
                }.sortedByDescending { it.updatedEpochMs }

                val mergedFiles = (localCached.files + remoteManifest.files)
                    .groupBy { "${it.pairId}:${it.relativePath}".lowercase() }
                    .map { (_, list) -> list.maxByOrNull { it.lastModifiedEpochMs } ?: list.first() }
                    .sortedByDescending { it.lastModifiedEpochMs }

                val mergedDevices = (localCached.devices + remoteManifest.devices)
                    .groupBy { it.id }
                    .map { (_, list) -> list.maxByOrNull { it.updatedEpochMs } ?: list.first() }
                    .sortedByDescending { it.updatedEpochMs }

                val finalMerged = normalizeManifestState(
                    FileJumpManifestState(
                        pairs = reconciledPairs,
                        files = mergedFiles,
                        devices = mergedDevices
                    )
                )
                saveCachedManifest(finalMerged)

                val zipCount = liveRootFiles.count { it.name.endsWith(".zip", ignoreCase = true) }
                _status.value = _status.value.copy(
                    hasToken = true,
                    isConnected = true,
                    rootFolderId = rootId,
                    statusText = "Connected • /SageSaveSync (${finalMerged.pairs.size} folder(s), $zipCount ZIP archive(s))"
                )
                Result.success(finalMerged)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to pull manifest from FileJump: ${e.message}")
                Result.failure(e)
            }
        }
    }

    /**
     * Walks the live FileJump folder hierarchy under `SageSaveSync` (`rootId`) and builds
     * `SyncPair` and `CloudSyncFile` records for every folder and file found in `SageSaveSync/`.
     */
    private fun crawlLiveSageSaveSyncTree(
        token: String,
        rootId: String,
        knownManifest: FileJumpManifestState
    ): FileJumpManifestState {
        val discoveredFoldersByRelPath = mutableMapOf<String, RemoteFileJumpEntry>()
        val discoveredFilesByRelPath = mutableMapOf<String, RemoteFileJumpEntry>()
        val visitedFolderIds = mutableSetOf<String>()

        fun walkFolder(folderId: String, relativePrefixFromRoot: String, depth: Int) {
            if (depth > 64 || !visitedFolderIds.add(folderId)) return
            if (relativePrefixFromRoot.isNotEmpty()) {
                folderIdCache["root_rel:$relativePrefixFromRoot"] = folderId
            }

            val children = listChildrenOfFolder(token, folderId, useCache = true)
            for (child in children) {
                if (child.name.equals(MANIFEST_FILE_NAME, ignoreCase = true)) continue
                if (child.name.equals(ROOT_FOLDER_NAME, ignoreCase = true) && relativePrefixFromRoot.isEmpty()) continue

                val childRelPath = if (relativePrefixFromRoot.isEmpty()) {
                    child.name.trim('/')
                } else {
                    "$relativePrefixFromRoot/${child.name.trim('/')}"
                }

                // Normalize Android/Data -> Android/data
                val normalizedRelPath = if (childRelPath.startsWith("Android/Data/", ignoreCase = true)) {
                    "Android/data/" + childRelPath.substring("Android/Data/".length)
                } else if (childRelPath.equals("Android/Data", ignoreCase = true)) {
                    "Android/data"
                } else {
                    childRelPath
                }

                if (child.isFolder) {
                    folderIdCache["$folderId/${child.name.lowercase()}"] = child.id
                    discoveredFoldersByRelPath[normalizedRelPath] = child
                    walkFolder(child.id, normalizedRelPath, depth + 1)
                } else {
                    discoveredFilesByRelPath[normalizedRelPath] = child
                }
            }
        }

        walkFolder(rootId, "", 0)

        if (discoveredFoldersByRelPath.isEmpty() && discoveredFilesByRelPath.isEmpty()) {
            return FileJumpManifestState(
                pairs = emptyList(),
                files = emptyList(),
                devices = knownManifest.devices
            )
        }

        // Determine the SyncPair roots from the discovered tree + known manifest pairs
        val knownPairRoots = knownManifest.pairs.map {
            fileEngine.extractRelativeStoragePath(if (it.localUri.isNotBlank()) it.localUri else it.name)
        }.toMutableSet()

        for (folderPath in discoveredFoldersByRelPath.keys) {
            val segments = folderPath.split("/").filter { it.isNotBlank() }
            if (segments.isEmpty()) continue

            val firstSeg = segments[0]
            if (firstSeg.equals("Android", ignoreCase = true)) {
                if (segments.size >= 3 && (
                        segments[1].equals("data", ignoreCase = true) ||
                            segments[1].equals("obb", ignoreCase = true) ||
                            segments[1].equals("media", ignoreCase = true)
                        )
                ) {
                    val pkgRoot = "Android/${segments[1].lowercase()}/${segments[2]}"
                    knownPairRoots.add(pkgRoot)
                } else if (segments.size == 2 && !segments[1].equals("data", ignoreCase = true) &&
                    !segments[1].equals("obb", ignoreCase = true) &&
                    !segments[1].equals("media", ignoreCase = true)
                ) {
                    knownPairRoots.add("Android/${segments[1]}")
                }
            } else {
                val alreadyCoveredByDeeperPair = knownPairRoots.any {
                    it.equals(firstSeg, ignoreCase = true) || it.startsWith("$firstSeg/", ignoreCase = true)
                }
                if (!alreadyCoveredByDeeperPair) {
                    knownPairRoots.add(firstSeg)
                }
            }
        }

        for (filePath in discoveredFilesByRelPath.keys) {
            val segments = filePath.split("/").filter { it.isNotBlank() }
            if (segments.size >= 2) {
                val firstSeg = segments[0]
                if (firstSeg.equals("Android", ignoreCase = true) && segments.size >= 4) {
                    knownPairRoots.add("Android/${segments[1].lowercase()}/${segments[2]}")
                } else if (!firstSeg.equals("Android", ignoreCase = true)) {
                    knownPairRoots.add(firstSeg)
                }
            }
        }

        val finalPairRoots = knownPairRoots.filterNot { candidate ->
            candidate.equals("Android", ignoreCase = true) ||
                candidate.equals("Android/data", ignoreCase = true) ||
                candidate.equals("Android/obb", ignoreCase = true) ||
                candidate.equals("Android/media", ignoreCase = true)
        }.sortedByDescending { it.length }

        val knownFilesMap = knownManifest.files.associateBy { "${it.pairId}:${it.relativePath}".lowercase() }
        val builtFiles = mutableListOf<CloudSyncFile>()

        // Map discovered subfolders inside each pair root
        for ((folderRelPath, entry) in discoveredFoldersByRelPath) {
            val matchingRoot = finalPairRoots.firstOrNull { root ->
                folderRelPath.startsWith("$root/", ignoreCase = true)
            } ?: continue

            val pairId = fileEngine.buildCanonicalPairId(matchingRoot)
            val innerRelPath = folderRelPath.substring(matchingRoot.length + 1).trim('/')
            if (innerRelPath.isBlank()) continue

            val existing = knownFilesMap["$pairId:$innerRelPath".lowercase()]
            builtFiles.add(
                CloudSyncFile(
                    id = "${pairId}_$innerRelPath",
                    pairId = pairId,
                    relativePath = innerRelPath,
                    fileName = entry.name,
                    mimeType = WifiDirectAndFileEngine.FOLDER_MIME_TYPE,
                    sizeBytes = 0L,
                    lastModifiedEpochMs = existing?.lastModifiedEpochMs?.takeIf { it > 0L } ?: entry.updatedEpochMs,
                    sha256Hash = existing?.sha256Hash?.ifBlank { "DIR_${innerRelPath.hashCode()}" }
                        ?: "DIR_${innerRelPath.hashCode()}",
                    sourceDeviceId = existing?.sourceDeviceId?.ifBlank { "filejump_cloud" } ?: "filejump_cloud",
                    sourceDeviceName = existing?.sourceDeviceName?.ifBlank { "FileJump (/SageSaveSync)" }
                        ?: "FileJump (/SageSaveSync)",
                    contentPreview = "${WifiDirectAndFileEngine.FOLDER_PAYLOAD_PREFIX}$innerRelPath",
                    fileJumpId = entry.id,
                    version = existing?.version ?: 1L
                )
            )
        }

        // Map discovered files inside each pair root
        for ((fileRelPath, entry) in discoveredFilesByRelPath) {
            val matchingRoot = finalPairRoots.firstOrNull { root ->
                fileRelPath.startsWith("$root/", ignoreCase = true)
            } ?: continue

            val pairId = fileEngine.buildCanonicalPairId(matchingRoot)
            val innerRelPath = fileRelPath.substring(matchingRoot.length + 1).trim('/')
            if (innerRelPath.isBlank()) continue

            val existing = knownFilesMap["$pairId:$innerRelPath".lowercase()]
            val sameRemoteEntry = existing != null &&
                (existing.fileJumpId == entry.id || existing.sizeBytes == entry.sizeBytes) &&
                !existing.sha256Hash.startsWith("FJ_")

            val sha = if (sameRemoteEntry && existing != null) {
                existing.sha256Hash
            } else {
                "FJ_${entry.id}_${entry.sizeBytes}_${entry.updatedEpochMs}"
            }
            val lastMod = if (sameRemoteEntry && existing != null && existing.lastModifiedEpochMs > 0L) {
                existing.lastModifiedEpochMs
            } else {
                maxOf(entry.updatedEpochMs, existing?.lastModifiedEpochMs ?: 0L)
            }
            val preview = if (sameRemoteEntry && existing != null && existing.contentPreview.isNotBlank()) {
                existing.contentPreview
            } else {
                "${WifiDirectAndFileEngine.FILEJUMP_PAYLOAD_PREFIX}${entry.id}|"
            }

            builtFiles.add(
                CloudSyncFile(
                    id = "${pairId}_$innerRelPath",
                    pairId = pairId,
                    relativePath = innerRelPath,
                    fileName = entry.name,
                    mimeType = entry.mimeType.ifBlank { fileEngine.guessMimeType(entry.name) },
                    sizeBytes = if (entry.sizeBytes > 0L) entry.sizeBytes else (existing?.sizeBytes ?: 0L),
                    lastModifiedEpochMs = lastMod,
                    sha256Hash = sha,
                    sourceDeviceId = existing?.sourceDeviceId?.ifBlank { "filejump_cloud" } ?: "filejump_cloud",
                    sourceDeviceName = existing?.sourceDeviceName?.ifBlank { "FileJump (/SageSaveSync)" }
                        ?: "FileJump (/SageSaveSync)",
                    contentPreview = preview,
                    fileJumpId = entry.id,
                    version = existing?.version ?: 1L
                )
            )
        }

        val knownPairsById = knownManifest.pairs.associateBy { it.id }
        val builtPairs = finalPairRoots.map { rootRelPath ->
            val pairId = fileEngine.buildCanonicalPairId(rootRelPath)
            val canonicalLocalPath = fileEngine.resolveRelativePathToLocalStorage(rootRelPath)
            val pairFiles = builtFiles.filter { it.pairId == pairId }
            val existingPair = knownPairsById[pairId]
            SyncPair(
                id = pairId,
                name = rootRelPath,
                localUri = canonicalLocalPath,
                targetType = existingPair?.targetType ?: SyncTargetType.HYBRID.name,
                conflictPolicy = ConflictPolicy.KEEP_MOST_RECENT.name,
                syncDirection = existingPair?.syncDirection ?: SyncDirection.TWO_WAY.name,
                autoSync = false,
                includeSubfolders = existingPair?.includeSubfolders ?: true,
                fileCount = maxOf(pairFiles.size.toLong(), existingPair?.fileCount ?: 0L),
                totalBytes = maxOf(pairFiles.sumOf { it.sizeBytes }, existingPair?.totalBytes ?: 0L),
                lastSyncStatus = existingPair?.lastSyncStatus ?: "DISCOVERED_ON_FILEJUMP",
                lastSyncedDeviceName = existingPair?.lastSyncedDeviceName?.ifBlank { "FileJump Cloud" }
                    ?: "FileJump Cloud",
                updatedEpochMs = existingPair?.updatedEpochMs ?: System.currentTimeMillis()
            )
        }

        return FileJumpManifestState(
            pairs = builtPairs,
            files = builtFiles,
            devices = knownManifest.devices
        )
    }

    /**
     * Fetches all pages (`page=1..last_page`) for a paginated FileJump endpoint so folders with
     * >15 or >100 items are retrieved completely without hitting Laravel's 15-item default page size.
     *
     * Uses `per_page=100` first; if FileJump returns HTTP 400/422 (e.g., strict pagination validation),
     * automatically falls back to `page=N` without `per_page` (and then bare URL on page 1).
     */
    private fun fetchPaginatedEntries(
        token: String,
        baseQueryUrl: String,
        expectedParentId: String,
        defaultIsFolder: Boolean,
        supportsPagination: Boolean = true
    ): PaginatedFetchResult {
        val collected = mutableMapOf<String, RemoteFileJumpEntry>()
        var currentPage = 1
        var maxPage = 1
        var anyPageSucceeded = false
        var lastHttpCode = 0
        var lastErrorBody = ""
        var usePerPageParam = !serverRejectsPerPageParam
        var usePageParam = supportsPagination

        while (currentPage <= maxPage && currentPage <= MAX_PAGINATION_PAGES) {
            if (transferCancelRequested) {
                throw IOException("Sync canceled by user")
            }

            val pageUrl = buildPaginatedUrl(
                baseQueryUrl = baseQueryUrl,
                page = currentPage,
                includePage = usePageParam,
                includePerPage = usePageParam && usePerPageParam
            )

            try {
                var retryWithoutPerPage = false
                var retryBareUrl = false

                executeWithRetry {
                    Request.Builder()
                        .url(pageUrl)
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .get()
                        .build()
                }.use { resp ->
                    lastHttpCode = resp.code
                    val body = resp.body?.string().orEmpty()
                    if (resp.code == 401 || resp.code == 403) {
                        throw IllegalStateException("FileJump authentication failed (HTTP ${resp.code}). Please verify your API token in Settings.")
                    }
                    if (!resp.isSuccessful) {
                        lastErrorBody = body.take(160)
                        if (currentPage == 1 && (resp.code == 400 || resp.code == 422)) {
                            if (usePerPageParam) {
                                serverRejectsPerPageParam = true
                                usePerPageParam = false
                                retryWithoutPerPage = true
                            } else if (usePageParam) {
                                usePageParam = false
                                retryBareUrl = true
                            }
                        }
                        if (!retryWithoutPerPage && !retryBareUrl) {
                            return PaginatedFetchResult(
                                entries = collected.values.toList(),
                                succeeded = anyPageSucceeded,
                                httpCode = lastHttpCode,
                                errorSummary = lastErrorBody
                            )
                        }
                    } else {
                        anyPageSucceeded = true
                        val pageEntries = parseEntriesFromJson(
                            jsonStr = body,
                            expectedParentId = expectedParentId,
                            defaultIsFolder = defaultIsFolder
                        )
                        var newCountOnPage = 0
                        for (entry in pageEntries) {
                            val key = "${if (entry.isFolder) "D" else "F"}_${entry.id}"
                            if (collected.put(key, entry) == null) {
                                newCountOnPage++
                            }
                        }

                        if (!usePageParam) {
                            return PaginatedFetchResult(
                                entries = collected.values.toList(),
                                succeeded = true,
                                httpCode = lastHttpCode
                            )
                        }

                        val reportedLastPage = extractLastPageFromJson(body)
                        if (reportedLastPage > maxPage) {
                            maxPage = reportedLastPage.coerceAtMost(MAX_PAGINATION_PAGES)
                        } else if (reportedLastPage == 1 && hasNextPageUrlInJson(body) && newCountOnPage > 0) {
                            maxPage = (currentPage + 1).coerceAtMost(MAX_PAGINATION_PAGES)
                        } else if (reportedLastPage <= 1 && pageEntries.size >= 15 && newCountOnPage >= 15) {
                            maxPage = (currentPage + 1).coerceAtMost(MAX_PAGINATION_PAGES)
                        }

                        if (newCountOnPage == 0) {
                            return PaginatedFetchResult(
                                entries = collected.values.toList(),
                                succeeded = true,
                                httpCode = lastHttpCode
                            )
                        }
                    }
                }

                if (retryWithoutPerPage || retryBareUrl) {
                    continue
                }
            } catch (e: IllegalStateException) {
                throw e
            } catch (e: IOException) {
                if (transferCancelRequested) throw e
                return PaginatedFetchResult(
                    entries = collected.values.toList(),
                    succeeded = anyPageSucceeded,
                    httpCode = lastHttpCode,
                    errorSummary = e.localizedMessage ?: "Network error"
                )
            } catch (e: Exception) {
                return PaginatedFetchResult(
                    entries = collected.values.toList(),
                    succeeded = anyPageSucceeded,
                    httpCode = lastHttpCode,
                    errorSummary = e.localizedMessage ?: "Unexpected error"
                )
            }
            currentPage++
        }

        return PaginatedFetchResult(
            entries = collected.values.toList(),
            succeeded = anyPageSucceeded,
            httpCode = lastHttpCode,
            errorSummary = lastErrorBody
        )
    }

    private fun buildPaginatedUrl(
        baseQueryUrl: String,
        page: Int,
        includePage: Boolean,
        includePerPage: Boolean
    ): String {
        if (!includePage) return baseQueryUrl
        val sep = if (baseQueryUrl.contains("?")) "&" else "?"
        val perPageKey = if (baseQueryUrl.contains("/file-entries")) "perPage" else "per_page"
        return if (includePerPage) {
            "$baseQueryUrl${sep}$perPageKey=100&page=$page"
        } else {
            "$baseQueryUrl${sep}page=$page"
        }
    }

    private fun extractLastPageFromJson(jsonStr: String): Int {
        return try {
            val trimmed = jsonStr.trim()
            if (!trimmed.startsWith("{")) return 1
            val obj = JSONObject(trimmed)
            val candidates = listOfNotNull(
                obj.optInt("last_page", 0).takeIf { it > 0 },
                obj.optInt("lastPage", 0).takeIf { it > 0 },
                obj.optJSONObject("meta")?.optInt("last_page", 0)?.takeIf { it > 0 },
                obj.optJSONObject("meta")?.optInt("lastPage", 0)?.takeIf { it > 0 },
                obj.optJSONObject("pagination")?.optInt("last_page", 0)?.takeIf { it > 0 },
                obj.optJSONObject("pagination")?.optInt("lastPage", 0)?.takeIf { it > 0 },
                obj.optJSONObject("data")?.optInt("last_page", 0)?.takeIf { it > 0 },
                obj.optJSONObject("data")?.optInt("lastPage", 0)?.takeIf { it > 0 }
            )
            candidates.maxOrNull() ?: 1
        } catch (_: Exception) {
            1
        }
    }

    private fun hasNextPageUrlInJson(jsonStr: String): Boolean {
        return try {
            val trimmed = jsonStr.trim()
            if (!trimmed.startsWith("{")) return false
            val obj = JSONObject(trimmed)
            val nextUrl = obj.optString("next_page_url", "")
                .ifBlank { obj.optString("nextPageUrl", "") }
                .ifBlank { obj.optJSONObject("pagination")?.optString("next_page_url", "").orEmpty() }
                .ifBlank { obj.optJSONObject("meta")?.optString("next_page_url", "").orEmpty() }
                .ifBlank { obj.optJSONObject("data")?.optString("next_page_url", "").orEmpty() }
            nextUrl.isNotBlank() && nextUrl != "null"
        } catch (_: Exception) {
            false
        }
    }

    /**
     * Queries FileJump/BeDrive endpoints across all pages to list child folders and files inside
     * `parentId`. Supports both split FileJump REST v1 (`GET /folders?parent_id=...` +
     * `GET /files?folder_id=...`) and BeDrive's unified `GET /drive/file-entries?folderId=...`
     * endpoint, automatically learning which style works on the user's server to minimize requests.
     */
    private fun listChildrenOfFolder(
        token: String,
        parentId: String,
        useCache: Boolean = true
    ): List<RemoteFileJumpEntry> {
        if (useCache) {
            folderChildrenCache[parentId]?.let { cached ->
                synchronized(cached) {
                    return cached.toList()
                }
            }
        }

        val entriesById = mutableMapOf<String, RemoteFileJumpEntry>()
        var anySucceeded = false
        var lastErrorCode = 0
        var lastErrorMsg = ""

        fun mergeEntries(list: List<RemoteFileJumpEntry>) {
            for (item in list) {
                entriesById["${if (item.isFolder) "D" else "F"}_${item.id}"] = item
            }
        }

        fun tryUnifiedBeDriveEndpoint(style: Int, url: String): Boolean {
            if ((style == 0 || style == 1) && driveFileEntriesUnsupported) return false
            if (style == 2 && fileEntriesUnsupported) return false
            val res = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = url,
                expectedParentId = parentId,
                defaultIsFolder = false,
                supportsPagination = true
            )
            if (res.httpCode == 404 || res.httpCode == 405) {
                if (style == 0 || style == 1) driveFileEntriesUnsupported = true
                if (style == 2) fileEntriesUnsupported = true
            }
            if (res.succeeded) {
                anySucceeded = true
                mergeEntries(res.entries)
                if (res.entries.isNotEmpty()) {
                    preferredListStyle = style
                    return true
                }
            } else if (res.httpCode > 0 && lastErrorCode == 0) {
                lastErrorCode = res.httpCode
                lastErrorMsg = res.errorSummary
            }
            return false
        }

        fun trySplitV1Endpoints(): Boolean {
            val foldersRes = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = "$baseUrl/folders?parent_id=$parentId",
                expectedParentId = parentId,
                defaultIsFolder = true,
                supportsPagination = true
            )
            mergeEntries(foldersRes.entries)

            val filesRes = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = "$baseUrl/files?folder_id=$parentId",
                expectedParentId = parentId,
                defaultIsFolder = false,
                supportsPagination = true
            )
            mergeEntries(filesRes.entries)

            if (foldersRes.succeeded || filesRes.succeeded) {
                anySucceeded = true
                // Only lock split v1 style if /folders?parent_id= actually returned folders,
                // or if BeDrive unified endpoints are confirmed unsupported. Otherwise a folder
                // that contains a file (e.g. .sagesavesync_manifest.json) would lock out
                // folder-capable endpoints when /folders?parent_id= silently returns []!
                if (foldersRes.entries.isNotEmpty() ||
                    (entriesById.isNotEmpty() && driveFileEntriesUnsupported && fileEntriesUnsupported)
                ) {
                    preferredListStyle = 3
                    return true
                }
            } else {
                lastErrorCode = filesRes.httpCode.takeIf { it > 0 } ?: foldersRes.httpCode
                lastErrorMsg = filesRes.errorSummary.ifBlank { foldersRes.errorSummary }
            }
            return false
        }

        fun trySplitFolderIdEndpoints(): Boolean {
            val foldersRes = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = "$baseUrl/folders?folder_id=$parentId",
                expectedParentId = parentId,
                defaultIsFolder = true,
                supportsPagination = true
            )
            mergeEntries(foldersRes.entries)

            val filesRes = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = "$baseUrl/files?folder_id=$parentId",
                expectedParentId = parentId,
                defaultIsFolder = false,
                supportsPagination = true
            )
            mergeEntries(filesRes.entries)

            if (foldersRes.succeeded || filesRes.succeeded) {
                anySucceeded = true
                if (foldersRes.entries.isNotEmpty() ||
                    (entriesById.isNotEmpty() && driveFileEntriesUnsupported && fileEntriesUnsupported)
                ) {
                    preferredListStyle = 4
                    return true
                }
            } else if (lastErrorCode == 0) {
                lastErrorCode = filesRes.httpCode.takeIf { it > 0 } ?: foldersRes.httpCode
                lastErrorMsg = filesRes.errorSummary.ifBlank { foldersRes.errorSummary }
            }
            return false
        }

        // 1. If we already learned which listing endpoint works on this FileJump server, use it first!
        val lockedStyle = preferredListStyle
        if (lockedStyle == 0) {
            tryUnifiedBeDriveEndpoint(0, "$baseUrl/drive/file-entries?folderId=$parentId&workspaceId=0")
        } else if (lockedStyle == 1) {
            tryUnifiedBeDriveEndpoint(1, "$baseUrl/drive/file-entries?parentIds=$parentId")
        } else if (lockedStyle == 2) {
            tryUnifiedBeDriveEndpoint(2, "$baseUrl/file-entries?parentIds=$parentId")
        } else if (lockedStyle == 3 && useCache) {
            trySplitV1Endpoints()
        } else if (lockedStyle == 4 && useCache) {
            trySplitFolderIdEndpoints()
        }

        // 2. If not locked yet, OR we are forcing a fresh lookup (`useCache == false`) and found
        //    no subfolders yet, probe split v1 + folder_id + BeDrive unified endpoints.
        //    (404/405 endpoints are cached and skipped thereafter.)
        val needsMoreProbing = lockedStyle == -1 ||
            !anySucceeded ||
            (!useCache && entriesById.values.none { it.isFolder })

        if (needsMoreProbing) {
            if (lockedStyle != 3 || !useCache) {
                if (entriesById.values.none { it.isFolder }) {
                    trySplitV1Endpoints()
                }
            }
            if (entriesById.values.none { it.isFolder } && (lockedStyle != 4 || !useCache)) {
                trySplitFolderIdEndpoints()
            }
            if (entriesById.values.none { it.isFolder }) {
                tryUnifiedBeDriveEndpoint(0, "$baseUrl/drive/file-entries?folderId=$parentId&workspaceId=0")
            }
            if (entriesById.values.none { it.isFolder } && !driveFileEntriesUnsupported) {
                tryUnifiedBeDriveEndpoint(1, "$baseUrl/drive/file-entries?parentIds=$parentId")
            }
            if (entriesById.values.none { it.isFolder } && !fileEntriesUnsupported) {
                tryUnifiedBeDriveEndpoint(2, "$baseUrl/file-entries?parentIds=$parentId")
            }
            // If split /folders?parent_id= returned 200 [] (e.g. server expects camelCase parentId),
            // also probe /folders?parentId= when doing a forced refresh or initial discovery.
            if (entriesById.values.none { it.isFolder } && (!useCache || lockedStyle == -1)) {
                val camelFoldersRes = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$baseUrl/folders?parentId=$parentId",
                    expectedParentId = parentId,
                    defaultIsFolder = true,
                    supportsPagination = true
                )
                if (camelFoldersRes.succeeded) {
                    anySucceeded = true
                    mergeEntries(camelFoldersRes.entries)
                }
            }
            // If still no folders during a forced refresh, scan unfiltered GET /folders
            // (filtered strictly by parentId == expectedParentId inside parseEntriesFromJson).
            if (entriesById.values.none { it.isFolder } && !useCache) {
                val unfilteredFoldersRes = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$baseUrl/folders",
                    expectedParentId = parentId,
                    defaultIsFolder = true,
                    supportsPagination = true
                )
                if (unfilteredFoldersRes.succeeded) {
                    anySucceeded = true
                    mergeEntries(unfilteredFoldersRes.entries)
                }
            }
            if (!anySucceeded) {
                val singleFolderRes = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$baseUrl/folders/$parentId",
                    expectedParentId = parentId,
                    defaultIsFolder = false,
                    supportsPagination = false
                )
                if (singleFolderRes.succeeded) {
                    anySucceeded = true
                    mergeEntries(singleFolderRes.entries)
                }
            }
        }

        if (!anySucceeded) {
            throw IllegalStateException("FileJump failed listing folder #$parentId (HTTP $lastErrorCode): $lastErrorMsg")
        }

        val deduplicated = deduplicateNumberedFilesInFolder(token, entriesById.values.toList())
        folderChildrenCache[parentId] = deduplicated.toMutableList()
        for (entry in deduplicated) {
            if (entry.isFolder) {
                folderIdCache["$parentId/${entry.name.lowercase()}"] = entry.id
                if (entry.hash.isNotBlank()) {
                    folderHashCache[entry.id] = entry.hash
                }
            }
        }
        return deduplicated
    }

    /**
     * If FileJump auto-renamed a replacement upload to `name (1).ext` because an older `name.ext`
     * was present in the same folder, keeps only the newest version, deletes the older duplicate(s)
     * on FileJump, renames the surviving newest entry on FileJump to `name.ext`, and returns a single
     * entry named `name.ext`.
     */
    private fun deduplicateNumberedFilesInFolder(
        token: String,
        rawEntries: List<RemoteFileJumpEntry>
    ): List<RemoteFileJumpEntry> {
        val folders = rawEntries.filter { it.isFolder }
        val files = rawEntries.filter { !it.isFolder }
        if (files.size <= 1) return rawEntries

        val exactNamesLower = files.map { it.name.lowercase() }.toSet()
        val groupedByCanonicalName = mutableMapOf<String, MutableList<RemoteFileJumpEntry>>()
        val canonicalDisplayName = mutableMapOf<String, String>()

        for (file in files) {
            val baseCandidate = stripNumberedSuffixIfDuplicate(file.name)
            val useBase = if (baseCandidate != null && exactNamesLower.contains(baseCandidate.lowercase())) {
                baseCandidate
            } else if (baseCandidate != null && baseCandidate.equals(MANIFEST_FILE_NAME, ignoreCase = true)) {
                MANIFEST_FILE_NAME
            } else {
                file.name
            }
            val key = useBase.lowercase()
            if (!canonicalDisplayName.containsKey(key) || useBase == baseCandidate) {
                canonicalDisplayName[key] = useBase
            }
            groupedByCanonicalName.getOrPut(key) { mutableListOf() }.add(file)
        }

        val cleanedFiles = mutableListOf<RemoteFileJumpEntry>()
        for ((key, group) in groupedByCanonicalName) {
            val targetName = canonicalDisplayName[key] ?: group.first().name
            if (group.size == 1) {
                val single = group.first()
                if (!single.name.equals(targetName, ignoreCase = true)) {
                    renameFileEntryOnFileJump(token, single.id, targetName)
                    cleanedFiles.add(single.copy(name = targetName))
                } else {
                    cleanedFiles.add(single)
                }
            } else {
                val sorted = group.sortedWith(
                    compareByDescending<RemoteFileJumpEntry> { it.updatedEpochMs }
                        .thenByDescending { it.id.toLongOrNull() ?: 0L }
                )
                val newest = sorted.first()
                val olderIds = sorted.drop(1).map { it.id }
                deleteFileEntriesOnFileJump(token, olderIds, newest.parentId)
                if (!newest.name.equals(targetName, ignoreCase = true)) {
                    renameFileEntryOnFileJump(token, newest.id, targetName)
                }
                cleanedFiles.add(newest.copy(name = targetName))
            }
        }

        return folders + cleanedFiles
    }

    /**
     * Checks if `fileName` matches FileJump's automatic duplicate naming pattern `base (1).ext`
     * or `base (1)` and returns `base.ext` (or `null` if it does not match).
     */
    fun stripNumberedSuffixIfDuplicate(fileName: String): String? {
        val regex = Regex("""^(.+?)\s*\(\d+\)(\.[^.]+)?$""")
        val match = regex.matchEntire(fileName.trim()) ?: return null
        val base = match.groupValues[1].trim()
        val ext = match.groupValues[2]
        return if (base.isNotBlank()) "$base$ext" else null
    }

    private fun parseEntriesFromJson(
        jsonStr: String,
        expectedParentId: String,
        defaultIsFolder: Boolean
    ): List<RemoteFileJumpEntry> {
        val results = mutableListOf<RemoteFileJumpEntry>()
        try {
            val trimmed = jsonStr.trim()
            val arraysToInspect = mutableListOf<Pair<JSONArray, Boolean>>()

            when {
                trimmed.startsWith("[") -> {
                    arraysToInspect.add(JSONArray(trimmed) to defaultIsFolder)
                }
                trimmed.startsWith("{") -> {
                    val obj = JSONObject(trimmed)
                    val dataObj = obj.optJSONObject("data") ?: obj.optJSONObject("folder")

                    obj.optJSONArray("data")?.let { arraysToInspect.add(it to defaultIsFolder) }
                    dataObj?.optJSONArray("data")?.let { arraysToInspect.add(it to defaultIsFolder) }
                    obj.optJSONObject("pagination")?.optJSONArray("data")?.let { arraysToInspect.add(it to defaultIsFolder) }
                    obj.optJSONArray("folders")?.let { arraysToInspect.add(it to true) }
                    dataObj?.optJSONArray("folders")?.let { arraysToInspect.add(it to true) }
                    dataObj?.optJSONArray("children")?.let { arraysToInspect.add(it to true) }
                    obj.optJSONArray("files")?.let { arraysToInspect.add(it to false) }
                    dataObj?.optJSONArray("files")?.let { arraysToInspect.add(it to false) }
                    obj.optJSONArray("fileEntries")?.let { arraysToInspect.add(it to defaultIsFolder) }
                    dataObj?.optJSONArray("fileEntries")?.let { arraysToInspect.add(it to defaultIsFolder) }
                }
            }

            for ((array, arrayDefaultIsFolder) in arraysToInspect) {
                for (i in 0 until array.length()) {
                    val item = array.optJSONObject(i) ?: continue
                    val id = item.opt("id")?.toString()?.takeIf { it.isNotBlank() && it != "null" } ?: continue
                    if (id == expectedParentId) continue

                    // Skip soft-deleted / trashed BeDrive/Laravel entries so we never target a trashed folder
                    val deletedAt = item.opt("deleted_at")
                        ?.takeIf { it != JSONObject.NULL }
                        ?.toString()
                        ?.trim()
                    if (!deletedAt.isNullOrBlank() && !deletedAt.equals("null", ignoreCase = true)) {
                        continue
                    }
                    if (item.optBoolean("trashed", false) || item.optBoolean("is_trashed", false)) {
                        continue
                    }

                    val name = item.optString("name", "")
                        .ifBlank { item.optString("file_name", "") }
                        .trim()
                    if (name.isBlank()) continue

                    val (hasParentField, itemParent) = extractParentIdFromObject(item, id)

                    if (expectedParentId.isNotBlank() && hasParentField && itemParent != expectedParentId) {
                        continue
                    }

                    val typeStr = item.optString("type", "").lowercase()
                    val mimeStr = item.optString("mime", "").ifBlank { item.optString("mime_type", "") }
                    val isFolder = when {
                        typeStr == "folder" || typeStr == "dir" || typeStr == "directory" -> true
                        mimeStr.contains("folder", ignoreCase = true) || mimeStr.contains("directory", ignoreCase = true) -> true
                        item.has("is_folder") -> item.optBoolean("is_folder", arrayDefaultIsFolder)
                        typeStr.isNotBlank() && typeStr != "folder" -> false
                        else -> arrayDefaultIsFolder
                    }

                    val sizeBytes = item.optLong("file_size", item.optLong("size", 0L))
                    val updatedStr = item.optString("updated_at", "").ifBlank { item.optString("created_at", "") }
                    val updatedEpochMs = parseIsoTimestampOrNow(updatedStr)
                    val hashStr = item.optString("hash", "").trim()
                    if (isFolder && hashStr.isNotBlank()) {
                        folderHashCache[id] = hashStr
                    }

                    results.add(
                        RemoteFileJumpEntry(
                            id = id,
                            name = name,
                            isFolder = isFolder,
                            parentId = itemParent ?: expectedParentId.takeIf { it.isNotBlank() },
                            sizeBytes = sizeBytes,
                            updatedEpochMs = updatedEpochMs,
                            mimeType = mimeStr,
                            hash = hashStr
                        )
                    )
                }
            }
        } catch (_: Exception) {
        }
        return results
    }

    private fun parseIsoTimestampOrNow(raw: String): Long {
        val trimmed = raw.trim()
        if (trimmed.isBlank()) return 0L
        val asLong = trimmed.toLongOrNull()
        if (asLong != null) {
            return if (asLong < 10_000_000_000L) asLong * 1000L else asLong
        }
        val normalized = trimmed
            .replace(Regex("""\.(\d{3})\d+"""), ".$1")
            .replace("+00:00", "Z")

        val patterns = listOf(
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'",
            "yyyy-MM-dd'T'HH:mm:ss'Z'",
            "yyyy-MM-dd HH:mm:ss"
        )
        for (pattern in patterns) {
            try {
                val sdf = SimpleDateFormat(pattern, Locale.US).apply {
                    timeZone = TimeZone.getTimeZone("UTC")
                }
                val parsed = sdf.parse(normalized)
                if (parsed != null) return parsed.time
            } catch (_: Exception) {
            }
        }
        return 0L
    }

    private fun mergeManifests(
        local: FileJumpManifestState,
        remote: FileJumpManifestState
    ): FileJumpManifestState {
        val normLocal = normalizeManifestState(local)
        val normRemote = normalizeManifestState(remote)

        val mergedPairs = (normLocal.pairs + normRemote.pairs)
            .groupBy { it.id }
            .map { (_, list) ->
                val newest = list.maxByOrNull { it.updatedEpochMs } ?: list.first()
                val maxFiles = list.maxOf { it.fileCount }
                val maxBytes = list.maxOf { it.totalBytes }
                newest.copy(fileCount = maxFiles, totalBytes = maxBytes)
            }
            .sortedByDescending { it.updatedEpochMs }

        val mergedFiles = (normLocal.files + normRemote.files)
            .groupBy { "${it.pairId}:${it.relativePath}" }
            .map { (_, list) ->
                val withFjId = list.firstOrNull { it.fileJumpId.isNotBlank() }?.fileJumpId.orEmpty()
                val newest = list.maxByOrNull { it.lastModifiedEpochMs } ?: list.first()
                if (newest.fileJumpId.isBlank() && withFjId.isNotBlank()) {
                    newest.copy(fileJumpId = withFjId)
                } else {
                    newest
                }
            }
            .sortedByDescending { it.lastModifiedEpochMs }

        val mergedDevices = (normLocal.devices + normRemote.devices)
            .groupBy { it.id }
            .map { (_, list) -> list.maxByOrNull { it.updatedEpochMs } ?: list.first() }
            .sortedByDescending { it.updatedEpochMs }

        return FileJumpManifestState(
            pairs = mergedPairs,
            files = mergedFiles,
            devices = mergedDevices
        )
    }

    /**
     * Tests the FileJump API token and ensures the root `/SageSaveSync` folder exists on FileJump.
     */
    suspend fun verifyConnectionAndEnsureRootFolder(): Result<String> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(
                IllegalStateException("FileJump API Token is empty. Enter it in Settings.")
            )
        }

        _status.value = _status.value.copy(
            isTesting = true,
            statusText = "Connecting to FileJump (/api/v1/folders)..."
        )

        try {
            val rootId = findOrCreateFolder(token = token, folderName = ROOT_FOLDER_NAME, parentId = null)
            prefs.edit().putString(KEY_ROOT_FOLDER_ID, rootId).apply()
            _status.value = _status.value.copy(
                hasToken = true,
                isConnected = true,
                isTesting = false,
                rootFolderId = rootId,
                statusText = "Connected to FileJump • /$ROOT_FOLDER_NAME (ID #$rootId)"
            )
            Result.success(rootId)
        } catch (e: Exception) {
            Log.w(TAG, "FileJump verification error: ${e.message}")
            _status.value = _status.value.copy(
                isConnected = false,
                isTesting = false,
                statusText = "FileJump error: ${e.localizedMessage?.take(75) ?: "Check API Token in Settings"}"
            )
            Result.failure(e)
        }
    }

    /**
     * Ensures `/SageSaveSync/<pairRelativeRootPath>/<relativeSubfolderPath>` exists on FileJump,
     * creating each path segment cleanly (for example: `SageSaveSync` -> `Android` -> `data` ->
     * `com.something.something` -> `files`), and returns the target FileJump `folder_id`.
     */
    suspend fun ensureFolderHierarchy(
        pairFolderName: String,
        relativeSubfolderPath: String = ""
    ): Result<String> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }

        try {
            val rootId = _status.value.rootFolderId?.takeIf { it.isNotBlank() }
                ?: findOrCreateFolder(token, ROOT_FOLDER_NAME, null).also { id ->
                    prefs.edit().putString(KEY_ROOT_FOLDER_ID, id).apply()
                }

            val cleanPairRel = fileEngine.extractRelativeStoragePath(pairFolderName)
            val allSegments = (cleanPairRel.split("/") + relativeSubfolderPath.split("/"))
                .map { it.trim() }
                .filter { it.isNotBlank() }

            var currentParentId = rootId
            for (segment in allSegments) {
                currentParentId = findOrCreateFolder(token, segment, currentParentId)
            }

            _status.value = _status.value.copy(
                hasToken = true,
                isConnected = true,
                rootFolderId = rootId,
                statusText = "Synced on FileJump • /$ROOT_FOLDER_NAME/$cleanPairRel"
            )
            Result.success(currentParentId)
        } catch (e: Exception) {
            Log.w(TAG, "FileJump ensureFolderHierarchy failed: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Resolves exact readable stream size for a local file path or SAF `content://` URI before
     * starting an HTTP upload so OkHttp `Content-Length` always matches exact bytes written.
     */
    private fun resolveUploadContentLength(localUriOrPath: String, declaredSize: Long): Long {
        val trimmed = localUriOrPath.trim()
        if (trimmed.isBlank()) return -1L
        if (!trimmed.startsWith("content://")) {
            val f = File(trimmed)
            if (f.exists() && f.isFile && f.canRead()) {
                return f.length()
            }
            val canonical = File(fileEngine.resolveToCanonicalStoragePath(trimmed))
            if (canonical.exists() && canonical.isFile && canonical.canRead()) {
                return canonical.length()
            }
            return -1L
        }
        return try {
            appContext.contentResolver.openAssetFileDescriptor(android.net.Uri.parse(trimmed), "r")?.use { afd ->
                if (afd.length >= 0L) afd.length else if (declaredSize >= 0L) declaredSize else -1L
            } ?: if (declaredSize >= 0L) declaredSize else -1L
        } catch (_: Exception) {
            if (declaredSize >= 0L) declaredSize else -1L
        }
    }

    /**
     * Creates a streaming OkHttp `RequestBody` that reads directly from disk/SAF `InputStream`
     * in 64 KB chunks so files of any size (100 MB, 1.5 GB+) upload with zero heap exhaustion,
     * while reporting live bytes transferred to the progress UI.
     */
    private fun createStreamingRequestBody(
        mediaType: MediaType,
        localUriOrPath: String,
        exactContentLength: Long,
        fallbackBytes: ByteArray,
        onProgressBytes: ((Long) -> Unit)? = null
    ): RequestBody {
        if (localUriOrPath.isBlank()) {
            onProgressBytes?.invoke(fallbackBytes.size.toLong())
            return fallbackBytes.toRequestBody(mediaType)
        }
        return object : RequestBody() {
            override fun contentType(): MediaType = mediaType

            override fun contentLength(): Long = exactContentLength

            override fun writeTo(sink: BufferedSink) {
                val inputStream = fileEngine.openInputStreamForLocalItem(localUriOrPath)
                if (inputStream != null) {
                    inputStream.use { input ->
                        val buffer = ByteArray(64 * 1024)
                        var writtenSoFar = 0L
                        var lastReported = 0L
                        var read: Int
                        while (input.read(buffer).also { read = it } != -1) {
                            if (transferCancelRequested) {
                                throw IOException("Upload canceled by user")
                            }
                            sink.write(buffer, 0, read)
                            writtenSoFar += read
                            if (onProgressBytes != null && (writtenSoFar - lastReported >= 131_072L)) {
                                lastReported = writtenSoFar
                                onProgressBytes(writtenSoFar)
                            }
                        }
                        onProgressBytes?.invoke(writtenSoFar)
                    }
                } else if (fallbackBytes.isNotEmpty() || exactContentLength == 0L) {
                    if (fallbackBytes.isNotEmpty()) {
                        sink.write(fallbackBytes)
                    }
                    onProgressBytes?.invoke(fallbackBytes.size.toLong())
                } else {
                    throw IOException("Cannot open local file for upload: $localUriOrPath")
                }
            }
        }
    }

    /**
     * Resolves the flat `/SageSaveSync` root folder ID on FileJump without ever attempting
     * nested subfolder creation.
     */
    suspend fun ensureRootSageSaveSyncFolder(): Result<String> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }
        try {
            val cached = _status.value.rootFolderId?.takeIf { it.isNotBlank() }
            val rootId = cached ?: findOrCreateFolder(token, ROOT_FOLDER_NAME, null).also { id ->
                prefs.edit().putString(KEY_ROOT_FOLDER_ID, id).apply()
                _status.value = _status.value.copy(
                    hasToken = true,
                    isConnected = true,
                    rootFolderId = id
                )
            }
            Result.success(rootId)
        } catch (e: Exception) {
            Result.failure(e)
        }
    }

    /**
     * Streams a local `.zip` archive directly into the flat `/SageSaveSync` folder on FileJump
     * (`POST /api/v1/files` with `folder_id = rootFolderId`) — ZERO subfolder creation API calls!
     */
    suspend fun uploadZipArchiveToRoot(
        archiveFileName: String,
        zipFile: File,
        onProgressBytes: ((Long) -> Unit)? = null
    ): Result<String> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }
        if (!zipFile.exists() || !zipFile.isFile || zipFile.length() <= 0L) {
            return@withContext Result.failure(IOException("ZIP archive file is missing or empty: ${zipFile.name}"))
        }

        try {
            val rootId = ensureRootSageSaveSyncFolder().getOrThrow()
            val safeFileName = archiveFileName.replace("\"", "").replace("\r", "").replace("\n", "").ifBlank { "archive.zip" }
            val zipSize = zipFile.length()
            val mediaType = "application/zip".toMediaType()

            // Remove any pre-existing exact-same-name collision before uploading
            val sameNameCollisions = findAllFileIdsForNameOrNumbered(token, rootId, safeFileName)
            if (sameNameCollisions.isNotEmpty()) {
                deleteFileEntriesOnFileJump(token, sameNameCollisions, rootId)
            }

            val (httpCode, bodyStr) = postMultipartUploadWithAdaptiveModes(
                token = token,
                targetFolderId = rootId,
                safeFileName = safeFileName,
                requestBodyProvider = {
                    onProgressBytes?.invoke(0L)
                    createStreamingRequestBody(
                        mediaType = mediaType,
                        localUriOrPath = zipFile.absolutePath,
                        exactContentLength = zipSize,
                        fallbackBytes = ByteArray(0),
                        onProgressBytes = onProgressBytes
                    )
                }
            )

            if (httpCode !in 200..299) {
                return@withContext Result.failure(
                    IllegalStateException("FileJump ZIP upload HTTP $httpCode for '$safeFileName': ${bodyStr.take(180)}")
                )
            }

            var uploadedName = extractFileNameFromUploadJson(bodyStr).orEmpty()
            var uploadedId = extractFileIdFromUploadJson(bodyStr)
            if (uploadedId.isNullOrBlank()) {
                folderChildrenCache.remove(rootId)
                val refreshed = listChildrenOfFolder(token, rootId, useCache = false)
                val match = refreshed.lastOrNull { !it.isFolder && it.name.equals(safeFileName, ignoreCase = true) }
                    ?: refreshed.lastOrNull {
                        !it.isFolder && stripNumberedSuffixIfDuplicate(it.name)?.equals(safeFileName, ignoreCase = true) == true
                    }
                if (match != null) {
                    uploadedId = match.id
                    uploadedName = match.name
                } else {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump ZIP upload HTTP $httpCode returned no file ID for '$safeFileName': ${bodyStr.take(160)}")
                    )
                }
            }

            if (uploadedName.isNotBlank() && !uploadedName.equals(safeFileName, ignoreCase = true)) {
                renameFileEntryOnFileJump(token, uploadedId, safeFileName)
            }

            val cachedList = folderChildrenCache.getOrPut(rootId) { mutableListOf() }
            synchronized(cachedList) {
                cachedList.removeAll { !it.isFolder && (it.id == uploadedId || it.name.equals(safeFileName, ignoreCase = true)) }
                cachedList.add(
                    RemoteFileJumpEntry(
                        id = uploadedId,
                        name = safeFileName,
                        isFolder = false,
                        parentId = rootId,
                        sizeBytes = zipSize,
                        updatedEpochMs = System.currentTimeMillis(),
                        mimeType = "application/zip"
                    )
                )
            }

            _status.value = _status.value.copy(
                hasToken = true,
                isConnected = true,
                rootFolderId = rootId,
                statusText = "Uploaded $safeFileName to /$ROOT_FOLDER_NAME"
            )
            Result.success(uploadedId)
        } catch (e: Exception) {
            Log.w(TAG, "FileJump uploadZipArchiveToRoot failed for $archiveFileName: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Deletes superseded `.zip` archives (and any `(1).zip` duplicates) for a synced folder inside
     * `/SageSaveSync` so ONLY the single latest version (`keepFileJumpId`) remains on FileJump.
     */
    suspend fun cleanupOldArchivesForPair(
        archiveBasePrefix: String,
        keepFileJumpId: String,
        previousFileJumpId: String? = null
    ) = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank() || keepFileJumpId.isBlank()) return@withContext
        try {
            val rootId = ensureRootSageSaveSyncFolder().getOrNull() ?: return@withContext
            val idsToDelete = mutableSetOf<String>()
            if (!previousFileJumpId.isNullOrBlank() && previousFileJumpId != keepFileJumpId) {
                idsToDelete.add(previousFileJumpId)
            }
            val rootEntries = listChildrenOfFolder(token, rootId, useCache = false)
            val prefixLower = archiveBasePrefix.lowercase()
            for (entry in rootEntries) {
                if (entry.isFolder || entry.id == keepFileJumpId) continue
                val nameLower = entry.name.lowercase()
                if (nameLower.startsWith(prefixLower) && nameLower.endsWith(".zip")) {
                    idsToDelete.add(entry.id)
                }
            }
            if (idsToDelete.isNotEmpty()) {
                deleteFileEntriesOnFileJump(token, idsToDelete, rootId)
            }
        } catch (e: Exception) {
            Log.w(TAG, "cleanupOldArchivesForPair warning: ${e.message}")
        }
    }

    /**
     * Streams a `.zip` archive from `/SageSaveSync` on FileJump directly into `destinationFile`
     * in app cache using a 64 KB buffer with live progress reporting and cancellation support.
     */
    suspend fun downloadZipArchiveToTempFile(
        fileJumpId: String,
        archiveFileName: String,
        destinationFile: File,
        onProgressBytes: ((Long) -> Unit)? = null
    ): Result<File> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }

        var resolvedId = fileJumpId.trim()
        if (resolvedId.isBlank() && archiveFileName.isNotBlank()) {
            val rootId = ensureRootSageSaveSyncFolder().getOrNull()
            if (!rootId.isNullOrBlank()) {
                resolvedId = findFileByNameInFolder(token, rootId, archiveFileName).orEmpty()
            }
        }
        if (resolvedId.isBlank()) {
            return@withContext Result.failure(IllegalArgumentException("No FileJump archive ID available for '$archiveFileName'"))
        }

        fun copyResponseStreamToFile(inputStream: java.io.InputStream): Long {
            destinationFile.parentFile?.mkdirs()
            val buffer = ByteArray(64 * 1024)
            var totalRead = 0L
            var lastReported = 0L
            destinationFile.outputStream().use { out ->
                while (true) {
                    if (transferCancelRequested) {
                        throw IOException("Download canceled by user")
                    }
                    val read = inputStream.read(buffer)
                    if (read <= 0) break
                    out.write(buffer, 0, read)
                    totalRead += read
                    if (onProgressBytes != null && (totalRead - lastReported >= 131_072L)) {
                        lastReported = totalRead
                        onProgressBytes(totalRead)
                    }
                }
                out.flush()
            }
            onProgressBytes?.invoke(totalRead)
            return totalRead
        }

        fun streamRedirectUrl(url: String): Result<File> {
            executeWithRetry {
                val reqBuilder = Request.Builder().url(url).get()
                if (url.contains("filejump.com") || url.startsWith(baseUrl)) {
                    reqBuilder.addHeader("Authorization", "Bearer $token")
                }
                reqBuilder.build()
            }.use { resp ->
                if (!resp.isSuccessful) {
                    return Result.failure(IllegalStateException("FileJump ZIP download stream HTTP ${resp.code}"))
                }
                val stream = resp.body?.byteStream()
                    ?: return Result.failure(IllegalStateException("Empty ZIP download stream from FileJump"))
                copyResponseStreamToFile(stream)
                return Result.success(destinationFile)
            }
        }

        try {
            val downloadEndpoints = listOf(
                "$baseUrl/files/$resolvedId/download",
                "$baseUrl/file-entries/$resolvedId/download",
                "$baseUrl/file-entries/download/$resolvedId"
            )

            for (endpoint in downloadEndpoints) {
                executeWithRetry {
                    Request.Builder()
                        .url(endpoint)
                        .addHeader("Authorization", "Bearer $token")
                        .get()
                        .build()
                }.use { resp ->
                    if (resp.isSuccessful) {
                        val contentType = resp.header("Content-Type").orEmpty().lowercase()
                        val contentLength = resp.body?.contentLength() ?: -1L
                        if (contentType.contains("application/json") && contentLength in 1..16384) {
                            val jsonStr = resp.body?.string().orEmpty().trim()
                            if (jsonStr.startsWith("{")) {
                                val redirectUrl = extractDownloadUrlFromJson(jsonStr)
                                if (!redirectUrl.isNullOrBlank()) {
                                    return@withContext streamRedirectUrl(redirectUrl)
                                }
                            }
                        }
                        val stream = resp.body?.byteStream()
                        if (stream != null) {
                            copyResponseStreamToFile(stream)
                            return@withContext Result.success(destinationFile)
                        }
                    }
                }
            }

            // Fallback: fetch file details JSON to extract download_url
            executeWithRetry {
                Request.Builder()
                    .url("$baseUrl/files/$resolvedId")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .get()
                    .build()
            }.use { resp ->
                val bodyStr = resp.body?.string().orEmpty()
                if (!resp.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump ZIP download HTTP ${resp.code}")
                    )
                }
                val downloadUrl = extractDownloadUrlFromJson(bodyStr)
                    ?: return@withContext Result.failure(
                        IllegalStateException("FileJump archive #$resolvedId had no downloadable stream")
                    )
                streamRedirectUrl(downloadUrl)
            }
        } catch (e: Exception) {
            try {
                if (destinationFile.exists()) destinationFile.delete()
            } catch (_: Exception) {
            }
            Log.w(TAG, "FileJump downloadZipArchiveToTempFile failed for #$resolvedId: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Uploads a binary file directly to FileJump under `/SageSaveSync/<pairRelativeRootPath>/<relativePath>`
     * using `POST https://filejump.com/api/v1/files` (`multipart/form-data`).
     * Streams file content directly from `localUriOrPath` when provided so multi-hundred-MB and GB
     * folders never allocate large byte arrays in memory.
     * Returns the FileJump `file_id` as a String.
     */
    suspend fun uploadBinaryFile(
        pairFolderName: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        rawBytes: ByteArray = ByteArray(0),
        previousFileJumpId: String? = null,
        localUriOrPath: String = "",
        fileSizeBytes: Long = -1L,
        onProgressBytes: ((Long) -> Unit)? = null
    ): Result<String> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }

        try {
            // Verify local stream is actually readable before making any remote calls
            val exactContentLength = if (localUriOrPath.isNotBlank()) {
                val probe = fileEngine.openInputStreamForLocalItem(localUriOrPath)
                if (probe == null && rawBytes.isEmpty() && fileSizeBytes > 0L) {
                    return@withContext Result.failure(
                        IOException("Cannot read local file '$fileName' ($localUriOrPath). Grant 'Manage All Files' permission.")
                    )
                }
                probe?.close()
                resolveUploadContentLength(localUriOrPath, fileSizeBytes)
            } else {
                rawBytes.size.toLong()
            }

            val cleanPairRel = fileEngine.extractRelativeStoragePath(pairFolderName)
            val subfolderPath = if (relativePath.contains("/")) {
                relativePath.substringBeforeLast("/")
            } else {
                ""
            }
            val targetFolderId = ensureFolderHierarchy(cleanPairRel, subfolderPath).getOrThrow()

            // Delete ALL existing files with the same name (or previousFileJumpId / numbered duplicates)
            // BEFORE uploading so FileJump never sees a name collision and never renames to "file (1).ext"!
            val existingIdsToDelete = findAllFileIdsForNameOrNumbered(token, targetFolderId, fileName)
                .toMutableSet()
            previousFileJumpId?.takeIf { it.isNotBlank() }?.let { existingIdsToDelete.add(it) }
            if (existingIdsToDelete.isNotEmpty()) {
                deleteFileEntriesOnFileJump(token, existingIdsToDelete, targetFolderId)
            }

            val mediaType = (mimeType.ifBlank { "application/octet-stream" }).toMediaTypeOrNull()
                ?: "application/octet-stream".toMediaType()
            val safeFileName = fileName.replace("\"", "").replace("\r", "").replace("\n", "").ifBlank { "file.bin" }
            var uploadedName = ""

            val (httpCode, bodyStr) = postMultipartUploadWithAdaptiveModes(
                token = token,
                targetFolderId = targetFolderId,
                safeFileName = safeFileName,
                requestBodyProvider = {
                    onProgressBytes?.invoke(0L)
                    createStreamingRequestBody(
                        mediaType = mediaType,
                        localUriOrPath = localUriOrPath,
                        exactContentLength = exactContentLength,
                        fallbackBytes = rawBytes,
                        onProgressBytes = onProgressBytes
                    )
                }
            )

            if (httpCode !in 200..299) {
                return@withContext Result.failure(
                    IllegalStateException("FileJump upload HTTP $httpCode for '$fileName': ${bodyStr.take(180)}")
                )
            }

            uploadedName = extractFileNameFromUploadJson(bodyStr).orEmpty()
            var uploadedId = extractFileIdFromUploadJson(bodyStr)
            if (uploadedId.isNullOrBlank()) {
                // Upload returned HTTP 2xx with an unconventional JSON wrapper -> refresh folder to find the uploaded file ID
                folderChildrenCache.remove(targetFolderId)
                val refreshed = listChildrenOfFolder(token, targetFolderId, useCache = false)
                val match = refreshed.lastOrNull { !it.isFolder && it.name.equals(safeFileName, ignoreCase = true) }
                    ?: refreshed.lastOrNull {
                        !it.isFolder && stripNumberedSuffixIfDuplicate(it.name).equals(safeFileName, ignoreCase = true)
                    }
                if (match != null) {
                    uploadedId = match.id
                    uploadedName = match.name
                } else {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump upload HTTP $httpCode returned no file ID for '$fileName': ${bodyStr.take(160)}")
                    )
                }
            }

            // If FileJump still auto-renamed the uploaded file (e.g. "test (1).txt"), remove any remaining
            // collision in targetFolderId and rename the uploaded entry back to the exact fileName ("test.txt").
            if (uploadedName.isNotBlank() && !uploadedName.equals(fileName, ignoreCase = true)) {
                val postUploadCollisions = findAllFileIdsForNameOrNumbered(token, targetFolderId, fileName)
                    .filter { it != uploadedId }
                if (postUploadCollisions.isNotEmpty()) {
                    deleteFileEntriesOnFileJump(token, postUploadCollisions, targetFolderId)
                }
                renameFileEntryOnFileJump(token, uploadedId, fileName)
            }

            // Update our in-memory folder children cache for targetFolderId
            val cachedList = folderChildrenCache.getOrPut(targetFolderId) { mutableListOf() }
            synchronized(cachedList) {
                cachedList.removeAll { !it.isFolder && (it.id == uploadedId || it.name.equals(fileName, ignoreCase = true)) }
                cachedList.add(
                    RemoteFileJumpEntry(
                        id = uploadedId,
                        name = fileName,
                        isFolder = false,
                        parentId = targetFolderId,
                        sizeBytes = if (exactContentLength >= 0L) exactContentLength else rawBytes.size.toLong(),
                        updatedEpochMs = System.currentTimeMillis(),
                        mimeType = mimeType
                    )
                )
            }

            _status.value = _status.value.copy(
                hasToken = true,
                isConnected = true,
                statusText = "Uploaded $fileName to FileJump (/$ROOT_FOLDER_NAME/$cleanPairRel)"
            )
            Result.success(uploadedId)
        } catch (e: Exception) {
            Log.w(TAG, "FileJump uploadBinaryFile failed for $fileName: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Streams a remote file from FileJump directly into `pairLocalUriOrPath/relativePath` on local
     * storage using a 64 KB buffer without loading the entire file into RAM.
     */
    suspend fun downloadFileToLocalTarget(
        fileJumpId: String,
        pairFolderName: String,
        pairLocalUriOrPath: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        targetLastModifiedEpochMs: Long,
        onProgressBytes: ((Long) -> Unit)? = null
    ): Result<ScannedFileItem> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }

        var resolvedId = fileJumpId.trim()
        if (resolvedId.isBlank() && pairFolderName.isNotBlank()) {
            try {
                val cleanPairRel = fileEngine.extractRelativeStoragePath(pairFolderName)
                val subPath = if (relativePath.contains("/")) relativePath.substringBeforeLast("/") else ""
                val leafName = fileName.ifBlank { relativePath.substringAfterLast("/") }
                val folderId = ensureFolderHierarchy(cleanPairRel, subPath).getOrNull()
                if (!folderId.isNullOrBlank() && leafName.isNotBlank()) {
                    resolvedId = findFileByNameInFolder(token, folderId, leafName).orEmpty()
                }
            } catch (_: Exception) {
            }
        }

        if (resolvedId.isBlank()) {
            return@withContext Result.failure(IllegalArgumentException("Blank FileJump file ID for $relativePath"))
        }

        try {
            val downloadEndpoints = listOf(
                "$baseUrl/files/$resolvedId/download",
                "$baseUrl/file-entries/$resolvedId/download",
                "$baseUrl/file-entries/download/$resolvedId"
            )

            for (endpoint in downloadEndpoints) {
                executeWithRetry {
                    Request.Builder()
                        .url(endpoint)
                        .addHeader("Authorization", "Bearer $token")
                        .get()
                        .build()
                }.use { resp ->
                    if (resp.isSuccessful) {
                        val contentType = resp.header("Content-Type").orEmpty().lowercase()
                        val contentLength = resp.body?.contentLength() ?: -1L
                        if (contentType.contains("application/json") && contentLength in 1..16384) {
                            val jsonStr = resp.body?.string().orEmpty().trim()
                            if (jsonStr.startsWith("{")) {
                                val redirectUrl = extractDownloadUrlFromJson(jsonStr)
                                if (!redirectUrl.isNullOrBlank()) {
                                    return@withContext streamUrlToLocalFile(
                                        url = redirectUrl,
                                        token = token,
                                        pairLocalUriOrPath = pairLocalUriOrPath,
                                        relativePath = relativePath,
                                        fileName = fileName,
                                        mimeType = mimeType,
                                        targetLastModifiedEpochMs = targetLastModifiedEpochMs,
                                        onProgressBytes = onProgressBytes
                                    )
                                }
                            }
                        }
                        val bodyStream = resp.body?.byteStream()
                        if (bodyStream != null) {
                            val written = fileEngine.writeLocalStreamToFile(
                                pairLocalUriOrPath = pairLocalUriOrPath,
                                relativePath = relativePath,
                                fileName = fileName,
                                mimeType = mimeType,
                                inputStream = bodyStream,
                                targetLastModifiedEpochMs = targetLastModifiedEpochMs,
                                onProgressBytes = onProgressBytes
                            )
                            if (written != null) {
                                return@withContext Result.success(written)
                            }
                        }
                    }
                }
            }

            // Fallback: fetch file details JSON to extract download_url
            executeWithRetry {
                Request.Builder()
                    .url("$baseUrl/files/$resolvedId")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .get()
                    .build()
            }.use { resp ->
                val bodyStr = resp.body?.string().orEmpty()
                if (!resp.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump download HTTP ${resp.code}")
                    )
                }
                val downloadUrl = extractDownloadUrlFromJson(bodyStr)
                    ?: return@withContext Result.failure(
                        IllegalStateException("FileJump file #$resolvedId had no downloadable stream")
                    )
                streamUrlToLocalFile(
                    url = downloadUrl,
                    token = token,
                    pairLocalUriOrPath = pairLocalUriOrPath,
                    relativePath = relativePath,
                    fileName = fileName,
                    mimeType = mimeType,
                    targetLastModifiedEpochMs = targetLastModifiedEpochMs,
                    onProgressBytes = onProgressBytes
                )
            }
        } catch (e: Exception) {
            Log.w(TAG, "FileJump downloadFileToLocalTarget failed for #$resolvedId: ${e.message}")
            Result.failure(e)
        }
    }

    private suspend fun streamUrlToLocalFile(
        url: String,
        token: String,
        pairLocalUriOrPath: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        targetLastModifiedEpochMs: Long,
        onProgressBytes: ((Long) -> Unit)? = null
    ): Result<ScannedFileItem> {
        executeWithRetry {
            val reqBuilder = Request.Builder().url(url).get()
            if (url.contains("filejump.com") || url.startsWith(baseUrl)) {
                reqBuilder.addHeader("Authorization", "Bearer $token")
            }
            reqBuilder.build()
        }.use { resp ->
            if (!resp.isSuccessful) {
                return Result.failure(IllegalStateException("FileJump stream HTTP ${resp.code}"))
            }
            val bodyStream = resp.body?.byteStream()
                ?: return Result.failure(IllegalStateException("Empty stream body from FileJump"))
            val written = fileEngine.writeLocalStreamToFile(
                pairLocalUriOrPath = pairLocalUriOrPath,
                relativePath = relativePath,
                fileName = fileName,
                mimeType = mimeType,
                inputStream = bodyStream,
                targetLastModifiedEpochMs = targetLastModifiedEpochMs,
                onProgressBytes = onProgressBytes
            ) ?: return Result.failure(IllegalStateException("Failed writing stream to $pairLocalUriOrPath/$relativePath"))
            return Result.success(written)
        }
    }

    /**
     * Downloads raw binary bytes for small files (such as `.sagesavesync_manifest.json`) from FileJump.
     */
    suspend fun downloadBinaryFile(
        fileJumpId: String,
        pairFolderName: String = "",
        relativePath: String = "",
        fileName: String = ""
    ): Result<ByteArray> = withContext(Dispatchers.IO) {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }

        var resolvedId = fileJumpId.trim()
        if (resolvedId.isBlank() && pairFolderName.isNotBlank()) {
            try {
                val cleanPairRel = fileEngine.extractRelativeStoragePath(pairFolderName)
                val subPath = if (relativePath.contains("/")) relativePath.substringBeforeLast("/") else ""
                val leafName = fileName.ifBlank { relativePath.substringAfterLast("/") }
                val folderId = ensureFolderHierarchy(cleanPairRel, subPath).getOrNull()
                if (!folderId.isNullOrBlank() && leafName.isNotBlank()) {
                    resolvedId = findFileByNameInFolder(token, folderId, leafName).orEmpty()
                }
            } catch (_: Exception) {
            }
        }

        if (resolvedId.isBlank()) {
            return@withContext Result.failure(IllegalArgumentException("Blank FileJump file ID"))
        }

        try {
            val downloadEndpoints = listOf(
                "$baseUrl/files/$resolvedId/download",
                "$baseUrl/file-entries/$resolvedId/download",
                "$baseUrl/file-entries/download/$resolvedId"
            )

            for (endpoint in downloadEndpoints) {
                executeWithRetry {
                    Request.Builder()
                        .url(endpoint)
                        .addHeader("Authorization", "Bearer $token")
                        .get()
                        .build()
                }.use { resp ->
                    if (resp.isSuccessful) {
                        val contentType = resp.header("Content-Type").orEmpty().lowercase()
                        val bodyBytes = resp.body?.bytes() ?: ByteArray(0)

                        if (contentType.contains("application/json") && bodyBytes.isNotEmpty()) {
                            val jsonStr = String(bodyBytes, Charsets.UTF_8).trim()
                            if (jsonStr.startsWith("{")) {
                                val redirectUrl = extractDownloadUrlFromJson(jsonStr)
                                if (!redirectUrl.isNullOrBlank()) {
                                    return@withContext fetchRawBytesFromUrl(redirectUrl, token)
                                }
                            }
                        }
                        return@withContext Result.success(bodyBytes)
                    }
                }
            }

            executeWithRetry {
                Request.Builder()
                    .url("$baseUrl/files/$resolvedId")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .get()
                    .build()
            }.use { resp ->
                val bodyStr = resp.body?.string().orEmpty()
                if (!resp.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump download HTTP ${resp.code}")
                    )
                }
                val downloadUrl = extractDownloadUrlFromJson(bodyStr)
                    ?: return@withContext Result.failure(
                        IllegalStateException("FileJump file #$resolvedId had no downloadable stream")
                    )
                fetchRawBytesFromUrl(downloadUrl, token)
            }
        } catch (e: Exception) {
            Log.w(TAG, "FileJump downloadBinaryFile failed for #$resolvedId: ${e.message}")
            Result.failure(e)
        }
    }

    private fun fetchRawBytesFromUrl(url: String, token: String): Result<ByteArray> {
        executeWithRetry {
            val reqBuilder = Request.Builder().url(url).get()
            if (url.contains("filejump.com") || url.startsWith(baseUrl)) {
                reqBuilder.addHeader("Authorization", "Bearer $token")
            }
            reqBuilder.build()
        }.use { resp ->
            if (!resp.isSuccessful) {
                return Result.failure(IllegalStateException("FileJump stream HTTP ${resp.code}"))
            }
            return Result.success(resp.body?.bytes() ?: ByteArray(0))
        }
    }

    /**
     * Permanently deletes file entry IDs on FileJump using official `DELETE /api/v1/files/{id}`
     * first so replacing a file with a newer version never causes FileJump to rename the new
     * upload to `name (1).ext`.
     */
    private fun deleteFileEntriesOnFileJump(
        token: String,
        fileIds: Collection<String>,
        parentFolderId: String? = null
    ) {
        val cleanIds = fileIds.map { it.trim() }.filter { it.isNotBlank() && it != "null" }.distinct()
        if (cleanIds.isEmpty()) return

        if (!parentFolderId.isNullOrBlank()) {
            folderChildrenCache[parentFolderId]?.let { cached ->
                synchronized(cached) {
                    cached.removeAll { cleanIds.contains(it.id) }
                }
            }
        }

        val failedSingleIds = mutableListOf<String>()
        for (fileId in cleanIds) {
            var deleted = false
            try {
                executeWithRetry(maxRetries = 2) {
                    Request.Builder()
                        .url("$baseUrl/files/$fileId")
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .delete()
                        .build()
                }.use { resp ->
                    if (resp.isSuccessful || resp.code == 404) {
                        deleted = true
                    }
                }
            } catch (_: Exception) {
            }
            if (!deleted) {
                failedSingleIds.add(fileId)
            }
        }

        if (failedSingleIds.isEmpty()) return

        // Fallback to BeDrive batch delete only for IDs where DELETE /files/{id} did not succeed
        val jsonMedia = "application/json; charset=UTF-8".toMediaType()
        val idJsonArray = JSONArray().apply {
            failedSingleIds.forEach { id ->
                val num = id.toLongOrNull()
                if (num != null) put(num) else put(id)
            }
        }
        val batchBody = JSONObject().apply {
            put("entryIds", idJsonArray)
            put("ids", idJsonArray)
            put("deleteForever", true)
        }.toString()

        try {
            executeWithRetry(maxRetries = 1) {
                Request.Builder()
                    .url("$baseUrl/file-entries/delete")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .post(batchBody.toRequestBody(jsonMedia))
                    .build()
            }.use { resp ->
                if (resp.isSuccessful) return
            }
        } catch (_: Exception) {
        }
    }

    /**
     * Renames a file entry on FileJump back to `targetFileName` using official `PUT /api/v1/files/{id}`
     * in case FileJump's upload endpoint auto-suffixed it with ` (1)`.
     */
    private fun renameFileEntryOnFileJump(token: String, fileId: String, targetFileName: String) {
        if (fileId.isBlank() || targetFileName.isBlank()) return
        val jsonMedia = "application/json; charset=UTF-8".toMediaType()
        val bodyStr = JSONObject().apply {
            put("name", targetFileName)
        }.toString()

        val candidateUrls = listOf(
            "$baseUrl/files/$fileId",
            "$baseUrl/file-entries/$fileId"
        )
        for (url in candidateUrls) {
            try {
                executeWithRetry(maxRetries = 2) {
                    Request.Builder()
                        .url(url)
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .put(bodyStr.toRequestBody(jsonMedia))
                        .build()
                }.use { resp ->
                    if (resp.isSuccessful) return
                }
            } catch (_: Exception) {
            }
        }
    }

    /**
     * Finds all file entry IDs in `folderId` whose name matches `fileName` OR any FileJump
     * auto-numbered duplicate of `fileName` (such as `test (1).txt` when `fileName` is `test.txt`).
     * Uses the cached folder listing (`listChildrenOfFolder(useCache = true)`) so uploading 100+ files
     * does NOT trigger redundant GET requests.
     */
    private fun findAllFileIdsForNameOrNumbered(
        token: String,
        folderId: String,
        fileName: String
    ): List<String> {
        val matchedIds = mutableSetOf<String>()
        val targetBase = stripNumberedSuffixIfDuplicate(fileName) ?: fileName
        val children = listChildrenOfFolder(token, folderId, useCache = true)
        for (entry in children) {
            if (entry.isFolder) continue
            val entryBase = stripNumberedSuffixIfDuplicate(entry.name)
            if (entry.name.equals(fileName, ignoreCase = true) ||
                (entryBase != null && entryBase.equals(targetBase, ignoreCase = true))
            ) {
                matchedIds.add(entry.id)
            }
        }
        return matchedIds.toList()
    }

    private fun findFileByNameInFolder(token: String, folderId: String, fileName: String): String? {
        val children = listChildrenOfFolder(token, folderId, useCache = true)
        val match = children.lastOrNull { !it.isFolder && it.name.equals(fileName, ignoreCase = true) }
        return match?.id
    }

    /**
     * Posts a multipart file upload to FileJump/BeDrive using adaptive folder-field modes:
     * - Mode 0: `POST /files` with `folder_id` + `parentId` + `parent_id` (works for both FileJump v1 & BeDrive)
     * - Mode 1: `POST /files` with `folder_id` only
     * - Mode 2: `POST /files` with `parentId` only (pure BeDrive)
     * - Mode 3: `POST /uploads` with `parentId` (classic BeDrive uploads endpoint)
     * Remembers the first succeeding mode in `preferredUploadMode`.
     */
    private fun postMultipartUploadWithAdaptiveModes(
        token: String,
        targetFolderId: String,
        safeFileName: String,
        requestBodyProvider: () -> RequestBody
    ): Pair<Int, String> {
        val hasTargetFolder = targetFolderId.isNotBlank() && targetFolderId != "root"
        val allModes = if (hasTargetFolder) listOf(0, 1, 2, 3) else listOf(0, 3)
        val orderedModes = buildList {
            if (preferredUploadMode in allModes) add(preferredUploadMode)
            allModes.forEach { if (it !in this) add(it) }
        }

        var primaryCode = 0
        var primaryBody = ""

        for (mode in orderedModes) {
            val endpoint = if (mode == 3) "$baseUrl/uploads" else "$baseUrl/files"
            val (code, body) = executeWithRetry {
                val multipartBuilder = MultipartBody.Builder()
                    .setType(MultipartBody.FORM)
                    .addFormDataPart("file", safeFileName, requestBodyProvider())

                if (hasTargetFolder) {
                    when (mode) {
                        0 -> {
                            multipartBuilder.addFormDataPart("folder_id", targetFolderId)
                            multipartBuilder.addFormDataPart("parentId", targetFolderId)
                            multipartBuilder.addFormDataPart("parent_id", targetFolderId)
                        }
                        1 -> {
                            multipartBuilder.addFormDataPart("folder_id", targetFolderId)
                        }
                        2, 3 -> {
                            multipartBuilder.addFormDataPart("parentId", targetFolderId)
                        }
                    }
                }

                Request.Builder()
                    .url(endpoint)
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .post(multipartBuilder.build())
                    .build()
            }.use { resp ->
                resp.code to resp.body?.string().orEmpty()
            }

            if (primaryCode == 0) {
                primaryCode = code
                primaryBody = body
            }

            if (code in 200..299) {
                preferredUploadMode = mode
                return code to body
            }
            if (code == 401 || code == 403 || code == 413 || code == 507) {
                return code to body
            }
            if (code != 400 && code != 404 && code != 405 && code != 422 && code != 500) {
                return code to body
            }
        }

        return primaryCode to primaryBody
    }

    private data class CreatedFolderInfo(
        val id: String,
        val parentId: String?,
        val hasExplicitParentField: Boolean,
        val path: String,
        val hash: String = ""
    )

    private fun candidateFolderBaseUrls(): List<String> {
        if (!baseUrl.contains("filejump.com", ignoreCase = true)) {
            return listOf(baseUrl)
        }
        return buildList {
            effectiveFolderBaseUrl?.takeIf { it.isNotBlank() }?.let { add(it) }
            val driveApi = "https://drive.filejump.com/api/v1"
            val appApi = "https://app.filejump.com/api/v1"
            if (driveApi !in this) add(driveApi)
            if (appApi !in this) add(appApi)
            if (baseUrl !in this) add(baseUrl)
        }.distinct()
    }

    private fun extractShortApiMessage(bodyStr: String): String {
        val trimmed = bodyStr.trim()
        if (trimmed.isBlank()) return ""
        return try {
            if (trimmed.startsWith("{")) {
                val obj = JSONObject(trimmed)
                val errorsObj = obj.optJSONObject("errors")
                val firstErr = errorsObj?.keys()?.let { keys ->
                    if (keys.hasNext()) {
                        val k = keys.next()
                        val arr = errorsObj.optJSONArray(k)
                        val v = arr?.optString(0)?.ifBlank { errorsObj.optString(k) }.orEmpty()
                        if (v.isNotBlank()) "$k:$v" else ""
                    } else ""
                }.orEmpty()
                val msg = firstErr.ifBlank { obj.optString("message", "").trim() }
                msg.replace(Regex("""\s+"""), " ").take(48)
            } else {
                ""
            }
        } catch (_: Exception) {
            ""
        }
    }

    private fun extractParentIdFromObject(obj: JSONObject, selfId: String): Pair<Boolean, String?> {
        val explicitParentKeys = listOf("parent_id", "parentId", "parent_folder_id")
        val fallbackFolderKeys = listOf("folder_id", "folderId")
        val hasAnyParentField = explicitParentKeys.any { obj.has(it) } ||
            fallbackFolderKeys.any { key ->
                obj.has(key) && obj.opt(key)?.toString()?.trim() != selfId
            }

        for (key in explicitParentKeys) {
            if (!obj.has(key)) continue
            val value = obj.opt(key)
                ?.takeIf { it != JSONObject.NULL }
                ?.toString()
                ?.trim()
                ?.takeIf { it.isNotBlank() && it != "null" && it != "0" && it != selfId }
            if (value != null) return true to value
        }
        for (key in fallbackFolderKeys) {
            if (!obj.has(key)) continue
            val value = obj.opt(key)
                ?.takeIf { it != JSONObject.NULL }
                ?.toString()
                ?.trim()
                ?.takeIf { it.isNotBlank() && it != "null" && it != "0" && it != selfId }
            if (value != null) return true to value
        }
        return hasAnyParentField to null
    }

    private fun extractCreatedFolderInfo(jsonStr: String): CreatedFolderInfo? {
        return try {
            val trimmed = jsonStr.trim()
            if (!trimmed.startsWith("{")) return null
            val obj = JSONObject(trimmed)
            val dataObj = obj.optJSONObject("data")
            val candidates = listOfNotNull(
                dataObj?.optJSONObject("folder"),
                dataObj?.optJSONObject("fileEntry"),
                dataObj?.optJSONArray("entries")?.optJSONObject(0),
                dataObj,
                obj.optJSONObject("folder"),
                obj.optJSONObject("fileEntry"),
                obj.optJSONArray("entries")?.optJSONObject(0),
                obj.optJSONArray("data")?.optJSONObject(0),
                obj
            )
            for (candidate in candidates) {
                val id = extractIdFromJsonObject(candidate) ?: continue
                val (hasParentField, parentId) = extractParentIdFromObject(candidate, id)
                val path = candidate.optString("path", "").trim()
                val hash = candidate.optString("hash", "").trim()
                if (hash.isNotBlank()) {
                    folderHashCache[id] = hash
                }
                return CreatedFolderInfo(
                    id = id,
                    parentId = parentId,
                    hasExplicitParentField = hasParentField,
                    path = path,
                    hash = hash
                )
            }
            null
        } catch (_: Exception) {
            null
        }
    }

    private fun pathIndicatesParent(path: String, folderId: String, expectedParentId: String): Boolean {
        if (path.isBlank()) return false
        val segments = path.split("/").map { it.trim() }.filter { it.isNotBlank() }
        val idx = segments.indexOfLast { it == folderId }
        if (idx > 0 && segments[idx - 1] == expectedParentId) return true
        return segments.size >= 2 && segments[segments.lastIndex - 1] == expectedParentId
    }

    /**
     * Queries single-entry endpoints, refreshes `expectedParentId` children, checks BeDrive
     * `/drive/file-entries`, and falls back to unfiltered `GET /folders` to verify that `folderId`
     * actually resides inside `expectedParentId`.
     */
    private fun verifyFolderParentOnServer(
        token: String,
        folderId: String,
        expectedParentId: String,
        hostBaseUrl: String = baseUrl
    ): Boolean {
        val hostsToCheck = listOf(hostBaseUrl, baseUrl).distinct()
        val detailPaths = listOf("folders/$folderId", "file-entries/$folderId")

        // 1. Direct single-folder / file-entry details lookup
        for (host in hostsToCheck) {
            for (relPath in detailPaths) {
                try {
                    executeWithRetry(maxRetries = 1) {
                        Request.Builder()
                            .url("$host/$relPath")
                            .addHeader("Authorization", "Bearer $token")
                            .addHeader("Accept", "application/json")
                            .get()
                            .build()
                    }.use { resp ->
                        if (resp.isSuccessful) {
                            val body = resp.body?.string().orEmpty()
                            val info = extractCreatedFolderInfo(body)
                            if (info != null && info.id == folderId) {
                                if (info.parentId == expectedParentId ||
                                    pathIndicatesParent(info.path, folderId, expectedParentId)
                                ) {
                                    return true
                                }
                                if (info.hasExplicitParentField && info.parentId != expectedParentId) {
                                    return false
                                }
                            }
                        }
                    }
                } catch (_: Exception) {
                }
            }
        }

        // 2. Refresh children of expectedParentId across all listing endpoints
        try {
            folderChildrenCache.remove(expectedParentId)
            val children = listChildrenOfFolder(token, expectedParentId, useCache = false)
            if (children.any { it.isFolder && it.id == folderId && (it.parentId == null || it.parentId == expectedParentId) }) {
                return true
            }
        } catch (_: Exception) {
        }

        // 3. BeDrive host-specific drive/file-entries check
        for (host in hostsToCheck) {
            if (host == baseUrl && driveFileEntriesUnsupported) continue
            try {
                val res = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$host/drive/file-entries?folderId=$expectedParentId&workspaceId=0",
                    expectedParentId = expectedParentId,
                    defaultIsFolder = false,
                    supportsPagination = true
                )
                if (res.entries.any { it.isFolder && it.id == folderId && (it.parentId == null || it.parentId == expectedParentId) }) {
                    return true
                }
            } catch (_: Exception) {
            }
        }

        // 4. Authoritative fallback: scan unfiltered GET /folders (proven working on filejump.com)
        //    to inspect the folder's real parent_id directly!
        for (host in hostsToCheck) {
            try {
                val allFolders = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$host/folders",
                    expectedParentId = "",
                    defaultIsFolder = true,
                    supportsPagination = true
                ).entries
                val exactEntry = allFolders.firstOrNull { it.isFolder && it.id == folderId }
                if (exactEntry != null) {
                    return exactEntry.parentId == expectedParentId
                }
            } catch (_: Exception) {
            }
        }

        return false
    }

    /**
     * Checks whether a newly created folder is genuinely nested under `expectedParentId` (not root).
     */
    private fun isCreatedFolderVerifiedUnderParent(
        token: String,
        info: CreatedFolderInfo,
        expectedParentId: String,
        hostBaseUrl: String = baseUrl
    ): Boolean {
        if (info.parentId == expectedParentId || pathIndicatesParent(info.path, info.id, expectedParentId)) {
            return true
        }
        if (info.hasExplicitParentField) {
            // Server explicitly returned parent_id: null or a different parent ID!
            return false
        }
        // Server omitted parent_id from POST response -> verify via server lookup
        return verifyFolderParentOnServer(token, info.id, expectedParentId, hostBaseUrl)
    }

    /**
     * Moves a folder that FileJump created at root into `targetParentId` using BeDrive/FileJump
     * move and update endpoints across `drive.filejump.com`, `app.filejump.com`, and `baseUrl`,
     * verifying that the server actually updated its parent ID.
     */
    private fun moveFolderIntoParentAndVerify(
        token: String,
        folderId: String,
        folderName: String,
        targetParentId: String,
        moveTrace: MutableList<String>? = null
    ): Boolean {
        val jsonMedia = "application/json; charset=UTF-8".toMediaType()
        val numFolderId: Any = folderId.toLongOrNull() ?: folderId
        val numTargetParent: Any = targetParentId.toLongOrNull() ?: targetParentId
        val parentHash = folderHashCache[targetParentId].orEmpty()

        val allMoveModes = buildList {
            add(0) // BeDrive v3 exact: POST /file-entries/move {"entryIds":[id],"destination":parentId}
            add(1) // BeDrive v3 + workspaceId: POST /file-entries/move {"entryIds":[id],"destination":parentId,"workspaceId":0}
            add(2) // BeDrive parentId: POST /file-entries/move {"entryIds":[id],"parentId":parentId}
            add(3) // BeDrive destinationId: POST /file-entries/move {"entryIds":[id],"destinationId":parentId}
            add(4) // String IDs: POST /file-entries/move {"entryIds":["id"],"destination":"parentId"}
            if (parentHash.isNotBlank()) add(5) // Hash destination: POST /file-entries/move {"entryIds":[id],"destination":parentHash}
            add(6) // Combined payload: entryIds + destination + destinationId + parentId + workspaceId
            add(7) // PUT /file-entries/{id}
            add(8) // PUT /folders/{id}
            add(9) // POST /folders/{id}/move
        }
        val orderedMoveModes = buildList {
            if (preferredMoveFolderMode in allMoveModes) add(preferredMoveFolderMode)
            allMoveModes.forEach { if (it !in this) add(it) }
        }

        val orderedHosts = buildList {
            preferredMoveBaseUrl?.takeIf { it.isNotBlank() }?.let { add(it) }
            candidateFolderBaseUrls().forEach { if (it !in this) add(it) }
        }

        for (host in orderedHosts) {
            val hostTag = when {
                host == baseUrl -> "api"
                host.contains("drive.filejump.com") -> "drv"
                host.contains("app.filejump.com") -> "app"
                else -> "alt"
            }
            var moveEndpoint405 = false
            for (moveMode in orderedMoveModes) {
                if (moveEndpoint405 && moveMode in 0..6) continue
                val responsePair: Pair<Int, String> = try {
                    executeWithRetry(maxRetries = 1) {
                        val reqBuilder = Request.Builder()
                            .addHeader("Authorization", "Bearer $token")
                            .addHeader("Accept", "application/json")

                        when (moveMode) {
                            0 -> {
                                // BeDrive v3 standard MoveFileEntriesController: {"entryIds":[id],"destination":parentId}
                                val body = JSONObject().apply {
                                    put("entryIds", JSONArray().put(numFolderId))
                                    put("destination", numTargetParent)
                                }.toString()
                                reqBuilder.url("$host/file-entries/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            1 -> {
                                // BeDrive v3 with workspaceId
                                val body = JSONObject().apply {
                                    put("entryIds", JSONArray().put(numFolderId))
                                    put("destination", numTargetParent)
                                    put("workspaceId", 0)
                                }.toString()
                                reqBuilder.url("$host/file-entries/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            2 -> {
                                // BeDrive variant using parentId
                                val body = JSONObject().apply {
                                    put("entryIds", JSONArray().put(numFolderId))
                                    put("parentId", numTargetParent)
                                }.toString()
                                reqBuilder.url("$host/file-entries/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            3 -> {
                                // BeDrive variant using destinationId
                                val body = JSONObject().apply {
                                    put("entryIds", JSONArray().put(numFolderId))
                                    put("destinationId", numTargetParent)
                                }.toString()
                                reqBuilder.url("$host/file-entries/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            4 -> {
                                // String IDs variant
                                val body = JSONObject().apply {
                                    put("entryIds", JSONArray().put(folderId))
                                    put("destination", targetParentId)
                                }.toString()
                                reqBuilder.url("$host/file-entries/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            5 -> {
                                // Hash destination variant
                                val body = JSONObject().apply {
                                    put("entryIds", JSONArray().put(numFolderId))
                                    put("destination", parentHash)
                                    put("destinationId", parentHash)
                                }.toString()
                                reqBuilder.url("$host/file-entries/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            6 -> {
                                // Combined payload
                                val body = JSONObject().apply {
                                    put("entryIds", JSONArray().put(numFolderId))
                                    put("ids", JSONArray().put(numFolderId))
                                    put("destination", numTargetParent)
                                    put("destinationId", numTargetParent)
                                    put("destination_id", numTargetParent)
                                    put("parentId", numTargetParent)
                                    put("parent_id", numTargetParent)
                                    put("workspaceId", 0)
                                }.toString()
                                reqBuilder.url("$host/file-entries/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            7 -> {
                                // BeDrive PUT /file-entries/{id}
                                val body = JSONObject().apply {
                                    put("name", folderName)
                                    put("parentId", numTargetParent)
                                    put("parent_id", numTargetParent)
                                }.toString()
                                reqBuilder.url("$host/file-entries/$folderId")
                                    .put(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            8 -> {
                                // PUT /folders/{id}
                                val body = JSONObject().apply {
                                    put("name", folderName)
                                    put("folder_id", numTargetParent)
                                    put("parent_id", numTargetParent)
                                    put("parentId", numTargetParent)
                                }.toString()
                                reqBuilder.url("$host/folders/$folderId")
                                    .put(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                            else -> {
                                // REST move action: POST /folders/{id}/move
                                val body = JSONObject().apply {
                                    put("destination", numTargetParent)
                                    put("destinationId", numTargetParent)
                                    put("destination_id", numTargetParent)
                                    put("folder_id", numTargetParent)
                                    put("parent_id", numTargetParent)
                                }.toString()
                                reqBuilder.url("$host/folders/$folderId/move")
                                    .post(body.toRequestBody(jsonMedia))
                                    .build()
                            }
                        }
                    }.use { resp ->
                        resp.code to resp.body?.string().orEmpty()
                    }
                } catch (_: Exception) {
                    0 to ""
                }

                val (code, bodyStr) = responsePair
                val shortMsg = if (code == 422 || code == 400) extractShortApiMessage(bodyStr) else ""
                moveTrace?.add(
                    if (shortMsg.isNotBlank()) "$hostTag.mv$moveMode=$code($shortMsg)" else "$hostTag.mv$moveMode=$code"
                )
                if ((code == 404 || code == 405) && moveMode in 0..6) {
                    moveEndpoint405 = true
                }
                if (code == 401 || code == 403) {
                    // Sibling host might not accept this token -> skip remaining modes on this host
                    if (host != baseUrl) break
                }
                if (code in 200..299 && bodyStr.trim().startsWith("{")) {
                    val movedInfo = extractCreatedFolderInfo(bodyStr)
                    val destinationMatched = try {
                        val rootObj = JSONObject(bodyStr.trim())
                        val destObj = rootObj.optJSONObject("destination")
                        val destId = extractIdFromJsonObject(destObj)
                        val statusOk = rootObj.optString("status", "").equals("success", ignoreCase = true)
                        destId == targetParentId && statusOk
                    } catch (_: Exception) {
                        false
                    }

                    val verifiedFromBody = movedInfo != null &&
                        movedInfo.id == folderId && (
                        movedInfo.parentId == targetParentId ||
                            pathIndicatesParent(movedInfo.path, folderId, targetParentId)
                        )
                    val verified = if (verifiedFromBody) {
                        true
                    } else if (movedInfo != null && movedInfo.id == folderId &&
                        movedInfo.hasExplicitParentField && movedInfo.parentId != targetParentId
                    ) {
                        false
                    } else {
                        verifyFolderParentOnServer(token, folderId, targetParentId, host) || destinationMatched
                    }

                    if (verified) {
                        preferredMoveFolderMode = moveMode
                        preferredMoveBaseUrl = host
                        return true
                    }
                }
            }
        }
        return false
    }

    /**
     * BeDrive fallback: creates a nested subfolder via `POST /uploads` with `parentId` +
     * `relativePath="$folderName/.sagesavesync_dir_init"`, deletes the 1-byte marker file
     * immediately, and verifies the auto-created folder lives strictly inside `parentId`.
     */
    private fun createFolderViaRelativePathUpload(
        token: String,
        folderName: String,
        parentId: String,
        trace: MutableList<String>? = null
    ): String? {
        val markerName = ".sagesavesync_dir_init"
        val orderedHosts = buildList {
            preferredUploadsFolderHost?.takeIf { it.isNotBlank() }?.let { add(it) }
            candidateFolderBaseUrls().forEach { if (it !in this) add(it) }
        }
        val markerBytes = ".".toByteArray(Charsets.UTF_8)

        for (host in orderedHosts) {
            val hostTag = when {
                host == baseUrl -> "api"
                host.contains("drive.filejump.com") -> "drv"
                host.contains("app.filejump.com") -> "app"
                else -> "alt"
            }
            val endpoints = listOf("$host/uploads", "$host/files")
            for ((epIdx, endpoint) in endpoints.withIndex()) {
                val respPair: Pair<Int, String> = try {
                    executeWithRetry(maxRetries = 1) {
                        val multipart = MultipartBody.Builder()
                            .setType(MultipartBody.FORM)
                            .addFormDataPart(
                                "file",
                                markerName,
                                markerBytes.toRequestBody("application/octet-stream".toMediaTypeOrNull())
                            )
                            .addFormDataPart("parentId", parentId)
                            .addFormDataPart("relativePath", "$folderName/$markerName")
                        if (epIdx == 1) {
                            multipart.addFormDataPart("folder_id", parentId)
                        }
                        Request.Builder()
                            .url(endpoint)
                            .addHeader("Authorization", "Bearer $token")
                            .addHeader("Accept", "application/json")
                            .post(multipart.build())
                            .build()
                    }.use { resp ->
                        resp.code to resp.body?.string().orEmpty()
                    }
                } catch (_: Exception) {
                    0 to ""
                }

                val (code, bodyStr) = respPair
                val shortMsg = if (code == 422 || code == 400) extractShortApiMessage(bodyStr) else ""
                val epTag = if (epIdx == 0) "up" else "fl"
                trace?.add(if (shortMsg.isNotBlank()) "$hostTag.$epTag=$code($shortMsg)" else "$hostTag.$epTag=$code")
                if (code == 401 || code == 403) {
                    if (host != baseUrl) break
                }
                if (code in 200..299 && bodyStr.trim().startsWith("{")) {
                    val info = extractCreatedFolderInfo(bodyStr)
                    val markerId = info?.id ?: extractFileIdFromUploadJson(bodyStr)
                    val newFolderId = info?.parentId?.takeIf { it != parentId }

                    // Clean up the 1-byte marker file immediately
                    if (!markerId.isNullOrBlank()) {
                        deleteMisplacedFolderOnFileJump(token, markerId, host)
                        deleteFileEntriesOnFileJump(token, listOf(markerId), newFolderId ?: parentId)
                    }

                    val resolvedFolderId = when {
                        !newFolderId.isNullOrBlank() && verifyFolderParentOnServer(token, newFolderId, parentId, host) -> newFolderId
                        else -> findExistingFolderFresh(token, folderName, parentId)
                    }
                    if (!resolvedFolderId.isNullOrBlank()) {
                        createFolderViaUploadsMode = true
                        preferredUploadsFolderHost = host
                        return resolvedFolderId
                    }
                }
            }
        }
        return null
    }

    /**
     * Deletes a misplaced root folder created during nesting strategy probing so the user's
     * FileJump root is never polluted with orphan folders.
     */
    private fun deleteMisplacedFolderOnFileJump(
        token: String,
        folderId: String,
        hostBaseUrl: String = baseUrl
    ): Boolean {
        if (folderId.isBlank() || folderId == "null") return false
        val hostsToTry = listOf(hostBaseUrl, baseUrl).distinct()
        for (host in hostsToTry) {
            try {
                executeWithRetry(maxRetries = 1) {
                    Request.Builder()
                        .url("$host/folders/$folderId")
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .delete()
                        .build()
                }.use { resp ->
                    if (resp.isSuccessful || resp.code == 404) return true
                }
            } catch (_: Exception) {
            }
        }

        val jsonMedia = "application/json; charset=UTF-8".toMediaType()
        val numId: Any = folderId.toLongOrNull() ?: folderId
        val batchBody = JSONObject().apply {
            put("entryIds", JSONArray().put(numId))
            put("ids", JSONArray().put(numId))
            put("deleteForever", true)
        }.toString()
        for (host in hostsToTry) {
            try {
                executeWithRetry(maxRetries = 1) {
                    Request.Builder()
                        .url("$host/file-entries/delete")
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .post(batchBody.toRequestBody(jsonMedia))
                        .build()
                }.use { resp ->
                    if (resp.isSuccessful) return true
                }
            } catch (_: Exception) {
            }
        }
        return false
    }

    /**
     * Performs a fresh multi-endpoint search for an existing folder named `folderName` strictly under
     * `parentId` (or at root when `parentId == null`) across both FileJump v1 and BeDrive endpoints.
     * Never matches root-level folders when a non-null `parentId` is requested.
     */
    private fun findExistingFolderFresh(
        token: String,
        folderName: String,
        parentId: String?
    ): String? {
        val cacheKey = "${parentId ?: "root"}/${folderName.lowercase()}"
        if (!parentId.isNullOrBlank()) {
            folderChildrenCache.remove(parentId)
            val refreshed = try {
                listChildrenOfFolder(token, parentId, useCache = false)
            } catch (_: Exception) {
                emptyList()
            }
            val directMatch = refreshed.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true) && it.parentId == parentId
            }
            if (directMatch != null) {
                folderIdCache[cacheKey] = directMatch.id
                if (directMatch.hash.isNotBlank()) folderHashCache[directMatch.id] = directMatch.hash
                return directMatch.id
            }

            // Fallback: scan unfiltered GET /folders strictly matching parentId == expected parentId
            val allFolders = try {
                fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$baseUrl/folders",
                    expectedParentId = parentId,
                    defaultIsFolder = true,
                    supportsPagination = true
                ).entries
            } catch (_: Exception) {
                emptyList()
            }
            val globalMatch = allFolders.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true) && it.parentId == parentId
            }
            if (globalMatch != null) {
                folderIdCache[cacheKey] = globalMatch.id
                if (globalMatch.hash.isNotBlank()) folderHashCache[globalMatch.id] = globalMatch.hash
                val cachedList = folderChildrenCache.getOrPut(parentId) { mutableListOf() }
                synchronized(cachedList) {
                    if (cachedList.none { it.isFolder && it.id == globalMatch.id }) {
                        cachedList.add(globalMatch)
                    }
                }
                return globalMatch.id
            }
            return null
        } else {
            val rootCandidates = mutableListOf<RemoteFileJumpEntry>()
            val foldersRes = try {
                fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$baseUrl/folders",
                    expectedParentId = "",
                    defaultIsFolder = true,
                    supportsPagination = true
                )
            } catch (_: Exception) {
                PaginatedFetchResult(emptyList(), false)
            }
            rootCandidates.addAll(foldersRes.entries)

            val matchInFolders = rootCandidates.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true) && it.parentId == null
            }
            if (matchInFolders != null) {
                folderIdCache[cacheKey] = matchInFolders.id
                if (matchInFolders.hash.isNotBlank()) folderHashCache[matchInFolders.id] = matchInFolders.hash
                return matchInFolders.id
            }

            if (!driveFileEntriesUnsupported) {
                val driveRootRes = try {
                    fetchPaginatedEntries(
                        token = token,
                        baseQueryUrl = "$baseUrl/drive/file-entries?folderId=0&workspaceId=0",
                        expectedParentId = "",
                        defaultIsFolder = false,
                        supportsPagination = true
                    )
                } catch (_: Exception) {
                    PaginatedFetchResult(emptyList(), false)
                }
                if (driveRootRes.httpCode == 404 || driveRootRes.httpCode == 405) {
                    driveFileEntriesUnsupported = true
                }
                val driveMatch = driveRootRes.entries.firstOrNull {
                    it.isFolder && it.name.equals(folderName, ignoreCase = true) && it.parentId == null
                }
                if (driveMatch != null) {
                    folderIdCache[cacheKey] = driveMatch.id
                    if (driveMatch.hash.isNotBlank()) folderHashCache[driveMatch.id] = driveMatch.hash
                    return driveMatch.id
                }
            }

            if (!fileEntriesUnsupported) {
                val feRootRes = try {
                    fetchPaginatedEntries(
                        token = token,
                        baseQueryUrl = "$baseUrl/file-entries?parentIds=0",
                        expectedParentId = "",
                        defaultIsFolder = false,
                        supportsPagination = true
                    )
                } catch (_: Exception) {
                    PaginatedFetchResult(emptyList(), false)
                }
                if (feRootRes.httpCode == 404 || feRootRes.httpCode == 405) {
                    fileEntriesUnsupported = true
                }
                val feMatch = feRootRes.entries.firstOrNull {
                    it.isFolder && it.name.equals(folderName, ignoreCase = true) && it.parentId == null
                }
                if (feMatch != null) {
                    folderIdCache[cacheKey] = feMatch.id
                    if (feMatch.hash.isNotBlank()) folderHashCache[feMatch.id] = feMatch.hash
                    return feMatch.id
                }
            }
            return null
        }
    }

    private fun recordCreatedFolderInCaches(
        cacheKey: String,
        createdId: String,
        folderName: String,
        parentId: String?,
        folderHash: String = ""
    ) {
        folderIdCache[cacheKey] = createdId
        if (folderHash.isNotBlank()) {
            folderHashCache[createdId] = folderHash
        }
        // Brand new folder is empty -> seed cache so first file upload does 0 redundant GETs!
        folderChildrenCache.putIfAbsent(createdId, mutableListOf())
        if (!parentId.isNullOrBlank()) {
            val cachedList = folderChildrenCache.getOrPut(parentId) { mutableListOf() }
            synchronized(cachedList) {
                cachedList.removeAll { it.isFolder && it.name.equals(folderName, ignoreCase = true) }
                cachedList.add(
                    RemoteFileJumpEntry(
                        id = createdId,
                        name = folderName,
                        isFolder = true,
                        parentId = parentId,
                        sizeBytes = 0L,
                        updatedEpochMs = System.currentTimeMillis(),
                        mimeType = WifiDirectAndFileEngine.FOLDER_MIME_TYPE,
                        hash = folderHash
                    )
                )
            }
        }
    }

    private fun findOrCreateFolder(token: String, folderName: String, parentId: String?): String {
        val cacheKey = "${parentId ?: "root"}/${folderName.lowercase()}"
        folderIdCache[cacheKey]?.let { return it }

        // 1. Check in-memory folderChildrenCache if parentId was already listed during this sync
        val parentAlreadyCached = !parentId.isNullOrBlank() && folderChildrenCache.containsKey(parentId)
        if (parentAlreadyCached) {
            val cachedFolder = folderChildrenCache[parentId]?.let { list ->
                synchronized(list) {
                    list.firstOrNull {
                        it.isFolder && it.name.equals(folderName, ignoreCase = true) &&
                            (it.parentId == null || it.parentId == parentId)
                    }
                }
            }
            if (cachedFolder != null) {
                folderIdCache[cacheKey] = cachedFolder.id
                return cachedFolder.id
            }
        } else if (!parentId.isNullOrBlank()) {
            // Query live children strictly inside parentId across v1 + folder_id + BeDrive endpoints
            val children = listChildrenOfFolder(token, parentId, useCache = true)
            val matched = children.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true) && it.parentId == parentId
            }
            if (matched != null) {
                folderIdCache[cacheKey] = matched.id
                return matched.id
            }
        } else {
            // Root folder lookup (parentId == null)
            val existingFoldersRes = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = "$baseUrl/folders",
                expectedParentId = "",
                defaultIsFolder = true,
                supportsPagination = true
            )
            if (!existingFoldersRes.succeeded && existingFoldersRes.httpCode > 0 &&
                existingFoldersRes.httpCode != 404 && existingFoldersRes.httpCode != 405
            ) {
                throw IllegalStateException(
                    "FileJump GET /folders failed (HTTP ${existingFoldersRes.httpCode}): ${existingFoldersRes.errorSummary}"
                )
            }

            val sortedExisting = existingFoldersRes.entries.sortedBy { if (it.parentId == null) 0 else 1 }
            for (f in sortedExisting) {
                if (f.isFolder) {
                    val fKey = "${f.parentId ?: "root"}/${f.name.lowercase()}"
                    folderIdCache[fKey] = f.id
                    if (f.hash.isNotBlank()) folderHashCache[f.id] = f.hash
                    if (f.name.equals(folderName, ignoreCase = true) && f.parentId == null) {
                        folderIdCache[cacheKey] = f.id
                        return f.id
                    }
                }
            }

            // Also check BeDrive root listing if /folders did not return the root folder
            val foundViaBeDrive = findExistingFolderFresh(token, folderName, null)
            if (!foundViaBeDrive.isNullOrBlank()) {
                return foundViaBeDrive
            }
        }

        val isFileJumpCloud = baseUrl.contains("filejump.com", ignoreCase = true)

        // If we don't have parentId's BeDrive hash cached yet, look it up via GET /folders
        // (and on FileJump Cloud, also drive.filejump.com/api/v1/file-entries/{parentId})
        // so hash-based parentId/destination modes can be used if required.
        if (!parentId.isNullOrBlank() && folderHashCache[parentId].isNullOrBlank()) {
            try {
                val rootFolders = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = "$baseUrl/folders",
                    expectedParentId = "",
                    defaultIsFolder = true,
                    supportsPagination = false
                ).entries
                rootFolders.forEach { entry ->
                    if (entry.isFolder && entry.hash.isNotBlank()) {
                        folderHashCache[entry.id] = entry.hash
                    }
                }
            } catch (_: Exception) {
            }
            if (isFileJumpCloud && folderHashCache[parentId].isNullOrBlank()) {
                try {
                    executeWithRetry(maxRetries = 1) {
                        Request.Builder()
                            .url("https://drive.filejump.com/api/v1/file-entries/$parentId")
                            .addHeader("Authorization", "Bearer $token")
                            .addHeader("Accept", "application/json")
                            .get()
                            .build()
                    }.use { resp ->
                        if (resp.isSuccessful) {
                            extractCreatedFolderInfo(resp.body?.string().orEmpty())
                        }
                    }
                } catch (_: Exception) {
                }
            }
        }
        val parentHash = parentId?.let { folderHashCache[it] }.orEmpty()

        fun hostForMode(mode: Int): String = when (mode) {
            11, 12, 15, 16, 17 -> "https://drive.filejump.com/api/v1"
            13, 14 -> "https://app.filejump.com/api/v1"
            else -> baseUrl
        }

        // Fast path: if we already learned BeDrive relativePath upload creates nested folders directly, use it!
        if (!parentId.isNullOrBlank() && createFolderViaUploadsMode) {
            val createdViaUp = createFolderViaRelativePathUpload(token, folderName, parentId)
            if (!createdViaUp.isNullOrBlank()) {
                recordCreatedFolderInCaches(cacheKey, createdViaUp, folderName, parentId)
                return createdViaUp
            }
        }

        // 2. Create folder with STRICT parent verification.
        //    Direct modes for nested folders (parentId != null):
        //      11 = https://drive.filejump.com/api/v1/folders JSON {"name", "parentId": num}
        //      15 = https://drive.filejump.com/api/v1/folders JSON {"name", "parentId": num, "workspaceId": 0}
        //      12 = https://drive.filejump.com/api/v1/folders JSON {"name", "parent_id": num}
        //      16 = https://drive.filejump.com/api/v1/folders JSON {"name", "parentId": parentHash}
        //      17 = https://drive.filejump.com/api/v1/folders JSON {"name", "folder_id": num}
        //      13 = https://app.filejump.com/api/v1/folders JSON {"name", "parentId": num}
        //      14 = https://app.filejump.com/api/v1/folders JSON {"name", "parent_id": num}
        //      0  = $baseUrl/folders JSON {"name", "folder_id": num}
        //      1  = $baseUrl/folders JSON {"name", "parentId": num}
        //      2  = $baseUrl/folders JSON {"name", "parent_id": num}
        //      3  = $baseUrl/folders JSON {"name", "parent_id": "str"}
        //      4  = $baseUrl/folders JSON {"name", "parent_id": parentHash}    (when hash present)
        //      5  = $baseUrl/folders JSON {"name", "parentId": parentHash}     (when hash present)
        //      6  = $baseUrl/folders?parent_id=$parentId JSON {"name"}
        //      7  = $baseUrl/folders FormBody (name + parent_id)
        //      8  = $baseUrl/folders Multipart (name + parent_id + folder_id)
        //      9  = $baseUrl/folders JSON {"name", "parent_folder_id": num}
        //      10 = $baseUrl/folders JSON {"name", "parentId": num, "workspaceId": 0}
        fun postCreateFolder(mode: Int): Pair<Int, String> {
            val host = hostForMode(mode)
            val numericParent = parentId?.toLongOrNull()
            return try {
                executeWithRetry(maxRetries = if (host == baseUrl) 3 else 1) {
                    val targetUrl = if (mode == 6 && !parentId.isNullOrBlank()) {
                        "$host/folders?parent_id=$parentId"
                    } else {
                        "$host/folders"
                    }
                    val reqBuilder = Request.Builder()
                        .url(targetUrl)
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")

                    when (mode) {
                        7 -> {
                            val form = FormBody.Builder().add("name", folderName)
                            if (!parentId.isNullOrBlank()) {
                                form.add("parent_id", parentId)
                            }
                            reqBuilder.post(form.build()).build()
                        }
                        8 -> {
                            val multipart = MultipartBody.Builder()
                                .setType(MultipartBody.FORM)
                                .addFormDataPart("name", folderName)
                            if (!parentId.isNullOrBlank()) {
                                multipart.addFormDataPart("parent_id", parentId)
                                multipart.addFormDataPart("folder_id", parentId)
                            }
                            reqBuilder.post(multipart.build()).build()
                        }
                        else -> {
                            val payloadJson = JSONObject().apply {
                                put("name", folderName)
                                if (!parentId.isNullOrBlank()) {
                                    val parentVal: Any = numericParent ?: parentId
                                    when (mode) {
                                        0, 17 -> put("folder_id", parentVal)
                                        1, 11, 13 -> put("parentId", parentVal)
                                        2, 12, 14 -> put("parent_id", parentVal)
                                        3 -> put("parent_id", parentId)
                                        4 -> put("parent_id", parentHash)
                                        5, 16 -> put("parentId", parentHash)
                                        6 -> { /* parent_id passed in query string */ }
                                        9 -> put("parent_folder_id", parentVal)
                                        10, 15 -> {
                                            put("parentId", parentVal)
                                            put("workspaceId", 0)
                                        }
                                    }
                                }
                            }.toString()
                            reqBuilder
                                .post(payloadJson.toRequestBody("application/json; charset=UTF-8".toMediaType()))
                                .build()
                        }
                    }
                }.use { resp ->
                    resp.code to resp.body?.string().orEmpty()
                }
            } catch (e: Exception) {
                if (host != baseUrl) {
                    0 to (e.message ?: "host unreachable")
                } else {
                    throw e
                }
            }
        }

        // Fast path: if we already learned this server requires create-at-root + move, run it directly!
        if (!parentId.isNullOrBlank() && createFolderNeedsMove && preferredCreateFolderMode >= 0 && preferredMoveFolderMode >= 0) {
            val fastHost = hostForMode(preferredCreateFolderMode)
            val (code, bodyStr) = postCreateFolder(preferredCreateFolderMode)
            if (code in 200..299) {
                val info = extractCreatedFolderInfo(bodyStr)
                if (info != null) {
                    if (isCreatedFolderVerifiedUnderParent(token, info, parentId, fastHost) ||
                        moveFolderIntoParentAndVerify(token, info.id, folderName, parentId)
                    ) {
                        recordCreatedFolderInCaches(cacheKey, info.id, folderName, parentId, info.hash)
                        return info.id
                    }
                    deleteMisplacedFolderOnFileJump(token, info.id, fastHost)
                }
            }
            // If fast path failed (e.g. duplicate name already exists under parentId), check existing first
            val existing = findExistingFolderFresh(token, folderName, parentId)
            if (!existing.isNullOrBlank()) return existing
        }

        val candidateModes = if (!parentId.isNullOrBlank()) {
            buildList {
                if (isFileJumpCloud) {
                    // Prioritize drive.filejump.com (BeDrive API) first on FileJump Cloud!
                    add(11); add(15); add(12)
                    if (parentHash.isNotBlank()) add(16)
                    add(17)
                    add(13); add(14)
                    // Then try baseUrl (filejump.com) core modes
                    add(0); add(1); add(2)
                    if (parentHash.isNotBlank()) {
                        add(4); add(5)
                    }
                } else {
                    add(0); add(1); add(2); add(3)
                    if (parentHash.isNotBlank()) {
                        add(4); add(5)
                    }
                    add(6); add(7); add(8); add(9); add(10)
                }
            }
        } else {
            listOf(0, 8)
        }
        val orderedModes = buildList {
            if (preferredCreateFolderMode in candidateModes) add(preferredCreateFolderMode)
            candidateModes.forEach { if (it !in this) add(it) }
        }

        var firstErrorCode = 0
        var firstErrorBody = ""
        var checkedExistingAfterFailure = false
        var unverifiedRootFolderId: String? = null
        var unverifiedRootCreateMode = -1
        var unverifiedRootHost = baseUrl
        val probeTrace = mutableListOf<String>()

        for ((attemptIndex, mode) in orderedModes.withIndex()) {
            val modeHost = hostForMode(mode)
            val (httpCode, bodyStr) = postCreateFolder(mode)
            if (httpCode in 200..299 && bodyStr.trim().startsWith("{")) {
                val info = extractCreatedFolderInfo(bodyStr)
                if (parentId.isNullOrBlank()) {
                    // Creating root folder (/SageSaveSync)
                    val rootCreatedId = info?.id ?: findExistingFolderFresh(token, folderName, null)
                    if (!rootCreatedId.isNullOrBlank()) {
                        recordCreatedFolderInCaches(cacheKey, rootCreatedId, folderName, null, info?.hash.orEmpty())
                        return rootCreatedId
                    }
                } else {
                    // Creating a nested subfolder — MUST verify actual parent == parentId!
                    if (info != null) {
                        if (isCreatedFolderVerifiedUnderParent(token, info, parentId, modeHost)) {
                            preferredCreateFolderMode = mode
                            if (modeHost != baseUrl) effectiveFolderBaseUrl = modeHost
                            createFolderNeedsMove = false
                            recordCreatedFolderInCaches(cacheKey, info.id, folderName, parentId, info.hash)
                            return info.id
                        }
                        // Server returned HTTP 2xx but dropped the folder into Root (ignored parent parameter)!
                        probeTrace.add("m$mode=$httpCode(p=${info.parentId})")
                        Log.w(
                            TAG,
                            "FileJump POST /folders mode=$mode ($modeHost) created '$folderName' (#${info.id}) with parent=${info.parentId} instead of $parentId"
                        )
                        val hasMoreModes = attemptIndex < orderedModes.lastIndex
                        if (hasMoreModes) {
                            val deleted = deleteMisplacedFolderOnFileJump(token, info.id, modeHost)
                            if (!deleted) {
                                // Couldn't delete root probe -> try moving it into parentId right now!
                                if (moveFolderIntoParentAndVerify(token, info.id, folderName, parentId, probeTrace)) {
                                    preferredCreateFolderMode = mode
                                    if (modeHost != baseUrl) effectiveFolderBaseUrl = modeHost
                                    createFolderNeedsMove = true
                                    recordCreatedFolderInCaches(cacheKey, info.id, folderName, parentId, info.hash)
                                    return info.id
                                }
                                unverifiedRootFolderId = info.id
                                unverifiedRootCreateMode = mode
                                unverifiedRootHost = modeHost
                            } else {
                                if (unverifiedRootCreateMode < 0) {
                                    unverifiedRootCreateMode = mode
                                    unverifiedRootHost = modeHost
                                }
                            }
                            continue
                        } else {
                            unverifiedRootFolderId = info.id
                            unverifiedRootCreateMode = mode
                            unverifiedRootHost = modeHost
                            break
                        }
                    } else {
                        // 2xx without recognizable ID -> check strictly inside parentId
                        probeTrace.add("m$mode=$httpCode(noId)")
                        val resolvedInParent = findExistingFolderFresh(token, folderName, parentId)
                        if (!resolvedInParent.isNullOrBlank()) {
                            preferredCreateFolderMode = mode
                            if (modeHost != baseUrl) effectiveFolderBaseUrl = modeHost
                            createFolderNeedsMove = false
                            recordCreatedFolderInCaches(cacheKey, resolvedInParent, folderName, parentId)
                            return resolvedInParent
                        }
                    }
                }
            } else {
                val shortMsg = if (httpCode == 422 || httpCode == 400) extractShortApiMessage(bodyStr) else ""
                probeTrace.add(if (shortMsg.isNotBlank()) "m$mode=$httpCode($shortMsg)" else "m$mode=$httpCode")
            }

            if ((httpCode == 401 || httpCode == 403) && modeHost == baseUrl) {
                throw IllegalStateException("FileJump authentication failed (HTTP $httpCode). Please verify your API token in Settings.")
            }

            if (firstErrorCode == 0 && modeHost == baseUrl) {
                firstErrorCode = httpCode
                firstErrorBody = bodyStr
            }

            if (!checkedExistingAfterFailure && modeHost == baseUrl) {
                checkedExistingAfterFailure = true
                val existingId = findExistingFolderFresh(token, folderName, parentId)
                if (!existingId.isNullOrBlank()) {
                    return existingId
                }
            }

            // Continue probing remaining modes on 400/404/405/409/422/500 or sibling-host failures
            if (modeHost == baseUrl &&
                httpCode !in listOf(200, 201, 400, 404, 405, 409, 422, 500)
            ) {
                break
            }
        }

        // 3. If no direct POST /folders mode placed the subfolder under parentId, relocate via move/PUT!
        val moveTrace = mutableListOf<String>()
        if (!parentId.isNullOrBlank()) {
            var candidateIdToMove = unverifiedRootFolderId
            var candidateCreateMode = unverifiedRootCreateMode
            var candidateHost = unverifiedRootHost
            if (candidateIdToMove.isNullOrBlank() && candidateCreateMode >= 0) {
                // Re-create using the mode that succeeded at root so we can move it cleanly into parentId
                val (code, bodyStr) = postCreateFolder(candidateCreateMode)
                if (code in 200..299 && bodyStr.trim().startsWith("{")) {
                    val info = extractCreatedFolderInfo(bodyStr)
                    if (info != null) {
                        if (isCreatedFolderVerifiedUnderParent(token, info, parentId, candidateHost)) {
                            preferredCreateFolderMode = candidateCreateMode
                            if (candidateHost != baseUrl) effectiveFolderBaseUrl = candidateHost
                            createFolderNeedsMove = false
                            recordCreatedFolderInCaches(cacheKey, info.id, folderName, parentId, info.hash)
                            return info.id
                        }
                        candidateIdToMove = info.id
                    }
                }
            }

            if (!candidateIdToMove.isNullOrBlank()) {
                if (moveFolderIntoParentAndVerify(token, candidateIdToMove, folderName, parentId, moveTrace)) {
                    preferredCreateFolderMode = if (candidateCreateMode >= 0) candidateCreateMode else 0
                    createFolderNeedsMove = true
                    recordCreatedFolderInCaches(cacheKey, candidateIdToMove, folderName, parentId)
                    return candidateIdToMove
                }
                // Move failed -> clean up stray root folder so FileJump root stays clean!
                deleteMisplacedFolderOnFileJump(token, candidateIdToMove, candidateHost)
            }

            // 4. Final BeDrive fallback: auto-create the nested folder via POST /uploads with relativePath!
            val uploadTrace = mutableListOf<String>()
            val createdViaRelativePath = createFolderViaRelativePathUpload(token, folderName, parentId, uploadTrace)
            if (!createdViaRelativePath.isNullOrBlank()) {
                recordCreatedFolderInCaches(cacheKey, createdViaRelativePath, folderName, parentId)
                return createdViaRelativePath
            }

            if (!candidateIdToMove.isNullOrBlank() || unverifiedRootCreateMode >= 0) {
                val traceSummary = (probeTrace.take(6) + moveTrace.take(6) + uploadTrace.take(4)).joinToString(",")
                throw IllegalStateException(
                    "FileJump created folder '$folderName' at root instead of parent #$parentId and rejected moving it into /SageSaveSync. [h=${parentHash.take(8).ifBlank { "none" }}; $traceSummary]"
                )
            }
        }

        // Final strict fresh lookup inside parentId in case an after-save 500 still created it inside parentId
        val finalExistingId = findExistingFolderFresh(token, folderName, parentId)
        if (!finalExistingId.isNullOrBlank()) {
            return finalExistingId
        }

        val traceSuffix = if (probeTrace.isNotEmpty()) " [${probeTrace.take(10).joinToString(",")}]" else ""
        throw IllegalStateException("FileJump POST /folders ('$folderName') HTTP $firstErrorCode: ${firstErrorBody.take(160)}$traceSuffix")
    }

    private fun extractIdFromJsonObject(obj: JSONObject?): String? {
        if (obj == null) return null
        val keys = listOf("id", "file_id", "folder_id", "entry_id", "uuid")
        for (k in keys) {
            val v = obj.opt(k)?.takeIf { it != JSONObject.NULL }?.toString()?.trim()
            if (!v.isNullOrBlank() && v != "null" && v != "0") return v
        }
        return null
    }

    private fun extractFolderIdFromCreateJson(jsonStr: String): String? {
        return extractCreatedFolderInfo(jsonStr)?.id
    }

    private fun extractFileIdFromUploadJson(jsonStr: String): String? {
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data")
            val candidates = listOfNotNull(
                dataObj?.optJSONObject("file"),
                dataObj?.optJSONObject("fileEntry"),
                dataObj?.optJSONObject("entry"),
                dataObj,
                obj.optJSONObject("file"),
                obj.optJSONObject("fileEntry"),
                obj.optJSONObject("entry"),
                obj.optJSONArray("data")?.optJSONObject(0),
                obj.optJSONArray("files")?.optJSONObject(0),
                obj
            )
            candidates.firstNotNullOfOrNull { extractIdFromJsonObject(it) }
        } catch (_: Exception) {
            null
        }
    }

    private fun extractFileNameFromUploadJson(jsonStr: String): String? {
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data")
            val candidates = listOfNotNull(
                dataObj?.optJSONObject("file"),
                dataObj?.optJSONObject("fileEntry"),
                dataObj,
                obj.optJSONObject("file"),
                obj.optJSONObject("fileEntry"),
                obj.optJSONArray("data")?.optJSONObject(0),
                obj.optJSONArray("files")?.optJSONObject(0),
                obj
            )
            for (c in candidates) {
                val n = c.optString("name", "").ifBlank { c.optString("file_name", "") }.trim()
                if (n.isNotBlank()) return n
            }
            null
        } catch (_: Exception) {
            null
        }
    }

    private fun extractDownloadUrlFromJson(jsonStr: String): String? {
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data") ?: obj.optJSONObject("fileEntry") ?: obj
            val url = dataObj.optString("download_url").ifBlank {
                dataObj.optString("url")
            }
            url.takeIf { it.startsWith("http") }
        } catch (_: Exception) {
            null
        }
    }

    private fun serializeManifestJson(state: FileJumpManifestState): String {
        val root = JSONObject()
        val pairsArr = JSONArray()
        state.pairs.forEach { p ->
            pairsArr.put(
                JSONObject().apply {
                    put("id", p.id)
                    put("name", p.name)
                    put("localUri", p.localUri)
                    put("targetType", p.targetType)
                    put("conflictPolicy", p.conflictPolicy)
                    put("syncDirection", p.syncDirection)
                    put("autoSync", p.autoSync)
                    put("includeSubfolders", p.includeSubfolders)
                    put("fileCount", p.fileCount)
                    put("totalBytes", p.totalBytes)
                    put("lastSyncStatus", p.lastSyncStatus)
                    put("lastSyncedDeviceName", p.lastSyncedDeviceName)
                    put("updatedEpochMs", p.updatedEpochMs)
                    put("archiveFileName", p.archiveFileName)
                    put("archiveFileJumpId", p.archiveFileJumpId)
                    put("archiveVersion", p.archiveVersion)
                    put("archiveFingerprint", p.archiveFingerprint)
                    put("archiveZipSizeBytes", p.archiveZipSizeBytes)
                    put("archiveUpdatedEpochMs", p.archiveUpdatedEpochMs)
                }
            )
        }
        root.put("pairs", pairsArr)

        val filesArr = JSONArray()
        state.files.forEach { f ->
            filesArr.put(
                JSONObject().apply {
                    put("id", f.id)
                    put("pairId", f.pairId)
                    put("relativePath", f.relativePath)
                    put("fileName", f.fileName)
                    put("mimeType", f.mimeType)
                    put("sizeBytes", f.sizeBytes)
                    put("lastModifiedEpochMs", f.lastModifiedEpochMs)
                    put("sha256Hash", f.sha256Hash)
                    put("sourceDeviceId", f.sourceDeviceId)
                    put("sourceDeviceName", f.sourceDeviceName)
                    put("contentPreview", f.contentPreview)
                    put("fileJumpId", f.fileJumpId)
                    put("version", f.version)
                }
            )
        }
        root.put("files", filesArr)

        val devicesArr = JSONArray()
        state.devices.forEach { d ->
            devicesArr.put(
                JSONObject().apply {
                    put("id", d.id)
                    put("deviceName", d.deviceName)
                    put("deviceModel", d.deviceModel)
                    put("transportMode", d.transportMode)
                    put("ipAddress", d.ipAddress)
                    put("online", d.online)
                    put("syncedFilesCount", d.syncedFilesCount)
                    put("updatedEpochMs", d.updatedEpochMs)
                }
            )
        }
        root.put("devices", devicesArr)
        return root.toString()
    }

    private fun parseManifestJson(jsonStr: String): FileJumpManifestState {
        return try {
            val root = JSONObject(jsonStr)
            val pairs = mutableListOf<SyncPair>()
            val pairsArr = root.optJSONArray("pairs") ?: JSONArray()
            for (i in 0 until pairsArr.length()) {
                val obj = pairsArr.optJSONObject(i) ?: continue
                pairs.add(
                    SyncPair(
                        id = obj.optString("id"),
                        name = obj.optString("name"),
                        localUri = obj.optString("localUri"),
                        targetType = obj.optString("targetType", "HYBRID"),
                        conflictPolicy = obj.optString("conflictPolicy", "KEEP_MOST_RECENT"),
                        syncDirection = obj.optString("syncDirection", "TWO_WAY"),
                        autoSync = obj.optBoolean("autoSync", false),
                        includeSubfolders = obj.optBoolean("includeSubfolders", true),
                        fileCount = obj.optLong("fileCount", 0L),
                        totalBytes = obj.optLong("totalBytes", 0L),
                        lastSyncStatus = obj.optString("lastSyncStatus", "IDLE"),
                        lastSyncedDeviceName = obj.optString("lastSyncedDeviceName", ""),
                        updatedEpochMs = obj.optLong("updatedEpochMs", System.currentTimeMillis()),
                        archiveFileName = obj.optString("archiveFileName", ""),
                        archiveFileJumpId = obj.optString("archiveFileJumpId", ""),
                        archiveVersion = obj.optLong("archiveVersion", 0L),
                        archiveFingerprint = obj.optString("archiveFingerprint", ""),
                        archiveZipSizeBytes = obj.optLong("archiveZipSizeBytes", 0L),
                        archiveUpdatedEpochMs = obj.optLong("archiveUpdatedEpochMs", 0L)
                    )
                )
            }

            val files = mutableListOf<CloudSyncFile>()
            val filesArr = root.optJSONArray("files") ?: JSONArray()
            for (i in 0 until filesArr.length()) {
                val obj = filesArr.optJSONObject(i) ?: continue
                files.add(
                    CloudSyncFile(
                        id = obj.optString("id"),
                        pairId = obj.optString("pairId"),
                        relativePath = obj.optString("relativePath"),
                        fileName = obj.optString("fileName"),
                        mimeType = obj.optString("mimeType", "application/octet-stream"),
                        sizeBytes = obj.optLong("sizeBytes", 0L),
                        lastModifiedEpochMs = obj.optLong("lastModifiedEpochMs", 0L),
                        sha256Hash = obj.optString("sha256Hash"),
                        sourceDeviceId = obj.optString("sourceDeviceId"),
                        sourceDeviceName = obj.optString("sourceDeviceName"),
                        contentPreview = obj.optString("contentPreview"),
                        fileJumpId = obj.optString("fileJumpId"),
                        version = obj.optLong("version", 1L)
                    )
                )
            }

            val devices = mutableListOf<SyncDevice>()
            val devicesArr = root.optJSONArray("devices") ?: JSONArray()
            for (i in 0 until devicesArr.length()) {
                val obj = devicesArr.optJSONObject(i) ?: continue
                devices.add(
                    SyncDevice(
                        id = obj.optString("id"),
                        deviceName = obj.optString("deviceName"),
                        deviceModel = obj.optString("deviceModel"),
                        transportMode = obj.optString("transportMode", "FILEJUMP_AND_P2P"),
                        ipAddress = obj.optString("ipAddress"),
                        online = obj.optBoolean("online", true),
                        syncedFilesCount = obj.optLong("syncedFilesCount", 0L),
                        updatedEpochMs = obj.optLong("updatedEpochMs", System.currentTimeMillis())
                    )
                )
            }

            FileJumpManifestState(pairs = pairs, files = files, devices = devices)
        } catch (_: Exception) {
            FileJumpManifestState()
        }
    }

    private fun maskToken(token: String): String {
        val clean = token.trim()
        if (clean.isBlank()) return "Not Set"
        if (clean.length <= 10) return "••••••••"
        return "${clean.take(5)}••••••${clean.takeLast(4)}"
    }

    companion object {
        private const val TAG = "FileJumpClient"
        const val BASE_URL = "https://filejump.com/api/v1"
        const val ROOT_FOLDER_NAME = "SageSaveSync"
        private const val MANIFEST_FILE_NAME = ".sagesavesync_manifest.json"
        private const val MAX_PAGINATION_PAGES = 50
        private const val PREFS_NAME = "sagesavesync_filejump_prefs"
        private const val KEY_API_TOKEN = "filejump_api_token"
        private const val KEY_ROOT_FOLDER_ID = "filejump_root_folder_id"
        private const val KEY_MANIFEST_FILE_ID = "filejump_manifest_file_id"
        private const val KEY_CACHED_MANIFEST_JSON = "filejump_cached_manifest_json"
    }
}
