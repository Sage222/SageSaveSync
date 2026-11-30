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
    val mimeType: String
)

private data class PaginatedFetchResult(
    val entries: List<RemoteFileJumpEntry>,
    val succeeded: Boolean,
    val httpCode: Int = 0,
    val errorSummary: String = ""
)

class FileJumpClient(
    context: Context,
    private val baseUrl: String = BASE_URL
) {

    private val appContext = context.applicationContext
    private val prefs = appContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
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

    // Cache of "parentId" -> List of child folders & files in that FileJump folder
    private val folderChildrenCache = ConcurrentHashMap<String, MutableList<RemoteFileJumpEntry>>()

    // Tracks whether the server rejected per_page=100 so we avoid repeating 422s
    @Volatile
    private var serverRejectsPerPageParam: Boolean = false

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
            val relRoot = fileEngine.extractRelativeStoragePath(
                if (p.localUri.isNotBlank()) p.localUri else p.name
            )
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
            .map { (_, list) -> list.maxByOrNull { it.updatedEpochMs } ?: list.first() }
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
                val newManifestId = executeWithRetry {
                    val multipartBuilder = MultipartBody.Builder()
                        .setType(MultipartBody.FORM)
                        .addFormDataPart(
                            "file",
                            MANIFEST_FILE_NAME,
                            jsonBytes.toRequestBody("application/json".toMediaType())
                        )

                    if (rootId.isNotBlank() && rootId != "root") {
                        multipartBuilder.addFormDataPart("folder_id", rootId)
                    }

                    Request.Builder()
                        .url("$baseUrl/files")
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .post(multipartBuilder.build())
                        .build()
                }.use { resp ->
                    val bodyStr = resp.body?.string().orEmpty()
                    if (!resp.isSuccessful) {
                        return@withContext Result.failure(
                            IllegalStateException("FileJump manifest push HTTP ${resp.code}: ${bodyStr.take(140)}")
                        )
                    }
                    uploadedManifestName = extractFileNameFromUploadJson(bodyStr).orEmpty()
                    extractFileIdFromUploadJson(bodyStr)
                }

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
     * Pulls `/SageSaveSync/.sagesavesync_manifest.json` AND directly crawls the live folder & file
     * tree inside `SageSaveSync/` on FileJump across all paginated pages (`page=1..last_page`).
     *
     * CRITICAL: Always re-verifies `/SageSaveSync` root folder ID against live FileJump `/folders`
     * so deleting/recreating `/SageSaveSync` on FileJump never leaves a stale cached folder ID,
     * and `crawledManifest.files` is the authoritative live set of remote items.
     */
    suspend fun pullManifestFromFileJump(): Result<FileJumpManifestState> = manifestMutex.withLock {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withLock Result.success(_manifestState.value)
        }

        withContext(Dispatchers.IO) {
            try {
                // Start each sync with fresh caches so live FileJump state is queried accurately
                clearFolderCaches()
                resetCancellation()

                // Always resolve live /SageSaveSync folder ID so a deleted/recreated folder is never stale
                val rootId = findOrCreateFolder(token, ROOT_FOLDER_NAME, null).also { id ->
                    prefs.edit().putString(KEY_ROOT_FOLDER_ID, id).apply()
                    _status.value = _status.value.copy(rootFolderId = id)
                }

                // 1. Try pulling .sagesavesync_manifest.json if it exists on FileJump (used for metadata hints)
                var remoteManifest = FileJumpManifestState()
                val manifestFileId = findFileByNameInFolder(token, rootId, MANIFEST_FILE_NAME)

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

                // Combine known metadata hints from local cache + remote manifest
                val knownMetadataHints = mergeManifests(
                    local = _manifestState.value,
                    remote = remoteManifest
                )

                // 2. Directly crawl the live FileJump folder and file tree inside /SageSaveSync!
                val crawledManifest = crawlLiveSageSaveSyncTree(token, rootId, knownMetadataHints)

                // 3. Keep all known SyncPairs (including newly added local folders not yet uploaded),
                //    but use `crawledManifest.files` as the authoritative remote file list so any
                //    unuploaded or missing files/subfolders on FileJump are never skipped!
                val mergedPairs = (knownMetadataHints.pairs + crawledManifest.pairs)
                    .groupBy { it.id }
                    .map { (_, list) ->
                        val newest = list.maxByOrNull { it.updatedEpochMs } ?: list.first()
                        val maxFiles = list.maxOf { it.fileCount }
                        val maxBytes = list.maxOf { it.totalBytes }
                        newest.copy(fileCount = maxFiles, totalBytes = maxBytes)
                    }
                    .sortedByDescending { it.updatedEpochMs }

                val mergedDevices = (knownMetadataHints.devices + crawledManifest.devices)
                    .groupBy { it.id }
                    .map { (_, list) -> list.maxByOrNull { it.updatedEpochMs } ?: list.first() }
                    .sortedByDescending { it.updatedEpochMs }

                val finalMerged = normalizeManifestState(
                    FileJumpManifestState(
                        pairs = mergedPairs,
                        files = crawledManifest.files,
                        devices = mergedDevices
                    )
                )
                saveCachedManifest(finalMerged)

                _status.value = _status.value.copy(
                    hasToken = true,
                    isConnected = true,
                    rootFolderId = rootId,
                    statusText = "Connected • /SageSaveSync (${finalMerged.pairs.size} folder(s), ${finalMerged.files.size} remote item(s))"
                )
                Result.success(finalMerged)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to pull/crawl from FileJump: ${e.message}")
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
        return if (includePerPage) {
            "$baseQueryUrl${sep}per_page=100&page=$page"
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
     * Queries FileJump's official REST API v1 endpoints (`GET /folders?parent_id=...` and
     * `GET /files?folder_id=...`) across all pages to list child folders and files inside `parentId`.
     * Only falls back to BeDrive endpoints if the official v1 endpoints both returned non-2xx.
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

        // 1. Official FileJump REST API v1 endpoints (2 requests total per folder!)
        val foldersRes = fetchPaginatedEntries(
            token = token,
            baseQueryUrl = "$baseUrl/folders?parent_id=$parentId",
            expectedParentId = parentId,
            defaultIsFolder = true,
            supportsPagination = true
        )
        for (item in foldersRes.entries) {
            entriesById["${if (item.isFolder) "D" else "F"}_${item.id}"] = item
        }

        val filesRes = fetchPaginatedEntries(
            token = token,
            baseQueryUrl = "$baseUrl/files?folder_id=$parentId",
            expectedParentId = parentId,
            defaultIsFolder = false,
            supportsPagination = true
        )
        for (item in filesRes.entries) {
            entriesById["${if (item.isFolder) "D" else "F"}_${item.id}"] = item
        }

        var anySucceeded = foldersRes.succeeded || filesRes.succeeded

        // 2. Fallback endpoints ONLY if BOTH primary endpoints failed (non-2xx) — never spam fallbacks on empty folders!
        if (!anySucceeded) {
            val fallbackEndpoints = listOf(
                Triple("$baseUrl/file-entries?parentIds=$parentId", false, true),
                Triple("$baseUrl/folders/$parentId", false, false)
            )
            for ((url, defaultIsFolder, paginated) in fallbackEndpoints) {
                val res = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = url,
                    expectedParentId = parentId,
                    defaultIsFolder = defaultIsFolder,
                    supportsPagination = paginated
                )
                if (res.succeeded) {
                    anySucceeded = true
                    for (item in res.entries) {
                        entriesById["${if (item.isFolder) "D" else "F"}_${item.id}"] = item
                    }
                    break
                }
            }
        }

        if (!anySucceeded) {
            val errCode = filesRes.httpCode.takeIf { it > 0 } ?: foldersRes.httpCode
            val errMsg = filesRes.errorSummary.ifBlank { foldersRes.errorSummary }
            throw IllegalStateException("FileJump failed listing folder #$parentId (HTTP $errCode): $errMsg")
        }

        val deduplicated = deduplicateNumberedFilesInFolder(token, entriesById.values.toList())
        folderChildrenCache[parentId] = deduplicated.toMutableList()
        for (entry in deduplicated) {
            if (entry.isFolder) {
                folderIdCache["$parentId/${entry.name.lowercase()}"] = entry.id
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

                    val name = item.optString("name", "")
                        .ifBlank { item.optString("file_name", "") }
                        .trim()
                    if (name.isBlank()) continue

                    val hasParentField = item.has("parent_id") || item.has("parentId") ||
                        item.has("folder_id") || item.has("folderId")
                    val itemParent = listOf("parent_id", "parentId", "folder_id", "folderId")
                        .firstNotNullOfOrNull { key ->
                            if (!item.has(key)) {
                                null
                            } else {
                                item.opt(key)
                                    ?.takeIf { it != JSONObject.NULL }
                                    ?.toString()
                                    ?.trim()
                                    ?.takeIf { it.isNotBlank() && it != "null" && it != "0" }
                            }
                        }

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

                    results.add(
                        RemoteFileJumpEntry(
                            id = id,
                            name = name,
                            isFolder = isFolder,
                            parentId = itemParent ?: expectedParentId.takeIf { it.isNotBlank() },
                            sizeBytes = sizeBytes,
                            updatedEpochMs = updatedEpochMs,
                            mimeType = mimeStr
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

            fun executeUploadPost(includeParentIdFallback: Boolean): Pair<Int, String> {
                return executeWithRetry {
                    onProgressBytes?.invoke(0L)
                    val fileRequestBody = createStreamingRequestBody(
                        mediaType = mediaType,
                        localUriOrPath = localUriOrPath,
                        exactContentLength = exactContentLength,
                        fallbackBytes = rawBytes,
                        onProgressBytes = onProgressBytes
                    )
                    val multipartBuilder = MultipartBody.Builder()
                        .setType(MultipartBody.FORM)
                        .addFormDataPart("file", safeFileName, fileRequestBody)

                    if (targetFolderId.isNotBlank() && targetFolderId != "root") {
                        multipartBuilder.addFormDataPart("folder_id", targetFolderId)
                        if (includeParentIdFallback) {
                            multipartBuilder.addFormDataPart("parent_id", targetFolderId)
                        }
                    }

                    Request.Builder()
                        .url("$baseUrl/files")
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .post(multipartBuilder.build())
                        .build()
                }.use { resp ->
                    resp.code to resp.body?.string().orEmpty()
                }
            }

            var (httpCode, bodyStr) = executeUploadPost(includeParentIdFallback = false)
            if (httpCode == 422 && targetFolderId.isNotBlank() && targetFolderId != "root" &&
                bodyStr.contains("parent", ignoreCase = true)
            ) {
                val retryRes = executeUploadPost(includeParentIdFallback = true)
                httpCode = retryRes.first
                bodyStr = retryRes.second
            }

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

    private fun findOrCreateFolder(token: String, folderName: String, parentId: String?): String {
        val cacheKey = "${parentId ?: "root"}/${folderName.lowercase()}"
        folderIdCache[cacheKey]?.let { return it }

        // Check in-memory folderChildrenCache if parentId was already listed during this sync
        val parentAlreadyCached = !parentId.isNullOrBlank() && folderChildrenCache.containsKey(parentId)
        if (parentAlreadyCached) {
            val cachedFolder = folderChildrenCache[parentId]?.let { list ->
                synchronized(list) {
                    list.firstOrNull { it.isFolder && it.name.equals(folderName, ignoreCase = true) }
                }
            }
            if (cachedFolder != null) {
                folderIdCache[cacheKey] = cachedFolder.id
                return cachedFolder.id
            }
        } else {
            // Query paginated /folders endpoint across all pages
            val baseListUrl = if (!parentId.isNullOrBlank()) {
                "$baseUrl/folders?parent_id=$parentId"
            } else {
                "$baseUrl/folders"
            }

            val existingFoldersRes = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = baseListUrl,
                expectedParentId = parentId.orEmpty(),
                defaultIsFolder = true,
                supportsPagination = true
            )
            if (!existingFoldersRes.succeeded && existingFoldersRes.httpCode > 0) {
                throw IllegalStateException(
                    "FileJump GET /folders failed (HTTP ${existingFoldersRes.httpCode}): ${existingFoldersRes.errorSummary}"
                )
            }

            // Prefer exact root-level match (parentId == null) when searching root folders
            val sortedExisting = if (parentId.isNullOrBlank()) {
                existingFoldersRes.entries.sortedBy { if (it.parentId == null) 0 else 1 }
            } else {
                existingFoldersRes.entries
            }

            for (f in sortedExisting) {
                if (f.isFolder) {
                    val fKey = "${f.parentId ?: parentId ?: "root"}/${f.name.lowercase()}"
                    folderIdCache[fKey] = f.id
                    if (f.name.equals(folderName, ignoreCase = true)) {
                        if (parentId == null) {
                            if (f.parentId == null) {
                                folderIdCache[cacheKey] = f.id
                                return f.id
                            }
                        } else if (f.parentId == null || f.parentId == parentId) {
                            folderIdCache[cacheKey] = f.id
                            return f.id
                        }
                    }
                }
            }
        }

        // Create folder using clean official FileJump v1 JSON payload: {"name": ..., "parent_id": ...}
        fun postCreateFolder(includeFallbackKeys: Boolean): Pair<Int, String> {
            val payloadJson = JSONObject().apply {
                put("name", folderName)
                if (!parentId.isNullOrBlank()) {
                    val numericParent = parentId.toLongOrNull()
                    if (numericParent != null) {
                        put("parent_id", numericParent)
                        if (includeFallbackKeys) {
                            put("parentId", numericParent)
                            put("folder_id", numericParent)
                        }
                    } else {
                        put("parent_id", parentId)
                        if (includeFallbackKeys) {
                            put("parentId", parentId)
                            put("folder_id", parentId)
                        }
                    }
                }
            }.toString()

            return executeWithRetry {
                Request.Builder()
                    .url("$baseUrl/folders")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .post(payloadJson.toRequestBody("application/json; charset=UTF-8".toMediaType()))
                    .build()
            }.use { resp ->
                resp.code to resp.body?.string().orEmpty()
            }
        }

        var (httpCode, bodyStr) = postCreateFolder(includeFallbackKeys = false)
        if (httpCode !in 200..299 && !parentId.isNullOrBlank() && (httpCode == 400 || httpCode == 422)) {
            // Re-check if folder already existed before trying fallback field names
            folderChildrenCache.remove(parentId)
            val refreshed = try {
                listChildrenOfFolder(token, parentId, useCache = false)
            } catch (_: Exception) {
                emptyList()
            }
            val matched = refreshed.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true)
            }
            if (matched != null) {
                folderIdCache[cacheKey] = matched.id
                return matched.id
            }
            val fallbackRes = postCreateFolder(includeFallbackKeys = true)
            httpCode = fallbackRes.first
            bodyStr = fallbackRes.second
        }

        if (httpCode in 200..299) {
            val createdId = extractFolderIdFromCreateJson(bodyStr)
            if (!createdId.isNullOrBlank()) {
                folderIdCache[cacheKey] = createdId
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
                                mimeType = WifiDirectAndFileEngine.FOLDER_MIME_TYPE
                            )
                        )
                    }
                }
                return createdId
            }
        }

        // If folder already existed on FileJump or response format differed, re-fetch fresh folder listing
        if (!parentId.isNullOrBlank()) {
            folderChildrenCache.remove(parentId)
            val refreshed = listChildrenOfFolder(token, parentId, useCache = false)
            val matched = refreshed.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true)
            }
            if (matched != null) {
                folderIdCache[cacheKey] = matched.id
                return matched.id
            }
        } else {
            val refreshedRoots = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = "$baseUrl/folders",
                expectedParentId = "",
                defaultIsFolder = true,
                supportsPagination = true
            ).entries
            val matchedRoot = refreshedRoots.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true) && it.parentId == null
            } ?: refreshedRoots.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true)
            }
            if (matchedRoot != null) {
                folderIdCache[cacheKey] = matchedRoot.id
                return matchedRoot.id
            }
        }
        throw IllegalStateException("FileJump POST /folders ('$folderName') HTTP $httpCode: ${bodyStr.take(160)}")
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
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data")
            val candidates = listOfNotNull(
                dataObj?.optJSONObject("folder"),
                dataObj?.optJSONObject("fileEntry"),
                dataObj,
                obj.optJSONObject("folder"),
                obj.optJSONObject("fileEntry"),
                obj.optJSONArray("data")?.optJSONObject(0),
                obj
            )
            candidates.firstNotNullOfOrNull { extractIdFromJsonObject(it) }
        } catch (_: Exception) {
            null
        }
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
                        updatedEpochMs = obj.optLong("updatedEpochMs", System.currentTimeMillis())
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
