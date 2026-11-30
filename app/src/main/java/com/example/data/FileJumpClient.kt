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
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okio.BufferedSink
import org.json.JSONArray
import org.json.JSONObject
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

class FileJumpClient(context: Context) {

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

    // Cache of "parentId/folderName" -> FileJump folder ID
    private val folderIdCache = ConcurrentHashMap<String, String>()

    // Cache of "parentId" -> List of child folders & files in that FileJump folder
    private val folderChildrenCache = ConcurrentHashMap<String, MutableList<RemoteFileJumpEntry>>()

    private val _status = MutableStateFlow(buildInitialStatus())
    val status: StateFlow<FileJumpStatus> = _status.asStateFlow()

    private val _manifestState = MutableStateFlow(loadCachedManifest())
    val manifestState: StateFlow<FileJumpManifestState> = _manifestState.asStateFlow()

    @Volatile
    private var activeHttpCall: okhttp3.Call? = null

    fun clearFolderCaches() {
        folderIdCache.clear()
        folderChildrenCache.clear()
    }

    /**
     * Immediately cancels any in-flight OkHttp call (e.g. a large upload or download stream)
     * when the user taps Cancel Sync.
     */
    fun cancelActiveTransferCall() {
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

    /**
     * Executes an HTTP request with automatic retry and backoff on HTTP 429 (Too Many Requests),
     * transient 502/503/504 gateway errors, or transient network IOExceptions.
     */
    private fun executeWithRetry(
        maxRetries: Int = 4,
        requestBuilder: () -> Request
    ): okhttp3.Response {
        var lastException: IOException? = null
        for (attempt in 0..maxRetries) {
            val call = httpClient.newCall(requestBuilder())
            activeHttpCall = call
            try {
                val response = call.execute()
                if (response.code == 429 || response.code == 502 || response.code == 503 || response.code == 504) {
                    if (attempt < maxRetries && !call.isCanceled()) {
                        val retryAfterHeader = response.header("Retry-After")?.trim()?.toLongOrNull()
                        val waitMs = if (retryAfterHeader != null && retryAfterHeader > 0L) {
                            (retryAfterHeader * 1000L).coerceAtMost(30_000L)
                        } else {
                            2500L * (attempt + 1)
                        }
                        response.close()
                        try {
                            Thread.sleep(waitMs)
                        } catch (_: InterruptedException) {
                        }
                        continue
                    }
                }
                return response
            } catch (e: IOException) {
                lastException = e
                if (call.isCanceled()) {
                    throw e
                }
                if (attempt < maxRetries) {
                    try {
                        Thread.sleep(1500L * (attempt + 1))
                    } catch (_: InterruptedException) {
                    }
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
                        multipartBuilder.addFormDataPart("parent_id", rootId)
                    }

                    Request.Builder()
                        .url("$BASE_URL/files")
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .post(multipartBuilder.build())
                        .build()
                }.use { resp ->
                    val bodyStr = resp.body?.string().orEmpty()
                    if (!resp.isSuccessful) {
                        return@withContext Result.failure(
                            IllegalStateException("FileJump manifest push HTTP ${resp.code}")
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
     * CRITICAL: `crawledManifest.files` is the authoritative set of files & subfolders that actually
     * exist on FileJump right now. Ghost entries in `.sagesavesync_manifest.json` that failed to
     * upload previously are NOT unioned back into `files`, ensuring any missing files or subfolders
     * are uploaded on the next sync.
     */
    suspend fun pullManifestFromFileJump(): Result<FileJumpManifestState> = manifestMutex.withLock {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withLock Result.success(_manifestState.value)
        }

        withContext(Dispatchers.IO) {
            try {
                // Start each sync with fresh caches so live FileJump state is queried once per folder
                clearFolderCaches()

                val rootId = _status.value.rootFolderId?.takeIf { it.isNotBlank() }
                    ?: findOrCreateFolder(token, ROOT_FOLDER_NAME, null).also { id ->
                        prefs.edit().putString(KEY_ROOT_FOLDER_ID, id).apply()
                    }

                // 1. Try pulling .sagesavesync_manifest.json if it exists on FileJump (used for metadata hints)
                var remoteManifest = FileJumpManifestState()
                val manifestFileId = findFileByNameInFolder(token, rootId, MANIFEST_FILE_NAME)
                    ?: prefs.getString(KEY_MANIFEST_FILE_ID, null)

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
                    folderIdCache["$folderId/${child.name}"] = child.id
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
     */
    private fun fetchPaginatedEntries(
        token: String,
        baseQueryUrl: String,
        expectedParentId: String,
        defaultIsFolder: Boolean,
        supportsPagination: Boolean = true
    ): List<RemoteFileJumpEntry> {
        val collected = mutableMapOf<String, RemoteFileJumpEntry>()
        var currentPage = 1
        var maxPage = 1

        while (currentPage <= maxPage && currentPage <= MAX_PAGINATION_PAGES) {
            val pageUrl = if (supportsPagination) {
                val sep = if (baseQueryUrl.contains("?")) "&" else "?"
                "$baseQueryUrl${sep}per_page=200&perPage=200&page=$currentPage"
            } else {
                baseQueryUrl
            }

            try {
                executeWithRetry {
                    Request.Builder()
                        .url(pageUrl)
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .get()
                        .build()
                }.use { resp ->
                    if (!resp.isSuccessful) {
                        return collected.values.toList()
                    }
                    val body = resp.body?.string().orEmpty()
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

                    if (!supportsPagination) {
                        break
                    }

                    val reportedLastPage = extractLastPageFromJson(body)
                    if (reportedLastPage > maxPage) {
                        maxPage = reportedLastPage.coerceAtMost(MAX_PAGINATION_PAGES)
                    } else if (reportedLastPage == 1 && hasNextPageUrlInJson(body) && newCountOnPage > 0) {
                        maxPage = (currentPage + 1).coerceAtMost(MAX_PAGINATION_PAGES)
                    } else if (reportedLastPage <= 1 && pageEntries.size >= 15 && newCountOnPage >= 15) {
                        // Laravel default pagination is 15 items per page; probe next page if full page returned
                        maxPage = (currentPage + 1).coerceAtMost(MAX_PAGINATION_PAGES)
                    }

                    if (newCountOnPage == 0) {
                        break
                    }
                }
            } catch (_: Exception) {
                break
            }
            currentPage++
        }

        return collected.values.toList()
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
     * Queries FileJump REST API endpoints across all pages to list all child folders and files
     * inside `parentId`, caching the result per `parentId` to prevent redundant HTTP requests
     * and rate limiting.
     */
    private fun listChildrenOfFolder(
        token: String,
        parentId: String,
        useCache: Boolean = true
    ): List<RemoteFileJumpEntry> {
        if (useCache) {
            folderChildrenCache[parentId]?.let { cached ->
                return cached.toList()
            }
        }

        val entriesById = mutableMapOf<String, RemoteFileJumpEntry>()

        // Primary paginated endpoints for folders, files, and BeDrive file-entries
        val primaryEndpoints = listOf(
            Triple("$BASE_URL/folders?parent_id=$parentId", true, true),
            Triple("$BASE_URL/files?folder_id=$parentId", false, true),
            Triple("$BASE_URL/file-entries?parentIds=$parentId", false, true)
        )

        for ((baseUrl, defaultIsFolder, paginated) in primaryEndpoints) {
            val parsed = fetchPaginatedEntries(
                token = token,
                baseQueryUrl = baseUrl,
                expectedParentId = parentId,
                defaultIsFolder = defaultIsFolder,
                supportsPagination = paginated
            )
            for (item in parsed) {
                entriesById["${if (item.isFolder) "D" else "F"}_${item.id}"] = item
            }
        }

        // Fallback endpoints only if primary endpoints returned no files/folders
        if (entriesById.isEmpty()) {
            val fallbackEndpoints = listOf(
                Triple("$BASE_URL/folders/$parentId", false, false),
                Triple("$BASE_URL/files?parent_id=$parentId", false, true),
                Triple("$BASE_URL/file-entries?parent_id=$parentId", false, true)
            )
            for ((baseUrl, defaultIsFolder, paginated) in fallbackEndpoints) {
                val parsed = fetchPaginatedEntries(
                    token = token,
                    baseQueryUrl = baseUrl,
                    expectedParentId = parentId,
                    defaultIsFolder = defaultIsFolder,
                    supportsPagination = paginated
                )
                for (item in parsed) {
                    entriesById["${if (item.isFolder) "D" else "F"}_${item.id}"] = item
                }
            }
        }

        val deduplicated = deduplicateNumberedFilesInFolder(token, entriesById.values.toList())
        folderChildrenCache[parentId] = deduplicated.toMutableList()
        for (entry in deduplicated) {
            if (entry.isFolder) {
                folderIdCache["$parentId/${entry.name}"] = entry.id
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

                    val itemParent = (
                        item.opt("parent_id")
                            ?: item.opt("parentId")
                            ?: item.opt("folder_id")
                            ?: item.opt("folderId")
                        )?.toString()?.takeIf { it.isNotBlank() && it != "null" && it != "0" }

                    if (expectedParentId.isNotBlank() && itemParent != null && itemParent != expectedParentId) {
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
     * Creates a streaming OkHttp `RequestBody` that reads directly from disk/SAF `InputStream`
     * in 64 KB chunks so files of any size (100 MB, 1.5 GB+) upload with zero heap exhaustion,
     * while reporting live bytes transferred to the progress UI.
     */
    private fun createStreamingRequestBody(
        mediaType: MediaType,
        localUriOrPath: String,
        fileSizeBytes: Long,
        fallbackBytes: ByteArray,
        onProgressBytes: ((Long) -> Unit)? = null
    ): RequestBody {
        if (localUriOrPath.isBlank()) {
            onProgressBytes?.invoke(fallbackBytes.size.toLong())
            return fallbackBytes.toRequestBody(mediaType)
        }
        return object : RequestBody() {
            override fun contentType(): MediaType = mediaType

            override fun contentLength(): Long {
                return if (fileSizeBytes >= 0L) fileSizeBytes else -1L
            }

            override fun writeTo(sink: BufferedSink) {
                val inputStream = fileEngine.openInputStreamForLocalItem(localUriOrPath)
                if (inputStream != null) {
                    inputStream.use { input ->
                        val buffer = ByteArray(64 * 1024)
                        var writtenSoFar = 0L
                        var lastReported = 0L
                        var read: Int
                        while (input.read(buffer).also { read = it } != -1) {
                            sink.write(buffer, 0, read)
                            writtenSoFar += read
                            if (onProgressBytes != null && (writtenSoFar - lastReported >= 131_072L)) {
                                lastReported = writtenSoFar
                                onProgressBytes(writtenSoFar)
                            }
                        }
                        onProgressBytes?.invoke(writtenSoFar)
                    }
                } else if (fallbackBytes.isNotEmpty()) {
                    sink.write(fallbackBytes)
                    onProgressBytes?.invoke(fallbackBytes.size.toLong())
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

            val mediaType = (mimeType.ifBlank { "application/octet-stream" }).toMediaType()
            var uploadedName = ""

            val uploadedId = executeWithRetry {
                onProgressBytes?.invoke(0L)
                val fileRequestBody = createStreamingRequestBody(
                    mediaType = mediaType,
                    localUriOrPath = localUriOrPath,
                    fileSizeBytes = fileSizeBytes,
                    fallbackBytes = rawBytes,
                    onProgressBytes = onProgressBytes
                )
                val multipartBuilder = MultipartBody.Builder()
                    .setType(MultipartBody.FORM)
                    .addFormDataPart("file", fileName, fileRequestBody)

                if (targetFolderId.isNotBlank() && targetFolderId != "root") {
                    multipartBuilder.addFormDataPart("folder_id", targetFolderId)
                    multipartBuilder.addFormDataPart("parent_id", targetFolderId)
                }

                Request.Builder()
                    .url("$BASE_URL/files")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .post(multipartBuilder.build())
                    .build()
            }.use { resp ->
                val bodyStr = resp.body?.string().orEmpty()
                if (!resp.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump upload HTTP ${resp.code}: ${bodyStr.take(160)}")
                    )
                }
                uploadedName = extractFileNameFromUploadJson(bodyStr).orEmpty()
                extractFileIdFromUploadJson(bodyStr)
                    ?: return@withContext Result.failure(
                        IllegalStateException("Could not parse file ID from FileJump response: ${bodyStr.take(160)}")
                    )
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
                        sizeBytes = if (fileSizeBytes >= 0L) fileSizeBytes else rawBytes.size.toLong(),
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
                "$BASE_URL/files/$resolvedId/download",
                "$BASE_URL/file-entries/$resolvedId/download",
                "$BASE_URL/file-entries/download/$resolvedId"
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
                    .url("$BASE_URL/files/$resolvedId")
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
            if (url.contains("filejump.com")) {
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
                "$BASE_URL/files/$resolvedId/download",
                "$BASE_URL/file-entries/$resolvedId/download",
                "$BASE_URL/file-entries/download/$resolvedId"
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
                    .url("$BASE_URL/files/$resolvedId")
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
            if (url.contains("filejump.com")) {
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
     * Permanently deletes file entry IDs on FileJump so replacing a file with a newer version
     * never causes FileJump to rename the new upload to `name (1).ext`.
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

        val jsonMedia = "application/json; charset=UTF-8".toMediaType()
        val idJsonArray = JSONArray().apply {
            cleanIds.forEach { id ->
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
            executeWithRetry(maxRetries = 2) {
                Request.Builder()
                    .url("$BASE_URL/file-entries/delete")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .post(batchBody.toRequestBody(jsonMedia))
                    .build()
            }.use { resp ->
                if (resp.isSuccessful) return
            }
        } catch (_: Exception) {
        }

        for (fileId in cleanIds) {
            val singleUrls = listOf(
                "$BASE_URL/files/$fileId",
                "$BASE_URL/file-entries/$fileId"
            )
            for (url in singleUrls) {
                try {
                    executeWithRetry(maxRetries = 1) {
                        Request.Builder()
                            .url(url)
                            .addHeader("Authorization", "Bearer $token")
                            .addHeader("Accept", "application/json")
                            .delete()
                            .build()
                    }.use { resp ->
                        if (resp.isSuccessful) break
                    }
                } catch (_: Exception) {
                }
            }
        }
    }

    /**
     * Renames a file entry on FileJump back to `targetFileName` in case FileJump's upload endpoint
     * auto-suffixed it with ` (1)`.
     */
    private fun renameFileEntryOnFileJump(token: String, fileId: String, targetFileName: String) {
        if (fileId.isBlank() || targetFileName.isBlank()) return
        val jsonMedia = "application/json; charset=UTF-8".toMediaType()
        val bodyStr = JSONObject().apply {
            put("name", targetFileName)
            put("file_name", targetFileName)
        }.toString()

        val candidateUrls = listOf(
            "$BASE_URL/file-entries/$fileId",
            "$BASE_URL/files/$fileId"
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
            try {
                executeWithRetry(maxRetries = 2) {
                    Request.Builder()
                        .url(url)
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .patch(bodyStr.toRequestBody(jsonMedia))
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
     * does NOT trigger 500 redundant GET requests.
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
        val cacheKey = "${parentId ?: "root"}/$folderName"
        folderIdCache[cacheKey]?.let { return it }

        // Check in-memory folderChildrenCache if parentId was already listed
        if (!parentId.isNullOrBlank()) {
            val cachedFolder = folderChildrenCache[parentId]?.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true)
            }
            if (cachedFolder != null) {
                folderIdCache[cacheKey] = cachedFolder.id
                return cachedFolder.id
            }
        }

        // Query paginated /folders endpoint across all pages
        val baseListUrl = if (!parentId.isNullOrBlank()) {
            "$BASE_URL/folders?parent_id=$parentId"
        } else {
            "$BASE_URL/folders"
        }

        val existingFolders = fetchPaginatedEntries(
            token = token,
            baseQueryUrl = baseListUrl,
            expectedParentId = parentId.orEmpty(),
            defaultIsFolder = true,
            supportsPagination = true
        )
        for (f in existingFolders) {
            if (f.isFolder) {
                val fKey = "${f.parentId ?: parentId ?: "root"}/${f.name}"
                folderIdCache[fKey] = f.id
                if (f.name.equals(folderName, ignoreCase = true)) {
                    if (parentId == null || f.parentId == null || f.parentId == parentId) {
                        folderIdCache[cacheKey] = f.id
                        return f.id
                    }
                }
            }
        }

        // Also check cached/paginated children of parentId if parentId is non-null
        if (!parentId.isNullOrBlank()) {
            val children = listChildrenOfFolder(token, parentId, useCache = true)
            val matchedChild = children.firstOrNull {
                it.isFolder && it.name.equals(folderName, ignoreCase = true)
            }
            if (matchedChild != null) {
                folderIdCache[cacheKey] = matchedChild.id
                return matchedChild.id
            }
        }

        val payloadJson = JSONObject().apply {
            put("name", folderName)
            if (!parentId.isNullOrBlank()) {
                val numericParent = parentId.toLongOrNull()
                if (numericParent != null) {
                    put("parent_id", numericParent)
                    put("parentId", numericParent)
                    put("folder_id", numericParent)
                } else {
                    put("parent_id", parentId)
                    put("parentId", parentId)
                    put("folder_id", parentId)
                }
            }
        }.toString()

        executeWithRetry {
            Request.Builder()
                .url("$BASE_URL/folders")
                .addHeader("Authorization", "Bearer $token")
                .addHeader("Accept", "application/json")
                .post(payloadJson.toRequestBody("application/json; charset=UTF-8".toMediaType()))
                .build()
        }.use { resp ->
            val bodyStr = resp.body?.string().orEmpty()
            if (resp.isSuccessful) {
                val createdId = extractFolderIdFromCreateJson(bodyStr)
                if (!createdId.isNullOrBlank()) {
                    folderIdCache[cacheKey] = createdId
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
                    baseQueryUrl = "$BASE_URL/folders",
                    expectedParentId = "",
                    defaultIsFolder = true,
                    supportsPagination = true
                )
                val matchedRoot = refreshedRoots.firstOrNull {
                    it.isFolder && it.name.equals(folderName, ignoreCase = true)
                }
                if (matchedRoot != null) {
                    folderIdCache[cacheKey] = matchedRoot.id
                    return matchedRoot.id
                }
            }
            throw IllegalStateException("FileJump POST /folders HTTP ${resp.code}: ${bodyStr.take(140)}")
        }
    }

    private fun extractFolderIdFromCreateJson(jsonStr: String): String? {
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data")
                ?: obj.optJSONObject("folder")
                ?: obj.optJSONObject("fileEntry")
                ?: obj
            dataObj.opt("id")?.toString()?.takeIf { it.isNotBlank() && it != "null" }
        } catch (_: Exception) {
            null
        }
    }

    private fun extractFileIdFromUploadJson(jsonStr: String): String? {
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data")
                ?: obj.optJSONObject("fileEntry")
                ?: obj.optJSONObject("file")
                ?: obj
            dataObj.opt("id")?.toString()?.takeIf { it.isNotBlank() && it != "null" }
        } catch (_: Exception) {
            null
        }
    }

    private fun extractFileNameFromUploadJson(jsonStr: String): String? {
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data")
                ?: obj.optJSONObject("fileEntry")
                ?: obj.optJSONObject("file")
                ?: obj
            dataObj.optString("name", "")
                .ifBlank { dataObj.optString("file_name", "") }
                .trim()
                .takeIf { it.isNotBlank() }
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
