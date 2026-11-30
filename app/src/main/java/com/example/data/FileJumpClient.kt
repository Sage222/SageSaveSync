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
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone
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

    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(20, TimeUnit.SECONDS)
        .readTimeout(60, TimeUnit.SECONDS)
        .writeTimeout(60, TimeUnit.SECONDS)
        .followRedirects(true)
        .followSslRedirects(true)
        .build()

    // Cache of "parentId/folderName" -> FileJump folder ID
    private val folderIdCache = mutableMapOf<String, String>()

    private val _status = MutableStateFlow(buildInitialStatus())
    val status: StateFlow<FileJumpStatus> = _status.asStateFlow()

    private val _manifestState = MutableStateFlow(loadCachedManifest())
    val manifestState: StateFlow<FileJumpManifestState> = _manifestState.asStateFlow()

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
            folderIdCache.clear()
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
                // Prefer entry that has a non-blank fileJumpId or newer timestamp
                list.sortedWith(
                    compareByDescending<CloudSyncFile> { it.lastModifiedEpochMs }
                        .thenByDescending { it.fileJumpId.isNotBlank() }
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
                    deleteFileEntriesOnFileJump(token, existingManifestIds)
                }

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

                val uploadReq = Request.Builder()
                    .url("$BASE_URL/files")
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .post(multipartBuilder.build())
                    .build()

                var uploadedManifestName = ""
                val newManifestId = httpClient.newCall(uploadReq).execute().use { resp ->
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
     * tree inside `SageSaveSync/` on FileJump (`GET /api/v1/folders`, `GET /api/v1/files`,
     * `GET /api/v1/file-entries`) so that:
     * 1. Device 2 automatically discovers every folder inside `SageSaveSync` (like `DOS Games`
     *    or `Android/data/com.something.something`) without any manual setup.
     * 2. Any folder or file uploaded to `SageSaveSync/...` is discovered with its real FileJump ID
     *    and mapped 1:1 to `/storage/emulated/0/<relativePath>`.
     */
    suspend fun pullManifestFromFileJump(): Result<FileJumpManifestState> = manifestMutex.withLock {
        val token = getApiToken()
        if (token.isBlank()) {
            return@withLock Result.success(_manifestState.value)
        }

        withContext(Dispatchers.IO) {
            try {
                val rootId = _status.value.rootFolderId?.takeIf { it.isNotBlank() }
                    ?: findOrCreateFolder(token, ROOT_FOLDER_NAME, null).also { id ->
                        prefs.edit().putString(KEY_ROOT_FOLDER_ID, id).apply()
                    }

                // 1. Try pulling .sagesavesync_manifest.json if it exists on FileJump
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

                // 2. Directly crawl the live FileJump folder and file tree inside /SageSaveSync!
                //    This guarantees Device 2 discovers every folder & file even if the manifest
                //     wasn't found or if files were uploaded directly to FileJump.
                val crawledManifest = crawlLiveSageSaveSyncTree(token, rootId, remoteManifest)

                // 3. Merge local state + remote manifest + live crawled tree
                val mergedWithRemote = mergeManifests(local = _manifestState.value, remote = remoteManifest)
                val finalMerged = mergeManifests(local = mergedWithRemote, remote = crawledManifest)
                saveCachedManifest(finalMerged)

                _status.value = _status.value.copy(
                    hasToken = true,
                    isConnected = true,
                    rootFolderId = rootId,
                    statusText = "Connected • /SageSaveSync (${finalMerged.pairs.size} folder(s), ${finalMerged.files.size} item(s))"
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
     *
     * Rules for mapping `SageSaveSync/<path>` to SyncPair root folders:
     * - Standard top-level folders under `SageSaveSync/<Folder>` (e.g. `SageSaveSync/DOS Games` or
     *   `SageSaveSync/spice`) become a SyncPair with `name = "DOS Games"` and
     *   `localUri = "/storage/emulated/0/DOS Games"`.
     * - Special nested `Android/data/<package>` or `Android/obb/<package>` or `Android/media/<package>`
     *   folders under `SageSaveSync/Android/data/<package>` become a SyncPair with
     *   `name = "Android/data/<package>"` and `localUri = "/storage/emulated/0/Android/data/<package>"`.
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
            if (depth > 10 || !visitedFolderIds.add(folderId)) return
            if (relativePrefixFromRoot.isNotEmpty()) {
                folderIdCache["root_rel:$relativePrefixFromRoot"] = folderId
            }

            val children = listChildrenOfFolder(token, folderId)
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
            return FileJumpManifestState()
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
                // If it's Android/data/<pkg> or Android/obb/<pkg> or Android/media/<pkg>, the 3-segment path is the SyncPair root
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
                // Any top-level folder under /SageSaveSync/<TopFolder> (e.g., "DOS Games", "spice") is a SyncPair root
                val alreadyCoveredByDeeperPair = knownPairRoots.any {
                    it.equals(firstSeg, ignoreCase = true) || it.startsWith("$firstSeg/", ignoreCase = true)
                }
                if (!alreadyCoveredByDeeperPair) {
                    knownPairRoots.add(firstSeg)
                }
            }
        }

        // Also check files in case a file was placed in a folder whose parent wasn't yet in knownPairRoots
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

        // Remove intermediate container roots like "Android" or "Android/data" if a deeper package pair exists
        val finalPairRoots = knownPairRoots.filterNot { candidate ->
            candidate.equals("Android", ignoreCase = true) ||
                candidate.equals("Android/data", ignoreCase = true) ||
                candidate.equals("Android/obb", ignoreCase = true) ||
                candidate.equals("Android/media", ignoreCase = true)
        }.sortedByDescending { it.length } // Match deepest pair root first

        val knownFilesMap = knownManifest.files.associateBy { "${it.pairId}:${it.relativePath}" }
        val builtFiles = mutableListOf<CloudSyncFile>()

        // Map discovered subfolders inside each pair root
        for ((folderRelPath, entry) in discoveredFoldersByRelPath) {
            val matchingRoot = finalPairRoots.firstOrNull { root ->
                folderRelPath.startsWith("$root/", ignoreCase = true)
            } ?: continue

            val pairId = fileEngine.buildCanonicalPairId(matchingRoot)
            val innerRelPath = folderRelPath.substring(matchingRoot.length + 1).trim('/')
            if (innerRelPath.isBlank()) continue

            val existing = knownFilesMap["$pairId:$innerRelPath"]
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

            val existing = knownFilesMap["$pairId:$innerRelPath"]
            val sameRemoteEntry = existing != null &&
                (existing.fileJumpId == entry.id ||
                    (existing.fileJumpId.isBlank() && existing.sizeBytes == entry.sizeBytes)) &&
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
                autoSync = existingPair?.autoSync ?: false,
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
     * Queries FileJump REST API endpoints to list all child folders and files inside `parentId`.
     * Supports FileJump's `/folders`, `/files`, and `/file-entries` response shapes and filters
     * strictly to items belonging to `parentId`.
     */
    private fun listChildrenOfFolder(token: String, parentId: String): List<RemoteFileJumpEntry> {
        val entriesById = mutableMapOf<String, RemoteFileJumpEntry>()

        val candidateEndpoints = listOf(
            "$BASE_URL/folders?parent_id=$parentId&per_page=200" to true,
            "$BASE_URL/folders/$parentId" to false,
            "$BASE_URL/files?folder_id=$parentId&per_page=200" to false,
            "$BASE_URL/files?parent_id=$parentId&per_page=200" to false,
            "$BASE_URL/file-entries?parentIds=$parentId&perPage=200" to false,
            "$BASE_URL/file-entries?parent_id=$parentId&per_page=200" to false
        )

        for ((url, defaultIsFolder) in candidateEndpoints) {
            try {
                val req = Request.Builder()
                    .url(url)
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .get()
                    .build()

                httpClient.newCall(req).execute().use { resp ->
                    if (resp.isSuccessful) {
                        val body = resp.body?.string().orEmpty()
                        val parsed = parseEntriesFromJson(
                            jsonStr = body,
                            expectedParentId = parentId,
                            defaultIsFolder = defaultIsFolder
                        )
                        for (item in parsed) {
                            entriesById["${if (item.isFolder) "D" else "F"}_${item.id}"] = item
                        }
                    }
                }
            } catch (_: Exception) {
            }
        }

        return deduplicateNumberedFilesInFolder(token, entriesById.values.toList())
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
                // Sort newest first by updatedEpochMs, then by numeric ID descending
                val sorted = group.sortedWith(
                    compareByDescending<RemoteFileJumpEntry> { it.updatedEpochMs }
                        .thenByDescending { it.id.toLongOrNull() ?: 0L }
                )
                val newest = sorted.first()
                val olderIds = sorted.drop(1).map { it.id }
                deleteFileEntriesOnFileJump(token, olderIds)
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

                    // If the API returned a global list that includes parent_id, filter to expectedParentId
                    if (itemParent != null && itemParent != expectedParentId) {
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
                            parentId = itemParent ?: expectedParentId,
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
        // Normalize 6-digit microsecond fractional seconds (e.g. "2026-11-30T00:05:12.000000Z" -> "2026-11-30T00:05:12.000Z")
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
     * Uploads a binary file directly to FileJump under `/SageSaveSync/<pairRelativeRootPath>/<relativePath>`
     * using `POST https://filejump.com/api/v1/files` (`multipart/form-data`).
     * Returns the FileJump `file_id` as a String.
     */
    suspend fun uploadBinaryFile(
        pairFolderName: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        rawBytes: ByteArray,
        previousFileJumpId: String? = null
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
                deleteFileEntriesOnFileJump(token, existingIdsToDelete)
            }

            val multipartBuilder = MultipartBody.Builder()
                .setType(MultipartBody.FORM)
                .addFormDataPart(
                    "file",
                    fileName,
                    rawBytes.toRequestBody(mimeType.toMediaType())
                )

            if (targetFolderId.isNotBlank() && targetFolderId != "root") {
                multipartBuilder.addFormDataPart("folder_id", targetFolderId)
                multipartBuilder.addFormDataPart("parent_id", targetFolderId)
            }

            val uploadReq = Request.Builder()
                .url("$BASE_URL/files")
                .addHeader("Authorization", "Bearer $token")
                .addHeader("Accept", "application/json")
                .post(multipartBuilder.build())
                .build()

            var uploadedName = ""
            val uploadedId = httpClient.newCall(uploadReq).execute().use { resp ->
                val bodyStr = resp.body?.string().orEmpty()
                if (!resp.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump upload HTTP ${resp.code}: ${bodyStr.take(140)}")
                    )
                }
                uploadedName = extractFileNameFromUploadJson(bodyStr).orEmpty()
                extractFileIdFromUploadJson(bodyStr)
                    ?: return@withContext Result.failure(
                        IllegalStateException("Could not parse file ID from FileJump response: ${bodyStr.take(140)}")
                    )
            }

            // If FileJump still auto-renamed the uploaded file (e.g. "test (1).txt"), remove any remaining
            // collision in targetFolderId and rename the uploaded entry back to the exact fileName ("test.txt").
            if (uploadedName.isNotBlank() && !uploadedName.equals(fileName, ignoreCase = true)) {
                val postUploadCollisions = findAllFileIdsForNameOrNumbered(token, targetFolderId, fileName)
                    .filter { it != uploadedId }
                if (postUploadCollisions.isNotEmpty()) {
                    deleteFileEntriesOnFileJump(token, postUploadCollisions)
                }
                renameFileEntryOnFileJump(token, uploadedId, fileName)
            }

            _status.value = _status.value.copy(
                hasToken = true,
                isConnected = true,
                statusText = "Uploaded $fileName to FileJump (/$ROOT_FOLDER_NAME/$cleanPairRel)"
            )
            Result.success(uploadedId)
        } catch (e: Exception) {
            Log.w(TAG, "FileJump uploadBinaryFile failed: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Downloads raw binary bytes for a file from FileJump using `GET /api/v1/files/{id}/download`,
     * or if `fileJumpId` is missing, looks up the file by its relative path inside `/SageSaveSync`.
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
                val downloadReq = Request.Builder()
                    .url(endpoint)
                    .addHeader("Authorization", "Bearer $token")
                    .get()
                    .build()

                httpClient.newCall(downloadReq).execute().use { resp ->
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

            val detailsReq = Request.Builder()
                .url("$BASE_URL/files/$resolvedId")
                .addHeader("Authorization", "Bearer $token")
                .addHeader("Accept", "application/json")
                .get()
                .build()

            httpClient.newCall(detailsReq).execute().use { resp ->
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
        val reqBuilder = Request.Builder().url(url).get()
        if (url.contains("filejump.com")) {
            reqBuilder.addHeader("Authorization", "Bearer $token")
        }
        httpClient.newCall(reqBuilder.build()).execute().use { resp ->
            if (!resp.isSuccessful) {
                return Result.failure(IllegalStateException("FileJump stream HTTP ${resp.code}"))
            }
            return Result.success(resp.body?.bytes() ?: ByteArray(0))
        }
    }

    /**
     * Permanently deletes file entry IDs on FileJump across all supported FileJump / BeDrive endpoints
     * (`POST /file-entries/delete`, `DELETE /file-entries`, `DELETE /file-entries/{id}`, `DELETE /files/{id}`)
     * so replacing a file with a newer version never causes FileJump to rename the new upload to `name (1).ext`.
     */
    private fun deleteFileEntriesOnFileJump(token: String, fileIds: Collection<String>) {
        val cleanIds = fileIds.map { it.trim() }.filter { it.isNotBlank() && it != "null" }.distinct()
        if (cleanIds.isEmpty()) return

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

        // 1. Batch permanent delete endpoints used by FileJump / BeDrive
        val batchRequests = listOf(
            Request.Builder()
                .url("$BASE_URL/file-entries/delete")
                .addHeader("Authorization", "Bearer $token")
                .addHeader("Accept", "application/json")
                .post(batchBody.toRequestBody(jsonMedia))
                .build(),
            Request.Builder()
                .url("$BASE_URL/file-entries")
                .addHeader("Authorization", "Bearer $token")
                .addHeader("Accept", "application/json")
                .delete(batchBody.toRequestBody(jsonMedia))
                .build()
        )
        for (req in batchRequests) {
            try {
                httpClient.newCall(req).execute().close()
            } catch (_: Exception) {
            }
        }

        // 2. Single-entry delete endpoints per ID
        for (fileId in cleanIds) {
            val singleUrls = listOf(
                "$BASE_URL/files/$fileId",
                "$BASE_URL/file-entries/$fileId"
            )
            for (url in singleUrls) {
                try {
                    val req = Request.Builder()
                        .url(url)
                        .addHeader("Authorization", "Bearer $token")
                        .addHeader("Accept", "application/json")
                        .delete()
                        .build()
                    httpClient.newCall(req).execute().close()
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
                val putReq = Request.Builder()
                    .url(url)
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .put(bodyStr.toRequestBody(jsonMedia))
                    .build()
                httpClient.newCall(putReq).execute().use { resp ->
                    if (resp.isSuccessful) return
                }
            } catch (_: Exception) {
            }
            try {
                val patchReq = Request.Builder()
                    .url(url)
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .patch(bodyStr.toRequestBody(jsonMedia))
                    .build()
                httpClient.newCall(patchReq).execute().use { resp ->
                    if (resp.isSuccessful) return
                }
            } catch (_: Exception) {
            }
        }
    }

    /**
     * Finds all file entry IDs in `folderId` whose name matches `fileName` OR any FileJump
     * auto-numbered duplicate of `fileName` (such as `test (1).txt` when `fileName` is `test.txt`).
     */
    private fun findAllFileIdsForNameOrNumbered(
        token: String,
        folderId: String,
        fileName: String
    ): List<String> {
        val matchedIds = mutableSetOf<String>()
        val targetBase = stripNumberedSuffixIfDuplicate(fileName) ?: fileName

        val candidateEndpoints = listOf(
            "$BASE_URL/folders/$folderId" to false,
            "$BASE_URL/files?folder_id=$folderId&per_page=200" to false,
            "$BASE_URL/files?parent_id=$folderId&per_page=200" to false,
            "$BASE_URL/file-entries?parentIds=$folderId&perPage=200" to false,
            "$BASE_URL/file-entries?parent_id=$folderId&per_page=200" to false
        )

        for ((url, defaultIsFolder) in candidateEndpoints) {
            try {
                val req = Request.Builder()
                    .url(url)
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .get()
                    .build()

                httpClient.newCall(req).execute().use { resp ->
                    if (resp.isSuccessful) {
                        val body = resp.body?.string().orEmpty()
                        val parsed = parseEntriesFromJson(
                            jsonStr = body,
                            expectedParentId = folderId,
                            defaultIsFolder = defaultIsFolder
                        )
                        for (entry in parsed) {
                            if (entry.isFolder) continue
                            val entryBase = stripNumberedSuffixIfDuplicate(entry.name)
                            if (entry.name.equals(fileName, ignoreCase = true) ||
                                (entryBase != null && entryBase.equals(targetBase, ignoreCase = true))
                            ) {
                                matchedIds.add(entry.id)
                            }
                        }
                    }
                }
            } catch (_: Exception) {
            }
        }
        return matchedIds.toList()
    }

    private fun findFileByNameInFolder(token: String, folderId: String, fileName: String): String? {
        val children = listChildrenOfFolder(token, folderId)
        val match = children.lastOrNull { !it.isFolder && it.name.equals(fileName, ignoreCase = true) }
        if (match != null) return match.id

        val urlsToCheck = listOf(
            "$BASE_URL/files?folder_id=$folderId&per_page=100",
            "$BASE_URL/files?parent_id=$folderId&per_page=100",
            "$BASE_URL/folders/$folderId"
        )
        for (url in urlsToCheck) {
            try {
                val req = Request.Builder()
                    .url(url)
                    .addHeader("Authorization", "Bearer $token")
                    .addHeader("Accept", "application/json")
                    .get()
                    .build()
                httpClient.newCall(req).execute().use { resp ->
                    if (resp.isSuccessful) {
                        val body = resp.body?.string().orEmpty()
                        val matched = findMatchingFileIdInJson(body, fileName, folderId)
                        if (!matched.isNullOrBlank()) return matched
                    }
                }
            } catch (_: Exception) {
            }
        }
        return null
    }

    private fun findMatchingFileIdInJson(jsonStr: String, targetName: String, expectedFolderId: String?): String? {
        return try {
            val trimmed = jsonStr.trim()
            val array: JSONArray = when {
                trimmed.startsWith("[") -> JSONArray(trimmed)
                trimmed.startsWith("{") -> {
                    val obj = JSONObject(trimmed)
                    obj.optJSONArray("data")
                        ?: obj.optJSONObject("data")?.optJSONArray("data")
                        ?: obj.optJSONObject("data")?.optJSONArray("files")
                        ?: obj.optJSONArray("files")
                        ?: obj.optJSONArray("fileEntries")
                        ?: JSONArray()
                }
                else -> JSONArray()
            }

            var latestId: String? = null
            for (i in 0 until array.length()) {
                val item = array.optJSONObject(i) ?: continue
                val name = item.optString("name", "").ifBlank { item.optString("file_name", "") }
                if (!name.equals(targetName, ignoreCase = true)) continue

                val itemParent = (item.opt("parent_id") ?: item.opt("parentId") ?: item.opt("folder_id"))
                    ?.toString()
                    ?.takeIf { it.isNotBlank() && it != "null" && it != "0" }
                if (expectedFolderId != null && itemParent != null && itemParent != expectedFolderId) {
                    continue
                }

                val id = item.opt("id")?.toString()?.takeIf { it.isNotBlank() && it != "null" }
                if (!id.isNullOrBlank()) {
                    latestId = id
                }
            }
            latestId
        } catch (_: Exception) {
            null
        }
    }

    private fun findOrCreateFolder(token: String, folderName: String, parentId: String?): String {
        val cacheKey = "${parentId ?: "root"}/$folderName"
        folderIdCache[cacheKey]?.let { return it }

        val listUrl = if (!parentId.isNullOrBlank()) {
            "$BASE_URL/folders?parent_id=$parentId&per_page=200"
        } else {
            "$BASE_URL/folders?per_page=200"
        }

        val listReq = Request.Builder()
            .url(listUrl)
            .addHeader("Authorization", "Bearer $token")
            .addHeader("Accept", "application/json")
            .get()
            .build()

        httpClient.newCall(listReq).execute().use { resp ->
            val bodyStr = resp.body?.string().orEmpty()
            if (!resp.isSuccessful) {
                throw IllegalStateException("FileJump GET /folders HTTP ${resp.code}: ${bodyStr.take(120)}")
            }
            val foundId = findMatchingFolderIdInJson(bodyStr, folderName, parentId)
            if (!foundId.isNullOrBlank()) {
                folderIdCache[cacheKey] = foundId
                return foundId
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

        val createReq = Request.Builder()
            .url("$BASE_URL/folders")
            .addHeader("Authorization", "Bearer $token")
            .addHeader("Accept", "application/json")
            .post(payloadJson.toRequestBody("application/json; charset=UTF-8".toMediaType()))
            .build()

        httpClient.newCall(createReq).execute().use { resp ->
            val bodyStr = resp.body?.string().orEmpty()
            if (resp.isSuccessful) {
                val createdId = extractFolderIdFromCreateJson(bodyStr)
                if (!createdId.isNullOrBlank()) {
                    folderIdCache[cacheKey] = createdId
                    return createdId
                }
            }
            val retryListReq = Request.Builder()
                .url(listUrl)
                .addHeader("Authorization", "Bearer $token")
                .addHeader("Accept", "application/json")
                .get()
                .build()
            httpClient.newCall(retryListReq).execute().use { retryResp ->
                val retryBody = retryResp.body?.string().orEmpty()
                val matched = findMatchingFolderIdInJson(retryBody, folderName, parentId)
                    ?: findMatchingFolderIdInJson(retryBody, folderName, null)
                if (!matched.isNullOrBlank()) {
                    folderIdCache[cacheKey] = matched
                    return matched
                }
            }
            throw IllegalStateException("FileJump POST /folders HTTP ${resp.code}: ${bodyStr.take(120)}")
        }
    }

    private fun findMatchingFolderIdInJson(
        jsonStr: String,
        targetName: String,
        expectedParentId: String?
    ): String? {
        return try {
            val trimmed = jsonStr.trim()
            val array: JSONArray = when {
                trimmed.startsWith("[") -> JSONArray(trimmed)
                trimmed.startsWith("{") -> {
                    val obj = JSONObject(trimmed)
                    obj.optJSONArray("data")
                        ?: obj.optJSONObject("data")?.optJSONArray("data")
                        ?: obj.optJSONObject("data")?.optJSONArray("folders")
                        ?: obj.optJSONArray("folders")
                        ?: obj.optJSONArray("fileEntries")
                        ?: JSONArray()
                }
                else -> JSONArray()
            }

            var fallbackMatchId: String? = null
            for (i in 0 until array.length()) {
                val item = array.optJSONObject(i) ?: continue
                val name = item.optString("name", "")
                if (!name.equals(targetName, ignoreCase = true)) continue

                val id = item.opt("id")?.toString()?.takeIf { it.isNotBlank() && it != "null" } ?: continue
                val itemParent = (item.opt("parent_id") ?: item.opt("parentId") ?: item.opt("folder_id"))
                    ?.toString()
                    ?.takeIf { it.isNotBlank() && it != "null" && it != "0" }

                if (expectedParentId == null) {
                    if (itemParent == null) return id
                    if (fallbackMatchId == null) fallbackMatchId = id
                } else {
                    if (itemParent == expectedParentId) return id
                }
            }
            if (expectedParentId == null) fallbackMatchId else null
        } catch (_: Exception) {
            null
        }
    }

    private fun extractFolderIdFromCreateJson(jsonStr: String): String? {
        return try {
            val obj = JSONObject(jsonStr.trim())
            val dataObj = obj.optJSONObject("data") ?: obj.optJSONObject("folder") ?: obj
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
                        autoSync = obj.optBoolean("autoSync", true),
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
        private const val PREFS_NAME = "sagesavesync_filejump_prefs"
        private const val KEY_API_TOKEN = "filejump_api_token"
        private const val KEY_ROOT_FOLDER_ID = "filejump_root_folder_id"
        private const val KEY_MANIFEST_FILE_ID = "filejump_manifest_file_id"
        private const val KEY_CACHED_MANIFEST_JSON = "filejump_cached_manifest_json"
    }
}
