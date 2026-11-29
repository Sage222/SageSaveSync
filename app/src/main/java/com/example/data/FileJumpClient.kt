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

class FileJumpClient(context: Context) {

    private val appContext = context.applicationContext
    private val prefs = appContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
    private val manifestMutex = Mutex()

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
            parseManifestJson(cachedJson)
        } else {
            FileJumpManifestState()
        }
    }

    private fun saveCachedManifest(state: FileJumpManifestState) {
        _manifestState.value = state
        val jsonStr = serializeManifestJson(state)
        prefs.edit().putString(KEY_CACHED_MANIFEST_JSON, jsonStr).apply()
    }

    /**
     * Updates the local manifest state immediately and pushes `.sagesavesync_manifest.json`
     * to `/SageSaveSync/.sagesavesync_manifest.json` on FileJump if an API token is configured.
     */
    suspend fun updateAndPushManifest(
        transform: (FileJumpManifestState) -> FileJumpManifestState
    ): Result<FileJumpManifestState> = manifestMutex.withLock {
        val nextState = transform(_manifestState.value)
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
                val previousManifestId = prefs.getString(KEY_MANIFEST_FILE_ID, null)
                    ?: findFileByNameInFolder(token, rootId, MANIFEST_FILE_NAME)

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

                val newManifestId = httpClient.newCall(uploadReq).execute().use { resp ->
                    val bodyStr = resp.body?.string().orEmpty()
                    if (!resp.isSuccessful) {
                        return@withContext Result.failure(
                            IllegalStateException("FileJump manifest push HTTP ${resp.code}")
                        )
                    }
                    extractFileIdFromUploadJson(bodyStr)
                }

                if (!newManifestId.isNullOrBlank()) {
                    if (!previousManifestId.isNullOrBlank() && previousManifestId != newManifestId) {
                        deleteFileQuietly(token, previousManifestId)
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
     * Pulls `/SageSaveSync/.sagesavesync_manifest.json` from FileJump so all devices sharing
     * the same FileJump account automatically discover all configured sync pairs, file hashes,
     * timestamps, and FileJump file IDs without Firebase.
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

                val manifestFileId = findFileByNameInFolder(token, rootId, MANIFEST_FILE_NAME)
                    ?: prefs.getString(KEY_MANIFEST_FILE_ID, null)

                if (manifestFileId.isNullOrBlank()) {
                    // No remote manifest on FileJump yet; if we have local pairs, push them
                    return@withContext Result.success(_manifestState.value)
                }

                prefs.edit().putString(KEY_MANIFEST_FILE_ID, manifestFileId).apply()
                val rawBytes = downloadBinaryFile(manifestFileId).getOrNull()
                if (rawBytes != null && rawBytes.isNotEmpty()) {
                    val jsonStr = String(rawBytes, Charsets.UTF_8).trim()
                    if (jsonStr.startsWith("{")) {
                        val remoteManifest = parseManifestJson(jsonStr)
                        val merged = mergeManifests(local = _manifestState.value, remote = remoteManifest)
                        saveCachedManifest(merged)
                        return@withContext Result.success(merged)
                    }
                }
                Result.success(_manifestState.value)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to pull manifest from FileJump: ${e.message}")
                Result.failure(e)
            }
        }
    }

    private fun mergeManifests(
        local: FileJumpManifestState,
        remote: FileJumpManifestState
    ): FileJumpManifestState {
        val mergedPairs = (local.pairs + remote.pairs)
            .groupBy { it.id }
            .map { (_, list) -> list.maxByOrNull { it.updatedEpochMs } ?: list.first() }
            .sortedByDescending { it.updatedEpochMs }

        val mergedFiles = (local.files + remote.files)
            .groupBy { "${it.pairId}:${it.relativePath}" }
            .map { (_, list) -> list.maxByOrNull { it.lastModifiedEpochMs } ?: list.first() }
            .sortedByDescending { it.lastModifiedEpochMs }

        val mergedDevices = (local.devices + remote.devices)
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
     * Ensures `/SageSaveSync/<pairFolderName>/<relativeSubfolderPath>` exists on FileJump
     * and returns the target FileJump `folder_id`.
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

            var currentParentId = findOrCreateFolder(token, pairFolderName, rootId)

            if (relativeSubfolderPath.isNotBlank()) {
                val segments = relativeSubfolderPath.split("/").filter { it.isNotBlank() }
                for (segment in segments) {
                    currentParentId = findOrCreateFolder(token, segment, currentParentId)
                }
            }

            _status.value = _status.value.copy(
                hasToken = true,
                isConnected = true,
                rootFolderId = rootId,
                statusText = "Synced on FileJump • /$ROOT_FOLDER_NAME/$pairFolderName"
            )
            Result.success(currentParentId)
        } catch (e: Exception) {
            Log.w(TAG, "FileJump ensureFolderHierarchy failed: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Uploads a binary file directly to FileJump under `/SageSaveSync/<pairFolderName>/<relativePath>`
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
            val subfolderPath = if (relativePath.contains("/")) {
                relativePath.substringBeforeLast("/")
            } else {
                ""
            }
            val targetFolderId = ensureFolderHierarchy(pairFolderName, subfolderPath).getOrThrow()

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

            val uploadedId = httpClient.newCall(uploadReq).execute().use { resp ->
                val bodyStr = resp.body?.string().orEmpty()
                if (!resp.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("FileJump upload HTTP ${resp.code}: ${bodyStr.take(140)}")
                    )
                }
                extractFileIdFromUploadJson(bodyStr)
                    ?: return@withContext Result.failure(
                        IllegalStateException("Could not parse file ID from FileJump response: ${bodyStr.take(140)}")
                    )
            }

            if (!previousFileJumpId.isNullOrBlank() && previousFileJumpId != uploadedId) {
                deleteFileQuietly(token, previousFileJumpId)
            }

            _status.value = _status.value.copy(
                hasToken = true,
                isConnected = true,
                statusText = "Uploaded $fileName to FileJump (/$ROOT_FOLDER_NAME/$pairFolderName)"
            )
            Result.success(uploadedId)
        } catch (e: Exception) {
            Log.w(TAG, "FileJump uploadBinaryFile failed: ${e.message}")
            Result.failure(e)
        }
    }

    /**
     * Downloads raw binary bytes for a file from FileJump using `GET /api/v1/files/{id}/download`.
     */
    suspend fun downloadBinaryFile(fileJumpId: String): Result<ByteArray> = withContext(Dispatchers.IO) {
        val cleanId = fileJumpId.trim()
        if (cleanId.isBlank()) {
            return@withContext Result.failure(IllegalArgumentException("Blank FileJump file ID"))
        }
        val token = getApiToken()
        if (token.isBlank()) {
            return@withContext Result.failure(IllegalStateException("No FileJump API token configured"))
        }

        try {
            val downloadReq = Request.Builder()
                .url("$BASE_URL/files/$cleanId/download")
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

            val detailsReq = Request.Builder()
                .url("$BASE_URL/files/$cleanId")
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
                        IllegalStateException("FileJump file #$cleanId had no downloadable stream")
                    )
                fetchRawBytesFromUrl(downloadUrl, token)
            }
        } catch (e: Exception) {
            Log.w(TAG, "FileJump downloadBinaryFile failed for #$cleanId: ${e.message}")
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

    private fun deleteFileQuietly(token: String, fileId: String) {
        try {
            val req = Request.Builder()
                .url("$BASE_URL/files/$fileId")
                .addHeader("Authorization", "Bearer $token")
                .addHeader("Accept", "application/json")
                .delete()
                .build()
            httpClient.newCall(req).execute().close()
        } catch (_: Exception) {
        }
    }

    private fun findFileByNameInFolder(token: String, folderId: String, fileName: String): String? {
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
                        val matched = findMatchingFileIdInJson(body, fileName)
                        if (!matched.isNullOrBlank()) return matched
                    }
                }
            } catch (_: Exception) {
            }
        }
        return null
    }

    private fun findMatchingFileIdInJson(jsonStr: String, targetName: String): String? {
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
                if (name.equals(targetName, ignoreCase = true)) {
                    val id = item.opt("id")?.toString()?.takeIf { it.isNotBlank() && it != "null" }
                    if (!id.isNullOrBlank()) {
                        latestId = id
                    }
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
            "$BASE_URL/folders?parent_id=$parentId"
        } else {
            "$BASE_URL/folders"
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
                .url("$BASE_URL/folders")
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
                    if (fallbackMatchId == null) fallbackMatchId = id
                }
            }
            fallbackMatchId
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
