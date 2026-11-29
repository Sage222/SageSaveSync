package com.example.data

import android.content.Context
import android.util.Log
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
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

class FileJumpClient(context: Context) {

    private val appContext = context.applicationContext
    private val prefs = appContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)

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

    private fun buildInitialStatus(): FileJumpStatus {
        val savedToken = prefs.getString(KEY_API_TOKEN, "")?.trim().orEmpty()
        val savedRootId = prefs.getString(KEY_ROOT_FOLDER_ID, null)
        val syncAcross = prefs.getBoolean(KEY_SYNC_ACROSS_DEVICES, true)
        return FileJumpStatus(
            hasToken = savedToken.isNotBlank(),
            isConnected = savedToken.isNotBlank() && !savedRootId.isNullOrBlank(),
            maskedToken = maskToken(savedToken),
            rootFolderName = ROOT_FOLDER_NAME,
            rootFolderId = savedRootId,
            syncTokenAcrossDevices = syncAcross,
            statusText = if (savedToken.isNotBlank()) {
                if (!savedRootId.isNullOrBlank()) {
                    "FileJump Active • /$ROOT_FOLDER_NAME (Folder #$savedRootId)"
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

    fun isSyncAcrossDevicesEnabled(): Boolean {
        return prefs.getBoolean(KEY_SYNC_ACROSS_DEVICES, true)
    }

    fun saveApiTokenLocally(token: String, syncAcrossDevices: Boolean) {
        val cleanToken = token.trim().removePrefix("Bearer ").removePrefix("bearer ").trim()
        val oldToken = getApiToken()
        if (cleanToken != oldToken) {
            folderIdCache.clear()
            prefs.edit().remove(KEY_ROOT_FOLDER_ID).apply()
        }
        prefs.edit()
            .putString(KEY_API_TOKEN, cleanToken)
            .putBoolean(KEY_SYNC_ACROSS_DEVICES, syncAcrossDevices)
            .apply()

        _status.value = _status.value.copy(
            hasToken = cleanToken.isNotBlank(),
            isConnected = false,
            maskedToken = maskToken(cleanToken),
            rootFolderId = if (cleanToken == oldToken) _status.value.rootFolderId else null,
            syncTokenAcrossDevices = syncAcrossDevices,
            statusText = if (cleanToken.isNotBlank()) {
                "FileJump token saved • Verifying /$ROOT_FOLDER_NAME..."
            } else {
                "FileJump API Token cleared • Using Firebase fallback"
            }
        )
    }

    /**
     * Called when the user's own signed-in device fleet updates `/users/{userId}/settings/filejump`.
     * Automatically configures Device 2 when the user enters their FileJump token on Device 1.
     */
    fun applySyncedTokenIfNeeded(remoteToken: String, syncAcrossDevices: Boolean): Boolean {
        val cleanRemote = remoteToken.trim().removePrefix("Bearer ").removePrefix("bearer ").trim()
        if (cleanRemote.isBlank()) return false
        val currentLocal = getApiToken()
        if (currentLocal == cleanRemote) return false

        saveApiTokenLocally(cleanRemote, syncAcrossDevices)
        return true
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

            // If we overwrote an older FileJump file revision, delete the old FileJump entry to keep storage clean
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

                    // Some FileJump endpoints return a JSON object with a signed download `url`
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

            // Fallback: query GET /api/v1/files/{id} metadata for a direct download URL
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

    private fun findOrCreateFolder(token: String, folderName: String, parentId: String?): String {
        val cacheKey = "${parentId ?: "root"}/$folderName"
        folderIdCache[cacheKey]?.let { return it }

        // 1. Check existing folders via GET /api/v1/folders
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

        // 2. Create folder via POST /api/v1/folders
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
            // If folder already existed (e.g. 422 duplicate name), re-list and match by name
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
        private const val PREFS_NAME = "sagesavesync_filejump_prefs"
        private const val KEY_API_TOKEN = "filejump_api_token"
        private const val KEY_ROOT_FOLDER_ID = "filejump_root_folder_id"
        private const val KEY_SYNC_ACROSS_DEVICES = "filejump_sync_across_devices"
    }
}
