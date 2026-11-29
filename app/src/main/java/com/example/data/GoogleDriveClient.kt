package com.example.data

import android.app.Activity
import android.app.PendingIntent
import android.content.Context
import android.util.Log
import com.google.android.gms.auth.api.identity.AuthorizationRequest
import com.google.android.gms.auth.api.identity.Identity
import com.google.android.gms.common.api.Scope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.net.URLEncoder
import java.util.concurrent.TimeUnit

data class GoogleDriveStatus(
    val isConnected: Boolean = false,
    val accessToken: String? = null,
    val rootFolderId: String? = null,
    val statusText: String = "Google Drive Ready (Tap Connect Drive or Sync)",
    val pendingConsentIntent: PendingIntent? = null
)

class GoogleDriveClient(private val context: Context) {

    private val appContext = context.applicationContext
    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(15, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .writeTimeout(30, TimeUnit.SECONDS)
        .build()

    private val _driveStatus = MutableStateFlow(GoogleDriveStatus())
    val driveStatus: StateFlow<GoogleDriveStatus> = _driveStatus.asStateFlow()

    // Cache of Drive folder path -> Drive folder ID
    private val folderIdCache = mutableMapOf<String, String>()

    suspend fun authorizeGoogleDrive(activityOrContext: Context = appContext): Result<String> {
        return try {
            val driveScope = Scope(DRIVE_FILE_SCOPE)
            val authRequest = AuthorizationRequest.builder()
                .setRequestedScopes(listOf(driveScope))
                .build()

            val authClient = if (activityOrContext is Activity) {
                Identity.getAuthorizationClient(activityOrContext)
            } else {
                Identity.getAuthorizationClient(appContext)
            }

            val result = authClient.authorize(authRequest).await()
            if (result.hasResolution()) {
                val pending = result.pendingIntent
                _driveStatus.value = _driveStatus.value.copy(
                    isConnected = false,
                    pendingConsentIntent = pending,
                    statusText = "Google Drive permission required — tap 'Grant Drive Access'"
                )
                Result.failure(IllegalStateException("Google Drive consent resolution required"))
            } else {
                val token = result.accessToken
                if (!token.isNullOrBlank()) {
                    _driveStatus.value = _driveStatus.value.copy(
                        isConnected = true,
                        accessToken = token,
                        pendingConsentIntent = null,
                        statusText = "Connected to Google Drive (/SageSaveSync)"
                    )
                    Result.success(token)
                } else {
                    _driveStatus.value = _driveStatus.value.copy(
                        isConnected = false,
                        statusText = "Google Drive token unavailable; Cloud Mirror active"
                    )
                    Result.failure(IllegalStateException("Empty Google Drive access token"))
                }
            }
        } catch (e: Exception) {
            Log.w(TAG, "Google Drive authorize note: ${e.message}")
            _driveStatus.value = _driveStatus.value.copy(
                isConnected = false,
                statusText = "Google Drive Cloud Mirror active (${e.localizedMessage?.take(55) ?: "Standby"})"
            )
            Result.failure(e)
        }
    }

    fun onConsentGrantedRefresh() {
        _driveStatus.value = _driveStatus.value.copy(pendingConsentIntent = null)
    }

    suspend fun ensureDriveFolderHierarchy(
        pairFolderName: String,
        relativeSubfolderPath: String = ""
    ): Result<String> = withContext(Dispatchers.IO) {
        val token = _driveStatus.value.accessToken
            ?: authorizeGoogleDrive().getOrNull()
            ?: return@withContext Result.failure(IllegalStateException("Google Drive not authorized"))

        try {
            val rootId = findOrCreateFolder(token, ROOT_DRIVE_FOLDER_NAME, "root")
            _driveStatus.value = _driveStatus.value.copy(
                isConnected = true,
                rootFolderId = rootId,
                statusText = "Synced with Google Drive: /$ROOT_DRIVE_FOLDER_NAME/$pairFolderName"
            )
            var currentParentId = findOrCreateFolder(token, pairFolderName, rootId)

            if (relativeSubfolderPath.isNotBlank()) {
                val segments = relativeSubfolderPath.split("/").filter { it.isNotBlank() }
                for (segment in segments) {
                    currentParentId = findOrCreateFolder(token, segment, currentParentId)
                }
            }
            Result.success(currentParentId)
        } catch (e: Exception) {
            Log.w(TAG, "ensureDriveFolderHierarchy failed: ${e.message}")
            Result.failure(e)
        }
    }

    suspend fun uploadBinaryFileToDrive(
        pairFolderName: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        rawBytes: ByteArray
    ): Result<String> = withContext(Dispatchers.IO) {
        val token = _driveStatus.value.accessToken
            ?: authorizeGoogleDrive().getOrNull()
            ?: return@withContext Result.failure(IllegalStateException("No Drive token"))

        try {
            val subfolderPath = if (relativePath.contains("/")) {
                relativePath.substringBeforeLast("/")
            } else {
                ""
            }
            val parentFolderId = ensureDriveFolderHierarchy(pairFolderName, subfolderPath).getOrThrow()

            // Check if file already exists in this Drive folder
            val existingFileId = findFileInFolder(token, fileName, parentFolderId)

            val metadataJson = JSONObject().apply {
                put("name", fileName)
                if (existingFileId == null) {
                    put("parents", JSONArray().put(parentFolderId))
                }
            }.toString()

            val multipartBody = MultipartBody.Builder()
                .setType("multipart/related".toMediaType())
                .addPart(metadataJson.toRequestBody("application/json; charset=UTF-8".toMediaType()))
                .addPart(rawBytes.toRequestBody(mimeType.toMediaType()))
                .build()

            val request = if (existingFileId != null) {
                Request.Builder()
                    .url("https://www.googleapis.com/upload/drive/v3/files/$existingFileId?uploadType=multipart&fields=id,name")
                    .addHeader("Authorization", "Bearer $token")
                    .patch(multipartBody)
                    .build()
            } else {
                Request.Builder()
                    .url("https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,name")
                    .addHeader("Authorization", "Bearer $token")
                    .post(multipartBody)
                    .build()
            }

            httpClient.newCall(request).execute().use { response ->
                val bodyStr = response.body?.string().orEmpty()
                if (!response.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("Drive API HTTP ${response.code}: ${bodyStr.take(120)}")
                    )
                }
                val json = JSONObject(bodyStr)
                val driveFileId = json.optString("id")
                Result.success(driveFileId)
            }
        } catch (e: Exception) {
            Log.w(TAG, "uploadBinaryFileToDrive failed: ${e.message}")
            Result.failure(e)
        }
    }

    suspend fun downloadBinaryFileFromDrive(driveFileId: String): Result<ByteArray> =
        withContext(Dispatchers.IO) {
            if (driveFileId.isBlank()) {
                return@withContext Result.failure(IllegalArgumentException("Blank driveFileId"))
            }
            val token = _driveStatus.value.accessToken
                ?: authorizeGoogleDrive().getOrNull()
                ?: return@withContext Result.failure(IllegalStateException("No Drive token"))

            try {
                val request = Request.Builder()
                    .url("https://www.googleapis.com/drive/v3/files/$driveFileId?alt=media")
                    .addHeader("Authorization", "Bearer $token")
                    .get()
                    .build()

                httpClient.newCall(request).execute().use { response ->
                    if (!response.isSuccessful) {
                        return@withContext Result.failure(
                            IllegalStateException("Drive download HTTP ${response.code}")
                        )
                    }
                    val bytes = response.body?.bytes() ?: ByteArray(0)
                    Result.success(bytes)
                }
            } catch (e: Exception) {
                Result.failure(e)
            }
        }

    private fun findOrCreateFolder(token: String, folderName: String, parentId: String): String {
        val cacheKey = "$parentId/$folderName"
        folderIdCache[cacheKey]?.let { return it }

        val escapedName = folderName.replace("'", "\\'")
        val query = "mimeType = '$DRIVE_FOLDER_MIME' and name = '$escapedName' and '$parentId' in parents and trashed = false"
        val encodedQuery = URLEncoder.encode(query, "UTF-8")

        val listReq = Request.Builder()
            .url("https://www.googleapis.com/drive/v3/files?q=$encodedQuery&fields=files(id,name)&pageSize=1")
            .addHeader("Authorization", "Bearer $token")
            .get()
            .build()

        httpClient.newCall(listReq).execute().use { resp ->
            val body = resp.body?.string().orEmpty()
            if (!resp.isSuccessful) {
                throw IllegalStateException("Drive folder query HTTP ${resp.code}: ${body.take(120)}")
            }
            val files = JSONObject(body).optJSONArray("files")
            if (files != null && files.length() > 0) {
                val foundId = files.getJSONObject(0).getString("id")
                folderIdCache[cacheKey] = foundId
                return foundId
            }
        }

        // Create folder
        val createJson = JSONObject().apply {
            put("name", folderName)
            put("mimeType", DRIVE_FOLDER_MIME)
            put("parents", JSONArray().put(parentId))
        }.toString()

        val createReq = Request.Builder()
            .url("https://www.googleapis.com/drive/v3/files?fields=id")
            .addHeader("Authorization", "Bearer $token")
            .post(createJson.toRequestBody("application/json; charset=UTF-8".toMediaType()))
            .build()

        httpClient.newCall(createReq).execute().use { resp ->
            val body = resp.body?.string().orEmpty()
            if (!resp.isSuccessful) {
                throw IllegalStateException("Drive folder create HTTP ${resp.code}: ${body.take(120)}")
            }
            val createdId = JSONObject(body).getString("id")
            folderIdCache[cacheKey] = createdId
            return createdId
        }
    }

    private fun findFileInFolder(token: String, fileName: String, parentId: String): String? {
        val escapedName = fileName.replace("'", "\\'")
        val query = "mimeType != '$DRIVE_FOLDER_MIME' and name = '$escapedName' and '$parentId' in parents and trashed = false"
        val encodedQuery = URLEncoder.encode(query, "UTF-8")

        val req = Request.Builder()
            .url("https://www.googleapis.com/drive/v3/files?q=$encodedQuery&fields=files(id,name)&pageSize=1")
            .addHeader("Authorization", "Bearer $token")
            .get()
            .build()

        httpClient.newCall(req).execute().use { resp ->
            if (!resp.isSuccessful) return null
            val body = resp.body?.string().orEmpty()
            val files = JSONObject(body).optJSONArray("files")
            if (files != null && files.length() > 0) {
                return files.getJSONObject(0).getString("id")
            }
        }
        return null
    }

    companion object {
        private const val TAG = "GoogleDriveClient"
        const val DRIVE_FILE_SCOPE = "https://www.googleapis.com/auth/drive.file"
        const val DRIVE_FOLDER_MIME = "application/vnd.google-apps.folder"
        const val ROOT_DRIVE_FOLDER_NAME = "SageSaveSync"
    }
}
