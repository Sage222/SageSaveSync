package com.example.data

import android.util.Log
import androidx.annotation.Keep
import com.google.firebase.Timestamp
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.firestore.DocumentId
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.IgnoreExtraProperties
import com.google.firebase.firestore.ServerTimestamp
import kotlinx.coroutines.CancellationException
import org.json.JSONArray
import org.json.JSONObject

enum class OperationType(val value: String) {
    CREATE("create"),
    UPDATE("update"),
    DELETE("delete"),
    LIST("list"),
    GET("get"),
    WRITE("write"),
}

fun handleFirestoreError(
    exception: Throwable,
    operationType: OperationType,
    path: String?
): String {
    val causes = generateSequence(exception) { it.cause }
    val rootError = causes.firstOrNull { it is FirebaseFirestoreException }
        ?: causes.firstOrNull { it !is CancellationException }
        ?: exception

    val auth = FirebaseAuth.getInstance()
    val currentUser = auth.currentUser

    val providerInfoList = currentUser?.providerData?.map { provider ->
        JSONObject().apply {
            put("providerId", provider.providerId)
            put("email", provider.email)
        }
    } ?: emptyList()

    val authInfoJson = JSONObject().apply {
        put("userId", currentUser?.uid)
        put("email", currentUser?.email)
        put("emailVerified", currentUser?.isEmailVerified)
        put("tenantId", currentUser?.tenantId)
        put("providerInfo", JSONArray(providerInfoList))
    }

    val errorInfoJson = JSONObject().apply {
        put("error", rootError.message ?: rootError.toString())
        put("operationType", operationType.value)
        put("path", path)
        put("authInfo", authInfoJson)
    }

    val jsonString = errorInfoJson.toString()
    Log.e("FirestoreError", "Firestore Error: $jsonString")
    return jsonString
}

enum class ConflictPolicy(val label: String, val badgeText: String, val description: String) {
    KEEP_MOST_RECENT(
        label = "Keep Most Recent File",
        badgeText = "Keep Most Recent",
        description = "Compares modification timestamps & SHA-256 hashes; the newest file revision across devices wins automatically."
    ),
    SOURCE_WINS(
        label = "This Device Always Wins",
        badgeText = "Local Wins",
        description = "Local files overwrite remote versions whenever hashes differ."
    ),
    KEEP_BOTH(
        label = "Keep Both (Rename Conflict Copy)",
        badgeText = "Keep Both",
        description = "Preserves both versions by appending the source device name to the older file."
    );

    companion object {
        fun fromRaw(raw: String?): ConflictPolicy =
            entries.firstOrNull { it.name == raw } ?: KEEP_MOST_RECENT
    }
}

enum class SyncTargetType(val label: String) {
    HYBRID("Cloud + Wi-Fi Direct"),
    CLOUD("Cloud Sync Only"),
    WIFI_DIRECT("Wi-Fi Direct P2P Only");

    companion object {
        fun fromRaw(raw: String?): SyncTargetType =
            entries.firstOrNull { it.name == raw } ?: HYBRID
    }
}

enum class SyncDirection(val label: String) {
    TWO_WAY("Two-Way Sync"),
    UPLOAD_ONLY("Push to Peers Only"),
    DOWNLOAD_ONLY("Pull from Peers Only");

    companion object {
        fun fromRaw(raw: String?): SyncDirection =
            entries.firstOrNull { it.name == raw } ?: TWO_WAY
    }
}

@Keep
@IgnoreExtraProperties
data class SyncPair(
    @DocumentId val id: String = "",
    val userId: String = "",
    val name: String = "",
    val localUri: String = "",
    val targetType: String = "HYBRID",
    val conflictPolicy: String = "KEEP_MOST_RECENT",
    val syncDirection: String = "TWO_WAY",
    val autoSync: Boolean = true,
    val includeSubfolders: Boolean = true,
    val fileCount: Long = 0L,
    val totalBytes: Long = 0L,
    val lastSyncStatus: String = "IDLE",
    val lastSyncedDeviceName: String = "",
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class CloudSyncFile(
    @DocumentId val id: String = "",
    val userId: String = "",
    val pairId: String = "",
    val relativePath: String = "",
    val fileName: String = "",
    val mimeType: String = "text/plain",
    val sizeBytes: Long = 0L,
    val lastModifiedEpochMs: Long = 0L,
    val sha256Hash: String = "",
    val sourceDeviceId: String = "",
    val sourceDeviceName: String = "",
    val contentPreview: String = "",
    val version: Long = 1L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class CloudSyncLog(
    @DocumentId val id: String = "",
    val userId: String = "",
    val pairId: String = "",
    val pairName: String = "",
    val level: String = "INFO",
    val transport: String = "CLOUD",
    val action: String = "SYNC_CHECK",
    val fileName: String = "",
    val details: String = "",
    val deviceName: String = "",
    val bytesTransferred: Long = 0L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class SyncDevice(
    @DocumentId val id: String = "",
    val userId: String = "",
    val deviceName: String = "",
    val deviceModel: String = "",
    val transportMode: String = "CLOUD_AND_P2P",
    val ipAddress: String = "",
    val online: Boolean = true,
    val syncedFilesCount: Long = 0L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class UserCloudSettings(
    @DocumentId val id: String = "",
    val userId: String = "",
    val fileJumpApiToken: String = "",
    val rootFolderName: String = "SageSaveSync",
    val syncTokenAcrossDevices: Boolean = true,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

sealed interface UiState<out T> {
    data object Loading : UiState<Nothing>
    data class Success<T>(val data: T) : UiState<T>
    data class Error(val message: String) : UiState<Nothing>
}
