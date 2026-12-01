package com.example.data

enum class ConflictPolicy(val label: String, val badgeText: String, val description: String) {
    KEEP_MOST_RECENT(
        label = "Keep Most Recent File",
        badgeText = "Keep Most Recent",
        description = "Compares modification timestamps & SHA-256 hashes; the newest file revision across devices wins automatically."
    ),
    SOURCE_WINS(
        label = "This Device Always Wins",
        badgeText = "Local Wins",
        description = "Local files overwrite remote FileJump versions whenever hashes differ."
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
    HYBRID("FileJump + Wi-Fi Direct"),
    CLOUD("FileJump Cloud Only"),
    WIFI_DIRECT("Wi-Fi Direct P2P Only");

    companion object {
        fun fromRaw(raw: String?): SyncTargetType =
            entries.firstOrNull { it.name == raw } ?: HYBRID
    }
}

enum class SyncDirection(val label: String) {
    TWO_WAY("Two-Way Sync"),
    UPLOAD_ONLY("Upload to FileJump Only"),
    DOWNLOAD_ONLY("Download from FileJump Only");

    companion object {
        fun fromRaw(raw: String?): SyncDirection =
            entries.firstOrNull { it.name == raw } ?: TWO_WAY
    }
}

data class SyncPair(
    val id: String = "",
    val userId: String = "filejump_user",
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
    val updatedEpochMs: Long = System.currentTimeMillis(),
    val archiveFileName: String = "",
    val archiveFileJumpId: String = "",
    val archiveVersion: Long = 0L,
    val archiveFingerprint: String = "",
    val archiveZipSizeBytes: Long = 0L,
    val archiveUpdatedEpochMs: Long = 0L
)

data class CloudSyncFile(
    val id: String = "",
    val userId: String = "filejump_user",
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
    val fileJumpId: String = "",
    val version: Long = 1L
)

data class CloudSyncLog(
    val id: String = "",
    val userId: String = "filejump_user",
    val pairId: String = "",
    val pairName: String = "",
    val level: String = "INFO",
    val transport: String = "CLOUD",
    val action: String = "SYNC_CHECK",
    val fileName: String = "",
    val details: String = "",
    val deviceName: String = "",
    val bytesTransferred: Long = 0L,
    val timestampEpochMs: Long = System.currentTimeMillis()
)

data class SyncDevice(
    val id: String = "",
    val userId: String = "filejump_user",
    val deviceName: String = "",
    val deviceModel: String = "",
    val transportMode: String = "FILEJUMP_AND_P2P",
    val ipAddress: String = "",
    val online: Boolean = true,
    val syncedFilesCount: Long = 0L,
    val updatedEpochMs: Long = System.currentTimeMillis()
)

sealed interface UiState<out T> {
    data object Loading : UiState<Nothing>
    data class Success<T>(val data: T) : UiState<T>
    data class Error(val message: String) : UiState<Nothing>
}
