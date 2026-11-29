package com.example.data

import android.content.Context
import com.example.R
import com.google.firebase.Firebase
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.auth
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.snapshots
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.tasks.await

class SyncCloudRepository(
    private val db: FirebaseFirestore,
    private val auth: FirebaseAuth = Firebase.auth
) {
    constructor(context: Context) : this(
        FirebaseFirestore.getInstance(
            context.applicationContext.getString(R.string.firestore_database_id)
        )
    )

    private fun requireUserId(): String {
        return auth.currentUser?.uid
            ?: throw IllegalStateException("User must be signed in with Google before accessing Firestore.")
    }

    private fun sanitizeDocId(raw: String): String {
        val cleaned = raw.replace(Regex("[^a-zA-Z0-9_\\-]"), "_").take(120)
        return cleaned.ifBlank { "doc_${System.currentTimeMillis()}" }
    }

    fun observeSyncPairs(userId: String): Flow<List<SyncPair>> = flow {
        val path = "users/$userId/sync_pairs"
        emitAll(
            db.collection("users").document(userId).collection("sync_pairs")
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        SyncPair::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val exceptionToLog = firestoreError ?: (error as? Exception)
                    if (exceptionToLog != null && auth.currentUser?.uid == userId) {
                        handleFirestoreError(exceptionToLog, OperationType.LIST, path)
                    }
                    throw error
                }
        )
    }

    fun observeCloudFiles(userId: String): Flow<List<CloudSyncFile>> = flow {
        val path = "users/$userId/cloud_files"
        emitAll(
            db.collection("users").document(userId).collection("cloud_files")
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        CloudSyncFile::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val exceptionToLog = firestoreError ?: (error as? Exception)
                    if (exceptionToLog != null && auth.currentUser?.uid == userId) {
                        handleFirestoreError(exceptionToLog, OperationType.LIST, path)
                    }
                    throw error
                }
        )
    }

    fun observeCloudLogs(userId: String): Flow<List<CloudSyncLog>> = flow {
        val path = "users/$userId/sync_logs"
        emitAll(
            db.collection("users").document(userId).collection("sync_logs")
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        CloudSyncLog::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val exceptionToLog = firestoreError ?: (error as? Exception)
                    if (exceptionToLog != null && auth.currentUser?.uid == userId) {
                        handleFirestoreError(exceptionToLog, OperationType.LIST, path)
                    }
                    throw error
                }
        )
    }

    fun observeDevices(userId: String): Flow<List<SyncDevice>> = flow {
        val path = "users/$userId/devices"
        emitAll(
            db.collection("users").document(userId).collection("devices")
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        SyncDevice::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val exceptionToLog = firestoreError ?: (error as? Exception)
                    if (exceptionToLog != null && auth.currentUser?.uid == userId) {
                        handleFirestoreError(exceptionToLog, OperationType.LIST, path)
                    }
                    throw error
                }
        )
    }

    fun observeFileJumpSettings(userId: String): Flow<UserCloudSettings?> = flow {
        val path = "users/$userId/settings/filejump"
        emitAll(
            db.collection("users").document(userId).collection("settings").document("filejump")
                .snapshots()
                .map { snapshot ->
                    if (snapshot.exists()) {
                        snapshot.toObject(
                            UserCloudSettings::class.java,
                            DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                        )
                    } else {
                        null
                    }
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val exceptionToLog = firestoreError ?: (error as? Exception)
                    if (exceptionToLog != null && auth.currentUser?.uid == userId) {
                        handleFirestoreError(exceptionToLog, OperationType.GET, path)
                    }
                    throw error
                }
        )
    }

    suspend fun upsertFileJumpSettings(
        fileJumpApiToken: String,
        rootFolderName: String = "SageSaveSync",
        syncTokenAcrossDevices: Boolean = true
    ): Result<Unit> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/settings/filejump"
        return try {
            val uid = requireUserId()
            val docRef = db.collection("users").document(uid)
                .collection("settings").document("filejump")
            docPath = docRef.path

            val safeToken = if (syncTokenAcrossDevices) fileJumpApiToken.trim().take(500) else ""
            val safeRoot = rootFolderName.trim().take(100).ifBlank { "SageSaveSync" }

            val snap = docRef.get().await()
            if (snap.exists()) {
                docRef.update(
                    mapOf(
                        "fileJumpApiToken" to safeToken,
                        "rootFolderName" to safeRoot,
                        "syncTokenAcrossDevices" to syncTokenAcrossDevices,
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                ).await()
            } else {
                docRef.set(
                    mapOf(
                        "userId" to uid,
                        "fileJumpApiToken" to safeToken,
                        "rootFolderName" to safeRoot,
                        "syncTokenAcrossDevices" to syncTokenAcrossDevices,
                        "createdAt" to FieldValue.serverTimestamp(),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                ).await()
            }
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, docPath)
            Result.failure(e)
        }
    }

    suspend fun createSyncPair(
        pairId: String,
        name: String,
        localUri: String,
        targetType: String,
        conflictPolicy: String,
        syncDirection: String,
        autoSync: Boolean,
        includeSubfolders: Boolean,
        fileCount: Long,
        totalBytes: Long,
        lastSyncStatus: String,
        lastSyncedDeviceName: String
    ): Result<String> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/sync_pairs"
        return try {
            val uid = requireUserId()
            val safePairId = sanitizeDocId(pairId)
            val safeName = name.trim().take(80).ifBlank { "Synced Folder" }
            val safeUri = localUri.trim().take(500).ifBlank { "internal://workspace/default" }
            val safeDevice = lastSyncedDeviceName.trim().take(100)

            val docRef = db.collection("users").document(uid)
                .collection("sync_pairs").document(safePairId)
            docPath = docRef.path

            val payload = mapOf(
                "userId" to uid,
                "name" to safeName,
                "localUri" to safeUri,
                "targetType" to targetType,
                "conflictPolicy" to conflictPolicy,
                "syncDirection" to syncDirection,
                "autoSync" to autoSync,
                "includeSubfolders" to includeSubfolders,
                "fileCount" to fileCount.coerceAtLeast(0L),
                "totalBytes" to totalBytes.coerceAtLeast(0L),
                "lastSyncStatus" to lastSyncStatus,
                "lastSyncedDeviceName" to safeDevice,
                "createdAt" to FieldValue.serverTimestamp(),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            docRef.set(payload).await()
            Result.success(safePairId)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.CREATE, docPath)
            Result.failure(e)
        }
    }

    suspend fun updateSyncPairStats(
        pairId: String,
        conflictPolicy: String,
        targetType: String,
        syncDirection: String,
        autoSync: Boolean,
        fileCount: Long,
        totalBytes: Long,
        lastSyncStatus: String,
        lastSyncedDeviceName: String
    ): Result<Unit> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/sync_pairs/$pairId"
        return try {
            val uid = requireUserId()
            val safePairId = sanitizeDocId(pairId)
            val docRef = db.collection("users").document(uid)
                .collection("sync_pairs").document(safePairId)
            docPath = docRef.path

            val updates = mapOf(
                "conflictPolicy" to conflictPolicy,
                "targetType" to targetType,
                "syncDirection" to syncDirection,
                "autoSync" to autoSync,
                "fileCount" to fileCount.coerceAtLeast(0L),
                "totalBytes" to totalBytes.coerceAtLeast(0L),
                "lastSyncStatus" to lastSyncStatus,
                "lastSyncedDeviceName" to lastSyncedDeviceName.take(100),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            docRef.update(updates).await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, docPath)
            Result.failure(e)
        }
    }

    suspend fun deleteSyncPair(pairId: String): Result<Unit> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/sync_pairs/$pairId"
        return try {
            val uid = requireUserId()
            val safePairId = sanitizeDocId(pairId)
            val docRef = db.collection("users").document(uid)
                .collection("sync_pairs").document(safePairId)
            docPath = docRef.path
            docRef.delete().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, docPath)
            Result.failure(e)
        }
    }

    suspend fun upsertCloudFile(
        existingFileId: String?,
        pairId: String,
        relativePath: String,
        fileName: String,
        mimeType: String,
        sizeBytes: Long,
        lastModifiedEpochMs: Long,
        sha256Hash: String,
        sourceDeviceId: String,
        sourceDeviceName: String,
        contentPreview: String,
        version: Long
    ): Result<String> {
        val docId = sanitizeDocId(existingFileId ?: "${pairId}_${relativePath}")
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/cloud_files/$docId"
        return try {
            val uid = requireUserId()
            val docRef = db.collection("users").document(uid)
                .collection("cloud_files").document(docId)
            docPath = docRef.path

            val safePairId = sanitizeDocId(pairId)
            val safeRelPath = relativePath.trim().take(400).ifBlank { fileName.take(200) }
            val safeFileName = fileName.trim().take(200).ifBlank { "file.txt" }
            val safeMime = mimeType.trim().take(120).ifBlank { "application/octet-stream" }
            val safeHash = sha256Hash.trim().take(128).ifBlank { "0000" }
            val safeDevId = sourceDeviceId.trim().take(128).ifBlank { "device_default" }
            val safeDevName = sourceDeviceName.trim().take(100).ifBlank { "Android Device" }
            val safePreview = contentPreview.take(700_000)

            val snap = docRef.get().await()
            if (snap.exists()) {
                val updates = mapOf(
                    "pairId" to safePairId,
                    "relativePath" to safeRelPath,
                    "fileName" to safeFileName,
                    "mimeType" to safeMime,
                    "sizeBytes" to sizeBytes.coerceAtLeast(0L),
                    "lastModifiedEpochMs" to lastModifiedEpochMs.coerceAtLeast(0L),
                    "sha256Hash" to safeHash,
                    "sourceDeviceId" to safeDevId,
                    "sourceDeviceName" to safeDevName,
                    "contentPreview" to safePreview,
                    "version" to version.coerceAtLeast(1L),
                    "updatedAt" to FieldValue.serverTimestamp()
                )
                docRef.update(updates).await()
            } else {
                val payload = mapOf(
                    "userId" to uid,
                    "pairId" to safePairId,
                    "relativePath" to safeRelPath,
                    "fileName" to safeFileName,
                    "mimeType" to safeMime,
                    "sizeBytes" to sizeBytes.coerceAtLeast(0L),
                    "lastModifiedEpochMs" to lastModifiedEpochMs.coerceAtLeast(0L),
                    "sha256Hash" to safeHash,
                    "sourceDeviceId" to safeDevId,
                    "sourceDeviceName" to safeDevName,
                    "contentPreview" to safePreview,
                    "version" to version.coerceAtLeast(1L),
                    "createdAt" to FieldValue.serverTimestamp(),
                    "updatedAt" to FieldValue.serverTimestamp()
                )
                docRef.set(payload).await()
            }
            Result.success(docId)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, docPath)
            Result.failure(e)
        }
    }

    suspend fun uploadFileChunks(
        fileDocId: String,
        pairId: String,
        sha256Hash: String,
        base64Chunks: List<String>
    ): Result<Int> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/file_chunks"
        return try {
            val uid = requireUserId()
            val safeFileDocId = sanitizeDocId(fileDocId).take(100)
            val safePairId = sanitizeDocId(pairId)
            val safeHash = sha256Hash.trim().take(128).ifBlank { "0000" }
            val totalChunks = base64Chunks.size.coerceIn(1, 500)

            for ((index, chunkBase64) in base64Chunks.take(500).withIndex()) {
                val chunkDocId = sanitizeDocId("${safeFileDocId}_c_${index}")
                val docRef = db.collection("users").document(uid)
                    .collection("file_chunks").document(chunkDocId)
                docPath = docRef.path

                val safeB64 = chunkBase64.take(700_000)
                val snap = docRef.get().await()
                if (snap.exists()) {
                    docRef.update(
                        mapOf(
                            "fileDocId" to safeFileDocId,
                            "pairId" to safePairId,
                            "chunkIndex" to index,
                            "totalChunks" to totalChunks,
                            "base64Data" to safeB64,
                            "sha256Hash" to safeHash,
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    ).await()
                } else {
                    docRef.set(
                        mapOf(
                            "userId" to uid,
                            "fileDocId" to safeFileDocId,
                            "pairId" to safePairId,
                            "chunkIndex" to index,
                            "totalChunks" to totalChunks,
                            "base64Data" to safeB64,
                            "sha256Hash" to safeHash,
                            "createdAt" to FieldValue.serverTimestamp(),
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    ).await()
                }
            }
            Result.success(totalChunks)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, docPath)
            Result.failure(e)
        }
    }

    suspend fun downloadFileChunks(
        fileDocId: String,
        totalChunks: Int
    ): Result<List<String>> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/file_chunks"
        return try {
            val uid = requireUserId()
            val safeFileDocId = sanitizeDocId(fileDocId).take(100)
            val count = totalChunks.coerceIn(1, 500)
            val resultChunks = mutableListOf<String>()

            for (index in 0 until count) {
                val chunkDocId = sanitizeDocId("${safeFileDocId}_c_${index}")
                val docRef = db.collection("users").document(uid)
                    .collection("file_chunks").document(chunkDocId)
                docPath = docRef.path

                val snap = docRef.get().await()
                val b64 = snap.getString("base64Data")
                    ?: return Result.failure(
                        IllegalStateException("Missing chunk $index/$count for $safeFileDocId")
                    )
                resultChunks.add(b64)
            }
            Result.success(resultChunks)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.GET, docPath)
            Result.failure(e)
        }
    }

    suspend fun recordCloudLog(
        pairId: String,
        pairName: String,
        level: String,
        transport: String,
        action: String,
        fileName: String,
        details: String,
        deviceName: String,
        bytesTransferred: Long
    ): Result<Unit> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/sync_logs"
        return try {
            val uid = requireUserId()
            val logId = sanitizeDocId("log_${System.currentTimeMillis()}_${(1000..9999).random()}")
            val docRef = db.collection("users").document(uid)
                .collection("sync_logs").document(logId)
            docPath = docRef.path

            val payload = mapOf(
                "userId" to uid,
                "pairId" to pairId.take(128),
                "pairName" to pairName.trim().take(100).ifBlank { "System Sync" },
                "level" to if (level in listOf("INFO", "SUCCESS", "CONFLICT", "WARN", "ERROR")) level else "INFO",
                "transport" to if (transport in listOf("CLOUD", "WIFI_DIRECT", "LOCAL_ENGINE")) transport else "CLOUD",
                "action" to action.trim().take(80).ifBlank { "SYNC_EVENT" },
                "fileName" to fileName.trim().take(250),
                "details" to details.trim().take(1000).ifBlank { "Synchronization event recorded." },
                "deviceName" to deviceName.trim().take(100).ifBlank { "Android Device" },
                "bytesTransferred" to bytesTransferred.coerceAtLeast(0L),
                "createdAt" to FieldValue.serverTimestamp(),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            docRef.set(payload).await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.CREATE, docPath)
            Result.failure(e)
        }
    }

    suspend fun registerOrHeartbeatDevice(
        deviceId: String,
        deviceName: String,
        deviceModel: String,
        transportMode: String,
        ipAddress: String,
        online: Boolean,
        syncedFilesCount: Long
    ): Result<Unit> {
        val safeDevId = sanitizeDocId(deviceId)
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/devices/$safeDevId"
        return try {
            val uid = requireUserId()
            val docRef = db.collection("users").document(uid)
                .collection("devices").document(safeDevId)
            docPath = docRef.path

            val safeName = deviceName.trim().take(100).ifBlank { "Android Device" }
            val safeModel = deviceModel.trim().take(100).ifBlank { "Android" }
            val safeTransport = if (transportMode in listOf("CLOUD_AND_P2P", "WIFI_DIRECT", "CLOUD_ONLY")) {
                transportMode
            } else {
                "CLOUD_AND_P2P"
            }
            val safeIp = ipAddress.trim().take(64)

            val snap = docRef.get().await()
            if (snap.exists()) {
                docRef.update(
                    mapOf(
                        "deviceName" to safeName,
                        "deviceModel" to safeModel,
                        "transportMode" to safeTransport,
                        "ipAddress" to safeIp,
                        "online" to online,
                        "syncedFilesCount" to syncedFilesCount.coerceAtLeast(0L),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                ).await()
            } else {
                docRef.set(
                    mapOf(
                        "userId" to uid,
                        "deviceName" to safeName,
                        "deviceModel" to safeModel,
                        "transportMode" to safeTransport,
                        "ipAddress" to safeIp,
                        "online" to online,
                        "syncedFilesCount" to syncedFilesCount.coerceAtLeast(0L),
                        "createdAt" to FieldValue.serverTimestamp(),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                ).await()
            }
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, docPath)
            Result.failure(e)
        }
    }
}
